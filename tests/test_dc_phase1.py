"""PAPER-only Phase 1 integration tests. Each test owns a private file store."""

import os
import sqlite3
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal as D, localcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest.mock import patch

from octavius.core._fill_index import IndexInconsistent, WriterUnavailable
from octavius.core.orchestrator import Orchestrator
from octavius.core.state import SystemStatus
from octavius.dc import paper_core
from octavius.dc.journal import Journal
from octavius.dc.runtime import Part, execute_signal
from octavius.risk.manager import RiskManager
from octavius.strategies.signal import Signal

T = datetime(2026, 12, 14, tzinfo=UTC)
BASE = dict(quantity=D(1), side="buy", symbol_name="BTC", expires_at=10)
QUOTE = dict(price=D(100), timestamp=T)
BUY = dict(**BASE, **QUOTE, event="event")


def seed(c, price=D(100)):
    c.register("grant", "alpha", 1, revision="v1", symbols=["BTC"])
    c.observe("obs", T, {"BTC": price})
    return c.issue("alpha")


def send(p, rid="r", **kwargs):
    return p.command(rid, "submit", **(BUY | kwargs))


def race(*calls):
    gate = Barrier(len(calls))

    def run(call):
        gate.wait(timeout=5)
        return call()["status"]

    with ThreadPoolExecutor(len(calls)) as pool:
        return list(pool.map(run, calls))


class Cases(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))

    def create(self, **kw):
        return paper_core(self.root, "L", initial_cash=D(1000), **kw)

    def reopen(self):
        return paper_core(self.root, "L")

    def test_retry_and_duplicate_no_risk_or_write_on_query(self):
        with self.create() as c:
            p = seed(c)
            first = send(p)
            self.assertEqual(first["status"], "APPLIED")
            original = c.snapshot()
            with patch.object(RiskManager, "evaluate", side_effect=AssertionError):
                self.assertEqual(send(p), first)
                self.assertEqual(p.query("r"), first)
                self.assertEqual(send(p, price=D(99))["status"], "REQUEST_ID_REUSE")
                self.assertEqual(original, c.snapshot())
                other = send(p, "again", quantity=D("1.00"),
                             timestamp=T.astimezone(timezone(timedelta(hours=8))))
                self.assertEqual(other["status"], "DUPLICATE")
                self.assertEqual(other["ledger_seq"], 1)
                self.assertEqual(c.snapshot()["audit_seq"], original["audit_seq"] + 2)
            self.assertEqual(send(p, "new", event="independent")["ledger_seq"], 2)
            self.assertEqual(c.checkpoint("cp")["status"], "CHECKPOINTED")
        with self.reopen() as c:
            p = c.issue("alpha")
            self.assertEqual(send(p), first)
            self.assertEqual(c.snapshot()["cash"], "800")
            self.assertEqual(c.epoch, 2)

    def test_binding_failure_and_risk_tombstone(self):
        with self.create() as c:
            p = seed(c)
            self.assertEqual(send(p, side="sell")["status"], "REJECTED_BOUND")
            self.assertEqual(send(p, "s", side="sell")["status"], "DUPLICATE")
            self.assertEqual(send(p, "b", event="b", quantity=D(2))["status"], "RISK_REJECTED")
        with self.reopen() as c:
            p = c.issue("alpha")
            self.assertEqual(send(p, "t", event="b")["status"], "RETIRED")
            self.assertEqual(c.snapshot()["ledger_seq"], 0)

    def test_conflict_halt_clear_and_original_history(self):
        with self.create() as c:
            p = seed(c)
            first = send(p)
            conflict = send(p, "x", price=D(99))
            self.assertEqual(conflict["status"], "CONFLICT")
            self.assertEqual(send(p, "h", event="h")["status"], "HALTED")
            self.assertEqual(send(p, "dup")["status"], "DUPLICATE")
            self.assertEqual(p.query("r"), first)
        with self.reopen() as c:
            self.assertEqual(c.mode, "HALTED")
            p = c.issue("alpha")
            self.assertEqual(send(p, "e", event="exit", side="sell")["status"], "HALTED")
            self.assertEqual(c.clear("bad", cause=1, evidence="review", remedy="fixed")["status"],
                             "CLEAR_DENIED")
            cleared = c.clear("clear", cause=conflict["receipt_seq"],
                              evidence="operator checked event", remedy="source corrected")
            self.assertEqual(cleared["status"], "HALT_CLEARED")
            self.assertEqual(send(p, "h", event="h")["status"], "HALTED")
            self.assertEqual(send(p, "ok", event="h")["status"], "APPLIED")

    def test_exit_only_repair_and_realized(self):
        with self.create() as c:
            p = seed(c)
            send(p)
            gap = c.observe("gap", T, {"BTC": None})
            self.assertEqual(gap["status"], "VALUATION_FAILED")
            self.assertEqual(send(p, "exit", event="s", side="sell")["status"],
                             "EXIT_PRICE_UNAVAILABLE")
            c.observe("good", T + timedelta(seconds=1), {"BTC": D(110)})
            self.assertEqual(c.mode, "EXIT_ONLY")
            self.assertEqual(send(p, "b", event="b", price=D(110),
                                  timestamp=T + timedelta(seconds=1))["status"], "RISK_REJECTED")
            self.assertEqual(send(p, "big", event="s", side="sell", quantity=D(2))["status"],
                             "EXIT_RESTRICTION")
            with patch.object(RiskManager, "evaluate", side_effect=AssertionError):
                sale = send(p, "sell", event="s", side="sell", price=D(110), timestamp=T + timedelta(seconds=1))
                self.assertEqual(sale["realized"], "10")
                self.assertEqual(send(p, "repeat", event="s", side="sell",
                                      price=D(110), timestamp=T + timedelta(seconds=1))["status"], "DUPLICATE")
        with self.reopen() as c:
            self.assertEqual(c.mode, "EXIT_ONLY")
            fixes = {gap["receipt_seq"]: {"BTC": D(120)}}
            self.assertEqual(c.restore("restore", fixes, evidence="paper tape")["status"],
                             "RISK_RESTORED")
            self.assertEqual(c.mode, "OPEN")
            self.assertEqual(float.fromhex(c.snapshot()["risk"]["peak"]), 1020)
            self.assertEqual(c.snapshot()["cash"], "1010")

    def test_risk_continuity_and_day_roll(self):
        with self.create() as c:
            p = seed(c)
            send(p)
            c.observe("loss", T + timedelta(hours=1), {"BTC": D(70)})
        with self.reopen() as c:
            p = c.issue("alpha")
            out = send(p, "decline", event="d", price=D(70), timestamp=T + timedelta(hours=1))
            self.assertIn("Daily loss", out["reason"])
            c.observe("midnight", T + timedelta(days=1), {"BTC": D(70)})
            self.assertEqual(send(p, "late", event="late", price=D(70), timestamp=T + timedelta(days=1))["status"], "APPLIED")
            self.assertEqual(c.observe("back", T, {})["status"], "TIME_REGRESSION")
            self.assertEqual(c.snapshot()["risk"]["day"], "2026-12-15")

    def test_reserved_freeze_and_expiry(self):
        with self.create() as c:
            p = seed(c)
            data = BASE | dict(intent="i")
            self.assertEqual(p.command("a", "submit", **data, **QUOTE)["status"],
                             "UNRESERVED_IDENTITY")
            fid = p.command("b", "reserve", **data)["fill_id"]
            self.assertEqual(p.command("c", "reserve", **data)["fill_id"], fid)
            self.assertEqual(p.command("d", "submit", **data, **QUOTE)["status"], "NOT_FROZEN")
            bad = data | dict(quantity=D(2))
            self.assertEqual(p.command("e", "reserve", **bad)["status"], "RESERVE_MISMATCH")
            self.assertEqual(p.command("f", "freeze", **data, price=D(90),
                                       timestamp=T)["status"], "QUOTE_MISMATCH")
            self.assertEqual(p.command("g", "freeze", **data, **QUOTE)["status"], "FROZEN")
        with self.reopen() as c:
            p = c.issue("alpha")
            self.assertEqual(p.identity(intent="i")["id"], fid)
            self.assertEqual(c.observe("same", T, {"BTC": D(100)})["status"], "OBS_DUPLICATE")
            c.observe("b", T, {"BTC": D(99)})
            c.observe("a", T, {"BTC": D(100)})
            self.assertEqual(c.snapshot()["obs_seq"], 3)
            self.assertEqual(p.command("h", "submit", **data, **QUOTE)["status"], "STALE_FROZEN")
            self.assertEqual(p.command("i", "submit", **data, **QUOTE)["status"], "RETIRED")

    def test_deadline_cannot_extend_and_unknown_version(self):
        with self.create() as c:
            c.register("r", "alpha", 1, revision="v1", symbols=["BTC"])
            p = c.issue("alpha")
            self.assertEqual(send(p, expires_at=0)["status"], "NO_OBSERVATION")
            c.observe("o", T, {"BTC": D(100)})
            self.assertEqual(send(p, "extend")["status"], "DEADLINE_MISMATCH")
            self.assertEqual(send(p, "exp", expires_at=0)["status"], "EXPIRED")
            self.assertEqual(send(p, "v", event="other", version=2)["status"],
                             "UNSUPPORTED_VERSION")
            self.assertEqual(send(p, "v1", event="other")["status"], "APPLIED")

    def test_scope_close_rollback_and_revocation(self):
        with self.create() as c:
            p = seed(c)
            ok = send(p)
            reader = c.issue("alpha", read_only=True)
            before = c.snapshot()
            for actor in (reader, Part(c)):
                self.assertEqual(send(actor, "unauthorized", price=D(20)), {"status": "DENIED"})
            self.assertEqual(send(p, "e", symbol_name="ETH"), {"status": "DENIED"})
            self.assertEqual(c.snapshot(), before)
            c.register("g2", "alpha", 2, revision="v2", symbols=["ETH"])
            second = c.issue("alpha")
            c.change_part("off", "alpha", 3, "close")
            self.assertIsNone(c.issue("alpha"))
            self.assertEqual(c.change_part("undo", "alpha", 4, "rollback")["status"],
                             "SOURCE_CHANGED")
            self.assertEqual(reader.query("r"), ok)
            for stale in (p, second):
                self.assertEqual(send(stale), {"status": "DENIED"})
            current = c.issue("alpha")
            self.assertEqual(send(current, "next", event="next")["status"], "APPLIED")
            self.assertEqual(c.snapshot()["grants"]["alpha"]["revision"], "v1")

    def test_lifecycle_and_signal(self):
        with self.create() as c:
            sys = Orchestrator()
            for name in ("strategies", "risk", "data"):
                sys.register(name, RiskManager() if name == "risk" else object())
            c.attach(sys)
            p = seed(c)
            self.assertEqual(send(p)["status"], "NOT_RUNNING")
            sys.prepare()
            sys.start()
            args = (p, ("a", "b", "c"), "i", Signal("BTC", "buy", 1), 1, T, D(100))
            self.assertEqual(execute_signal(*args)["status"], "APPLIED")
            self.assertEqual(execute_signal(*args)["ledger_seq"], 1)
            sys.halt("operator")
            self.assertEqual(c.mode, "HALTED")
            with self.assertRaises(RuntimeError):
                sys.recover()
            c.clear("clear", cause=c.snapshot()["halt"]["receipt"],
                    evidence="review", remedy="operator release")
            self.assertEqual(send(p)["status"], "NOT_RUNNING")
            sys.recover()
            sys.start()
            send(p)
            send(p, "x", price=D(90))
            self.assertEqual(sys.state.status, SystemStatus.HALTED)

    def test_races(self):
        with self.create() as c:
            p = seed(c)
            self.assertCountEqual(race(lambda: send(p), lambda: send(p, "same")),
                                  ["APPLIED", "DUPLICATE"])
            outcomes = race(*(lambda i=i: send(p, str(i), event=str(i)) for i in range(7)))
            self.assertEqual(outcomes.count("APPLIED"), 4)
            self.assertEqual(outcomes.count("RISK_REJECTED"), 3)
            self.assertEqual(c.snapshot()["ledger_seq"], 5)
            self.assertCountEqual(race(lambda: send(p, "k", event="sell", side="sell"),
                                       lambda: send(p, "l", event="sell", side="sell", quantity=D(2))),
                                  ["APPLIED", "CONFLICT"])

    def test_decimal_and_genesis(self):
        with self.create(positions=[("BTC", D(1), D(1))]) as c:
            p = seed(c, D(2))
            with localcontext() as ctx:
                ctx.prec = 2
                self.assertEqual(send(p, price=D(2), quantity=D(2))["status"], "APPLIED")
            snapshot = c.snapshot()
            self.assertEqual(snapshot["positions"][0][2], "1.666666666666666666666666667")
            self.assertEqual(snapshot["ledger_seq"], 1)
            snapshot["positions"].clear()
        with self.reopen() as c:
            self.assertEqual(c.snapshot()["positions"][0][1], "3")
            self.assertEqual(sum(a[4] == "FILL_APPLIED" for a in c.audit()), 1)

    def test_uncertain_commit_recovery(self):
        with self.create() as c:
            p = seed(c)
            with patch.object(Journal, "_publish", side_effect=OSError):
                self.assertEqual(send(p)["status"], "UNKNOWN_RESULT")
            self.assertEqual(c.mode, "LOCKED_UNKNOWN")
            self.assertEqual(send(p, "x", event="x")["status"], "UNKNOWN_RESULT")
        with self.reopen() as c:
            p = c.issue("alpha")
            self.assertEqual(send(p)["status"], "APPLIED")
            self.assertEqual(c.snapshot()["cash"], "900")

    def test_failed_audit_rolls_back_then_recovers_conflict(self):
        with self.create() as c:
            p = seed(c)
            send(p)
            def deny_insert(action, table, *args):
                if action == sqlite3.SQLITE_INSERT and table == "audit":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            db = c._w.db
            db.set_authorizer(deny_insert)
            self.assertEqual(send(p, "x", price=D(10))["status"], "UNKNOWN_RESULT")
            db.set_authorizer(None)
            self.assertIsNotNone(db.execute("SELECT pending FROM owner").fetchone()[0])
        with self.reopen() as c:
            self.assertEqual(c.mode, "HALTED")
            self.assertEqual(c.issue("alpha").query("x")["status"], "CONFLICT")

    def test_process_death(self):
        with self.create() as c:
            seed(c)
        for idx, method in enumerate(("_terminal", "_publish")):
            script = """
import os, sys
from test_dc_phase1 import paper_core, Journal, send
with paper_core(sys.argv[1], "L") as c:
    p = c.issue("alpha")
    setattr(Journal, sys.argv[2], lambda *args: os._exit(42))
    send(p, sys.argv[2], event=sys.argv[2])
"""
            proc = subprocess.run([sys.executable, "-c", script, str(self.root), method],
                                  env=dict(os.environ, PYTHONPATH="tests:."), timeout=15)
            self.assertEqual(proc.returncode, 42)
            with self.reopen() as c:
                p = c.issue("alpha")
                self.assertEqual(send(p, method, event=method)["status"], "APPLIED")
                self.assertEqual(c.snapshot()["ledger_seq"], idx + 1)

    def test_wrong_store_and_epoch(self):
        with self.create() as c:
            p = seed(c)
            with self.assertRaises(WriterUnavailable), self.reopen():
                pass
            c._w.db.execute("UPDATE owner SET epoch=epoch+1")
            self.assertEqual(send(p)["status"], "UNKNOWN_RESULT")
        with self.assertRaises(IndexInconsistent), paper_core(self.root, "other"):
            pass

    def test_corruption_fails_closed(self):
        for sql in ("DELETE FROM audit WHERE seq=3", "UPDATE owner SET state=x'00'",
                    "DELETE FROM journal WHERE seq=2", "UPDATE audit SET hash='x'",
                    "UPDATE journal SET outcome=x'00' WHERE seq=2",
                    "PRAGMA user_version=22", "CREATE TABLE extra(x)"):
            with self.subTest(sql=sql), TemporaryDirectory() as folder:
                with paper_core(folder, "L", initial_cash=D(1000)) as c:
                    send(seed(c))
                db = sqlite3.connect(Path(folder) / "paper.db")
                with db:
                    db.execute(sql)
                db.close()
                with self.assertRaises(IndexInconsistent), paper_core(folder, "L"):
                    pass

    def test_read_only_and_backup(self):
        from octavius.dc.inspection import inspect_snapshot
        with self.create() as c, TemporaryDirectory() as folder:
            p = seed(c)
            before = c.snapshot()
            with patch.object(RiskManager, "evaluate", side_effect=AssertionError):
                self.assertEqual(inspect_snapshot(self.root / "paper.db", "L"), before)
            self.assertEqual(c.snapshot(), before)
            paths = [Path(folder) / f"export-{i}.db" for i in range(2)]
            hashes = [c.backup(paths[0])]
            send(p)
            hashes.append(c.backup(paths[1]))
            with self.assertRaises(FileExistsError):
                c.backup(paths[1])
            for i, path in enumerate(paths):
                copy = inspect_snapshot(path, "L")
                self.assertEqual(copy["ledger_seq"], i)
                self.assertEqual(copy["head"], hashes[i])
            self.assertNotEqual(*hashes)
            self.assertEqual(c.mode, "OPEN")

    def test_inconsistent_index_and_direct_unique_constraint(self):
        with self.create() as c:
            p = seed(c)
            send(p)
            db = c._w.db
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("INSERT INTO identity_map SELECT 'wrong',source,event,intent,entry "
                           "FROM identity_map")
        db = sqlite3.connect(self.root / "paper.db")
        with db:
            db.execute("DELETE FROM identity_map")
        db.close()
        with self.assertRaises(IndexInconsistent), self.reopen():
            pass

    def test_halt_racing_submit(self):
        with self.create() as c:
            p = seed(c)
            statuses = race(lambda: send(p), lambda: c.halt("h", "stop"))
            self.assertEqual(statuses[1], "HALTED")
            self.assertIn(statuses[0], ("HALTED", "APPLIED"))
            self.assertEqual(c.snapshot()["ledger_seq"], int(statuses[0] == "APPLIED"))
            self.assertEqual(c.mode, "HALTED")
            self.assertEqual(send(p, "later", event="later")["status"], "HALTED")

    def test_retire_racing_submit(self):
        with self.create() as c:
            p = seed(c)
            d = BASE | dict(intent="attempt")
            p.command("a", "reserve", **d)
            p.command("b", "freeze", **d, **QUOTE)
            results = race(lambda: p.command("c", "submit", **d, **QUOTE),
                           lambda: p.command("d", "retire", **d))
            self.assertIn(results, (["RETIRED", "RETIRED"], ["APPLIED", "ALREADY_FINAL"]))
            self.assertEqual(c.snapshot()["ledger_seq"], int(results[0] == "APPLIED"))

    def test_pre_ingress_denial_and_missing_write(self):
        with self.create() as c:
            p = seed(c)
            with patch.object(Journal, "_ingress", side_effect=OSError), \
                    patch.object(RiskManager, "evaluate", side_effect=AssertionError):
                self.assertEqual(send(p)["status"], "UNKNOWN_RESULT")
        with self.reopen() as c:
            p = c.issue("alpha")
            self.assertEqual(p.query("r")["status"], "UNKNOWN")
            self.assertEqual(send(p)["status"], "APPLIED")

    def test_new_grant_version_required_reopen(self):
        with self.create() as c:
            seed(c)
            self.assertEqual(c.change_part("bad", "alpha", 5, "close")["status"],
                             "GRANT_VERSION_MISMATCH")
            c.change_part("off", "alpha", 2, "close")
        with self.reopen() as c:
            self.assertIsNone(c.issue("alpha"))
            self.assertEqual(c.issue("alpha", read_only=True).query("r")["status"], "UNKNOWN")
            self.assertEqual(c.change_part("undo", "alpha", 3, "rollback")["status"],
                             "PART_CHANGE_DENIED")

    def test_cross_ledger_scope(self):
        with self.create() as a, TemporaryDirectory() as other, \
                paper_core(other, "B", initial_cash=D(1000)) as b:
            pa, pb = seed(a), seed(b)
            one = send(pa)
            self.assertEqual(b._command(pa, "r", "submit", BUY), {"status": "DENIED"})
            a.halt("stop", "ledger A only")
            two = send(pb)
            self.assertEqual(two["status"], "APPLIED")
            self.assertNotEqual(one["fill_id"], two["fill_id"])

    def test_lock_replacement(self):
        with self.create() as c:
            p = seed(c)
            lock = self.root / "writer.lock"
            lock.rename(self.root / "old.lock")
            lock.touch(mode=0o600)
            self.assertEqual(send(p)["status"], "UNKNOWN_RESULT")
            self.assertEqual(c.mode, "LOCKED_UNKNOWN")

    def test_same_request_threads_once(self):
        with self.create() as c:
            p = seed(c)
            start = c.snapshot()
            self.assertEqual(race(*(lambda: send(p) for _ in range(6))), ["APPLIED"] * 6)
            end = c.snapshot()
            self.assertEqual(end["receipt_seq"], start["receipt_seq"] + 1)
            self.assertEqual(end["ledger_seq"], 1)

    def test_changed_policy_refuses_recovery(self):
        with self.create() as c:
            seed(c)
        with patch("octavius.dc.contracts.settings", mode="live", live_trading=True):
            with self.assertRaises(RuntimeError), self.reopen():
                pass

    def test_invalid_numeric_or_time_input(self):
        with self.create() as c:
            p = seed(c)
            before = c.snapshot()
            for value in ("0", "-1", "NaN", "Infinity", "1e-19", "1e19", "1.0000000000000001"):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    send(p, quantity=D(value))
            with self.assertRaises(ValueError):
                send(p, timestamp=T.replace(tzinfo=None))
            with self.assertRaises(ValueError):
                c.observe("bad", T, {"btc": D(1), "BTC": D(2)})
            self.assertEqual(before, c.snapshot())

    def test_no_signal_bar_and_durable_signal(self):
        from octavius.data.models import Bar
        from octavius.dc.runner import DurableIntent, process_bar
        with self.create() as c:
            c.register("g", "alpha", 1, revision="v1", symbols=["BTC"])
            p = c.issue("alpha")
            first = Bar("BTC", T, 100, 100, 100, 100, 1)
            obs, results = process_bar(c, p, "o1", first)
            self.assertEqual((obs["obs_seq"], results), (1, []))
            second = Bar("BTC", T + timedelta(minutes=1), 100, 100, 90, 90, 1)
            intent = DurableIntent("upstream", ("a", "b", "c"), 2, Signal("BTC", "buy", 1))
            self.assertEqual(process_bar(c, p, "o2", second, [intent])[1][0]["status"],
                             "APPLIED")
            self.assertEqual(c.snapshot()["cash"], "910")
        with self.reopen() as c:
            p = c.issue("alpha")
            self.assertEqual(process_bar(c, p, "o2", second, [intent])[1][0]["ledger_seq"], 1)
            self.assertEqual(c.snapshot()["obs_seq"], 2)
            with self.assertRaises(ValueError):
                process_bar(c, p, "o3", second, [Signal("BTC", "buy", 1)])

    def test_price_returning_to_same_value_does_not_revive_observation(self):
        from octavius.data.models import Bar
        from octavius.dc.runner import DurableIntent, process_bar
        with self.create() as c:
            p = seed(c)
            c.observe("change", T, {"BTC": D(90)})
            c.observe("same", T, {"BTC": D(100)})
            bar = Bar("BTC", T, 100, 100, 100, 100, 1)
            i = DurableIntent("late", ("a", "b", "c"), 5, Signal("BTC", "buy", 1))
            self.assertEqual(process_bar(c, p, "obs", bar, [i])[1][0]["status"],
                             "QUOTE_MISMATCH")
            self.assertEqual(c.snapshot()["ledger_seq"], 0)

    def test_observed_peak_survives_rejection(self):
        with self.create() as c:
            p = seed(c, D(50))
            self.assertEqual(send(p, price=D(50))["status"], "APPLIED")
            c.observe("rise", T, {"BTC": D(100)})
            self.assertEqual(send(p, "new", quantity=D(10), event="b")["status"], "RISK_REJECTED")
            self.assertEqual(c.snapshot()["risk_version"], 2)
        with self.reopen() as c:
            self.assertEqual(float.fromhex(c.snapshot()["risk"]["peak"]), 1050)
            self.assertEqual(send(c.issue("alpha"), "retry", event="b")["status"], "RETIRED")

    def test_conflicting_fields(self):
        for field, value in (("quantity", D(2)), ("side", "sell"),
                             ("timestamp", T - timedelta(hours=1)), ("order_id", "y")):
            with self.subTest(field=field), TemporaryDirectory() as root:
                with paper_core(root, "L", initial_cash=D(1000)) as c:
                    p = seed(c)
                    send(p)
                    self.assertEqual(send(p, "x", **{field: value})["status"], "CONFLICT")
                    self.assertEqual(c.snapshot()["ledger_seq"], 1)
                    self.assertEqual(c.mode, "HALTED")

    def test_incomplete_gap_repair_denied(self):
        with self.create() as c:
            p = seed(c)
            send(p)
            morning = T + timedelta(days=1)
            gap = c.observe("missing", morning, {})
            self.assertEqual(c.restore("r", {}, evidence="none")["status"], "RESTORE_DENIED")
            c.observe("full", morning + timedelta(minutes=1), {"BTC": D(80)})
            self.assertEqual(c.mode, "EXIT_ONLY")
            fixed = c.restore("fix", {gap["receipt_seq"]: {"BTC": D(95)}}, evidence="tape")
            self.assertEqual(fixed["status"], "RISK_RESTORED")
            self.assertEqual(float.fromhex(c.snapshot()["risk"]["opening"]), 995)

    def test_store_unavailable_during_halt(self):
        with self.create() as c:
            p = seed(c)
            with patch.object(Journal, "_terminal", side_effect=OSError):
                self.assertEqual(c.halt("stop", "pause")["status"], "UNKNOWN_RESULT")
            self.assertEqual(send(p)["status"], "UNKNOWN_RESULT")
        with self.reopen() as c:
            self.assertEqual(c.mode, "HALTED")
            self.assertEqual(c.control_result("stop")["status"], "HALTED")

    def test_error_persists_and_requires_stopped_then_prepare(self):
        with self.create() as c:
            system = Orchestrator()
            for name in ("strategies", "risk", "data"):
                system.register(name, RiskManager() if name == "risk" else object())
            c.attach(system)
            system.prepare()
            system.start()
            system.fail("operator abort")
            self.assertEqual(c.mode, "HALTED")
            self.assertEqual(system.state.status, SystemStatus.ERROR)
            with self.assertRaises(RuntimeError):
                system.recover()
            c.clear("clear", cause=c.snapshot()["halt"]["receipt"], evidence="review", remedy="fixed")
            system.recover()
            self.assertEqual(system.state.status, SystemStatus.STOPPED)
            with self.assertRaises(RuntimeError):
                system.start()
            system.prepare()
            system.start()
            self.assertEqual(system.state.status, SystemStatus.RUNNING)
            self.assertFalse(any(a[4].startswith("SYSTEM_") for a in c.audit()))

    def test_startup_denied_after_conflict_and_restart(self):
        with self.create() as c:
            c.halt("reason", "operator paused")
        with self.reopen() as c:
            system = Orchestrator()
            for name in ("strategies", "risk", "data"):
                system.register(name, RiskManager() if name == "risk" else object())
            c.attach(system)
            self.assertEqual(system.state.status, SystemStatus.HALTED)
            with self.assertRaises(RuntimeError):
                system.prepare()
            with self.assertRaises(RuntimeError):
                system.start()

    def test_absent_fee_is_not_present_zero(self):
        with self.create() as c:
            p = seed(c)
            self.assertEqual(send(p, fee=D(0))["status"], "UNSUPPORTED_VERSION")
            self.assertEqual(send(p)["status"], "REQUEST_ID_REUSE")
            self.assertEqual(send(p, "unknown", digest_version=99)["status"], "UNSUPPORTED_VERSION")
            self.assertEqual(send(p, "valid")["status"], "APPLIED")
            self.assertEqual(send(p, "null", fee=None)["status"], "UNSUPPORTED_VERSION")
            self.assertEqual(c.mode, "OPEN")

    def test_secondary_alias_cannot_bypass_reservation(self):
        with self.create() as c:
            p = seed(c)
            both = BASE | dict(event="event", intent="dual")
            fid = p.command("a", "reserve", **both)["fill_id"]
            self.assertEqual(send(p)["status"], "RESERVE_MISMATCH")
            self.assertEqual(p.command("b", "freeze", **both, **QUOTE)["status"], "FROZEN")
            self.assertEqual(p.command("c", "submit", **both, **QUOTE)["fill_id"], fid)
            self.assertEqual(p.identity(intent="dual"), p.identity(event="event"))
            self.assertEqual(c.snapshot()["ledger_seq"], 1)

    def test_checkpoint_receipt_death(self):
        with self.create() as c:
            send(seed(c))
            with patch.object(Journal, "_terminal", side_effect=OSError):
                self.assertEqual(c.checkpoint("cp")["status"], "UNKNOWN_RESULT")
        with self.reopen() as c:
            self.assertEqual(c.control_result("cp")["status"], "CHECKPOINTED")
            self.assertEqual(send(c.issue("alpha"))["ledger_seq"], 1)

    def test_frozen_reserved_recovery(self):
        with self.create() as c:
            p = seed(c)
            data = BASE | dict(intent="attempt")
            fid = p.command("a", "reserve", **data)["fill_id"]
            p.command("b", "freeze", **data, **QUOTE)
        with self.reopen() as c:
            p = c.issue("alpha")
            self.assertEqual(p.identity(intent="attempt")["id"], fid)
            self.assertEqual(p.command("new", "freeze", **data, price=D(99),
                                       timestamp=T)["status"], "FROZEN_MISMATCH")
            self.assertEqual(p.command("c", "submit", **data, **QUOTE)["status"], "APPLIED")
            self.assertEqual(c.snapshot()["cash"], "900")

    def test_dirty_halt_sell_and_observe_blocked(self):
        with self.create() as c:
            p = seed(c)
            send(p)
            c.halt("pause", "review")
            before = c.snapshot()
            with patch.object(RiskManager, "evaluate", side_effect=AssertionError):
                self.assertEqual(c.observe("later", T, {})["status"], "HALTED")
                self.assertEqual(send(p, "s", side="sell", event="sell")["status"], "HALTED")
                self.assertEqual(send(p, "b", event="buy")["status"], "HALTED")
                self.assertEqual(p.identity(event="sell")["state"], "UNKNOWN")
            for field in ("ledger_seq", "obs_seq", "risk_version", "cash"):
                self.assertEqual(c.snapshot()[field], before[field])
