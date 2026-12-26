"""Independent byte checks against PR #5 8c017aa9 §3.3 and real v5 stores."""

import hashlib
import json
import sqlite3
import unittest
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from octavius.core._fill_index import IndexInconsistent
from octavius.dc import paper_core, wire
from octavius.dc.contracts import fields, typed
from octavius.dc.journal import Journal

TIME = datetime(2026, 12, 14, tzinfo=UTC)
BASE = dict(symbol_name="BTC", quantity=D("1.00"), side="buy", expires_at=10)
QUOTE = dict(price=D(100), timestamp=TIME)
BUY = BASE | QUOTE | dict(event="E")


def raw(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode()


def sha(value):
    return hashlib.sha256(raw(value)).hexdigest()


def accepted(core, rid):
    return json.loads(core._w.db.execute(
        "SELECT accepted FROM journal WHERE request=?", (rid,)).fetchone()[0])


def read_state(core):
    return json.loads(core._w.db.execute("SELECT state FROM owner").fetchone()[0])


def seed(core):
    core.register("grant", "S", 1, revision="v1", symbols=["BTC"])
    part = core.issue("S")
    core.observe("R", TIME, {" btc ": D("1E+2")})
    return part


class Wire(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))

    def create(self):
        return paper_core(self.root, "L", initial_cash=D(1000))

    def test_design_fixtures(self):
        with self.create() as c:
            c.register("grant", "S", 1, revision="v1", symbols=["BTC"], sides=(), observe=True)
            c.issue("S").command("R", "observe", timestamp=TIME, values={" btc ": D("1E+2")})
            env = accepted(c, "R")[0]
            self.assertEqual(sha(env), "f41df69846526526c4f9bc9a34de8ec33ed84f47b20397a3ec154a5a9beb1611")
            self.assertEqual(sha(env[15]), "2351599b3508f259644caa82f388c5a033699e48d27fbe7b1a66611a0c82bef7")
        empty = wire.projection("L", {k: [] for k in "XQCPWHRLI"})
        self.assertEqual(sha(empty), "98009c39868cdb8c4530e873324e05049b187af3627faec64aeac12c3fb5695c")
        zero = "0" * 64
        event = wire.audit("L", 1, zero, "LEDGER_GENESIS", None, None, 1,
                           ["1"] * 5, ["G"], zero, "1" * 64)
        self.assertEqual(sha(event), "a6002d49f171ae92c59db9cc285a6756b1e651cd286a37a297d382cce89cb969")

    def test_typed(self):
        self.assertEqual(fields({"文": [True, 1, "1", None], "a": {"b": b"\xff"}}),
                         [["a", ["map", [["b", ["bytes", "ff"]]]]],
                          ["文", ["list", [["bool", True], ["int", "1"],
                                          ["str", "1"], ["null", None]]]]])
        self.assertEqual(typed(D("-0.00")), ["dec", "0"])
        self.assertEqual(typed(D("1.21E+4")), ["dec", "12100"])
        self.assertEqual(typed(0.1), ["f64", 0.1.hex()])
        self.assertEqual(typed(TIME), ["utc", "2026-12-14T00:00:00.000000Z"])
        for x in (float("inf"), D("NaN"), "\ud800"):
            with self.assertRaises(ValueError):
                typed(x)
        with self.assertRaises(ValueError):
            wire.projection("L", {})

    def test_actual_state_and_chain(self):
        with self.create() as c:
            p = seed(c)
            prior = read_state(c)
            result = p.command("fill", "submit", **BUY)
            env, _, _, _, fixed, *_ = accepted(c, "fill")
            self.assertEqual(env[6], "3a086b5b5b9d829561ce99277d5d694f6349f99ef5a3c5a188291546bb7968aa")
            self.assertEqual(sha(env[15]), "4f0f129cbd11fe6add216ed359df5e9432da63556cd9a1b470b4c9f4983324ba")
            self.assertEqual(fixed[2:], ["0", "1", "2", "1", "1", "1",
                                        sha(accepted(c, "R")[0][15]), "1", "1", None, None])
            s = read_state(c)
            self.assertEqual(s[:2], ["state/v1", "L"])
            self.assertEqual(s[3], ["1", "900", "0", [["BTC", "1", "100", "1"]]])
            self.assertEqual(s[2][0][8], sha(env[15]))
            self.assertEqual(s[5:8], [[False, None, None], ["1"], ["1", "1", "1"]])
            self.assertEqual(s[10][-1], [["S", "event", "E", "10"]])
            out = ["APPLIED", None, result["fill_id"], "1", "0", "1", "1"]
            self.assertEqual(s[9][1][-1], ["4", "S", "fill", sha(env), sha(fixed), "terminal", out])
            checks = json.loads(c._w.db.execute("SELECT checks FROM owner").fetchone()[0])
            for name, area in zip("ILRHWPCQX", s[2:], strict=True):
                self.assertEqual(checks[0][name], sha(["section/v1", name, area]))
            head = root = "0" * 64
            previous = None
            for i, record, h in c._w.db.execute("SELECT seq,record,hash FROM audit ORDER BY seq"):
                event = json.loads(record)
                self.assertEqual(record, raw(event))
                self.assertEqual(h, sha(event))
                self.assertEqual(event[:4], ["audit/v1", "L", str(i), head])
                if previous == event[5] or i == 1:
                    self.assertEqual(event[10], root)
                previous = event[5]
                head, root = h, event[11]
            self.assertEqual((head, root), (c.snapshot()["head"], sha(s)))
            applied, terminal = c.audit()[-2:]
            self.assertEqual(applied[9], [sha(env[15]), "1", "0", "1"])
            self.assertEqual(terminal[9], [sha(env), out])
            s[9][1][-1][-2:] = ["pending", None]
            prior[9][0] = "4"
            prior[9][1].append(s[9][1][-1])
            self.assertEqual(applied[10], sha(prior))
            self.assertEqual(applied[11], sha(s))
            self.assertNotEqual(terminal[10], terminal[11])

    def test_conflict_then_halt_then_clear(self):
        with self.create() as c:
            p = seed(c)
            p.command("first", "submit", **BUY)
            p.command("dup", "submit", **BUY)
            duplicate = c.audit()[-2]
            self.assertEqual(duplicate[10], duplicate[11])
            p.command("conflict", "submit", **(BUY | dict(price=D(99))))
            conflict, halt, terminal = c.audit()[-3:]
            self.assertEqual(conflict[9], [sha(accepted(c, k)[0][15]) for k in ("first", "conflict")])
            self.assertEqual(conflict[10], conflict[11])
            self.assertEqual(halt[9], ["CONFLICT"])
            self.assertNotEqual(halt[10], halt[11])
            self.assertEqual(halt[11], terminal[10])
            cause = c.snapshot()["halt"]["receipt"]
            c.clear("clear", cause=cause, evidence="checked", remedy="removed")
            a = accepted(c, "clear")
            self.assertEqual(a[0][4], "clear_halt")
            self.assertEqual(a[0][15], [str(cause), sha(a[10])])
            self.assertEqual(a[4][-1], sha(a[10]))
            self.assertEqual(c.audit()[-2][9], a[0][15])

    def test_reserved_defaults_and_retries(self):
        with self.create() as c:
            p = seed(c)
            args = BASE | dict(intent="i")
            first = p.command("early", "submit", **args, **QUOTE)
            fid = p.command("reserve", "reserve", **args)["fill_id"]
            freeze = p.command("freeze", "freeze", **args, **QUOTE)
            submitted = p.command("submit", "submit", **args, **QUOTE)
            self.assertIsNone(accepted(c, "freeze")[0][6])
            self.assertIsNone(accepted(c, "freeze")[0][15][1])
            self.assertIsNone(accepted(c, "submit")[0][13])
            self.assertEqual(accepted(c, "submit")[4][11], str(freeze["receipt_seq"]))
            self.assertEqual(submitted["fill_id"], fid)
            c.observe("new", TIME, {"BTC": D(99)})
            for key, op, original in (("early", "submit", first), ("freeze", "freeze", freeze),
                                      ("submit", "submit", submitted)):
                self.assertEqual(p.command(key, op, **args, **QUOTE), original)

    def test_unknown_and_bounds(self):
        with self.create() as c:
            p = seed(c)
            before = c.snapshot()
            for version in (0, True, 2**63, 1.0):
                with self.assertRaises(ValueError):
                    p.command("bad", "submit", **BUY, version=version)
            self.assertEqual(before, c.snapshot())
            p.command("future", "submit", **BUY, version=7)
            env = accepted(c, "future")[0]
            self.assertEqual(env[11:13], ["7", "2"])
            self.assertIn(["price", ["dec", "100"]], env[15])
            p.command("fee", "submit", **BUY, fee=D("0.10"))
            self.assertEqual(accepted(c, "fee")[0][-1], [["fee", ["dec", "0.1"]]])

    def test_pending_restart(self):
        with self.create() as c:
            p = seed(c)
            with patch.object(Journal, "_terminal", side_effect=OSError):
                p.command("pending", "submit", **BUY)
            row = read_state(c)[9][1][-1]
            self.assertEqual(row[-2:], ["pending", None])
        with paper_core(self.root, "L") as c:
            self.assertEqual(read_state(c)[9][1][3][:5], row[:5])
            self.assertEqual(c.issue("S").query("pending")["status"], "APPLIED")
            self.assertEqual(c.snapshot()["ledger_seq"], 1)

    def test_reject_v3(self):
        with self.create():
            pass
        with closing(sqlite3.connect(self.root / "paper.db")) as db:
            db.execute("PRAGMA user_version=3")
            with self.assertRaises(IndexInconsistent), paper_core(self.root, "L"):
                pass
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (3,))

    def test_corrupt_section(self):
        with self.create() as c:
            seed(c)
        with closing(sqlite3.connect(self.root / "paper.db")) as db:
            db.execute("UPDATE owner SET checks=?", (b"[]",))
            db.commit()
        with self.assertRaises(IndexInconsistent), paper_core(self.root, "L"):
            pass
