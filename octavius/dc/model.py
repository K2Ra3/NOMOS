"""Deterministic transitions. Only run on a private copy after ingress commits."""

from datetime import datetime
from decimal import (Context, Decimal, DivisionByZero, InvalidOperation, Overflow,
                     ROUND_HALF_EVEN, localcontext)
from math import isfinite

from octavius.core._fill_identity import derived_id
from octavius.core._fill_index import IndexInconsistent
from octavius.execution.executor import SimulatedExecutor
from octavius.portfolio import Fill, Portfolio


from .contracts import COST_POLICY, LIMITS, OPERATOR, VERSION, digest, encode, policy, same


def arithmetic():
    return localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN,
                                Emin=-999999, Emax=999999, clamp=0,
                                traps=[InvalidOperation, DivisionByZero, Overflow]))


def require(ok):
    if not ok:
        raise IndexInconsistent("paper history inconsistent")


def key(source, kind, value):
    return encode([source, kind, value]).decode()


def amount(value):
    if not value:
        return "0"
    v = format(value, "f")
    return v.rstrip("0").rstrip(".") if "." in v else v


def matches_history(stored, ledger, candidate):
    """Compare a known-ledger historical fixture without migrating its bytes."""
    require(stored[0] in ("1", "2") and stored[1] == "1")
    if candidate[:3] != ["2", "1", ledger] or candidate[-1] != "ABSENT":
        return False
    if stored[0] == "1":
        require(len(stored) == 12)
        return same(stored, ["1", "1", *candidate[3:-1]])
    return same(stored, candidate)


class Model:
    def __init__(self, ledger, initial):
        self.cost_policy = initial.get("cost_policy")
        require(self.cost_policy in (None, COST_POLICY))
        self.ledger = ledger
        self.session_id = digest(["risk-session/v1", ledger, initial])
        self.book = Portfolio.from_genesis(Decimal(initial["cash"]), initial["positions"])
        self.order = {}
        for n, (name, qty, avg) in enumerate(initial["positions"], 1):
            require(name not in self.order)
            self.order[name] = n
        self.origin_count = len(self.order)
        self.identities = {}
        self.alias = {}
        self.deadlines = {}
        self.grants = {}
        self.halt = None
        self.seq = self.obs = self.rv = self.control = 0
        self.quote = None
        self.quote_receipt = 0
        self.risk = dict(start=None, peak=None, day=None, opening=None)
        self.gaps = []
        self.catchup = []
        self.checkpoint = 0
        self.quarantine = None
        self.metrics = None

    @property
    def mode(self):
        if self.halt:
            return "HALTED"
        return "EXIT_ONLY" if self.gaps or self.quarantine else "OPEN"

    def holdings(self):
        return [amount(self.book.cash), [
            [p.symbol, amount(p.quantity)] for p in self.book.positions.values()]]

    def snapshot(self):
        positions = [[p.symbol, amount(p.quantity), amount(p.average_price),
                      self.order[p.symbol]] for p in self.book.positions.values()]
        return dict(**({"cost_policy": self.cost_policy} if self.cost_policy else {}),
                    ledger=self.ledger, session_id=self.session_id, version=VERSION, limits=[v.hex() for v in LIMITS],
                    mode=self.mode, ledger_seq=self.seq, obs_seq=self.obs,
                    risk_version=self.rv, cash=amount(self.book.cash),
                    realized=amount(self.book.realized_pnl), positions=positions,
                    identities=self.identities, aliases=self.alias, grants=self.grants,
                    deadlines=self.deadlines, halt=self.halt, quote=self.quote,
                    quote_receipt=self.quote_receipt, risk=self.risk, gaps=self.gaps,
                    catchup=self.catchup, quarantine=self.quarantine, control=self.control, checkpoint=self.checkpoint)

    def permitted(self, source, generation, op, args):
        if source == OPERATOR:
            return op in ("register", "close", "rollback", "halt", "clear",
                          "checkpoint", "observe", "restore", "session", "genesis")
        grant = self.grants.get(source)
        if not grant or not grant["active"] or generation != grant["generation"]:
            return False
        if op == "observe":
            return (grant["observe"] and not grant["sides"] and bool(args["quote"][-1])
                    and all(k in grant["symbols"] for k, _ in args["quote"][-1]))
        if grant["observe"]:
            return False
        if op not in ("reserve", "freeze", "submit", "retire"):
            return False
        r = args["reserve"]
        return (r[1:3] == [self.ledger, source] and r[5] in grant["symbols"]
                and r[6] in grant["sides"])

    def transition(self, source, op, data, n, random_id):
        self.events = []
        self.metrics = None
        self.n = n
        with arithmetic() as ctx:
            if self.cost_policy:
                ctx.prec = 64
            if op in ("reserve", "freeze", "submit", "retire"):
                out = self._trade(source, op, data, random_id)
            else:
                out = self._manage(op, data)
        if not self.events and out["status"] not in ("RESERVED", "FROZEN", "OBS_DUPLICATE"):
            self.events.append("FILL_REJECTED_UNBOUND")
        self.events.append("RECEIPT_TERMINAL")
        return out

    def result(self, status, rec=None, reason=None):
        return dict(status=status, reason=reason, fill_id=rec and rec["id"],
                    ledger_seq=rec and rec.get("seq"), realized=rec and rec.get("pnl"),
                    obs_seq=self.obs, risk_version=self.rv, receipt_seq=self.n)

    def _manage(self, op, a):
        if op in ("register", "close", "rollback"):
            name = a["name"]
            old = self.grants.get(name)
            version = old["generation"] if old else 0
            if version + 1 != a["generation"]:
                return self.result("GRANT_VERSION_MISMATCH")
            if op == "register":
                if old and old["observe"] != a["observe"]:
                    return self.result("PART_CHANGE_DENIED")
                new = dict(a, active=True)
            elif op == "close" and old and old["active"]:
                new = dict(old, active=False, generation=version + 1)
            elif op == "rollback" and old and old.get("previous") and not old["active"]:
                new = dict(old["previous"], generation=version + 1)
            else:
                return self.result("PART_CHANGE_DENIED")
            # Rollback only restores a previously active configuration, never money.
            if op != "close":
                previous = old if old and old["active"] else None
                new["previous"] = ({k: v for k, v in previous.items() if k != "previous"}
                                   if previous else None)
            self.grants[name] = new
            self.events.append("SOURCE_CHANGED")
            self.control = self.n
            return self.result("SOURCE_CHANGED")
        if op == "halt":
            if self.halt:
                return self.result("ALREADY_HALTED")
            self._stop(a["reason"])
            return self.result("HALTED")
        if op == "clear":
            if not self.halt:
                return self.result("NOT_HALTED")
            if (a["cause"] != self.halt["receipt"] or not a["evidence"].strip()
                    or not a["remedy"].strip()):
                return self.result("CLEAR_DENIED")
            self.halt = None
            self.control = self.n
            self.events.append("HALT_CLEARED")
            return self.result("HALT_CLEARED")
        if op in ("genesis", "session", "checkpoint"):
            if op == "checkpoint" and (self.gaps or self.quarantine):
                return self.result("CHECKPOINT_DENIED")
            if op == "session" and a.get("damage"):
                self.quarantine = self.n
                self.rv += 1
                self.events.append("RISK_GAP")
            self.control = self.n
            if op == "checkpoint":
                self.checkpoint = self.n
                self.events.append("CHECKPOINT")
                if a["closing"]:
                    self.events.append("SESSION_STATE")
                return self.result("CHECKPOINTED")
            self.events.append("LEDGER_GENESIS" if op == "genesis" else "SESSION_STATE")
            return self.result("INITIALIZED" if op == "genesis" else "RECOVERED")
        if self.halt:
            return self.result("HALTED")
        if op == "restore":
            return self._restore(a)
        require(op == "observe")
        q = a["quote"]
        last = self.catchup[-1][1] if self.catchup else self.quote
        if last and q[1] < last[1]:
            return self.result("TIME_REGRESSION")
        if same(q, self.quote) and self.quote_receipt > self.gap_floor:
            return self.result("OBS_DUPLICATE")
        prices = dict(q[-1])
        failed = any(not prices.get(s) for s in self.book.positions)
        if failed or self.gap_floor:
            self.catchup.append([self.n, q, self.holdings()])
        self.rv += 1
        if failed:
            self.gaps.append(self.n)
            self.events.append("RISK_GAP")
            return self.result("VALUATION_FAILED")
        if not self.gap_floor:
            self._mark(self.risk, q[1], self.book.equity(self._prices(prices)))
        self.quote, self.quote_receipt = q, self.n
        self.obs += 1
        self.events.append("RISK_OBSERVED")
        return self.result("OBSERVED")

    def _stop(self, reason):
        self.halt = dict(reason=reason, receipt=self.n)
        self.control = self.n
        self.events.append("SUBMISSION_HALTED")

    @staticmethod
    def _prices(values):
        return {k: Decimal(v) for k, v in values.items() if v is not None}

    @staticmethod
    def _mark(risk, time, value):
        require(isfinite(value))
        if risk["start"] is None:
            risk["start"] = value.hex()
        if risk["day"] != time[:10]:
            risk.update(day=time[:10], opening=value.hex())
        risk["last"] = time
        risk["peak"] = max(value, float.fromhex(risk["peak"] or "0")).hex()

    @property
    def gap_floor(self):
        return max(self.quarantine or 0, self.gaps[-1] if self.gaps else 0)

    def _restore(self, a):
        fixes = dict(a["fixes"])
        risk = self.risk.copy()
        last = None
        if not self.gap_floor or sorted(fixes) != self.gaps or not a["evidence"].strip():
            return self.result("RESTORE_DENIED")
        for seq, q, (cash, positions) in self.catchup:
            values = dict(q[-1])
            missing = {s for s, _ in positions if not values.get(s)}
            patch = dict(fixes.get(seq, []))
            if (missing != patch.keys() or not all(patch.values())
                    or (last and q[1] < last)):
                return self.result("RESTORE_DENIED")
            values.update(patch)
            total = sum(Decimal(qty) * Decimal(values[s]) for s, qty in positions)
            self._mark(risk, q[1], float(Decimal(cash) + total))
            last = q[1]
        if self.quote_receipt <= self.gap_floor:
            return self.result("RESTORE_DENIED")
        self.quarantine = None
        self.risk, self.gaps, self.catchup = risk, [], []
        self.rv += 1
        self.events.append("RISK_RESTORED")
        return self.result("RISK_RESTORED")

    def _trade(self, source, op, a, random_id):
        if a["version"] != 1 or a["digest_version"] != 2 or a["extensions"]:
            return self.result("UNSUPPORTED_VERSION")
        r, c = a["reserve"], a["candidate"]
        intent, event, name, side, qty, _, deadline = r[3:]
        keys = [key(source, kind, value) for kind, value in
                (("intent", intent), ("event", event)) if value is not None]
        if any(self.deadlines.get(k, deadline) != deadline for k in keys):
            return self.result("DEADLINE_MISMATCH")
        found = {self.alias[k] for k in keys if k in self.alias}
        if len(found) > 1:
            # The durable maps are consistent. The caller paired unrelated keys.
            return self.result("RESERVE_MISMATCH")
        if a["fill_id"] is not None and a["fill_id"] not in found:
            return self.result("IDENTITY_MISMATCH")
        for k in keys:
            self.deadlines[k] = deadline
        rec = self.identities[next(iter(found))] if found else None
        if rec:
            if rec["state"] == "TOMBSTONED":
                return self.result("RETIRED", rec, rec["reason"])
            if rec["state"] != "RESERVED":
                if op == "submit":
                    if matches_history(rec["payload"], self.ledger, c):
                        self.events.append("FILL_DUPLICATE_OBSERVED")
                        return self.result("DUPLICATE", rec, rec["state"])
                    self.events.append("FILL_CONFLICT_DETECTED")
                    if not self.halt:
                        self._stop("CONFLICT")
                    return self.result("CONFLICT", rec)
                if op != "reserve":
                    return self.result("ALREADY_FINAL", rec)
                if not rec["reserve"][3]:
                    return self.result("NOT_RESERVED_PATH")
            if not same(rec["reserve"], r):
                return self.result("RESERVE_MISMATCH")
            if op == "reserve" and rec["state"] != "RESERVED":
                return self.result("RESERVED", rec)
            if c and rec["payload"] and not same(rec["payload"], c):
                return self.result("FROZEN_MISMATCH")
            if a["freeze_ref"] is not None and a["freeze_ref"] != rec.get("freeze_ref"):
                return self.result("FROZEN_MISMATCH")
        if self.halt:
            return self.result("HALTED")
        if not self.quote:
            return self.result("NO_OBSERVATION")
        if not rec and intent and op != "reserve":
            return self.result("UNRESERVED_IDENTITY")
        if op == "retire":
            return self._retire(rec, "RETIRED")
        if self.gap_floor and side == "buy" and op != "submit":
            return self.result("EXIT_ONLY_DENIED")
        expired = self.obs > int(deadline)
        if expired and op == "reserve" and not rec:
            return self.result("EXPIRED")
        if rec and op != "reserve":
            if expired:
                return self._retire(rec, "EXPIRED")
            if rec.get("frozen_obs", self.obs) != self.obs:
                return self._retire(rec, "STALE_FROZEN")
            if op == "submit" and not rec["payload"]:
                return self.result("NOT_FROZEN")
        prices = dict(self.quote[-1])
        if self.gap_floor and side == "sell" and not expired:
            position = self.book.get_position(name)
            if not position or Decimal(qty) > position.quantity:
                return self.result("EXIT_RESTRICTION")
            if op != "reserve" and (self.quote_receipt <= self.gap_floor
                                    or not prices.get(name)):
                return self.result("EXIT_PRICE_UNAVAILABLE")
        # Resolve retries/conflicts above, but never bind a new direct fill
        # or run risk on a price supplied independently of this observation.
        if op == "submit" and not expired and (
                c[11] != prices.get(name) or c[12] != self.quote[1]):
            return self.result("QUOTE_MISMATCH")
        if not rec:
            fid = random_id if intent else derived_id(self.ledger, source, event)
            if not fid or fid in self.identities:
                return self.result("IDENTITY_MISMATCH")
            rec = dict(id=fid, reserve=r, payload=None, state="RESERVED")
            self.identities[fid] = rec
            for k in keys:
                self.alias[k] = fid
            if op == "reserve":
                self.events.append("IDENTITY_RESERVED")
            else:
                rec["payload"] = c
        if op == "reserve":
            return self.result("RESERVED", rec)
        if expired:
            return self._retire(rec, "EXPIRED")
        if op == "freeze":
            if not rec["payload"]:
                if (a["observed_at"] not in (None, self.obs)
                        or c[11] != prices.get(name) or c[12] != self.quote[1]):
                    return self.result("QUOTE_MISMATCH")
                rec.update(payload=c, frozen_obs=self.obs, freeze_ref=self.n)
                self.events.append("CANDIDATE_FROZEN")
            return self.result("FROZEN", rec)
        if side == "buy":
            if self.gap_floor or any(not prices.get(k) for k in self.book.positions):
                return self._retire(rec, "RISK_REJECTED", "incomplete valuation")
            decision = self._evaluate(qty, c[11], prices)
            if not decision.approved:
                return self._retire(rec, "RISK_REJECTED", decision.reason)
        expense = Decimal(0)
        if self.cost_policy:
            unit = Decimal(qty) * Decimal(c[11]) / 10000
            charges = [unit * bps for bps in (10, 2, 3)]
            expense = sum(charges)
        fill = Fill(name, side, Decimal(qty), Decimal(c[11]), datetime.fromisoformat(c[12]),
                    expense=expense)
        try:
            realized = SimulatedExecutor._post(self.book, fill)
        except ValueError as exc:
            rec.update(state="REJECTED_BOUND", reason=str(exc))
            self.events.append("FILL_REJECTED_BOUND")
            return self.result("REJECTED_BOUND", rec, str(exc))
        self.seq += 1
        if self.book.get_position(name):
            self.order.setdefault(name, self.origin_count + self.seq)
        else:
            self.order.pop(name)
        if self.cost_policy:
            rec["charges"] = [amount(value) for value in charges]
            rec["receipt"] = self.n
        rec.update(state="APPLIED", seq=self.seq, pnl=amount(realized))
        self.events.append("FILL_APPLIED")
        return self.result("APPLIED", rec)

    def _retire(self, rec, status, reason=None):
        rec.update(state="TOMBSTONED", reason=reason or status)
        self.events.append("IDENTITY_TOMBSTONED")
        return self.result(status, rec, rec["reason"])

    def _evaluate(self, qty, price, prices):
        values = self._prices(prices)
        equity = self.book.equity(values)
        peak = float.fromhex(self.risk["peak"])
        if equity > peak:
            self.risk["peak"] = equity.hex()
            self.rv += 1
            peak = equity
        args = [equity, equity - float.fromhex(self.risk["opening"]),
                (peak - equity) / peak if peak else 0.0,
                float(qty) * float(price), self.book.total_exposure(values)]
        self.metrics = [x.hex() for x in args] + [self.book.open_positions]
        return policy().evaluate(*args, open_positions=self.book.open_positions)
