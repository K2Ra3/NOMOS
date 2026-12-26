"""Trusted host control plane and source-scoped PAPER capabilities."""

import json
import os
from contextlib import contextmanager
from copy import deepcopy
from decimal import Decimal
from threading import RLock

from octavius.core._fill_identity import _positive, checked_text
from octavius.core._fill_index import WriterUnavailable
from octavius.core.state import SystemStatus
from octavius.strategies.signal import Signal

from .contracts import (COST_POLICY, OPERATOR, counter, positive, observation, policy, prices,
                        symbol, trade)
from .inspection import export
from .journal import journal
from .model import key


def _source(name):
    if checked_text(name) == OPERATOR:
        raise ValueError("reserved control namespace")
    return name


class Part:
    """Opaque host-issued object. The journal never stores this capability."""

    __slots__ = ("__runtime",)

    def __init__(self, runtime):
        self.__runtime = runtime

    def command(self, request, op, **fields):
        return self.__runtime._command(self, request, op, fields)

    def query(self, request):
        return self.__runtime._query(self, request)

    def identity(self, *, event=None, intent=None):
        return self.__runtime._identity(self, event, intent)


class Core:
    """Give only Part instances to producers. Keep this object in the host."""

    def __init__(self, writer):
        self._w = writer
        self._lock = RLock()
        self._caps = {}
        self._system = None
        self._closed = False

    @property
    def epoch(self):
        return self._w.epoch

    def _check_process(self):
        if self._w.pid != os.getpid():
            raise WriterUnavailable("inherited runtime")

    @property
    def mode(self):
        self._check_process()
        with self._lock:
            if self._closed:
                return "CLOSED"
            return "LOCKED_UNKNOWN" if self._w.locked else self._w.model.mode

    def health_check(self):
        return self.mode in ("OPEN", "EXIT_ONLY")

    def attach(self, system):
        """Register as the execution module before prepare. No implicit start."""
        self._check_process()
        with self._lock:
            if self._system is not None:
                raise RuntimeError("already attached")
            system.bind_execution(self)
            self._system = system
            self._sync()

    def lifecycle_lock(self):
        self._check_process()
        return self._lock

    def lifecycle(self, target, transition):
        """Serialize orchestrator admission and runtime visibility with trading."""
        self._check_process()
        with self._lock:
            if not self.health_check():
                raise RuntimeError("execution unavailable")
            # Presentation state belongs to the orchestrator. Only real
            # control decisions (halt, clear, etc.) enter the journal.
            transition()

    def _sync(self):
        if self._system is None:
            return
        state = self._system.state
        if self.mode == "CLOSED" and state.status == SystemStatus.RUNNING:
            state.halt("DC session closed")
        elif self.mode == "LOCKED_UNKNOWN":
            state.fail("DC execution unavailable")
        elif self.mode == "HALTED" and state.status != SystemStatus.ERROR:
            state.halt(self._w.model.halt["reason"])

    def request_halt(self, reason):
        """Orchestrator hook. No global acknowledgement on an uncertain commit."""
        checked_text(reason)
        with self._guarded():
            result = self._w.internal("halt", {"reason": reason})
            self._sync()
            return result["status"] in ("HALTED", "ALREADY_HALTED")

    @contextmanager
    def _guarded(self):
        self._check_process()
        with self._lock:
            if self._closed or self._w.locked:
                raise WriterUnavailable("closed or uncertain paper authority")
            try:
                self._w.check()
                yield
            except BaseException:
                self._w.locked = True
                self._sync()
                raise

    def snapshot(self):
        with self._guarded():
            return dict(deepcopy(self._w.model.snapshot()), epoch=self.epoch,
                        receipt_seq=self._w.count, audit_seq=self._w.audits,
                        head=self._w.head)

    def audit(self):
        with self._guarded():
            return [json.loads(raw) for raw, in self._w.db.execute(
                "SELECT record FROM audit ORDER BY seq")]

    def issue(self, source, *, read_only=False):
        """Operator-only. Replacement/closure invalidates existing write handles."""
        _source(source)
        if type(read_only) is not bool:
            raise ValueError("explicit boolean required")
        with self._guarded():
            grant = self._w.model.grants.get(source)
            if not grant or not (grant["active"] or read_only):
                return None
            part = Part(self)
            self._caps[part] = (source, None if read_only else grant["generation"])
            return part

    def _trusted_result(self, source, request):
        if self._closed:
            return dict(status="UNKNOWN_RESULT")
        try:
            self._w.check()
            found = self._w.lookup(source, request)
            if found:
                return found[1]
            return dict(status="UNKNOWN_RESULT" if self._w.locked else "UNKNOWN")
        except Exception:
            self._w.locked = True
            self._sync()
            return dict(status="UNKNOWN_RESULT")

    def _query(self, cap, request):
        checked_text(request)
        self._check_process()
        with self._lock:
            if cap not in self._caps:
                return dict(status="DENIED")
            return self._trusted_result(self._caps[cap][0], request)

    def _identity(self, cap, event, intent):
        if (event is None) == (intent is None):
            raise ValueError("provide exactly one durable key")
        value = checked_text(event if event is not None else intent)
        with self._guarded():
            if cap not in self._caps:
                return dict(status="DENIED")
            source = self._caps[cap][0]
            m = self._w.model
            fid = m.alias.get(key(source, "event" if event else "intent", value))
            return deepcopy(m.identities.get(fid, dict(state="UNKNOWN")))

    def _command(self, cap, request, op, fields):
        self._check_process()
        with self._lock:
            if cap not in self._caps or self._caps[cap][1] is None:
                return dict(status="DENIED")
            source, generation = self._caps[cap]
            source_grant = self._w.model.grants[source]
            if not source_grant["active"] or generation != source_grant["generation"]:
                return dict(status="DENIED")
            if op == "observe":
                args = dict(quote=observation(source, **fields))
            elif op in ("submit", "reserve", "freeze", "retire"):
                # An unsupported payload is recordable only inside an
                # established symbol/side grant. Never infer a future privilege.
                if (fields.get("version", 1), fields.get("digest_version", 2)) != (1, 2):
                    try:
                        name = symbol(fields.get("symbol_name"))
                        side = checked_text(fields.get("side")).strip().lower()
                    except ValueError:
                        return dict(status="DENIED")
                    if name not in source_grant["symbols"] or side not in source_grant["sides"]:
                        return dict(status="DENIED")
                args = trade(self._w.model.ledger, source, op, **fields)
            else:
                return dict(status="DENIED")
            return self._send(source, generation, request, op, args)

    def _send(self, source, generation, request, op, args):
        checked_text(request)
        self._check_process()
        with self._lock:
            if not self._w.model.permitted(source, generation, op, args):
                return dict(status="DENIED")
            if self._closed or self._w.locked:
                return dict(status="UNKNOWN_RESULT")
            try:
                with self._guarded():
                    if (source != OPERATOR and self._system and self.mode != "HALTED"
                            and self._system.state.status != SystemStatus.RUNNING
                            and not self._w.lookup(source, request)):
                        return dict(status="NOT_RUNNING")
                    result = self._w.write(source, request, op, args, generation)
                    self._sync()
                    return result
            except Exception:
                if not self._w.locked:
                    raise
                return dict(status="UNKNOWN_RESULT")

    def register(self, request, name, generation, *, revision, symbols,
                 sides=("buy", "sell"), observe=False):
        if isinstance(symbols, str) or isinstance(sides, str):
            raise ValueError("expected symbol and side collections")
        symbols, sides = tuple(symbols), tuple(sides)
        if (type(observe) is not bool or not symbols or bool(sides) == observe
                or not set(sides) <= {"buy", "sell"}):
            raise ValueError("quote providers require sides=(), traders cannot observe")
        args = dict(name=_source(name), generation=positive(generation),
                    revision=checked_text(revision), symbols=sorted({symbol(s) for s in symbols}),
                    sides=sorted(set(sides)), observe=observe)
        return self._send(OPERATOR, 0, request, "register", args)

    def change_part(self, request, name, generation, action):
        if action not in ("close", "rollback"):
            raise ValueError("close or rollback required")
        return self._send(OPERATOR, 0, request, action,
                          dict(name=_source(name), generation=positive(generation)))

    def observe(self, request, timestamp, values):
        return self._send(OPERATOR, 0, request, "observe",
                          dict(quote=observation(OPERATOR, timestamp, values)))

    def halt(self, request, reason):
        return self._send(OPERATOR, 0, request, "halt", dict(reason=checked_text(reason)))

    def clear(self, request, *, cause, evidence, remedy):
        return self._send(OPERATOR, 0, request, "clear",
                          dict(cause=counter(cause), evidence=checked_text(evidence),
                               remedy=checked_text(remedy), epoch=self.epoch))

    def restore(self, request, fixes, *, evidence):
        patches = sorted([[counter(n), prices(p)] for n, p in fixes.items()])
        return self._send(OPERATOR, 0, request, "restore",
                          dict(fixes=patches, evidence=checked_text(evidence)))

    def checkpoint(self, request):
        return self._send(OPERATOR, 0, request, "checkpoint", dict(closing=False))

    def backup(self, destination):
        """Never replace an existing export or silently switch the active ledger."""
        self._check_process()
        with self._lock:
            with self._guarded():
                result = self._w.internal("checkpoint", {"closing": False})
            if result["status"] != "CHECKPOINTED":
                raise RuntimeError("checkpoint denied")
            return export(self._w, destination)

    def control_result(self, request):
        checked_text(request)
        self._check_process()
        with self._lock:
            return self._trusted_result(OPERATOR, request)

    def _close(self):
        self._check_process()
        with self._lock:
            try:
                if not self._w.locked:
                    self._w.internal("checkpoint", {"closing": True})
            finally:
                self._closed = True
                self._sync()


def execute_signal(part, request_ids, intent_id, signal, expires_at, timestamp, price,
                   *, observed_at=None):
    """Host supplies three durable request keys and a durable upstream intent."""
    if not isinstance(signal, Signal):
        raise TypeError("expected Signal")
    reserve, freeze, submit = request_ids
    if len({reserve, freeze, submit}) != 3:
        raise ValueError("distinct durable request ids required")
    args = dict(intent=intent_id, quantity=Decimal(str(signal.quantity)),
                symbol_name=signal.symbol, side=signal.side, expires_at=expires_at)
    first = part.command(reserve, "reserve", **args)
    if first["status"] != "RESERVED":
        return first
    args.update(price=price, timestamp=timestamp, fill_id=first["fill_id"])
    frozen = part.command(freeze, "freeze", observed_at=observed_at, **args)
    if frozen["status"] != "FROZEN":
        return frozen
    return part.command(submit, "submit", freeze_ref=frozen["receipt_seq"], **args)


@contextmanager
def paper_core(directory, ledger, *, initial_cash=None, positions=(), cost_policy=None,
               _settled=None):
    """Open a v5 PAPER store, raising WriterConflict if its writer is busy.

    Explicit creation requires initial_cash.
    """
    policy()
    checked_text(ledger)
    initial = None
    if initial_cash is not None:
        cash = "0" if type(initial_cash) is Decimal and initial_cash.is_zero() else _positive(initial_cash)
        rows = [[symbol(name), _positive(qty), _positive(avg)] for name, qty, avg in positions]
        if len({r[0] for r in rows}) != len(rows):
            raise ValueError("duplicate initial position")
        initial = dict(cash=cash, positions=rows)
        if cost_policy is not None:
            if cost_policy != COST_POLICY:
                raise ValueError("unsupported cost policy")
            initial["cost_policy"] = cost_policy
    elif positions or cost_policy is not None:
        raise ValueError("positions only at creation")
    with journal(directory, ledger, initial, settled=_settled) as writer:
        if writer is None:
            yield None  # verified retry, still under exclusive ownership
            return
        runtime = Core(writer)
        try:
            yield runtime
        finally:
            runtime._close()
