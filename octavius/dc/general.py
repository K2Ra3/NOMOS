"""Trusted, synchronous computation. No storage, trading or ambient data access."""

import re
from collections.abc import Callable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Lock
from types import MappingProxyType

MAX_PARTS = 7
MAX_BYTES = 65536
MAX_INPUTS = 16


def _name(value):
    if type(value) is not str or not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", value):
        raise ValueError("invalid channel or part name")
    return value


def _payload(value):
    if type(value) is not bytes or len(value) > MAX_BYTES:
        raise ValueError("expected bounded bytes")
    return value


@dataclass(frozen=True, slots=True)
class Weapon:
    """Each part publishes one channel under its own name."""

    name: str
    compute: Callable[[Mapping[str, bytes]], bytes]
    reads: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Result:
    name: str
    status: str
    output: bytes | None = None


class Host:
    """Operator owns the graph. Parts receive only their granted input values."""

    def __init__(self, inputs: tuple[str, ...] = ()):
        if type(inputs) is not tuple or len(inputs) > MAX_INPUTS:
            raise ValueError("invalid inputs")
        self._inputs = frozenset(_name(i) for i in inputs)
        if len(self._inputs) != len(inputs):
            raise ValueError("duplicate input")
        self._parts: dict[str, Weapon] = {}
        self._busy = Lock()

    @contextmanager
    def _exclusive(self):
        if not self._busy.acquire(False):
            raise RuntimeError("host busy")
        try:
            yield
        finally:
            self._busy.release()

    def mount(self, part: Weapon, *, grants: tuple[str, ...] = ()):
        with self._exclusive():
            if type(part) is not Weapon or not callable(part.compute):
                raise ValueError("invalid weapon")
            name = _name(part.name)
            available = self._inputs.union(self._parts)
            if name in available or len(self._parts) >= MAX_PARTS:
                raise ValueError("channel occupied or capacity exhausted")
            for channels in (part.reads, grants):
                if type(channels) is not tuple or len(channels) > MAX_INPUTS + MAX_PARTS:
                    raise ValueError("invalid channel list")
                if len({_name(i) for i in channels}) != len(channels):
                    raise ValueError("duplicate channel")
            if not set(part.reads) <= set(grants) <= available:
                raise PermissionError("unknown or ungranted channel")
            # Bind a copy. Only earlier producers exist, so cycles are impossible.
            self._parts[name] = Weapon(name, part.compute, part.reads)

    def _check_removal(self, name):
        if _name(name) not in self._parts:
            raise KeyError(name)
        if any(name in p.reads for p in self._parts.values()):
            raise RuntimeError("remove dependents first")

    def unmount(self, name: str):
        with self._exclusive():
            self._check_removal(name)
            del self._parts[name]

    def run(self, inputs: dict[str, bytes]) -> tuple[Result, ...]:
        """One frame in mount order. Never reuse values across frames."""
        with self._exclusive():
            return self._evaluate(self._frame(inputs), lambda: None)

    def _frame(self, inputs):
        if type(inputs) is not dict or len(inputs) != len(self._inputs):
            raise ValueError("incomplete or extra inputs")
        values = {_name(k): _payload(v) for k, v in inputs.items()}
        if values.keys() != self._inputs:
            raise ValueError("unexpected inputs")
        return values

    def _evaluate(self, values, check, dispatch=None):
        results = []
        for name, part in self._parts.items():
            check()
            if not values.keys() >= set(part.reads):
                results.append(Result(name, "BLOCKED"))
                continue
            view = MappingProxyType({k: values[k] for k in part.reads})
            if dispatch is None:
                try:
                    result = Result(name, "OK", _payload(part.compute(view)))
                except Exception:
                    result = Result(name, "FAILED")
            else:
                result = dispatch(name, view)
            results.append(result)
            if result.status == "OK":
                values[name] = result.output
        return tuple(results)
