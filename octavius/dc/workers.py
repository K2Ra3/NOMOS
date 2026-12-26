"""Linux fault containment for trusted, pure, importable Python functions."""

import base64
import inspect
import json
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from .general import MAX_BYTES, Result


@dataclass(frozen=True, slots=True)
class ProcessLimits:
    wall_ms: int = 2000
    memory_mib: int = 128

    def __post_init__(self):
        if type(self.wall_ms) is not int or not 50 <= self.wall_ms <= 60000:
            raise ValueError("wall_ms outside 50..60000")
        if type(self.memory_mib) is not int or not 64 <= self.memory_mib <= 4096:
            raise ValueError("memory_mib outside 64..4096")


def entry(fn):
    if not inspect.isfunction(fn) or fn.__qualname__ != fn.__name__ or not (
            fn.__name__.isidentifier() and fn.__module__ not in (None, "__main__")
            and getattr(sys.modules.get(fn.__module__), fn.__name__, None) is fn):
        raise ValueError("expected a module-level Python function")
    return fn.__module__, fn.__name__


def _live_group(pgid):
    # A dead orphan may remain a zombie until the container init reaps it.
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            state, _, group, *_ = path.read_bytes().rsplit(b") ", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if int(group) == pgid and state not in (b"Z", b"X"):
            return True
    return False


def _stop_group(proc):
    # waitid(WNOWAIT) keeps the leader PID reserved through group cleanup.
    deadline = time.monotonic() + 2
    try:
        while True:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                return
            if not _live_group(proc.pid):
                return
            if time.monotonic() > deadline:
                raise RuntimeError("worker group did not stop")
            time.sleep(0.005)
    finally:
        proc.wait()


def run_node(name, target, inputs, check, limits):
    """Reap on every path, including revocation and host exceptions."""
    module, function = target
    payload = json.dumps({k: base64.b64encode(v).decode("ascii")
                          for k, v in inputs.items()}).encode()
    with os.fdopen(os.memfd_create("dc-in"), "w+b") as source, \
            os.fdopen(os.memfd_create("dc-out"), "w+b") as dest:
        source.write(payload)
        source.seek(0)
        cmd = [sys.executable, "-I", "-S", "-B", str(Path(__file__).with_name("_worker.py")),
               str(os.getpid()), str(limits.memory_mib), str(dest.fileno()),
               module, function, str(MAX_BYTES)]
        deadline = time.monotonic() + limits.wall_ms / 1000
        with subprocess.Popen(cmd, stdin=source, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, env={},
                              pass_fds=(dest.fileno(),), start_new_session=True) as proc:
            try:
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return Result(name, "TIMEOUT")
                    if os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
                        break
                    time.sleep(min(0.02, remaining))
                    check()
                if time.monotonic() > deadline:
                    return Result(name, "TIMEOUT")
            finally:
                _stop_group(proc)
            code = proc.returncode
        if code:
            return Result(name, "EXITED")
        dest.seek(0)
        data = dest.read(MAX_BYTES + 2)
        if data[:1] == b"+" and len(data) <= MAX_BYTES + 1:
            return Result(name, "OK", data[1:])
        return Result(name, {b"M": "MEMORY", b"F": "FAILED",
                             b"B": "INVALID_OUTPUT"}.get(data, "EXITED"))
