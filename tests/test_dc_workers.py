import ast
import os
import select
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from octavius.dc.general import Host, Result, Weapon
from octavius.dc.tasks import TaskQueue
from octavius.dc.workers import ProcessLimits
from tests.worker_cases import compute, independent, pause_once


def queue(root, *, create=False, fn=compute, limits=ProcessLimits()):
    host = Host(("data", "secret"))
    host.mount(Weapon("first", fn, ("data",)), grants=("data",))
    host.mount(Weapon("child", independent, ("first",)), grants=("first",))
    host.mount(Weapon("other", independent))
    return TaskQueue(root / "queue", host, "v1", create=create, isolation=limits)


def frame(data):
    return {"data": data, "secret": b"private"}


@pytest.mark.parametrize("value,status", [
    (b"sleep", "TIMEOUT"), (b"memory", "MEMORY"), (b"exit", "EXITED"),
    (b"silent", "EXITED"), (b"invalid", "INVALID_OUTPUT"), (b"error", "FAILED")])
def test_failure_containment_and_reopen(tmp_path, value, status):
    limits = ProcessLimits(wall_ms=1000, memory_mib=64)
    q = queue(tmp_path, create=True, limits=limits)
    q.submit("bad", frame(value))
    q.submit("good", frame(b"ok"))
    failed = q.run_next()
    assert failed.state == "FAILED"
    assert failed.results == (Result("first", status), Result("child", "BLOCKED"),
                              Result("other", "OK", b"next"))
    q = queue(tmp_path, limits=limits)
    assert q.get("bad") == failed
    assert [e for _, k, e in q.history() if k == "bad"] == [
        "QUEUED", "RUNNING", f"NODE first {status}", "NODE child BLOCKED",
        "NODE other OK", "FAILED"]
    assert q.run_next().state == "DONE"
    assert q.run_next() is None


def test_new_process_and_scoped_inputs(tmp_path, monkeypatch):
    monkeypatch.setenv("DC_PRIVATE", "sensitive")
    q = queue(tmp_path, create=True)
    q.submit("inspect", frame(b"inspect"))
    pid, keys, private = ast.literal_eval(q.run_next().results[0].output.decode())
    assert pid != os.getpid() and keys == ["data"] and private is None
    for name, data in (("empty", b""), ("max", bytes(65536))):
        q.submit(name, frame(data))
        assert q.run_next().results[0].output == data


def test_restart_cannot_weaken_policy_or_substitute_handler(tmp_path):
    queue(tmp_path, create=True)
    for kwargs in (dict(limits=None), dict(limits=ProcessLimits(3000)),
                   dict(limits=ProcessLimits(memory_mib=256)), dict(fn=independent)):
        with pytest.raises(ValueError, match="mismatch"):
            queue(tmp_path, **kwargs)
    with pytest.raises(ValueError, match="module-level"):
        queue(tmp_path, fn=lambda _: b"")


@pytest.mark.parametrize("wall,memory", [(0, 128), (True, 128), (60001, 128),
                                          (500, 63), (500, 4097), (500, 100.5)])
def test_invalid_limits(wall, memory):
    with pytest.raises(ValueError):
        ProcessLimits(wall, memory)


def wait_for_worker(marker):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if marker.exists() and marker.read_text().isdigit():
            return int(marker.read_text())
        time.sleep(0.01)
    pytest.fail("worker did not start")


@pytest.mark.parametrize("action", ["cancel", "revoke"])
def test_interrupt_active_worker(tmp_path, action):
    marker = tmp_path / "started"
    limits = ProcessLimits(15000)
    q = queue(tmp_path, create=True, fn=pause_once, limits=limits)
    controller = queue(tmp_path, fn=pause_once, limits=limits)
    q.submit("job", frame(os.fsencode(marker)))
    with ThreadPoolExecutor(1) as pool:
        work = pool.submit(q.run_next)
        pid = wait_for_worker(marker)
        if action == "cancel":
            controller.cancel("job")
        else:
            controller.revoke("first")
            controller.authorize("first")
        result = work.result(timeout=3)
        assert result.state == "CANCELLED" and not result.results
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
    assert not any(e.startswith("NODE") for _, _, e in q.history())
    q.submit("fresh", frame(os.fsencode(marker)))
    assert q.run_next().state == "DONE"


def test_supervisor_death_stops_worker_and_releases_queue(tmp_path):
    marker = tmp_path / "started"
    q = queue(tmp_path, create=True, fn=pause_once, limits=ProcessLimits(15000))
    q.submit("job", frame(os.fsencode(marker)))
    code = """from pathlib import Path
import sys
from tests.test_dc_workers import queue, pause_once, ProcessLimits
queue(Path(sys.argv[1]), fn=pause_once, limits=ProcessLimits(15000)).run_next()
"""
    with subprocess.Popen([sys.executable, "-c", code, str(tmp_path)]) as supervisor:
        try:
            pid = wait_for_worker(marker)
            fd = os.pidfd_open(pid)
        finally:
            supervisor.kill()
            supervisor.wait()
    try:
        assert select.select([fd], [], [], 3)[0]
    finally:
        os.close(fd)
    assert q.get("job").state == "RUNNING"
    result = q.run_next()
    assert result.attempts == 2 and result.results[0].output == b"recovered"


def test_paper_compositions_and_unloaded_restart(tmp_path):
    """Independent queue directories, one unchanged financial authority."""
    from decimal import Decimal
    from octavius.dc import paper_core
    from octavius.dc.paper_view import paper_host, snapshot_inputs
    from tests.worker_cases import cash_field, summary

    ledger = tmp_path / "ledger"
    ledger.mkdir(mode=0o700)
    limits = ProcessLimits()
    host = paper_host()
    with paper_core(ledger, "paper", initial_cash=Decimal(1000)) as core:
        before = core.snapshot()
        audit = core.audit()
        data = snapshot_inputs(core)
        host.mount(Weapon("amount", cash_field, ("cash",)), grants=("cash",))
        single = TaskQueue(tmp_path / "one", host, "v1", create=True, isolation=limits)
        single.submit("sample", data)
        assert single.run_next().results == (Result("amount", "OK", data["cash"]),)

        reads = ("amount", "positions")
        host.mount(Weapon("report", summary, reads), grants=reads)
        pair = TaskQueue(tmp_path / "two", host, "v1", create=True, isolation=limits)
        pair.submit("sample", data)
        expected = pair.run_next()
        assert expected.results[-1] == Result("report", "OK", data["cash"] + b":0")
        # Fixed queue copies retain their grants unless explicitly revoked.
        single.revoke("amount")
        pair.revoke("amount")
        host.unmount("report")
        host.unmount("amount")
        assert host.run(data) == ()
        assert core.snapshot() == before and core.audit() == audit

    with paper_core(ledger, "paper") as core:
        assert core.snapshot()["cash"] == before["cash"]
        assert core.snapshot()["ledger_seq"] == before["ledger_seq"]
        assert paper_host().run(snapshot_inputs(core)) == ()
        host.mount(Weapon("amount", cash_field, ("cash",)), grants=("cash",))
        host.mount(Weapon("report", summary, reads), grants=reads)
        reopened = TaskQueue(tmp_path / "two", host, "v1", isolation=limits)
        assert reopened.get("sample") == expected
        with pytest.raises(PermissionError):
            reopened.submit("later", snapshot_inputs(core))


@pytest.mark.parametrize("mode", ["timeout", "revoke", "return"])
def test_descendant_cleanup(tmp_path, mode):
    from pathlib import Path
    from octavius.dc.workers import run_node
    marker = tmp_path / "child"

    def check():
        if mode == "revoke" and marker.exists():
            raise PermissionError("revoked")

    def run():
        return run_node("tree", ("tests.worker_cases", "descendant"),
                        {"data": str(marker).encode(), "return": b"yes" if mode == "return" else b"no"},
                        check, ProcessLimits(wall_ms=1000))

    if mode == "revoke":
        with pytest.raises(PermissionError):
            run()
    else:
        assert run().status == ("TIMEOUT" if mode == "timeout" else "OK")
    stat = Path("/proc") / marker.read_text() / "stat"
    try:
        assert stat.read_bytes().rsplit(b") ", 1)[1].split()[0] in (b"Z", b"X")
    except FileNotFoundError:
        pass
