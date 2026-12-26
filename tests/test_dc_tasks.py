import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event

import pytest

from octavius.dc import paper_core
from octavius.dc.general import Host, Result, Weapon
from octavius.dc.paper_view import paper_host, snapshot_inputs
from octavius.dc.tasks import Task, TaskQueue


def graph(fn=lambda v: v["data"].upper()):
    h = Host(("data",))
    h.mount(Weapon("first", fn, ("data",)), grants=("data",))
    return h


def spool(root, host=None, **kwargs):
    return TaskQueue(root / "q", host or graph(), "v1", **kwargs)


def test_empty(tmp_path):
    q = spool(tmp_path, Host(), create=True)
    assert q.run_next() is None
    q.submit("empty", {})
    assert q.run_next() == Task("empty", "DONE", 1)


def test_replay_and_fifo(tmp_path):
    h = graph()
    q = spool(tmp_path, h, create=True, limit=2)
    h.unmount("first")
    payload = {"data": b"\xffa"}
    q.submit("z", payload)
    payload["data"] = b"b"
    q.submit("a", payload)
    q.capacity(1)
    q = spool(tmp_path)
    assert q.submit("a", payload) == Task("a", "QUEUED", 0)
    with pytest.raises(ValueError):
        q.submit("z", payload)
    assert q.run_next() == Task("z", "DONE", 1, (Result("first", "OK", b"\xffA"),))
    with pytest.raises(OverflowError):
        q.submit("b", payload)
    q.capacity(2)
    q.submit("b", payload)
    assert [q.run_next().key for _ in range(2)] == ["a", "b"]
    assert spool(tmp_path).submit("a", payload) == q.get("a")
    assert q.run_next() is None
    assert [e for _, k, e in q.history() if k == "a"] == ["QUEUED", "RUNNING", "DONE"]
    assert q.history(2) == q.history()[2:]


def test_version_and_schema_binding(tmp_path):
    q = spool(tmp_path, create=True)
    with pytest.raises(FileExistsError):
        spool(tmp_path, create=True)
    with pytest.raises(ValueError):
        TaskQueue(tmp_path / "q", graph(), "v2")
    with pytest.raises(ValueError):
        spool(tmp_path, Host(("data",)))
    h = Host(("data",))
    h.mount(Weapon("first", lambda _: b""))
    with pytest.raises(ValueError):
        spool(tmp_path, h)
    with pytest.raises(KeyError):
        q.get("missing")
    with pytest.raises(ValueError):
        q.submit("bad", {"other": b"x"})
    for n in (0, True, 1025):
        with pytest.raises(ValueError):
            q.capacity(n)


def test_concurrent_duplicate_submission(tmp_path):
    q = spool(tmp_path, create=True)
    with ThreadPoolExecutor(8) as pool:
        rows = list(pool.map(lambda _: q.submit("same", {"data": b"x"}), range(16)))
    assert len(set(rows)) == 1
    assert q.run_next().attempts == 1
    assert q.run_next() is None


@pytest.mark.parametrize("downstream", [False, True])
def test_revoke_while_running(tmp_path, downstream):
    started, release = Event(), Event()
    seen = []
    def hold(_):
        started.set()
        release.wait(5)
        return b"private"
    h = graph(hold)
    if downstream:
        h.mount(Weapon("next", lambda _: seen.append(True) or b""))
    q = spool(tmp_path, h, create=True)
    other = spool(tmp_path, h)
    data = {"data": b"x"}
    for key in ("running", "pending"):
        q.submit(key, data)
    with ThreadPoolExecutor(1) as pool:
        work = pool.submit(q.run_next)
        try:
            assert started.wait(3)
            with pytest.raises(BlockingIOError):
                other.run_next()
            other.revoke("first")
            assert spool(tmp_path, h).get("pending").state == "CANCELLED"
            with pytest.raises(PermissionError):
                spool(tmp_path, h).submit("fresh", data)
            other.authorize("first")
        finally:
            release.set()
        assert work.result() == Task("running", "CANCELLED", 1)
    assert not seen
    assert q.submit("pending", data).state == "CANCELLED"
    q.submit("fresh", data)
    assert q.run_next().state == "DONE"
    assert [e for _, k, e in q.history() if k == "running"] == [
        "QUEUED", "RUNNING", "CANCELLED"]


@pytest.mark.parametrize("point", ["compute", "commit", "after"])
def test_process_death(tmp_path, point):
    q = spool(tmp_path, create=True)
    q.submit("job", {"data": b"a"})
    code = """
import os, sys
from octavius.dc import tasks
from octavius.dc.general import Host, Weapon
def compute(v):
    if sys.argv[2] == 'compute':
        os._exit(73)
    return v['data'].upper()
h = Host(('data',))
h.mount(Weapon('first', compute, ('data',)), grants=('data',))
q = tasks.TaskQueue(sys.argv[1], h, 'v1')
original = tasks._event
def event(db,key,status):
    original(db,key,status)
    if status == 'DONE' and sys.argv[2] == 'commit':
        os._exit(73)
tasks._event = event
q.run_next()
os._exit(73)
"""
    assert subprocess.run([sys.executable, "-c", code, str(tmp_path / "q"), point],
                          timeout=10).returncode == 73
    q = spool(tmp_path)
    if point != "after":
        assert q.get("job") == Task("job", "RUNNING", 1)
        assert q.run_next().attempts == 2
    assert q.run_next() is None
    assert q.get("job").results == (Result("first", "OK", b"A"),)
    assert sum(e == "DONE" for _, _, e in q.history()) == 1


def test_corrupt_input_fails_closed(tmp_path):
    q = spool(tmp_path, create=True)
    q.submit("job", {"data": b"a"})
    with sqlite3.connect(tmp_path / "q/tasks.db") as db:
        db.execute("UPDATE jobs SET frame='{}'")
    with pytest.raises(ValueError, match="checksum"):
        q.run_next()
    assert q.get("job").attempts == 0


def test_partial_failure_durable(tmp_path):
    h = graph(lambda _: 1 / 0)
    h.mount(Weapon("child", lambda _: b"", ("first",)), grants=("first",))
    h.mount(Weapon("independent", lambda _: b"ok"))
    q = spool(tmp_path, h, create=True)
    q.submit("job", {"data": b""})
    q.run_next()
    assert spool(tmp_path, h).get("job") == Task("job", "FAILED", 1, (
        Result("first", "FAILED"), Result("child", "BLOCKED"),
        Result("independent", "OK", b"ok")))


def test_historical_snapshot_without_open_ledger(tmp_path):
    h = paper_host()
    h.mount(Weapon("read", lambda v: v["cash"], ("cash",)), grants=("cash",))
    q = spool(tmp_path, h, create=True)
    root = tmp_path / "ledger"
    root.mkdir(mode=0o700)
    with paper_core(root, "L", initial_cash=Decimal(100)) as core:
        before = core.snapshot()
        q.submit("report", snapshot_inputs(core))
        assert core.snapshot() == before
    assert spool(tmp_path, h).run_next().results[0].output == before["cash"].encode()


def test_repeated_interruptions_release_queue(tmp_path):
    def interrupt(v):
        if v["data"] == b"bad":
            raise SystemExit(7)
        return b"good"
    h = graph(interrupt)
    q = spool(tmp_path, h, create=True)
    q.submit("poison", {"data": b"bad"})
    q.submit("later", {"data": b"ok"})
    for _ in range(3):
        with pytest.raises(SystemExit):
            spool(tmp_path, h).run_next()
    assert q.run_next() == Task("poison", "EXHAUSTED", 3)
    assert q.run_next().key == "later"
    assert q.submit("poison", {"data": b"bad"}).state == "EXHAUSTED"


def test_cancel_only_one_task(tmp_path):
    q = spool(tmp_path, create=True)
    for name in ("a", "b"):
        q.submit(name, {"data": b"x"})
    assert q.cancel("a") == q.cancel("a") == Task("a", "CANCELLED", 0)
    done = q.run_next()
    assert done.key == "b" and done.state == "DONE"
    assert q.cancel("b") == done
    assert sum(e == "CANCELLED" for _, _, e in q.history()) == 1
