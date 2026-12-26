"""End-to-end authority tests. Separate SQLite connections, real worker processes."""

import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event

import pytest

from octavius.dc import tasks
from octavius.dc.authority import Authority
from octavius.dc.general import Host, Weapon
from octavius.dc.tasks import ProcessLimits, TaskQueue
from tests.worker_cases import compute, independent, pause_once
from tests.test_dc_workers import wait_for_worker


def graph(fn=compute, name="reader"):
    host = Host(("data",))
    host.mount(Weapon(name, fn, ("data",)), grants=("data",))
    return host


def open_queue(path, host, domain, version="v1", create=False):
    return TaskQueue(path, host, version, authority=domain,
                     isolation=ProcessLimits(10000), create=create)


@pytest.fixture
def domain(tmp_path):
    return Authority(tmp_path / "auth", create=True)


DATA = {"data": b"ok"}


def test_unmount_retires_multiple_queues_even_offline(tmp_path, domain):
    h = graph()
    assert domain.grant(h, "reader", "v1", expected=0) == 1
    assert domain.grant(h, "reader", "v1", expected=1) == 1
    q = open_queue(tmp_path / "q", h, domain, create=True)
    q.submit("done", DATA)
    done = q.run_next()
    assert done.state == "DONE"
    q.submit("old", DATA)
    open_queue(tmp_path / "offline", h, domain, create=True).submit("old", DATA)
    other = graph(independent, "other")
    domain.grant(other, "other", "v1", expected=0)
    live = open_queue(tmp_path / "live", other, domain, create=True)
    live.submit("ok", DATA)
    assert domain.unmount(h, "reader", expected=1) == 2
    assert h.run(DATA) == ()
    assert q.get("done") == done
    h = graph()
    fresh = Authority(tmp_path / "auth")
    assert fresh.grant(h, "reader", "v1", expected=2) == 3
    for retired in (q, open_queue(tmp_path / "offline", h, fresh)):
        retired.authorize("reader")
        assert retired.run_next() is None
        assert retired.submit("old", DATA).state == "CANCELLED"
        with pytest.raises(PermissionError):
            retired.submit("new", DATA)
        assert sum(e == "RETIRED" for _, _, e in retired.history()) == 1
    assert live.run_next().state == "DONE"
    new = open_queue(tmp_path / "new", h, fresh, create=True)
    new.submit("ok", DATA)
    assert new.run_next().state == "DONE"
    assert [n for _, part, n, _ in fresh.history() if part == "reader"] == [1, 2, 3]


def test_cancel_two_active_processes(tmp_path, domain):
    h = graph(pause_once)
    domain.grant(h, "reader", "v1", expected=0)
    queues = [open_queue(tmp_path / f"q{i}", h, domain, create=True) for i in range(2)]
    markers = [tmp_path / f"marker{i}" for i in range(2)]
    with ThreadPoolExecutor(2) as pool:
        for q, path in zip(queues, markers):
            q.submit("sample", {"data": os.fsencode(path)})
        work = [pool.submit(q.run_next) for q in queues]
        pids = [wait_for_worker(path) for path in markers]
        controller = Authority(tmp_path / "auth")
        controller.revoke("reader", expected=1)
        controller.grant(h, "reader", "v1", expected=2)
        for future, pid in zip(work, pids):
            result = future.result(timeout=3)
            assert result.state == "CANCELLED" and result.results == ()
            with pytest.raises(ProcessLookupError):
                os.kill(pid, 0)


def test_upgrade_between_computation_and_publish(tmp_path, domain, monkeypatch):
    h = graph()
    domain.grant(h, "reader", "v1", expected=0)
    old = open_queue(tmp_path / "old", h, domain, create=True)
    ready, resume = Event(), Event()
    original = tasks.run_node
    def pause(*args):
        result = original(*args)
        assert result.output == b"ok"
        ready.set()
        assert resume.wait(5)
        return result
    old.submit("late", DATA)
    with monkeypatch.context() as patch, ThreadPoolExecutor(1) as pool:
        patch.setattr(tasks, "run_node", pause)
        work = pool.submit(old.run_next)
        try:
            assert ready.wait(4)
            assert domain.grant(h, "reader", "v2", expected=1) == 2
        finally:
            resume.set()
        result = work.result()
        assert result.state == "CANCELLED" and not result.results
    assert not any(e.startswith("NODE") for _, _, e in old.history())
    new = open_queue(tmp_path / "new", h, domain, version="v2", create=True)
    new.submit("v2", DATA)
    assert new.run_next().state == "DONE"
    assert domain.grant(h, "reader", "v1", expected=2) == 3
    with pytest.raises(PermissionError):
        old.submit("zombie", DATA)
    rollback = open_queue(tmp_path / "rollback", h, domain, create=True)
    rollback.submit("fresh", DATA)
    assert rollback.run_next().state == "DONE"


def test_concurrent_stale_changes(tmp_path, domain):
    h = graph()
    domain.grant(h, "reader", "v1", expected=0)
    barrier = Barrier(2)
    def upgrade(revision):
        another = Authority(tmp_path / "auth")
        barrier.wait(timeout=3)
        try:
            return another.grant(graph(), "reader", revision, expected=1)
        except PermissionError:
            return 0
    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(upgrade, ("v2", "v3"))) == [0, 2]
    with pytest.raises(PermissionError):
        domain.unmount(h, "reader", expected=1)
    assert h.run(DATA)[0].output == b"ok"
    assert domain.epoch("reader") == 2 and len(domain.history()) == 2


def test_dependency_preflight(domain):
    h = graph()
    h.mount(Weapon("child", independent, ("reader",)), grants=("reader",))
    domain.grant(h, "reader", "v1", expected=0)
    with pytest.raises(RuntimeError):
        domain.unmount(h, "reader", expected=1)
    assert domain.epoch("reader") == 1


@pytest.mark.parametrize("change", ["version", "handler", "reads", "missing"])
def test_policy_mismatch(tmp_path, domain, change):
    h = graph()
    if change != "missing":
        domain.grant(h, "reader", "v1", expected=0)
    if change == "handler":
        h = graph(independent)
    if change == "reads":
        h = Host()
        h.mount(Weapon("reader", compute))
    with pytest.raises(PermissionError):
        open_queue(tmp_path / "bad", h, domain,
                   version="v2" if change == "version" else "v1", create=True)


def test_missing_replaced_and_bypassed_authority(tmp_path, domain):
    h = graph()
    domain.grant(h, "reader", "v1", expected=0)
    path = tmp_path / "q"
    q = open_queue(path, h, domain, create=True)
    q.submit("x", DATA)
    with pytest.raises(ValueError):
        TaskQueue(path, h, "v1", authority=domain)
    with pytest.raises(ValueError):
        open_queue(path, h, None)
    (tmp_path / "auth").rename(tmp_path / "saved")
    with pytest.raises(sqlite3.OperationalError):
        q.run_next()
    assert not (tmp_path / "auth").exists()
    replacement = Authority(tmp_path / "auth", create=True)
    replacement.grant(h, "reader", "v1", expected=0)
    with pytest.raises(PermissionError):
        q.run_next()
    with pytest.raises(ValueError):
        open_queue(path, h, replacement)
    (tmp_path / "auth").rename(tmp_path / "wrong")
    (tmp_path / "saved").rename(tmp_path / "auth")
    assert q.run_next().attempts == 1


def test_deployment_empty_single_pair_replace_and_archive(tmp_path, domain):
    from decimal import Decimal
    from octavius.dc import paper_core
    from octavius.dc.deployment import Deployment
    from octavius.dc.paper_view import CHANNELS, snapshot_inputs
    from tests.worker_cases import cash_field, summary

    ledger = tmp_path / "ledger"
    ledger.mkdir(mode=0o700)
    one, two = tmp_path / "one", tmp_path / "two"
    d = Deployment(domain, "v1", CHANNELS)
    amount = Weapon("amount", cash_field, ("cash",))
    d.mount(amount, grants=("cash",))
    with pytest.raises(PermissionError):
        d.queue(one, create=True)
    assert not one.exists()
    d.approve("amount", expected=0)
    q1 = d.queue(one, create=True)
    channels = ("amount", "positions")
    d.mount(Weapon("report", summary, channels), grants=channels)
    d.approve("report", expected=0)
    q2 = d.queue(two, create=True)
    with paper_core(ledger, "paper", initial_cash=Decimal(1000)) as core:
        before, audit = core.snapshot(), core.audit()
        data = snapshot_inputs(core)
        for q in (q1, q2):
            q.submit("sample", data)
            q.submit("pending", data)
        assert q1.run_next().results[0].output == data["cash"]
        report = q2.run_next()
        assert report.results[1].output == data["cash"] + b":0"
        with pytest.raises(ValueError):
            d.archived(two, "pending")
        d.unmount("report", expected=1)
        d.unmount("amount", expected=1)
        assert q1.run_next() is q2.run_next() is None
        empty = d.queue(tmp_path / "empty", create=True)
        empty.submit("idle", data)
        assert empty.run_next().results == ()
        assert core.snapshot() == before and core.audit() == audit
    reopened = Authority(tmp_path / "auth")
    archive = Deployment(reopened, "v1")
    assert archive.archived(two, "sample") == report
    assert archive.archived(one, "pending").state == "CANCELLED"
    with pytest.raises(PermissionError):
        Deployment(Authority(tmp_path / "other", create=True), "v1").archived(two, "sample")
    v2 = Deployment(reopened, "v2", CHANNELS)
    with pytest.raises(ValueError):
        v2.archived(two, "sample")
    v2.mount(amount, grants=("cash",))
    v2.approve("amount", expected=2)
    q3 = v2.queue(tmp_path / "three", create=True)
    with paper_core(ledger, "paper") as core:
        q3.submit("sample", snapshot_inputs(core))
        assert q3.run_next().results[0].output == data["cash"]
        assert core.snapshot()["ledger_seq"] == before["ledger_seq"]
    with pytest.raises(PermissionError):
        q1.submit("old", data)
