import json
import sqlite3

import pytest

from octavius.dc.authority import Authority
from octavius.dc.deployment import Deployment
from octavius.dc.general import Weapon
from octavius.dc.services import Flow, Scheduler, summarize
from octavius.dc.store import Store
from octavius.dc.workers import ProcessLimits


def build(root, *, create=True):
    authority = Authority(root / "domain", create=create)
    store = Store(root / "store", authority, create=create)
    d = Deployment(authority, "v1", ("series",))
    d.mount(Weapon("summary", summarize, ("series",)), grants=("series",))
    if create:
        d.approve("summary", expected=0)
    return store, d, [Flow(store, d.queue(root / k, create=create)) for k in ("a", "b")]


def scheduler(root, flows, create=True):
    return Scheduler(root / "scheduler", {"a": (flows[0], 2), "b": (flows[1], 1)},
                     memory_mib=128, wall_ms=2000, create=create)


def test_pinned_input_and_replay(tmp_path):
    s, _, (flow, _) = build(tmp_path)
    v = s.put("raw", b"[-1,2,4]", source="manual", expected=0)
    newer = s.put("raw", b"[-1,2,4]", source="manual", expected=1)
    flow.submit("job", {"series": v})
    with pytest.raises(ValueError):
        flow.submit("job", {"series": newer})
    with pytest.raises(ValueError):
        flow.publish("job", "summary", "out", expected=0)
    s, _, (flow, _) = build(tmp_path, create=False)
    assert flow.queue.run_next().state == "DONE"
    out = flow.publish("job", "summary", "out", expected=0)
    assert flow.publish("job", "summary", "out", expected=0) == out
    assert s.read(out).parents == (v,)
    assert json.loads(s.read(out).data) == dict(count=3, minimum=-1, maximum=4, total=5, mean=[5,3])
    assert flow.submit("job", {"series": v}).state == "DONE"
    assert flow.queue.run_next() is None


def test_competing_results_and_revoke(tmp_path):
    s, d, flows = build(tmp_path)
    for i, flow in enumerate(flows):
        ref = s.put("series", json.dumps([i]).encode(), source="x", expected=i)
        flow.submit("job", {"series": ref})
        flow.queue.run_next()
    first = flows[0].publish("job", "summary", "same", expected=0)
    with pytest.raises(ValueError, match="conflict"):
        flows[1].publish("job", "summary", "same", expected=0)
    d.unmount("summary", expected=1)
    with pytest.raises(PermissionError):
        flows[1].publish("job", "summary", "same", expected=1)
    assert s.latest("same").ref == first


def test_fairness_and_restart(tmp_path):
    s, _, flows = build(tmp_path)
    v = s.put("raw", b"[1]", source="test", expected=0)
    for flow in flows:
        for i in range(6):
            flow.submit(f"job{i}", {"series": v})
    labels = [scheduler(tmp_path, flows, create=(i == 0)).step()[0] for i in range(12)]
    assert labels == list("aabaabaabbbb")
    sched = scheduler(tmp_path, flows, False)
    assert sched.step() is None
    assert len(sched.history()) == 12
    assert all(r[3] == "DONE" and r[4] > 0 for r in sched.history())
    with pytest.raises(ValueError, match="mismatch"):
        scheduler(tmp_path, flows[::-1], False)


def test_denied_budget_and_cross_store(tmp_path):
    s, d, flows = build(tmp_path)
    for m, wall in [(100, 2000), (128, 1000)]:
        with pytest.raises(ValueError, match="budget"):
            Scheduler(tmp_path / "s", {"a": (flows[0], 1)}, memory_mib=m, wall_ms=wall, create=True)
    a = Authority(tmp_path / "domain")
    with pytest.raises(PermissionError):
        Flow(Store(tmp_path / "other", a, create=True), flows[0].queue)
    b = Authority(tmp_path / "else", create=True)
    with pytest.raises(PermissionError):
        Flow(Store(tmp_path / "wrong", b, create=True), flows[1].queue)


@pytest.mark.parametrize("bad", [b"[]", b"[true]", b"[1.2]", b"{}", b"not-json"])
def test_bad_input_never_publishes(tmp_path, bad):
    s, _, (f, _) = build(tmp_path)
    ref = s.put("raw", bad, source="probe", expected=0)
    f.submit("bad", {"series": ref})
    assert f.queue.run_next().state == "FAILED"
    with pytest.raises(ValueError):
        f.publish("bad", "summary", "out", expected=0)
    with pytest.raises(KeyError):
        s.latest("out")


def test_no_provenance_fabrication(tmp_path):
    s, _, (f, _) = build(tmp_path)
    ref = s.put("raw", b"[1]", source="test", expected=0)
    f.queue.submit("manual", {"series": b"[1]"})
    with pytest.raises(ValueError):
        f.submit("manual", {"series": ref})
    f.queue.run_next()
    with pytest.raises(ValueError):
        f.publish("manual", "summary", "out", expected=0)
    f.submit("linked", {"series": ref})
    f.queue.run_next()
    with sqlite3.connect(tmp_path / "a/tasks.db") as db:
        db.execute("UPDATE pins SET link='{}'")
    with pytest.raises(ValueError):
        f.publish("linked", "summary", "out", expected=0)


@pytest.mark.parametrize("query", [
    "UPDATE jobs SET output='[[\"summary\",\"OK\",\"MQ==\"]]'",
    "UPDATE jobs SET digest='changed'",
    "DELETE FROM proofs"])
def test_corrupt_terminal_cannot_publish(tmp_path, query):
    s, _, (f, _) = build(tmp_path)
    ref = s.put("raw", b"[1]", source="test", expected=0)
    f.submit("linked", {"series": ref})
    f.queue.run_next()
    with sqlite3.connect(tmp_path / "a/tasks.db") as db:
        db.execute(query)
    with pytest.raises(ValueError, match="unverified result"):
        f.publish("linked", "summary", "out", expected=0)
    with pytest.raises(KeyError):
        s.latest("out")
