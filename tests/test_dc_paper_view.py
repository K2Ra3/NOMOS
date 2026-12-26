import json
from decimal import Decimal

import pytest

from octavius.core._fill_index import WriterUnavailable
from octavius.dc import paper_core
from octavius.dc.general import Result, Weapon
from octavius.dc.paper_view import paper_host, run_snapshot
from test_dc_phase1 import seed, send


def test_snapshot_is_scoped_and_tracks_committed_changes(tmp_path):
    host = paper_host()
    def count(view):
        assert set(view) == {"positions"}
        return str(len(json.loads(view["positions"]))).encode()
    host.mount(Weapon("count", count, ("positions",)), grants=("positions",))
    host.mount(Weapon("report", lambda v: v["cash"] + b"/" + v["count"],
                      ("cash", "count")), grants=("cash", "count"))
    host.mount(Weapon("clock", lambda v: v["status"], ("status",)), grants=("status",))
    with paper_core(tmp_path, "L", initial_cash=Decimal(1000)) as core:
        p = seed(core)
        for i in range(2):
            if i:
                assert send(p)["status"] == "APPLIED"
            before, audit = core.snapshot(), core.audit()
            n, report, clock = run_snapshot(core, host)
            assert n == Result("count", "OK", str(i).encode())
            assert report.output == before["cash"].encode() + b"/" + n.output
            assert json.loads(clock.output) == {
                "mode": "OPEN", "ledger_seq": i, "obs_seq": before["obs_seq"],
                "receipt_seq": before["receipt_seq"]}
            assert core.snapshot() == before
            assert core.audit() == audit
    with paper_core(tmp_path, "L") as reopened:
        assert run_snapshot(reopened, host)[1] == report


def test_halted_and_closed_never_dispatch(tmp_path):
    called = []
    host = paper_host()
    host.mount(Weapon("probe", lambda _: called.append(True) or b""))
    with paper_core(tmp_path, "L", initial_cash=Decimal(1000)) as core:
        core.halt("stop", "operator")
        with pytest.raises(RuntimeError, match="not open"):
            run_snapshot(core, host)
    with pytest.raises(WriterUnavailable):
        run_snapshot(core, host)
    assert not called


def test_part_fault_cannot_publish_a_value_or_write_ledger(tmp_path):
    host = paper_host()
    host.mount(Weapon("fault", lambda v: v["cash"]))
    with paper_core(tmp_path, "L", initial_cash=Decimal(1000)) as core:
        before = core.snapshot()
        assert run_snapshot(core, host) == (Result("fault", "FAILED"),)
        assert core.snapshot() == before
