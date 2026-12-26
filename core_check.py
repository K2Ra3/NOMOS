"""Offline PAPER acceptance smoke. Linux, python3 -I -S -B core_check.py."""
import json
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

if not __debug__:
    raise SystemExit("Run with assertions enabled")
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))


def loaded():
    return sorted(m for m in sys.modules if m.startswith("octavius."))


def generic(root):
    from octavius.dc.general import Host, Weapon
    from octavius.dc.services import summarize
    from octavius.dc.authority import Authority
    from octavius.dc.deployment import Deployment

    h = Host()
    assert h.run({}) == ()
    for i in range(7):
        reads = ("part%d" % (i-1),) if i else ()
        def step(view):
            return next(iter(view.values()), b"") + b"x"
        h.mount(Weapon("part%d" % i, step, reads), grants=reads)
        assert h.run({})[-1].output == b"x" * (i + 1)
    for i in reversed(range(7)):
        h.unmount("part%d" % i)
    assert h.run({}) == ()
    d = Deployment(Authority(root / "auth", create=True), "v1", ("series",))
    d.mount(Weapon("stats", summarize, ("series",)), grants=("series",))
    d.approve("stats", expected=0)
    queue = d.queue(root / "queue", create=True)
    frame = {"series": b"[1,3]"}
    queue.submit("one", frame)
    job = queue.run_next()
    assert job.state == "DONE" and json.loads(job.results[0].output)["total"] == 4
    queue.submit("old", frame)
    d.unmount("stats", expected=1)
    assert queue.run_next() is None and queue.get("old").state == "CANCELLED"
    try:
        queue.submit("late", frame)
    except PermissionError:
        pass
    else:
        raise AssertionError("retired graph accepted new work")
    assert all(m.startswith("octavius.dc") and m != "octavius.dc.runtime" for m in loaded())
    print("generic", json.dumps(dict(parts=7, worker=job.state, old=queue.get("old").state,
                                     modules=loaded())))


def finance(root):
    from octavius.dc import paper_core
    from octavius.dc.contracts import COST_POLICY
    from octavius.dc.runner import process_bar, DurableIntent
    from octavius.dc.general import Weapon
    from octavius.dc.paper_view import paper_host, run_snapshot
    from octavius.dc.inspection import inspect_snapshot
    from octavius.data.models import Bar
    from octavius.strategies import Signal, Strategy

    # Fixed tape and two encodings of the same pre-recorded decisions.
    # No pricing, execution decisions or strategy selection inside Core.
    def bars():
        for n, price in enumerate((20, 21, 22, 25, 24, 23), 1):
            yield Bar("DEMO", datetime(2026, 1, 1, 0, n, tzinfo=UTC), price, price, price, price, 1)

    def records():
        rows = json.loads('[[1,20],[2,21],[3,22],[4,25],[5,24],[6,23]]')
        return [Bar("DEMO", datetime.fromisoformat(f"2026-01-01T00:0{i}:00Z"), p, p, p, p, 1)
                for i, p in rows]

    class ByTime(Strategy):
        name = "recorded-time"

        def on_bar(self, bar):
            action = {3: "buy", 6: "sell"}.get(bar.timestamp.minute)
            return [Signal(bar.symbol, action, 1)] if action else []

    class BySequence(Strategy):
        name = "recorded-sequence"

        def __init__(self):
            self.actions = iter([None, None, "buy", None, None, "sell"])

        def on_bar(self, bar):
            action = next(self.actions)
            return [Signal(bar.symbol, action, 1)] if action else []

    def broken(view):
        raise ArithmeticError("injected Part failure")

    def read(view):
        return view["cash"]

    for provider in (bars, records):
        for adapter in (ByTime, BySequence):
            path = root / (provider.__name__ + adapter.name)
            path.mkdir(mode=0o700)
            with paper_core(path, "L", initial_cash=Decimal(1000), cost_policy=COST_POLICY) as c:
                assert c.mode == "OPEN" and c.snapshot()["ledger_seq"] == 0
                c.register("grant", "desk", 1, revision="v1", symbols=["DEMO"])
                part, tape = c.issue("desk"), adapter()
                for n, bar in enumerate(provider(), 1):
                    intents = [DurableIntent(f"i{n}", (f"r{n}", f"f{n}", f"s{n}"), n, s)
                               for s in tape.on_bar(bar)]
                    obs, results = process_bar(c, part, f"o{n}", bar, intents)
                    assert obs["status"] == "OBSERVED" and obs["obs_seq"] == n
                    assert [r["status"] for r in results] == (["APPLIED"] if n in (3, 6) else [])
                    if n == 3:
                        assert c.snapshot()["cash"] == "977.967"
                state = c.snapshot()
                assert (state["cash"], state["realized"], state["ledger_seq"],
                        state["positions"]) == ("1000.9325", "0.9325", 2, [])
                costs = sum(Decimal(x) for v in state["identities"].values() for x in v["charges"])
                assert costs == Decimal("0.0675")
                h = paper_host()
                h.mount(Weapon("broken", broken))
                h.mount(Weapon("dependent", broken, ("broken",)), grants=("broken",))
                h.mount(Weapon("read", read, ("cash",)), grants=("cash",))
                frame = run_snapshot(c, h)
                assert [x.status for x in frame] == ["FAILED", "BLOCKED", "OK"]
                assert frame[-1].output == b"1000.9325" and c.snapshot() == state
                assert not any(hasattr(part, k) for k in ("_w", "clear", "register", "snapshot"))
                assert part.command("stop", "clear")["status"] == "DENIED"
                assert c.register("v2", "desk", 2, revision="v2", symbols=["DEMO"])["status"] == "SOURCE_CHANGED"
                old = c.issue("desk")
                assert c.change_part("close", "desk", 3, "close")["status"] == "SOURCE_CHANGED"
                assert c.change_part("back", "desk", 4, "rollback")["status"] == "SOURCE_CHANGED"
                assert c.snapshot()["grants"]["desk"]["revision"] == "v1"
                for cap in (part, old):
                    assert cap.command("late", "submit", event="late", symbol_name="DEMO",
                                       side="buy", quantity=Decimal(1), expires_at=10,
                                       price=Decimal(23), timestamp=bar.timestamp)["status"] == "DENIED"
                assert c.issue("desk").query("s6")["status"] == "APPLIED"
            assert c.mode == "CLOSED"
            verified = inspect_snapshot(path / "paper.db", "L", replay=True, require_closed=True)
            with paper_core(path, "L") as reopened:
                for key in ("cash", "positions", "identities", "realized", "ledger_seq", "obs_seq"):
                    assert verified[key] == state[key] == reopened.snapshot()[key]
            print("financial", provider.__name__, tape.name, state["cash"], costs,
                  "fills", state["ledger_seq"], "checkpoint", verified["head"])
    forbidden = ("octavius.console", "octavius.research", "octavius.strategies.sniper",
                 "octavius.data.providers", "octavius.execution.runner")
    assert not any(m.startswith(forbidden) for m in loaded())
    assert all(Path(sys.modules[m].__file__).resolve().is_relative_to(ROOT) for m in loaded())
    print("modules", json.dumps(loaded()))


if __name__ == "__main__":
    print(ROOT, sys.version, "isolated", sys.flags.isolated, "no_site", sys.flags.no_site)
    with TemporaryDirectory() as d:
        generic(Path(d))
        finance(Path(d))
    print("PAPER Core checks passed")
