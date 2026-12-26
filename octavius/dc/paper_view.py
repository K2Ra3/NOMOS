"""Optional read-only distribution. The operator keeps the PAPER capability."""

import json

from .general import Host, Result
from .runtime import Core

CHANNELS = ("status", "cash", "positions")


def paper_host() -> Host:
    return Host(CHANNELS)


def run_snapshot(core: Core, host: Host) -> tuple[Result, ...]:
    """Admit an OPEN point-in-time view. Never hold the ledger lock over callbacks."""
    return host.run(snapshot_inputs(core))


def snapshot_inputs(core: Core) -> dict[str, bytes]:
    """Capture historical data for immediate or queued read-only work."""
    state = core.snapshot()
    if state["mode"] != "OPEN":
        raise RuntimeError("not open for general computation")
    status = {k: state[k] for k in ("mode", "ledger_seq", "obs_seq", "receipt_seq")}
    return {
        "status": json.dumps(status, sort_keys=True).encode(),
        "cash": state["cash"].encode("ascii"),
        "positions": json.dumps(state["positions"], separators=(",", ":")).encode(),
    }
