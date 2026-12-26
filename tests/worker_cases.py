"""Trusted fixtures for Linux one-process-per-node integration tests."""
import os
import time


def compute(view):
    value = view["data"]
    if value == b"sleep":
        time.sleep(30)
    if value == b"memory":
        return bytes(256 << 20)
    if value == b"exit":
        os._exit(23)
    if value == b"silent":
        os._exit(0)
    if value == b"invalid":
        return bytes(65537)
    if value == b"error":
        raise ValueError("fixture")
    if value == b"inspect":
        return str((os.getpid(), sorted(view), os.getenv("DC_PRIVATE"))).encode()
    return value


def independent(view):
    return b"next"


def pause_once(view):
    # Test-only synchronization marker to observe a real running callback.
    from pathlib import Path
    path = Path(view["data"].decode())
    if not path.exists():
        path.write_text(str(os.getpid()))
        time.sleep(30)
    return b"recovered"


def cash_field(view):
    return view["cash"]


def summary(view):
    import json
    return view["amount"] + b":" + str(len(json.loads(view["positions"]))).encode()


def descendant(view):
    import subprocess
    import sys
    from pathlib import Path
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    Path(view["data"].decode()).write_text(str(child.pid))
    if view.get("return") == b"yes":
        return b"ok"
    time.sleep(60)
