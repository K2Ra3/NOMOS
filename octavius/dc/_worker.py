"""Private one-shot worker. No queue handles or deserialized executable objects."""

import ctypes
import os
import resource
import signal
import sys


def main():
    parent, memory, fd, module, function, bound = sys.argv[1:]
    # Linux PR_SET_PDEATHSIG. Check parent again to close the startup race.
    if ctypes.CDLL(None).prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != int(parent):
        return 1
    ceiling = int(memory) << 20
    resource.setrlimit(resource.RLIMIT_AS, (ceiling, ceiling))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    size = int(bound) + 1
    resource.setrlimit(resource.RLIMIT_FSIZE, (size, size))
    fd = int(fd)
    os.set_inheritable(fd, False)
    try:
        import base64
        import importlib
        import json
        from pathlib import Path
        from types import MappingProxyType

        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
        compute = getattr(importlib.import_module(module), function)
        inputs = {k: base64.b64decode(v, validate=True)
                  for k, v in json.load(sys.stdin.buffer).items()}
        value = compute(MappingProxyType(inputs))
        reply = b"+" + value if type(value) is bytes and len(value) < size else b"B"
    except MemoryError:
        reply = b"M"
    except Exception:
        reply = b"F"
    return 0 if os.write(fd, reply) == len(reply) else 1


if __name__ == "__main__":
    sys.exit(main())
