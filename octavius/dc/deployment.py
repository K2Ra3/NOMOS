"""Operator interface for a managed, read-only PAPER composition."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from .authority import Authority
from .general import Host, Weapon, _name
from .tasks import TaskQueue, _read
from .workers import ProcessLimits


class Deployment:
    """Group one version of a graph with its shared, persistent authority."""

    def __init__(self, authority: Authority, revision: str, inputs=()):
        if type(authority) is not Authority:
            raise ValueError("authority required")
        self._domain = authority
        self._revision = _name(revision)
        self._host = Host(inputs)

    def mount(self, part: Weapon, *, grants=()):
        self._host.mount(part, grants=grants)

    def approve(self, name, *, expected):
        return self._domain.grant(self._host, name, self._revision, expected=expected)

    def unmount(self, name, *, expected):
        return self._domain.unmount(self._host, name, expected=expected)

    def queue(self, directory, *, create=False, limit=32, limits=ProcessLimits()):
        return TaskQueue(directory, self._host, self._revision, create=create,
                         limit=limit, isolation=limits, authority=self._domain)

    def archived(self, directory, key):
        """Read completed history without importing the old computation graph."""
        path = (Path(directory) / "tasks.db").resolve()
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            [(raw,)] = db.execute("SELECT manifest FROM config").fetchall()
            spec = json.loads(raw)
            if spec[-1] != ["authority-v1", self._domain.identity]:
                raise PermissionError("archive belongs to a different authority")
            if spec[1] != self._revision:
                raise ValueError("archive version mismatch")
            result = _read(db, _name(key))
            if result.state not in {"DONE", "FAILED", "CANCELLED", "EXHAUSTED"}:
                raise ValueError("no terminal record")
            return result
