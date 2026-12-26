"""Host-only grant registry. A local SQLite transaction orders grants and publication."""

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from .general import Host, _name
from .workers import entry


def _contract(host, name, revision):
    part = host._parts[_name(name)]
    channels = [(k, "input" if k in host._inputs else "part") for k in part.reads]
    return json.dumps([_name(revision), entry(part.compute), channels])


class Authority:
    """One trusted local directory. Revocation is permanent for each queue binding."""

    def __init__(self, directory, *, create=False):
        root = Path(directory).resolve()
        self._file = root / "authority.db"
        if create:
            root.mkdir(mode=0o700)
        self.identity = None
        with self._write(create) as db:
            if create:
                db.execute("CREATE TABLE registry(id TEXT PRIMARY KEY)")
                db.execute("INSERT INTO registry VALUES (?)", (uuid4().hex,))
                db.execute("""CREATE TABLE grants(
                    name TEXT PRIMARY KEY, epoch INTEGER NOT NULL, contract TEXT)""")
                db.execute("""CREATE TABLE changes(
                    seq INTEGER PRIMARY KEY, name TEXT, epoch INTEGER, contract TEXT,
                    UNIQUE(name,epoch))""")
            [(self.identity,)] = db.execute("SELECT id FROM registry").fetchall()

    @contextmanager
    def _write(self, create=False):
        db = sqlite3.connect(self._file.as_uri() + ("?mode=rwc" if create else "?mode=rw"),
                             isolation_level=None, uri=True)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            if self.identity is not None:
                self._verify(db, "main")
            yield db
            db.commit()
        finally:
            db.close()

    def _verify(self, db, schema):
        if db.execute(f"SELECT id FROM {schema}.registry").fetchall() != [(self.identity,)]:
            raise PermissionError("authority identity changed")

    def history(self, after=0):
        with self._write() as db:
            return db.execute("SELECT * FROM changes WHERE seq>? ORDER BY seq LIMIT 256",
                              (after,)).fetchall()

    def epoch(self, name):
        with self._write() as db:
            row = db.execute("SELECT epoch FROM grants WHERE name=?", (_name(name),)).fetchone()
            return row[0] if row else 0

    def _replace(self, name, contract, expected):
        _name(name)
        if type(expected) is not int or expected < 0:
            raise ValueError("expected a nonnegative generation")
        with self._write() as db:
            row = db.execute("SELECT epoch,contract FROM grants WHERE name=?", (name,)).fetchone()
            current, old = row or (0, None)
            if current != expected:
                raise PermissionError("stale generation")
            if old == contract:
                return current
            args = (name, current + 1, contract)
            db.execute("INSERT OR REPLACE INTO grants VALUES (?,?,?)", args)
            db.execute("INSERT INTO changes(name,epoch,contract) VALUES (?,?,?)", args)
            return current + 1

    def grant(self, host: Host, name, revision, *, expected):
        with host._exclusive():
            return self._replace(name, _contract(host, name, revision), expected)

    def revoke(self, name, *, expected):
        return self._replace(name, None, expected)

    def unmount(self, host: Host, name, *, expected):
        """Withdraw globally before detaching locally. A crash leaves access closed."""
        with host._exclusive():
            host._check_removal(name)
            epoch = self.revoke(name, expected=expected)
            del host._parts[name]
            return epoch

    def _attach(self, db):
        db.execute("ATTACH DATABASE ? AS policy", (self._file.as_uri() + "?mode=rw",))

    def _preflight(self, graph, revision):
        with self._write() as db:
            if self._epochs(db, "main", graph, revision) is None:
                raise PermissionError("missing or incompatible grant")

    def _epochs(self, db, schema, graph, revision):
        current = {}
        for name in graph._parts:
            row = db.execute(f"SELECT epoch,contract FROM {schema}.grants WHERE name=?",
                             (name,)).fetchone()
            if row is None or row[1] != _contract(graph, name, revision):
                return None
            current[name] = row[0]
        return current

    def _sync(self, db, graph, revision, initialize):
        """Called inside the queue transaction, including the final result write."""
        self._verify(db, "policy")
        current = self._epochs(db, "policy", graph, revision)
        if current is None:
            if initialize:
                raise PermissionError("missing or incompatible grant")
            return False
        if initialize:
            db.execute("CREATE TABLE binding(name TEXT PRIMARY KEY, epoch INTEGER NOT NULL)")
            db.executemany("INSERT INTO binding VALUES (?,?)", current.items())
        return dict(db.execute("SELECT name,epoch FROM binding")) == current
