"""Local Linux task spool for trusted, replayable read-only computations."""

import base64
import fcntl
import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from .authority import Authority
from .general import Host, Result, _name
from .workers import ProcessLimits, entry, run_node

MAX_ATTEMPTS = 3


@dataclass(frozen=True, slots=True)
class Task:
    key: str
    state: str
    attempts: int
    results: tuple[Result, ...] = ()


class _Cancelled(Exception):
    pass


def _encode(data):
    return base64.b64encode(data).decode("ascii") if data is not None else None


def _decode(data):
    return base64.b64decode(data, validate=True) if data is not None else None


def _quota(limit):
    if type(limit) is not int or not 1 <= limit <= 1024:
        raise ValueError("capacity must be 1..1024")
    return limit


def _event(db, key, event):
    db.execute("INSERT INTO events(task,event) VALUES (?,?)", (key, event))


def _cancel_open(db):
    db.execute("""INSERT INTO events(task,event)
        SELECT task,'CANCELLED' FROM jobs
        WHERE state IN ('QUEUED','RUNNING') ORDER BY seq""")
    db.execute("""UPDATE jobs SET state='CANCELLED',frame=NULL
        WHERE state IN ('QUEUED','RUNNING')""")


def _proof(key, digest, link_hash, output):
    return hashlib.sha256(json.dumps([key, digest, link_hash, output]).encode()).hexdigest()


def _seal(db, key, digest, output):
    # Only version-pinned submissions have a provenance row.
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pins'").fetchone():
        row = db.execute("SELECT checksum FROM pins WHERE task=?", (key,)).fetchone()
        if row:
            db.execute("INSERT INTO proofs VALUES (?,?)", (key, _proof(key, digest, row[0], output)))


def _read(db, key):
    row = db.execute("SELECT state,attempts,output FROM jobs WHERE task=?", (key,)).fetchone()
    if row is None:
        raise KeyError(key)
    state, attempts, output = row
    return Task(key, state, attempts, tuple(
        Result(name, status, _decode(value))
        for name, status, value in json.loads(output or "[]")))


class TaskQueue:
    """Operator API. One fixed graph and one active worker per private directory."""

    def __init__(self, directory, host: Host, revision: str, *, create=False, limit=32,
                 isolation: ProcessLimits | None = None, authority: Authority | None = None):
        self._root = Path(directory).resolve()
        with host._exclusive():
            self._graph = Host(tuple(host._inputs))
            self._graph._parts.update(host._parts)
        manifest = [1, _name(revision), sorted(self._graph._inputs),
                    [(p.name, p.reads) for p in self._graph._parts.values()]]
        self._limits = isolation
        if isolation is not None:
            if type(isolation) is not ProcessLimits:
                raise ValueError("expected ProcessLimits")
            self._targets = {p.name: entry(p.compute) for p in self._graph._parts.values()}
            manifest.append(["process-v1", isolation.wall_ms, isolation.memory_mib,
                             self._targets])
        self._authority = authority
        self._revision = revision
        if authority is not None:
            if type(authority) is not Authority or isolation is None:
                raise ValueError("managed queues require Authority and ProcessLimits")
            manifest.append(["authority-v1", authority.identity])
        self._manifest = json.dumps(manifest)
        self._file = self._root / "tasks.db"
        if create:
            _quota(limit)
            if authority is not None:
                authority._preflight(self._graph, revision)
            self._root.mkdir(mode=0o700)
            with self._transaction(initialize=True) as db:
                db.execute("CREATE TABLE config(manifest TEXT, capacity INTEGER)")
                db.execute("INSERT INTO config VALUES (?,?)", (self._manifest, limit))
                db.execute("CREATE TABLE revoked(name TEXT PRIMARY KEY)")
                db.execute("""CREATE TABLE jobs(
                    seq INTEGER PRIMARY KEY, task TEXT UNIQUE, digest TEXT, frame TEXT,
                    state TEXT, attempts INTEGER DEFAULT 0, output TEXT)""")
                db.execute("CREATE INDEX pending ON jobs(state,seq)")
                db.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY, task TEXT, event TEXT)")
                _event(db, None, f"CAPACITY {limit}")
        else:
            with self._transaction():
                pass

    @contextmanager
    def _transaction(self, *, initialize=False, polling=False):
        mode = "rwc" if initialize else "rw"
        db = sqlite3.connect(self._file.as_uri() + "?mode=" + mode, uri=True,
                             isolation_level=None, timeout=0 if polling else 5)
        try:
            db.execute("PRAGMA synchronous=FULL")
            if self._authority is not None:
                self._authority._attach(db)
            db.execute("BEGIN" if polling else "BEGIN IMMEDIATE")
            if not initialize:
                if db.execute("SELECT manifest FROM config").fetchall() != [(self._manifest,)]:
                    raise ValueError("graph or version mismatch")
            if self._authority is not None:
                active = self._authority._sync(db, self._graph, self._revision, initialize)
                if not active:
                    if polling:
                        raise _Cancelled
                    if db.execute("INSERT OR IGNORE INTO revoked VALUES ('@domain')").rowcount:
                        _event(db, None, "RETIRED")
                    _cancel_open(db)
            yield db
            db.commit()
        finally:
            db.close()  # roll back any unfinished transaction

    def capacity(self, limit):
        """Lower limits stop new admission without evicting accepted tasks."""
        with self._transaction() as db:
            db.execute("UPDATE config SET capacity=?", (_quota(limit),))
            _event(db, None, f"CAPACITY {limit}")

    def revoke(self, name):
        if _name(name) not in self._graph._parts:
            raise KeyError(name)
        with self._transaction() as db:
            if db.execute("INSERT OR IGNORE INTO revoked VALUES (?)", (name,)).rowcount:
                _event(db, None, "REVOKE " + name)
                _cancel_open(db)

    def authorize(self, name):
        if _name(name) not in self._graph._parts:
            raise KeyError(name)
        with self._transaction() as db:
            if db.execute("DELETE FROM revoked WHERE name=?", (name,)).rowcount:
                _event(db, None, "AUTHORIZE " + name)

    def submit(self, key, inputs):
        with self._transaction() as db:
            return self._admit(db, key, inputs)

    def _admit(self, db, key, inputs):
        _name(key)
        frame = json.dumps({k: _encode(v) for k, v in self._graph._frame(inputs).items()},
                           sort_keys=True)
        digest = hashlib.sha256(frame.encode()).hexdigest()
        old = db.execute("SELECT digest FROM jobs WHERE task=?", (key,)).fetchone()
        if old:
            if old[0] != digest:
                raise ValueError("task input conflict")
            return _read(db, key)
        if db.execute("SELECT 1 FROM revoked").fetchone():
            raise PermissionError("graph contains revoked part")
        count, = db.execute("SELECT count(*) FROM jobs WHERE state IN ('QUEUED','RUNNING')").fetchone()
        if count >= db.execute("SELECT capacity FROM config").fetchone()[0]:
            raise OverflowError("queue full")
        db.execute("INSERT INTO jobs(task,digest,frame,state) VALUES (?,?,?,'QUEUED')",
                   (key, digest, frame))
        _event(db, key, "QUEUED")
        return _read(db, key)

    def get(self, key):
        with self._transaction() as db:
            return _read(db, _name(key))

    def cancel(self, key):
        """Retire one job without withdrawing grants from other jobs."""
        with self._transaction() as db:
            if db.execute("""UPDATE jobs SET state='CANCELLED',frame=NULL
                    WHERE task=? AND state IN ('QUEUED','RUNNING')""", (_name(key),)).rowcount:
                _event(db, key, "CANCELLED")
            return _read(db, key)

    def history(self, after=0):
        with self._transaction() as db:
            return db.execute("SELECT * FROM events WHERE seq>? ORDER BY seq LIMIT 256",
                              (after,)).fetchall()

    def run_next(self) -> Task | None:
        """A process exit releases the worker lock. Reclaim oldest unfinished job."""
        fd = os.open(self._root, os.O_DIRECTORY | os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return self._work()
        finally:
            os.close(fd)

    def _work(self):
        with self._transaction() as db:
            row = db.execute("""SELECT task,frame,digest,state,attempts FROM jobs
                WHERE state IN ('QUEUED','RUNNING') ORDER BY seq LIMIT 1""").fetchone()
            if row is None:
                return None
            key, frame, digest, state, attempts = row
            if attempts >= MAX_ATTEMPTS:
                db.execute("UPDATE jobs SET state='EXHAUSTED',frame=NULL WHERE task=?", (key,))
                _event(db, key, "EXHAUSTED")
                return _read(db, key)
            if hashlib.sha256(frame.encode()).hexdigest() != digest:
                raise ValueError("input checksum mismatch")
            values = self._graph._frame({k: _decode(v) for k, v in json.loads(frame).items()})
            db.execute("UPDATE jobs SET state='RUNNING',attempts=attempts+1 WHERE task=?", (key,))
            _event(db, key, "RETRY" if state == "RUNNING" else "RUNNING")

        def check():
            with self._transaction() as db:
                if _read(db, key).state != "RUNNING":
                    raise _Cancelled

        def poll():
            # Never wait behind a busy writer while supervising a live process.
            try:
                with self._transaction(polling=True) as db:
                    if _read(db, key).state != "RUNNING":
                        raise _Cancelled
            except sqlite3.OperationalError as exc:
                if getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_BUSY:
                    raise

        def dispatch(name, view):
            return run_node(name, self._targets[name], view, poll, self._limits)

        try:
            results = self._graph._evaluate(
                values, check, dispatch if self._limits is not None else None)
        except _Cancelled:
            return self.get(key)
        output = json.dumps([(r.name, r.status, _encode(r.output)) for r in results])
        final = "DONE" if all(r.status == "OK" for r in results) else "FAILED"
        with self._transaction() as db:
            if db.execute("""UPDATE jobs SET state=?,output=?,frame=NULL
                    WHERE task=? AND state='RUNNING'""", (final, output, key)).rowcount:
                _seal(db, key, digest, output)
                if self._limits is not None:
                    for result in results:
                        _event(db, key, f"NODE {result.name} {result.status}")
                _event(db, key, final)
            return _read(db, key)
