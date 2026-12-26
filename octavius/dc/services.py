"""Measured local scheduling and version-pinned computation for managed queues."""

import fcntl
import base64
import hashlib
import json
import os
import sqlite3
import time
from contextlib import closing
from fractions import Fraction
from pathlib import Path
from uuid import uuid4

from .general import _name
from .store import Ref, Store
from .tasks import TaskQueue, _proof, _read


def summarize(inputs):
    """Compute exact moments on integer units, including negative values."""
    values = json.loads(inputs["series"])
    if (type(values) is not list or not 1 <= len(values) <= 4096 or
            any(type(x) is not int or abs(x) >= 10**36 for x in values)):
        raise ValueError("expected a bounded integer series")
    mean = Fraction(sum(values), len(values))
    return json.dumps(dict(count=len(values), minimum=min(values), maximum=max(values),
                           total=sum(values), mean=[mean.numerator, mean.denominator]),
                      sort_keys=True, separators=(",", ":")).encode()


class Flow:
    """Only the operator resolves store references or publishes a successful job."""

    def __init__(self, store: Store, queue: TaskQueue):
        if queue._authority is None or store.domain != queue._authority.identity:
            raise PermissionError("expected a managed queue from this domain")
        self.store = store
        self.queue = queue
        with queue._transaction() as db:
            db.execute("CREATE TABLE IF NOT EXISTS service(id TEXT, store TEXT)")
            db.execute("""CREATE TABLE IF NOT EXISTS pins(
                task TEXT PRIMARY KEY, link TEXT, checksum TEXT)""")
            db.execute("CREATE TABLE IF NOT EXISTS proofs(task TEXT PRIMARY KEY, seal TEXT)")
            if not db.execute("SELECT 1 FROM service").fetchone():
                db.execute("INSERT INTO service VALUES (?,?)", (uuid4().hex, store.uid))
            [(self.identity, uid)] = db.execute("SELECT id,store FROM service").fetchall()
            if uid != store.uid:
                raise PermissionError("wrong data store")

    def _check(self, db):
        if db.execute("SELECT id,store FROM service").fetchall() != [
                (self.identity, self.store.uid)]:
            raise PermissionError("queue replaced")

    def _checksum(self, key, link):
        return hashlib.sha256(json.dumps([self.identity, key, link]).encode()).hexdigest()

    def submit(self, key, inputs):
        """Pin named versions, even when two versions have the same payload."""
        _name(key)
        if type(inputs) is not dict or not inputs or len(inputs) > 16:
            raise ValueError("expected named references")
        refs = {_name(k): self.store.read(v) for k, v in inputs.items()}
        link = json.dumps({k: [r.ref.name, r.ref.version, r.ref.digest]
                           for k, r in refs.items()}, sort_keys=True)
        with self.queue._transaction() as db:
            self._check(db)
            row = db.execute("SELECT link,checksum FROM pins WHERE task=?", (key,)).fetchone()
            if row:
                if row != (link, self._checksum(key, link)):
                    raise ValueError("task reference conflict")
            elif db.execute("SELECT 1 FROM jobs WHERE task=?", (key,)).fetchone():
                raise ValueError("untracked task")
            else:
                db.execute("INSERT INTO pins VALUES (?,?,?)", (key, link, self._checksum(key, link)))
            return self.queue._admit(db, key, {k: r.data for k, r in refs.items()})

    def publish(self, key, node, target, *, expected):
        """Keep the authority lock through publication. Retry with the same expected version."""
        _name(key)
        _name(node)
        with self.queue._transaction() as db:
            self._check(db)
            if db.execute("SELECT 1 FROM revoked").fetchone():
                raise PermissionError("withdrawn computation")
            task = _read(db, key)
            if task.state != "DONE":
                raise ValueError("only successful tasks can publish")
            row = db.execute("SELECT link,checksum FROM pins WHERE task=?", (key,)).fetchone()
            if not row or self._checksum(key, row[0]) != row[1]:
                raise ValueError("missing or damaged provenance")
            refs = {k: Ref(*r) for k, r in json.loads(row[0]).items()}
            parents = tuple(refs.values())
            frame = json.dumps({k: base64.b64encode(self.store.read(v).data).decode("ascii")
                                for k, v in refs.items()}, sort_keys=True)
            digest = hashlib.sha256(frame.encode()).hexdigest()
            saved = db.execute("""SELECT digest,output,seal FROM jobs JOIN proofs USING(task)
                                  WHERE task=?""", (key,)).fetchone()
            if (not saved or saved[0] != digest or
                    _proof(key, digest, row[1], saved[1]) != saved[2]):
                raise ValueError("unverified result")
            source = f"task/{self.identity}/{self.queue._revision}/{key}/{node}"
            for result in task.results:
                if result.name == node and result.status == "OK":
                    return self.store.put(target, result.output, source=source, expected=expected,
                                          parents=parents, kind="result")
            raise KeyError(node)


class Scheduler:
    """One serial dispatcher per directory, with durable weighted round-robin turns."""

    def __init__(self, directory, lanes, *, memory_mib, wall_ms, create=False):
        if not 1 <= len(lanes) <= 32:
            raise ValueError("expected 1..32 lanes")
        if type(memory_mib) is not int or type(wall_ms) is not int or min(memory_mib, wall_ms) < 1:
            raise ValueError("invalid budget")
        self._flows, self._turns = {}, []
        identities = set()
        config = []
        for name, (flow, weight) in lanes.items():
            _name(name)
            if type(weight) is not int or not 1 <= weight <= 8:
                raise ValueError("invalid weight")
            if flow.identity in identities:
                raise ValueError("duplicate queue")
            identities.add(flow.identity)
            limits = flow.queue._limits
            if limits.memory_mib > memory_mib or limits.wall_ms > wall_ms:
                raise ValueError("worker exceeds budget")
            if config and flow.store.domain != config[0][1]:
                raise PermissionError("mixed domains")
            config.append((name, flow.store.domain, flow.identity, weight))
            self._flows[name] = flow
            self._turns.extend([name] * weight)
        self._config = json.dumps([config, memory_mib, wall_ms])
        self._root = Path(directory).resolve()
        if create:
            self._root.mkdir(mode=0o700)
        self._uri = (self._root / "scheduler.db").as_uri()
        with closing(self._open(create)) as db, db:
            if create:
                db.execute("CREATE TABLE state(config TEXT,cursor INTEGER)")
                db.execute("INSERT INTO state VALUES (?,0)", (self._config,))
                db.execute("""CREATE TABLE runs(seq INTEGER PRIMARY KEY,lane TEXT,
                            task TEXT,state TEXT,elapsed_ns INTEGER)""")
            self._cursor(db)

    def _open(self, create=False):
        return sqlite3.connect(self._uri + ("?mode=rwc" if create else "?mode=rw"), uri=True)

    def _cursor(self, db):
        [(saved, i)] = db.execute("SELECT config,cursor FROM state").fetchall()
        if saved != self._config or type(i) is not int or not 0 <= i < len(self._turns):
            raise ValueError("scheduler configuration mismatch")
        return i

    def history(self, after=0):
        with closing(self._open()) as db:
            self._cursor(db)
            return db.execute("SELECT * FROM runs WHERE seq>? ORDER BY seq LIMIT 256",
                              (after,)).fetchall()

    def step(self):
        """Return one turn, skipping empty or busy queues. No background loop."""
        fd = os.open(self._root, os.O_DIRECTORY | os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with closing(self._open()) as db:
                start = self._cursor(db)
                visited = set()
                for offset in range(len(self._turns)):
                    slot = (start + offset) % len(self._turns)
                    name = self._turns[slot]
                    if name in visited:
                        continue
                    visited.add(name)
                    flow = self._flows[name]
                    with flow.queue._transaction() as tx:
                        flow._check(tx)
                    begin = time.monotonic_ns()
                    try:
                        task = flow.queue.run_next()
                    except BlockingIOError:
                        continue
                    if task is None:
                        continue
                    with db:
                        db.execute("UPDATE state SET cursor=?", ((slot+1) % len(self._turns),))
                        db.execute("INSERT INTO runs(lane,task,state,elapsed_ns) VALUES (?,?,?,?)",
                                   (name, task.key, task.state, time.monotonic_ns() - begin))
                    return name, task
                return None
        finally:
            os.close(fd)
