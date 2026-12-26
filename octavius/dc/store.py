"""Immutable versioned bytes and evidence links for one trusted local authority."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from .authority import Authority
from .general import _name, _payload


def _digest(*parts):
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class Ref:
    name: str
    version: int
    digest: str


@dataclass(frozen=True, slots=True)
class Record:
    ref: Ref
    data: bytes
    source: str
    parents: tuple[Ref, ...]
    kind: str


def _links(parents):
    if type(parents) is not tuple or len(parents) > 16:
        raise ValueError("expected up to sixteen references")
    for p in parents:
        if type(p) is not Ref or type(p.version) is not int or p.version < 1:
            raise ValueError("bad reference")
        _name(p.name)
        if type(p.digest) is not str or len(p.digest) != 64:
            raise ValueError("bad digest")
    return json.dumps([(p.name, p.version, p.digest) for p in parents], separators=(",", ":"))


def _fields(name, data, source, kind, parents):
    _name(name)
    _payload(data)
    if type(source) is not str or not source.strip() or len(source.encode()) > 2048:
        raise ValueError("expected bounded provenance")
    if kind not in ("data", "result", "note") or (kind != "data" and not parents):
        raise ValueError("derived records need evidence")
    if kind == "note":
        if not data.decode("utf-8").strip():
            raise ValueError("empty note")
    return _links(parents)


def _record(row, uid):
    if row is None:
        raise KeyError("unknown version")
    seq, name, version, data, source, links, kind, previous, digest = row
    parents = tuple(Ref(*p) for p in json.loads(links))
    if links != _fields(name, data, source, kind, parents) or digest != _digest(
            uid, seq, name, version, data.hex(), source, links, kind, previous):
        raise ValueError("record checksum mismatch")
    return Record(Ref(name, version, digest), data, source, parents, kind)


class Store:
    """Operator-owned journal. Keep it outside the ledger and worker directories."""

    def __init__(self, directory, authority: Authority, *, create=False, quota=64 << 20):
        if type(authority) is not Authority:
            raise ValueError("authority required")
        self.domain = authority.identity
        root = Path(directory).resolve()
        self._file = root / "records.db"
        if create:
            if type(quota) is not int or not 1 <= quota <= 1 << 40:
                raise ValueError("invalid payload quota")
            root.mkdir(mode=0o700)
        with self._db(create=create) as db:
            if create:
                uid = uuid4().hex
                db.execute("""CREATE TABLE meta(format,domain,uid,quota,used,total,tip)""")
                db.execute("INSERT INTO meta VALUES (2,?,?,?,0,0,?)",
                           (self.domain, uid, quota, _digest(self.domain, uid, quota)))
                db.execute("""CREATE TABLE records(
                    seq INTEGER PRIMARY KEY,name TEXT,version INTEGER,data BLOB,
                    source TEXT,links TEXT,kind TEXT,previous TEXT,digest TEXT,
                    UNIQUE(name,version))""")
            [(fmt, domain, self.uid, self.quota)] = db.execute(
                "SELECT format,domain,uid,quota FROM meta").fetchall()
            if (fmt, domain) != (2, self.domain):
                raise PermissionError("store format or domain mismatch")
            self._verify(db)

    @contextmanager
    def _db(self, *, create=False, write=False):
        mode = "rwc" if create else "rw"
        with closing(sqlite3.connect(self._file.as_uri() + "?mode=" + mode,
                                    uri=True, isolation_level=None)) as db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE" if create or write else "BEGIN")
            if hasattr(self, "uid"):
                if db.execute("SELECT format,domain,uid,quota FROM meta").fetchall() != [
                        (2, self.domain, self.uid, self.quota)]:
                    raise PermissionError("store replaced")
            yield db
            db.commit()

    def _verify(self, db):
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise ValueError("invalid store")
        tip, count, used = _digest(self.domain, self.uid, self.quota), 0, 0
        versions = {}
        for row in db.execute("SELECT * FROM records ORDER BY seq"):
            rec = _record(row, self.uid)
            count += 1
            used += len(rec.data)
            if (row[0] != count or row[7] != tip or
                    rec.ref.version != versions.get(rec.ref.name, 0) + 1):
                raise ValueError("broken history")
            for p in rec.parents:
                if versions.get(p.name, 0) < p.version:
                    raise ValueError("forward evidence")
                self._resolve(db, p)
            versions[rec.ref.name] = rec.ref.version
            tip = rec.ref.digest
        if used > self.quota or db.execute("SELECT used,total,tip FROM meta").fetchall() != [
                (used, count, tip)]:
            raise ValueError("store totals mismatch")
        return tip

    def verify(self):
        with self._db() as db:
            return self._verify(db)

    def _resolve(self, db, ref):
        _links((ref,))
        rec = _record(db.execute("SELECT * FROM records WHERE name=? AND version=?",
                                 (ref.name, ref.version)).fetchone(), self.uid)
        if rec.ref != ref:
            raise ValueError("reference mismatch")
        return rec

    def read(self, ref):
        with self._db() as db:
            return self._resolve(db, ref)

    def latest(self, name):
        with self._db() as db:
            return _record(db.execute("SELECT * FROM records WHERE name=? ORDER BY version DESC LIMIT 1",
                                      (_name(name),)).fetchone(), self.uid)

    def search(self, phrase, *, after=0):
        """Literal search of note text, name and provenance. Cursor is the sequence."""
        if type(phrase) is not str or not phrase or len(phrase) > 256:
            raise ValueError("invalid search")
        with self._db() as db:
            rows = db.execute("""SELECT * FROM records WHERE seq>? AND
                (instr(name,?) OR instr(source,?) OR (kind='note' AND instr(CAST(data AS TEXT),?)))
                ORDER BY seq LIMIT 64""", (after, phrase, phrase, phrase))
            return [(r[0], _record(r, self.uid)) for r in rows]

    def put(self, name, data, *, source, expected, parents=(), kind="data"):
        """Append on matching version. An identical retry returns its original ref."""
        links = _fields(name, data, source, kind, parents)
        if type(expected) is not int or not 0 <= expected < 2**63 - 1:
            raise ValueError("invalid version")
        with self._db(write=True) as db:
            for p in parents:
                self._resolve(db, p)
            old = db.execute("SELECT * FROM records WHERE name=? AND version=?",
                             (name, expected + 1)).fetchone()
            if old:
                rec = _record(old, self.uid)
                if (rec.data, rec.source, rec.kind, rec.parents) == (data, source, kind, parents):
                    return rec.ref
                raise ValueError("version conflict")
            if db.execute("SELECT coalesce(max(version),0) FROM records WHERE name=?",
                          (name,)).fetchone()[0] != expected:
                raise ValueError("version gap")
            used, count, tip = db.execute("SELECT used,total,tip FROM meta").fetchone()
            if used + len(data) > self.quota:
                raise OverflowError("payload quota exhausted")
            fields = (count + 1, name, expected + 1, data.hex(), source, links, kind, tip)
            digest = _digest(self.uid, *fields)
            db.execute("INSERT INTO records VALUES (?,?,?,?,?,?,?,?,?)",
                       (*fields[:3], data, *fields[4:], digest))
            db.execute("UPDATE meta SET used=?,total=?,tip=?", (used + len(data), count + 1, digest))
            return Ref(name, expected + 1, digest)

    def migrate(self, ref, *, schema, convert):
        """Transform one pinned dataset, retaining its entire previous representation."""
        prior = self.read(ref)
        if prior.kind != "data":
            raise ValueError("expected a source dataset")
        revision = _name(schema)
        data = convert(prior.data)
        return self.put(ref.name, data, expected=ref.version, parents=(ref,),
                        source=f"schema/{revision}")

    def backup(self, destination):
        """Copy a consistent database, publish without replacement, return trusted tip."""
        target = Path(destination)
        temp = target.with_name("." + uuid4().hex)
        temp.touch(mode=0o600, exist_ok=False)
        try:
            with self._db() as db, closing(sqlite3.connect(temp)) as copy:
                tip = self._verify(db)
                db.backup(copy)
                if self._verify(copy) != tip:
                    raise ValueError("copy changed")
            temp.chmod(0o600)
            os.link(temp, target)
            return tip
        finally:
            temp.unlink(missing_ok=True)

    @classmethod
    def restore(cls, archive, directory, authority, *, expected_tip):
        """Rebuild into a fresh directory only. Never install over a running store."""
        root = Path(directory).resolve()
        with closing(sqlite3.connect(Path(archive).resolve().as_uri() + "?mode=ro", uri=True)) as src:
            src.execute("BEGIN")
            [(fmt, domain, uid, quota, tip)] = src.execute(
                "SELECT format,domain,uid,quota,tip FROM meta").fetchall()
            if (fmt, domain, tip) != (2, authority.identity, expected_tip):
                raise ValueError("wrong recovery point")
            # Validate the private copy before publishing the target file. A corrupt
            # backup must not consume the destination or prevent a clean retry.
            with TemporaryDirectory(dir=root.parent) as staging:
                with closing(sqlite3.connect(Path(staging) / "records.db")) as dest:
                    src.backup(dest)
                checked = cls(staging, authority)
                if checked.uid != uid or checked.quota != quota or checked.verify() != expected_tip:
                    raise ValueError("unverified recovery")
                root.mkdir(mode=0o700)
                os.link(checked._file, root / "records.db")
        return cls(root, authority)
