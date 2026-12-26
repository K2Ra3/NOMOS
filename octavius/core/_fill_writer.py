"""Paper-only recovery session, Linux local storage with reliable flock/fsync.

Use one owned 0700 directory per ledger on a trusted filesystem. Never rename,
replace or unlink live files, fork with an open session, or share SQLite handles
with other code. No clock-based takeover, automatic migration, or trading API.
A failed first bootstrap may leave files for inspection; never erase/reseed them.
"""

import fcntl
import os
import sqlite3
import stat
from contextlib import closing, contextmanager
from hashlib import sha256
from pathlib import Path
from threading import Lock

from ._fill_identity import checked_text, derived_id
from ._fill_index import (
    IndexInconsistent, WriterConflict, WriterUnavailable, _require_transaction, _validate_stored, create_index,
    storage_errors, validate_index,
)

_VERSION = 2  # Deliberately incompatible with the unguarded v1 binding helper.
_MAX = 2**63 - 1
_CONTROL = """CREATE TABLE main.writer_control (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    lock_id BLOB NOT NULL CHECK (length(lock_id) = 32),
    epoch INTEGER NOT NULL CHECK (epoch >= 1),
    checks INTEGER NOT NULL CHECK (checks >= 0)
) STRICT"""


def _identity(path, directory=False):
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    if (not kind(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o077 or (not directory and info.st_nlink != 1)):
        raise WriterUnavailable("unsafe store path")
    return info.st_dev, info.st_ino


def _acquire(fd):
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        raise WriterConflict("exclusive file lock unavailable") from exc
    except OSError as exc:
        raise WriterUnavailable("exclusive file lock unavailable") from exc


@contextmanager
def _ownership(root, create):
    directory = _identity(root, directory=True)
    lock = root / "writer.lock"
    path = root / "paper.db"
    flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_CREAT | os.O_EXCL
        if any(root.iterdir()):
            raise IndexInconsistent("creation requires an empty private directory")
    fd = os.open(lock, flags, 0o600)
    try:
        _acquire(fd)
        info = os.fstat(fd)
        inode = (info.st_dev, info.st_ino)
        if _identity(lock) != inode:
            raise WriterUnavailable("lock file changed during acquisition")
        if create:
            if os.write(fd, os.urandom(32)) != 32:
                raise WriterUnavailable("incomplete lock identity")
            os.fsync(fd)
            os.close(os.open(path, flags, 0o600))
        token = os.pread(fd, 33, 0)
        if len(token) != 32:
            raise IndexInconsistent("missing lock identity")
        database = _identity(path)
        fingerprint = sha256(token + repr((inode, database)).encode("ascii")).digest()
        for suffix in ("-wal", "-shm", "-journal"):
            sidecar = root / (path.name + suffix)
            if os.path.lexists(sidecar):
                _identity(sidecar)

        def guard():
            try:
                _acquire(fd)
                if (_identity(root, True) != directory or _identity(lock) != inode
                        or _identity(path) != database or os.pread(fd, 33, 0) != token):
                    raise WriterUnavailable("store identity changed")
            except OSError as exc:
                raise WriterUnavailable("store unavailable") from exc

        guard()
        yield path, fingerprint, guard
    finally:
        # Closing releases flock. Never unlink the lock between sessions.
        os.close(fd)


@contextmanager
def _transaction(db, guard):
    with storage_errors():
        guard()
        db.execute("BEGIN IMMEDIATE")
        try:
            _require_transaction(db)
            yield
            guard()
            db.commit()
        except BaseException:
            db.rollback()
            raise


def _inspect(db, ledger, token):
    validate_index(db, ledger, version=_VERSION, extra=(_CONTROL,))
    if [row[0] for row in db.execute("PRAGMA main.integrity_check")] != ["ok"]:
        raise IndexInconsistent("SQLite integrity check failed")
    for key, source, event, intent, digest, raw in db.execute(
        "SELECT fill_id, source, event, intent, digest, payload FROM main.fill_binding"
    ):
        try:
            computed = derived_id(ledger, source, event)
        except ValueError as exc:
            raise IndexInconsistent("invalid binding key") from exc
        if key != computed or sha256(raw).digest() != digest:
            raise IndexInconsistent("damaged binding")
        _validate_stored(raw, ledger, source, event, intent)
    rows = db.execute("SELECT singleton, lock_id, epoch, checks FROM main.writer_control").fetchmany(2)
    if len(rows) != 1 or rows[0][:2] != (1, token):
        raise IndexInconsistent("missing or mismatched writer control")
    return rows[0][2:]


class RecoverySession:
    """Only a successful structural recovery check can be recorded. Never OPEN."""

    def __init__(self, db, guard, ledger, token, epoch):
        self._db = db
        self._guard = guard
        self._ledger = ledger
        self._token = token
        self._epoch = epoch
        self._pid = os.getpid()
        self._mutex = Lock()
        self._state = "RECOVERING"

    @property
    def epoch(self):
        return self._epoch

    @property
    def state(self):
        return self._state

    def verify_structure(self, *, expected_epoch: int, expected_checks: int) -> int:
        """Record a structural check at the expected session revision, atomically."""
        if os.getpid() != self._pid:
            raise WriterUnavailable("inherited session")
        with self._mutex:
            if (self._state != "RECOVERING" or type(expected_epoch) is not int
                    or expected_epoch != self._epoch or type(expected_checks) is not int
                    or not 0 <= expected_checks < _MAX):
                raise WriterUnavailable("inactive session or stale request")
            try:
                with _transaction(self._db, self._guard):
                    epoch, checks = _inspect(self._db, self._ledger, self._token)
                    if epoch != self._epoch:
                        raise WriterUnavailable("superseded session")
                    if checks != expected_checks:
                        raise _StaleRevision("unexpected check revision")
                    changed = self._db.execute("""
                        UPDATE main.writer_control SET checks=checks+1
                        WHERE singleton=1 AND lock_id=? AND epoch=? AND checks=?
                    """, (self._token, self._epoch, expected_checks))
                    if changed.rowcount != 1:
                        raise WriterUnavailable("lost writer fence")
            except _StaleRevision:
                raise
            except BaseException:
                self._state = "LOCKED_UNKNOWN"
                raise
            return expected_checks + 1

    def _close(self):
        with self._mutex:
            self._state = "CLOSED"


class _StaleRevision(WriterUnavailable):
    """A stale caller does not invalidate a healthy owner."""


@contextmanager
def recovery_session(directory: Path, ledger: str, *, create=False):
    """Explicit genesis or existing store only. Release SQLite before flock."""
    checked_text(ledger)
    if type(create) is not bool:
        raise ValueError("creation requires an explicit boolean")
    root = Path(directory).absolute()
    with _ownership(root, create) as (path, token, guard):
        with closing(sqlite3.connect(
            path.as_uri() + "?mode=rw", uri=True, isolation_level=None,
            timeout=0, check_same_thread=False,
        )) as db:
            with storage_errors():
                db.execute("PRAGMA trusted_schema=OFF")
                db.execute("PRAGMA foreign_keys=ON")
                db.execute("PRAGMA synchronous=FULL")
                pragma = "PRAGMA main.journal_mode" + ("=WAL" if create else "")
                if db.execute(pragma).fetchone()[0] != "wal":
                    raise IndexInconsistent("WAL required")
            with _transaction(db, guard):
                if create:
                    create_index(db, ledger)
                    db.execute(_CONTROL)
                    db.execute("INSERT INTO main.writer_control VALUES (1, ?, 1, 0)", (token,))
                    db.execute(f"PRAGMA main.user_version={_VERSION}")
                    epoch, _ = _inspect(db, ledger, token)
                else:
                    old, checks = _inspect(db, ledger, token)
                    if old == _MAX:
                        raise IndexInconsistent("epoch exhausted")
                    epoch = old + 1
                    changed = db.execute("""
                        UPDATE main.writer_control SET epoch=?, checks=0
                        WHERE singleton=1 AND lock_id=? AND epoch=? AND checks=?
                    """, (epoch, token, old, checks))
                    if changed.rowcount != 1:
                        raise WriterUnavailable("takeover failed")
            session = RecoverySession(db, guard, ledger, token, epoch)
            try:
                yield session
            finally:
                session._close()
