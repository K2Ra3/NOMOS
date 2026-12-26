"""Host-only read transactions and no-overwrite SQLite checkpoint exports."""

import json
import os
import sqlite3
from tempfile import TemporaryDirectory
from contextlib import closing
from pathlib import Path

from octavius.core._fill_writer import _identity, _ownership, _transaction

from .contracts import OPERATOR, ZERO, checked_text, digest, encode, positive
from . import wire
from .journal import Journal, _Progress, check_pages, check_watermark, _checks, _head, _schema, _verify_bindings
from .model import require


def _inspect(db, ledger, terminal=None):
    """Check receipt/audit linkage without re-running any trading decisions."""
    _schema(db)
    owner = _head(db)
    require(owner and owner[1] == ledger and owner[7] is None)
    state = json.loads(owner[10])
    reader = Journal(db, lambda: None, owner[2], ledger, owner[3], json.loads(owner[6]))
    receipts = []
    require(encode(state) == owner[10] and state["ledger"] == ledger)
    _verify_bindings(db, state)
    cursor = iter(db.execute("SELECT * FROM audit ORDER BY seq"))
    head = ZERO
    root = ZERO
    progress = _Progress()
    n = i = 0
    for seq, src, rid, raw, outcome, checksum in db.execute("SELECT * FROM journal ORDER BY seq"):
        accepted = reader._decode(raw, src, rid, checksum)
        env = accepted[0]
        result = json.loads(outcome)
        require(result["receipt_seq"] == seq and encode(result) == outcome)
        progress.accept(accepted, result)
        receipts.append(wire.receipt(accepted, result))
        if terminal is not None:
            terminal[src, rid] = result
        n += 1
        require(seq == n == accepted[1] and accepted[5] == head)
        require(env[1:4] == [ledger, src, rid])
        if seq == 1:
            require(env[4] == "genesis" and encode(accepted[9]) == owner[6])
        first = True
        while True:
            row = next(cursor, None)
            i += 1
            require(row and row[:2] == (i, seq))
            event = json.loads(row[2])
            require(event[1:4] == [ledger, str(i), head] and event[5] == str(seq))
            require(encode(event) == row[2] and digest(event) == row[3])
            require(event[6:8] == [result["fill_id"], str(accepted[2])])
            # Within each receipt all roots link directly. Across receipts
            # ingress first changes Q. Full replay proves that extra step.
            if not first or seq == 1:
                require(event[10] == root)
            first = False
            root, head = event[11], row[3]
            if event[4] == "RECEIPT_TERMINAL":
                require(event[9] == [digest(env), wire.outcome(result)])
                break
    require(n > 0 and next(cursor, None) is None)
    progress.verify(owner)
    # The accepted epoch, not an unconfirmed takeover, is bound to the
    # terminal audit root. Never expose a prior view under a newer fence.
    projection = wire.state(state, progress.epoch, receipts)
    require(encode(projection) == owner[8] and owner[11] == _checks(projection, state))
    require(head == owner[9] and root == digest(projection))
    if progress.epoch != owner[3]:
        return dict(status="RECOVERING", reason="UNCLOSED")
    return dict(state, receipt_seq=n, audit_seq=i, head=head, epoch=owner[3])


def inspect_snapshot(file, ledger, *, replay=False, terminal=None, require_closed=False):
    """The operator owns filesystem access. No writer epoch, decision or audit."""
    path = Path(file).absolute()
    inode = _identity(path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True,
                                 isolation_level=None, timeout=0)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        check_pages(db, path)
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        sealed = False
        wal = db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        if wal:
            sealed = check_watermark(db, path)
        if require_closed and not replay:
            raise ValueError("closed snapshot requires replay")
        if replay or (wal and not sealed):
            row = _head(db)
            require(row and row[1] == ledger)
            require(encode(json.loads(row[6])) == row[6])
            verifier = Journal(db, lambda: None, row[2], ledger, row[3], json.loads(row[6]))
            pending = verifier._recover_prefix()
            if pending:
                # No private execution or publication of the unresolved request.
                require(inode == _identity(path))
                return dict(status="RECOVERING", pending=pending[1],
                            receipt_seq=verifier.count, head=verifier.head)
        staged = {} if terminal is not None else None
        result = _inspect(db, ledger, staged)
        if (result.get("status") == "RECOVERING" or (wal and not sealed)
                or (require_closed and (row[5] or not sealed
                                         or result["checkpoint"] != result["receipt_seq"]))):
            # Even a fully settled final fill can precede the durable close.
            require(inode == _identity(path))
            return dict(status="RECOVERING", reason="UNCLOSED")
    require(inode == _identity(path))
    if terminal is not None:
        terminal.update(staged)
    return result


def export(writer, destination):
    """Export a verified checkpoint for offline inspection. Keep all versions."""
    path = Path(destination).absolute()
    _identity(path.parent, directory=True)
    require(writer.model.checkpoint == writer.count and not writer.row[7])
    # SQLite writes only in a private sibling directory. link() publishes
    # without clobbering a concurrent export, even across processes.
    with TemporaryDirectory(dir=path.parent, prefix=".nc-export-") as folder:
        stage = Path(folder) / "checkpoint.db"
        stage.touch(mode=0o600, exist_ok=False)
        with closing(sqlite3.connect(stage, isolation_level=None)) as target:
            writer.db.backup(target)
            require(target.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",))
            snapshot = _inspect(target, writer.model.ledger)
            require(snapshot["head"] == writer.head)
        with stage.open("rb") as verified:
            os.fsync(verified.fileno())
        os.link(stage, path)
        stage.unlink()
    # After publication, a directory sync error means durability is unknown.
    # Never remove the verified checkpoint on this path.
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
        return snapshot["head"]
    finally:
        os.close(fd)


def restore_backup(source, directory, ledger, *, expected_head, last_epoch,
                   approval, reconciliation):
    """Offline operator-only restore into an empty, isolated private directory.

    The operator supplies a trusted checkpoint hash, highest known writer epoch,
    approval reference and external reconciliation record. No live ledger swap.
    """
    for value in (approval, reconciliation, ledger, expected_head):
        require(checked_text(value).strip())
    require(positive(last_epoch) < 2**63 - 2)
    path = Path(source).absolute()
    inode = _identity(path)
    root = Path(directory).absolute()
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True,
                                 isolation_level=None, timeout=0)) as src:
        src.execute("PRAGMA trusted_schema=OFF")
        check_pages(src, path)
        src.execute("BEGIN")
        owner = _head(src)
        require(owner and owner[1] == ledger and owner[9] == expected_head)
        require(0 < owner[3] <= last_epoch and owner[7] is None)
        verifier = Journal(src, lambda: None, owner[2], ledger, owner[3], json.loads(owner[6]))
        require(verifier._recover_prefix() is None)
        require(verifier.count > 0 and verifier.model.checkpoint == verifier.count)
        # An offline export must bind its checkpoint to its own writer.
        # A takeover gap is recoverable only on the live WAL path.
        require(wire.state(verifier.model.snapshot(), owner[3], verifier.receipts)
                == verifier.projection)
        require(src.execute("PRAGMA journal_mode").fetchone() == ("delete",))
        with _ownership(root, True) as (target, token, guard):
            with closing(sqlite3.connect(target, isolation_level=None)) as db:
                db.execute("PRAGMA trusted_schema=OFF")
                src.backup(db)
                require(inode == _identity(path))
                require(db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",))
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA foreign_keys=ON")
                with _transaction(db, guard):
                    require(_head(db) == owner)
                    clone = Journal(db, guard, owner[2], ledger, owner[3], verifier.origin)
                    require(clone._recover_prefix() is None)
                    # Re-anchor and record the recovery receipt atomically.
                    epoch = last_epoch + 1
                    db.execute("UPDATE owner SET token=?,epoch=?,dirty=1,revision=revision+1",
                               (token, epoch))
                    clone.token, clone.epoch, clone.row = token, epoch, _head(db)
                    args = dict(epoch=epoch, damage=None, recovery=[
                        expected_head, last_epoch, approval, reconciliation])
                    rid = "restore-" + str(epoch) + "-" + expected_head
                    env = wire.envelope(clone.model, OPERATOR, rid, "session", args)
                    a = clone._accept(env, "session", args, 0)
                    db.execute("INSERT INTO journal VALUES (?,?,?,?,NULL,?)",
                               (a[1], OPERATOR, rid, encode(a), digest(a)))
                    clone._update(pending=digest(a), state=encode(clone._pending(a)))
                clone.seal()
                clone._terminal(a)
                clone.verify()
                fd = os.open(root, os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
                return clone.head


def verify_copy_binding(directory, copied_file):
    """Check the original writer identity against an offline private copy.

    Never open the original SQLite database for this diagnostic. Backups that
    are intentionally detached must use the separate restore protocol instead.
    """
    copied_file = Path(copied_file).absolute()
    _identity(copied_file)
    with _ownership(Path(directory).absolute(), False) as (_, token, guard):
        with closing(sqlite3.connect(copied_file.as_uri() + "?mode=ro", uri=True,
                                     isolation_level=None, timeout=0)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("BEGIN")
            row = _head(db)
            require(row and row[2] == token)
            guard()
