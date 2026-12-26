"""Private derived-event index for a caller-owned SQLite transaction.

The future authority must handle admission, receipt, fencing, halt and atomic
ledger changes. This module neither commits nor opens a database or submits
a trade. A missing row is never permission to trade.

Use a dedicated main database, a single serialized writer and BEGIN IMMEDIATE.
The caller owns commit/rollback. On WriterUnavailable, roll back the entire
transaction and re-read all keys in a fresh transaction with the same identity.
"""

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256

from ._fill_identity import EconomicFill, checked_text, derived_id


SCHEMA_VERSION = 1


class WriterUnavailable(RuntimeError):
    """No binding decision was made. Discard the caller's snapshot."""


class WriterConflict(WriterUnavailable):
    """Another process holds the exclusive ledger writer lock."""

    code = "WRITER_CONFLICT"


class IndexInconsistent(RuntimeError):
    """Do not select a winner or retry as a new identity."""


class ContentConflict(ValueError):
    """A matching identity already has different economic content."""


def _require_transaction(db: sqlite3.Connection) -> None:
    if not db.in_transaction or db.execute("PRAGMA foreign_keys").fetchone()[0] != 1:
        raise RuntimeError("explicit transaction and foreign_keys=ON required")
    if (db.execute("PRAGMA main.journal_mode").fetchone()[0] != "wal"
            or db.execute("PRAGMA main.synchronous").fetchone()[0] != 2):
        raise RuntimeError("file-backed WAL and synchronous=FULL required")


SCOPE_DDL = """
        CREATE TABLE main.fill_scope (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            ledger TEXT NOT NULL UNIQUE
        ) STRICT
    """.strip()
BINDING_DDL = """
        CREATE TABLE main.fill_binding (
            ledger TEXT NOT NULL REFERENCES fill_scope(ledger),
            fill_id TEXT NOT NULL,
            source TEXT NOT NULL,
            event TEXT NOT NULL,
            intent TEXT,
            digest BLOB NOT NULL CHECK (length(digest) = 32),
            payload BLOB NOT NULL,
            PRIMARY KEY (ledger, fill_id),
            UNIQUE (ledger, source, event),
            UNIQUE (ledger, source, intent)
        ) STRICT
    """.strip()


@contextmanager
def storage_errors():
    """Keep contention distinct from corruption and unrelated I/O failures."""
    try:
        yield
    except sqlite3.DatabaseError as exc:
        code = getattr(exc, "sqlite_errorcode", 0) & 0xff
        if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise WriterUnavailable("rollback and retry in a fresh transaction") from exc
        if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
            raise IndexInconsistent("damaged SQLite store") from exc
        raise


def validate_index(db, ledger, *, version=SCHEMA_VERSION, extra=()):
    """Exact private DDL allowlist. No repair or migration of unknown schemas."""
    if db.execute("PRAGMA main.user_version").fetchone()[0] != version:
        raise IndexInconsistent("missing or unsupported index schema version")
    expected = sorted(sql.replace("CREATE TABLE main.", "CREATE TABLE ", 1)
                      for sql in (SCOPE_DDL, BINDING_DDL, *extra))
    actual = sorted(row[0] for row in db.execute(
        "SELECT sql FROM main.sqlite_schema WHERE sql IS NOT NULL"))
    if actual != expected:
        raise IndexInconsistent("unexpected index schema")
    rows = db.execute("SELECT singleton, ledger FROM main.fill_scope").fetchmany(2)
    if len(rows) != 1 or rows[0][0] != 1:
        raise IndexInconsistent("missing or ambiguous ledger scope")
    if rows[0][1] != ledger:
        raise ValueError("wrong ledger")
    if db.execute("PRAGMA main.foreign_key_check").fetchone() is not None:
        raise IndexInconsistent("broken ledger reference")


@storage_errors()
def _require_writer(db: sqlite3.Connection, ledger: str) -> None:
    _require_transaction(db)
    validate_index(db, ledger)
    # sqlite3 exposes no BEGIN mode. Acquire actual write ownership before
    # even reporting replay. No rows change, and stale snapshots cannot upgrade.
    db.execute("UPDATE main.fill_scope SET ledger=ledger WHERE 0")


@storage_errors()
def create_index(db: sqlite3.Connection, ledger_id: str) -> None:
    """Fresh schema only. Never bootstrap a missing store during lookup."""
    _require_transaction(db)
    checked_text(ledger_id)
    if (db.execute("PRAGMA main.user_version").fetchone()[0] != 0
            or db.execute("SELECT 1 FROM main.sqlite_schema LIMIT 1").fetchone()):
        raise IndexInconsistent("bootstrap requires an empty, unversioned database")
    db.execute(SCOPE_DDL)
    db.execute("INSERT INTO main.fill_scope VALUES (1, ?)", (ledger_id,))
    db.execute(BINDING_DDL)
    db.execute(f"PRAGMA main.user_version={SCHEMA_VERSION}")


def _validate_stored(raw: bytes, ledger: str, source: str, event: str,
                     intent: str | None) -> None:
    """Rebuild using the same encoder as new writes, including all null slots."""
    try:
        fields = json.loads(raw)
        if (type(fields) is not list or len(fields) != 14
                or fields[:6] != ["2", "1", ledger, source, event, intent]
                or any(v is not None and type(v) is not str for v in fields)):
            raise ValueError("invalid stored fields")
        order, seq, symbol, side, qty, price, ts = fields[6:13]
        restored = EconomicFill(
            ledger_id=ledger, source_id=source, source_event_id=event,
            intent_id=intent, order_id=order,
            source_sequence=None if seq is None else int(checked_text(seq)),
            symbol=symbol, side=side, quantity=Decimal(checked_text(qty)),
            price=Decimal(checked_text(price)),
            timestamp=datetime.fromisoformat(checked_text(ts)),
        )
        if restored.canonical() != raw:
            raise ValueError("noncanonical bytes")
    except (ValueError, InvalidOperation, RecursionError, OverflowError) as exc:
        raise IndexInconsistent("invalid stored payload") from exc


def bind_derived(db: sqlite3.Connection, fill: EconomicFill) -> bool:
    """Insert once, returning False for exact replay. No reserved-ID path."""
    _require_writer(db, fill.ledger_id)
    payload = fill.canonical()
    ledger, source, event = fill.ledger_id, fill.source_id, fill.source_event_id
    if event is None:
        raise ValueError("derived path requires source_event_id")
    key = derived_id(ledger, source, event)
    rows = db.execute("""
        SELECT fill_id, source, event, intent, digest, payload
        FROM main.fill_binding
        WHERE (ledger=? AND fill_id=?)
           OR (ledger=? AND source=? AND event=?)
           OR (ledger=? AND source=? AND intent=?)
    """, (ledger, key, ledger, source, event, ledger, source, fill.intent_id)).fetchmany(2)
    if not rows:
        db.execute("""
            INSERT INTO main.fill_binding
            (ledger, fill_id, source, event, intent, digest, payload)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (ledger, key, source, event, fill.intent_id, sha256(payload).digest(), payload))
        return True

    stored_key, owner, stored_event, intent, digest, original = rows[0]
    if len(rows) != 1 or (stored_key, owner, stored_event) != (key, source, event):
        raise IndexInconsistent("identity keys disagree")
    if sha256(original).digest() != digest:
        raise IndexInconsistent("stored payload digest mismatch")
    _validate_stored(original, ledger, owner, stored_event, intent)
    if original != payload:
        raise ContentConflict("different content for the same event")
    return False
