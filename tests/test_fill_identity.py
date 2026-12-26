"""Slice 1: canonical bytes and SQLite binding only, not end-to-end fills."""

import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from hashlib import sha256
from pathlib import Path

from octavius.core._fill_identity import EconomicFill, derived_id
from octavius.core._fill_index import (
    ContentConflict, IndexInconsistent, WriterUnavailable, bind_derived, create_index,
)


FILL = EconomicFill(
    ledger_id="L", source_id="S", source_event_id="E", symbol="BTC",
    side="buy", quantity=Decimal("1"), price=Decimal("100"),
    timestamp=datetime(2026, 12, 14, tzinfo=UTC),
)


class EncodingTests(unittest.TestCase):
    def test_design_vectors(self):
        self.assertEqual(derived_id("L", "S", "E"),
                         "3a086b5b5b9d829561ce99277d5d694f6349f99ef5a3c5a188291546bb7968aa")
        for version, expected in [
            (1, "322fc4e974239f8d7673f2d26b89c7d523f517ac13b9a7f6dd4dcdbae44644bf"),
            (2, "4f0f129cbd11fe6add216ed359df5e9432da63556cd9a1b470b4c9f4983324ba"),
        ]:
            raw = FILL.canonical(digest_version=version)
            self.assertEqual(sha256(raw).hexdigest(), expected)

    def test_lengths_and_domains(self):
        self.assertNotEqual(derived_id("a", "bc", "d"), derived_id("ab", "c", "d"))
        self.assertNotEqual(derived_id("L", "S", "E"), derived_id("l", "S", "E"))
        raw = b"fill-id/v2" + bytes.fromhex("000000014c000000015300000003e794b2")
        self.assertEqual(derived_id("L", "S", "甲"), sha256(raw).hexdigest())
        derived_id("L", "S", "é" * 128)
        for bad in ("", "é" * 129, "\ud800", None):
            with self.assertRaises(ValueError):
                derived_id("L", "S", bad)

    def test_context_independent_decimal(self):
        with localcontext() as ctx:
            ctx.prec = 2
            for value, expected in [
                ("1E+18", "1000000000000000000"),
                ("1E-18", "0.000000000000000001"),
                ("1234567890.12345678901234567800", "1234567890.123456789012345678"),
            ]:
                raw = replace(FILL, price=Decimal(value)).canonical()
                self.assertEqual(json.loads(raw)[11], expected)

    def test_explicit_slots_and_utf8(self):
        raw = replace(FILL, source_event_id=None, intent_id="意图",
                      source_sequence=2**63 - 1).canonical()
        self.assertIn("意图".encode(), raw)
        self.assertEqual(json.loads(raw)[4:8], [None, "意图", None, str(2**63-1)])

    def test_invalid_fields(self):
        for field, values in {
            "price": [0.1, Decimal("0"), Decimal("NaN"), Decimal("Infinity"),
                      Decimal("1E19"), Decimal("1E-19"), Decimal("1." + "2"*28)],
            "quantity": [Decimal("-1")], "side": ["short"], "symbol": [" "],
            "timestamp": [datetime(2026, 12, 14)], "source_sequence": [True, -1, 2**63],
            "source_event_id": [None, ""], "intent_id": [""],
        }.items():
            for value in values:
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    replace(FILL, **{field: value}).canonical()
        for version in (True, 0, 3):
            with self.assertRaises(ValueError):
                FILL.canonical(digest_version=version)


def connect(path):
    db = sqlite3.connect(path, isolation_level=None)
    db.execute("PRAGMA foreign_keys=ON")
    if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
        raise RuntimeError("WAL unavailable")
    db.execute("PRAGMA synchronous=FULL")
    return db


class BindingTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "paper.db"
        self.open_writer()
        self.assertEqual(self.db.execute("PRAGMA synchronous").fetchone()[0], 2)
        create_index(self.db, "L")
        self.db.commit()
        self.db.execute("BEGIN IMMEDIATE")

    def open_writer(self):
        self.db = connect(self.path)
        self.addCleanup(self.db.close)
        self.db.execute("BEGIN IMMEDIATE")

    def count(self):
        return self.db.execute("SELECT count(*) FROM fill_binding").fetchone()[0]

    def test_normalized_replay_across_reopen(self):
        self.assertTrue(bind_derived(self.db, FILL))
        self.db.commit()
        self.db.close()
        self.open_writer()
        same = replace(FILL, side=" BUY ", symbol=" btc ", price=Decimal("100.00"),
                       timestamp=FILL.timestamp.astimezone(timezone(timedelta(hours=8))))
        self.assertFalse(bind_derived(self.db, same))
        self.assertEqual(self.count(), 1)

    def test_distinct_events_and_sources(self):
        for fill in (FILL, replace(FILL, source_event_id="E2"), replace(FILL, source_id="S2")):
            self.assertTrue(bind_derived(self.db, fill))
        self.assertEqual(self.count(), 3)

    def test_content_conflict_leaves_original(self):
        bind_derived(self.db, FILL)
        for change in (dict(price=Decimal("101")), dict(intent_id="late"),
                       dict(side="sell"), dict(source_sequence=0)):
            with self.assertRaises(ContentConflict):
                bind_derived(self.db, replace(FILL, **change))
        self.assertFalse(bind_derived(self.db, FILL))
        self.assertEqual(self.count(), 1)

    def test_split_keys_do_not_choose_a_winner(self):
        first = replace(FILL, intent_id="I")
        second = replace(FILL, source_event_id="B", intent_id="J")
        bind_derived(self.db, first)
        bind_derived(self.db, second)
        for event in ("B", "C"):
            with self.assertRaises(IndexInconsistent):
                bind_derived(self.db, replace(first, source_event_id=event))
        self.assertEqual(self.count(), 2)

    def test_sql_constraints_independent_of_lookup(self):
        bind_derived(self.db, replace(FILL, intent_id="I"))
        for key, event, intent in [
            (derived_id("L", "S", "E"), "B", "J"), ("other", "E", "J"), ("other", "B", "I")
        ]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.db.execute("""
                    INSERT INTO fill_binding
                    SELECT ledger, ?, source, ?, ?, digest, payload FROM fill_binding
                """, (key, event, intent))
        self.assertEqual(self.count(), 1)

    def test_bad_digest_is_not_a_replay(self):
        bind_derived(self.db, FILL)
        self.db.execute("UPDATE fill_binding SET digest=zeroblob(32)")
        with self.assertRaises(IndexInconsistent):
            bind_derived(self.db, FILL)

    def test_changed_index_key_does_not_masquerade_as_content_conflict(self):
        bind_derived(self.db, FILL)
        self.db.execute("UPDATE fill_binding SET intent='added'")
        with self.assertRaises(IndexInconsistent):
            bind_derived(self.db, replace(FILL, intent_id="added"))

    def test_unknown_stored_version(self):
        bind_derived(self.db, FILL)
        invalid = FILL.canonical().replace(b'["2"', b'["9"')
        self.db.execute("UPDATE fill_binding SET payload=?, digest=?",
                        (invalid, sha256(invalid).digest()))
        with self.assertRaises(IndexInconsistent):
            bind_derived(self.db, FILL)

    def test_pending_insert_invisible_to_reader(self):
        reader = sqlite3.connect(self.path, isolation_level=None)
        self.addCleanup(reader.close)
        bind_derived(self.db, FILL)
        sql = "SELECT count(*) FROM fill_binding"
        self.assertEqual(reader.execute(sql).fetchone()[0], 0)
        self.db.commit()
        self.assertEqual(reader.execute(sql).fetchone()[0], 1)

    def test_no_implicit_database_or_transaction(self):
        with self.assertRaises(ValueError):
            bind_derived(self.db, replace(FILL, ledger_id="other"))
        with self.assertRaises(ValueError):
            bind_derived(self.db, replace(FILL, source_event_id=None, intent_id="I"))
        self.db.rollback()
        with self.assertRaises(RuntimeError):
            bind_derived(self.db, FILL)
        self.db.execute("PRAGMA foreign_keys=OFF")
        self.db.execute("BEGIN IMMEDIATE")
        with self.assertRaises(RuntimeError):
            bind_derived(self.db, FILL)

    def test_caller_can_rollback(self):
        bind_derived(self.db, FILL)
        self.db.rollback()
        self.assertEqual(self.count(), 0)

    def test_unsafe_connections_rejected_before_bootstrap_or_binding(self):
        for setting in ("journal_mode=DELETE", "synchronous=OFF", "synchronous=NORMAL"):
            with self.subTest(setting=setting):
                self.db.rollback()
                self.db.execute("PRAGMA " + setting)
                self.db.execute("BEGIN IMMEDIATE")
                with self.assertRaises(RuntimeError):
                    bind_derived(self.db, FILL)
                self.assertEqual(self.count(), 0)
                self.db.close()
                self.open_writer()
        db = sqlite3.connect(":memory:", isolation_level=None)
        self.addCleanup(db.close)
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        with self.assertRaises(RuntimeError):
            create_index(db, "L")

    def test_stale_snapshot_requires_fresh_transaction(self):
        other = connect(self.path)
        self.addCleanup(other.close)
        other.execute("BEGIN")
        self.assertEqual(other.execute("SELECT count(*) FROM fill_binding").fetchone()[0], 0)
        self.assertTrue(bind_derived(self.db, FILL))
        self.db.commit()
        with self.assertRaises(WriterUnavailable):
            bind_derived(other, FILL)
        self.assertTrue(other.in_transaction)
        other.rollback()
        other.execute("BEGIN IMMEDIATE")
        self.assertFalse(bind_derived(other, FILL))
        self.assertEqual(self.count(), 1)

    def test_busy_writer_cannot_even_report_replay(self):
        bind_derived(self.db, FILL)
        self.db.commit()
        other = connect(self.path)
        self.addCleanup(other.close)
        other.execute("PRAGMA busy_timeout=0")
        self.db.execute("BEGIN IMMEDIATE")
        other.execute("BEGIN")
        with self.assertRaises(WriterUnavailable):
            bind_derived(other, FILL)

    def test_bootstrap_and_version_rollback_together(self):
        db = connect(self.path.with_name("new.db"))
        self.addCleanup(db.close)
        db.execute("BEGIN IMMEDIATE")
        create_index(db, "L")
        db.rollback()
        self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 0)
        self.assertIsNone(db.execute("SELECT 1 FROM sqlite_schema").fetchone())

    def test_schema_version_required_on_every_bind(self):
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone()[0], 1)
        bind_derived(self.db, FILL)
        for version in (0, 99):
            self.db.execute(f"PRAGMA user_version={version}")
            for event in ("E", "new"):
                with self.assertRaises(IndexInconsistent):
                    bind_derived(self.db, replace(FILL, source_event_id=event))
            self.assertEqual(self.count(), 1)

    def test_no_bootstrap_over_unknown_or_unversioned_store(self):
        db = connect(self.path.with_name("legacy.db"))
        self.addCleanup(db.close)
        db.execute("BEGIN IMMEDIATE")
        db.execute("PRAGMA user_version=99")
        with self.assertRaises(IndexInconsistent):
            create_index(db, "L")
        self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 99)
        db.execute("PRAGMA user_version=0")
        db.execute("CREATE TABLE legacy(x)")
        with self.assertRaises(IndexInconsistent):
            create_index(db, "L")
        self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 0)

    def test_self_consistent_digest_does_not_validate_payload(self):
        bind_derived(self.db, FILL)
        bad = [json.dumps(json.loads(FILL.canonical())).encode(), b"[]", b"\xff"]
        for slot, value in [
            (6, 42), (6, ""), (7, True), (7, "01"), (7, str(2**63)),
            (8, "btc"), (9, "BUY"), (10, "-1"), (10, "1.0"),
            (11, "evil"), (11, 100), (11, "1e2"), (11, "NaN"),
            (12, "x"), (12, "2026-12-14T00:00:00Z"), (13, None),
        ]:
            fields = json.loads(FILL.canonical())
            fields[slot] = value
            bad.append(json.dumps(fields, separators=(",", ":")).encode())
        for raw in bad:
            with self.subTest(raw=raw):
                self.db.execute("UPDATE fill_binding SET payload=?, digest=?",
                                (raw, sha256(raw).digest()))
                with self.assertRaises(IndexInconsistent):
                    bind_derived(self.db, FILL)
                self.assertEqual(self.db.execute("SELECT payload FROM fill_binding").fetchone()[0], raw)

    def test_full_canonical_record_replays_and_preserves_conflict(self):
        fill = replace(FILL, order_id="甲", intent_id="I", source_sequence=2**63-1,
                       timestamp=FILL.timestamp.replace(year=999), price=Decimal("1E-18"),
                       quantity=Decimal("1." + "0"*28))
        self.assertTrue(bind_derived(self.db, fill))
        self.assertFalse(bind_derived(self.db, replace(fill, quantity=Decimal("1"))))
        with self.assertRaises(ContentConflict):
            bind_derived(self.db, replace(fill, order_id="乙"))

    def test_process_exit_before_and_after_commit(self):
        self.db.close()
        worker = """
import os, sys
from test_fill_identity import FILL, bind_derived, connect
db = connect(sys.argv[1])
db.execute('BEGIN IMMEDIATE')
if not bind_derived(db, FILL):
    raise RuntimeError('unexpected existing binding')
if sys.argv[2] == 'commit':
    db.commit()
os._exit(23)
"""
        for stage, expected in (("pending", 0), ("commit", 1)):
            result = subprocess.run(
                [sys.executable, "-c", "import sys; sys.path.insert(0, 'tests')\n" + worker,
                 str(self.path), stage], cwd=Path(__file__).resolve().parents[1], timeout=15)
            self.assertEqual(result.returncode, 23)
            self.open_writer()
            self.assertEqual(self.count(), expected)
            self.assertEqual(bind_derived(self.db, FILL), not expected)
            self.db.rollback()
            self.db.close()
