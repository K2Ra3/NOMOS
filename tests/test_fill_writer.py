"""Real file stores, independent connections and real processes. PAPER only."""

import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

from octavius.core._fill_index import (
    IndexInconsistent, WriterUnavailable, bind_derived, create_index,
)
from octavius.core._fill_writer import recovery_session
from test_fill_identity import FILL, connect


def check(session, revision=0, epoch=None):
    return session.verify_structure(
        expected_epoch=session.epoch if epoch is None else epoch,
        expected_checks=revision,
    )


class StoreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.db = self.root / "paper.db"
        self.lock = self.root / "writer.lock"

    def create(self):
        with recovery_session(self.root, "L", create=True) as session:
            self.assertEqual(session.epoch, 1)
        return session

    def sql(self, stmt):
        with closing(sqlite3.connect(self.db, isolation_level=None, timeout=0)) as db:
            return db.execute(stmt).fetchall()

    def rejected(self, error=IndexInconsistent):
        with self.assertRaises(error):
            with recovery_session(self.root, "L"):
                self.fail("unsafe takeover")

    def test_reopen_advances_epoch_and_resets_session_revision(self):
        with recovery_session(self.root, "L", create=True) as writer:
            self.assertEqual(check(writer), 1)
            self.assertEqual(writer.state, "RECOVERING")
        with recovery_session(self.root, "L") as other:
            self.assertEqual(other.epoch, 2)
            self.assertEqual(other.state, "RECOVERING")
            self.assertEqual(check(other), 1)
        self.assertEqual(self.sql("SELECT epoch, checks FROM writer_control"), [(2, 1)])

    def test_no_implicit_creation(self):
        self.rejected(FileNotFoundError)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_no_reseed(self):
        self.create()
        with self.assertRaises(IndexInconsistent):
            self.create()
        self.assertEqual(self.sql("SELECT epoch FROM writer_control"), [(1,)])

    def test_closed_handle_rejected_after_takeover(self):
        old = self.create()
        self.assertEqual(old.state, "CLOSED")
        with recovery_session(self.root, "L") as active:
            with self.assertRaises(WriterUnavailable):
                check(old)
            self.assertEqual(check(active), 1)

    def test_stale_request_cannot_use_current_session(self):
        self.create()
        with recovery_session(self.root, "L") as active:
            for epoch in (1, True, 2.0):
                with self.assertRaises(WriterUnavailable):
                    check(active, epoch=epoch)
            self.assertEqual(check(active), 1)

    def test_epoch_changed_after_acquisition_locks_session(self):
        with recovery_session(self.root, "L", create=True) as active:
            self.sql("UPDATE writer_control SET epoch=99")
            with self.assertRaises(WriterUnavailable):
                check(active)
            self.assertEqual(active.state, "LOCKED_UNKNOWN")
            self.sql("UPDATE writer_control SET epoch=1")
            with self.assertRaises(WriterUnavailable):
                check(active)
        self.assertEqual(self.sql("SELECT checks FROM writer_control"), [(0,)])

    def test_epoch_never_wraps(self):
        self.create()
        self.sql("UPDATE writer_control SET epoch=9223372036854775807")
        self.rejected()

    def test_no_parallel_session_same_process(self):
        with recovery_session(self.root, "L", create=True) as first:
            self.rejected(WriterUnavailable)
            self.assertEqual(check(first), 1)

    def test_concurrent_requests_one_revision_one_winner(self):
        barrier = Barrier(2)

        def submit():
            barrier.wait(timeout=5)
            try:
                return check(owner)
            except WriterUnavailable:
                return 0

        with recovery_session(self.root, "L", create=True) as owner:
            with ThreadPoolExecutor(2) as pool:
                results = [pool.submit(submit) for _ in range(2)]
                self.assertEqual(sorted(f.result(timeout=5) for f in results), [0, 1])
            self.assertEqual(check(owner, 1), 2)

    def child(self, code):
        return subprocess.run([
            sys.executable, "-c", """
from octavius.core._fill_writer import recovery_session, WriterUnavailable
import os, sys
root = sys.argv[1]
""" + code, str(self.root)], cwd=Path(__file__).resolve().parents[1],
            capture_output=True, timeout=10)

    def test_other_process_denied_while_held(self):
        with recovery_session(self.root, "L", create=True) as owner:
            result = self.child("""
try:
    with recovery_session(root, "L"):
        sys.exit(2)
except WriterUnavailable:
    sys.exit(23)
""")
            self.assertEqual(result.returncode, 23, result.stderr)
            self.assertEqual(check(owner), 1)

    def test_process_exit_releases_and_takeover_is_recovering(self):
        result = self.child("""
with recovery_session(root, "L", create=True) as session:
    session.verify_structure(expected_epoch=1, expected_checks=0)
    os._exit(23)
""")
        self.assertEqual(result.returncode, 23, result.stderr)
        self.assertEqual(self.sql("SELECT epoch, checks FROM writer_control"), [(1, 1)])
        with recovery_session(self.root, "L") as owner:
            self.assertEqual((owner.epoch, owner.state), (2, "RECOVERING"))
            self.assertEqual(check(owner), 1)

    def test_replaced_lock_even_with_copied_contents(self):
        with recovery_session(self.root, "L", create=True) as owner:
            old = self.lock.rename(self.root / "old")
            shutil.copy(old, self.lock)
            self.rejected()
            with self.assertRaises(WriterUnavailable):
                check(owner)
        self.assertEqual(self.sql("SELECT epoch, checks FROM writer_control"), [(1, 0)])

    def test_lock_loss_after_update_rolls_back_before_commit(self):
        with recovery_session(self.root, "L", create=True) as owner:
            original_guard = owner._guard
            observed = []

            def inject():
                if owner._db.in_transaction:
                    observed.append(owner._db.execute(
                        "SELECT checks FROM writer_control").fetchone()[0])
                    self.lock.rename(self.root / "displaced")
                original_guard()

            owner._guard = inject
            with self.assertRaises(WriterUnavailable):
                check(owner)
            self.assertEqual(observed, [1])
            self.assertEqual(owner.state, "LOCKED_UNKNOWN")
            self.assertFalse(owner._db.in_transaction)
            self.assertEqual(self.sql("SELECT checks FROM writer_control"), [(0,)])
        (self.root / "displaced").rename(self.lock)
        with recovery_session(self.root, "L") as fresh:
            self.assertEqual(check(fresh), 1)

    def test_crash_after_update_before_commit(self):
        self.create()
        result = self.child("""
with recovery_session(root, "L") as owner:
    original = owner._guard
    def crash():
        if owner._db.in_transaction:
            n = owner._db.execute("SELECT checks FROM writer_control").fetchone()[0]
            os._exit(23 if n == 1 else 24)
        original()
    owner._guard = crash
    owner.verify_structure(expected_epoch=2, expected_checks=0)
""")
        self.assertEqual(result.returncode, 23, result.stderr)
        self.assertEqual(self.sql("SELECT epoch, checks FROM writer_control"), [(2, 0)])
        with recovery_session(self.root, "L") as fresh:
            self.assertEqual(fresh.epoch, 3)
            self.assertEqual(check(fresh), 1)

    def test_invalid_database_is_not_reinitialized(self):
        self.create()
        self.db.write_bytes(b"damaged")
        self.rejected()
        self.assertEqual(self.db.read_bytes(), b"damaged")

    def test_removed_lock_not_recreated(self):
        self.create()
        self.lock.unlink()
        self.rejected(FileNotFoundError)
        self.assertFalse(self.lock.exists())

    def test_live_database_path_changed(self):
        with recovery_session(self.root, "L", create=True) as owner:
            old = self.db.rename(self.root / "old")
            try:
                with self.assertRaises(WriterUnavailable):
                    check(owner)
            finally:
                old.rename(self.db)
        self.assertEqual(self.sql("SELECT checks FROM writer_control"), [(0,)])

    def test_reject_shared_directory(self):
        self.root.chmod(0o755)
        with self.assertRaises(WriterUnavailable):
            self.create()

    def test_reject_database_alias(self):
        self.create()
        os.link(self.db, self.root / "alias")
        self.rejected(WriterUnavailable)

    def test_no_automatic_migration(self):
        self.create()
        self.sql("PRAGMA user_version=1")
        self.rejected()
        self.assertEqual(self.sql("PRAGMA user_version"), [(1,)])

    def test_v1_binding_entry_cannot_mutate_v2(self):
        self.create()
        with closing(connect(self.db)) as db:
            db.execute("BEGIN IMMEDIATE")
            with self.assertRaises(IndexInconsistent):
                bind_derived(db, FILL)
        self.assertEqual(self.sql("SELECT count(*) FROM fill_binding"), [(0,)])

    def test_wrong_ledger_does_not_take_epoch(self):
        self.create()
        with self.assertRaises(ValueError):
            with recovery_session(self.root, "B"):
                self.fail()
        self.assertEqual(self.sql("SELECT epoch FROM writer_control"), [(1,)])

    def test_rollback_on_structural_failure(self):
        self.create()
        self.sql("DROP TABLE fill_binding")
        self.rejected()
        self.assertEqual(self.sql("SELECT epoch FROM writer_control"), [(1,)])

    def test_missing_control_row(self):
        self.create()
        self.sql("DELETE FROM writer_control")
        self.rejected()

    def test_unexpected_trigger(self):
        self.create()
        self.sql("CREATE TRIGGER extra AFTER UPDATE ON writer_control BEGIN SELECT 1; END")
        self.rejected()

    def test_untrusted_content(self):
        self.create()
        self.sql("INSERT INTO fill_binding VALUES ('L','x','S','E',NULL,zeroblob(32),x'01')")
        self.rejected()

    def test_competing_sqlite_transaction_releases_file_lock(self):
        self.create()
        with closing(connect(self.db)) as db:
            db.execute("BEGIN IMMEDIATE")
            self.rejected(WriterUnavailable)
        with recovery_session(self.root, "L") as owner:
            self.assertEqual(owner.epoch, 2)


class LegacyTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "index.db"
        self.db = connect(self.path)
        self.addCleanup(self.db.close)
        self.db.execute("PRAGMA busy_timeout=0")

    def test_v1_marker_on_empty_store(self):
        self.db.execute("BEGIN IMMEDIATE")
        self.db.execute("PRAGMA user_version=1")
        with self.assertRaises(IndexInconsistent):
            bind_derived(self.db, FILL)

    def test_v1_partial_or_damaged_schema(self):
        for change in ("DROP TABLE fill_binding", "DELETE FROM fill_scope",
                       "ALTER TABLE fill_binding ADD COLUMN extra TEXT"):
            with self.subTest(change=change):
                self.db.execute("BEGIN IMMEDIATE")
                create_index(self.db, "L")
                self.db.execute(change)
                with self.assertRaises(IndexInconsistent):
                    bind_derived(self.db, FILL)
                self.db.rollback()

    def test_v1_orphan_foreign_key(self):
        self.db.execute("BEGIN IMMEDIATE")
        create_index(self.db, "L")
        self.db.commit()
        self.db.execute("PRAGMA foreign_keys=OFF")
        self.db.execute("INSERT INTO fill_binding VALUES ('X','x','S','E',NULL,zeroblob(32),x'01')")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("BEGIN IMMEDIATE")
        with self.assertRaises(IndexInconsistent):
            bind_derived(self.db, FILL)

    def test_bootstrap_busy(self):
        with closing(connect(self.path)) as other:
            other.execute("BEGIN IMMEDIATE")
            self.db.execute("BEGIN")
            with self.assertRaises(WriterUnavailable):
                create_index(self.db, "L")
            self.db.rollback()
        self.db.execute("BEGIN IMMEDIATE")
        create_index(self.db, "L")

    def test_bootstrap_old_snapshot(self):
        with closing(connect(self.path)) as other:
            self.db.execute("BEGIN")
            self.db.execute("SELECT * FROM sqlite_schema").fetchall()
            other.execute("BEGIN IMMEDIATE")
            create_index(other, "L")
            other.commit()
            with self.assertRaises(WriterUnavailable):
                create_index(self.db, "L")
            self.db.rollback()
            self.db.execute("BEGIN IMMEDIATE")
            self.assertTrue(bind_derived(self.db, FILL))
