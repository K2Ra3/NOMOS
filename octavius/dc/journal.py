"""SQLite authority. Receipt and terminal are separate fenced commits.

Replay derives the model, results, ordered audit and all watermarks from the
original accepted inputs. The projection is redundant and must match exactly.
"""

import json
import os
import sqlite3
import shutil
from contextlib import closing, contextmanager
from copy import deepcopy
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from secrets import token_hex
from tempfile import NamedTemporaryFile, TemporaryDirectory

from octavius.core._fill_index import IndexInconsistent, WriterUnavailable
from octavius.core._fill_writer import _identity, _ownership, _transaction

from .contracts import OPERATOR, VERSION, ZERO, digest, encode, policy, same, utc
from . import wire
from .model import Model, require
from .validation import validate

# Optional per-worker telemetry only. No callbacks into the host or writes to
# the ledger. Each tuple is a single immutable progress sample for the UI.
_replay_meter = ContextVar("paper_replay_meter", default=None)


@contextmanager
def replay_meter():
    sample = [None]
    token = _replay_meter.set(sample)
    try:
        yield sample
    finally:
        _replay_meter.reset(token)


DDL = (
    """CREATE TABLE owner(
        id INTEGER PRIMARY KEY CHECK(id=1), ledger TEXT NOT NULL, token BLOB NOT NULL,
        epoch INTEGER NOT NULL, revision INTEGER NOT NULL, dirty INTEGER NOT NULL CHECK(dirty IN (0,1)),
        origin BLOB NOT NULL, pending TEXT, state BLOB NOT NULL, head TEXT NOT NULL, view BLOB NOT NULL, checks BLOB NOT NULL
    ) STRICT""",
    """CREATE TABLE journal(
        seq INTEGER PRIMARY KEY, source TEXT NOT NULL, request TEXT NOT NULL,
        accepted BLOB NOT NULL, outcome BLOB, checksum TEXT NOT NULL, UNIQUE(source,request)
    ) STRICT""",
    """CREATE TABLE risk_inputs(
        receipt INTEGER PRIMARY KEY REFERENCES journal(seq), metrics BLOB NOT NULL
    ) STRICT""",
    """CREATE TABLE identity_map(
        fill_id TEXT PRIMARY KEY, source TEXT NOT NULL, event TEXT, intent TEXT,
        entry BLOB NOT NULL, CHECK(event IS NOT NULL OR intent IS NOT NULL),
        UNIQUE(source,event), UNIQUE(source,intent)
    ) STRICT""",
    """CREATE TABLE audit(
        seq INTEGER PRIMARY KEY, receipt INTEGER NOT NULL REFERENCES journal(seq),
        record BLOB NOT NULL, hash TEXT NOT NULL
    ) STRICT""",
)


def _schema(db):
    require(db.execute("PRAGMA user_version").fetchone() == (5,))
    require(sorted(row[0] for row in db.execute(
        "SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL")) == sorted(DDL))
    require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)])
    require(not db.execute("PRAGMA foreign_key_check").fetchall())


def _head(db):
    return db.execute("SELECT * FROM owner WHERE id=1").fetchone()


def _identity_rows(state):
    for fid, rec in sorted(state["identities"].items()):
        r = rec["reserve"]
        yield fid, r[2], r[4], r[3], encode(rec)


def _verify_bindings(db, state):
    rows = db.execute("SELECT * FROM identity_map ORDER BY fill_id")
    require(list(rows) == list(_identity_rows(state)))


def _checks(projection, view):
    return encode([wire.sections(projection), digest(view)])


def _working_copy(model):
    """Copy every mutable v5 record, including the three flat scalar arrays.

    The v5 validators admit only scalar values inside reserve, payload and
    charges. Alias and deadline maps contain only immutable keys and values.
    Other fields (including the portfolio) still use general deep copying.
    """
    identities = {}
    for fid, record in model.identities.items():
        clone = record.copy()
        for field in ("reserve", "payload", "charges"):
            if record.get(field) is not None:
                clone[field] = record[field].copy()
        identities[fid] = clone
    return deepcopy(model, {id(model.identities): identities,
                            id(model.alias): model.alias.copy(),
                            id(model.deadlines): model.deadlines.copy()})


class _Progress:
    """Derive v5 writer progress from the ordered, verified receipts."""

    def __init__(self):
        self.epoch = 1
        self.revision = 0
        self.closing = False

    def accept(self, accepted, result):
        epoch, op, args = accepted[2], accepted[8], accepted[9]
        require(type(epoch) is int and epoch >= self.epoch)
        if op == "session":
            require(epoch > self.epoch)
            # A restore changes token and epoch in the ingress transaction.
            # Ordinary takeovers each add one revision, even if they die
            # before recording session ingress.
            self.revision += 1 if "recovery" in args else epoch - self.epoch
        else:
            require(epoch == self.epoch)
        self.epoch = epoch
        self.revision += 1 if result is None else 2
        self.closing = (op == "checkpoint" and args["closing"] is True
                        and result is not None and result["status"] == "CHECKPOINTED")

    def verify(self, owner):
        epoch, revision, dirty = owner[3:6]
        require(self.epoch <= epoch < 2**63 - 1 and 0 < revision < 2**63 - 1)
        require(revision == self.revision + epoch - self.epoch)
        require(dirty == int(not (self.closing and epoch == self.epoch)))


class Journal:
    def __init__(self, db, guard, token, ledger, epoch, origin):
        self.db, self.guard, self.token = db, guard, token
        self.pid, self.epoch = os.getpid(), epoch
        self.origin = origin
        self.model = Model(ledger, origin)
        self.head = ZERO
        self.receipts = []
        self.projection = wire.state(self.model.snapshot(), 0, [])
        self.count = self.audits = 0
        self.row = _head(db)
        self.locked = True
        self.damage = None

    def check(self):
        if os.getpid() != self.pid:
            raise WriterUnavailable("inherited writer")
        self.guard()
        if _head(self.db) != self.row or self.row[3] != self.epoch:
            raise WriterUnavailable("lost writer fence")
        policy()

    def _update(self, *, pending=None, state=None, view=None, head=None, dirty=1):
        self.check()
        checks = _checks(json.loads(state), json.loads(view or self.row[10]))
        changed = self.db.execute("""
            UPDATE owner SET revision=revision+1, pending=?, dirty=?,
                state=coalesce(?,state), head=coalesce(?,head), view=coalesce(?,view), checks=?
            WHERE id=1 AND token=? AND epoch=? AND revision=?
        """, (pending, dirty, state, head, view, checks, self.token, self.epoch, self.row[4]))
        require(changed.rowcount == 1)
        self.row = _head(self.db)

    def _decide(self, accepted):
        env, n, epoch, generation, fixed, prior, received, nonce, op, args, proof = accepted
        m = self.model
        validate(accepted, m.ledger)
        require(n == self.count + 1 and prior == self.head)
        require(0 < epoch <= self.epoch and utc(datetime.fromisoformat(received)) == received)
        require(same(env, wire.envelope(m, env[2], env[3], op, args)))
        require(same(proof, wire.evidence(op, args)))
        require(same(fixed, wire.inputs(m, received, generation, epoch, env, proof)))
        require(m.permitted(env[2], generation, op, args))
        require((n == 1) == (op == "genesis"))
        if n == 1:
            require(same(args, self.origin))
        if op in ("clear", "session"):
            require(args["epoch"] == epoch)
        new = _working_copy(m)
        result = new.transition(env[2], op, args, n, nonce)
        snapshot = new.snapshot()
        pending = wire.state(snapshot, epoch, self.receipts + [wire.receipt(accepted)])
        final = wire.with_receipts(pending, self.receipts + [wire.receipt(accepted, result)])
        ingress = self._pending(accepted)
        before = digest(ingress) if self.count else ZERO
        changed = not self.count or ingress != pending
        head = prior
        rows = []
        for i, event in enumerate(new.events, self.audits + 1):
            # Conflict detection precedes halt. Read-only events do not publish
            # changes. Terminal alone replaces the pending Q row with its result.
            if event == "RECEIPT_TERMINAL":
                after = digest(final)
            elif event == "FILL_CONFLICT_DETECTED":
                # The incoming alias can introduce a deadline even while halted.
                # Bind X here. Leave H for SUBMISSION_HALTED, if there is one.
                detected = ingress.copy()
                detected[10] = pending[10]
                after = digest(detected)
                changed = detected != pending
            elif changed:
                after = digest(pending)
                changed = False
            else:
                after = before
            data = wire.payload(event, snapshot, accepted, result, self.audits)
            record = wire.audit(m.ledger, i, head, event, n, result["fill_id"],
                                epoch, [env[11] or VERSION[0], env[12] or VERSION[1], *VERSION[2:]],
                                data, before, after)
            head = digest(record)
            rows.append((i, n, encode(record), head))
            before = after
        return new, result, final, rows

    def _publish(self, new, rows, projection, accepted, result):
        self.model = new
        self.projection = projection
        self.receipts.append(wire.receipt(accepted, result))
        self.count += 1
        self.audits += len(rows)
        self.head = rows[-1][-1]

    def _terminal(self, accepted):
        with _transaction(self.db, self.guard):
            self.check()
            require(self.row[7] == digest(accepted))
            new, result, state, rows = self._decide(accepted)
            changed = self.db.execute("""
                UPDATE journal SET outcome=? WHERE seq=? AND accepted=? AND outcome IS NULL
            """, (encode(result), self.count + 1, encode(accepted)))
            require(changed.rowcount == 1)
            for fid, rec in new.identities.items():
                old = self.model.identities.get(fid)
                if old == rec:
                    continue
                if old is None:
                    r = rec["reserve"]
                    self.db.execute("INSERT INTO identity_map VALUES (?,?,?,?,?)",
                                    (fid, r[2], r[4], r[3], encode(rec)))
                else:
                    changed = self.db.execute(
                        "UPDATE identity_map SET entry=? WHERE fill_id=? AND entry=?",
                        (encode(rec), fid, encode(old)))
                    require(changed.rowcount == 1)
            if new.metrics is not None:
                self.db.execute("INSERT INTO risk_inputs VALUES (?,?)",
                                (accepted[1], encode(new.metrics)))
            _verify_bindings(self.db, new.snapshot())
            self.db.executemany("INSERT INTO audit VALUES (?,?,?,?)", rows)
            env = accepted[0]
            if result["status"] == "CHECKPOINTED":
                self._compact()
            clean = (result["status"] == "CHECKPOINTED" and accepted[9]["closing"]
                     and accepted[2] == self.epoch)
            self._update(state=encode(state), view=encode(new.snapshot()),
                         head=rows[-1][-1], dirty=int(not clean))
        self.seal()
        self._publish(new, rows, state, accepted, result)
        return result

    def _ingress(self, accepted):
        env, n = accepted[:2]
        with _transaction(self.db, self.guard):
            self.check()
            require(self.row[7] is None)
            self.db.execute("INSERT INTO journal VALUES (?,?,?,?,NULL,?)",
                            (n, env[2], env[3], encode(accepted), digest(accepted)))
            self._update(pending=digest(accepted), state=encode(self._pending(accepted)))

        self.seal()

    def seal(self):
        # The response must never escape before both durable writes complete.
        self.check()
        path = Path(self.db.execute("PRAGMA database_list").fetchone()[2])
        seq, checksum = self.db.execute(
            "SELECT seq,checksum FROM journal ORDER BY seq DESC LIMIT 1").fetchone()
        record = ["nc-watermark/v1", self.token.hex(), self.row[3], self.row[4],
                  seq, checksum, self.row[7], self.row[9]]
        with NamedTemporaryFile(dir=path.parent, prefix=".mark-", delete=False) as f:
            f.write(encode([record, digest(record)]))
            f.flush()
            os.fsync(f.fileno())
        self.guard()
        os.replace(f.name, path.parent / "paper.watermark")
        _sync_directory(path.parent)

    def _pending(self, accepted):
        # Only Q changes at ingress, including during writer takeover.
        return wire.with_receipts(self.projection, self.receipts + [wire.receipt(accepted)])

    def _compact(self):
        # Preserve the immutable args and checksum. Drop just the duplicate
        # envelope, never its sole reconstructible source or a pending row.
        for seq, raw in self.db.execute(
                "SELECT seq,accepted FROM journal WHERE seq>? AND seq<=? AND outcome IS NOT NULL",
                (max(1, self.model.checkpoint - 1), self.count)):
            accepted = json.loads(raw)
            if accepted[0] is None:
                continue
            accepted[0] = None
            self.db.execute("UPDATE journal SET accepted=? WHERE seq=?", (encode(accepted), seq))

    def _decode(self, raw, src, rid, checksum):
        a = json.loads(raw)
        require(encode(a) == raw)
        if a[0] is None:
            require(a[1] > 1 and a[8] != "genesis")
            a[0] = wire.envelope(self.model, src, rid, a[8], a[9])
        require(digest(a) == checksum)
        return a

    def write(self, source, rid, op, args, generation=0):
        self.check()
        found = self.lookup(source, rid)
        env = wire.envelope(self.model, source, rid, op, args)
        if found:
            original, result = found
            require(result is not None)
            return result if same(original, env) else dict(status="REQUEST_ID_REUSE")
        if op in ("checkpoint", "clear"):
            self.verify()
        accepted = self._accept(env, op, args, generation)
        self._ingress(accepted)
        return self._terminal(accepted)

    def _accept(self, env, op, args, generation):
        nonce = token_hex(32) if op == "reserve" else None
        received = utc(datetime.now(UTC))
        proof = wire.evidence(op, args)
        fixed = wire.inputs(self.model, received, generation, self.epoch, env, proof)
        accepted = [env, self.count + 1, self.epoch, generation, fixed, self.head,
                    received, nonce, op, args, proof]
        validate(accepted, self.model.ledger)
        return accepted

    def lookup(self, source, request):
        row = self.db.execute(
            "SELECT accepted,outcome,checksum FROM journal WHERE source=? AND request=?",
            (source, request)).fetchone()
        if row:
            accepted = self._decode(row[0], source, request, row[2])
            result = json.loads(row[1]) if row[1] else None
            require(accepted[0][2:4] == [source, request])
            require(wire.receipt(accepted, result) == self.receipts[accepted[1] - 1])
            require(result["receipt_seq"] == accepted[1] and encode(result) == row[1])
            return accepted[0], result

    def verify(self):
        """Replay an independent projection. Never trust just the last snapshot."""
        verifier = Journal(self.db, self.guard, self.token, self.model.ledger,
                           self.epoch, self.origin)
        require(verifier._recover_prefix() is None)
        require(verifier.head == self.head and verifier.count == self.count)
        require(encode(verifier.model.snapshot()) == encode(self.model.snapshot()))

    def _recover_prefix(self, *, isolate=False):
        self.check()
        _schema(self.db)
        meter = _replay_meter.get()
        if meter is not None:
            total = self.db.execute("SELECT max(seq) FROM journal").fetchone()[0] or 0
            meter[0] = (0, total)
        cursor = iter(self.db.execute("SELECT * FROM audit ORDER BY seq"))
        metrics = iter(self.db.execute("SELECT * FROM risk_inputs ORDER BY receipt"))
        pending = None
        progress = _Progress()
        for seq, src, rid, raw, outcome, checksum in self.db.execute("SELECT * FROM journal ORDER BY seq"):
            require(pending is None)
            accepted = self._decode(raw, src, rid, checksum)
            validate(accepted, self.model.ledger)
            require(seq == self.count + 1 and accepted[0][2:4] == [src, rid])
            require(accepted[2] <= self.epoch)
            if outcome is None:
                require(encode(accepted) == raw)
                progress.accept(accepted, None)
                pending = accepted
                continue
            new, result, state, rows = self._decide(accepted)
            require(encode(result) == outcome)
            progress.accept(accepted, result)
            if new.metrics is not None:
                require(next(metrics, None) == (seq, encode(new.metrics)))
            for expected in rows:
                require(next(cursor, None) == expected)
            self._publish(new, rows, state, accepted, result)
            if meter is not None:
                meter[0] = (self.count, total)
        progress.verify(self.row)
        require(next(metrics, None) is None)
        require(next(cursor, None) is None and self.head == self.row[9])
        require(self.row[7] == (digest(pending) if pending else None))
        expected = self._pending(pending) if pending else self.projection
        snapshot = self.model.snapshot()
        require(self.row[10] == encode(snapshot))
        require(self.row[11] == _checks(expected, snapshot))
        if self.row[8] != encode(expected):
            # Never waive a shared check, a second section, or an unresolved write.
            require(isolate and not pending and self.count and not self.model.halt)
            actual = json.loads(self.row[8])
            require(type(actual) is list and encode(actual) == self.row[8])
            require(same(actual[:4] + actual[5:], expected[:4] + expected[5:]))
            self.damage = digest(actual)
        _verify_bindings(self.db, self.model.snapshot())
        if meter is not None:
            meter[0] = None
        return pending

    def open(self, create):
        pending = self._recover_prefix(isolate=True) if create else self.prepared
        if pending:
            self._terminal(pending)
            self.verify()
        require(self.count > 0)
        if not create:
            self.internal("session", {"epoch": self.epoch, "damage": self.damage})
        self.locked = False

    def internal(self, op, args):
        return self.write(OPERATOR, token_hex(24), op, args)


def check_pages(db, path):
    """Reject a partial main-file page even if SQLite never reads its tail.

    Ask the active handle for its page size. Opening and closing a second
    descriptor can disturb POSIX locks. WAL may hold additional complete pages.
    """
    size = db.execute("PRAGMA page_size").fetchone()[0]
    length = path.stat().st_size
    require(size > 0 and length >= size and length % size == 0)


@contextmanager
def _connect(path, *, create=False):
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True,
                                 timeout=0, check_same_thread=False,
                                 isolation_level=None)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        if not create:
            check_pages(db, path)
        pragma = "PRAGMA journal_mode" + ("=WAL" if create else "")
        require(db.execute(pragma).fetchone() == ("wal",))
        yield db


def _sync_directory(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _bootstrap(root, ledger, initial):
    """Publish only a committed genesis receipt, never an empty SQLite shell.

    The target is a dedicated, empty private directory in a trusted parent.
    A crash before rename can leave an isolated sibling. Never scan or reuse it.
    """
    original = _identity(root, directory=True)
    require(not any(root.iterdir()))
    with TemporaryDirectory(dir=root.parent, prefix=".dc-genesis-") as folder:
        stage = Path(folder)
        with _ownership(stage, True) as (path, token, guard):
            with _connect(path, create=True) as db:
                with _transaction(db, guard):
                    for ddl in DDL:
                        db.execute(ddl)
                    db.execute("PRAGMA user_version=5")
                    view = Model(ledger, initial).snapshot()
                    empty = wire.state(view, 0, [])
                    db.execute("INSERT INTO owner VALUES (1,?,?,1,0,1,?,NULL,?,?,?,?)",
                               (ledger, token, encode(initial),
                                encode(empty), ZERO, encode(view), _checks(empty, view)))
                    epoch = 1
                    # Schema, owner and first durable input commit together.
                    starter = Journal(db, guard, token, ledger, epoch, initial)
                    rid = token_hex(24)
                    env = wire.envelope(starter.model, OPERATOR, rid, "genesis", initial)
                    a = starter._accept(env, "genesis", initial, 0)
                    db.execute("INSERT INTO journal VALUES (1,?,?,?,NULL,?)",
                               (OPERATOR, rid, encode(a), digest(a)))
                    starter._update(pending=digest(a), state=encode(starter._pending(a)))
                starter.seal()
            guard()
            _sync_directory(stage)
            require(_identity(root, directory=True) == original)
            # POSIX rename cannot replace a non-empty target. Keep the lock
            # through publication, then reacquire against the published paths.
            os.rename(stage, root)
            _sync_directory(root.parent)
        return token


def check_watermark(db, path):
    """Require the acknowledged prefix, allowing a newer unacknowledged commit."""
    marker = path.parent / "paper.watermark"
    try:
        _identity(marker)
        require(marker.stat().st_size <= 1024)
        raw = marker.read_bytes()
        record, checksum = json.loads(raw)
        require(encode([record, digest(record)]) == raw)
        version, binding, epoch, revision, seq, accepted, pending, head = record
        row = _head(db)
        require(row and version == "nc-watermark/v1" and binding == row[2].hex())
        require(all(type(x) is int and x > 0 for x in (epoch, revision, seq)))
        require(row[3] >= epoch and row[4] >= revision)
        require(db.execute("SELECT checksum FROM journal WHERE seq=?", (seq,)).fetchone()
                == (accepted,))
        terminal = seq - int(pending is not None)
        if pending is not None:
            require(pending == accepted)
        prior = db.execute(
            "SELECT hash FROM audit WHERE receipt=? ORDER BY seq DESC LIMIT 1",
            (terminal,)).fetchone()
        require(prior == (head,) if terminal else head == ZERO)
        # Only the next receipt can be in flight. Repeated writer deaths
        # may add epochs but must not account for extra economic commits.
        latest = db.execute("SELECT max(seq) FROM journal").fetchone()[0]
        require(latest in (seq, seq + 1))
        writes = 2 * (latest - seq) + int(pending is not None) - int(row[7] is not None)
        require(writes >= 0 and row[4] - revision == row[3] - epoch + writes)
        if row[4] == revision:
            require((epoch, pending, head) == (row[3], row[7], row[9]))
        return row[4] == revision
    except (OSError, ValueError, TypeError, AttributeError, RecursionError) as exc:
        raise IndexInconsistent("missing or invalid PAPER watermark") from exc


def _preflight(path, token, guard, ledger):
    """Replay a private copy under flock. SQLite may checkpoint even on close.

    Never copy the transient shared-memory index. Rebuild it from the WAL.
    Retain the verified projection so startup does not replay history twice.
    """
    guard()
    with TemporaryDirectory(prefix=".nc-check-", dir=path.parent.parent) as folder:
        copy = Path(folder) / path.name
        shutil.copyfile(path, copy)
        wal = path.with_name(path.name + "-wal")
        if wal.exists():
            shutil.copyfile(wal, copy.with_name(wal.name))
        with _connect(copy) as db:
            _schema(db)
            row = _head(db)
            require(row and row[1:3] == (ledger, token))
            require(1 <= row[3] < 2**63 - 1 and 0 < row[4] < 2**63 - 1)
            sealed = check_watermark(db, path)
            if not row[5]:
                last = db.execute(
                    "SELECT accepted,outcome FROM journal ORDER BY seq DESC LIMIT 1"
                ).fetchone()
                require(row[7] is None and last and last[1] is not None)
                end = json.loads(last[0])
                require(end[8] == "checkpoint" and end[9]["closing"] is True
                        and json.loads(last[1])["status"] == "CHECKPOINTED")
            origin = json.loads(row[6])
            require(encode(origin) == row[6])
            writer = Journal(db, guard, token, ledger, row[3], origin)
            writer.sealed = sealed
            writer.prepared = writer._recover_prefix(isolate=True)
            require(writer.count or writer.prepared)
            if writer.prepared:
                writer._decide(writer.prepared)
            guard()
            return writer


@contextmanager
def journal(directory, ledger, initial, *, settled=None):
    create = initial is not None
    root = Path(directory).absolute()
    published = _bootstrap(root, ledger, initial) if create else None
    with _ownership(root, False) as (path, token, guard):
        if not create:
            try:
                writer = _preflight(path, token, guard, ledger)
            except (ValueError, TypeError, LookupError, ArithmeticError, AttributeError,
                    sqlite3.DatabaseError) as exc:
                raise IndexInconsistent("invalid persistent record") from exc
            # A verified, closed prefix may answer a retry without opening a
            # new writer epoch. Retain exclusive ownership through the read.
            if settled is not None:
                source, target = settled
                grant = writer.model.grants.get(source)
                if (writer.sealed and not writer.row[5] and not writer.damage
                        and not writer.prepared and writer.model.checkpoint == writer.count
                        and writer.model.mode in ("OPEN", "EXIT_ONLY")
                        and grant and grant["active"] and writer.model.obs >= target):
                    guard()
                    yield None
                    guard()
                    return
        with _connect(path) as db:
            with _transaction(db, guard):
                row = _head(db)
                check_watermark(db, path)
                if create:
                    require(token == published)
                    require(row and row[1:6] == (ledger, token, 1, 1, 1))
                    require(row[6] == encode(initial) and row[7] is not None)
                    writer = Journal(db, guard, token, ledger, 1, initial)
                else:
                    require(row == writer.row)
                    writer.db = db
                    writer.epoch += 1
                    changed = db.execute("""
                        UPDATE owner SET epoch=?, revision=revision+1, dirty=1
                        WHERE id=1 AND token=? AND epoch=? AND revision=?
                    """, (writer.epoch, token, row[3], row[4]))
                    require(changed.rowcount == 1)
                    writer.row = _head(db)
            try:
                writer.open(create)
            except (ValueError, TypeError, LookupError, ArithmeticError, AttributeError) as exc:
                raise IndexInconsistent("invalid persistent record") from exc
            try:
                yield writer
            finally:
                writer.locked = True
