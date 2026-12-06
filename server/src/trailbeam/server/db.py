"""SQLite storage for Trailbeam spans (``SqliteStore``, the default Store), and the receipt-hash join of
settle spans to receives. The interface, and what each method must return, is store.py.

Every Trailbeam span is one row in ``spans``. ``mid`` is the message the row belongs to:

- send, receive, outcome: the span's own ``messaging.message.id``;
- delete, change_visibility: the message ID of the ``trailbeam receive`` with the same receipt-handle hash
  and key ID (``mid_source = 'receipt_hash'``, and ``receive_row`` points at that receive). If no such
  receive has arrived yet, the settle span's own message ID, if it has one (``mid_source = 'span'``).

The join runs in both directions at insert time, because spans arrive in any order: a delete can be
exported before the receive it belongs to (different processes, different export batches). The span
contract (section 8) makes the hash join the one that must work; the message ID on a settle span is
an optimisation.

Message bodies (contract section 15) are kept only for the queues named in ``store_bodies``
(``TRAILBEAM_STORE_BODIES``), off by default. A package exports a body only for queues it was told to
capture; this is the second gate, on the server, so turning capture on in a package does not by itself
put bodies on disk. For any other queue the ``trailbeam.body*`` attributes that carry or describe the
body are removed before the row is written, and ``body_dropped`` records why. The S3 object key is body-derived
(contract 27.1, the board's QV-314 decision) and gated the same way (QV-564): ``trailbeam.s3.object_key`` is removed
from a receive on a queue, and from an upload to a bucket, that is not in ``store_bodies``, and such an upload's
``message_id`` (its key) is not stored; with the key missing on either side, the receive joins no upload. A body that is kept is
written once per message, in ``bodies``, and the send and receive spans point at it (body_table.py).
"""
from __future__ import annotations

import contextlib
import json
import logging
import os
import sqlite3
import threading
import time
from typing import Callable, Iterable, Iterator, Optional

from . import body_table, eventbridge, migrations, purge, queues, rollup, s3, sns, summary_table
from .events import HOUR_NS, KINDS as STEP_KINDS, hour_split, service_sql as events_service_sql
from .otlp import AMQP_KINDS, INT64_MAX, RECORD_FIELDS
from .store import (MAX_CANCELS, next_seq, SETTLE_KINDS, SETTLE_KINDS_SQL, TENANT_MAX_CHARS, Cutoffs, PurgeStep, Store, StoreFull,
                    StuckCandidate, TenantActivity, WriterBusy)

# The body and the attributes that describe it (contract 15.2). trailbeam.body.capture_status is kept:
# it is the package's reason, carries no message content, and the Body tab needs it either way.
BODY_ATTRIBUTES = ("trailbeam.body", "trailbeam.body.format", "trailbeam.body.redacted_count",
                   "trailbeam.body.envelope")
BODY_DROPPED_NOT_OPTED_IN = "not_opted_in"  # spans.body_dropped: the queue is not in store_bodies
# Kept on the same terms as the body (QV-564): the object key a receive's S3 notification or an upload names.
GATED_ATTRIBUTES = BODY_ATTRIBUTES + (s3.OBJECT_KEY,)

# The schema, its version and the upgrades from older files are in migrations.py.

# The two receipt-hash joins run once per settle or receive span, inside the insert transaction, so they
# must be index lookups at every size. INDEXED BY pins the hash index: the server never runs ANALYZE, and without
# statistics SQLite's planner picks spans_kind_time (kind=?) for the settle join, which scans every stored
# receive (QV-68: 99.95% of insert time at 10M spans). With INDEXED BY the plan cannot change with the data,
# the statistics or the SQLite version; if the index were ever missing the statement fails loudly instead of
# scanning. A hash matches one delivery's receive and its settle spans, so the lookup returns a few rows.
# The two hash indexes are partial (migrations.SPANS_INDEXES): spans_receive_hash holds receives only, and
# spans_unjoined_hash settle spans with no receive yet. A settle span is joined before its row is inserted, so
# one that finds its receive never has an entry in spans_unjoined_hash (QV-78: a page fewer per span).
# A PurgeQueue call SQS accepted on the message's queue that started after its newest step ended (contract
# section 18, purge.classify): the message is purged, not stuck. The purges are few (one per call), so they are read
# first and matched by queue key in Python (purge.stuck_starts: a purge of "orders" in another account or region is
# of another queue, QV-725); the parameter is their JSON [[queue key, latest start], ...]. ``s``: the messages row.
_PURGED_SQL = """SELECT 1 FROM json_each(?) pg
   WHERE json_extract(pg.value, '$[0]') = s.current_key AND json_extract(pg.value, '$[1]') > s.last_ns"""
SETTLE_JOIN_SQL = """SELECT row, message_id FROM spans INDEXED BY spans_receive_hash
   WHERE kind = 'receive' AND receipt_hmac = ? AND key_id = ?
   ORDER BY (time_ns <= ?) DESC,
            CASE WHEN time_ns <= ? THEN -time_ns ELSE time_ns END
   LIMIT 1"""
# The settle spans the receive join takes, and the message each was in (its own message ID, or none), so the
# summaries of both messages are rewritten. Same rows as RECEIVE_JOIN_SQL, by the same index.
RECEIVE_JOIN_FROM_SQL = f"""SELECT row, mid FROM spans INDEXED BY spans_unjoined_hash
   WHERE kind IN {SETTLE_KINDS_SQL} AND receive_row IS NULL
     AND receipt_hmac = ? AND key_id = ?"""
RECEIVE_JOIN_SQL = f"""UPDATE spans INDEXED BY spans_unjoined_hash SET mid = ?, mid_source = 'receipt_hash', receive_row = ?
   WHERE kind IN {SETTLE_KINDS_SQL} AND receive_row IS NULL
     AND receipt_hmac = ? AND key_id = ?"""


def parse_queue_list(text: str) -> frozenset:
    """``orders, payments`` -> {"orders", "payments"}. ``*`` stands for every queue, as in the packages."""
    return frozenset(filter(None, (q.strip() for q in (text or "").split(","))))


def gate_body(attributes: dict, queue: Optional[str], store_bodies: frozenset) -> tuple[dict, Optional[str]]:
    """The attributes to store, and the body_dropped value: None if nothing was dropped. ``queue``: the queue, or an
    upload's bucket."""
    if "*" in store_bodies or queue in store_bodies:
        return attributes, None
    if not any(k in attributes for k in GATED_ATTRIBUTES):
        return attributes, None
    return {k: v for k, v in attributes.items() if k not in GATED_ATTRIBUTES}, BODY_DROPPED_NOT_OPTED_IN


def gate_record(r: dict, store_bodies: frozenset) -> tuple[dict, dict, Optional[str]]:
    """gate_body for one record: the record to store, its attributes and its body_dropped value. An s3_upload to a
    bucket not in ``store_bodies`` loses its ``message_id`` too, which otlp.to_record copied from the object key."""
    attrs, dropped = gate_body(r.get("attributes", {}), r.get("queue"), store_bodies)
    if (r["kind"] == s3.KIND and r.get("message_id") is not None
            and not ("*" in store_bodies or r.get("queue") in store_bodies)):
        r = dict(r, message_id=None)
    return r, attrs, dropped



@contextlib.contextmanager
def _snapshot(c: sqlite3.Connection):
    """Its reads in one read transaction (one snapshot of a WAL file), unless one is open already."""
    if c.in_transaction:
        yield
        return
    c.execute("BEGIN")
    try:
        yield
    finally:
        c.execute("COMMIT")

SQLITE_FULL = 13  # https://www.sqlite.org/rescode.html#full


def _disk_full(e: BaseException) -> bool:
    """SQLite's "database or disk is full" (the file system is out of space, or max_page_count is reached)."""
    if not isinstance(e, sqlite3.OperationalError):
        return False
    code = getattr(e, "sqlite_errorcode", None)  # Python 3.11+
    return (code & 0xFF) == SQLITE_FULL if code is not None else "database or disk is full" in str(e)


class SqliteStore(Store):
    """Thread-safe. One writer connection, serialised by ``lock``; on a file, reads use separate read-only
    connections and never take that lock.

    The file is in WAL mode, so a reader works on the last committed snapshot while the writer appends to
    the log: a page does not wait for an export's transaction, and an export does not wait for a page.
    Read connections are pooled (``MAX_IDLE_READERS`` kept open), so a request does not open the file.
    ``:memory:`` has no file to share, so there every read goes through the writer connection and its lock.

    Checkpoints (copying the log back into the file) run on a thread of their own (``_checkpoint_loop``),
    not in the writer's COMMIT. SQLite's automatic checkpoint runs inside the COMMIT that takes the log past
    1,000 pages, and with the summary tables one 512-span export writes about 2,600: every COMMIT
    checkpointed, and that was most of its time. The thread runs a PASSIVE checkpoint every
    ``CHECKPOINT_INTERVAL_S``. That never waits for the writer or a reader, and it writes a page changed by
    many exports once. ``synchronous`` stays FULL, so a COMMIT is still on disk when ``insert`` returns.

    ``durability="relaxed"`` (opt-in, ``--durability relaxed``) sets ``synchronous = NORMAL`` instead: a COMMIT
    no longer waits for an fsync; the log is synced at checkpoints. A crash of the server process loses
    nothing that was acknowledged, but an OS crash or power loss can lose the last exports acknowledged
    before it. The file stays consistent either way (https://www.sqlite.org/pragma.html#pragma_synchronous).
    """

    MAX_IDLE_READERS = 8
    GROUP_MAX_SPANS = 4096  # spans one transaction takes from the queue (insert): 8 exports of 512
    CHECKPOINT_INTERVAL_S = 1.0
    WAL_SIZE_LIMIT = 64 * 1024 * 1024  # journal_size_limit: the log is cut back to this when it restarts
    DURABILITY = {"full": "FULL", "relaxed": "NORMAL"}  # --durability -> PRAGMA synchronous

    def __init__(self, path: str = ":memory:", *, store_bodies: Iterable[str] = (), durability: str = "full"):
        if durability not in self.DURABILITY:
            raise ValueError(f"durability: expected one of {', '.join(self.DURABILITY)}, got {durability!r}")
        self.path = path
        self.durability = durability
        self.store_bodies = frozenset(store_bodies)  # queues whose bodies are kept; empty = none (default)
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.shared_reads = path != ":memory:"  # separate read connections (WAL); False: reads take self.lock
        self._idle_readers: list[sqlite3.Connection] = []
        self._readers_lock = threading.Lock()
        self._closed = False
        self._stop = threading.Event()
        self._checkpointer: Optional[threading.Thread] = None
        self._queue: list = []  # exports waiting for the writer (insert: group commit)
        self._queue_lock = threading.Lock()
        self.write_stats = {"transactions": 0, "exports": 0}  # exports / transactions: the group commit's gain
        self.on_join: Optional[Callable[[str, float], None]] = None  # Store.on_join
        try:
            # A new file is created with incremental vacuum, so retention can give space back (reclaim_space).
            # SQLite only takes this before the first table is created; on an existing file it does nothing.
            self.conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
            # First the schema: a file this version refuses (migrations.SchemaTooNew) is left as it was.
            self.migrated = migrations.open_schema(self.conn, path)  # the versions upgraded to on this open
            if self.shared_reads:
                mode = self.conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
                if mode.lower() != "wal":
                    raise RuntimeError(f"{path}: SQLite could not switch the file to WAL mode (got {mode})")
                self.conn.execute("PRAGMA wal_autocheckpoint = 0")
                self.conn.execute(f"PRAGMA journal_size_limit = {self.WAL_SIZE_LIMIT}")
            self.conn.execute(f"PRAGMA synchronous = {self.DURABILITY[durability]}")
            self.conn.execute("PRAGMA foreign_keys=ON")
        except BaseException:
            self.conn.close()
            raise
        self._rows_sql = body_table.rows_sql(body_table.span_columns(self.conn))
        if self.shared_reads:
            self._checkpointer = threading.Thread(target=self._checkpoint_loop, name="trailbeam-checkpoint",
                                                  daemon=True)
            self._checkpointer.start()

    def _checkpoint_loop(self) -> None:
        c = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        try:
            while not self._stop.wait(self.CHECKPOINT_INTERVAL_S):
                self.checkpoint(c)
        finally:
            c.close()

    def checkpoint(self, conn: Optional[sqlite3.Connection] = None) -> tuple:
        """One PASSIVE checkpoint: (busy, frames in the log, frames checkpointed), as SQLite reports them."""
        try:
            if conn is not None:
                return tuple(conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone())
            with self.lock:
                return tuple(self.conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone())
        except sqlite3.Error as e:  # e.g. the file went away under a test; the next round tries again
            logging.getLogger(__name__).warning("checkpoint failed: %s", e)
            return (1, -1, -1)

    def close(self) -> None:
        self._stop.set()
        if self._checkpointer is not None:
            self._checkpointer.join()
        with self._readers_lock:
            self._closed = True
            idle, self._idle_readers = self._idle_readers, []
        for c in idle:
            c.close()
        with self.lock:
            self.conn.close()

    @contextlib.contextmanager
    def reader(self) -> Iterator[sqlite3.Connection]:
        """A connection for reads. On a file: a pooled read-only connection, without the writer lock."""
        if not self.shared_reads:
            with self.lock:
                yield self.conn
            return
        with self._readers_lock:
            c = self._idle_readers.pop() if self._idle_readers else None
        if c is None:
            c = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None, timeout=30)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA query_only = ON")
        try:
            yield c
        except BaseException:
            c.close()  # it may be mid-statement; a new one is cheap
            raise
        with self._readers_lock:
            if not self._closed and len(self._idle_readers) < self.MAX_IDLE_READERS:
                self._idle_readers.append(c)
                return
        c.close()

    # ---- writes ---------------------------------------------------------------------------

    def insert(self, records: Iterable[dict], *, wait_s: Optional[float] = None,
               timings: Optional[dict] = None) -> tuple[int, int]:
        """Insert records (from otlp.decode) atomically. Returns (inserted, duplicates).

        A span already stored (same trace ID, span ID and end time, e.g. an exporter retry) is skipped (the
        spans_identity index). A settle span is joined to its receive before it is inserted. In the same
        transaction, the summary of every message a new span or a join touched is rewritten (summary_table.py).

        Group commit: concurrent calls share one transaction. Each call queues its export, then waits for the
        writer lock; whichever thread gets it writes every export queued by then (up to ``GROUP_MAX_SPANS``),
        each in a SAVEPOINT of its own, and commits once. An export that fails is rolled back to its savepoint
        and only its caller gets the error. Every call returns only after the COMMIT that holds its spans, so an
        acknowledged export is on disk (``synchronous = FULL``, the default durability), as before. One COMMIT, and one fsync, then
        serves several exports, and a message several of them touch has its summary rewritten once (QV-78).

        ``wait_s`` bounds the wait for the writer: past it, if no writer has taken the export yet, it leaves the
        queue and ``WriterBusy`` is raised with nothing written (the server answers 503, backpressure.py). If a
        writer has taken it, the call waits for that writer's COMMIT instead, so the answer matches what is on
        disk. ``timings``, if given, gets ``wait_s`` (until its group's write began) and ``write_s`` (that write,
        to its COMMIT).
        """
        job = _Export(list(records))
        t0 = time.perf_counter()
        with self._queue_lock:
            self._queue.append(job)
        if self.lock.acquire(timeout=-1 if wait_s is None else wait_s):
            try:
                # Not done: a writer before us didn't take it. A group takes the queue from its head, up to
                # GROUP_MAX_SPANS, so with more queued ahead of ours it may take several to reach it.
                # Each round takes at least one export, so this ends.
                while not job.done:
                    try:
                        self._write_group()
                    except Exception:  # noqa: BLE001  each export of the failed group has the error (ours: below)
                        pass
            finally:
                self.lock.release()
        else:
            with self._queue_lock:
                queued = job in self._queue
                if queued:
                    self._queue.remove(job)
            if queued:
                raise WriterBusy(f"the writer was busy for {wait_s:g} s")
            job.finished.wait()  # a writer has it: its COMMIT decides
        if timings is not None:
            timings["wait_s"] = job.started - t0
            timings["write_s"] = job.ended - job.started
        if job.error is not None:
            if _disk_full(job.error):
                raise StoreFull(f"{self.path}: the disk is full ({job.error}); nothing was stored") from job.error
            raise job.error
        return job.result

    def _write_group(self) -> None:
        """Write the queued exports in one transaction; the caller holds ``lock``."""
        with self._queue_lock:
            group, spans = [], 0
            while self._queue and (not group or spans + len(self._queue[0].records) <= self.GROUP_MAX_SPANS):
                group.append(self._queue.pop(0))
                spans += len(group[-1].records)
        started = time.perf_counter()
        for job in group:
            job.started = started
        c = self.conn
        changes = summary_table.Changes()
        try:
            c.execute("BEGIN IMMEDIATE")
            try:
                for job in group:
                    c.execute("SAVEPOINT export")
                    mine: list = []
                    touched: list = []
                    try:
                        job.result = self._insert_rows(job.records, mine, touched)
                    except Exception as e:  # this export only: the others in the group still commit
                        if not c.in_transaction:  # SQLite rolled back the whole transaction (SQLITE_FULL can)
                            raise
                        c.execute("ROLLBACK TO export")
                        job.error = e
                    else:
                        for row, old, new in mine:
                            changes.move(row, old, new)
                        for m in touched:
                            changes.touch(m)
                    c.execute("RELEASE export")
                summary_table.refresh(c, changes)
                c.execute("COMMIT")
            except BaseException:
                # A failed COMMIT (SQLITE_FULL: the disk is full) may have rolled back already; a ROLLBACK then
                # raises "no transaction is active", which would hide why.
                if c.in_transaction:
                    c.execute("ROLLBACK")
                raise
        except BaseException as e:  # nothing of the group was stored: every export in it fails
            for job in group:
                job.result, job.error = None, e
            raise
        finally:
            self.write_stats["transactions"] += 1
            self.write_stats["exports"] += len(group)
            ended = time.perf_counter()
            for job in group:
                job.ended, job.done = ended, True
                job.finished.set()

    def _insert_rows(self, records: list, moves: list, touched: Optional[list] = None) -> tuple[int, int]:
        """One export's rows and joins, in the open transaction. Appends to ``moves`` each row that joined a
        message, as (row, message it was in or None, message it is in): summary_table.Changes.move; and to
        ``touched`` each SNS delivery straight to Lambda that a new publish joins, whose summary's first seen is
        that publish (summary_table.Changes.touch, QV-894)."""
        inserted = dupes = 0
        c = self.conn
        on_join = self.on_join
        steps: dict = {}  # step_rollup: (hour, queue, service, kind) -> spans this export adds
        for r in records:
            r, attrs, dropped = gate_record(r, self.store_bodies)
            own, kind = r.get("message_id"), r["kind"]
            mid, mid_source, receive_row = own, "span" if own else None, None
            if kind in (sns.KIND, eventbridge.KIND, s3.KIND):  # an SNS message ID, event ID or key: no message (store.py)
                mid = mid_source = None
            join_s = 0.0
            if kind in SETTLE_KINDS:  # joined first, so the row is written once, joined
                j0 = time.perf_counter()
                rec = self._settle_receive(r)
                join_s = time.perf_counter() - j0
                if rec is not None:
                    mid, mid_source, receive_row = rec["message_id"], "receipt_hash", rec["row"]
            attrs, body = body_table.split(kind, own, attrs)
            # an exporter's retry carries the same body: put finds the row the first copy wrote
            values = [r.get(f) for f in RECORD_FIELDS] + [
                body_table.attributes_json(attrs), mid, mid_source, receive_row, dropped,
                None if body is None else body_table.put(c, own, body), next_seq()]
            cur = c.execute(_INSERT_SQL, values)
            if cur.rowcount == 0:
                dupes += 1
                continue
            inserted += 1
            if kind in STEP_KINDS:
                k = (r["time_ns"] // HOUR_NS, r["queue"], r.get("service_name") or "", kind)
                steps[k] = steps.get(k, 0) + 1
            moves.append((cur.lastrowid, None, mid))
            if kind == sns.KIND and touched is not None:
                touched.extend(x["mid"] for x in summary_table.sns_receivers(
                    c, sns.keys_of_publish({"attributes": attrs, "message_id": own})) if sns.is_delivery(x["mid"]))
            if kind == "receive":
                s3_row = migrations.s3_receive(cur.lastrowid, attrs)
                if s3_row is not None:
                    c.execute(migrations.S3_RECEIVE_SQL, s3_row)
                j0 = time.perf_counter()
                moves.extend((row, was, mid) for row, was in self._join_receive(cur.lastrowid, r))
                join_s = time.perf_counter() - j0
            if on_join is not None and (kind == "receive" or kind in SETTLE_KINDS):
                on_join("receive" if kind == "receive" else "settle", join_s)
        if steps:
            c.executemany(_STEP_ADD_SQL, [k + (n,) for k, n in steps.items()])
        return inserted, dupes

    def _settle_receive(self, r: dict) -> Optional[sqlite3.Row]:
        """The receive that returned a settle span's receipt handle (its row and message ID), None if no receive
        has the hash yet. Looked up before the settle span is inserted."""
        # SQS issues a new receipt handle for every delivery, so there is normally one match. If an
        # emulator reuses handles, take the latest receive at or before the settle, else the first.
        return self.conn.execute(SETTLE_JOIN_SQL, (r["receipt_hmac"], r["key_id"], r["time_ns"], r["time_ns"])).fetchone()

    def _join_receive(self, row: int, r: dict) -> list[tuple]:
        """Join settle spans that arrived before this receive. Returns (row, message it was in) for each."""
        key = (r["receipt_hmac"], r["key_id"])
        was = [(j, m) for j, m in self.conn.execute(RECEIVE_JOIN_FROM_SQL, key)]
        if was:
            self.conn.execute(RECEIVE_JOIN_SQL, (r["message_id"], row) + key)
        return was

    def purge_step(self, cutoffs: Cutoffs, resume: Optional[str] = None, limit: int = 100) -> PurgeStep:
        """Store.purge_step. A pass walks span time, oldest first, in windows of about ``limit`` messages, up
        to the latest cutoff: ``resume`` is ``t<window start>:<window width>`` (ns). Walking time, not message
        IDs, keeps one step's rows close together in the file (they were written at about the same time), so a
        step changes few pages (QV-72: half the write time of a step over random messages, half the WAL). And a
        span that arrived late with an old time is found by its time.

        Each step reads on a read connection, without the writer lock: the spans in the window (spans_kind_time,
        every kind), then which of their messages are expired. The write deletes those messages and the window's
        expired unjoined settle spans and purge spans (which belong to no message), each checked again in the write
        transaction."""
        latest = _latest(cutoffs)
        cut, cut_p = _cutoff_sql(cutoffs)
        qcut, _ = _cutoff_sql(cutoffs, "value")  # the same cutoffs, of a queue in a message's queues_json
        if resume is None:
            with self.reader() as c:
                firsts = [c.execute("SELECT MIN(time_ns) FROM spans INDEXED BY spans_kind_time WHERE kind = ?",
                                    (k,)).fetchone()[0] for k in SPAN_KINDS]
            firsts = [t for t in firsts if t is not None]
            if not firsts or min(firsts) >= latest:
                return PurgeStep(0, 0, None)
            start, width = min(firsts), PURGE_FIRST_WINDOW_NS
        else:
            start, width = (int(x) for x in resume[1:].split(":"))
        end = min(start + width, latest)
        with self.reader() as c:
            # INDEXED BY: the time range on every kind is the walk; a plan that scanned would read the table.
            rows = c.execute(
                f"""SELECT row, mid, kind, time_ns < {cut} AS old FROM spans INDEXED BY spans_kind_time
                    WHERE kind IN {SPAN_KINDS!r} AND time_ns >= ? AND time_ns < ?""", cut_p + (start, end)).fetchall()
            mids = sorted({r["mid"] for r in rows if r["mid"] is not None})
            expired = [r["mid"] for r in c.execute(_EXPIRED_SQL.format(cut=qcut), (json.dumps(mids),) + cut_p)] if mids else []
            unjoined = [r["row"] for r in rows if r["mid"] is None and r["kind"] in LOOSE_KINDS and r["old"]]
            if self.shared_reads and (expired or unjoined):
                _prefetch_delete(c, expired, unjoined)
        n, write_ms = 0, 0.0
        if expired or unjoined:
            with self.lock:
                w0 = time.monotonic()
                n = self._delete(expired, unjoined, qcut, cut_p)
                write_ms = (time.monotonic() - w0) * 1000
        found = len(mids) + len(unjoined)
        if end >= latest:
            return PurgeStep(n, found, None, write_ms)
        # the next window: about ``limit`` messages, if they come at the rate this one had
        width = max(1, int(width * min(4.0, max(0.25, limit / max(found, 1)))))
        return PurgeStep(n, found, f"t{end}:{width}", write_ms)

    def _delete(self, expired: list, unjoined: list, qcut: str, cut_p: tuple) -> int:
        """purge_step's write, in one transaction; the caller holds ``lock``. Each message is checked again:
        a span that came in since the read can have made it newer. Its summary rows go with its spans
        (summary_table.forget), so the list pages never show a message that is gone. Returns spans deleted."""
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            gone = [m for (m,) in c.execute(_EXPIRED_SQL.format(cut=qcut), (json.dumps(expired),) + cut_p)] if expired else []
            # the spans first: their rows are in the summaries forget deletes; step_rollup loses them first
            _take_steps(c, f"row IN ({_ROWS_OF_SQL})", (json.dumps(gone),))
            n = c.execute(f"DELETE FROM spans WHERE row IN ({_ROWS_OF_SQL})", (json.dumps(gone),)).rowcount
            summary_table.forget(c, gone)
            body_table.forget(c, gone)
            # joined since the read: it belongs to a message now, which goes by the message's time
            _take_steps(c, "row IN (SELECT value FROM json_each(?)) AND mid IS NULL", (json.dumps(unjoined),))
            n += c.execute("DELETE FROM spans WHERE row IN (SELECT value FROM json_each(?)) AND mid IS NULL",
                           (json.dumps(unjoined),)).rowcount
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise
        return n

    def reclaim_space(self, max_pages: int) -> int:
        """``PRAGMA incremental_vacuum``: move up to ``max_pages`` free pages to the end of the file and cut
        them off. Only on a file with ``auto_vacuum = INCREMENTAL``: every file created at schema 8 or later, and
        older ones after ``vacuum()``. On any other file deleted spans' pages stay free inside it, and new spans
        reuse them, so the file stops growing but does not shrink."""
        with self.lock:
            c = self.conn
            if c.execute("PRAGMA auto_vacuum").fetchone()[0] != AUTO_VACUUM_INCREMENTAL:
                return 0
            before = c.execute("PRAGMA freelist_count").fetchone()[0]
            if before:
                # It frees a page per step. executescript runs it to the end on every Python: on 3.11,
                # execute(...).fetchall() stops after the first step, so one page (QV-335). The connection
                # is in autocommit mode, so executescript's COMMIT first has nothing to commit.
                c.executescript(f"PRAGMA incremental_vacuum({int(max_pages)});")
            return before - c.execute("PRAGMA freelist_count").fetchone()[0]

    def vacuum(self) -> None:
        """Rewrite the whole file (``VACUUM``) with ``auto_vacuum = INCREMENTAL``, so that retention can give
        space back from then on. Needs free disk for a second copy of the file, and holds the writer lock until
        it is done: run it with the server stopped (``trailbeam --vacuum``)."""
        with self.lock:
            self.conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
            self.conn.execute("VACUUM")

    def storage(self) -> dict:
        """The file's size and free space, in pages: SQLite only (the benchmark and ``--vacuum`` report it)."""
        with self.lock:
            c = self.conn
            return {"page_size": c.execute("PRAGMA page_size").fetchone()[0],
                    "pages": c.execute("PRAGMA page_count").fetchone()[0],
                    "free_pages": c.execute("PRAGMA freelist_count").fetchone()[0],
                    "auto_vacuum": {0: "none", 1: "full", 2: "incremental"}[c.execute("PRAGMA auto_vacuum").fetchone()[0]]}

    # ---- reads ----------------------------------------------------------------------------

    def message_rows(self, message_id: str) -> list[sqlite3.Row]:
        """Every row of one message, in time order, each with its body back in ``attributes``."""
        with self.reader() as c:
            return summary_table.rows_of(c, message_id, self._rows_sql)

    def query(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        """A read-only query (on a file, a write fails: read connections are query_only). SQLite only: not
        part of Store, so the server doesn't use it; tests and the benchmark do."""
        with self.reader() as c:
            return c.execute(sql, params).fetchall()

    def recent_messages(self, limit: int, queue: Optional[str] = None, tenant: Optional[str] = None, *,
                        from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                        after: Optional[tuple] = None, version: Optional[str] = None) -> list[str]:
        return self._newest_first(*self._recent_src(queue, tenant, version), limit, from_ns, to_ns, after)

    _BY_VERSION = (" AND EXISTS (SELECT 1 FROM messages v, json_each(v.consumers) WHERE v.mid = s.mid"
                   " AND json_extract(value, '$[2]') = ?)")

    @classmethod
    def _recent_src(cls, queue: Optional[str], tenant: Optional[str],
                    version: Optional[str] = None) -> tuple[str, list]:
        """The summary table, and its WHERE, that recent_messages and newest_messages walk."""
        if tenant:
            src, p = "message_tenants s NOT INDEXED WHERE s.tenant = ?", [tenant[:TENANT_MAX_CHARS]]
            if queue:
                src += " AND EXISTS (SELECT 1 FROM messages m, json_each(m.queues_json) WHERE m.mid = s.mid AND value = ?)"
                p.append(queue)
        elif queue:
            src, p = "message_queues s NOT INDEXED WHERE s.queue = ?", [queue]
        else:
            src, p = "messages s INDEXED BY messages_last WHERE 1", []
        if version:
            src += cls._BY_VERSION
            p.append(version)
        return src, p

    def duplicate_messages(self, limit: int, queue: Optional[str] = None, reason: Optional[str] = None, *,
                           from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                           after: Optional[tuple] = None, version: Optional[str] = None) -> list[str]:
        src = "messages s INDEXED BY messages_duplicates WHERE (dup_received OR dup_succeeded)"
        src += {None: "", "received_more_than_once": " AND dup_received",
                "succeeded_more_than_once": " AND dup_succeeded"}[reason]
        p: list = []
        if queue:
            src += " AND EXISTS (SELECT 1 FROM json_each(s.queues_json) WHERE value = ?)"
            p.append(queue)
        if version:
            src += self._BY_VERSION
            p.append(version)
        return self._newest_first(src, p, limit, from_ns, to_ns, after)

    def _newest_first(self, src: str, p: list, limit: int, from_ns, to_ns, after, rows: bool = False) -> list:
        """``src``: a summary table, as s, with last_ns and mid, and its WHERE; read in (last_ns DESC, mid) order
        by the index or primary key it names (INDEXED BY, or NOT INDEXED for the primary key)."""
        where, p = "", list(p)
        if from_ns is not None:
            where += " AND s.last_ns >= ?"
            p.append(from_ns)
        if to_ns is not None:
            where += " AND s.last_ns < ?"
            p.append(to_ns)
        if after is not None:
            where += " AND (s.last_ns < ? OR (s.last_ns = ? AND s.mid > ?))"
            p += [after[0], after[0], after[1]]
        table, _, rest = src.partition(" WHERE ")
        found = self.query(f"SELECT s.last_ns, s.mid FROM {table} WHERE {rest}{where} "
                           "ORDER BY s.last_ns DESC, s.mid LIMIT ?", tuple(p) + (limit,))
        return found if rows else [r["mid"] for r in found]

    # /api/events (events.py). The page walks spans_identity, (time_ns, trace_id, span_id) and unique, backwards
    # from the window's end or the cursor: a range of the index, read in the page's order, so it stops after
    # limit matching rows. INDEXED BY, as for the joins above: with a kind filter the planner would otherwise take
    # spans_kind_time and sort every row of the window. The counts read spans_kind_time, which covers them when
    # no queue or service is given (no table read), one range per kind.
    _STEP_COLS = ("time_ns, start_ns, trace_id, span_id, kind, mid, queue, service_name, service_version, result, "
                  "error_code, outcome, error_type, receive_count, visibility_timeout, queue_url")

    @staticmethod
    def _step_where(queue, service, kinds, service_col: str = "service_name") -> tuple[str, list]:
        ks = kinds or STEP_KINDS
        where, p = f" AND kind IN ({', '.join('?' * len(ks))})", list(ks)
        if queue is not None:
            where, p = where + " AND queue = ?", p + [queue]
        if service is not None:
            where, p = where + events_service_sql(service_col, "?", service), p + [service]
        return where, p

    def step_rows(self, from_ns: int, to_ns: int, limit: int, *, queue: Optional[str] = None,
                  service: Optional[str] = None, kinds: Optional[tuple] = None,
                  after: Optional[tuple] = None) -> list[sqlite3.Row]:
        where, p = self._step_where(queue, service, kinds)
        if after is not None:
            where += " AND (time_ns, trace_id, span_id) < (?, ?, ?)"
            p += list(after)
        return self.query(f"SELECT {self._STEP_COLS} FROM spans INDEXED BY spans_identity "
                          f"WHERE time_ns >= ? AND time_ns < ?{where} "
                          "ORDER BY time_ns DESC, trace_id DESC, span_id DESC LIMIT ?",
                          (from_ns, to_ns, *p, limit))

    def trace_messages(self, trace_id: str, from_ns: int, to_ns: int, limit: int) -> list[tuple[str, int]]:
        # a range of spans_identity (time_ns, trace_id, span_id): the trace test reads the index, the table only
        # for a match's mid
        rows = self.query("SELECT mid, MAX(time_ns) AS last_ns FROM spans INDEXED BY spans_identity "
                          "WHERE time_ns >= ? AND time_ns < ? AND trace_id = ? AND mid IS NOT NULL "
                          "GROUP BY mid ORDER BY last_ns DESC, mid LIMIT ?", (from_ns, to_ns, trace_id, limit))
        return [(r["mid"], r["last_ns"]) for r in rows]

    def service_activity(self, from_ns: int, to_ns: int) -> list[tuple]:
        # a range of spans_identity; with MAX(), SQLite takes service_version from the row with the newest time_ns
        rows = self.query("SELECT COALESCE(service_name, '') AS service, COUNT(*) AS n, MAX(time_ns) AS last_ns, "
                          "service_version FROM spans INDEXED BY spans_identity "
                          "WHERE time_ns >= ? AND time_ns < ? GROUP BY 1", (from_ns, to_ns))
        return [(r["service"], r["n"], r["last_ns"], r["service_version"]) for r in rows]

    def step_counts(self, from_ns: int, to_ns: int, bucket_ns: int, *, queue: Optional[str] = None,
                    service: Optional[str] = None, kinds: Optional[tuple] = None) -> list[tuple]:
        """The hours events.hour_split says from step_rollup when the buckets are whole hours, plus or minus the spans
        of the parts of hours it says. Each hour is in one bucket, so the parts' (bucket, kind) pairs are added up.
        One read transaction: the rollup rows and the spans taken out of them agree."""
        where, p = self._step_where(queue, service, kinds)
        split = hour_split(from_ns, to_ns, bucket_ns)
        ranges, hours = split if split else ([(from_ns, to_ns, 1)], None)
        out: dict = {}
        with self.reader() as c, _snapshot(c):
            for a, b, sign in ranges:
                for bk, kind, n in c.execute(
                        f"SELECT time_ns / ? AS b, kind, COUNT(*) FROM spans INDEXED BY spans_kind_time "
                        f"WHERE time_ns >= ? AND time_ns < ?{where} GROUP BY kind, b", (bucket_ns, a, b, *p)):
                    out[(bk, kind)] = out.get((bk, kind), 0) + sign * n
            if hours:
                rwhere, _ = self._step_where(queue, service, kinds, "service")
                for bk, kind, n in c.execute(
                        f"SELECT hour / ? AS b, kind, SUM(n) FROM step_rollup "
                        f"WHERE hour >= ? AND hour < ?{rwhere} GROUP BY kind, b",
                        (bucket_ns // HOUR_NS, *hours, *p)):
                    out[(bk, kind)] = out.get((bk, kind), 0) + n
        return [(bk, kind, n) for (bk, kind), n in out.items() if n]

    def stuck_messages(self, cutoff_ns: int, limit: int, queue: Optional[str] = None, *,
                       from_ns: Optional[int] = None, after: Optional[tuple] = None,
                       version: Optional[str] = None, keys: Optional[Iterable[str]] = None) -> list[StuckCandidate]:
        where, p = "", [cutoff_ns]
        if from_ns is not None:
            where += " AND s.stuck_first_ns >= ?"
            p.append(from_ns)
        if after is not None:
            where += " AND (s.stuck_first_ns > ? OR (s.stuck_first_ns = ? AND s.mid > ?))"
            p += [after[0], after[0], after[1]]
        if queue:
            where += " AND EXISTS (SELECT 1 FROM json_each(s.queues_json) WHERE value = ?)"
            p.append(queue)
        if keys is not None:
            where += " AND s.current_key IN (SELECT value FROM json_each(?))"
            p.append(json.dumps(sorted(set(keys))))
        if version:
            where += self._BY_VERSION
            p.append(version)
        starts = purge.stuck_starts(self, queue or None)
        if starts:
            where += f" AND NOT EXISTS ({_PURGED_SQL})"
            p.append(json.dumps(starts))
        rows = self.query(
            f"""SELECT s.mid, s.stuck_first_ns, s.stuck_sqs_clock FROM messages s INDEXED BY messages_stuck
                WHERE s.stuck_open AND s.stuck_first_ns IS NOT NULL AND s.stuck_first_ns < ?{where}
                ORDER BY s.stuck_first_ns, s.mid LIMIT ?""", tuple(p) + (limit,))
        return [StuckCandidate(r["mid"], r["stuck_first_ns"], bool(r["stuck_sqs_clock"])) for r in rows]

    def purges(self, queues: Optional[Iterable[str]]) -> list[sqlite3.Row]:
        if queues is None:
            return self.query(f"SELECT {', '.join(purge.COLUMNS)} FROM spans INDEXED BY spans_kind_time "
                              "WHERE kind = 'purge' ORDER BY time_ns, row")
        queues = sorted(set(queues))
        if not queues:
            return []
        return self.query(f"SELECT {', '.join(purge.COLUMNS)} FROM spans INDEXED BY spans_kind_time "
                          f"WHERE kind = 'purge' AND queue IN ({', '.join('?' * len(queues))}) ORDER BY time_ns, row",
                          tuple(queues))

    def consumer_cancels(self, queues: Iterable[str], from_ns: int, to_ns: int) -> list[sqlite3.Row]:
        queues = sorted(set(queues))
        if not queues:
            return []
        return self.query("SELECT row, time_ns, queue, queue_url, attributes FROM spans INDEXED BY spans_kind_time "
                          f"WHERE kind = 'cancel' AND time_ns >= ? AND time_ns <= ? "
                          f"AND queue IN ({', '.join('?' * len(queues))}) ORDER BY time_ns, row LIMIT ?",
                          (from_ns, to_ns, *queues, MAX_CANCELS))

    # SNS fan-out (contract section 21). Each lookup is by one of the partial indexes of migrations.SNS_INDEXES,
    # named with INDEXED BY so a plan that scanned spans fails instead of running.
    def publishes(self, keys) -> list[sqlite3.Row]:
        with self.reader() as c:
            return summary_table.publishes(c, keys)

    def sns_receivers(self, keys) -> list[sqlite3.Row]:
        with self.reader() as c:
            return summary_table.sns_receivers(c, keys)

    # EventBridge PutEvents (contract section 25), by the partial indexes of migrations.EB_INDEXES.
    def put_events(self, event_ids) -> list[sqlite3.Row]:
        if not event_ids:
            return []
        cols = ", ".join(eventbridge.COLUMNS)
        rows = self.query(f"SELECT {cols} FROM spans INDEXED BY spans_put_event_msg WHERE kind = 'put_event' "
                          f"AND message_id IN (SELECT value FROM json_each(?)) ORDER BY time_ns, row LIMIT ?",
                          (json.dumps(sorted(event_ids)), 4 * eventbridge.MAX_ENTRIES))
        return eventbridge.joined(event_ids, rows)

    def eventbridge_receivers(self, event_ids) -> list[dict]:
        if not event_ids:
            return []
        out: dict = {}
        for r in self.query(f"SELECT row, mid, queue, time_ns, attributes FROM spans INDEXED BY spans_receive_eb "
                            f"WHERE kind = 'receive' AND {migrations.EB_EVENT_ID} IS NOT NULL "
                            f"AND {migrations.EB_EVENT_ID} IN (SELECT value FROM json_each(?))",
                            (json.dumps(sorted(event_ids)),)):
            if r["mid"] is not None and eventbridge.receive_event_id(r) in event_ids:
                out[r["row"]] = {"row": r["row"], "mid": r["mid"], "queue": r["queue"], "time_ns": r["time_ns"]}
        return sorted(out.values(), key=lambda r: (r["time_ns"], r["row"]))[:eventbridge.MAX_REACHED]

    # S3 uploads (contract section 27): uploads by migrations.S3_UPLOAD_INDEX, receives by s3_receives.
    def s3_uploads(self, bucket, object_key, from_ns, to_ns) -> list[sqlite3.Row]:
        cols = ", ".join(s3.COLUMNS)
        return self.query(f"SELECT {cols} FROM spans INDEXED BY spans_s3_upload WHERE kind = 's3_upload' "
                          f"AND queue = ? AND message_id = ? AND time_ns >= ? AND time_ns <= ? AND result = 'ok' "
                          f"ORDER BY time_ns, row LIMIT ?", (bucket, object_key, from_ns, to_ns, s3.MAX_UPLOADS))

    def s3_receivers(self, bucket, object_key, from_ms, to_ms) -> list[dict]:
        out = []
        # By bucket, decoded key and event time on s3_receives (migrations.S3_RECEIVES), then each span's notification.
        for r in self.query("SELECT s.row, s.mid, s.queue, s.time_ns, s.attributes FROM s3_receives k "
                            "JOIN spans s ON s.row = k.row WHERE k.bucket = ? AND k.object_key = ? "
                            "AND k.event_time_ms >= ? AND k.event_time_ms <= ? AND s.mid IS NOT NULL "
                            "ORDER BY s.time_ns, s.row LIMIT ?", (bucket, object_key, from_ms, to_ms, s3.MAX_REACHED)):
            n = s3.notification(r)
            if n is not None and n.bucket == bucket and n.key == object_key:
                out.append({"row": r["row"], "mid": r["mid"], "queue": r["queue"], "time_ns": r["time_ns"],
                            "event_time_ms": n.event_time_ms, "operation": n.operation, "etag": n.etag,
                            "version_id": n.version_id})
        return out

    def sent_messages(self, message_ids) -> set:
        mids = sorted(set(message_ids))
        if not mids:
            return set()
        rows = self.query("""SELECT DISTINCT m.mid FROM messages m, json_each(m.rows_json) j, spans s
                             WHERE m.mid IN (SELECT value FROM json_each(?)) AND s.row = j.value AND s.kind = 'send'""",
                          (json.dumps(mids),))
        return {r["mid"] for r in rows}

    def summaries(self, message_ids: list[str]) -> list[sqlite3.Row]:
        if not message_ids:
            return []
        out: dict = {}
        with self.reader() as c:
            for i in range(0, len(message_ids), 500):
                part = message_ids[i:i + 500]
                for r in c.execute(f"SELECT * FROM messages WHERE mid IN ({', '.join('?' * len(part))})", part):
                    out[r["mid"]] = r
        return [out[m] for m in message_ids if m in out]

    def queue_messages(self, queue: str) -> set[str]:
        return {r["mid"] for r in self.query("SELECT mid FROM message_queues NOT INDEXED WHERE queue = ?", (queue,))}

    def queue_keys(self) -> list[str]:
        """The distinct leading keys of queue_events, one index seek each (a queue has many rows; there are few
        queues), not a scan."""
        out: list = []
        with self.reader() as c, _snapshot(c):
            k = c.execute("SELECT MIN(queue_key) FROM queue_events").fetchone()[0]
            while k is not None:
                out.append(k)
                k = c.execute("SELECT MIN(queue_key) FROM queue_events WHERE queue_key > ?", (k,)).fetchone()[0]
        return out

    def queue_events(self, keys: list[str], from_ms: int, to_ms: int) -> list[tuple]:
        """One range of the primary key per queue key."""
        out: list = []
        with self.reader() as c, _snapshot(c):
            for k in keys:
                out += c.execute("SELECT at_ms, kind, value, service, version, peer, mid FROM queue_events "
                                 "WHERE queue_key = ? AND at_ms BETWEEN ? AND ?", (k, from_ms, to_ms)).fetchall()
        return [tuple(r) for r in out]

    def place_entries(self, from_ms: int, to_ms: int, name: Optional[str] = None) -> list[tuple]:
        """The publishes by spans_kind_time, the failed puts by spans_put_failed (schema 37): each a range of its
        index, the rows' own columns read for each entry. One read transaction."""
        # a time past 2262 is no 64-bit integer (QV-904): the range is cut there
        lo, hi = min(from_ms * 1_000_000, INT64_MAX), min((to_ms + 1) * 1_000_000 - 1, INT64_MAX)
        on = " AND queue = ?" if name is not None else ""
        p = (lo, hi) + ((name,) if name is not None else ())
        with self.reader() as c, _snapshot(c):
            # no service.version for a publish: Postgres's sns_publishes doesn't keep it, and both stores answer alike
            pubs = c.execute("SELECT time_ns / 1000000, 'publish', json_extract(attributes, '$.\"aws.sns.topic.arn\"'), "
                             "service_name, NULL, NULL FROM spans INDEXED BY spans_kind_time "
                             f"WHERE kind = 'publish' AND time_ns BETWEEN ? AND ?{on}", p).fetchall()
            puts = c.execute("SELECT time_ns / 1000000, 'put_failed', queue_url, service_name, service_version, "
                             "error_code FROM spans INDEXED BY spans_put_failed WHERE kind = 'send' AND mid IS NULL "
                             f"AND time_ns BETWEEN ? AND ? AND result = 'failed' AND queue_url LIKE 'kinesis://%'{on}",
                             p).fetchall()
        return [tuple(r) for r in pubs + puts]

    def place_entry_counts(self, from_ms: int, to_ms: int, since_ms: Optional[int] = None) -> list[tuple]:
        """place_entries' two index ranges, added up in SQL per topic ARN or stream, service and error code."""
        lo, hi = min(from_ms * 1_000_000, INT64_MAX), min((to_ms + 1) * 1_000_000 - 1, INT64_MAX)
        since = INT64_MAX if since_ms is None else min(since_ms * 1_000_000, INT64_MAX)
        with self.reader() as c, _snapshot(c):
            pubs = c.execute("SELECT 'publish', json_extract(attributes, '$.\"aws.sns.topic.arn\"') AS arn, service_name, "
                             "NULL, COUNT(*), SUM(time_ns >= ?), MAX(time_ns) / 1000000 FROM spans INDEXED BY "
                             "spans_kind_time WHERE kind = 'publish' AND time_ns BETWEEN ? AND ? GROUP BY arn, "
                             "service_name", (since, lo, hi)).fetchall()
            puts = c.execute("SELECT 'put_failed', queue_url, service_name, error_code, COUNT(*), SUM(time_ns >= ?), "
                             "MAX(time_ns) / 1000000 FROM spans INDEXED BY spans_put_failed WHERE kind = 'send' AND "
                             "mid IS NULL AND time_ns BETWEEN ? AND ? AND result = 'failed' AND queue_url LIKE "
                             "'kinesis://%' GROUP BY queue_url, service_name, error_code", (since, lo, hi)).fetchall()
        return [tuple(r) for r in pubs + puts]

    def publish_count(self, from_ms: int, to_ms: int) -> int:
        lo, hi = min(from_ms * 1_000_000, INT64_MAX), min((to_ms + 1) * 1_000_000 - 1, INT64_MAX)
        return int(self.query("SELECT COUNT(*) AS n FROM spans INDEXED BY spans_kind_time WHERE kind = 'publish' "
                              "AND time_ns BETWEEN ? AND ?", (lo, hi))[0]["n"])

    def topic_peers(self, from_ms: int, to_ms: int) -> list[str]:
        """One range of queue_rollup's primary key (hour first); arrived rows are few per queue and hour."""
        return sorted(r["peer"] for r in self.query(
            "SELECT DISTINCT peer FROM queue_rollup WHERE hour BETWEEN ? AND ? AND kind = 'arrived' "
            "AND peer LIKE 'sns://topic/%'", (from_ms // 3_600_000, to_ms // 3_600_000)))

    def queue_flows(self, from_ms: int, to_ms: int, now_ms: Optional[int] = None) -> tuple:
        """queue_rollup for the hours ``rollup.plan`` says, plus or minus the queue events of the parts of hours it
        says, added up in SQL; each queue's latest event (one index seek per key); and every (dead-letter queue,
        source) pair, by queue_rollup_dlq. One read transaction."""
        hours, parts = rollup.plan(from_ms, to_ms, now_ms)
        cols = "queue_key, kind, service, lambda, peer"
        ecols = "queue_key, kind, COALESCE(service, ''), lambda, COALESCE(peer, '')"
        sums: dict = {}

        def add(rows, sign):
            for r in rows:
                c = sums.setdefault(tuple(r[:5]), [0, 0, 0])
                for i in range(3):
                    c[i] += sign * int(r[5 + i] or 0)

        with self.reader() as c, _snapshot(c):
            keys, k = [], c.execute("SELECT MIN(queue_key) FROM queue_events").fetchone()[0]
            while k is not None:
                keys.append(k)
                k = c.execute("SELECT MIN(queue_key) FROM queue_events WHERE queue_key > ?", (k,)).fetchone()[0]
            last = {k: c.execute("SELECT MAX(at_ms) FROM queue_events WHERE queue_key = ?", (k,)).fetchone()[0]
                    for k in keys}
            if hours is not None:
                add(c.execute(f"SELECT {cols}, SUM(n), SUM(vn), SUM(vsum) FROM queue_rollup "
                              f"WHERE hour BETWEEN ? AND ? GROUP BY {cols}", hours), 1)
            for lo, hi, sign in parts:
                for k in keys:  # '' for none, as in queue_rollup, so the two add up row by row
                    add(c.execute(f"SELECT {ecols}, COUNT(*), COUNT(value), SUM(value) FROM queue_events "
                                  f"WHERE queue_key = ? AND at_ms BETWEEN ? AND ? AND {queues.FLOW_KINDS_SQL} "
                                  f"GROUP BY {ecols}", (k, lo, hi)), sign)
            links = [tuple(r) for r in c.execute("SELECT DISTINCT queue_key, peer FROM queue_rollup "
                                                 "INDEXED BY queue_rollup_dlq WHERE kind = 'dlq_receive'")]
        counts = [(*k[:2], k[2] or None, k[3], k[4] or None, *v) for k, v in sums.items() if v[0]]
        return keys, last, counts, links

    def tenant_activity(self, from_ms: int, to_ms: int) -> list[TenantActivity]:
        """The hourly rollup and the tenant events ``rollup.plan`` says, and the repeat dead-letter moves
        (rollup.py). One read transaction: the rollup rows and the events taken out of them agree."""
        hours, raw = rollup.plan(from_ms, to_ms)
        with self.reader() as c, _snapshot(c):
            rows = []
            if hours:  # counts added up in SQL; the sketches here, faster than json_each (QV-128)
                waits: dict = {}
                for t, w in c.execute("SELECT tenant, waits FROM tenant_rollup WHERE hour BETWEEN ? AND ?", hours):
                    into = waits.setdefault(t, {})
                    for k, n in json.loads(w).items():
                        into[k] = into.get(k, 0) + n
                rows = [(t, sent, firsts, moves, waits.get(t, {})) for t, sent, firsts, moves in c.execute(
                    """SELECT tenant, SUM(sent), SUM(first_deliveries), SUM(dead_letter_moves) FROM tenant_rollup
                       WHERE hour BETWEEN ? AND ? GROUP BY tenant""", hours)]
            events = [(t, kind, wait, n * sign) for a, b, sign in raw for t, kind, wait, n in c.execute(
                f"""SELECT tenant, kind, wait_ms, COUNT(*) FROM tenant_events WHERE at_ms BETWEEN ? AND ?
                    AND kind <> '{rollup.DEAD_LETTERED_AGAIN}' GROUP BY tenant, kind, wait_ms""", (a, b))]
            again = [r[0] for r in c.execute(
                """SELECT tenant FROM tenant_events INDEXED BY tenant_events_again
                   WHERE kind = 'dead_lettered_again' AND at_ms BETWEEN ? AND ? AND at_ms - wait_ms >= ?""",
                (from_ms, to_ms, from_ms))]
        return rollup.tenant_page(rows, events, again)

    def find_tenants(self, text: str, limit: int, *, from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                     queue: Optional[str] = None) -> list[str]:
        """Skips through the distinct tenants that start with the text (message_tenants_search), then one
        index lookup each for the newest span naming it in the range: the cost is the number of tenants
        matching, not of messages."""
        if not text:
            return []
        lo = _ascii_lower(text)
        hi = lo[:-1] + chr(ord(lo[-1]) + 1) if ord(lo[-1]) < 0x10FFFF else None
        where, p = "", []
        if from_ns is not None:
            where += " AND named_ns >= ?"
            p.append(from_ns)
        if to_ns is not None:
            where += " AND named_ns < ?"
            p.append(to_ns)
        if queue:
            where += " AND EXISTS (SELECT 1 FROM messages m, json_each(m.queues_json) WHERE m.mid = t.mid AND value = ?)"
            p.append(queue)
        found = []
        with self.reader() as c:
            key = (lo, "")
            while True:
                nxt = c.execute(
                    f"""SELECT tenant_lower, tenant FROM message_tenants INDEXED BY message_tenants_search
                        WHERE (tenant_lower, tenant) > (?, ?) {"AND tenant_lower < ?" if hi else ""}
                        ORDER BY tenant_lower, tenant LIMIT 1""", key + ((hi,) if hi else ())).fetchone()
                if nxt is None or not nxt[0].startswith(lo):
                    break
                key = (nxt[0], nxt[1])
                newest = c.execute(
                    f"""SELECT named_ns FROM message_tenants t INDEXED BY message_tenants_search
                        WHERE tenant_lower = ? AND tenant = ?{where} ORDER BY named_ns DESC LIMIT 1""",
                    key + tuple(p)).fetchone()
                if newest is not None:
                    found.append((nxt[0] != lo, -newest[0], nxt[1]))
        return [t for *_, t in sorted(found)[:limit]]

    def newest_messages(self, limit: int, queue: Optional[str] = None, tenant: Optional[str] = None, *,
                        from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                        after: Optional[tuple] = None) -> list[tuple[int, str]]:
        src, p = self._recent_src(queue, tenant)
        return [(r["last_ns"], r["mid"]) for r in self._newest_first(src, p, limit, from_ns, to_ns, after, rows=True)]

    def body_spans(self, message_ids: list[str]) -> list[sqlite3.Row]:
        """By spans_body, the partial index of the spans that point at a body: one short lookup per message."""
        out: list = []
        with self.reader() as c:
            for i in range(0, len(message_ids), 500):
                out += c.execute(
                    """SELECT s.row, s.kind, s.mid, s.queue, b.body,
                              json_extract(s.attributes, '$."trailbeam.body.format"') AS format
                       FROM spans s INDEXED BY spans_body JOIN bodies b ON b.id = s.body_id
                       WHERE s.mid IN (SELECT value FROM json_each(?)) AND s.body_id IS NOT NULL""",
                    (json.dumps(message_ids[i:i + 500]),)).fetchall()
        return out

    def file_sizes(self) -> Optional[dict]:
        if self.path == ":memory:":
            return None
        out = {}
        for name, suffix in (("main", ""), ("wal", "-wal")):
            try:
                out[name] = os.path.getsize(self.path + suffix)
            except FileNotFoundError:
                out[name] = 0
        return out

    def last_row(self) -> int:
        """The highest row ID stored, 0 if none: one step down the primary key."""
        with self.reader() as c:
            return c.execute("SELECT MAX(row) FROM spans").fetchone()[0] or 0

    def last_span_ns(self) -> Optional[int]:
        with self.reader() as c:
            r = c.execute("SELECT time_ns FROM spans ORDER BY row DESC LIMIT 1").fetchone()
        return None if r is None else r[0]

    def record_probes(self, probe_ids: list[str], received_ns: int, *, wait_s: Optional[float] = None) -> None:
        if not self.lock.acquire(timeout=-1 if wait_s is None else wait_s):
            raise WriterBusy(f"the writer was busy for {wait_s:g} s")
        try:
            c = self.conn
            c.execute("BEGIN IMMEDIATE")
            try:
                c.executemany("INSERT OR REPLACE INTO probes (id, received_ns) VALUES (?, ?)",
                              [(p, received_ns) for p in probe_ids])
                c.execute("DELETE FROM probes WHERE received_ns < ?", (received_ns - self.PROBE_KEEP_NS,))
                c.execute("COMMIT")
            except BaseException as e:
                if c.in_transaction:
                    c.execute("ROLLBACK")
                if _disk_full(e):
                    raise StoreFull(f"{self.path}: the disk is full ({e}); the probe was not stored") from e
                raise
        finally:
            self.lock.release()

    def probe(self, probe_id: str) -> Optional[int]:
        with self.reader() as c:
            r = c.execute("SELECT received_ns FROM probes WHERE id = ?", (probe_id,)).fetchone()
        return None if r is None else r[0]

    def counts(self) -> dict:
        """Exact counts (``/api/stats``). Each one reads the whole table: seconds at 10M spans."""
        with self.reader() as c:
            kinds = {k: n for k, n in c.execute("SELECT kind, COUNT(*) FROM spans GROUP BY kind")}
            unjoined = c.execute(
                f"SELECT COUNT(*) FROM spans WHERE kind IN {SETTLE_KINDS_SQL} AND receive_row IS NULL"
            ).fetchone()[0]
            messages = c.execute("SELECT COUNT(*) FROM messages").fetchone()[0]  # one summary per message
        return {"spans": kinds, "messages": messages, "unjoined_settles": unjoined}


Database = SqliteStore  # the name everything used before store.py


class _Export:
    """One insert call's export, queued for the writer (SqliteStore.insert)."""
    __slots__ = ("records", "result", "error", "done", "finished", "started", "ended")

    def __init__(self, records: list):
        self.records, self.result, self.error, self.done = records, None, None, False
        self.finished = threading.Event()  # set with done, after the group's COMMIT or ROLLBACK
        self.started = self.ended = 0.0  # perf_counter: when its group's write began, and ended


_INSERT_COLUMNS = RECORD_FIELDS + ["attributes", "mid", "mid_source", "receive_row", "body_dropped", "body_id", "seq"]
_INSERT_SQL = f"INSERT OR IGNORE INTO spans ({', '.join(_INSERT_COLUMNS)}) VALUES ({', '.join('?' * len(_INSERT_COLUMNS))})"

AUTO_VACUUM_INCREMENTAL = 2  # PRAGMA auto_vacuum
# every kind a row can have: SQS's and SNS's, and those only RabbitMQ has (otlp.AMQP_KINDS)
SPAN_KINDS = ("send", "receive", "delete", "change_visibility", "outcome", "purge", "publish", "put_event",
              "s3_upload") + AMQP_KINDS
# Rows that belong to no message, by design (purge, publish, cancel, a RabbitMQ span with no message ID) or until
# joined (a settle span): retention takes each by its own time and queue. Any kind can be one.
LOOSE_KINDS = SPAN_KINDS
def _prefetch_delete(c: sqlite3.Connection, mids: list, rows: list) -> None:
    """Read every page purge_step's delete of these messages and unjoined rows will change: the rows, an entry
    in each index of spans (the UNIQUE one too), the foreign-key lookup of their settle spans, and the summary
    rows (summary_table.prefetch). On a read connection, without the writer lock: the delete then finds them in
    the page cache. Without it the first steps of a pass at 1M spans held the lock for 3 to 4.5 s each, reading
    pages of week-old messages from disk, and exports waited behind them (QV-72 bench). Changes nothing."""
    cols = "SELECT row, trace_id, span_id, kind, time_ns, receipt_hmac, key_id, receive_row FROM spans"
    found = (c.execute(f"{cols} WHERE row IN ({_ROWS_OF_SQL})", (json.dumps(mids),)).fetchall()
             + c.execute(f"{cols} WHERE row IN (SELECT value FROM json_each(?))", (json.dumps(rows),)).fetchall())
    for r in found:
        c.execute("SELECT 1 FROM spans INDEXED BY spans_identity WHERE time_ns = ? AND trace_id = ? AND span_id = ?",
                  (r["time_ns"], r["trace_id"], r["span_id"])).fetchall()
        c.execute("SELECT 1 FROM spans INDEXED BY spans_kind_time WHERE kind = ? AND time_ns = ? AND row = ?",
                  (r["kind"], r["time_ns"], r["row"])).fetchall()
        if r["receipt_hmac"] is not None and r["kind"] == "receive":
            c.execute("SELECT 1 FROM spans INDEXED BY spans_receive_hash WHERE kind = 'receive' AND receipt_hmac = ? "
                      "AND key_id IS ? AND row = ?", (r["receipt_hmac"], r["key_id"], r["row"])).fetchall()
        elif r["receipt_hmac"] is not None and r["receive_row"] is None:
            c.execute(f"SELECT 1 FROM spans INDEXED BY spans_unjoined_hash WHERE kind IN {SETTLE_KINDS_SQL} "
                      "AND receive_row IS NULL AND receipt_hmac = ? AND key_id IS ? AND row = ?",
                      (r["receipt_hmac"], r["key_id"], r["row"])).fetchall()
        # the foreign key: deleting a row looks for settle spans that point at it
        c.execute("SELECT 1 FROM spans INDEXED BY spans_receive_row WHERE receive_row = ?", (r["row"],)).fetchall()
    summary_table.prefetch(c, mids)
    body_table.prefetch(c, mids)


PURGE_FIRST_WINDOW_NS = 60 * 10 ** 9  # the first window of a pass; later ones adapt (purge_step)
# The messages of a JSON list whose newest span is before the cutoff of every queue they have a span on, from
# their summaries (last_ns, queues_json): spans has no index on mid (schema 11).
_EXPIRED_SQL = """SELECT mid FROM messages WHERE mid IN (SELECT value FROM json_each(?))
                  AND last_ns < (SELECT MIN({cut}) FROM json_each(messages.queues_json))"""
# The span rows of the messages of a JSON list (their summaries' rows_json).
_ROWS_OF_SQL = """SELECT r.value FROM messages m, json_each(m.rows_json) r
                  WHERE m.mid IN (SELECT value FROM json_each(?))"""
_KEPT = -(2 ** 63)  # the cutoff of a queue kept forever, in SQL: no span ends before it


_STEP_ADD_SQL = """INSERT INTO step_rollup (hour, queue, service, kind, n) VALUES (?, ?, ?, ?, ?)
ON CONFLICT (hour, queue, service, kind) DO UPDATE SET n = n + excluded.n"""


def _take_steps(c: sqlite3.Connection, where: str, params: tuple) -> None:
    """Take the spans ``where`` names out of step_rollup, before they are deleted; a row that comes to 0 goes."""
    gone = c.execute(f"SELECT time_ns / {HOUR_NS}, queue, COALESCE(service_name, ''), kind, COUNT(*) FROM spans "
                     f"WHERE {where} AND kind IN ({', '.join(repr(k) for k in STEP_KINDS)}) GROUP BY 1, 2, 3, 4",
                     params).fetchall()
    c.executemany("UPDATE step_rollup SET n = n - ? WHERE hour = ? AND queue = ? AND service = ? AND kind = ?",
                  [(n, h, q, sv, k) for h, q, sv, k, n in gone])
    c.executemany("DELETE FROM step_rollup WHERE hour = ? AND queue = ? AND service = ? AND kind = ? AND n <= 0",
                  [(h, q, sv, k) for h, q, sv, k, _ in gone])


def _cutoff_sql(cutoffs: Cutoffs, column: str = "queue") -> tuple[str, tuple]:
    """A SQL expression for the cutoff of the queue in ``column`` (a row's ``queue``), and its parameters."""
    if not cutoffs.queues:
        return "?", (_KEPT if cutoffs.default is None else cutoffs.default,)
    params: list = []
    for q, c in cutoffs.queues.items():
        params += [q, _KEPT if c is None else c]
    params.append(_KEPT if cutoffs.default is None else cutoffs.default)
    return f"(CASE {column} {' '.join(['WHEN ? THEN ?'] * len(cutoffs.queues))} ELSE ? END)", tuple(params)


def _latest(cutoffs: Cutoffs) -> int:
    """The latest cutoff of any queue: no span after it has expired."""
    return max(_KEPT if c is None else c for c in (cutoffs.default, *cutoffs.queues.values()))


_ascii_lower = summary_table.ascii_lower
