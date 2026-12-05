"""The storage interface: what the server needs from wherever spans are kept.

The server reaches storage only through a ``Store``. Two backends implement it today: SQLite (db.py,
``SqliteStore``), the default, and Postgres (postgres.py, ``PostgresStore``), selected by
``TRAILBEAM_STORE_URL=postgres://…`` (``--store-url``). Every backend must pass the conformance suite in
``python/tests/conformance`` (the same answers, from the same spans, as SQLite); Postgres runs in it when
``TRAILBEAM_TEST_POSTGRES_URL`` is set.

What a Store does, and what stays out of it: a Store keeps span rows, joins settle spans to their receives,
keeps one summary per message (summary.summarize of its rows, rewritten whenever a span of it is stored,
joined or deleted), and answers the questions below with message IDs, rows and summaries. It doesn't build
timelines, list items, the Tenants page or Body tabs: queries.py, summary.py, timeline.py and bodies.py do
that in Python, so those rules exist once whatever the backend.

**Rows.** A row is a mapping from column name to value with every column of the SQLite ``spans`` table
(migrations.CREATE): the record fields of otlp.decode, ``attributes`` (the span's attributes as JSON text,
sorted keys, bodies removed per ``store_bodies``), and these, which the Store sets:

- ``row``: an integer ID, unique in the store, increasing in the order spans were stored. The timeline uses it
  to break ties between equal times, and settle spans point at their receive with it.
- ``mid``: the message the row belongs to: a message key (systems.py), which for an SQS message is its message
  ID. Send, receive and outcome spans: their own message ID. Settle spans (SETTLE_KINDS): the message ID of the receive with the same receipt-handle hash and key
  ID, whichever of the two arrived first (``mid_source = 'receipt_hash'``, ``receive_row`` = that receive's
  ``row``); until that receive arrives, the settle span's own message ID if it has one (``mid_source =
  'span'``), else NULL. If several receives share a hash, the latest at or before the settle span, else the
  earliest after it.
- ``body_dropped``: ``'not_opted_in'`` when the span carried a body for a queue not in ``store_bodies``.
- ``seq``: when the span reached this server (``next_seq``), set once when the row is first stored: an exporter's
  retry of the same span keeps the first copy's. NULL on rows stored before the column (SQLite schema 29, Postgres
  23). Triage counts the failures that arrived after a resolve or ignore by it (triage.py).

**Messages.** Only rows with a ``mid`` belong to a message. A message's time is its spans' ``time_ns``.

**RabbitMQ** (contract/span-contract-amqp.md, otlp.py). Its spans are rows like SQS's, keyed by message key; the
kinds only it has are ``return`` (a message of the row's ``mid``), ``reject`` and ``channel_closed`` (settle spans,
joined to their delivery by channel and delivery tag), and ``cancel`` (belongs to no message). A RabbitMQ span
without a message ID has no ``mid`` and joins nothing: retention takes it by its own time and queue, as it does an
unjoined settle span.

**Purges** (contract section 18, revision 3.3). A ``purge`` record (a ``PurgeQueue`` call) belongs to no message:
SQS does not say which messages it deleted. A Store keeps it with its queue and times (``purges``) and drops it by
its own time against its queue's cutoff, like an unjoined settle span; what it means for a message is purge.py.

**Publishes** (contract section 21, revision 3.4). A ``publish`` record (one message of an SNS ``Publish`` or
``PublishBatch``) belongs to no message either: one publish reaches each subscribed queue as a different SQS
message. Its ``message_id`` is the SNS message ID, its ``queue`` the topic name, and it never has a ``mid``. A Store
keeps it, finds it by its keys (``publishes``), finds the receives that carry those keys (``sns_receivers``), and
drops it by its own time against its topic name's cutoff, like a purge; what a join means is sns.py.

**PutEvents entries** (contract section 25, revision 3.6). A ``put_event`` record (one entry of an EventBridge
``PutEvents``, accepted or failed) is kept the same way: ``message_id`` the event ID (None for a failed entry),
``queue`` the event bus's name, no ``mid``. A Store finds accepted ones by event ID (``put_events``), finds the
receives whose body names those IDs (``eventbridge_receivers``), and drops them by their own time against the bus
name's cutoff; what a join means is eventbridge.py.

**S3 uploads** (contract section 27, revision 3.7). An ``s3_upload`` record (one ``PutObject``,
``CompleteMultipartUpload`` or ``CopyObject`` call, ok or failed) is kept the same way: ``queue`` the bucket,
``message_id`` the object key when the package recorded it (None for a failed call), no ``mid``. A Store finds them by
bucket, key and time (``s3_uploads``), finds the receives whose S3 notification names that bucket and key
(``s3_receivers``), and drops them by their own time against the bucket name's cutoff; what a join means is s3.py.
"""
from __future__ import annotations

import abc
import threading
import time
from typing import Any, Callable, Iterable, Mapping, NamedTuple, Optional

# Why a store without probes rejects them (contract section 17: the reason is "probe span not stored: " this).
NO_PROBES = "this store does not keep probes"

Row = Mapping[str, Any]
Summary = Mapping[str, Any]  # summary.summarize, as stored

# Spans about one delivery that join its receive (db.py): SQS's by receipt hash; RabbitMQ's reject and
# channel_closed (otlp.py) by channel and delivery tag, through the same columns.
_seq_lock = threading.Lock()
_seq_last = 0


def next_seq(now_ms: Optional[int] = None) -> int:
    """A span's arrival on this server, in seq units: milliseconds since the epoch on the server's clock, times 1000,
    plus a counter (as the hosted app's ingest). Increasing within one server process, so a resolve's watermark
    (triage.py ``sinceSeq``) is below every span stored after it; ``seq // 1000`` is still the arrival's ms, unless
    more than 1000 spans arrive in one millisecond, when it runs a little ahead until the clock passes it."""
    global _seq_last
    ms = time.time_ns() // 1_000_000 if now_ms is None else now_ms
    with _seq_lock:
        _seq_last = max(ms * 1000, _seq_last + 1)
        return _seq_last


SETTLE_KINDS = ("delete", "change_visibility", "reject", "channel_closed")
MAX_CANCELS = 1000  # Store.consumer_cancels: a message's window rarely holds more than a few
SETTLE_KINDS_SQL = "(" + ", ".join(f"'{k}'" for k in SETTLE_KINDS) + ")"  # kind IN SETTLE_KINDS_SQL

# Tenants (contract/tenants.md): a span's tenant is its trailbeam.tenant attribute when that is a non-empty
# string, cut to TENANT_MAX_CHARS, on send, receive and outcome spans only.
TENANT_ATTR = "trailbeam.tenant"
TENANT_KINDS = ("send", "receive", "outcome")
TENANT_MAX_CHARS = 256

DUPLICATE_REASONS = ("received_more_than_once", "succeeded_more_than_once")


class ExportAbandoned(Exception):
    """Store.insert stopped because the client that sent the export went away (``abandoned``): nothing stored."""


class StoreUnavailable(Exception):
    """The store can't be reached (its database is down, or no connection came in time): nothing was stored. The
    server answers 503 with Retry-After, so the exporter (or a load balancer, on another replica) tries again."""


class StoreFull(StoreUnavailable):
    """The store's disk is full: nothing was stored. The server answers 503 (``store_full``) with Retry-After, so the
    exporter sends the export again, and it is stored once space is freed. Not a 500, which exporters drop."""


class StoreTimeout(StoreUnavailable):
    """A statement of the export ran past the store's statement timeout (Postgres ``statement_timeout``: a lock
    pile-up, a very slow disk): the database is there but too slow, and nothing was stored. The server answers 503
    (``store_timeout``) with Retry-After, so the exporter sends the export again and it is stored if the slowness
    passes. Not a 500, which exporters drop (QV-300)."""


class WriterBusy(Exception):
    """``Store.insert`` gave up waiting to write within ``wait_s``; nothing was written (the server answers 503)."""


class StuckCandidate(NamedTuple):
    message_id: str
    first_ns: int        # first seen (Store.stuck_messages)
    on_sqs_clock: bool   # first_ns is SQS's SentTimestamp, not a send span's time


class TenantActivity(NamedTuple):
    tenant: Optional[str]
    sent: int            # sends
    dead_lettered: int   # messages moved to a dead-letter queue
    waits: Any           # first deliveries' times in queue, ms: a rollup.Sketch (its n is the first deliveries)


class Cutoffs(NamedTuple):
    """Retention cutoffs on span time (``time_ns``): a span that ended before its queue's cutoff has expired.
    ``None``: kept forever."""
    default: Optional[int]
    queues: Mapping[str, Optional[int]] = {}

    def of(self, queue: str) -> Optional[int]:
        return self.queues[queue] if queue in self.queues else self.default

    def keeps_everything(self) -> bool:
        return self.default is None and all(c is None for c in self.queues.values())


class PurgeStep(NamedTuple):
    deleted: int             # spans deleted
    examined: int            # messages and unjoined settle spans looked at
    resume: Optional[str]    # for the next step; None: the pass is complete
    write_ms: float = 0.0    # of which under the writer lock


class Store(abc.ABC):
    """Thread-safe: the server calls it from one thread per request, ingest and reads at once."""

    store_bodies: frozenset  # queues whose bodies are kept (``*``: every queue); empty: none
    # Set by the server: called as on_join("settle" | "receive", seconds) after each receipt-hash join at insert
    # (the /metrics join histogram). None: not measured.
    on_join: Optional[Callable[[str, float], None]] = None

    # Retention's granularity, in ns of span time (purge_step). 1: exact, a message expires as soon as its newest
    # span is older than the cutoff (SQLite). G > 1: the store drops whole time buckets ``[k*G, (k+1)*G)``, and a
    # message expires once the bucket of its newest span has ended before the cutoff, at ``(t // G + 1) * G``: with
    # daily buckets a 7-day retention keeps a message 7 to 8 days. Never shorter than the retention asked for.
    retention_granularity_ns: int = 1

    # ---- writes ------------------------------------------------------------------------------

    # True: insert takes ``abandoned``, a function saying whether the client that sent the export has gone, and
    # stops the work in the database when it has, raising ExportAbandoned (the server passes it then).
    cancels_abandoned_exports: bool = False

    @abc.abstractmethod
    def insert(self, records: Iterable[dict], *, wait_s: Optional[float] = None,
               timings: Optional[dict] = None) -> tuple[int, int]:
        """Store records (otlp.decode) atomically and join them (module docstring). A span already stored,
        resent as it was, is skipped: that is an exporter retry, end time included. What else counts as the same
        span is the store's (SQLite: same trace ID, span ID and end time; Postgres: same trace and span ID in
        the same day bucket). Returns (inserted, duplicates).

        Backpressure (backpressure.py): ``wait_s`` bounds how long to wait before the write starts (SQLite: the
        writer lock; Postgres: a pooled ingest connection); past it raise ``WriterBusy`` with nothing written
        (the server answers 503 writer_behind). A store whose database can't be reached raises
        ``StoreUnavailable`` instead, also with nothing written (503 store_unreachable); one whose disk is full
        raises ``StoreFull`` (503 store_full). Never return before the
        records are durable as far as the backend promises: the server answers 200 on return. ``timings``, if
        given, gets ``wait_s`` (time waited) and ``write_s`` (the write itself) in seconds. Each receipt-hash
        join of an inserted receive or settle span is reported to ``on_join`` (a store that joins a whole
        export at once reports each span's share). A store with ``cancels_abandoned_exports`` also takes
        ``abandoned``."""

    @abc.abstractmethod
    def purge_step(self, cutoffs: "Cutoffs", resume: Optional[str] = None, limit: int = 100) -> "PurgeStep":
        """Retention: one step of a pass that deletes expired spans. A pass is the steps from ``resume=None``,
        each given the previous step's ``resume``, until one returns ``resume=None``. A step looks at about
        ``limit`` messages and deletes the expired ones in one short write, so ingest and pages never wait long
        behind it; between steps the caller pauses.

        Expired, a message: its newest span ended before the cutoff of every queue it has a span on (with
        ``retention_granularity_ns`` G > 1: the end of that span's bucket, ``(time_ns // G + 1) * G``, is at or
        before it). So the
        longest retention among its queues wins, and one queue kept forever keeps the message. A message is
        deleted whole or not at all: no timeline is cut in half, and no settle span loses its receive. A settle
        span that belongs to no message (no ``mid``): its own ``time_ns`` against its own queue's cutoff, the same way.

        Spans that change a message between steps are taken into account: a step deletes a message only if it
        is still expired in the write. ``resume`` is opaque to the caller."""

    #: True: ``maintain`` does work, so the purge runs its passes even when every queue is kept forever.
    maintains = False

    def maintain(self) -> None:
        """Housekeeping retention's pass does first, whether or not anything can expire (so also when every
        queue is kept forever). Raises on failure; the pass logs it and goes on. Default: nothing."""

    def reclaim_space(self, max_pages: int) -> int:
        """Give up to ``max_pages`` of the space deleted spans left back to the file system. Returns the pages
        given back; 0 when there are none, or the backend reclaims space by itself."""
        return 0

    # ---- one message -------------------------------------------------------------------------

    @abc.abstractmethod
    def message_rows(self, message_id: str) -> list[Row]:
        """Every row whose ``mid`` is the message ID, by (time_ns, row)."""

    def messages_rows(self, message_ids: list[str]) -> dict:
        """``message_rows`` of each message ID, as message ID -> rows (only those with rows). A backend where one
        read per message costs a round trip reads them in batches."""
        out = {}
        for mid in message_ids:
            rows = self.message_rows(mid)
            if rows:
                out[mid] = rows
        return out

    # ---- lists of messages: IDs, at most ``limit`` --------------------------------------------
    # Each reads the per-message summaries (summary.py), which the Store keeps up to date as spans arrive.
    # ``queue``: only messages with a span on that queue. "By newest span, latest first": the message's
    # highest time_ns (its summary's ``last_ns``), descending; ties by message ID, ascending.
    # ``from_ns``/``to_ns``: only messages whose newest span is in [from_ns, to_ns), each bound optional.
    # ``after``: the (last_ns, message ID) of the last message of the previous page: only messages after it in
    # the list's order (keyset pagination: a page costs the same however deep it is).
    # ``version``: only messages received by a consumer whose resource set this service.version (the third item
    # of each of the summary's ``consumers``, QV-362). Read off each candidate summary: not indexed.

    @abc.abstractmethod
    def recent_messages(self, limit: int, queue: Optional[str] = None, tenant: Optional[str] = None, *,
                        from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                        after: Optional[tuple] = None, version: Optional[str] = None) -> list[str]:
        """By newest span, latest first. ``tenant``: only messages with a span naming it (cut to
        TENANT_MAX_CHARS)."""

    @abc.abstractmethod
    def duplicate_messages(self, limit: int, queue: Optional[str] = None, reason: Optional[str] = None, *,
                           from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                           after: Optional[tuple] = None, version: Optional[str] = None) -> list[str]:
        """Messages with more than one receive (``received_more_than_once``) or more than one success
        (``succeeded_more_than_once``), either if ``reason`` is None; by newest span, latest first. A success
        is a delivery with an accepted delete (``result = 'ok'``, counted once per ``receive_row``) or a
        distinct ``faas_invocation_id`` with a ``success`` outcome."""

    @abc.abstractmethod
    def stuck_messages(self, cutoff_ns: int, limit: int, queue: Optional[str] = None, *,
                       from_ns: Optional[int] = None, after: Optional[tuple] = None,
                       version: Optional[str] = None, keys: Optional[Iterable[str]] = None) -> list[StuckCandidate]:
        """Messages first seen before ``cutoff_ns`` (and at or after ``from_ns``) with no final delete, oldest
        first. ``after``: the (first_ns, message ID) of the previous page's last message. ``keys``: only messages
        whose summary's ``current_key`` (the queue key they are on now) is one of these, so a queue of the same
        name in another account or region is left out by the store, not after it is read (QV-758).

        First seen: the earliest send span's time, else the earliest receive's SentTimestamp (``sent_ts_ms``,
        on SQS's clock: ``on_sqs_clock``), else the earliest send or receive time. Messages with neither a send
        nor a receive are not listed. Ties: by message ID. Final:
        an accepted delete whose ``receive_row`` is the message's latest receive (by time_ns, then row), or a
        ``success`` outcome with that receive's ``faas_invocation_id``.

        Purged messages are not listed (purge.py): those with a purge record of ``result = 'ok'`` on the queue of
        their summary's ``current_key`` (by queue key, purge.keyed: not another account's or region's queue of that
        name) whose ``start_ns`` is after the summary's ``last_ns`` (purge.stuck_starts). Possibly purged ones are."""

    def purges(self, queues) -> list[Row]:
        """The purge records (contract section 18) stored for queues of these names (None: every purge), every
        column of purge.COLUMNS, by (time_ns, row); ``row`` is unique among purges. By name: purge.keyed tells
        which queue of a name each is of. Few: one per PurgeQueue call. Not abstract, so a store
        written before revision 3.3 still loads: by default, none."""
        return []

    def consumer_cancels(self, queues, from_ns: int, to_ns: int) -> list[Row]:
        """The RabbitMQ consumer cancels (kind ``cancel``, contract/span-contract-amqp.md A4.5) stored for these
        queues with from_ns <= time_ns <= to_ns: ``row``, ``time_ns``, ``queue``, ``queue_url`` and ``attributes``,
        by (time_ns, row), at most MAX_CANCELS. A cancel belongs to no message; the timeline reads it to tell a
        broker cancel as the cause of a redelivery (rabbitmq.cause_of). Not abstract: by default none, and the
        cause is then shown as not observed."""
        return []

    def publishes(self, keys) -> list[Row]:
        """The publish records (contract section 21) with one of these keys (sns.Keys): an envelope key
        ``(topic_arn, sns_message_id)`` equal to their ``(aws.sns.topic.arn, message_id)``, or a publish ID equal
        to their ``trailbeam.sns.publish_id``. Every column of sns.COLUMNS, by (time_ns, row), at most
        sns.MAX_PUBLISHES; ``row`` is unique among publishes. Not abstract, so a store written before revision 3.4
        still loads: by default, none."""
        return []

    def sns_receivers(self, keys) -> list[Row]:
        """The receives that carry one of these keys (sns.Keys) as ``trailbeam.sns.topic_arn`` and
        ``trailbeam.sns.message_id``, or as ``trailbeam.sns.publish_id``: one mapping per receive with ``mid``,
        ``queue``, ``time_ns``, ``row`` and ``by`` (sns.BY_ENVELOPE when its envelope key is one of ``keys``, else
        sns.BY_PUBLISH_ID), by (time_ns, row), at most sns.MAX_REACHED. ``row`` identifies the receive within this
        answer. By default, none."""
        return []

    def put_events(self, event_ids) -> list[Row]:
        """The accepted put_event records (contract section 25) whose event ID is one of ``event_ids``. Every column
        of eventbridge.COLUMNS, by (time_ns, row), at most eventbridge.MAX_ENTRIES; ``row`` is unique among them.
        Not abstract, so a store written before revision 3.6 still loads: by default, none."""
        return []

    def eventbridge_receivers(self, event_ids) -> list[Row]:
        """The receives whose ``trailbeam.eventbridge.event_id`` is one of ``event_ids``: one mapping per receive with
        ``mid``, ``queue``, ``time_ns`` and ``row`` (unique within this answer), by (time_ns, row), at most
        eventbridge.MAX_REACHED. By default, none."""
        return []

    def s3_uploads(self, bucket: str, object_key: str, from_ns: int, to_ns: int) -> list[Row]:
        """The s3_upload records (contract section 27) of ``bucket`` with ``message_id`` = ``object_key`` and a
        ``time_ns`` from ``from_ns`` to ``to_ns``, ok ones only. Every column of s3.COLUMNS, by (time_ns, row), at
        most s3.MAX_UPLOADS; ``row`` is unique among them. Not abstract, so a store written before revision 3.7
        still loads: by default, none."""
        return []

    def s3_receivers(self, bucket: str, object_key: str, from_ms: int, to_ms: int) -> list[Row]:
        """The receives whose S3 notification (s3.notification) names ``bucket`` and ``object_key`` (URL-decoded),
        with an event time from ``from_ms`` to ``to_ms``: one mapping per receive with ``mid``, ``queue``,
        ``time_ns``, ``row`` (unique within this answer), ``event_time_ms``, ``operation``, ``etag`` and ``version_id``
        (the event's, or None), by (time_ns, row), at most s3.MAX_REACHED. By default, none."""
        return []

    def sent_messages(self, message_ids) -> set:
        """Those of these messages that have a send span. By default from message_rows, one message at a time."""
        return {m for m in set(message_ids) if any(r["kind"] == "send" for r in self.message_rows(m))}

    @abc.abstractmethod
    def summaries(self, message_ids: list[str]) -> list[Summary]:
        """The summaries (summary.summarize: every field in summary.FIELDS) of these messages, in the order
        given; a message with no spans is left out."""

    @abc.abstractmethod
    def queue_messages(self, queue: str) -> set[str]:
        """Every message with a span on the queue."""

    # ---- steps (/api/events, events.py) --------------------------------------------------------
    # A step is a stored span of one of events.KINDS (no purge). ``kinds``: only these (None: every one);
    # ``queue``: only spans on it; ``service``: only spans whose service.name it is.

    @abc.abstractmethod
    def step_rows(self, from_ns: int, to_ns: int, limit: int, *, queue: Optional[str] = None,
                  service: Optional[str] = None, kinds: Optional[tuple] = None,
                  after: Optional[tuple] = None) -> list[Row]:
        """Steps with from_ns <= time_ns < to_ns, newest first by (time_ns, trace_id, span_id) descending, trace
        and span IDs compared byte by byte; ``after``: only those before this (time_ns, trace_id, span_id) in that
        order. At most ``limit``; each with the columns events.step reads, and ``queue_url``."""

    @abc.abstractmethod
    def trace_messages(self, trace_id: str, from_ns: int, to_ns: int, limit: int) -> list[tuple[str, int]]:
        """The messages with a span of the trace ``trace_id`` (lowercase hex, as spans store it) ending in
        [from_ns, to_ns), as (message ID, the newest such span's time_ns): newest first, then by message ID, at
        most ``limit``. Search by trace ID (QV-815). There is no index on trace_id: it reads the window's range of
        spans_identity, which holds trace_id, so the cost is the window's spans, not all history."""

    def service_activity(self, from_ns: int, to_ns: int) -> list[tuple]:
        """The services with a span ending in [from_ns, to_ns), as (service.name, '' for none; spans; the newest
        span's time_ns; that span's service.version, None if it had none), any order: the Services page (QV-816).
        It reads the window's range of spans_identity, so the cost is the window's spans. A store without it
        raises NotImplementedError, and the API answers 501."""
        raise NotImplementedError("the services list is not available on this store yet")

    @abc.abstractmethod
    def step_counts(self, from_ns: int, to_ns: int, bucket_ns: int, *, queue: Optional[str] = None,
                    service: Optional[str] = None, kinds: Optional[tuple] = None) -> list[tuple]:
        """The same steps added up: (time_ns // bucket_ns, kind, steps) for each pair with any; any order."""

    # ---- aggregates --------------------------------------------------------------------------

    @abc.abstractmethod
    def tenant_activity(self, from_ms: int, to_ms: int) -> list[TenantActivity]:
        """What the Tenants page counts in [from_ms, to_ms], both included: per message tenant (None for messages
        with none), the summaries' tenant_events in the range added up. Tenants with nothing in the range are
        left out; any order."""

    def queue_keys(self) -> list[str]:
        """Every queue key (queues.key) a stored message has queue events on, sorted (QV-363; SQLite and Postgres).
        A store without the queue page raises NotImplementedError, and the API answers 501."""
        raise NotImplementedError("per-queue series are not available on this store yet")

    def queue_flows(self, from_ms: int, to_ms: int, now_ms: Optional[int] = None) -> tuple:
        """What queues.flows takes for [from_ms, to_ms], both included: (every queue key, {key: its latest event's
        at_ms}, the queue events in the range added up per (key, kind, service, lambda, peer) as (..., n, vn, vsum),
        every (dead-letter queue key, source key) pair ever seen)."""
        raise NotImplementedError("flows are not available on this store yet")

    def queue_events(self, keys: list[str], from_ms: int, to_ms: int) -> list[tuple]:
        """(at_ms, kind, value, service, version, peer, mid) of the queue events (queues.py) of the queues ``keys`` in
        [from_ms, to_ms], both included, any order."""
        raise NotImplementedError("per-queue series are not available on this store yet")

    def place_entries(self, from_ms: int, to_ms: int, name: Optional[str] = None) -> list[tuple]:
        """The entries that belong to no message (QV-924), in [from_ms, to_ms], both included, any order, as
        (at_ms, kind, where, service, version, code): every SNS publish (kind ``publish``, ``where`` its topic ARN, no
        code) and every Kinesis put that failed (kind ``put_failed``, ``where`` the stream's place, ``kinesis://stream/
        <name>``, ``code`` its error code). A publish has no ``version`` (Postgres keeps none for it). ``name``: only
        the topic's or stream's of that name. Read from the spans by
        time: a store keeps no rollup of them (queues.py, "Entries with no message")."""
        raise NotImplementedError("topics and streams are not available on this store yet")

    def place_entry_counts(self, from_ms: int, to_ms: int, since_ms: Optional[int] = None) -> list[tuple]:
        """place_entries in [from_ms, to_ms] added up in the store, for /api/flows (QV-924): (kind, where, service,
        code, n, n since ``since_ms``, the latest at_ms), one row per (kind, where, service, code), any order. ``since_ms``
        None counts none since. The rows of the range are not read into the server, only their sums."""
        raise NotImplementedError("topics and streams are not available on this store yet")

    def publish_count(self, from_ms: int, to_ms: int) -> int:
        """How many SNS publishes ended in [from_ms, to_ms] (the Tenants page's ``entries.published``): a count of
        the time index, no row read."""
        raise NotImplementedError("topics and streams are not available on this store yet")

    def topic_peers(self, from_ms: int, to_ms: int) -> list[str]:
        """The topic keys (queues.topic_key) that queues' ``arrived`` events name as their peer in the hours that
        [from_ms, to_ms] touches, from queue_rollup, sorted: the topics an SNS-to-SQS subscription fed, which have no
        queue events of their own. Lets a topic's name find it (QV-924)."""
        raise NotImplementedError("topics and streams are not available on this store yet")

    @abc.abstractmethod
    def find_tenants(self, text: str, limit: int, *, from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                     queue: Optional[str] = None) -> list[str]:
        """Tenants whose name starts with ``text``, ignoring ASCII case only: an exact (ASCII case-insensitive)
        match first, then by the newest span naming each, latest first, then name. Empty text: none.
        ``from_ns``/``to_ns``: only tenants a message names whose newest span naming them is in [from_ns,
        to_ns); ``queue``: only messages with a span on that queue."""

    @abc.abstractmethod
    def counts(self) -> dict:
        """Exact: ``{"spans": {kind: n}, "messages": n, "unjoined_settles": n}``, kinds with no spans left out.
        Unjoined: settle spans with no ``receive_row``."""

    def file_sizes(self) -> Optional[dict]:
        """Bytes on local disk by file (SQLite: ``main``, ``wal``) for /metrics; None when the data isn't in
        local files (``:memory:``, a server-side database)."""
        return None

    @abc.abstractmethod
    def last_row(self) -> int:
        """The highest ``row`` stored, 0 if none. Cheap at any size (the health check)."""

    def last_span_ns(self) -> Optional[int]:
        """The time (``time_ns``, its end) of the span stored last, None if none: what ``/api/health`` reports as
        the newest span, for trailbeam doctor. Cheap at any size. Not abstract, so a store written before it still
        loads: by default, None (not known)."""
        return None

    # ---- probes (trailbeam doctor, contract section 17) ---------------------------------------

    # How long a probe is kept at least: record_probes deletes older ones when it writes. Probes are not spans: no page, count, rollup or
    # retention pass reads them.
    PROBE_KEEP_NS = 86_400 * 10 ** 9

    def record_probes(self, probe_ids: list[str], received_ns: int, *, wait_s: Optional[float] = None) -> None:
        """Store the probes of one export (at most otlp.MAX_PROBES_PER_EXPORT) with the time this server stored
        them, replacing ones of the same ID, and delete probes older than ``PROBE_KEEP_NS``. One write transaction, on the same writer exports use (``wait_s``, WriterBusy
        and StoreUnavailable as in insert), so a probe stored says that exports can be. A store that does not keep
        probes raises NotImplementedError (the default): the server then rejects the probe span, saying so."""
        raise NotImplementedError(NO_PROBES)

    def probe(self, probe_id: str) -> Optional[int]:
        """When the probe was stored (``received_ns``), None if it is not."""
        return None

    def ping(self, timeout_s: float = 2.0) -> None:
        """Raise StoreUnavailable unless the store answers within about ``timeout_s`` (the readiness check,
        ``/api/ready``). A local file is always there: by default, nothing to check."""

    # ---- bodies ------------------------------------------------------------------------------

    @abc.abstractmethod
    def newest_messages(self, limit: int, queue: Optional[str] = None, tenant: Optional[str] = None, *,
                        from_ns: Optional[int] = None, to_ns: Optional[int] = None,
                        after: Optional[tuple] = None) -> list[tuple[int, str]]:
        """(last_ns, mid) of up to ``limit`` messages, as recent_messages orders and filters them (``tenant``
        included): the walk body search reads bodies along (bodies.search)."""

    @abc.abstractmethod
    def body_spans(self, message_ids: list[str]) -> list[Row]:
        """The send and receive rows of these messages that carry a stored body, with the columns row, kind,
        mid, queue, ``body`` (the text) and ``format`` (trailbeam.body.format, or None). Any order. Indexed:
        the cost is the messages asked for, not the bodies stored."""

    # ---- lifecycle ---------------------------------------------------------------------------

    @abc.abstractmethod
    def close(self) -> None:
        ...
