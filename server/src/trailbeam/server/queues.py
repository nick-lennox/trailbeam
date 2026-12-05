"""Per-queue events, the queue key and the queue page's series (QV-363; the page is QV-360's design), the same for
every store.

**The queue key.** A queue is told apart by its account, region and name, as its ARN is, so two queues called
``orders`` in different accounts or regions are two queues: ``<account>/<region>/<name>`` when the span's
``aws.sqs.queue.url`` names an account, else the URL, else the name. This is the hosted app's ``queueKey``
(trailbeam-app ``lib/app/queue-url.ts``), so both products key a queue the same way.

**Queue events.** ``events(rows)`` turns one message's spans into what it adds to each queue's page, as
``(at_ms, kind, queue_key, service, lambda, value, peer, version)`` (``version``: the span's ``service.version``,
QV-362, or None); ``summary.summarize`` keeps them as ``queue_events``
and a store indexes them by (queue key, time), so a queue's range is one index range scan, and adds them up per
hour in ``queue_rollup`` for the flows (below), those of the kinds they count (``FLOW_KINDS``). The kinds:

- ``send``: a send span, except those SQS deduplicated (timeline.deduplicated_sends), at its time; ``value`` its
  ``messaging.message.body.size``, when it has one.
- ``receive``: a receive span, ``value`` its receive count (2 or more: a re-receive).
- ``wait``: the message's first receive (receive count 1) when a send of it was recorded, ``value`` the time in
  queue from the earliest send to that receive, at the receive's time. ``no_send``: a first receive with no
  recorded send. The page's p95 time in queue reads ``wait`` only and reports ``no_send`` as a count. (The hosted
  explorer falls back to SQS's SentTimestamp there; the page does not, because that clock is SQS's, not the
  sender's.)
- ``delete`` / ``delete_failed``: an accepted / failed delete, ``value`` the time in handler (below), NULL when
  the receive whose handle it used was not recorded.
- ``lambda_ok`` / ``failed``: a Lambda outcome span, ``success`` / any failed value, ``value`` the time in handler.
- ``visibility``: a change_visibility span (for the flow counts).
- ``dlq_seen``: SQS moved the message to a dead-letter queue, as a receive from it reported
  (``DeadLetterQueueSourceArn``, contract 9b), once per (source, DLQ) at the earliest receive reporting it. It
  belongs to the *source* queue, keyed from the ARN.
- ``at_max``: the message is unfinished (no accepted delete of its latest receive, no Lambda success for it) and
  no move was seen: its latest receive on its source queue, ``value`` that receive count. With the queue's
  configured maxReceiveCount, ``value >= maxReceiveCount`` is a move SQS will have made that no DLQ receive has
  shown yet (timeline's ``not_seen_on_dlq_yet``), so it is ``dlq_inferred``.
- ``dlq_receive``: a receive that reported a ``DeadLetterQueueSourceArn`` naming another queue, every one, keyed by
  the queue it was received from (the dead-letter queue), ``peer`` the source queue's key (``place_key`` of the
  ARN). The flows link a queue to its dead-letter queue by these, as the hosted app's do.

Only ``dlq_receive`` has a ``peer``; it is None on the others.

**RabbitMQ** (contract/span-contract-amqp.md A6 to A8; QV-307). A publish goes to an exchange, not a queue, so its
``send`` is counted on each queue the message was delivered on straight from that exchange (not from a dead-letter
queue), a lower bound as the timeline's routed step is; on the exchange when no delivery was seen. ``dlq_seen`` and
``dlq_receive`` come from the ``x-death`` header (rabbitmq.dlq_source) instead of ``DeadLetterQueueSourceArn``,
the source queue keyed as a delivery on it was (by its URL). A requeue (``basic.nack`` or ``basic.reject`` with requeue) is not a visibility
change, so it adds no ``visibility``. No ``at_max`` is written: x-delivery-limit is checked against
``x-delivery-count``, which ``series``' maxReceiveCount rule does not fit, and the message's own timeline says when
the limit has passed.

**Time in handler** is from the end of the receive to the start of the delete (the time between the two calls,
an approximation), and for a Lambda from the end of the receive to the outcome (a zero-length span, at the moment
the wrapper decided). It is the hosted app's processing time (``live-events.ts``, ``overview.ts queueP95``): every
delete with a recorded receive, accepted or not, and every Lambda outcome, success or failure, at the end time.

**Flows** (``flows``; the overview, ``GET /api/flows``) are the hosted app's ``listFlows`` (trailbeam-app
``lib/app/flows.ts``), in its shape, from the hourly ``queue_rollup``: per queue, the services that sent to it and
received from it, the counts of sends, receives, deletes (accepted or not) and visibility changes, the average body
size of the sends that reported one, and its dead-letter queue, when a receive from another queue ever named it as
the source. SQS-deduplicated FIFO sends are not counted, because they were not enqueued; the app leaves them out
too from QV-405 (trailbeam-app PR #92).

**Steps.** The page uses one step for every chart: at least 60 s and one of 1, 5, 15 or 30 min, 1, 3 or 6 h
(``STEPS_S``), so buckets line up with the CloudWatch period it asks for. ``default_step`` is the page's rule,
``max(60 s, nice(range / 120))``. Buckets start at multiples of the step since the epoch, as CloudWatch's do.
"""
from __future__ import annotations

import functools
import json
import math
import re
from typing import Iterable, NamedTuple, Optional
from urllib.parse import quote, unquote, urlsplit

from . import kinesis, rabbitmq, sns

SEND, RECEIVE, WAIT, NO_SEND = "send", "receive", "wait", "no_send"
DELETE, DELETE_FAILED, LAMBDA_OK, FAILED, VISIBILITY = "delete", "delete_failed", "lambda_ok", "failed", "visibility"
DLQ_SEEN, AT_MAX, DLQ_RECEIVE = "dlq_seen", "at_max", "dlq_receive"
# Topics and streams (QV-924; module docstring "Kinds")
ARRIVED, DROPPED, RETRY, BLOCKING, UNREAD = "arrived", "dropped", "retry", "blocking", "unread"
WILL_RETRY = "will_retry"
UNFINISHED = "unfinished"  # an SNS delivery to Lambda whose latest attempt failed (QV-925)
KINDS = (SEND, RECEIVE, WAIT, NO_SEND, DELETE, DELETE_FAILED, LAMBDA_OK, FAILED, VISIBILITY, DLQ_SEEN, AT_MAX,
         DLQ_RECEIVE, ARRIVED, DROPPED, RETRY, BLOCKING, UNREAD, WILL_RETRY, UNFINISHED)
HANDLER_KINDS = (DELETE, DELETE_FAILED, LAMBDA_OK, FAILED)  # p95 time in handler
# what the flows count: queue_rollup's. WAIT, NO_SEND, LAMBDA_OK and FAILED and the kinds from ARRIVED on are counted
# from schema 37 (Postgres 31), which built the rollup again with them (QV-924).
FLOW_KINDS = (SEND, RECEIVE, DELETE, DELETE_FAILED, VISIBILITY, DLQ_RECEIVE, WAIT, NO_SEND, LAMBDA_OK, FAILED, ARRIVED,
              DROPPED, RETRY, BLOCKING, UNREAD, WILL_RETRY, UNFINISHED)
_FLOW_SQL = ", ".join(f"'{k}'" for k in FLOW_KINDS)
FLOW_KINDS_SQL = f"kind IN ({_FLOW_SQL})"

STEPS_S = (60, 300, 900, 1800, 3600, 10800, 21600)
MAX_BUCKETS = 2000  # 400 days at 6 h is 1,600

_NS_PER_MS = 1_000_000
_REGION = re.compile(r"(?:^|\.)((?:[a-z]{2}(?:-gov|-iso[a-z]?)?)-[a-z]+-\d+)(?=\.|$)")
_ACCOUNT = re.compile(r"^\d{12}$")
_ARN = re.compile(r"^arn:[^:]+:sqs:([^:]*):([^:]*):(.+)$")


QUEUE, TOPIC, STREAM = "queue", "topic", "stream"
PLACE_KINDS = (QUEUE, TOPIC, STREAM)
TOPIC_PREFIX = "sns://topic/"
_TOPIC_ARN = re.compile(r"^arn:[^:]+:sns:([^:]*):([^:]*):([^:]+)$")


class Place(NamedTuple):
    name: str
    account: Optional[str]
    region: Optional[str]
    kind: str = QUEUE


def kind_of(k: str) -> str:
    """The kind of place a stored key is (QV-922 design 12.3): ``sns://topic/`` a topic, ``kinesis://stream/`` a
    stream, anything else a queue (SQS, RabbitMQ). The UI's twin (trailbeam-app, @trailbeam/ui) keeps this rule."""
    if k.startswith(TOPIC_PREFIX):
        return TOPIC
    if k.startswith(kinesis.PLACE_PREFIX):
        return STREAM
    return QUEUE


def topic_key(arn: Optional[str]) -> Optional[str]:
    """``sns://topic/<account>/<region>/<name>`` of a topic ARN (QV-922 design decision 3), so a topic is never
    keyed as the SQS queue of the same name; None for no ARN."""
    m = _TOPIC_ARN.match(arn or "")
    return f"{TOPIC_PREFIX}{m.group(2)}/{m.group(1)}/{m.group(3)}" if m else None


def parse_url(url: Optional[str]) -> Optional[Place]:
    """https://sqs.<region>.amazonaws.com/<account>/<name> and its older, VPC endpoint, China and emulator forms."""
    if not url:
        return None
    try:
        u = urlsplit(url)
    except ValueError:
        return None
    if not u.scheme or not u.netloc:
        return None
    parts = [p for p in u.path.split("/") if p]
    if not parts:
        return None
    before = parts[-2] if len(parts) > 1 else None
    host = (u.hostname or "").lower()
    m = _REGION.search(host)
    region = m.group(1) if m else ("us-east-1" if host == "queue.amazonaws.com" else None)
    return Place(unquote(parts[-1]), before if before and _ACCOUNT.match(before) else None, region)


def parse_arn(arn: Optional[str]) -> Optional[Place]:
    """arn:aws:sqs:<region>:<account>:<name>."""
    m = _ARN.match(arn or "")
    return Place(m.group(3), m.group(2) or None, m.group(1) or None) if m else None


@functools.lru_cache(maxsize=4096)
def key(name: str, url: Optional[str]) -> str:
    """The key a queue is stored and grouped under (queue-url.ts ``queueKey``). Cached: every event of a span
    asks it, and a store has few queues."""
    p = parse_url(url)
    if p is not None and p.account:
        return f"{p.account}/{p.region or ''}/{name}"
    return url or name


def place_key(p: Place) -> str:
    return f"{p.account}/{p.region or ''}/{p.name}" if p.account else p.name


def place_of_key(k: str) -> Place:
    """The name, account, region and kind a key says: a topic or stream key, an account key, a URL or a bare name."""
    if k.startswith(TOPIC_PREFIX):
        account, region, name = (k[len(TOPIC_PREFIX):].split("/", 2) + ["", ""])[:3]
        return Place(name, account or None, region or None, TOPIC)
    if k.startswith(kinesis.PLACE_PREFIX):
        return Place(k[len(kinesis.PLACE_PREFIX):], None, None, STREAM)
    parts = k.split("/")
    if len(parts) >= 3 and _ACCOUNT.match(parts[0]) and "://" not in k:
        return Place("/".join(parts[2:]), parts[0], parts[1] or None)
    p = parse_url(k)
    return p if p is not None else Place(k, None, None)


def _fits(a: Place, b: Place) -> bool:
    """Two places can be one queue: the same kind and name, and account and region the same where both say one. A
    topic or stream never fits a queue of its name (QV-922 design decision 3)."""
    return (a.name == b.name and a.kind == b.kind and (a.account is None or b.account is None or a.account == b.account)
            and (a.region is None or b.region is None or a.region == b.region))


def resolve(asked: str, keys: Iterable[str], kind: Optional[str] = QUEUE) -> tuple:
    """The stored keys that are the queue ``asked`` (a key, or a name), its own key first, and its place.

    A queue's spans don't all say as much about where it is: spans without a URL are keyed by the name, a local
    emulator's URL names no region, and a dead-letter move names its source queue by ARN, which always has both.
    A key that says less (``orders``, ``000000000000//orders``) belongs to the one key that says more and fits it
    (``_top``), when there is one: as the hosted app's flows give spans without a URL to the one queue of that
    name. A queue with no stored key is itself, with no events. ValueError: a name more than one queue has.
    ``kind``: the kind of place asked for (a key of another kind is not one, nor is a name only another kind has);
    None for any kind."""
    places = {k: p for k in keys if (p := place_of_key(k)).kind == kind or kind is None}
    if asked not in places:
        named = [k for k, p in places.items() if p.name == asked]
        tops = sorted({_top(k, places) or k for k in named})
        if not tops:
            return [asked], place_of_key(asked)
        if len(tops) > 1:
            raise ValueError(f"more than one queue is called {asked}: ask by key, one of " + ", ".join(tops))
        asked = tops[0]
    own = _top(asked, places) or asked
    return [own] + sorted(k for k in places if k != own and _top(k, places) == own), places[own]


def _more(a: Place, b: Place) -> int:
    """How much more ``a`` says about where the queue is than ``b`` (account, region)."""
    return (a.account is not None) + (a.region is not None) - (b.account is not None) - (b.region is not None)


def _top(k: str, places: dict) -> Optional[str]:
    """The one key that fits ``k``, says more than it, and has no key above it in turn; None if none or several."""
    up = [o for o, p in places.items() if o != k and _fits(places[k], p) and _more(p, places[k]) > 0]
    top = [o for o in up if not any(_fits(places[o], places[x]) and _more(places[x], places[o]) > 0 for x in up)]
    return top[0] if len(top) == 1 else None


def _ms(ns: int) -> int:
    return int(ns) // _NS_PER_MS


def _handler_ms(receive, end_row) -> Optional[int]:
    """Receive end to the settle's start (or end, without a start), in ms; None without the receive."""
    if receive is None:
        return None
    at = end_row["start_ns"] if end_row["start_ns"] is not None else end_row["time_ns"]
    return max(0, _ms(at) - _ms(receive["time_ns"]))


def _lambda(r) -> int:
    if r["kind"] == "send":
        return int(bool(r["faas_name"]))
    return int(r["source"] == "lambda" or r["operation"] == "LambdaEvent")


def _version(r) -> Optional[str]:
    """The span's service.version; None on a row from before it was kept (an older schema's, mid-migration)."""
    try:
        return r["service_version"]
    except (IndexError, KeyError):
        return None


def _body_size(r) -> Optional[int]:
    try:
        a = r["attributes"]
        v = (json.loads(a) if isinstance(a, (str, bytes)) else a or {}).get("messaging.message.body.size")
    except (ValueError, AttributeError, KeyError, IndexError, TypeError):
        return None
    return int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0 else None


def _mid(rows) -> Optional[str]:
    try:
        return rows[0]["mid"] if rows else None
    except (IndexError, KeyError):
        return None


def _subscription(r) -> Optional[str]:
    """Which subscription an SNS delivery to Lambda is (its ``peer``): the subscription's ID when the span named a valid
    one, else ``fn:<faas.name>``, as sns.delivery_key tells deliveries apart."""
    a = sns.attributes(r)
    arn = a.get(sns.TOPIC_ARN)
    sid = sns.subscription_id(arn, a.get(sns.SUBSCRIPTION_ARN)) if sns.valid_topic_arn(arn) else None
    if sid is not None:
        return sid
    return f"fn:{r['faas_name']}" if r["faas_name"] else None


def _shard(r) -> Optional[str]:
    v = sns.attributes(r).get(kinesis.SHARD_ID)
    return v if kinesis.valid_shard(v) else None


def events(rows, deduplicated: Iterable[int] = (), publishes: Iterable = ()) -> list:
    """A message's queue events (module docstring), from every row of it in (time_ns, row) order. ``deduplicated``:
    the rows of sends SQS deduplicated (timeline.deduplicated_sends). ``publishes``: for an SNS delivery straight to
    Lambda, the publish rows its receives may join (summary.summarize's), for its time from publish to delivery."""
    rows = list(rows)
    mid = _mid(rows)
    if mid is not None and sns.is_delivery(mid):
        return _topic_events(rows, publishes)
    if mid is not None and kinesis.is_record(mid):
        return _stream_events(rows)
    deduplicated = set(deduplicated)
    out: list = []
    amqp = rabbitmq.is_rabbitmq(rows)
    if amqp:
        rows = [rabbitmq.facts(r) for r in rows]
    by_row = {r["row"]: r for r in rows}
    urls = {r["queue"]: r["queue_url"] for r in rows if r["kind"] == "receive" and r["queue_url"]} if amqp else {}

    def amqp_key(name: str, near) -> str:
        """A RabbitMQ queue's key: by the URL a delivery on it had, else the URL of ``near`` (a queue in the same
        vhost) with its last segment swapped for this name."""
        url = urls.get(name)
        if url is None and near["queue_url"] and near["queue_url"].endswith("/" + quote(near["queue"], safe="")):
            url = near["queue_url"][: -len(quote(near["queue"], safe=""))] + quote(name, safe="")
        return key(name, url)

    def dlq_src(r) -> Optional[str]:
        """The key of the queue a receive reports the message was moved from, when that is another queue."""
        if amqp:
            q = rabbitmq.dlq_source(r)
            if q is None or rabbitmq.move_ruled_out(rows, rabbitmq.dlq_source_copy(r)) is not None:
                return None  # an x-death that can't be the broker's is not a move (A8)
            return amqp_key(q, r)
        src = parse_arn(r["dlq_source_arn"]) if r["dlq_source_arn"] else None
        return place_key(src) if src is not None and src.name != r["queue"] else None
    receives = [r for r in rows if r["kind"] == "receive"]
    sends = [r for r in rows if r["kind"] == "send"]
    latest = receives[-1] if receives else None
    # RabbitMQ: the queues a publish reached, by the deliveries not from a dead-letter queue (module docstring)
    routed = sorted({r["queue"] for r in receives if dlq_src(r) is None}) if amqp else []

    def add(r, kind, value=None, k=None, peer=None):
        out.append([_ms(r["time_ns"]), kind, k if k is not None else key(r["queue"], r["queue_url"]),
                    r["service_name"], _lambda(r), value, peer, _version(r)])

    for r in rows:
        kind = r["kind"]
        if kind == "send":
            if amqp and routed:
                for q in routed:
                    add(r, SEND, _body_size(r), key(q, urls.get(q)))
            elif r["row"] not in deduplicated:
                add(r, SEND, _body_size(r))
        elif kind == "receive":
            add(r, RECEIVE, r["receive_count"])
            src = dlq_src(r)
            if src is not None:
                add(r, DLQ_RECEIVE, None, None, src)
        elif kind == "delete":
            add(r, DELETE if r["result"] == "ok" else DELETE_FAILED, _handler_ms(by_row.get(r["receive_row"]), r))
        elif kind == "change_visibility" and not amqp:
            add(r, VISIBILITY)

    # Lambda outcomes: one per invocation, the latest span of it (as timeline.build), against the receive of it
    outcomes: dict = {}
    for r in rows:
        if r["kind"] == "outcome":
            outcomes[r["faas_invocation_id"]] = r
    for inv, o in outcomes.items():
        rec = next((x for x in reversed(receives) if x["faas_invocation_id"] == inv and inv is not None), None)
        add(o, LAMBDA_OK if o["outcome"] == "success" else FAILED, _handler_ms(rec, o))

    if receives and receives[0]["receive_count"] == 1:
        first = receives[0]
        if sends:
            add(first, WAIT, max(0, _ms(first["time_ns"]) - _ms(min(s["time_ns"] for s in sends))))
        else:
            add(first, NO_SEND)
    if receives and not sends and not amqp:
        # came through an SNS topic (contract 21.3): the envelope names it; a raw delivery names only a publish ID
        got = sns.arrived_from(receives)
        if got is not None:
            add(got[0], ARRIVED, None, None, topic_key(got[1]))
        elif any(sns.receive_keys(r)[1] for r in receives):
            first = next(r for r in receives if sns.receive_keys(r)[1])
            add(first, ARRIVED)

    # observed moves (summary.summarize's reports): once per (source, DLQ), at the earliest receive reporting it
    reports: dict = {}
    for r in receives:
        src = dlq_src(r)
        if src is not None:
            pair = (src, r["queue"])
            k = (r["receive_count"] or 0, r["time_ns"], r["row"])
            if pair not in reports or k < reports[pair][0]:
                reports[pair] = (k, r)
    for (src, _), (_, r) in sorted(reports.items(), key=lambda kv: kv[1][0][1:]):
        add(r, DLQ_SEEN, None, src)

    if latest is not None and not reports and not amqp:
        final_delete = any(r["kind"] == "delete" and r["result"] == "ok" and r["receive_row"] == latest["row"]
                           for r in rows)
        inv = latest["faas_invocation_id"]
        lambda_ok = inv is not None and inv in outcomes and outcomes[inv]["outcome"] == "success"
        if not final_delete and not lambda_ok:
            source = sends[0]["queue"] if sends else receives[0]["queue"]
            on_source = [r for r in receives if r["queue"] == source and r["receive_count"] is not None]
            if on_source:
                top = max(on_source, key=lambda r: (r["receive_count"], r["time_ns"], r["row"]))
                add(top, AT_MAX, top["receive_count"])
    out.sort(key=lambda e: (e[0], e[1], e[2]))
    return out


def _event(r, kind, k, value=None, peer=None) -> list:
    return [_ms(r["time_ns"]), kind, k, r["service_name"], _lambda(r), value, peer, _version(r)]


def _topic_events(rows, publishes) -> list:
    """An SNS delivery straight to Lambda (contract section 29): its attempts and outcomes on the topic's key (the
    ARN its spans carry; topic_key), each with its subscription as ``peer``; ``wait`` from the publish it joins to its
    first attempt, else ``no_send``; ``unfinished`` at its latest attempt when that attempt's outcome is a failure;
    and ``dropped`` there too when it is probably dropped (an unfinished delivery with DEFAULT_ATTEMPTS or more)."""
    arn = next((a for r in rows if sns.valid_topic_arn(a := sns.attributes(r).get(sns.TOPIC_ARN))), None)
    receives = [r for r in rows if r["kind"] == "receive"]
    k = topic_key(arn) or (receives[0]["queue"] if receives else rows[0]["queue"])
    out: list = []
    outcomes = sns.attempt_outcomes(rows)
    for r in rows:
        if r["kind"] == "receive":
            out.append(_event(r, RECEIVE, k, None, _subscription(r)))
        elif r["kind"] == "outcome":
            rec = next((x for x in reversed(receives) if outcomes.get(x["row"]) is r), None)
            out.append(_event(r, LAMBDA_OK if r["outcome"] == "success" else FAILED, k, _handler_ms(rec, r),
                              _subscription(r)))
    if receives:
        first = receives[0]
        published = sns.first_publish_ns(rows, publishes)
        if published is not None:
            out.append(_event(first, WAIT, k, max(0, _ms(first["time_ns"]) - _ms(published)), _subscription(first)))
        else:
            out.append(_event(first, NO_SEND, k, None, _subscription(first)))
        latest = receives[-1]
        o = outcomes.get(latest["row"])
        if o is not None and o["outcome"] != "success":
            out.append(_event(latest, UNFINISHED, k, len(receives), _subscription(latest)))
            if len(receives) >= sns.DEFAULT_ATTEMPTS:
                out.append(_event(latest, DROPPED, k, len(receives), _subscription(latest)))
    out.sort(key=lambda e: (e[0], e[1], e[2]))
    return out


def _stream_events(rows) -> list:
    """A Kinesis record (contract/span-contract-kinesis.md): its put, attempts and outcomes on the stream's key, each
    with its shard as ``peer``. An outcome is ``lambda_ok`` only when Lambda checkpointed past the record (retry
    ``none``), ``failed`` when it failed, and ``retry`` too whenever Lambda will deliver the record again. ``wait`` is
    from the record's arrival on the stream (its ApproximateArrivalTimestamp, Kinesis's clock) to its first attempt;
    ``blocking`` is at the latest attempt of a record blocking its shard, the failures in a row its value; ``unread`` is
    at the put of a record no attempt of has been seen."""
    out: list = []
    receives = [r for r in rows if r["kind"] == "receive"]
    sends = [r for r in rows if r["kind"] == "send"]
    by_row = {r["row"]: r for r in receives}
    by_outcome = {id(o): by_row.get(rr) for rr, o in sns.attempt_outcomes(rows).items()}  # outcome -> its attempt
    for r in rows:
        k = key(r["queue"], r["queue_url"])
        if r["kind"] == "send":
            out.append(_event(r, SEND, k, _body_size(r), _shard(r)))
        elif r["kind"] == "receive":
            out.append(_event(r, RECEIVE, k, None, _shard(r)))
        elif r["kind"] == "outcome":
            retry = sns.attributes(r).get(kinesis.RETRY)
            ms = _handler_ms(by_outcome.get(id(r)), r)
            if r["outcome"] != "success":
                out.append(_event(r, FAILED, k, ms, _shard(r)))
            elif retry == kinesis.RETRY_NONE:
                out.append(_event(r, LAMBDA_OK, k, ms, _shard(r)))
            if retry in (kinesis.RETRY_FROM_HERE, kinesis.RETRY_AFTER):
                out.append(_event(r, RETRY, k, None if r["outcome"] != "success" else ms, _shard(r)))
    if receives:
        first = receives[0]
        arrived = sns.attributes(first).get(kinesis.ARRIVAL_MS)
        if isinstance(arrived, str) and arrived.isdigit():
            arrived = int(arrived)
        if isinstance(arrived, int) and not isinstance(arrived, bool) and arrived > 0:
            out.append(_event(first, WAIT, key(first["queue"], first["queue_url"]),
                              max(0, _ms(first["time_ns"]) - arrived), _shard(first)))
        f = kinesis.facts(rows)
        r = f["latest"]
        if r is not None and f["failed_in_a_row"] >= kinesis.BLOCKED_AFTER:
            out.append(_event(r, BLOCKING, key(r["queue"], r["queue_url"]), f["failed_in_a_row"], _shard(r)))
        elif r is not None and r["row"] in f["attempt_out"] and f["latest_retry"] in (kinesis.RETRY_FROM_HERE,
                                                                                     kinesis.RETRY_AFTER):
            out.append(_event(r, WILL_RETRY, key(r["queue"], r["queue_url"]), None, _shard(r)))
    elif sends:
        r = sends[0]
        out.append(_event(r, UNREAD, key(r["queue"], r["queue_url"]), None, _shard(r)))
    out.sort(key=lambda e: (e[0], e[1], e[2]))
    return out


# ---- the series ----------------------------------------------------------------------------------------------


def nice_step(raw_s: float) -> int:
    """The smallest of STEPS_S at least ``raw_s``; the largest for anything longer."""
    for s in STEPS_S:
        if s >= raw_s:
            return s
    return STEPS_S[-1]


def default_step(from_ms: int, to_ms: int) -> int:
    """The page's rule (QV-360 design 4.1): max(60 s, nice(range / 120)). 1 h gives 60 s, 1 d 15 min, 7 d 3 h."""
    return max(60, nice_step((to_ms - from_ms + 1) / 1000 / 120))


def check_step(step_s: int, from_ms: int, to_ms: int) -> None:
    """ValueError unless ``step_s`` is one of STEPS_S and the range is at most MAX_BUCKETS buckets of it."""
    if step_s not in STEPS_S:
        raise ValueError("step_s must be one of " + ", ".join(map(str, STEPS_S)) + " (1, 5, 15 or 30 min, 1, 3 or 6 h)")
    n = to_ms // (step_s * 1000) - from_ms // (step_s * 1000) + 1
    if n > MAX_BUCKETS:
        raise ValueError(f"{n} buckets of {step_s} s: at most {MAX_BUCKETS}; use a larger step_s or a shorter range")


def p95(values: list) -> Optional[int]:
    """Nearest rank, as queries.p95."""
    if not values:
        return None
    s = sorted(values)
    return s[max(0, math.ceil(0.95 * len(s)) - 1)]


def series(rows: Iterable, step_s: int, max_receive_count: Optional[int], by_version: bool = False) -> list:
    """The buckets of one queue's events, ``rows`` ``(at_ms, kind, value, service, version)`` in the range (the
    last two may be left off), as the API returns them: a bucket for every step with at least one event, in time
    order. A step with none is left out: the page draws a gap there, not a zero. ``max_receive_count``: the
    queue's configured one, else no ``dlq_inferred``.

    ``by_version`` (the page's "By version", QV-360 design 4.6): each bucket also has ``by_version``, one entry per
    ``service.version`` with a handled message or a p95 sample in it (None: spans without one), in version order,
    None last: ``handled`` and the two p95s, each by the version of the span that ends it (the receive for time in
    queue; the delete or Lambda outcome for time in handler and handled)."""
    step_ms = step_s * 1000
    by: dict = {}
    for r in rows:
        at, kind, value = r[0], r[1], r[2]
        t = (int(at) // step_ms) * step_ms
        b = by.get(t)
        if b is None:
            b = by[t] = {"sends": 0, "receives": 0, "re_receives": 0, "handled": 0, "failed": 0, "dlq_seen": 0,
                         "dlq_inferred": 0, "no_send_receives": 0, "_wait": [], "_handler": [], "_any": False,
                         "_v": {}}
        v = None
        if by_version and kind in (WAIT,) + HANDLER_KINDS:
            v = b["_v"].setdefault(r[4] if len(r) > 4 else None, {"handled": 0, "_wait": [], "_handler": []})
        if kind == SEND:
            b["sends"] += 1
        elif kind == RECEIVE:
            b["receives"] += 1
            if value is not None and value >= 2:
                b["re_receives"] += 1
        elif kind == WAIT:
            b["_wait"].append(value)
            if v is not None:
                v["_wait"].append(value)
        elif kind == NO_SEND:
            b["no_send_receives"] += 1
        elif kind in HANDLER_KINDS:
            if kind in (DELETE, LAMBDA_OK):
                b["handled"] += 1
                if v is not None:
                    v["handled"] += 1
            elif kind == FAILED:
                b["failed"] += 1
            if value is not None:
                b["_handler"].append(value)
                if v is not None:
                    v["_handler"].append(value)
        elif kind == DLQ_SEEN:
            b["dlq_seen"] += 1
        elif kind == AT_MAX:
            if max_receive_count and value is not None and value >= max_receive_count:
                b["dlq_inferred"] += 1
            else:
                continue
        else:
            continue  # visibility changes, and kinds a newer server wrote
        b["_any"] = True
    out = []
    for t in sorted(by):
        b = by[t]
        if not b.pop("_any"):
            continue
        wait, handler, versions = b.pop("_wait"), b.pop("_handler"), b.pop("_v")
        row = {"t_ms": t, **b, "p95_queue_ms": p95(wait), "p95_handler_ms": p95(handler),
               "queue_samples": len(wait), "handler_samples": len(handler)}
        if by_version:
            row["by_version"] = [
                {"version": k, "handled": x["handled"], "p95_queue_ms": p95(x["_wait"]),
                 "p95_handler_ms": p95(x["_handler"]), "queue_samples": len(x["_wait"]),
                 "handler_samples": len(x["_handler"])}
                for k, x in sorted(versions.items(), key=lambda kv: (kv[0] is None, kv[0] or ""))
                if x["handled"] or x["_wait"] or x["_handler"]]
        out.append(row)
    return out


def versions(rows: Iterable) -> list:
    """The deploy markers (QV-360 design 4.6): for each service, every ``service.version`` that first shows on the
    queue's events in the range after another version of it did, at that first time; ``rows`` as ``series`` takes
    them. A service's earliest version in the range was running when the range began, so it is no deploy, and a
    service with one version has none. By time, then service and version. Events without a service or a version
    make none."""
    first: dict = {}
    for r in rows:
        if len(r) < 5 or r[3] is None or r[4] is None:
            continue
        k = (r[3], r[4])
        if k not in first or r[0] < first[k]:
            first[k] = int(r[0])
    earliest: dict = {}
    for (svc, v), t in first.items():
        if svc not in earliest or (t, v) < earliest[svc]:
            earliest[svc] = (t, v)
    return [{"service": svc, "version": v, "first_ms": t}
            for (svc, v), t in sorted(first.items(), key=lambda kv: (kv[1], kv[0])) if earliest[svc] != (t, v)]


# ---- the flows -----------------------------------------------------------------------------------------------

NO_SERVICE = "unknown_service"  # a span without service.name, as the hosted app shows it


def rollup_key(e) -> tuple:
    """The queue_rollup row (hour, queue_key, kind, service, lambda, peer) an event adds to; '' for no service or
    peer (they are in the primary key)."""
    at, kind, k, svc, lam, _v, peer = e[:7]
    return (int(at) // 3_600_000, k, kind, svc or "", int(lam), peer or "")


def rollup_sums(added: Iterable = (), removed: Iterable = ()) -> dict:
    """{rollup_key: [n, vn, vsum]}: what adding the events ``added`` and taking out ``removed`` changes in
    queue_rollup, the keys that come to nothing left out. Exact: counts and sums subtract. Only the kinds the
    flows count (FLOW_KINDS) are rolled up: at a few events per queue and hour, the others would add rows
    nothing reads."""
    d: dict = {}
    for events, sign in ((added, 1), (removed, -1)):
        for e in events:
            if e[1] not in FLOW_KINDS:
                continue
            v = e[5]
            c = d.setdefault(rollup_key(e), [0, 0, 0])
            c[0] += sign
            if v is not None:
                c[1] += sign
                c[2] += sign * int(v)
    return {k: c for k, c in d.items() if c != [0, 0, 0]}


def labels(places: dict) -> dict:
    """{key: the name as shown, unique}: the name, or with what tells it apart from the others of that name (the
    region within one account, else the account, else the key). queue-url.ts ``queueLabels``. Unique within a kind:
    a topic and a queue of one name are told apart by their kind (their routes differ), not their label."""
    by: dict = {}
    for k, p in places.items():
        by.setdefault((p.kind, p.name), []).append(k)
    out = {}
    for (_, name), same in by.items():
        for k in same:
            if len(same) == 1:
                out[k] = name
                continue
            p = places[k]
            same_account = sum(places[x].account == p.account for x in same) > 1
            out[k] = f"{name} ({(p.region if same_account else p.account) or k})"
    return out


NOW_MS = 300_000  # "now" on a topic or stream (QV-922 design 5): the last 5 minutes, as spanHealth's
STREAM_NOT_READ_MS = 300_000  # a record put this long ago with no attempt is "not read yet" (TRAILBEAM_STREAM_NOT_READ_S)


def entry_place(where: Optional[str]) -> Optional[str]:
    """The key of the topic or stream a place_entries row is on: a topic ARN's topic_key, a stream's place as is."""
    if where is None:
        return None
    return where if where.startswith(kinesis.PLACE_PREFIX) else topic_key(where)


def flows(keys: Iterable[str], last_seen: dict, counts: Iterable, links: Iterable, entries: Iterable = (),
          now_counts: Optional[Iterable] = None, fresh_unread: Optional[dict] = None,
          now_ms: Optional[int] = None) -> list:
    """The flows (module docstring), as the hosted app's ``Flow`` objects. ``keys``: every queue key with events;
    ``last_seen``: {key: its latest event's at_ms}; ``counts``: (key, kind, service, lambda, peer, n, vn, vsum) in
    the range, added up (vn, vsum: how many had a value, and their sum); ``links``: (dead-letter queue key, source
    key) pairs ever seen, with ``counts``' dlq_receive rows giving how many in the range.

    Topics and streams (QV-924): ``entries``, the range's Store.place_entry_counts (publishes and failed puts, which
    belong to no message, added up in the store); ``now_counts``, ``counts`` over the last NOW_MS to ``now_ms`` (None: the range ends before it);
    ``fresh_unread``, {stream key: its ``unread`` events put less than the not-read threshold before now}, which are
    not "not read yet". Every flow has a ``kind`` (kind_of); a queue its ``arrived`` and ``via`` (what came through
    a topic), ``dlqOf``; a topic its ``topic`` and a stream its ``stream`` figures (QV-922 design 12.1).

    A key that says less about where its queue is goes to the one queue it fits (``resolve``), so a queue's spans
    without a URL join it. Ordered by entries and receives, most first, then by the name shown."""
    entries = list(entries)
    counts = list(counts)
    # a topic is a place also when only its publishes or the queues it fed name it (SNS to SQS: no event is on its key)
    keys = (set(keys) | {k for e in entries if (k := entry_place(e[1])) is not None}
            | {c[4] for c in counts if c[1] == ARRIVED and c[4] and kind_of(c[4]) == TOPIC})
    keys = sorted(keys)
    places = {k: place_of_key(k) for k in keys}
    top = {k: _top(k, places) or k for k in keys}
    own = sorted(set(top.values()))
    shown = labels({k: places[k] for k in own})
    out = {}
    for k in own:
        p = places[k]
        f = out[k] = {"key": k, "queue": shown[k], "name": p.name, "url": k if "://" in k and p.kind == QUEUE else None,
                      "account": p.account, "region": p.region, "lastSeen": 0,
                      "sent": 0, "received": 0, "deleted": 0, "visibilityChanges": 0,
                      "producers": [], "consumers": [], "avgBytes": None, "dlq": None, "_bytes": [0, 0],
                      "kind": p.kind, "dlqOf": None, "arrived": 0, "via": []}
        if p.kind == TOPIC:
            f["topic"] = {"published": 0, "publishers": [], "subscriptions": [], "failedNow": False}
        elif p.kind == STREAM:
            f["stream"] = {"put": 0, "putFailed": 0, "putFailedNow": 0, "putOkNow": 0, "putErrors": [],
                           "attempts": 0, "retries": 0, "processed": 0, "willBeRetried": 0, "blocking": 0,
                           "notDeliveredOld": 0, "shardsSeen": 0}
    for k in keys:
        f = out[top[k]]
        f["lastSeen"] = max(f["lastSeen"], int(last_seen.get(k) or 0))

    def flow_of(k):
        if k in top:
            return out[top[k]]
        p = place_of_key(k)  # a key no event has (a source ARN's): the one queue it fits
        fits = sorted({top[o] for o in keys if _fits(p, places[o])})
        return out[fits[0]] if len(fits) == 1 else None

    def add(lst, name, n, lam):
        for s in lst:
            if s["name"] == name:
                s["n"] += n
                s["lambda"] = s["lambda"] or lam
                return
        lst.append({"name": name, "n": n, "lambda": lam})

    def sub(f, sid, kind, name, k):
        for s in f["topic"]["subscriptions"]:
            if s["id"] == sid:
                return s
        s = {"id": sid, "kind": kind, "name": name, "key": k, "delivered": 0, "attempts": 0, "processed": 0,
             "failed": 0, "probablyDropped": 0, "unfinished": 0, "lastMs": None}
        f["topic"]["subscriptions"].append(s)
        return s

    moved: dict = {}
    arrivals: list = []
    shards: dict = {}
    for k, kind, svc, lam, peer, n, vn, vsum in counts:
        f = flow_of(k)
        if f is None or not n:
            continue
        n = int(n)
        t, st = f.get("topic"), f.get("stream")
        if kind == SEND:
            f["sent"] += n
            add(f["producers"], svc or NO_SERVICE, n, bool(lam))
            f["_bytes"][0] += int(vn or 0)
            f["_bytes"][1] += int(vsum or 0)
            if st is not None:
                st["put"] += n
        elif kind == RECEIVE:
            f["received"] += n
            add(f["consumers"], svc or NO_SERVICE, n, bool(lam))
            if t is not None:
                sub(f, peer or svc or NO_SERVICE, "function", svc or NO_SERVICE, None)["attempts"] += n
            if st is not None:
                st["attempts"] += n
        elif kind in (DELETE, DELETE_FAILED):
            f["deleted"] += n
        elif kind == VISIBILITY:
            f["visibilityChanges"] += n
        elif kind == DLQ_RECEIVE:
            moved[(k, peer)] = moved.get((k, peer), 0) + n
        elif kind == ARRIVED:
            f["arrived"] += n
            arrivals.append((f, peer, n))
        elif t is not None and kind in (WAIT, NO_SEND):
            sub(f, peer or svc or NO_SERVICE, "function", svc or NO_SERVICE, None)["delivered"] += n
        elif t is not None and kind in (LAMBDA_OK, FAILED, DROPPED, UNFINISHED):
            field = {LAMBDA_OK: "processed", FAILED: "failed", DROPPED: "probablyDropped",
                     UNFINISHED: "unfinished"}[kind]
            sub(f, peer or svc or NO_SERVICE, "function", svc or NO_SERVICE, None)[field] += n
        elif st is not None and kind in (LAMBDA_OK, RETRY, BLOCKING, WILL_RETRY, UNREAD):
            field = {LAMBDA_OK: "processed", RETRY: "retries", BLOCKING: "blocking", WILL_RETRY: "willBeRetried",
                     UNREAD: "notDeliveredOld"}[kind]
            st[field] += n
        if st is not None and peer and kind in (SEND, RECEIVE):
            shards.setdefault(id(st), set()).add(peer)
    for f in out.values():
        if "stream" in f:
            f["stream"]["shardsSeen"] = len(shards.get(id(f["stream"]), ()))
    for k, n in (fresh_unread or {}).items():
        f = flow_of(k)
        if f is not None and "stream" in f:
            f["stream"]["notDeliveredOld"] = max(0, f["stream"]["notDeliveredOld"] - int(n))

    # what belongs to no message: publishes on their topic, failed puts on their stream
    errors: dict = {}
    for kind, where, svc, code, n, n_now, at in entries:
        k = entry_place(where)
        f = flow_of(k) if k is not None else None
        if f is None or not n:
            continue
        n = int(n)
        f["lastSeen"] = max(f["lastSeen"], int(at))
        if kind == "publish" and "topic" in f:
            f["topic"]["published"] += n
            add(f["topic"]["publishers"], svc or NO_SERVICE, n, False)
        elif kind == "put_failed" and "stream" in f:
            st = f["stream"]
            st["putFailed"] += n
            st["putFailedNow"] += int(n_now or 0)
            e = errors.setdefault((id(st), code or "unknown"), {"code": code or "unknown", "n": 0, "lastMs": 0})
            if e["n"] == 0:
                st["putErrors"].append(e)
            e["n"] += n
            e["lastMs"] = max(e["lastMs"], int(at))
    for k, kind, svc, lam, peer, n, vn, vsum in (now_counts or ()):
        f = flow_of(k)
        if f is None or not n:
            continue
        if kind == SEND and "stream" in f:
            f["stream"]["putOkNow"] += int(n)
        elif kind == FAILED and "topic" in f and int(n) > 0:
            f["topic"]["failedNow"] = True

    # queues fed by a topic: per topic, with the topic's publishers; the topic gets the queue as a subscription
    for f, peer, n in arrivals:
        t = flow_of(peer) if peer else None
        name = t["queue"] if t is not None else None
        via = next((v for v in f["via"] if v["key"] == (t["key"] if t else None)), None)
        if via is None:
            via = {"topic": name, "key": t["key"] if t else None, "n": 0, "publishers": []}
            f["via"].append(via)
        via["n"] += n
        if t is not None and "topic" in t:
            s = sub(t, f["key"], "queue", f["queue"], f["key"])
            s["delivered"] += n
            s["attempts"] += n
    for f in out.values():
        for v in f["via"]:
            t = flow_of(v["key"]) if v["key"] else None
            if t is not None and "topic" in t:
                v["publishers"] = [{"name": p["name"], "n": p["n"]} for p in t["topic"]["publishers"]]
        f["via"].sort(key=lambda v: (-v["n"], v["topic"] or ""))

    for dlq_key, src_key in sorted(set(links)):
        src, target = flow_of(src_key), flow_of(dlq_key)
        if src is None or target is None or src is target:
            continue
        if src["dlq"] is None:
            src["dlq"] = {"name": target["queue"], "received": 0}
        if src["dlq"]["name"] == target["queue"]:
            src["dlq"]["received"] += moved.get((dlq_key, src_key), 0)
            if target["dlqOf"] is None and not target["sent"] and not target["arrived"]:
                target["dlqOf"] = src["key"]
    for f in out.values():
        n, total = f.pop("_bytes")
        f["avgBytes"] = total / n if n else None
        f["producers"].sort(key=lambda s: -s["n"])
        f["consumers"].sort(key=lambda s: -s["n"])
        if "topic" in f:
            f["topic"]["publishers"] = [{"name": p["name"], "n": p["n"]} for p in
                                        sorted(f["topic"]["publishers"], key=lambda p: (-p["n"], p["name"]))]
            f["topic"]["subscriptions"].sort(key=lambda s: (s["kind"] != "queue", -s["delivered"], s["name"]))
        if "stream" in f:
            f["stream"]["putErrors"].sort(key=lambda e: (-e["n"], e["code"]))
    return sorted(out.values(), key=lambda f: (-(entered(f) + f["received"]), f["queue"]))


def entered(f: dict) -> int:
    """What entered a flow (QV-922 design 10, "In"): its sends and arrivals for a queue, its publishes for a topic,
    its successful puts for a stream."""
    if "topic" in f:
        return f["topic"]["published"]
    if "stream" in f:
        return f["stream"]["put"]
    return f["sent"] + f["arrived"]


def entries_of(flows_: Iterable[dict]) -> dict:
    """``{"sent", "published", "put"}``: the messages that entered each kind of place in the range (QV-922 design 10:
    sends to queues, publishes to topics, successful puts to streams; arrivals from a topic are not counted again)."""
    out = {"sent": 0, "published": 0, "put": 0}
    for f in flows_:
        if "topic" in f:
            out["published"] += f["topic"]["published"]
        elif "stream" in f:
            out["put"] += f["stream"]["put"]
        else:
            out["sent"] += f["sent"]
    return out


# ---- topic and stream pages (QV-922 design 12.2) -------------------------------------------------------------


def _bucket(at: int, step_ms: int) -> int:
    return (int(at) // step_ms) * step_ms


def _vorder(versions: dict) -> list:
    return sorted(versions.items(), key=lambda kv: (kv[0] is None, kv[0] or ""))


def topic_series(rows: Iterable, arrivals: Iterable, entries: Iterable, step_s: int, by_version: bool = False,
                 now_ms: Optional[int] = None, labels_of: Optional[dict] = None) -> dict:
    """A topic page's figures. ``rows``: the topic's queue events (Store.queue_events: at_ms, kind, value, service,
    version, peer, mid); ``arrivals``: the ``arrived`` events of the queues it fed, as (at_ms, queue key, service,
    version); ``entries``: its publishes (Store.place_entries). ``labels_of``: {queue key: the name shown}.

    ``series``: a bucket for every step with at least one event: ``published``, ``arrived_queues``,
    ``first_attempts`` (deliveries to functions), ``attempts``, ``processed``, ``failed``, ``probably_dropped``,
    ``no_publish_deliveries`` (first attempts that joined no recorded publish), ``p95_deliver_ms`` (publish to first
    attempt, on the two hosts' clocks) and ``p95_handler_ms``; with ``by_version``, per consumer version: processed
    and p95 in handler. ``publishers`` and ``subscriptions`` (as /api/flows's, with ``p95_handler_ms``, ``versions``
    and ``last_ms``), and the deploy markers ``versions``."""
    step_ms = step_s * 1000
    by: dict = {}

    def b(at):
        t = _bucket(at, step_ms)
        if t not in by:
            by[t] = {"published": 0, "arrived_queues": 0, "first_attempts": 0, "attempts": 0, "processed": 0,
                     "failed": 0, "probably_dropped": 0, "no_publish_deliveries": 0, "_deliver": [], "_handler": [],
                     "_v": {}}
        return by[t]

    subs: dict = {}
    pubs: dict = {}
    marks: list = []

    def sub(sid, kind, name, k):
        s = subs.get(sid)
        if s is None:
            s = subs[sid] = {"id": sid, "kind": kind, "name": name, "key": k, "delivered": 0, "attempts": 0,
                             "processed": 0, "failed": 0, "probably_dropped": 0, "unfinished": 0, "last_ms": None,
                             "_handler": [], "versions": set()}
        return s

    for at, kind, value, svc, version, peer, _mid in rows:
        x = b(at)
        s = sub(peer or svc or NO_SERVICE, "function", svc or NO_SERVICE, None)
        s["last_ms"] = max(s["last_ms"] or 0, int(at))
        if version is not None:
            s["versions"].add(version)
        marks.append((at, kind, value, svc, version))
        if kind == RECEIVE:
            x["attempts"] += 1
            s["attempts"] += 1
        elif kind in (WAIT, NO_SEND):
            x["first_attempts"] += 1
            s["delivered"] += 1
            if kind == WAIT and value is not None:
                x["_deliver"].append(value)
            else:
                x["no_publish_deliveries"] += 1
        elif kind in (LAMBDA_OK, FAILED):
            x["processed" if kind == LAMBDA_OK else "failed"] += 1
            s["processed" if kind == LAMBDA_OK else "failed"] += 1
            if value is not None:
                x["_handler"].append(value)
                s["_handler"].append(value)
            if by_version:
                v = x["_v"].setdefault(version, {"processed": 0, "_handler": []})
                v["processed"] += kind == LAMBDA_OK
                if value is not None:
                    v["_handler"].append(value)
        elif kind == DROPPED:
            x["probably_dropped"] += 1
            s["probably_dropped"] += 1
        elif kind == UNFINISHED:
            s["unfinished"] += 1
    for at, k, svc, version in arrivals:
        b(at)["arrived_queues"] += 1
        s = sub(k, "queue", (labels_of or {}).get(k, place_of_key(k).name), k)
        s["delivered"] += 1
        s["attempts"] += 1
        s["last_ms"] = max(s["last_ms"] or 0, int(at))
    for at, _kind, _where, svc, version, _code in entries:
        b(at)["published"] += 1
        p = pubs.setdefault(svc or NO_SERVICE, {"service": svc or NO_SERVICE, "published": 0, "versions": set(),
                                                "last_ms": 0})
        p["published"] += 1
        p["last_ms"] = max(p["last_ms"], int(at))
        if version is not None:
            p["versions"].add(version)
        marks.append((at, "publish", None, svc, version))
    series_ = []
    for t in sorted(by):
        x = by[t]
        deliver, handler, vs = x.pop("_deliver"), x.pop("_handler"), x.pop("_v")
        row = {"t_ms": t, **x, "p95_deliver_ms": p95(deliver), "p95_handler_ms": p95(handler)}
        if by_version:
            row["by_version"] = [{"version": k, "processed": v["processed"], "p95_handler_ms": p95(v["_handler"]),
                                  "handler_samples": len(v["_handler"])} for k, v in _vorder(vs)]
        series_.append(row)
    since = None if now_ms is None else now_ms - NOW_MS
    out_subs = []
    for s in subs.values():
        h = s.pop("_handler")
        out_subs.append({**s, "p95_handler_ms": p95(h), "versions": sorted(s["versions"])})
    out_subs.sort(key=lambda s: (s["kind"] != "queue", -s["delivered"], s["name"]))
    return {"series": series_,
            "publishers": sorted(({**p, "versions": sorted(p["versions"])} for p in pubs.values()),
                                 key=lambda p: (-p["published"], p["service"])),
            "subscriptions": out_subs,
            "failed_now": since is not None and any(k == FAILED and at >= since for at, k, *_ in rows),
            "versions": versions(marks)}


def stream_series(rows: Iterable, entries: Iterable, step_s: int, by_version: bool = False,
                  now_ms: Optional[int] = None, not_read_ms: int = STREAM_NOT_READ_MS) -> dict:
    """A stream page's figures. ``rows``: the stream's queue events (Store.queue_events: at_ms, kind, value,
    service, version, peer, mid; ``peer`` the shard); ``entries``: its failed puts (Store.place_entries).

    ``series``: a bucket for every step with at least one event: ``put``, ``put_failed``, ``attempts``, ``retries``
    (outcomes after which Lambda delivers the record again), ``processed`` (Lambda checkpointed past the record),
    ``newly_blocked`` (records found blocking their shard, at their latest attempt), ``p95_stream_ms`` (arrival on the
    stream, Kinesis's clock, to the first attempt) and ``p95_handler_ms``; with ``by_version``, per consumer version:
    processed and p95 in handler. ``putters``, ``consumers``, ``shards`` (with a ``state``: ``blocked``,
    ``retrying``, ``not_read`` (a record put more than ``not_read_ms`` before ``now_ms`` with no attempt seen,
    inferred) or ``ok``), ``blocked`` (the records blocking a shard, latest first; the server adds what only the
    record's spans say), ``put_errors``, the deploy markers ``versions``, and ``not_delivered_old``."""
    step_ms = step_s * 1000
    by: dict = {}

    def b(at):
        t = _bucket(at, step_ms)
        if t not in by:
            by[t] = {"put": 0, "put_failed": 0, "attempts": 0, "retries": 0, "processed": 0, "newly_blocked": 0,
                     "_stream": [], "_handler": [], "_v": {}}
        return by[t]

    putters: dict = {}
    consumers: dict = {}
    shards: dict = {}
    errors: dict = {}
    blocked: dict = {}
    processed_mids: set = set()
    put_at: dict = {}  # mid -> (shard, put time)
    marks: list = []
    old_before = None if now_ms is None else now_ms - not_read_ms
    not_read = 0

    def putter(svc):
        return putters.setdefault(svc or NO_SERVICE, {"service": svc or NO_SERVICE, "put": 0, "failed": 0,
                                                      "versions": set(), "last_ms": 0})

    def consumer(svc):
        return consumers.setdefault(svc or NO_SERVICE, {"function": svc or NO_SERVICE, "attempts": 0, "processed": 0,
                                                        "retries": 0, "_handler": [], "versions": set(),
                                                        "last_ms": 0})

    def shard(sid, svc=None):
        s = shards.setdefault(sid or "unknown", {"shard": sid or "unknown", "function": None, "put": 0,
                                                 "processed": 0, "retries": 0, "_blocked": False, "_retrying": False,
                                                 "_not_read": False, "last_ms": 0})
        if svc and s["function"] is None:
            s["function"] = svc
        return s

    for at, kind, value, svc, version, peer, mid in rows:
        at = int(at)
        x = b(at)
        marks.append((at, kind, value, svc, version))
        if kind == SEND:
            x["put"] += 1
            p = putter(svc)
            p["put"] += 1
            p["last_ms"] = max(p["last_ms"], at)
            if version is not None:
                p["versions"].add(version)
            sh = shard(peer)
            sh["put"] += 1
            sh["last_ms"] = max(sh["last_ms"], at)
            if mid is not None:
                put_at[mid] = (peer, at)
            continue
        c = consumer(svc) if kind != UNREAD else None
        if c is not None:
            c["last_ms"] = max(c["last_ms"], at)
            if version is not None:
                c["versions"].add(version)
        sh = shard(peer, svc if c is not None else None)
        sh["last_ms"] = max(sh["last_ms"], at)
        if kind == RECEIVE:
            x["attempts"] += 1
            c["attempts"] += 1
        elif kind == WAIT and value is not None:
            x["_stream"].append(value)
        elif kind in (LAMBDA_OK, FAILED, RETRY):
            if kind == LAMBDA_OK:
                x["processed"] += 1
                c["processed"] += 1
                sh["processed"] += 1
                if mid is not None:
                    processed_mids.add(mid)
            elif kind == RETRY:
                x["retries"] += 1
                c["retries"] += 1
                sh["retries"] += 1
            if value is not None:  # a retried success's time; a failure's is on its FAILED, not its RETRY
                x["_handler"].append(value)
                c["_handler"].append(value)
            if by_version and kind == LAMBDA_OK:
                v = x["_v"].setdefault(version, {"processed": 0, "_handler": []})
                v["processed"] += 1
                if value is not None:
                    v["_handler"].append(value)
        elif kind == BLOCKING:
            x["newly_blocked"] += 1
            sh["_blocked"] = True
            if mid is not None and (mid not in blocked or blocked[mid]["_at"] < at):
                blocked[mid] = {"shard": peer, "function": svc, "message_id": mid, "failed_in_a_row": value,
                                "_at": at}
        elif kind == WILL_RETRY:
            sh["_retrying"] = True
        elif kind == UNREAD:
            if old_before is not None and at <= old_before:
                not_read += 1
                sh["_not_read"] = True
    for at, _kind, _where, svc, version, code in entries:
        at = int(at)
        b(at)["put_failed"] += 1
        p = putter(svc)
        p["failed"] += 1
        p["last_ms"] = max(p["last_ms"], at)
        if version is not None:
            p["versions"].add(version)
        e = errors.setdefault(code or "unknown", {"code": code or "unknown", "n": 0, "services": set(), "last_ms": 0})
        e["n"] += 1
        e["services"].add(svc or NO_SERVICE)
        e["last_ms"] = max(e["last_ms"], at)
        marks.append((at, "put_failed", None, svc, version))
    series_ = []
    for t in sorted(by):
        x = by[t]
        st, handler, vs = x.pop("_stream"), x.pop("_handler"), x.pop("_v")
        row = {"t_ms": t, **x, "p95_stream_ms": p95(st), "p95_handler_ms": p95(handler)}
        if by_version:
            row["by_version"] = [{"version": k, "processed": v["processed"], "p95_handler_ms": p95(v["_handler"]),
                                  "handler_samples": len(v["_handler"])} for k, v in _vorder(vs)]
        series_.append(row)
    out_blocked = []
    for mid, x in sorted(blocked.items(), key=lambda kv: -kv[1]["_at"]):
        at = x.pop("_at")
        mine = put_at.get(mid)
        later = sum(1 for m, (sh, t) in put_at.items()
                    if mine is not None and sh == mine[0] and t > mine[1] and m not in processed_mids)
        seq = mid.rsplit(":", 1)[-1] if ":" in mid else None
        out_blocked.append({**x, "sequence_number": seq, "since_ms": at, "error_type": None,
                            "later_not_processed": later if mine is not None else None})
    out_shards = []
    for s in shards.values():
        flags = (s.pop("_blocked"), s.pop("_retrying"), s.pop("_not_read"))
        state = "blocked" if flags[0] else "retrying" if flags[1] else "not_read" if flags[2] else "ok"
        out_shards.append({**s, "state": state})
    order = {"blocked": 0, "retrying": 1, "not_read": 2, "ok": 3}
    out_shards.sort(key=lambda s: (order[s["state"]], s["shard"]))
    return {"series": series_,
            "putters": sorted(({**p, "versions": sorted(p["versions"])} for p in putters.values()),
                              key=lambda p: (-p["put"] - p["failed"], p["service"])),
            "consumers": sorted(({**{k: v for k, v in c.items() if k != "_handler"},
                                  "p95_handler_ms": p95(c["_handler"]), "versions": sorted(c["versions"])}
                                 for c in consumers.values()), key=lambda c: (-c["attempts"], c["function"])),
            "shards": out_shards, "blocked": out_blocked,
            "put_errors": sorted(({**e, "services": sorted(e["services"])} for e in errors.values()),
                                 key=lambda e: (-e["n"], e["code"])),
            "not_delivered_old": not_read,
            "versions": versions(marks)}
