"""SNS fan-out (contract section 21, revision 3.4): which recorded publishes a message's receives join.

A ``trailbeam publish`` span (kind ``publish``) is stored apart from messages, like a purge: one SNS publish reaches
each subscribed queue as a different SQS message, so it belongs to none of them. Its row has the SNS message ID in
``message_id``, the topic name in ``queue`` and every attribute in ``attributes``; its ``mid`` is always NULL.

A receive **joins** a publish (section 21.5) through one of two keys, read from the receive's attributes:

- the **envelope key** ``(trailbeam.sns.topic_arn, trailbeam.sns.message_id)``, equal to the publish's
  ``(aws.sns.topic.arn, messaging.message.id)``: raw delivery off;
- the **publish ID** ``trailbeam.sns.publish_id``, equal to the publish's: raw delivery on. Not used for a message
  that has a ``send`` span: SNS makes no send a package could see, so that message's publish ID was copied by a
  process that re-sent it.

What a join shows is worked out when the message is read (queries.message): the timeline gets the joined
publishes as observed steps, each with the SQS messages it reached; a message whose receives name a topic but join
no publish, and has no send, gets "Arrived via SNS" (timeline.py).
"""
from __future__ import annotations

import json
import re
from typing import Iterable, Mapping, NamedTuple, Optional

from . import systems

KIND = "publish"
OPERATIONS = ("Publish", "PublishBatch")

# On the publish span (21.1)
TOPIC_ARN = "aws.sns.topic.arn"
PUBLISH_ID = "trailbeam.sns.publish_id"  # on the publish span and on the receive (21.3)
PUBLISH_ID_SKIPPED = "trailbeam.sns.publish_id_skipped"
# On the receive (21.3)
ENVELOPE_MESSAGE_ID = "trailbeam.sns.message_id"
ENVELOPE_TOPIC_ARN = "trailbeam.sns.topic_arn"
ENVELOPE_TIMESTAMP_MS = "trailbeam.sns.timestamp_ms"

# How a receive joined a publish, in the API (``joined_by``).
BY_ENVELOPE = "envelope_message_id"
BY_PUBLISH_ID = "publish_id"

# The publish row's columns: what Store.publishes returns (purge.COLUMNS, plus the message ID and batch entry).
COLUMNS = ("row", "trace_id", "span_id", "start_ns", "time_ns", "service_name", "source", "operation", "queue",
           "message_id", "batch_entry_id", "client_id", "pid", "thread_name", "order_scope", "order_issued",
           "order_returned", "attributes")

# The packages' checks (21.3), applied again here: a key the server joins on is one a package could have written.
_PUBLISH_ID_RE = re.compile(r"[A-Za-z0-9-]{1,64}")
_MESSAGE_ID_RE = re.compile(r"[A-Za-z0-9-]{1,100}")
_TOPIC_ARN_RE = re.compile(r"arn:[A-Za-z0-9-]+:sns:[A-Za-z0-9-]+:[0-9]{12}:[A-Za-z0-9_.-]{1,256}")

# A message's receives can join many publishes only by accident (a re-used publish ID); a publish can reach many
# queues. Both lists are capped so one message's timeline stays one bounded read.
MAX_PUBLISHES = 20
MAX_REACHED = 100


class Keys(NamedTuple):
    envelope: frozenset  # {(topic_arn, sns_message_id)}
    publish_ids: frozenset

    def __bool__(self) -> bool:
        return bool(self.envelope or self.publish_ids)


NO_KEYS = Keys(frozenset(), frozenset())


def valid_topic_arn(v) -> bool:
    return isinstance(v, str) and _TOPIC_ARN_RE.fullmatch(v) is not None


def topic_name(arn: str) -> str:
    return arn.rsplit(":", 1)[-1]


def attributes(r) -> dict:
    """A stored row's span attributes (``attributes``, JSON), or {}."""
    try:
        raw = r["attributes"]
    except (IndexError, KeyError):
        return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    try:
        v = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        return {}
    return v if isinstance(v, dict) else {}


def _publish_id(v) -> Optional[str]:
    return v if isinstance(v, str) and _PUBLISH_ID_RE.fullmatch(v) else None


def receive_keys(r) -> tuple[Optional[tuple], Optional[str]]:
    """(envelope key or None, publish ID or None) of one receive row."""
    a = attributes(r)
    mid, arn = a.get(ENVELOPE_MESSAGE_ID), a.get(ENVELOPE_TOPIC_ARN)
    env = (arn, mid) if isinstance(mid, str) and _MESSAGE_ID_RE.fullmatch(mid) and valid_topic_arn(arn) else None
    return env, _publish_id(a.get(PUBLISH_ID))


def publish_keys(p) -> tuple[Optional[tuple], Optional[str]]:
    """(envelope key, publish ID or None) of one publish row."""
    a = attributes(p)
    arn = a.get(TOPIC_ARN)
    env = (arn, p["message_id"]) if valid_topic_arn(arn) and p["message_id"] else None
    return env, _publish_id(a.get(PUBLISH_ID))


def message_keys(rows: Iterable) -> Keys:
    """The keys a message's receives join publishes by. No publish IDs for a message with a send (21.5)."""
    rows = list(rows)
    env, pids = set(), set()
    for r in rows:
        if r["kind"] != "receive":
            continue
        e, p = receive_keys(r)
        if e is not None:
            env.add(e)
        if p is not None:
            pids.add(p)
    if any(r["kind"] == "send" for r in rows):
        pids = set()
    return Keys(frozenset(env), frozenset(pids))


def keys_of_publish(p) -> Keys:
    e, pid = publish_keys(p)
    return Keys(frozenset([e] if e else []), frozenset([pid] if pid else []))


def join_of(keys: Keys, p) -> list[str]:
    """How a message with ``keys`` joins publish row ``p``: a list of BY_ENVELOPE / BY_PUBLISH_ID, empty if not."""
    e, pid = publish_keys(p)
    out = []
    if e is not None and e in keys.envelope:
        out.append(BY_ENVELOPE)
    if pid is not None and pid in keys.publish_ids:
        out.append(BY_PUBLISH_ID)
    return out


def joined(keys: Keys, publishes: Iterable) -> list[tuple[Mapping, list[str]]]:
    """The publishes a message with ``keys`` joins, each with how, by (time_ns, row). ``publishes``: any rows."""
    out = [(p, j) for p in publishes if (j := join_of(keys, p))]
    return sorted(out, key=lambda x: (x[0]["time_ns"], x[0]["row"]))[:MAX_PUBLISHES]


def first_publish_ns(rows, publishes: Iterable) -> Optional[int]:
    """The time of the earliest of ``publishes`` (any publish rows) that a delivery straight to Lambda (section 29)
    with these ``rows`` joins, on its producer host's clock; None if it joins none, or is not such a delivery. Its
    first seen, on the timeline and in its summary (29.3: the publish is its send, QV-856, QV-894)."""
    rows = list(rows)
    if not rows or not is_delivery(rows[0]["mid"]):
        return None
    got = joined(message_keys(rows), publishes)
    return min(p["time_ns"] for p, _ in got) if got else None


def envelope_timestamp_ms(r) -> Optional[int]:
    v = attributes(r).get(ENVELOPE_TIMESTAMP_MS)
    if isinstance(v, str) and v.lstrip("-").isdigit():
        v = int(v)
    return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None


def delivery_ms(receives: list) -> Optional[int]:
    """SNS delivery time (21.5): the first receive's SentTimestamp minus its envelope Timestamp, in ms, both on AWS
    clocks; None without both. ``receives``: the message's receives, in time order."""
    if not receives:
        return None
    first = min(receives, key=lambda r: (r["receive_count"] or 0, r["time_ns"], r["row"]))
    ts = envelope_timestamp_ms(first)
    if ts is None or first["sent_ts_ms"] is None:
        return None
    return first["sent_ts_ms"] - ts


def arrived_from(receives: list) -> Optional[tuple[Mapping, str]]:
    """(the earliest receive carrying an envelope topic, that topic's ARN), or None."""
    for r in sorted(receives, key=lambda r: (r["time_ns"], r["row"])):
        e, _ = receive_keys(r)
        if e is not None:
            return r, e[0]
    return None


def as_row(p: Mapping) -> dict:
    """A publish row in the shape of a span row (store.py), for the timeline's order: kind ``publish``, no message,
    and a ``row`` below every span's and purge's (-(2^40) - row), so it never equals another step's."""
    out = {c: None for c in ("queue_url", "receipt_hmac", "key_id", "receive_count", "sent_ts_ms",
                             "first_receive_ts_ms", "dlq_source_arn", "result", "error_code", "visibility_timeout",
                             "outcome", "error_type", "faas_name", "faas_invocation_id", "mid", "mid_source",
                             "receive_row", "body_dropped", "body_id")}
    out.update({c: p[c] for c in COLUMNS})
    out["kind"] = KIND
    out["row"] = -(1 << 40) - int(p["row"])
    return out


# ---- SNS delivered straight to a Lambda function (contract revision 3.8, section 29) ----------------------------
# Such a message is one subscription's delivery of one SNS message, keyed by delivery_key (systems.py): its receives
# are the wrapper's ``sns.deliver`` spans, one per attempt, and its outcomes the ``sns.outcome`` spans. SNS invokes the
# function asynchronously, so Lambda retries a failed attempt (2 more times by default, MaximumRetryAttempts 0 to 2)
# and then discards the event unless the function has an on-failure destination or a dead-letter queue. Trailbeam
# does not read those settings.

PROCESSED = "processed"                 # the latest attempt's handler returned
FAILED = "failed"                       # the latest attempt failed, and fewer than DEFAULT_ATTEMPTS were seen
PROBABLY_DROPPED = "probably_dropped"   # DEFAULT_ATTEMPTS or more attempts seen, the latest failed
STATES = (PROCESSED, FAILED, PROBABLY_DROPPED)
DEFAULT_ATTEMPTS = 3  # the first attempt and Lambda's default 2 retries of an asynchronous invocation


SUBSCRIPTION_ARN = "trailbeam.sns.subscription_arn"  # on both spans of a delivery (29.1, 29.2), when valid
_SUBSCRIPTION_ID_RE = re.compile(r"[A-Za-z0-9-]{1,100}")
_FUNCTION_NAME_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")


def subscription_id(topic_arn: str, subscription_arn) -> Optional[str]:
    """The subscription's ID, the last ``:`` field of a subscription ARN that is ``<topic ARN>:<ID>``; else None."""
    if not isinstance(subscription_arn, str) or not subscription_arn.startswith(topic_arn + ":"):
        return None
    sid = subscription_arn[len(topic_arn) + 1:]
    return sid if _SUBSCRIPTION_ID_RE.fullmatch(sid) else None


def delivery_key(message_id, topic_arn: str, subscription_arn, function_name) -> Optional[str]:
    """The key of one subscription's delivery of an SNS message to a Lambda function (section 29.3), or None when the
    span names neither a valid subscription nor a valid function. SNS gives every subscriber of a topic the same
    MessageId, so the MessageId alone would merge the deliveries to every function on the topic (QV-844):

    - ``~aws.sns~<subscription ID>:<MessageId>`` with a valid ``trailbeam.sns.subscription_arn``;
    - else ``~aws.sns~<topic ARN>:<faas.name>:<MessageId>``: the function on that topic, the account ID included.

    ``topic_arn`` is a valid topic ARN. The MessageId is last and has no ``:``, so it is what follows the last ``:``."""
    if not isinstance(message_id, str) or _MESSAGE_ID_RE.fullmatch(message_id) is None:
        return None
    sid = subscription_id(topic_arn, subscription_arn)
    if sid is not None:
        return systems.message_key(systems.SNS, f"{sid}:{message_id}")
    if isinstance(function_name, str) and _FUNCTION_NAME_RE.fullmatch(function_name):
        return systems.message_key(systems.SNS, f"{topic_arn}:{function_name}:{message_id}")
    return None


def is_delivery(mid: Optional[str]) -> bool:
    """The message is an SNS delivery straight to a Lambda function (section 29), not an SQS message."""
    return systems.system_of(mid) == systems.SNS


def attempt_outcomes(rows) -> dict:
    """receive row ID -> the outcome row of that attempt, for the receives that have one. ``rows``: the message's
    rows sorted by (time_ns, row). An outcome belongs to the latest receive with its ``faas_invocation_id`` that is not
    after it, so the pairing holds whether or not Lambda reuses the request ID on a retry (not verified, 29.4)."""
    out: dict = {}
    last_receive: dict = {}
    for r in rows:
        inv = r["faas_invocation_id"]
        if r["kind"] == "receive":
            last_receive[inv] = r["row"]
        elif r["kind"] == "outcome" and inv in last_receive and last_receive[inv] not in out:
            out[last_receive[inv]] = r
    return out


def delivery_state(attempts: int, latest_outcome: Optional[str], waiting: bool) -> str:
    """The ``state`` of an SNS delivery: ``processing`` while the latest attempt has no outcome and the Lambda timeout
    has not passed (``waiting``), else PROCESSED, FAILED or PROBABLY_DROPPED. An attempt with no outcome after the
    timeout failed (Lambda retries a timeout like an error)."""
    if latest_outcome == "success":
        return PROCESSED
    if waiting:
        return "processing"
    return PROBABLY_DROPPED if attempts >= DEFAULT_ATTEMPTS else FAILED


def delivery_notice(state: str, attempts: int) -> Optional[dict]:
    if state == PROBABLY_DROPPED:
        return {"code": "sns_probably_dropped", "message":
                f"The function failed {attempts} attempts at this SNS message, the latest included. Lambda tries an "
                f"asynchronous invocation {DEFAULT_ATTEMPTS} times by default and then discards the event, unless the "
                f"function has an on-failure destination or a dead-letter queue. Trailbeam does not read the "
                f"function's settings, so the message was probably dropped unless one of those is set."}
    if state == FAILED:
        return {"code": "sns_attempt_failed", "message":
                f"The latest attempt failed ({attempts} seen). By default Lambda retries an asynchronous invocation "
                f"twice, about 1 and then 2 minutes later. If the function allows fewer retries, or the event's "
                f"maximum age has passed, Lambda discarded it instead, unless the function has an on-failure "
                f"destination or a dead-letter queue."}
    return None
