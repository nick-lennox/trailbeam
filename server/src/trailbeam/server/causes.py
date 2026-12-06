"""Why messages didn't finish, grouped by cause: the Needs attention page's groups (QV-367).

A port of the hosted app's ``lib/app/causes.ts`` (design QV-195), kept to the same rules and the same group shape,
so the shared Needs attention view in ``@trailbeam/ui`` reads either. ``ui/test/fixtures/causes-parity.json`` holds
timelines and the groups both must make of them: ``python/tests/server/test_causes.py`` checks this module against
it, and the app checks its own against the same file (it gets it as ``@trailbeam/ui/fixtures/causes-parity.json``).

One classifier, :func:`cause_of`, gives each unfinished message one signature: what went wrong on its latest
delivery that shows a failure. :func:`group` folds those into groups::

    key = v1 | source queue key | consumer | signature      id = the first 12 hex characters of its sha256

The outcome (dead-lettered, stuck, filtered) is not in the key, so one bug leaving some messages retrying and some
in the dead-letter queue is one row. A group's outcome is its worst one.

Self-hosted Trailbeam has spans only. The rules that need the AWS account's records (an event filter's drop from
CloudTrail, a timeout or out-of-memory from the function's log) are kept, so the port stays whole, but no timeline
the server builds has the ``aws_step`` events they read. Nor does the server know FIFO message groups or queues'
visibility timeouts: no message is FIFO-blocked here, and a received, undeleted message's timer is SQS's default,
which the group's ``why`` says.

Nothing is stored: :func:`read_unfinished` works the groups out at read time from the stuck messages.

An SNS delivery straight to a Lambda function (sns.py, contract section 29) and a Kinesis record (kinesis.py) are on
no queue and have no delete: they are unfinished until ``processed`` (QV-919). Each classified one carries ``via``
(``sns`` or ``kinesis``; an SQS item has no such field, so it keeps the app's shape). A delivery's failure is
classified by the rules above, its title saying it is an SNS delivery that Lambda may retry, or probably dropped
after DEFAULT_ATTEMPTS attempts. A record is decided by its latest attempt only, as Lambda retries a shard from its
checkpoint: ``shard_blocked`` when it keeps failing there (``blocking_shard``), its failure when it will be retried,
``behind_failure`` when it succeeded but an earlier record of its batch failed, and ``never_received`` (put, never
delivered) when no attempt was seen. :func:`group` then joins a never-delivered record to the ``shard_blocked`` group
of a record before it in its shard (QV-940): it waits behind that record, and is not missing a consumer.

Triage (triage.py) needs to know when each message's failure reached the server: a classified message carries the
``seq`` of the span that decided its cause (store.next_seq; NaN when not known: a span stored before the server kept
it, or AWS-side evidence it has no time of storing for), and a group its ``arrivals``, one ``{mid, seq, ms, version}``
per message (arrivals.ts in the app). As in the app, both stay on the server: :func:`public` leaves them out.
"""
from __future__ import annotations

import functools
import hashlib
import math
import re
from datetime import datetime, timezone
from typing import Callable, Iterable, Optional
from urllib.parse import unquote, urlsplit

from . import kinesis, purge, queues, sns, summary, systems, timeline
from .systems import RABBITMQ

KEY_VERSION = "v1"
UNFINISHED_LIMIT = 5000
MAX_FINGERPRINTS = 10  # more error texts than this for one (queue, consumer, exception class) merge into one group
DEFAULT_VISIBILITY_S = 30  # SQS's default visibility timeout, for a queue whose own isn't known
EXAMPLES = 50

NAN = float("nan")

BASIS = {
    "filter": "CloudTrail", "fn_timeout": "function logs", "fn_oom": "function logs", "exc": "spans",
    "invalid_batch_response": "spans", "reported_failure": "spans", "no_outcome": "inferred", "delete_failed": "spans",
    "not_deleted": "inferred", "in_flight": "spans", "fifo_blocked": "inferred", "never_received": "inferred",
    "shard_blocked": "spans", "behind_failure": "spans",
}

WHY = {
    "no_outcome": "A Lambda receive with no outcome within the Lambda timeout: the invocation most likely timed out or "
                  "ran out of memory.",
    "not_deleted": "The consumer received it and no delete or outcome followed before its visibility timeout ran out, "
                   "so SQS makes it visible again.",
    "fifo_blocked": "SQS delivers a FIFO group's messages in order, and an earlier message of the same group hasn't "
                    "finished.",
    "never_received": "No instrumented consumer reported a receive. A consumer without Trailbeam, or none at all, may "
                      "be reading the queue.",
}

# A RabbitMQ message (QV-307): no visibility timeout exists. An unacked delivery stays with its consumer until the
# consumer settles it, its channel closes or consumer_timeout passes (each a step of its own on the timeline), so a
# received, unsettled RabbitMQ message is in flight, from its spans, and is never not_deleted.
AMQP_WHY = {
    "in_flight": "RabbitMQ keeps an unacked delivery with its consumer until the consumer sends basic.ack, basic.nack "
                 "or basic.reject, its channel closes, or consumer_timeout passes.",
    "never_received": "No instrumented consumer reported a delivery. A consumer without Trailbeam, or none at all, "
                      "may be reading the queue.",
}


def amqp_cause_label(kind: str, consumer: str) -> Optional[str]:
    """A RabbitMQ message's cause title, where it differs from SQS's (cause_label)."""
    if kind == "in_flight":
        return f"{_who(consumer)} has the delivery and hasn't acked it (basic.ack)"
    if kind == "never_received":
        return "Published, never delivered to an instrumented consumer (inferred)"
    return None


# SNS to Lambda and Kinesis (QV-919): what Lambda does next, which Trailbeam can't see (it doesn't read the function's
# or the event source mapping's settings). A group's ``why``, so the Issues page doesn't explain them by SQS.
SNS_WHY = ("SNS invokes the function asynchronously, so Lambda retries a failed attempt, by default twice (about 1 "
           "and then 2 minutes later), then discards the event unless the function has an on-failure destination or "
           "a dead-letter queue. Trailbeam doesn't read those settings.")
SNS_DROPPED_WHY = (f"Where the function failed {sns.DEFAULT_ATTEMPTS} or more attempts at an SNS message, the "
                   f"latest included. Lambda tries an asynchronous invocation {sns.DEFAULT_ATTEMPTS} times by default "
                   f"and then discards the event unless the function has an on-failure destination or a dead-letter "
                   f"queue, which Trailbeam doesn't read: probably dropped.")
KINESIS_WHY = {
    "shard_blocked": "The function failed this record at its shard's checkpoint again and again. Lambda processes a "
                     "shard in order, so no later record of the shard (with a ParallelizationFactor above 1, at least "
                     "none with its partition key) is processed until it succeeds, the event source mapping's retries run out or "
                     "the record expires. Trailbeam doesn't read those settings.",
    "behind_failure": "The function handled this record, but an earlier record of its batch failed. Lambda checkpoints "
                      "a batch at its lowest failed record and delivers every record from there again.",
    "never_received": "The record was put to the stream and no instrumented Lambda function has reported a delivery "
                      "of it. A consumer without Trailbeam, or none at all, may be reading the stream, or its event "
                      "source mapping may be behind or disabled.",
}
# QV-940: a never-delivered record later in a blocked shard than the blocking record waits behind it (group())
KINESIS_WAITING_WHY = ("{n} of these records {were} put to the shard after the blocking record and {have} not been "
                       "delivered: {they} waiting behind it (inferred; with a ParallelizationFactor above 1, Lambda only "
                       "promises that the records with its partition key wait).")


def kinesis_waiting_why(n: int) -> str:
    """KINESIS_WAITING_WHY said for ``n`` records."""
    one = n == 1
    return KINESIS_WAITING_WHY.format(n=n, were="was" if one else "were", have="has" if one else "have",
                                      they="it is" if one else "they are")
KINESIS_RETRY_WHY = ("Lambda checkpoints a Kinesis batch at its lowest failed record and delivers the record again, "
                     "until it succeeds, the event source mapping's retries run out or it expires. Trailbeam doesn't "
                     "read those settings.")


def via_label(kind: str, consumer: str, base: str, via: str, dropped: int, count: int,
              error_type: Optional[str]) -> str:
    """The title of an SNS-to-Lambda or Kinesis cause (``via``): the SQS one (``base``) said for where it happened.
    ``dropped``: how many of the group's ``count`` SNS deliveries were probably dropped."""
    who = _who(consumer)
    if kind == "in_flight":
        return f"{who} is still running it (Lambda invocation in progress)"
    inferred = base.endswith(" (inferred)")
    base = base[:-len(" (inferred)")] if inferred else base
    note = "inferred; " if inferred else ""
    if via == "sns":
        what = ("probably dropped" if dropped == count else "Lambda may retry" if not dropped
                else f"{dropped} probably dropped, the rest Lambda may retry")
        return f"{base} ({note}SNS delivery, {what})"
    if kind == "shard_blocked":
        return f"Kinesis shard blocked by {who}" + (f", which raised {error_type}" if error_type else "")
    if kind == "behind_failure":
        return f"Held back by an earlier failed record in {who}'s batch (Kinesis, Lambda will retry)"
    if kind == "never_received":
        return "Put to the stream, never delivered to an instrumented function (inferred)"
    return f"{base} ({note}Kinesis, Lambda will retry)"


def via_why(kind: str, via: str, dropped: int, count: int, why: Optional[str], waiting: int = 0) -> Optional[str]:
    """The ``why`` of an SNS-to-Lambda or Kinesis cause: what Lambda does next, after the SQS one's (``why``) if any.
    ``waiting``: how many of a ``shard_blocked`` group's records are never-delivered ones waiting behind it."""
    if kind == "in_flight":
        return why
    if via == "sns":
        extra = SNS_DROPPED_WHY if dropped == count else SNS_WHY if not dropped else f"{SNS_WHY} {SNS_DROPPED_WHY}"
    else:
        extra = KINESIS_WHY.get(kind, KINESIS_RETRY_WHY)
        if waiting:
            extra = f"{extra} {kinesis_waiting_why(waiting)}"
    return f"{why} {extra}" if why and kind not in KINESIS_WHY else extra


ASSUMED_VISIBILITY = (f"The queue's visibility timeout wasn't read from AWS, so SQS's default of {DEFAULT_VISIBILITY_S} s "
                      "was assumed for when the message becomes visible again.")

EARLIER = {
    "fn_timeout": "timed out", "fn_oom": "ran out of memory", "exc": "raised an exception",
    "invalid_batch_response": "invalid batch response", "reported_failure": "reported failed", "no_outcome": "no outcome",
    "delete_failed": "delete failed",
}

FAILED = {"fn_timeout", "fn_oom", "exc", "invalid_batch_response", "reported_failure", "no_outcome", "delete_failed",
          "shard_blocked"}
RANK = ["dead_lettered", "stuck", "filtered"]


def worse(a: str, b: str) -> str:
    return a if RANK.index(a) <= RANK.index(b) else b


def cause_id(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()[:12]


# ---- where a queue lives (the app's lib/app/queue-url.ts) -------------------------------------------------

_REGION = re.compile(r"(?:^|\.)((?:[a-z]{2}(?:-gov|-iso[a-z]?)?)-[a-z]+-\d+)(?=\.|$)", re.ASCII)


def parse_queue_url(url: Optional[str]) -> Optional[dict]:
    """``https://sqs.<region>.amazonaws.com/<account>/<name>`` (and the older, VPC endpoint, China and emulator
    forms) as its name, account and region; None if it isn't a URL with a path."""
    if not url:
        return None
    try:
        u = urlsplit(url)
        host = (u.hostname or "").lower()
    except ValueError:
        return None
    if not u.scheme or not u.netloc:
        return None
    parts = [p for p in u.path.split("/") if p]
    if not parts:
        return None
    before = parts[-2] if len(parts) > 1 else None
    account = before if before and re.fullmatch(r"\d{12}", before, re.ASCII) else None
    m = _REGION.search(host)
    region = m.group(1) if m else ("us-east-1" if host == "queue.amazonaws.com" else None)
    return {"name": unquote(parts[-1]), "account": account, "region": region}


def queue_key(name: str, url: Optional[str]) -> str:
    """The key a queue is grouped under: account, region and name where the URL gives them, else the URL or name."""
    p = parse_queue_url(url)
    if p and p["account"]:
        return f"{p['account']}/{p['region'] or ''}/{name}"
    return url or name


# ---- the error-text fingerprint (design section 3.2) ------------------------------------------------------

_PRINT = [
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I | re.A), "<uuid>"),
    (re.compile(r"\b(?=[0-9a-f]*[a-f])(?=[0-9a-f]*\d)[0-9a-f]{8,}\b", re.I | re.A), "<hex>"),
    (re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?\b", re.A), "<time>"),
    (re.compile(r"\b\d{1,2}:\d{2}:\d{2}(?:\.\d+)?\b", re.A), "<time>"),
    (re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+", re.A), "<email>"),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", re.A), "<ip>"),
    (re.compile(r"(?<![\w<])[-+]?\d+(?:\.\d+)?(?:ms|s|kb|mb|gb|b|%)?(?![\w>])", re.I | re.A), "<n>"),
]
_SPACE = re.compile(r"\s+")


def fingerprint(text: Optional[str]) -> str:
    """The error text with what varies per event replaced, so the same failure reads the same. Quoted strings stay."""
    if not text:
        return ""
    for rx, to in _PRINT:
        text = rx.sub(to, text)
    return _SPACE.sub(" ", text).strip()[:200]


def _class_part(error_type: str) -> str:
    """An exception class as a key part: ``%``, ``:`` and ``|`` percent-encoded, so the class ends at the first ``:``
    and ``exc:Err:*`` is never a prefix of another class's key, as it was of ``Err:Timeout``'s (QV-702). A class
    without those characters keeps the key it had."""
    return error_type.replace("%", "%25").replace(":", "%3A").replace("|", "%7C")


def exc_signature(error_type: str, text: Optional[str]) -> str:
    """The signature of an exception: ``exc:<class>:<fingerprint>``. An error text whose fingerprint is ``*`` is
    written ``<*>``, so no text has the merged form's signature (:func:`merged_signature`) (QV-702)."""
    fp = fingerprint(text)
    return f"exc:{_class_part(error_type)}:{'<*>' if fp == '*' else fp}"


def merged_signature(error_type: str) -> str:
    """The signature of all of one exception class's error texts, merged: ``exc:<class>:*``."""
    return f"exc:{_class_part(error_type)}:*"


# ---- the classifier (design section 3) --------------------------------------------------------------------

def _iso_ms(v) -> float:
    if not isinstance(v, str):
        return NAN
    try:
        dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        return NAN
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return float(math.floor(dt.timestamp() * 1000 + 1e-6))


def _end_ms(e: Optional[dict]) -> float:
    if not e or not e.get("end_unix_nano"):
        return NAN
    return float(int(str(e["end_unix_nano"])) // 1_000_000)


def _svc(e: Optional[dict]) -> str:
    return str(((e or {}).get("consumer") or {}).get("service_name") or "")


def _ver(e: Optional[dict]) -> Optional[str]:
    return ((e or {}).get("consumer") or {}).get("service_version")


def _finite(x) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x)


def cause_of(t: dict, now_ms: float, *, visibility_s: Optional[dict] = None, queue_url: Optional[str] = None,
             tenant: Optional[str] = None, group_id: Optional[str] = None,
             seq_of: Optional[Callable[[str], Optional[float]]] = None) -> dict:
    """The cause of one unfinished message, from its timeline (timeline.build). The latest delivery that shows a
    failure decides; with none, the latest delivery; never received, the send. A FIFO message blocked behind an
    earlier one comes out as never_received here: :func:`group` tells the two apart. ``seq_of``: a span ID's seq,
    for the ``seq`` of the event that decided it (NaN without one)."""
    evs = t["events"]
    source = str(t["source_queue"])
    mid = str(t["message_id"])
    via = "sns" if sns.is_delivery(mid) else "kinesis" if kinesis.is_record(mid) else None
    base = {
        "mid": str(t["message_id"]), "queue": source, "queueKey": queue_key(source, queue_url), "tenant": tenant,
        "group": group_id, "errorType": None, "errorCode": None, "fn": None, "error": None, "earlier": [],
        "dlqInferred": t.get("dead_letter_queue_move") == "not_seen_on_dlq_yet" and not t.get("in_dead_letter_queue"),
        "deliveries": int(t.get("deliveries") or 0), "version": None,
        # only on a RabbitMQ message's, so an SQS item keeps the app's shape (contract fixture)
        **({"amqp": True} if t.get("system") == RABBITMQ else {}),
        # only on an SNS-to-Lambda delivery's or a Kinesis record's (QV-919), for the same reason
        **({"via": via} if via else {}),
        **({"dropped": t.get("state") == sns.PROBABLY_DROPPED} if via == "sns" else {}),
    }
    outcome = "dead_lettered" if t.get("in_dead_letter_queue") or t.get("dead_letter_queue_move") else "stuck"

    def arrived(e: Optional[dict]) -> float:
        """When the event that decided it reached the server: its span's seq, or for AWS-side evidence the time AWS
        recorded it, in seq units (arrivals.ts in the app)."""
        if not e:
            return NAN
        if e.get("type") == "aws_step":
            ms = _iso_ms(e.get("time"))
            return ms * 1000 if _finite(ms) else NAN
        sid = (e.get("span") or {}).get("span_id")
        got = seq_of(sid) if seq_of is not None and isinstance(sid, str) else None
        return NAN if got is None else got

    def make(kind: str, sig: str, consumer: str, evidence_ms: float, from_: Optional[dict] = None, **extra) -> dict:
        return {**base, "kind": kind, "signature": sig, "consumer": consumer, "outcome": outcome,
                "evidenceMs": evidence_ms, "earlier": [], "seq": arrived(from_), **extra}

    # 1: removed by an event filter, from CloudTrail
    drop = next((e for e in evs if e.get("type") == "aws_step" and e.get("aws_kind") == "filter_drop"), None)
    if drop:
        fn = str(drop.get("function_name") or "")
        return {**make("filter", f"filter:{fn}", fn, _iso_ms(drop.get("time")), drop, fn=fn), "outcome": "filtered"}

    receives = sorted((e for e in evs if e.get("type") == "received"), key=lambda e: e.get("delivery") or 0)

    def failures(r: dict) -> list:
        """The failure signals of one delivery, most specific first (rules 2 to 8)."""
        d = r.get("delivery")
        on = [e for e in evs if e.get("delivery") == d]
        c, v = _svc(r), _ver(r)
        out = []
        for s in on:
            if s.get("type") == "aws_step" and s.get("aws_kind") in ("timeout", "out_of_memory"):
                fn = str(s["function_name"]) if s.get("function_name") is not None else c
                kind = "fn_timeout" if s["aws_kind"] == "timeout" else "fn_oom"
                out.append(make(kind, f"{kind}:{fn}", fn, _iso_ms(s.get("time")), s, fn=fn))
        for x in on:
            if x.get("type") != "lambda_outcome" or x.get("outcome") == "success":
                continue
            if x.get("outcome") == "failed_exception":
                typ = str(x["error_type"]) if x.get("error_type") is not None else "Error"
                text = x.get("error_message") if isinstance(x.get("error_message"), str) else None
                out.append(make("exc", exc_signature(typ, text), c, _end_ms(x), x, errorType=typ, error=text))
            elif x.get("outcome") == "failed_invalid_response":
                out.append(make("invalid_batch_response", "invalid_batch_response", c, _end_ms(x), x))
            else:
                out.append(make("reported_failure", "reported_failure", c, _end_ms(x), x))
        if not out:
            for x in on:
                if x.get("type") == "lambda_invocation_ended_without_outcome":
                    out.append(make("no_outcome", "no_outcome", c, _end_ms(r), r))
        for x in on:
            if x.get("type") == "deleted" and x.get("result") != "ok":
                code = str(x["error_code"]) if x.get("error_code") is not None else "unknown"
                out.append(make("delete_failed", f"delete_failed:{code}", c, _end_ms(x), x, errorCode=code))
        for x in out:
            x["version"] = v
        return out

    if via == "kinesis" and receives and t.get("state") != "processing":
        # Lambda retries a shard from its checkpoint: the latest attempt decides, an earlier failure is history
        latest = receives[-1]
        f = failures(latest)
        earlier = [g[0]["kind"] for g in (failures(r) for r in receives[:-1]) if g]
        if t.get("state") == kinesis.BLOCKING_SHARD:
            at = f[0] if f else make("no_outcome", "", _svc(latest), _end_ms(latest), latest, version=_ver(latest))
            return {**at, "kind": "shard_blocked", "signature": "shard_blocked", "earlier": earlier}
        if f:
            return {**f[0], "earlier": earlier}
        return {**make("behind_failure", "behind_failure", _svc(latest), _end_ms(latest), latest, version=_ver(latest)),
                "earlier": earlier}

    for i in range(len(receives) - 1, -1, -1):
        f = failures(receives[i])
        if f:
            decided = f[0]
            decided["earlier"] = [g[0]["kind"] for g in (failures(r) for r in receives[:i]) if g]
            return decided

    if receives:
        latest = receives[-1]
        c = _svc(latest)
        v = _ver(latest)
        # 9 and 10: received, not settled. Its timer is the queue's visibility timeout, or the last accepted change
        changes = [e for e in evs if e.get("type") == "visibility_changed" and e.get("delivery") == latest.get("delivery")
                   and e.get("result") == "ok"]
        change = changes[-1] if changes else None
        from_ms = _end_ms(change) if change else _end_ms(latest)
        vts = change.get("visibility_timeout_s") if change else None
        known = vts if isinstance(vts, (int, float)) and not isinstance(vts, bool) else (visibility_s or {}).get(
            str(latest.get("queue")))
        vt = DEFAULT_VISIBILITY_S if known is None else known
        # a Lambda invocation still running is in flight whatever the timer says
        if t.get("state") == "processing" or base.get("amqp") or via:
            return make("in_flight", "in_flight", c, _end_ms(latest), latest, version=v)
        extra = {"version": v, **({"assumedVisibility": True} if known is None else {})}
        if now_ms < from_ms + vt * 1000:
            return make("in_flight", "in_flight", c, _end_ms(latest), latest, **extra)
        return make("not_deleted", "not_deleted", c, _end_ms(latest), latest, **extra)

    # 12: never received (11, FIFO-blocked, is decided in group())
    send = next((e for e in evs if e.get("type") == "sent"), None)
    return make("never_received", "never_received", "", _end_ms(send) if send else _iso_ms(t.get("first_seen")), send)


# ---- labels (design section 4) ----------------------------------------------------------------------------

def _cut(s: str, n: int) -> str:
    return s[:n - 1] + "…" if len(s) > n else s


def _who(c: str) -> str:
    return c or "An unnamed consumer"


def cause_label(kind: str, consumer: str, fn: Optional[str], error_type: Optional[str], first_error: Optional[str],
                error_code: Optional[str], group_id: Optional[str], merged: int) -> str:
    """The title of a cause, from its kind and what its key holds. Inferred ones say so in the text."""
    f = fn or consumer or "The function"
    if kind == "filter":
        whose = f"{fn}'s" if fn else "a Lambda trigger's"
        return f"Removed by {whose} event filter. The function never ran"
    if kind == "fn_timeout":
        return f"{f} timed out (Lambda's log)"
    if kind == "fn_oom":
        return f"{f} ran out of memory (Lambda's log)"
    if kind == "exc":
        if merged:
            return f"{_who(consumer)} raised {error_type} ({merged} different messages)"
        if first_error:
            return f"{_who(consumer)} raised {error_type}: {_cut(first_error, 120)}"
        return f"{_who(consumer)} raised {error_type}"
    if kind == "invalid_batch_response":
        return f"{_who(consumer)} returned a batchItemFailures ID that isn't in the batch, so Lambda failed the whole batch"
    if kind == "reported_failure":
        return f"{_who(consumer)} reported the message in batchItemFailures"
    if kind == "no_outcome":
        return f"{_who(consumer)}: no outcome within the Lambda timeout, most likely a timeout or out of memory (inferred)"
    if kind == "delete_failed":
        return f"{_who(consumer)}'s DeleteMessage failed: {error_code}"
    if kind == "not_deleted":
        return f"{_who(consumer)} received it and didn't delete it before its visibility timeout ran out (inferred)"
    if kind == "in_flight":
        return f"{_who(consumer)} received it over 5 minutes ago and hasn't deleted it yet"
    if kind == "fifo_blocked":
        return f"Not received: an earlier message in FIFO group {group_id} hasn't finished (inferred)"
    return "Sent, never received by an instrumented consumer (inferred)"


# ---- grouping (design sections 3.1, 5 and 6.2 step 4) -----------------------------------------------------

def _js_num(a: float) -> float:
    """A JavaScript comparator's NaN, which Array.prototype.sort takes as 0."""
    return 0 if math.isnan(a) else a


def group(items: list, first_seen_ms: Optional[dict] = None, assign: Optional[dict] = None,
          keep: Optional[Callable[[dict], bool]] = None) -> list:
    """Folds classified messages into groups, worst outcome first, then the most messages. A never-received message
    on a FIFO queue whose group has an earlier unfinished message becomes fifo_blocked; more than MAX_FINGERPRINTS
    error texts for one (queue, consumer, exception class) merge into one group. ``assign``, when given, gets each
    message ID's group id; ``keep`` narrows the messages after the FIFO check."""
    first_seen_ms = first_seen_ms or {}

    def at_of(x):
        return first_seen_ms.get(x["mid"], x["evidenceMs"])

    blockers = _shard_blockers(items)
    fifo_first: dict = {}
    for x in items:
        if not x.get("group") or not x["queue"].endswith(".fifo"):
            continue
        k = (x["queueKey"], x["group"])
        fifo_first[k] = min(fifo_first.get(k, math.inf), at_of(x))
    all_ = []
    for x in items:
        if x["kind"] == "never_received" and x.get("group") and x["queue"].endswith(".fifo"):
            first = fifo_first.get((x["queueKey"], x["group"]))
            if first is not None and first < at_of(x):
                x = {**x, "kind": "fifo_blocked", "signature": f"fifo_blocked:{x['group']}"}
        elif x["kind"] == "never_received" and x.get("via") == "kinesis":
            x = _behind_blocker(x, blockers)
        all_.append(x)
    if keep is not None:
        all_ = [x for x in all_ if keep(x)]

    prints: dict = {}
    for x in all_:
        if x["kind"] == "exc":
            prints.setdefault((x["queueKey"], x["consumer"], x["errorType"]), set()).add(x["signature"])

    def merged(x) -> bool:
        return x["kind"] == "exc" and len(prints.get((x["queueKey"], x["consumer"], x["errorType"]), ())) > MAX_FINGERPRINTS

    out: dict = {}
    for x in all_:
        sig = merged_signature(x["errorType"]) if merged(x) else x["signature"]
        key = f"{KEY_VERSION}|{x['queueKey']}|{x['consumer']}|{sig}"
        g = out.get(key)
        if g is None:
            g = {"id": cause_id(key), "key": key, "kind": x["kind"], "signature": sig, "label": "",
                 "basis": BASIS[x["kind"]], "inferred": BASIS[x["kind"]] == "inferred",
                 "why": (AMQP_WHY if x.get("amqp") else WHY).get(x["kind"]),
                 "queue": x["queue"], "queueKey": x["queueKey"], "consumer": x["consumer"], "outcome": x["outcome"],
                 "count": 0, "counts": {"dead_lettered": 0, "stuck": 0, "filtered": 0}, "dlqInferred": 0,
                 "firstMs": math.inf, "lastMs": -math.inf, "times": [], "tenants": [], "sampleError": None,
                 "sampleMid": x["mid"], "examples": [], "earlier": [], "retrying": 0, "versions": [], "arrivals": [],
                 "_first": (math.inf, None), "_x": x, "_earlier": {}, "_versions": {}, "_dropped": 0,
                 "_waiting": 0}
            out[key] = g
        g["count"] += 1
        g["counts"][x["outcome"]] += 1
        if x.get("dropped"):
            g["_dropped"] += 1
        if x.get("waiting"):
            g["_waiting"] += 1
        if x["dlqInferred"] and x["outcome"] == "dead_lettered":
            g["dlqInferred"] += 1
        if x["outcome"] == "stuck" and x["kind"] in FAILED and x["deliveries"] >= 2:
            g["retrying"] += 1
        g["outcome"] = worse(g["outcome"], x["outcome"])
        ms = x["evidenceMs"] if _finite(x["evidenceMs"]) else NAN
        if _finite(ms):
            g["times"].append(ms)
            if ms < g["firstMs"]:
                g["firstMs"] = ms
            if ms >= g["lastMs"]:
                g["lastMs"] = ms
                g["sampleMid"] = x["mid"]
                if x["error"]:
                    g["sampleError"] = x["error"]
            if x["error"] and ms < g["_first"][0]:
                g["_first"] = (ms, x["error"])
        if x["error"] and not g["sampleError"]:
            g["sampleError"] = x["error"]
        if x["tenant"] and x["tenant"] not in g["tenants"]:
            g["tenants"].append(x["tenant"])
        # in flight or not deleted only by the assumed default timer: an inference, and the reason says so
        if x.get("assumedVisibility") and ASSUMED_VISIBILITY not in (g["why"] or ""):
            g["basis"], g["inferred"] = "inferred", True
            g["why"] = f"{g['why']} {ASSUMED_VISIBILITY}" if g["why"] else ASSUMED_VISIBILITY
        if x["version"] is not None:
            v = g["_versions"].setdefault(x["version"], {"version": x["version"], "count": 0, "firstMs": NAN, "lastMs": NAN})
            v["count"] += 1
            if _finite(ms):
                if not ms >= v["firstMs"]:
                    v["firstMs"] = ms
                if not ms <= v["lastMs"]:
                    v["lastMs"] = ms
        g["examples"].append(x["mid"])
        g["arrivals"].append({"mid": x["mid"], "seq": x.get("seq", NAN), "ms": ms, "version": x["version"]})
        if assign is not None:
            assign[x["mid"]] = g["id"]
        for k in x["earlier"]:
            g["_earlier"][k] = g["_earlier"].get(k, 0) + 1

    at = {x["mid"]: x["evidenceMs"] for x in all_}
    groups = []
    for g in out.values():
        first, x, earlier, versions = g.pop("_first"), g.pop("_x"), g.pop("_earlier"), g.pop("_versions")
        dropped = g.pop("_dropped")  # SNS: how many of the group's deliveries were probably dropped
        waiting = g.pop("_waiting")  # Kinesis: how many of the group's records wait behind the blocking one
        n = len(prints.get((x["queueKey"], x["consumer"], x["errorType"]), ())) if g["signature"].endswith(":*") else 0
        g["label"] = (x.get("amqp") and amqp_cause_label(g["kind"], g["consumer"])) or cause_label(
            g["kind"], g["consumer"], x["fn"], x["errorType"], None if n else first[1], x["errorCode"], x.get("group"), n)
        if x.get("via"):
            g["label"] = via_label(g["kind"], g["consumer"], g["label"], x["via"], dropped, g["count"], x["errorType"])
            g["why"] = via_why(g["kind"], x["via"], dropped, g["count"], g["why"], waiting)
        if not _finite(g["firstMs"]):
            g["firstMs"] = g["lastMs"] = NAN
        # newest evidence first, for the examples
        g["examples"] = sorted(g["examples"], key=functools.cmp_to_key(
            lambda a, b: _js_num(at.get(b, 0) - at.get(a, 0))))[:EXAMPLES]
        g["earlier"] = sorted(({"what": EARLIER.get(k, k), "n": c} for k, c in earlier.items()), key=lambda e: -e["n"])
        # first seen first; a version with no evidence time last, then by name
        g["versions"] = sorted(versions.values(), key=lambda v: (v["firstMs"] if _finite(v["firstMs"]) else math.inf,
                                                                 v["version"]))
        groups.append(g)
    return sorted(groups, key=functools.cmp_to_key(_by_rank))


def _record_place(mid: str) -> Optional[tuple]:
    """(stream, shard ID, sequence number as an int) of a Kinesis record's key (kinesis.record_key); None if it
    doesn't parse. Neither a stream name nor a shard ID holds a ``:`` (kinesis.valid_stream, valid_shard)."""
    parts = systems.split(mid)[1].split(":")
    if len(parts) != 3 or not kinesis.valid_sequence(parts[2]):
        return None
    return parts[0], parts[1], int(parts[2])


def _shard_blockers(items: list) -> dict:
    """The ``shard_blocked`` records of each Kinesis shard, (queueKey, stream, shard) -> [(sequence number, item)],
    lowest sequence number first."""
    out: dict = {}
    for x in items:
        if x["kind"] == "shard_blocked" and x.get("via") == "kinesis" and (p := _record_place(x["mid"])):
            out.setdefault((x["queueKey"], p[0], p[1]), []).append((p[2], x))
    for v in out.values():
        v.sort(key=lambda e: (e[0], e[1]["consumer"]))
    return out


def _behind_blocker(x: dict, blockers: dict) -> dict:
    """A never-delivered Kinesis record, joined to the ``shard_blocked`` group of the first record before it in its
    shard that blocks it (QV-940): Lambda keeps retrying the shard from that record, so this one waits, and its cause
    is that record's, not a missing consumer. A never-delivered record is in no function's lane, so any function's
    blocking record counts. Without one before it, it stays never_received. Its own error and version stay empty."""
    p = _record_place(x["mid"])
    if not p:
        return x
    before = next((b for seq, b in blockers.get((x["queueKey"], p[0], p[1]), ()) if seq < p[2]), None)
    if before is None:
        return x
    return {**x, "kind": "shard_blocked", "signature": before["signature"], "consumer": before["consumer"],
            "errorType": before["errorType"], "fn": before["fn"], "waiting": True}


def _by_rank(a: dict, b: dict) -> int:
    d = RANK.index(a["outcome"]) - RANK.index(b["outcome"]) or b["count"] - a["count"]
    if d:
        return d
    la = a["lastMs"] if _finite(a["lastMs"]) and a["lastMs"] else 0
    lb = b["lastMs"] if _finite(b["lastMs"]) and b["lastMs"] else 0
    if lb != la:
        return 1 if lb > la else -1  # newest last seen first
    return (a["id"] > b["id"]) - (a["id"] < b["id"])


def trend_of(times: Iterable[float], from_ms: float, to_ms: float, n: int = 9) -> list:
    """A group's evidence times in n equal buckets over [from_ms, to_ms]: its trend. Messages, not deliveries."""
    out = [0] * n
    span = max(1, to_ms - from_ms)
    for t in times:
        if t < from_ms or t > to_ms:
            continue
        out[min(n - 1, math.floor((t - from_ms) / span * n))] += 1
    return out


def seen_at(x: dict, first_seen_ms: dict) -> float:
    """When a message's cause was seen: its evidence, else when the message was first seen."""
    return x["evidenceMs"] if _finite(x["evidenceMs"]) else first_seen_ms.get(x["mid"], NAN)


def in_range(classified: list, first_seen_ms: dict, from_ms: Optional[int], to_ms: Optional[int],
             assign: Optional[dict] = None) -> list:
    """The groups of the messages whose cause was seen in [from_ms, to_ms] (either end open when None)."""
    def keep(x):
        t = seen_at(x, first_seen_ms)
        return (from_ms is None or t >= from_ms) and (to_ms is None or t <= to_ms)
    return group(classified, first_seen_ms, assign, keep)


def dlq_groups(items: list, urls: dict) -> list:
    """Messages in a dead-letter queue, grouped by that queue, as the app's ``dlqGroups`` (lib/app/redrive.ts):
    the account and region are the source queue's, from its URL (a dead-letter queue shares them)."""
    by: dict = {}
    for m in items:
        if not m.get("in_dead_letter_queue"):
            continue
        place = parse_queue_url(urls.get(m["message_id"])) or {}
        account, region = place.get("account"), place.get("region")
        key = f"{account or ''}/{region or ''}/{m['current_queue']}"
        g = by.setdefault(key, {"key": key, "name": m["current_queue"], "account": account, "region": region,
                                "messageIds": [], "sources": [], "newest": None})
        g["messageIds"].append(m["message_id"])
        seen = _iso_ms(m.get("last_seen"))
        if _finite(seen) and (g["newest"] is None or seen > g["newest"]):
            g["newest"] = int(seen)
        if m["source_queue"] not in g["sources"]:
            g["sources"].append(m["source_queue"])
    return sorted(by.values(), key=lambda g: (-len(g["messageIds"]), g["name"]))


# ---- reading (design section 6.2) -------------------------------------------------------------------------

def read_unfinished(db, now_ns: int, lambda_timeout_s: int, mrc: Optional[dict], older_than_s: int,
                    queue: Optional[str] = None, limit: int = UNFINISHED_LIMIT) -> dict:
    """The stuck messages (as ``/api/stuck`` lists them, first seen over ``older_than_s`` ago with no final delete),
    up to ``limit`` of them oldest first, each built into its timeline and classified.

    Returns ``classified`` (cause_of's, one per message), ``items`` (each message's ``/api/stuck`` item, oldest
    first), ``first_seen`` (message ID -> ms), ``urls`` (message ID -> its source queue's URL) and ``capped``
    (more messages are stuck than were read)."""
    found = db.stuck_messages(now_ns - older_than_s * 1_000_000_000, limit + 1, queue)
    capped = len(found) > limit
    found = found[:limit]
    sums = {s["mid"]: s for s in db.summaries([r.message_id for r in found])}
    now_ms = now_ns // 1_000_000
    classified, items, first_seen, urls = [], [], {}, {}
    rows_of = db.messages_rows([r.message_id for r in found])
    # the PurgeQueue calls on these messages' queues (contract section 18): one read for them all
    purges = purge.read(db, {x["queue"] for rows in rows_of.values() for x in rows},
                        {queues.key(x["queue"], x["queue_url"]) for rows in rows_of.values() for x in rows
                         if x["kind"] in ("send", "receive")})
    for r in found:
        rows = rows_of.get(r.message_id)
        if not rows or r.message_id not in sums:
            continue
        t = timeline.build(rows, now_ns, lambda_timeout_s, mrc, purges)
        if t["state"] in ("purged", "deleted", "deleted_inferred", sns.PROCESSED, kinesis.PROCESSED):
            continue  # the stuck query leaves these out already; a span stored since can add one
        url = next((x["queue_url"] for x in rows if x["queue"] == t["source_queue"] and x["queue_url"]), None)
        x = cause_of(t, now_ms, queue_url=url, tenant=summary.message_tenant(rows), seq_of=span_seqs(rows).get)
        classified.append(x)
        first_seen[r.message_id] = r.first_ns // 1_000_000
        urls[r.message_id] = url
        item = summary.item(sums[r.message_id], now_ns, lambda_timeout_s, mrc, purges)
        item["age_s"] = round((now_ns - r.first_ns) / 1e9, 3)
        item["age_across_clocks"] = r.on_sqs_clock
        items.append(item)
    return {"classified": classified, "items": items, "first_seen": first_seen, "urls": urls, "capped": capped}


def span_seqs(rows) -> dict:
    """Each span ID's seq (store.next_seq) in a message's rows: the first, should a span be stored twice (a retry
    with another end time). Rows stored before the server kept seq have none, and are left out."""
    out: dict = {}
    for r in rows:
        sq = r["seq"]
        if sq is not None and not sq >= out.get(r["span_id"], math.inf):
            out[r["span_id"]] = sq
    return out


SERVER_ONLY = ("seq", "arrivals")  # for triage on the server; the app keeps them off its pages too


def public(g: dict) -> dict:
    """A group (or a classified message) as JSON: NaN (no evidence time) as null, as JSON.stringify writes it in the
    app, without what only triage reads (SERVER_ONLY)."""
    g = {k: v for k, v in g.items() if k not in SERVER_ONLY}

    def fix(v):
        if isinstance(v, float):
            return None if math.isnan(v) else (int(v) if v.is_integer() else v)
        if isinstance(v, list):
            return [fix(e) for e in v]
        if isinstance(v, dict):
            return {k: fix(e) for k, e in v.items()}
        return v
    return fix(g)
