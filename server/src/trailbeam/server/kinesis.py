"""Kinesis Data Streams records (contract/span-contract-kinesis.md, schema version 4).

A stream record is the message ``~aws.kinesis~<stream>:<shardId>:<sequenceNumber>`` (systems.py, K7): its ``send`` is
the producer's ``kinesis.put_record``, its receives the Lambda wrapper's ``kinesis.receive`` spans, one per attempt,
and its outcomes the ``kinesis.outcome`` spans. Each outcome says whether Lambda will deliver the record again
(``trailbeam.kinesis.retry``): Lambda checkpoints a batch at its lowest failed record and retries every record from
there, and it keeps retrying the shard from that record until the handler succeeds, the retries configured run out or
the record expires (by default, until it expires). A record that keeps failing at the checkpoint holds back the
records after it in its shard (with a ParallelizationFactor above 1, Lambda promises the order only per partition key,
so at least the later records with its partition key; AWS does not say whether the rest of the shard waits too):
Trailbeam flags it ``blocking_shard``.

Such a record is on no queue: no delete is inferred and no purge applies. Until it is ``processed`` it is on the Stuck
list and in Issues (QV-919), with a cause of its own (causes.py).
"""
from __future__ import annotations

import re
from typing import Mapping, Optional

from . import sns, systems

KINDS = {"kinesis.put_record": "send", "kinesis.receive": "receive", "kinesis.outcome": "outcome"}
OPERATIONS = {"kinesis.put_record": ("PutRecord", "PutRecords"), "kinesis.receive": ("LambdaEvent",),
              "kinesis.outcome": ("LambdaEvent",)}
SCHEMA_VERSION = 4
OUTCOMES = ("success", "failed_reported", "failed_invalid_response", "failed_exception")
RETRY_NONE, RETRY_FROM_HERE, RETRY_AFTER = "none", "from_this_record", "after_earlier_failure"
RETRIES = (RETRY_NONE, RETRY_FROM_HERE, RETRY_AFTER)

STREAM_ARN = "trailbeam.kinesis.stream_arn"
SHARD_ID = "trailbeam.kinesis.shard_id"
SEQUENCE_NUMBER = "trailbeam.kinesis.sequence_number"
ARRIVAL_MS = "trailbeam.kinesis.arrival_timestamp_ms"
RETRY = "trailbeam.kinesis.retry"

_STREAM_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,128}\Z")
_STREAM_ARN_RE = re.compile(r"^arn:aws[a-z-]*:kinesis:[a-z0-9-]{1,32}:[0-9]{12}:stream/([a-zA-Z0-9_.-]{1,128})\Z")
_SHARD_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,128}\Z")
_SEQUENCE_RE = re.compile(r"^(?:0|[1-9][0-9]{0,128})\Z")

PROCESSED = "processed"            # the latest attempt succeeded and Lambda checkpointed past the record
WILL_BE_RETRIED = "will_be_retried"  # the latest attempt left the record at or after the checkpoint
BLOCKING_SHARD = "blocking_shard"  # the record failed at the checkpoint BLOCKED_AFTER or more attempts in a row
NOT_DELIVERED = "not_delivered"    # a put was seen, and no delivery of the record yet
STATES = (PROCESSED, WILL_BE_RETRIED, BLOCKING_SHARD, NOT_DELIVERED)
BLOCKED_AFTER = 2


def valid_stream(v) -> bool:
    return isinstance(v, str) and bool(_STREAM_RE.match(v))


def stream_of_arn(v) -> Optional[str]:
    m = _STREAM_ARN_RE.match(v) if isinstance(v, str) else None
    return m.group(1) if m else None


def valid_shard(v) -> bool:
    return isinstance(v, str) and bool(_SHARD_RE.match(v))


def valid_sequence(v) -> bool:
    return isinstance(v, str) and bool(_SEQUENCE_RE.match(v))


PLACE_PREFIX = "kinesis://stream/"


def place(stream: str) -> str:
    """The ``queue_url`` of a stream's rows: ``kinesis://stream/<name>``, so a stream is never keyed as the SQS queue
    of the same name (queues.key)."""
    return PLACE_PREFIX + stream


def record_key(stream: str, shard_id: str, sequence_number: str) -> str:
    """K7: the message key of a stream record."""
    return systems.message_key(systems.KINESIS, f"{stream}:{shard_id}:{sequence_number}")


def is_record(mid: Optional[str]) -> bool:
    return systems.system_of(mid) == systems.KINESIS


def is_stream(rows) -> bool:
    """Whether these stored rows are a stream record's. Rows without a message ID (the Postgres version-7 upgrade
    reads only kind, queue, time and row of FIFO sends) were stored before Kinesis, so are not."""
    if not rows:
        return False
    try:
        return is_record(rows[0]["mid"])
    except (IndexError, KeyError):
        return False


def attributes(r) -> dict:
    return sns.attributes(r)


def _retry_of(outcome_row) -> Optional[str]:
    v = attributes(outcome_row).get(RETRY)
    return v if v in RETRIES else None


MAX_ARRIVAL_MS = 253_402_300_799_999  # the last millisecond of the year 9999, the latest a datetime can hold


def arrival_ms(r) -> Optional[int]:
    """K4: the receive's ``approximateArrivalTimestamp`` in ms, when it is a time a date can hold (QV-880)."""
    ms = attributes(r).get(ARRIVAL_MS)
    return ms if isinstance(ms, int) and not isinstance(ms, bool) and 0 < ms <= MAX_ARRIVAL_MS else None


def _lanes_of(receives) -> dict:
    """Each receive's lane: whose attempts it is, (stream ARN, function, arrival time). Attempts of one key from two
    ARNs are attempts at two different records (K7). Every Lambda function reading a stream has its own event source
    mapping, with its own checkpoint in each shard, and receives the record with the same eventID (QV-869). Kinesis
    sets a record's arrival time once, when it writes the record, and every delivery of it carries that time, so
    attempts with two arrival times are at two records of one ARN: a stream created again, or moto (QV-885). An
    attempt without an arrival time joins its (ARN, function)'s only arrival time, and stays apart (None) when there
    are several. So each lane's attempts are counted apart. Receive row -> lane."""
    known: dict = {}
    for r in receives:
        if (ms := arrival_ms(r)) is not None:
            known.setdefault((attributes(r).get(STREAM_ARN), r["faas_name"]), set()).add(ms)
    out = {}
    for r in receives:
        arn, function = attributes(r).get(STREAM_ARN), r["faas_name"]
        ms = arrival_ms(r)
        if ms is None and len(times := known.get((arn, function), ())) == 1:
            ms = next(iter(times))
        out[r["row"]] = (arn, function, ms)
    return out


def _lane_facts(lane: tuple, receives, attempt_out) -> dict:
    latest = receives[-1]
    last = attempt_out.get(latest["row"])
    n = 0
    for r in reversed(receives):
        o = attempt_out.get(r["row"])
        if o is None or _retry_of(o) != RETRY_FROM_HERE:
            break
        n += 1
    retry = _retry_of(last) if last is not None else None
    # How bad the lane is, whatever the time: blocking > Lambda will retry > no outcome yet (processing, or retried
    # once the timeout passes) > processed. Ties go to the lane seen last.
    rank = 3 if n >= BLOCKED_AFTER else 2 if last is not None and retry != RETRY_NONE else 1 if last is None else 0
    arn, function, arrival = lane
    return {"latest": latest, "latest_outcome": last["outcome"] if last is not None else None,
            "latest_retry": retry, "failed_in_a_row": n, "stream_arn": arn, "function": function,
            "arrival_timestamp_ms": arrival, "attempts": len(receives), "rank": rank}


def _worse(f, than) -> bool:
    return than is None or (f["rank"], f["latest"]["time_ns"], f["latest"]["row"]) >= (
        than["rank"], than["latest"]["time_ns"], than["latest"]["row"])


def facts(rows) -> dict:
    """What the state rests on, from the record's rows sorted by (time_ns, row): ``attempt_out`` (receive row ->
    its outcome row, sns.attempt_outcomes: each attempt is paired with its own outcome); ``lanes``, one per stream ARN,
    consuming function and arrival time (``_lanes_of``) in the order first seen, each with its ``latest`` receive,
    that attempt's outcome and retry, ``attempts`` and ``failed_in_a_row``: how many of its attempts, counted back
    from its latest, ended with Lambda resuming the shard at this record (retry ``from_this_record``); ``functions``:
    the lane worst off of each stream ARN and function, in the order first seen; and, at the top level, those facts
    of the lane worst off, whose state is the record's. ``merged``: why the rows are more than one record (None if
    not)."""
    receives = [r for r in rows if r["kind"] == "receive"]
    attempt_out = sns.attempt_outcomes(rows)
    lane_of = _lanes_of(receives)
    by_lane: dict = {}
    for r in receives:
        by_lane.setdefault(lane_of[r["row"]], []).append(r)
    lanes = [_lane_facts(lane, rs, attempt_out) for lane, rs in by_lane.items()]
    worst = None
    per_function: dict = {}
    for f in lanes:
        if _worse(f, worst):
            worst = f
        if _worse(f, per_function.get(k := (f["stream_arn"], f["function"]))):
            per_function[k] = f
    worst = dict(worst) if worst is not None else {
        "latest": None, "latest_outcome": None, "latest_retry": None, "failed_in_a_row": 0, "stream_arn": None,
        "function": None, "arrival_timestamp_ms": None, "attempts": 0}
    worst.pop("rank", None)
    for f in lanes:
        f.pop("rank")
    return {"attempt_out": attempt_out, **worst, "lanes": lanes, "functions": list(per_function.values()),
            "merged": merged(rows)}


def merged(rows) -> Optional[dict]:
    """Whether the rows of one key are of more than one record (K7): they name two or more stream ARNs, Kinesis
    returned the key's sequence number to two or more puts, or the deliveries carry two or more arrival times. A
    sequence number is unique only within one stream (K2), so streams of one name in two accounts or regions, a stream
    created again under its old name, or an emulator that numbers each shard's records 1, 2, 3 (moto) can give one key
    to different records. A put is not compared with the arrival times: a hand-written test event carries a made-up
    one. ``{"stream_arns": [...], "puts": n, "arrivals": n}`` or None."""
    arns = sorted({a for r in rows if stream_of_arn(a := attributes(r).get(STREAM_ARN)) is not None})
    puts = len({r["span_id"] for r in rows if r["kind"] == "send"})
    arrivals = len({ms for r in rows if r["kind"] == "receive" and (ms := arrival_ms(r)) is not None})
    if len(arns) > 1 or puts > 1 or arrivals > 1:
        return {"stream_arns": arns, "puts": puts, "arrivals": arrivals}
    return None


def record_state(latest_retry: Optional[str], has_outcome: bool, waiting: bool, failed_in_a_row: int,
                 delivered: bool = True) -> str:
    """The ``state`` of a stream record. ``waiting``: the latest attempt has no outcome yet and the Lambda timeout has
    not passed. An attempt that ended with no outcome (a timeout, an out-of-memory kill) is retried by Lambda as a
    failed batch."""
    if not delivered:
        return NOT_DELIVERED
    if has_outcome and latest_retry == RETRY_NONE:
        return PROCESSED
    if not has_outcome and waiting:
        return "processing"
    if failed_in_a_row >= BLOCKED_AFTER:
        return BLOCKING_SHARD
    return WILL_BE_RETRIED


def shard_of(rows, stream_arn: Optional[str] = None) -> Optional[dict]:
    """``{"stream", "stream_arn", "shard_id", "sequence_number"}`` of the record, from its rows. ``stream_arn``: the
    ARN to show when the rows name several (facts' ``stream_arn``)."""
    for r in rows:
        a = attributes(r)
        if valid_shard(a.get(SHARD_ID)) and valid_sequence(a.get(SEQUENCE_NUMBER)):
            arn = stream_arn if stream_of_arn(stream_arn) == r["queue"] else next(
                (attributes(x).get(STREAM_ARN) for x in rows
                 if stream_of_arn(attributes(x).get(STREAM_ARN)) == r["queue"]), None)
            return {"stream": r["queue"], "stream_arn": arn, "shard_id": a[SHARD_ID],
                    "sequence_number": a[SEQUENCE_NUMBER]}
    return None


def notice(state: str, failed_in_a_row: int, shard: Optional[Mapping], function: Optional[str] = None,
           others: int = 0) -> Optional[dict]:
    """The notice of a record's state. ``function``: the function whose attempts the state is (facts' ``function``);
    ``others``: how many other functions' attempts the record has (QV-869)."""
    where = f"shard {shard['shard_id']} of stream {shard['stream']}" if shard else "its shard"
    fn = f"Function {function}" if function else "The function"
    own = (f" Each function on a stream has its own event source mapping and checkpoint: this holds back "
           f"{function or 'this function'}'s processing of the shard, not that of the {others} other "
           f"function{'s' if others > 1 else ''} whose attempts are shown." if others else "")
    if state == BLOCKING_SHARD:
        return {"code": "kinesis_shard_blocked", "message":
                f"{fn} failed this record {failed_in_a_row} times in a row, and each time Lambda resumed "
                f"{where} from it. Lambda processes a shard in order, so no later record of the shard is processed until "
                f"this one succeeds, the event source mapping's retries run out (MaximumRetryAttempts) or the record "
                f"expires (MaximumRecordAgeInSeconds, or the stream's retention period). With a ParallelizationFactor "
                f"above 1, Lambda promises the order only per partition key, so at least the later records with this "
                f"record's partition key are held back; AWS does not say whether the rest of the shard is. By default Lambda retries until the record expires, then discards it "
                f"unless the mapping has an on-failure destination. Trailbeam does not read those settings, so once the "
                f"retries have run out this record still shows this state, though Lambda has moved on.{own}"}
    if state == WILL_BE_RETRIED:
        to = f" to {function}" if function else ""
        return {"code": "kinesis_will_be_retried", "message":
                f"Lambda will deliver this record again{to}: its latest attempt left it at or after the checkpoint of "
                f"{where} (this record or one before it in the batch failed, or the invocation ended without an "
                f"outcome). Lambda retries unless the event source mapping's retries have run out or the record "
                f"has expired, which Trailbeam can't see.{own}"}
    return None


def merged_notice(m: Optional[Mapping], stream_arn: Optional[str]) -> Optional[dict]:
    """K7: the notice that this key holds the steps of more than one record (facts' ``merged``)."""
    if not m:
        return None
    why = []
    if len(m["stream_arns"]) > 1:
        why.append(f"the spans name {len(m['stream_arns'])} streams ({', '.join(m['stream_arns'])})")
    if m["puts"] > 1:
        why.append(f"Kinesis returned this shard and sequence number to {m['puts']} puts")
    if m.get("arrivals", 0) > 1:
        why.append(f"the deliveries carry {m['arrivals']} different arrival times, and Kinesis gives a record one")
    which = (f" The state is that of {stream_arn}, whose attempts are worst off."
             if stream_arn and len(m["stream_arns"]) > 1 else
             " The state is that of the record whose attempts are worst off." if m.get("arrivals", 0) > 1 else "")
    return {"code": "kinesis_records_merged", "message":
            f"These steps are of more than one record: {' and '.join(why)}. Trailbeam keys a Kinesis record by stream "
            f"name, shard and sequence number, and Kinesis makes a sequence number unique only within one stream. "
            f"Streams of this name in other accounts or regions, a stream deleted and created again, or an emulator "
            f"that numbers each shard's records 1, 2, 3 (moto) give different records the same key. Each step shows "
            f"its stream ARN when its span had one, and each delivery the record's arrival time.{which}"}
