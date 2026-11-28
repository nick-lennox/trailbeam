"""Kinesis Data Streams records (contract/span-contract-kinesis.md, schema version 4).

A stream record is the message ``~aws.kinesis~<stream>:<shardId>:<sequenceNumber>`` (systems.py, K7): its ``send`` is
the producer's ``kinesis.put_record``, its receives the Lambda wrapper's ``kinesis.receive`` spans, one per attempt,
and its outcomes the ``kinesis.outcome`` spans. Each outcome says whether Lambda will deliver the record again
(``trailbeam.kinesis.retry``): Lambda checkpoints a batch at its lowest failed record and retries every record from
there, and it keeps retrying the shard from that record until the handler succeeds, the retries configured run out or
the record expires (by default, until it expires). A record that keeps failing at the checkpoint holds back every
record after it in its shard: Trailbeam flags it ``blocking_shard``.

Such a record is on no queue: no delete is inferred, no purge applies, and it is not on the Stuck list.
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
PARTITION_KEY = "trailbeam.kinesis.partition_key"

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


def facts(rows) -> dict:
    """What the state rests on, from the record's rows sorted by (time_ns, row): ``attempt_out`` (receive row ->
    its outcome row, sns.attempt_outcomes: each attempt is paired with its own outcome), the latest attempt's outcome
    and retry, and ``failed_in_a_row``: how many attempts, counted back from the latest, ended with Lambda resuming the
    shard at this record (retry ``from_this_record``)."""
    receives = [r for r in rows if r["kind"] == "receive"]
    attempt_out = sns.attempt_outcomes(rows)
    latest = receives[-1] if receives else None
    last = attempt_out.get(latest["row"]) if latest is not None else None
    n = 0
    for r in reversed(receives):
        o = attempt_out.get(r["row"])
        if o is None or _retry_of(o) != RETRY_FROM_HERE:
            break
        n += 1
    return {"attempt_out": attempt_out, "latest_outcome": last["outcome"] if last is not None else None,
            "latest_retry": _retry_of(last) if last is not None else None, "failed_in_a_row": n}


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


def shard_of(rows) -> Optional[dict]:
    """``{"stream", "stream_arn", "shard_id", "sequence_number"}`` of the record, from its rows."""
    for r in rows:
        a = attributes(r)
        if valid_shard(a.get(SHARD_ID)) and valid_sequence(a.get(SEQUENCE_NUMBER)):
            arn = next((attributes(x).get(STREAM_ARN) for x in rows
                        if stream_of_arn(attributes(x).get(STREAM_ARN)) == r["queue"]), None)
            return {"stream": r["queue"], "stream_arn": arn, "shard_id": a[SHARD_ID],
                    "sequence_number": a[SEQUENCE_NUMBER]}
    return None


def notice(state: str, failed_in_a_row: int, shard: Optional[Mapping]) -> Optional[dict]:
    where = f"shard {shard['shard_id']} of stream {shard['stream']}" if shard else "its shard"
    if state == BLOCKING_SHARD:
        return {"code": "kinesis_shard_blocked", "message":
                f"The function failed this record {failed_in_a_row} times in a row, and each time Lambda resumed "
                f"{where} from it. Lambda processes a shard in order, so no record after this one is processed until it "
                f"succeeds, the event source mapping's retries run out (MaximumRetryAttempts) or the record expires "
                f"(MaximumRecordAgeInSeconds, or the stream's retention period). By default Lambda retries until the "
                f"record expires, then discards it unless the mapping has an on-failure destination. Trailbeam does not "
                f"read those settings."}
    if state == WILL_BE_RETRIED:
        return {"code": "kinesis_will_be_retried", "message":
                f"Lambda will deliver this record again: its latest attempt left it at or after the checkpoint of "
                f"{where} (this record or one before it in the batch failed, or the invocation ended without an "
                f"outcome). Lambda retries unless the event source mapping's retries have run out or the record "
                f"has expired, which Trailbeam can't see."}
    return None

