"""Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): the attributes of the boto3 hook's
``trailbeam put_record`` spans and of the Lambda wrapper's ``kinesis.receive`` and ``kinesis.outcome`` spans, and
Lambda's checkpoint rule for a batch of stream records.

A stream record is keyed by its stream, shard and sequence number (K2). The record's data is read only to count its
bytes, unless body capture is on for the stream: only then is a Lambda record's ``data`` base64-decoded, and the
text it holds captured as an SQS body is (span-contract.md section 15, K6).
"""
from __future__ import annotations

import base64
import binascii
import math
import re
from typing import Any, Mapping, Optional

from . import _capture
from ._contract import KINESIS_SCHEMA_VERSION

# Kinesis API patterns (API_PutRecords.html, API_PutRecordsResultEntry.html): stream names are 1 to 128 of
# [a-zA-Z0-9_.-]; shard IDs 1 to 128 of the same; sequence numbers 0|([1-9]\d{0,128}).
_STREAM_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,128}\Z")
_STREAM_ARN_RE = re.compile(r"^arn:aws[a-z-]*:kinesis:[a-z0-9-]{1,32}:[0-9]{12}:stream/([a-zA-Z0-9_.-]{1,128})\Z")
_SHARD_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,128}\Z")
_SEQUENCE_RE = re.compile(r"^(?:0|[1-9][0-9]{0,128})\Z")
MAX_ARRIVAL_SECONDS = 1e11  # K4: an arrival time at or above this is not a time in seconds
_ERROR_CODE_RE = re.compile(r"^[A-Za-z0-9_.:#-]{1,128}\Z")
_B64_RE = re.compile(r"^[A-Za-z0-9+/]*={0,2}\Z")

STATUS_NOT_TEXT = "not_text"  # K6: the record's data is not UTF-8 text, so it is not exported

# trailbeam.kinesis.retry on a kinesis.outcome (K5): what Lambda does with this record next.
RETRY_NONE = "none"                     # checkpointed: Lambda will not deliver it again
RETRY_FROM_HERE = "from_this_record"    # the checkpoint: Lambda retries the shard from this record
RETRY_AFTER = "after_earlier_failure"   # a record before it in the batch failed: Lambda delivers it again

OUTCOME_SUCCESS = "success"
OUTCOME_FAILED_REPORTED = "failed_reported"
OUTCOME_FAILED_INVALID_RESPONSE = "failed_invalid_response"
OUTCOME_FAILED_EXCEPTION = "failed_exception"

PUT_OPERATIONS = ("PutRecord", "PutRecords")
NO_SEQUENCE = "NoSequenceNumber"  # an entry the response accepted without a valid shard ID and sequence number


def valid_stream(name: Any) -> bool:
    return isinstance(name, str) and bool(_STREAM_RE.match(name))


def stream_of_arn(arn: Any) -> Optional[str]:
    """The stream name of a stream ARN (``arn:aws:kinesis:<region>:<account>:stream/<name>``), else None."""
    m = _STREAM_ARN_RE.match(arn) if isinstance(arn, str) else None
    return m.group(1) if m else None


def valid_sequence(v: Any) -> bool:
    return isinstance(v, str) and bool(_SEQUENCE_RE.match(v))


def valid_shard(v: Any) -> bool:
    return isinstance(v, str) and bool(_SHARD_RE.match(v))


def record_id(shard_id: str, sequence_number: str) -> str:
    """``messaging.message.id`` of a stream record: ``<ShardId>:<SequenceNumber>``, the form of a Lambda record's
    ``eventID``."""
    return f"{shard_id}:{sequence_number}"


def _stream(params: Mapping) -> tuple[Optional[str], Optional[str]]:
    """(stream name, stream ARN) of a PutRecord(s) request: ``StreamName``, else the name in ``StreamARN``."""
    arn = params.get("StreamARN")
    arn_name = stream_of_arn(arn)
    name = params.get("StreamName")
    if valid_stream(name):
        return name, arn if arn_name == name else None
    return arn_name, arn if arn_name else None


def _b64_size(data: str) -> Optional[int]:
    """The decoded length of base64 text, worked out without decoding it."""
    if len(data) % 4 or not _B64_RE.match(data):
        return None
    return len(data) // 4 * 3 - (len(data) - len(data.rstrip("=")))


def data_attrs(config: _capture.Config, stream: str, raw: Optional[bytes], b64: Optional[str] = None) -> dict:
    """K6: the size of one record's data, and with body capture on for ``stream``, its text, captured and redacted
    as a body is (section 15). ``raw``: the bytes a producer put; ``b64``: a Lambda record's base64 ``data``, which is
    decoded only when capture is on. The partition key is never exported (K6)."""
    out: dict = {}
    size = len(raw) if raw is not None else (_b64_size(b64) if isinstance(b64, str) else None)
    if size is not None:
        out["messaging.message.body.size"] = size
    if raw is None and not isinstance(b64, str):
        return out
    if not config.body_on(stream):
        out["trailbeam.body.capture_status"] = _capture.STATUS_OFF
        return out
    if raw is None:
        if size is None:
            out["trailbeam.body.capture_status"] = STATUS_NOT_TEXT
            return out
        try:
            raw = base64.b64decode(b64, validate=True)
        except (binascii.Error, ValueError):
            out["trailbeam.body.capture_status"] = STATUS_NOT_TEXT
            return out
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        out["trailbeam.body.capture_status"] = STATUS_NOT_TEXT
        return out
    try:
        body = _capture.content_attrs(config, stream, text, None, None)
    except Exception:  # pragma: no cover - defensive; a capture bug must not lose the span
        body = {"trailbeam.body.capture_status": _capture.STATUS_REDACTION_FAILED}
    body.pop("messaging.message.body.size", None)  # the byte count above, the same number
    out.update(body)
    return out


def _data_bytes(data: Any) -> Optional[bytes]:
    if isinstance(data, (bytes, bytearray, memoryview)):
        return bytes(data)
    if isinstance(data, str):
        return data.encode("utf-8", "surrogatepass")
    return None  # a file-like object: not read


# K3: a PutRecords call gets spans for its first 500 entries only, the most Kinesis takes in one call: a longer one is
# rejected whole, and one span per entry would flood the exporter's queue. Such a rejected call gets one span, for its
# first entry: its other spans would all say the same, and a producer that retries it would fill the queue anyway.
MAX_PUT_ENTRIES = 500


def put_record_attrs(config: _capture.Config, operation: str, params: Any, result: Any,
                     call_error: Optional[str]) -> list[dict]:
    """K3: the attributes of one ``trailbeam put_record`` per entry of a PutRecord or PutRecords request, in entry
    order, each with ``messaging.destination.name``. ``call_error``: the call failed as a whole, and every entry with
    it. An entry Kinesis accepted carries its shard ID and sequence number; a failed one its error code and no key.
    Nothing is emitted for a request without a valid stream name or ARN. Only the first ``MAX_PUT_ENTRIES`` entries
    get spans, each with ``trailbeam.kinesis.entries_dropped`` when the request has more; when it has more and the call
    failed as a whole, only the first entry gets one."""
    if not isinstance(params, Mapping):
        return []
    stream, arn = _stream(params)
    if stream is None:
        return []
    if operation == "PutRecord":
        entries: list = [params]
        results: Optional[list] = [result] if call_error is None else None
    else:
        entries = params.get("Records") if isinstance(params.get("Records"), list) else []
        results = None
        if call_error is None:
            results = result.get("Records") if isinstance(result, Mapping) else None
            if not isinstance(results, list):
                return []
    limit = 1 if call_error is not None and len(entries) > MAX_PUT_ENTRIES else MAX_PUT_ENTRIES
    dropped = max(0, len(entries) - limit)
    out = []
    for i, entry in enumerate(entries[:limit]):
        if not isinstance(entry, Mapping):
            continue
        if results is not None and (i >= len(results) or not isinstance(results[i], Mapping)):
            continue
        a: dict = {"trailbeam.schema_version": KINESIS_SCHEMA_VERSION, "messaging.destination.name": stream}
        if arn:
            a["trailbeam.kinesis.stream_arn"] = arn
        if operation == "PutRecords":
            a["trailbeam.kinesis.entry_index"] = i
        if dropped:
            a["trailbeam.kinesis.entries_dropped"] = dropped
        if call_error is not None:
            a["trailbeam.result"], a["trailbeam.error_code"] = "failed", call_error
        else:
            r = results[i]
            shard, seq, code = r.get("ShardId"), r.get("SequenceNumber"), r.get("ErrorCode")
            if valid_shard(shard) and valid_sequence(seq) and not code:
                a.update({"trailbeam.result": "ok", "messaging.message.id": record_id(shard, seq),
                          "trailbeam.kinesis.shard_id": shard, "trailbeam.kinesis.sequence_number": seq})
            else:
                a["trailbeam.result"] = "failed"
                a["trailbeam.error_code"] = code if isinstance(code, str) and _ERROR_CODE_RE.match(code) else NO_SEQUENCE
        a.update(data_attrs(config, stream, _data_bytes(entry.get("Data"))))
        out.append(a)
    return out


# ---- the Lambda event (K4) -----------------------------------------------------------------------------------

def lambda_record(r: Any) -> Optional[dict]:
    """The fields of one ``aws:kinesis`` record of a Lambda event, or None if it is not one with a valid
    ``eventSourceARN`` naming a stream and an ``eventID`` of ``<shard>:<kinesis.sequenceNumber>``."""
    if not isinstance(r, Mapping) or r.get("eventSource") != "aws:kinesis":
        return None
    k = r.get("kinesis")
    arn = r.get("eventSourceARN")
    stream = stream_of_arn(arn)
    if not isinstance(k, Mapping) or stream is None:
        return None
    seq = k.get("sequenceNumber")
    event_id = r.get("eventID")
    if not valid_sequence(seq) or not isinstance(event_id, str):
        return None
    shard, sep, rest = event_id.rpartition(":")
    if not sep or rest != seq or not valid_shard(shard):
        return None
    out = {"stream": stream, "stream_arn": arn, "shard_id": shard, "sequence_number": seq}
    ts = k.get("approximateArrivalTimestamp")
    # K4: seconds, so 1e11 (the year 5138) or more is not one: most likely milliseconds in a hand-written test event.
    # The range comes first: math.isfinite raises OverflowError on an int too large for a float, which json.loads
    # makes of an integer literal of more than about 309 digits. A comparison is exact for any int, false for NaN.
    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and 0 < ts < MAX_ARRIVAL_SECONDS and math.isfinite(ts):
        out["arrival_ms"] = int(round(ts * 1000))
    return out


def decide_outcomes(sequence_numbers: list[str], result: Any, report_batch_item_failures: bool = True,
                    error: bool = False) -> dict[str, tuple[str, str]]:
    """``sequence number -> (trailbeam.outcome, trailbeam.kinesis.retry)`` for the records of one batch after the
    handler returned ``result`` (or threw, ``error``), by Lambda's rules for stream batches
    (services-kinesis-batchfailurereporting.html):

    - a throw fails the whole batch: Lambda retries it from its first record;
    - with ``ReportBatchItemFailures`` on, a null or empty ``batchItemFailures`` is a success. Otherwise Lambda
      checkpoints at the lowest sequence number listed and retries every record from there: the listed ones
      ``failed_reported``, the others ``success``, all of them retried;
    - an ``itemIdentifier`` that is null, empty, under another key or not a sequence number of this batch fails the
      whole batch (the last case is not in Lambda's documentation; K9);
    - with it off, Lambda ignores what the handler returned.

    Sequence numbers are compared as numbers. A batch comes from one shard (with-kinesis.html)."""
    order = sorted(set(sequence_numbers), key=int)
    if not order:
        return {}
    first = order[0]

    def whole(outcome: str) -> dict:
        return {s: (outcome, RETRY_FROM_HERE if s == first else RETRY_AFTER) for s in order}

    if error:
        return whole(OUTCOME_FAILED_EXCEPTION)
    failed: set = set()
    if report_batch_item_failures and isinstance(result, Mapping):
        items = result.get("batchItemFailures")
        if items is not None:
            if not isinstance(items, list):
                return whole(OUTCOME_FAILED_INVALID_RESPONSE)
            batch = set(order)
            for item in items:
                ident = item.get("itemIdentifier") if isinstance(item, Mapping) else None
                if not isinstance(ident, str) or ident not in batch:
                    return whole(OUTCOME_FAILED_INVALID_RESPONSE)
                failed.add(ident)
    if not failed:
        return {s: (OUTCOME_SUCCESS, RETRY_NONE) for s in order}
    lowest = min(failed, key=int)
    out = {}
    for s in order:
        outcome = OUTCOME_FAILED_REPORTED if s in failed else OUTCOME_SUCCESS
        if int(s) < int(lowest):
            out[s] = (outcome, RETRY_NONE)
        else:
            out[s] = (outcome, RETRY_FROM_HERE if s == lowest else RETRY_AFTER)
    return out
