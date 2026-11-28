# SPDX-License-Identifier: AGPL-3.0-only
# Imports the server to check the timelines it makes of these spans (LICENSING.md).
"""Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): the boto3 hook's ``trailbeam put_record``
per PutRecord / PutRecords entry, the Lambda wrapper's ``kinesis.receive`` before the handler and ``kinesis.outcome``
after it per ``aws:kinesis`` record, with Lambda's checkpoint rule; and end to end, records put to a stream in moto,
delivered to the wrapped handler and shown in the server as one timeline per record.

Shared vectors: contract/span-contract-kinesis-vectors.json (Node.js and Java check the same, stage 2)."""
import base64
import copy
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

import trailbeam.aws_lambda as ql
import trailbeam.boto
from trailbeam import _capture, _kinesis
from sdk_constants import TEST_KEY

ROOT = Path(__file__).resolve().parents[2]
VECTORS = json.loads((ROOT / "contract" / "span-contract-kinesis-vectors.json").read_text("utf-8"))
DOCS = json.loads((Path(__file__).parent / "fixtures" / "aws_docs_kinesis_event.json").read_text("utf-8"))["event"]
ARN = "arn:aws:kinesis:us-east-2:123456789012:stream/lambda-stream"
S1, S2 = (r["kinesis"]["sequenceNumber"] for r in DOCS["Records"])


def ctx(req="req-1", fn="orders-fn"):
    return SimpleNamespace(aws_request_id=req, function_name=fn)


def wrapped(fn, exporter, **kw):
    # BatchSpanProcessor, as in production: the receives must be flushed before the handler runs
    proc = BatchSpanProcessor(exporter, schedule_delay_millis=60_000)
    return ql.wrap(fn, receipt_hash_key=TEST_KEY, span_processor=proc, **kw)


def attrs_of(exporter, name):
    return [dict(s.attributes) for s in exporter.get_finished_spans() if s.name == name]


# ---- the producer: PutRecord / PutRecords (K3) ------------------------------------------------------------------

@pytest.fixture
def hooks():
    exporter = InMemorySpanExporter()
    trailbeam.boto.install(TEST_KEY, span_processor=SimpleSpanProcessor(exporter))

    def spans():
        return [s for s in exporter.get_finished_spans() if s.instrumentation_scope.name == "trailbeam"]
    yield trailbeam.boto._state["hooks"], spans
    trailbeam.boto.uninstall()


def _request(case):
    req = copy.deepcopy(case["request"])
    if "data_b64" in req:
        req["Data"] = base64.b64decode(req.pop("data_b64"))
    for r in req.get("Records") or []:
        r["Data"] = r["Data"].encode()
    if isinstance(req.get("Data"), str):
        req["Data"] = req["Data"].encode()
    return req


@pytest.mark.parametrize("case", VECTORS["put_record"]["cases"], ids=lambda c: c["name"])
def test_put_record_vectors(hooks, case):
    h, spans = hooks
    if "capture" in case:
        h.capture = _capture.resolve_config(None, case["capture"], None)
    span = object()
    params = _request(case)
    before = copy.deepcopy(params)
    h.request_hook(span, "kinesis", case["operation"], params)
    result = {"Error": {"Code": case["error"], "Message": "x"}} if "error" in case else copy.deepcopy(case["response"])
    h.response_hook(span, "kinesis", case["operation"], result)
    assert params == before  # the request is never changed
    got = spans()
    assert len(got) == len(case["spans"]), [dict(s.attributes) for s in got]
    present, absent = VECTORS["put_record"]["present"], VECTORS["put_record"]["absent"]
    for s, want in zip(got, case["spans"]):
        assert s.name == "trailbeam put_record"
        a = dict(s.attributes)
        assert {k: a.get(k) for k in want} == want
        assert set(present) <= set(a)
        capture_on = "capture" in case
        assert not {k for k in absent if not (capture_on and k in ("trailbeam.body", "trailbeam.kinesis.partition_key"))} & set(a)
        assert a["trailbeam.order.issued"] < a["trailbeam.order.returned"]
        if not capture_on:  # K6: the data and the partition key stay in the process
            assert "trailbeam.kinesis.partition_key" not in a and "trailbeam.body" not in a


def test_a_call_that_raised_fails_every_entry_with_the_exception_type(hooks):
    h, spans = hooks
    span = object()
    params = {"StreamName": "s", "Records": [{"Data": b"a", "PartitionKey": "1"}]}
    h.request_hook(span, "kinesis", "PutRecords", params)
    try:
        raise ConnectionError("down")
    except ConnectionError:
        h.response_hook(span, "kinesis", "PutRecords", None)  # botocore calls the hook from a finally
    [s] = spans()
    assert (s.attributes["trailbeam.result"], s.attributes["trailbeam.error_code"]) == ("failed", "ConnectionError")


def test_other_kinesis_operations_have_no_span(hooks):
    h, spans = hooks
    span = object()
    h.request_hook(span, "kinesis", "GetRecords", {"ShardIterator": "x"})
    h.response_hook(span, "kinesis", "GetRecords", {"Records": []})
    assert spans() == []


# ---- the Lambda wrapper (K4, K5) ----------------------------------------------------------------------------------

@pytest.mark.parametrize("case", VECTORS["lambda_records"], ids=lambda c: c["name"])
def test_lambda_record_vectors(case):
    exporter = InMemorySpanExporter()
    wrapped(lambda e, c: None, exporter)({"Records": [copy.deepcopy(case["record"])]}, ctx())
    got = attrs_of(exporter, "trailbeam receive")
    if case["want"] is None:
        assert got == [] and exporter.get_finished_spans() == ()
        return
    [a] = got
    assert {k: a.get(k) for k in case["want"]} == case["want"]


@pytest.mark.parametrize("case", VECTORS["outcomes"], ids=lambda c: c["name"])
def test_checkpoint_vectors(case):
    got = _kinesis.decide_outcomes(case["batch"], case.get("result"), case.get("report_batch_item_failures", True),
                                   case.get("thrown", False))
    assert {k: list(v) for k, v in got.items()} == case["want"]


def test_the_documented_event_gets_receives_before_the_handler_and_outcomes_after(monkeypatch):
    monkeypatch.setenv("AWS_LAMBDA_LOG_STREAM_NAME", "2026/11/28/[$LATEST]abc")
    exporter = InMemorySpanExporter()
    seen = []

    def handler(e, c):
        seen.extend(s.name for s in exporter.get_finished_spans())
        return {"batchItemFailures": [{"itemIdentifier": S1}]}

    assert wrapped(handler, exporter)(copy.deepcopy(DOCS), ctx()) == {"batchItemFailures": [{"itemIdentifier": S1}]}
    assert seen == ["trailbeam receive", "trailbeam receive"]  # flushed before the handler
    spans = exporter.get_finished_spans()
    r1, r2, o1, o2 = (dict(s.attributes) for s in spans)
    assert r1 == {
        "trailbeam.schema_version": 4, "trailbeam.kind": "kinesis.receive", "trailbeam.source": "lambda",
        "messaging.system.name": "aws.kinesis", "messaging.operation.type": "receive",
        "messaging.operation.name": "LambdaEvent", "messaging.client.id": "2026/11/28/[$LATEST]abc",
        "process.pid": r1["process.pid"], "thread.name": r1["thread.name"],
        "messaging.destination.name": "lambda-stream", "trailbeam.start_observed": False,
        "trailbeam.order.scope": r1["trailbeam.order.scope"], "trailbeam.order.returned": r1["trailbeam.order.returned"],
        "messaging.message.id": "shardId-000000000006:" + S1, "trailbeam.kinesis.stream_arn": ARN,
        "trailbeam.kinesis.shard_id": "shardId-000000000006", "trailbeam.kinesis.sequence_number": S1,
        "trailbeam.kinesis.arrival_timestamp_ms": 1545084650987,
        "faas.name": "orders-fn", "faas.invocation_id": "req-1", "trailbeam.batch.size": 2, "trailbeam.batch.index": 0,
        "messaging.message.body.size": 22, "trailbeam.body.capture_status": "off",
    }
    assert r2["trailbeam.batch.index"] == 1 and r2["trailbeam.kinesis.sequence_number"] == S2
    assert spans[0].start_time == spans[0].end_time
    # The first record failed: Lambda resumes the shard from it, and delivers the second again (K5)
    assert (o1["trailbeam.kind"], o1["messaging.operation.type"], o1["trailbeam.outcome"], o1["trailbeam.kinesis.retry"]) \
        == ("kinesis.outcome", "process", "failed_reported", "from_this_record")
    assert (o2["trailbeam.outcome"], o2["trailbeam.kinesis.retry"]) == ("success", "after_earlier_failure")
    assert o1["trailbeam.order.issued"] == o1["trailbeam.order.returned"] > r1["trailbeam.order.returned"]
    for a in (r1, r2, o1, o2):  # nothing an SQS record has; no data without capture
        assert not {k for k in a if k.startswith(("aws.sqs", "trailbeam.receipt", "trailbeam.receive_count"))}
        assert "trailbeam.body" not in a and "trailbeam.kinesis.partition_key" not in a


def test_data_is_decoded_only_with_capture_on(monkeypatch):
    calls = []
    real = base64.b64decode
    monkeypatch.setattr(_kinesis.base64, "b64decode", lambda *a, **k: calls.append(a) or real(*a, **k))
    off = InMemorySpanExporter()
    wrapped(lambda e, c: None, off)(copy.deepcopy(DOCS), ctx())
    assert calls == []  # K6: the size is worked out from the base64 text
    on = InMemorySpanExporter()
    wrapped(lambda e, c: None, on, capture={"body_queues": ["lambda-stream"]})(copy.deepcopy(DOCS), ctx())
    a = attrs_of(on, "trailbeam receive")[0]
    assert len(calls) == 2
    assert (a["trailbeam.body"], a["trailbeam.body.capture_status"], a["trailbeam.body.format"]) == (
        "Hello, this is a test.", "captured", "text")
    assert a["trailbeam.kinesis.partition_key"] == "1" and a["messaging.message.body.size"] == 22


def test_a_thrown_exception_fails_the_batch_from_its_first_record_and_is_raised_again():
    exporter = InMemorySpanExporter()

    def handler(e, c):
        raise ValueError("bad record")

    with pytest.raises(ValueError):
        wrapped(handler, exporter, capture={"error_queues": ["lambda-stream"]})(copy.deepcopy(DOCS), ctx())
    o1, o2 = attrs_of(exporter, "trailbeam outcome")
    assert [(o["trailbeam.outcome"], o["trailbeam.kinesis.retry"], o["trailbeam.error_type"]) for o in (o1, o2)] == [
        ("failed_exception", "from_this_record", "ValueError"), ("failed_exception", "after_earlier_failure", "ValueError")]
    assert o1["trailbeam.error_message"] == "bad record"


def test_events_without_stream_records_are_untouched():
    exporter = InMemorySpanExporter()
    assert wrapped(lambda e, c: "same", exporter)({"Records": [{"eventSource": "aws:dynamodb"}]}, ctx()) == "same"
    assert exporter.get_finished_spans() == ()


# ---- end to end: put -> Lambda delivery -> outcome, as one record timeline in the server --------------------------

def to_store(spans):
    from trailbeam.server.db import SqliteStore
    from trailbeam.server.otlp import decode

    d = decode(encode_spans(spans).SerializeToString(), "application/x-protobuf")
    assert d.rejected == []
    s = SqliteStore(":memory:")
    s.insert(d.records)
    return s


def lambda_event(stream_arn: str, puts: list[tuple[dict, bytes, str]]) -> dict:
    """The event a Kinesis event source mapping gives the function for these records, in the documented shape
    (DOCS): moto runs no Lambda, so it is built from the PutRecord(s) responses."""
    recs = []
    for resp, data, key in puts:
        r = copy.deepcopy(DOCS["Records"][0])
        r["kinesis"].update({"sequenceNumber": resp["SequenceNumber"], "partitionKey": key,
                             "data": base64.b64encode(data).decode(), "approximateArrivalTimestamp": 1764324000.5})
        r.update({"eventID": f"{resp['ShardId']}:{resp['SequenceNumber']}", "eventSourceARN": stream_arn,
                  "awsRegion": "us-east-1"})
        recs.append(r)
    return {"Records": recs}


def test_put_delivery_and_outcome_are_one_record_timeline(sqs_endpoint):
    """The issue's done-when: put, delivery and outcome on one timeline per record, and a failed batch item marks the
    records after it "will be retried"; the record that keeps failing blocks its shard."""
    sys.path.insert(0, str(Path(__file__).parent / "server"))
    from openapi_contract import contract
    from trailbeam.server import queries

    exporter = InMemorySpanExporter()
    trailbeam.boto.install(TEST_KEY, span_processor=SimpleSpanProcessor(exporter))
    try:
        kin = boto3.session.Session().client("kinesis", endpoint_url=sqs_endpoint, region_name="us-east-1")
        kin.create_stream(StreamName="orders-stream", ShardCount=1)
        arn = kin.describe_stream_summary(StreamName="orders-stream")["StreamDescriptionSummary"]["StreamARN"]
        one = kin.put_record(StreamName="orders-stream", Data=b'{"order": 1}', PartitionKey="c-1")
        batch = kin.put_records(StreamName="orders-stream", Records=[
            {"Data": b'{"order": 2}', "PartitionKey": "c-1"}, {"Data": b'{"order": 3}', "PartitionKey": "c-1"}])
        kin.delete_stream(StreamName="orders-stream")
    finally:
        trailbeam.boto.uninstall()
    two, three = batch["Records"]
    puts = attrs_of(exporter, "trailbeam put_record")
    assert [p["messaging.message.id"] for p in puts] == [f"{r['ShardId']}:{r['SequenceNumber']}" for r in (one, two, three)]
    assert [p["messaging.operation.name"] for p in puts] == ["PutRecord", "PutRecords", "PutRecords"]

    fn_spans = InMemorySpanExporter()
    answers = iter([{"batchItemFailures": [{"itemIdentifier": two["SequenceNumber"]}]},
                    {"batchItemFailures": [{"itemIdentifier": two["SequenceNumber"]}]}])
    fn = ql.wrap(lambda e, c: next(answers), receipt_hash_key=TEST_KEY, span_processor=SimpleSpanProcessor(fn_spans))
    data = [(one, b'{"order": 1}', "c-1"), (two, b'{"order": 2}', "c-1"), (three, b'{"order": 3}', "c-1")]
    fn(lambda_event(arn, data), ctx("req-1"))
    fn(lambda_event(arn, data[1:]), ctx("req-2"))  # Lambda retries the shard from record 2

    s = to_store(list(exporter.get_finished_spans()) + list(fn_spans.get_finished_spans()))
    c = contract()

    def timeline(resp):
        key = f"~aws.kinesis~orders-stream:{resp['ShardId']}:{resp['SequenceNumber']}"
        t = queries.message(s, key, 2 ** 62, 900)
        assert c.errors("/components/schemas/Timeline", t) == []
        return key, t

    _, t1 = timeline(one)
    assert [e["type"] for e in t1["events"]] == ["sent", "received", "lambda_outcome"]
    sent, rec, out = t1["events"]
    assert (sent["shard_id"], sent["sequence_number"]) == (one["ShardId"], one["SequenceNumber"])
    assert (rec["stream_arn"], rec["receive_count"], rec["start_observed"]) == (arn, None, False)
    assert rec["arrival_timestamp_ms"] == 1764324000500
    assert (out["outcome"], out["retry"], out["will_be_retried"], out["delivery"]) == ("success", "none", False, 1)
    assert t1["state"] == "processed" and t1["send_observed"] is True and t1["notices"] == []
    assert t1["kinesis"]["shard_blocked"] is False

    k2, t2 = timeline(two)
    assert [e["type"] for e in t2["events"]] == ["sent", "received", "lambda_outcome", "received", "lambda_outcome"]
    assert [(e["outcome"], e["retry"]) for e in t2["events"] if e["type"] == "lambda_outcome"] == [
        ("failed_reported", "from_this_record")] * 2
    assert t2["state"] == "blocking_shard" and t2["kinesis"]["shard_blocked"] is True
    assert t2["kinesis"]["failed_in_a_row"] == 2 and t2["kinesis"]["shard_id"] == two["ShardId"]
    assert [n["code"] for n in t2["notices"]] == ["kinesis_shard_blocked"]

    k3, t3 = timeline(three)
    assert [(e["outcome"], e["retry"], e["will_be_retried"]) for e in t3["events"] if e["type"] == "lambda_outcome"] == [
        ("success", "after_earlier_failure", True)] * 2
    assert t3["state"] == "will_be_retried" and t3["kinesis"]["shard_blocked"] is False
    assert [n["code"] for n in t3["notices"]] == ["kinesis_will_be_retried"]

    # The list pages say what the timelines say, and none of it is on the Stuck list (on no queue)
    states = {i["message_id"]: i["state"] for i in queries.recent(s, 2 ** 62, 900, 10)}
    assert states[k2] == "blocking_shard" and states[k3] == "will_be_retried" and len(states) == 3
    assert queries.stuck(s, 2 ** 62, 900, 1, 100) == []
