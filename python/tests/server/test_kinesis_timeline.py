"""Kinesis Data Streams end to end (contract/span-contract-kinesis.md): records put to a stream in moto, delivered
to the wrapped Lambda handler and shown in the server as one timeline per record. The hook and wrapper unit tests are
in ../test_kinesis.py (Apache-2.0); this test imports the server, so it lives here under the server's licence."""
import base64
import copy

import boto3
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

import trailbeam.aws_lambda as ql
import trailbeam.boto
from openapi_contract import contract
from sdk_constants import TEST_KEY
from test_kinesis import DOCS, attrs_of, ctx
from trailbeam.server import queries
from trailbeam.server.db import SqliteStore
from trailbeam.server.otlp import decode


# ---- end to end: put -> Lambda delivery -> outcome, as one record timeline in the server --------------------------

def to_store(spans):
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

    # The list pages say what the timelines say, and the Stuck list has the records not processed (QV-919)
    states = {i["message_id"]: i["state"] for i in queries.recent(s, 2 ** 62, 900, 10)}
    assert states[k2] == "blocking_shard" and states[k3] == "will_be_retried" and len(states) == 3
    stuck = {i["message_id"]: i["state"] for i in queries.stuck(s, 2 ** 62, 900, 1, 100)}
    assert stuck == {k2: "blocking_shard", k3: "will_be_retried"}
