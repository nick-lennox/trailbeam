# SPDX-License-Identifier: AGPL-3.0-only
# Imports the server, so it is under the server's licence (LICENSING.md).
"""trailbeam.aws_lambda with SNS records (contract revision 3.8, section 29): one ``sns.deliver`` receive before the
handler and one ``sns.outcome`` after it, per ``aws:sns`` record; and end to end, a boto3 publish, the function's
delivery and its outcome on one message timeline in the server."""
import copy
import json
import uuid
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

import trailbeam.aws_lambda as ql
import trailbeam.boto
from sdk_constants import TEST_KEY

DOCS = json.loads((Path(__file__).parent / "fixtures" / "aws_docs_sns_event.json").read_text("utf-8"))["event"]
TOPIC_ARN = "arn:aws:sns:us-east-1:123456789012:sns-lambda"
SUB_ARN = TOPIC_ARN + ":21be56ed-a058-49f5-8c98-aedd2564c486"
MID = "95df01b4-ee98-5cb9-9903-4c221d41eb5e"


def ctx(req="req-1", fn="orders-fn"):
    return SimpleNamespace(aws_request_id=req, function_name=fn)


def wrapped(fn, exporter, **kw):
    # BatchSpanProcessor, as in production: the receive must be flushed before the handler runs
    proc = BatchSpanProcessor(exporter, schedule_delay_millis=60_000)
    return ql.wrap(fn, receipt_hash_key=TEST_KEY, span_processor=proc, **kw)


def event(**sns):
    e = copy.deepcopy(DOCS)
    e["Records"][0]["Sns"].update(sns)
    return e


def test_the_documented_event_gets_a_delivery_before_the_handler_and_an_outcome_after(monkeypatch):
    monkeypatch.setenv("AWS_LAMBDA_LOG_STREAM_NAME", "2026/11/28/[$LATEST]abc")
    exporter = InMemorySpanExporter()
    seen = []

    def handler(e, c):
        seen.extend(s.name for s in exporter.get_finished_spans())
        return "ok"

    fn = wrapped(handler, exporter)
    assert fn(copy.deepcopy(DOCS), ctx()) == "ok"
    assert seen == ["trailbeam receive"]  # flushed before the handler
    rec, out = exporter.get_finished_spans()
    r, o = dict(rec.attributes), dict(out.attributes)
    assert r == {
        "trailbeam.schema_version": 3, "trailbeam.kind": "sns.deliver", "trailbeam.source": "lambda",
        "messaging.system.name": "aws.sns", "messaging.operation.type": "receive",
        "messaging.operation.name": "LambdaEvent", "messaging.client.id": "2026/11/28/[$LATEST]abc",
        "process.pid": r["process.pid"], "thread.name": r["thread.name"],
        "messaging.destination.name": "sns-lambda", "trailbeam.start_observed": False,
        "trailbeam.order.scope": r["trailbeam.order.scope"], "trailbeam.order.returned": r["trailbeam.order.returned"],
        "messaging.message.id": MID, "aws.sns.topic.arn": TOPIC_ARN, "trailbeam.sns.subscription_arn": SUB_ARN,
        "trailbeam.sns.message_id": MID, "trailbeam.sns.topic_arn": TOPIC_ARN,
        "trailbeam.sns.timestamp_ms": 1546433107000,
        "faas.name": "orders-fn", "faas.invocation_id": "req-1",
    }
    assert rec.name == "trailbeam receive" and rec.start_time == rec.end_time
    assert out.name == "trailbeam outcome" and out.start_time == out.end_time >= rec.end_time
    assert (o["trailbeam.kind"], o["messaging.operation.type"], o["trailbeam.outcome"]) == (
        "sns.outcome", "process", "success")
    assert o["trailbeam.order.issued"] == o["trailbeam.order.returned"] > r["trailbeam.order.returned"]
    assert (o["messaging.message.id"], o["aws.sns.topic.arn"], o["faas.invocation_id"]) == (MID, TOPIC_ARN, "req-1")
    # Nothing an SQS record has: no queue URL, receipt hash, receive count or batch fields
    for a in (r, o):
        assert not {k for k in a if k.startswith(("aws.sqs", "trailbeam.receipt", "trailbeam.receive_count",
                                                  "trailbeam.batch"))}
    # The message, its subject and the signature are never exported
    assert "Hello from SNS" not in repr(r) + repr(o) and "TestInvoke" not in repr(r) + repr(o)


def test_a_thrown_exception_is_failed_exception_and_is_raised_again():
    exporter = InMemorySpanExporter()

    def handler(e, c):
        raise ValueError("card 4111 1111 1111 1111 declined")

    with pytest.raises(ValueError):
        wrapped(handler, exporter)(event(), ctx())
    out = exporter.get_finished_spans()[-1].attributes
    assert (out["trailbeam.outcome"], out["trailbeam.error_type"]) == ("failed_exception", "ValueError")
    assert "trailbeam.error_message" not in out  # error text is off unless the topic is listed

    exporter = InMemorySpanExporter()
    with pytest.raises(ValueError):
        wrapped(handler, exporter, capture={"error_queues": ["sns-lambda"]})(event(), ctx())
    text = exporter.get_finished_spans()[-1].attributes["trailbeam.error_message"]
    assert "declined" in text and "4111 1111 1111 1111" not in text  # redacted (section 15.3)


def test_batch_item_failures_mean_nothing_to_an_sns_trigger():
    exporter = InMemorySpanExporter()
    fn = wrapped(lambda e, c: {"batchItemFailures": [{"itemIdentifier": MID}]}, exporter)
    fn(event(), ctx())
    assert exporter.get_finished_spans()[-1].attributes["trailbeam.outcome"] == "success"


def test_the_publish_id_is_read_from_the_message_attributes():
    exporter = InMemorySpanExporter()
    pid = str(uuid.uuid4())
    attrs = {"trailbeam.publish_id": {"Type": "String", "Value": pid}}
    wrapped(lambda e, c: None, exporter)(event(MessageAttributes=attrs), ctx())
    assert exporter.get_finished_spans()[0].attributes["trailbeam.sns.publish_id"] == pid
    for bad in ({"Type": "Binary", "Value": pid}, {"Type": "String", "Value": "not valid!"}):
        exporter = InMemorySpanExporter()
        wrapped(lambda e, c: None, exporter)(event(MessageAttributes={"trailbeam.publish_id": bad}), ctx())
        assert "trailbeam.sns.publish_id" not in exporter.get_finished_spans()[0].attributes


@pytest.mark.parametrize("change", [{"MessageId": ""}, {"TopicArn": "not-an-arn"}, {"Type": "SubscriptionConfirmation"}])
def test_a_record_without_a_valid_message_id_and_topic_gets_no_span(change):
    exporter = InMemorySpanExporter()
    calls = []
    wrapped(lambda e, c: calls.append(e), exporter)(event(**change), ctx())
    assert len(calls) == 1 and exporter.get_finished_spans() == ()


def test_a_subscription_arn_of_another_topic_is_not_recorded():
    exporter = InMemorySpanExporter()
    e = event()
    e["Records"][0]["EventSubscriptionArn"] = "arn:aws:sns:us-east-1:123456789012:other:21be56ed"
    wrapped(lambda e, c: None, exporter)(e, ctx())
    assert "trailbeam.sns.subscription_arn" not in exporter.get_finished_spans()[0].attributes


SUB_VECTORS = json.loads((Path(__file__).resolve().parents[2] / "contract" / "span-contract-vectors.json")
                         .read_text("utf-8"))["sns"]["subscription_arns"]


def sub_value(v):
    return v["prefix"] + v["repeat"] * v["times"] if isinstance(v, dict) else v


@pytest.mark.parametrize("case", SUB_VECTORS["cases"], ids=lambda c: c["name"])
def test_the_subscription_arn_is_recorded_only_in_its_valid_form(case):
    """Contract vectors, section 29.1 (QV-845): a long, control-character or other-topic EventSubscriptionArn is left
    off both spans, and the delivery is still recorded; a valid one is kept verbatim."""
    assert DOCS["Records"][0]["Sns"]["TopicArn"] == SUB_VECTORS["topic_arn"]
    exporter = InMemorySpanExporter()
    e = event()
    e["Records"][0]["EventSubscriptionArn"] = sub_value(case["subscription_arn"])
    wrapped(lambda e, c: None, exporter)(e, ctx())
    spans = exporter.get_finished_spans()
    assert [s.attributes["trailbeam.kind"] for s in spans] == ["sns.deliver", "sns.outcome"]
    for s in spans:
        assert s.attributes.get("trailbeam.sns.subscription_arn") == (
            case["subscription_arn"] if case["valid"] else None)


@pytest.mark.parametrize("case", SUB_VECTORS["cases"], ids=lambda c: c["name"])
def test_the_server_applies_the_same_subscription_arn_rule(case):
    from trailbeam.server import sns

    sid = sns.subscription_id(SUB_VECTORS["topic_arn"], sub_value(case["subscription_arn"]))
    assert (sid is not None) == case["valid"]


def test_the_server_neither_keeps_nor_shows_an_invalid_subscription_arn():
    """A span from a wrapper without the check (Node.js and Java before QV-865, or a hand-made one): the server drops
    the attribute at ingest, keys the delivery by function (29.3), and shows no subscription_arn."""
    import sys
    sys.path.insert(0, str(Path(__file__).parent / "server"))
    from spans import SEC, T0, Consumer, to_proto
    from trailbeam.server import queries
    from trailbeam.server.db import SqliteStore
    from trailbeam.server.otlp import decode

    f = Consumer("log-stream")
    sid = str(uuid.uuid4())
    bad = "x\n\u0000<script>"
    d = decode(to_proto([f.sns_deliver(T0, sid, "req-1", subscription=bad),
                         f.sns_outcome(T0 + SEC, sid, "success", "req-1", subscription=bad)]).SerializeToString(),
               "application/x-protobuf")
    assert d.rejected == []
    assert all("trailbeam.sns.subscription_arn" not in r["attributes"] for r in d.records)
    s = SqliteStore(":memory:")
    s.insert(d.records)
    key = f"~aws.sns~arn:aws:sns:us-east-1:111122223333:orders-topic:orders-fn:{sid}"
    t = queries.message(s, key, T0 + 3600 * SEC, 900)
    [rcv] = [e for e in t["events"] if e["type"] == "received"]
    assert "subscription_arn" not in rcv and t["state"] == "processed"


def test_the_timeline_does_not_show_a_stored_invalid_subscription_arn():
    """Rows stored before the ingest check: the timeline applies the rule again before showing the value."""
    import sys
    sys.path.insert(0, str(Path(__file__).parent / "server"))
    from spans import SEC, T0, Consumer, to_proto
    from trailbeam.server import queries
    from trailbeam.server.db import SqliteStore
    from trailbeam.server.otlp import decode

    f = Consumer("log-stream")
    sid = str(uuid.uuid4())
    d = decode(to_proto([f.sns_deliver(T0, sid, "req-1", subscription=None)]).SerializeToString(),
               "application/x-protobuf")
    arn = "arn:aws:sns:us-east-1:111122223333:orders-topic"
    for r in d.records:
        r["attributes"]["trailbeam.sns.subscription_arn"] = arn + ":x\n<script>"
    s = SqliteStore(":memory:")
    s.insert(d.records)
    t = queries.message(s, f"~aws.sns~{arn}:orders-fn:{sid}", T0 + 3600 * SEC, 900)
    [rcv] = [e for e in t["events"] if e["type"] == "received"]
    assert "subscription_arn" not in rcv


def test_a_timeout_leaves_a_delivery_without_an_outcome():
    class Killed(BaseException):
        pass

    exporter = InMemorySpanExporter()

    def handler(e, c):
        raise Killed()

    with pytest.raises(Killed):
        wrapped(handler, exporter)(event(), ctx())
    assert [s.attributes["trailbeam.kind"] for s in exporter.get_finished_spans()] == ["sns.deliver"]


# -- end to end: publish -> SNS delivery to Lambda -> outcome, as one message in the server ----------------------------

def to_store(spans):
    from trailbeam.server.db import SqliteStore
    from trailbeam.server.otlp import decode

    d = decode(encode_spans(spans).SerializeToString(), "application/x-protobuf")
    assert d.rejected == []
    s = SqliteStore(":memory:")
    s.insert(d.records)
    return s


def lambda_event(publish, topic_arn: str, message: str) -> dict:
    """The event SNS gives a subscribed function for this publish, in the documented shape (DOCS): moto runs no
    Lambda, so the record is built from the publish. Assumed, not checked on AWS (section 29.4): the record's
    MessageId is the publish's, and the published attributes (the publish ID) reach the function."""
    e = copy.deepcopy(DOCS)
    r = e["Records"][0]
    r["EventSubscriptionArn"] = topic_arn + ":" + str(uuid.uuid4())
    r["Sns"].update({"MessageId": publish.attributes["messaging.message.id"], "TopicArn": topic_arn,
                     "Message": message, "Timestamp": "2026-11-28T10:00:00.123Z",
                     "MessageAttributes": {"trailbeam.publish_id": {
                         "Type": "String", "Value": publish.attributes["trailbeam.sns.publish_id"]}}})
    return e


def test_publish_delivery_and_outcome_are_one_timeline(sqs_endpoint):
    from trailbeam.server import queries

    exporter = InMemorySpanExporter()
    trailbeam.boto.install(TEST_KEY, span_processor=SimpleSpanProcessor(exporter))
    try:
        sns = boto3.session.Session().client("sns", endpoint_url=sqs_endpoint, region_name="us-east-1")
        topic = sns.create_topic(Name=f"orders-{uuid.uuid4().hex[:8]}")["TopicArn"]
        r = sns.publish(TopicArn=topic, Message='{"order": 1}')
        sns.delete_topic(TopicArn=topic)
    finally:
        trailbeam.boto.uninstall()
    [publish] = [s for s in exporter.get_finished_spans() if s.name == "trailbeam publish"]
    assert publish.attributes["messaging.message.id"] == r["MessageId"]

    fn_spans = InMemorySpanExporter()
    attempts = iter([RuntimeError("first attempt fails"), None])

    def handler(e, c):
        err = next(attempts)
        if err:
            raise err

    fn = ql.wrap(handler, receipt_hash_key=TEST_KEY, span_processor=SimpleSpanProcessor(fn_spans))
    ev = lambda_event(publish, topic, '{"order": 1}')
    with pytest.raises(RuntimeError):
        fn(copy.deepcopy(ev), ctx("req-1"))
    fn(copy.deepcopy(ev), ctx("req-2"))  # Lambda's retry of the asynchronous invocation

    s = to_store(list(exporter.get_finished_spans()) + list(fn_spans.get_finished_spans()))
    sub = ev["Records"][0]["EventSubscriptionArn"]
    key = f"~aws.sns~{sub.rsplit(':', 1)[-1]}:{r['MessageId']}"  # one subscription's delivery (section 29.3)
    t = queries.message(s, key, 2 ** 62, 900)
    assert [e["type"] for e in t["events"]] == ["published", "received", "lambda_outcome", "received", "lambda_outcome"]
    pub = t["events"][0]
    assert pub["sends_this_message"] is True and pub["sns_message_id"] == r["MessageId"]
    assert sorted(pub["joined_by"]) == ["envelope_message_id", "publish_id"]
    assert [(e["outcome"], e["delivery"]) for e in t["events"] if e["type"] == "lambda_outcome"] == [
        ("failed_exception", 1), ("success", 2)]
    assert t["state"] == "processed" and t["send_observed"] is True and t["deliveries"] == 2
    assert [i["state"] for i in queries.recent(s, 2 ** 62, 900, 10)] == ["processed"]



def test_sns_timelines_match_the_api_reference():
    """Every SNS-delivery state and notice validates against contract/openapi.yaml's Timeline (closed schemas)."""
    import sys
    sys.path.insert(0, str(Path(__file__).parent / "server"))
    from openapi_contract import contract
    from spans import SEC, T0, Consumer, sns_delivery_key, to_proto
    from trailbeam.server import queries
    from trailbeam.server.db import SqliteStore
    from trailbeam.server.otlp import decode

    f = Consumer("log-stream", scope="33333333-3333-4333-8333-333333333333")
    p = Consumer("publisher")
    sid = str(uuid.uuid4())
    spans = [p.publish(T0 + SEC, sid, start=T0)]
    for n in range(3):
        t = T0 + (2 + 60 * n) * SEC
        spans += [f.sns_deliver(t, sid, f"req-{n}", sns_ts_ms=T0 // 10**6, order=(None, 10 * n + 1)),
                  f.sns_outcome(t + SEC, sid, "failed_exception", f"req-{n}", error_type="E", order=(10 * n + 2,) * 2)]
    s = SqliteStore(":memory:")
    s.insert(decode(to_proto(spans).SerializeToString(), "application/x-protobuf").records)
    c = contract()
    for k in (1, 2, 3):  # failed after 1 and 2 attempts, probably dropped after 3
        rows = [r for r in s.message_rows(sns_delivery_key(sid))]
        cut = sorted(r["time_ns"] for r in rows if r["kind"] == "outcome")[k - 1]
        t = queries.message(s, sns_delivery_key(sid), T0 + 3600 * SEC, 900, rows=[r for r in rows if r["time_ns"] <= cut])
        assert t["state"] == ("probably_dropped" if k == 3 else "failed")
        assert c.errors("/components/schemas/Timeline", t) == []
