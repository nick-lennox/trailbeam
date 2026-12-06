"""Topics and streams as their own kind of place (QV-924, the QV-922 design's server part): the kind rule, the topic
key, and what /api/flows and the topic and stream series count."""
import sqlite3
import urllib.parse

import pytest

from spans import (SEC, T0, Consumer, kinesis_outcome, kinesis_put, kinesis_receive, sns_delivery_key,
                   to_proto)
from trailbeam.server import queues
from trailbeam.server.db import Database
from trailbeam.server.otlp import decode
from trailbeam.server.server import ApiError, App

MS = T0 // 1_000_000
TOPIC = "sns://topic/111122223333/us-east-1/orders-topic"
STREAM = "kinesis://stream/orders-stream"
SNS_IDS = ["95df01b4-ee98-5cb9-9903-4c221d41eb5e", "0b1c2d3e-ee98-5cb9-9903-4c221d41eb5e",
           "1c2d3e4f-ee98-5cb9-9903-4c221d41eb5e"]


def api(db, path, now_ms=MS + 3_600_000, **q):
    app = App(db, now=lambda: now_ms * 1_000_000)
    return app.api(path, {k: str(v) for k, v in q.items()})


def flows_by_key(db, now_ms=MS + 3_600_000, **q):
    d = api(db, "flows", now_ms, from_ms=q.get("from_ms", MS - 60_000), to_ms=q.get("to_ms", MS + 600_000))
    return {f["key"]: f for f in d["flows"]}, d


# ---- the kind rule and the topic key ------------------------------------------------------------------------------

@pytest.mark.parametrize("k, kind", [
    ("sns://topic/111122223333/us-east-1/orders", "topic"),
    ("kinesis://stream/orders", "stream"),
    ("111122223333/us-east-1/orders", "queue"),
    ("orders", "queue"),
    ("http://localhost:9324/queue/orders", "queue"),
    ("amqp://rabbitmq/%2F/orders", "queue"),
    ("amqp://rabbitmq/%2F/exchange/orders", "queue"),
])
def test_the_kind_of_a_key_is_its_prefix(k, kind):
    assert queues.kind_of(k) == kind
    assert queues.place_of_key(k).kind == kind


def test_a_topic_is_keyed_by_its_arn():
    assert queues.topic_key("arn:aws:sns:us-east-1:111122223333:orders-topic") == TOPIC
    assert queues.topic_key("arn:aws-cn:sns:cn-north-1:111122223333:t.fifo") == "sns://topic/111122223333/cn-north-1/t.fifo"
    assert queues.topic_key(None) is None and queues.topic_key("arn:aws:sqs:us-east-1:111122223333:q") is None
    assert queues.place_of_key(TOPIC) == ("orders-topic", "111122223333", "us-east-1", "topic")


def test_a_topic_or_stream_never_fits_a_queue_of_its_name():
    keys = [TOPIC, "orders-topic", "111122223333/us-east-1/orders-topic", STREAM, "orders-stream"]
    assert queues.resolve("orders-topic", keys)[0] == ["111122223333/us-east-1/orders-topic", "orders-topic"]
    assert queues.resolve("orders-topic", keys, queues.TOPIC)[0] == [TOPIC]
    assert queues.resolve("orders-stream", keys)[0] == ["orders-stream"]
    assert queues.resolve("orders-stream", keys, queues.STREAM)[0] == [STREAM]
    assert queues.labels({k: queues.place_of_key(k) for k in (TOPIC, "111122223333/us-east-1/orders-topic")}) == {
        TOPIC: "orders-topic", "111122223333/us-east-1/orders-topic": "orders-topic"}


# ---- topics ------------------------------------------------------------------------------------------------------

def sns_spans(failed_in_a_row=1, then_ok=False):
    """checkout publishes 2 messages to orders-topic; orders-fn gets each straight from SNS (one fails
    ``failed_in_a_row`` times, then succeeds once more with ``then_ok``), and the SQS queue orders-from-sns gets them
    through its subscription."""
    p, f, w = Consumer("p", service="checkout"), Consumer("f", service="orders-fn"), Consumer("w", service="fulfil")
    out = []
    for i, sns_id in enumerate(SNS_IDS[:2]):
        t = T0 + i * 10 * SEC
        out.append(p.publish(t, sns_id, start=t - SEC // 10))
        out.append(w.sns_receive(t + SEC, f"m-{i}", f"h-{i}", sns_id=sns_id, queue="orders-from-sns"))
        out.append(w.delete(t + 2 * SEC, f"h-{i}", queue="orders-from-sns"))
        tries = failed_in_a_row + then_ok if i == 1 else 1
        for a in range(tries):
            ta = t + SEC + a * 60 * SEC
            ok = i == 0 or a == failed_in_a_row
            out.append(f.sns_deliver(ta, sns_id, f"req-{i}-{a}"))
            out.append(f.sns_outcome(ta + SEC // 2, sns_id, "success" if ok else "failed_exception", f"req-{i}-{a}",
                                     error_type=None if ok else "TimeoutError"))
    return out


def test_an_sns_fed_queue_names_its_producer_through_the_topic(db, ingest):
    ingest(*sns_spans())
    flows, d = flows_by_key(db)
    q = flows["000000000000//orders-from-sns"]
    assert (q["kind"], q["sent"], q["arrived"], q["producers"]) == ("queue", 0, 2, [])
    assert q["via"] == [{"topic": "orders-topic", "key": TOPIC, "n": 2, "publishers": [{"name": "checkout", "n": 2}]}]
    t = flows[TOPIC]
    assert (t["kind"], t["name"], t["account"], t["region"]) == ("topic", "orders-topic", "111122223333", "us-east-1")
    assert t["topic"]["published"] == 2 and t["topic"]["publishers"] == [{"name": "checkout", "n": 2}]
    queue_sub, fn_sub = t["topic"]["subscriptions"]
    assert queue_sub == {"id": "000000000000//orders-from-sns", "kind": "queue", "name": "orders-from-sns",
                         "key": "000000000000//orders-from-sns", "delivered": 2, "attempts": 2, "processed": 0,
                         "failed": 0, "probablyDropped": 0, "unfinished": 0, "lastMs": None}
    assert (fn_sub["kind"], fn_sub["name"], fn_sub["delivered"], fn_sub["attempts"], fn_sub["processed"],
            fn_sub["failed"], fn_sub["probablyDropped"], fn_sub["unfinished"]) == (
        "function", "orders-fn", 2, 2, 1, 1, 0, 1)
    # a publish is one message entered, however many subscriptions it reached (QV-922 design 10)
    assert d["entries"] == {"sent": 0, "published": 2, "put": 0}


def test_three_failed_attempts_are_a_probably_dropped_delivery(db, ingest):
    ingest(*sns_spans(failed_in_a_row=3))
    t = flows_by_key(db)[0][TOPIC]["topic"]
    fn = next(s for s in t["subscriptions"] if s["kind"] == "function")
    assert (fn["delivered"], fn["attempts"], fn["failed"], fn["probablyDropped"]) == (2, 4, 3, 1)
    assert fn["unfinished"] == 1  # one delivery, however many of its attempts failed (QV-925)


def test_unfinished_counts_deliveries_whose_latest_attempt_failed(db, ingest):
    """failed attempts and dropped deliveries don't add up to unfinished ones: a retry that succeeds ends one."""
    ingest(*sns_spans(failed_in_a_row=2, then_ok=True))
    fn = next(s for s in flows_by_key(db)[0][TOPIC]["topic"]["subscriptions"] if s["kind"] == "function")
    assert (fn["delivered"], fn["attempts"], fn["processed"], fn["failed"], fn["probablyDropped"],
            fn["unfinished"]) == (2, 4, 2, 2, 0, 0)
    d = api(db, "topics/orders-topic/series", from_ms=MS - 60_000, to_ms=MS + 600_000, step_s=3600)
    fn = next(s for s in d["subscriptions"] if s["kind"] == "function")
    assert (fn["failed"], fn["unfinished"]) == (2, 0)


def test_the_topic_series_counts_unfinished_deliveries(db, ingest):
    ingest(*sns_spans(failed_in_a_row=3))
    d = api(db, "topics/orders-topic/series", from_ms=MS - 60_000, to_ms=MS + 600_000, step_s=3600)
    q, fn = d["subscriptions"]
    assert (q["kind"], q["unfinished"]) == ("queue", 0)
    assert (fn["failed"], fn["probably_dropped"], fn["unfinished"]) == (3, 1, 1)


def test_a_failure_in_the_last_5_minutes_is_failing_now(db, ingest):
    ingest(*sns_spans())
    assert flows_by_key(db, now_ms=MS + 4 * 60_000)[0][TOPIC]["topic"]["failedNow"] is True
    assert flows_by_key(db, now_ms=MS + 30 * 60_000)[0][TOPIC]["topic"]["failedNow"] is False


def test_a_topic_and_an_sqs_queue_of_one_name_stay_apart(db, ingest):
    """Before QV-924 an SNS delivery straight to Lambda was keyed by the bare topic name, which went to the SQS queue
    of that name: one flow with both's receives."""
    s = Consumer("s", service="billing")
    ingest(*sns_spans(), s.send(T0, "q-1", queue="orders-topic"), s.receive(T0 + SEC, "q-1", "hq", queue="orders-topic"))
    flows = flows_by_key(db)[0]
    q, t = flows["000000000000//orders-topic"], flows[TOPIC]
    assert (q["kind"], q["queue"], q["sent"], q["received"], [c["name"] for c in q["consumers"]]) == (
        "queue", "orders-topic", 1, 1, ["billing"])
    assert (t["kind"], t["queue"], t["sent"], t["received"], [c["name"] for c in t["consumers"]]) == (
        "topic", "orders-topic", 0, 2, ["orders-fn"])
    # each kind's page reads its own, and each names the other
    qs = api(db, "queues/orders-topic/series", from_ms=MS - 60_000, to_ms=MS + 600_000, step_s=3600)
    assert (qs["kind"], qs["found"], sum(b["receives"] for b in qs["series"])) == ("queue", True, 1)
    assert qs["others"] == [{"kind": "topic", "key": TOPIC, "name": "orders-topic"}]
    ts = api(db, "topics/orders-topic/series", from_ms=MS - 60_000, to_ms=MS + 600_000, step_s=3600)
    assert (ts["kind"], ts["found"], sum(b["attempts"] for b in ts["series"])) == ("topic", True, 2)
    assert ts["others"] == [{"kind": "queue", "key": "000000000000//orders-topic", "name": "orders-topic"}]


def test_an_old_queue_link_to_a_topic_finds_no_queue_and_names_the_topic(db, ingest):
    ingest(*sns_spans())
    d = api(db, "queues/orders-topic/series", from_ms=MS - 60_000, to_ms=MS + 600_000)
    assert (d["found"], d["series"], d["others"]) == (False, [], [{"kind": "topic", "key": TOPIC,
                                                                   "name": "orders-topic"}])
    with pytest.raises(ApiError, match="is not a topic key"):
        api(db, f"topics/{urllib.parse.quote(STREAM, safe='')}/series")


def test_the_topic_series(db, ingest):
    ingest(*sns_spans())
    d = api(db, "topics/orders-topic/series", from_ms=MS - 60_000, to_ms=MS + 600_000, step_s=3600, split="version")
    assert d["topic"] == {"key": TOPIC, "name": "orders-topic", "arn": "arn:aws:sns:us-east-1:111122223333:orders-topic",
                          "account": "111122223333", "region": "us-east-1", "fifo": False}
    [b] = d["series"]
    assert {k: b[k] for k in ("published", "arrived_queues", "first_attempts", "attempts", "processed", "failed",
                              "probably_dropped", "no_publish_deliveries")} == {
        "published": 2, "arrived_queues": 2, "first_attempts": 2, "attempts": 2, "processed": 1, "failed": 1,
        "probably_dropped": 0, "no_publish_deliveries": 0}
    assert b["p95_deliver_ms"] == 1000  # the publish's end to the first attempt
    assert d["publishers"] == [{"service": "checkout", "published": 2, "versions": [], "last_ms": MS + 10_000}]
    assert [(s["kind"], s["name"], s["delivered"]) for s in d["subscriptions"]] == [
        ("queue", "orders-from-sns", 2), ("function", "orders-fn", 2)]


def sqs_only_spans(publish=True, topic="orders-topic"):
    """checkout publishes 2 messages to ``topic`` (not traced: ``publish`` False); the SQS queue orders-from-sns gets
    them through its subscription, and no Lambda subscribes: no event is on the topic's own key."""
    p, w = Consumer("p", service="checkout"), Consumer("w", service="fulfil")
    out = []
    for i, sns_id in enumerate(SNS_IDS[:2]):
        t = T0 + i * 10 * SEC
        if publish:
            out.append(p.publish(t, sns_id, topic=topic, start=t - SEC // 10))
        out.append(w.sns_receive(t + SEC, f"m-{i}", f"h-{i}", sns_id=sns_id, topic=topic, queue="orders-from-sns"))
        out.append(w.delete(t + 2 * SEC, f"h-{i}", queue="orders-from-sns"))
    return out


@pytest.mark.parametrize("topic", ["orders-topic", "orders-topic.fifo"])
def test_a_topic_that_feeds_only_queues_is_found_by_its_name(db, ingest, topic):
    """SNS to SQS, and every FIFO topic (SNS FIFO can't deliver to Lambda): no queue event is on the topic's key."""
    ingest(*sqs_only_spans(topic=topic))
    key = f"sns://topic/111122223333/us-east-1/{topic}"
    window = dict(from_ms=MS - 60_000, to_ms=MS + 600_000, step_s=3600)
    t = api(db, f"topics/{topic}/series", **window)
    assert (t["found"], t["topic"]["key"], t["topic"]["arn"], t["topic"]["fifo"]) == (
        True, key, f"arn:aws:sns:us-east-1:111122223333:{topic}", topic.endswith(".fifo"))
    assert [(s["kind"], s["name"], s["delivered"]) for s in t["subscriptions"]] == [("queue", "orders-from-sns", 2)]
    assert sum(b["published"] for b in t["series"]) == 2
    assert t == api(db, f"topics/{urllib.parse.quote(key, safe='')}/series", **window)
    # an old /queue?name=<topic> link is sent on to the topic
    q = api(db, f"queues/{topic}/series", **window)
    assert (q["found"], q["others"]) == (False, [{"kind": "topic", "key": key, "name": topic}])


def test_a_topic_named_only_by_the_envelope_is_the_queues_via(db, ingest):
    """The publisher isn't traced: the queue's receives name the topic (trailbeam.sns.topic_arn), and nothing else."""
    ingest(*sqs_only_spans(publish=False))
    flows, d = flows_by_key(db)
    q = flows["000000000000//orders-from-sns"]
    assert q["via"] == [{"topic": "orders-topic", "key": TOPIC, "n": 2, "publishers": []}]
    t = flows[TOPIC]
    assert (t["kind"], t["topic"]["published"]) == ("topic", 0)
    assert [(s["kind"], s["delivered"]) for s in t["topic"]["subscriptions"]] == [("queue", 2)]
    assert api(db, "topics/orders-topic/series", from_ms=MS - 60_000, to_ms=MS + 600_000)["found"] is True
    assert d["entries"] == {"sent": 0, "published": 0, "put": 0}


def test_the_tenants_page_counts_entries_by_kind(db, ingest):
    ingest(*sns_spans(), *stream_spans())
    d = api(db, "tenants", from_ms=MS - 60_000, to_ms=MS + 600_000)
    assert d["entries"] == {"sent": d["total_sent"] - 4, "published": 2, "put": 4}


# ---- streams -----------------------------------------------------------------------------------------------------

def stream_spans():
    """Four records put to orders-stream and a throttled put: 111 processed, 112 processed after a retry, 113 failed
    twice in a row at the checkpoint (blocking its shard), 114 never read."""
    p, k = Consumer("p", service="clicks"), Consumer("k", service="stream-fn")
    out = [kinesis_put(p, T0, "111"), kinesis_put(p, T0 + SEC, "112"), kinesis_put(p, T0 + 2 * SEC, "113"),
           kinesis_put(p, T0 + 3 * SEC, "114"),
           kinesis_put(p, T0 + 4 * SEC, None, error="ProvisionedThroughputExceededException"),
           kinesis_receive(k, T0 + 10 * SEC, "111", "r-1", arrival_ms=MS + 500),
           kinesis_outcome(k, T0 + 11 * SEC, "111", "success", "none", "r-1"),
           kinesis_receive(k, T0 + 10 * SEC, "112", "r-2", arrival_ms=MS + 1000),
           kinesis_outcome(k, T0 + 11 * SEC, "112", "failed_exception", "from_this_record", "r-2", error_type="E"),
           kinesis_receive(k, T0 + 20 * SEC, "112", "r-3"),
           kinesis_outcome(k, T0 + 21 * SEC, "112", "success", "none", "r-3")]
    for a in range(2):
        t = T0 + (30 + a * 10) * SEC
        out += [kinesis_receive(k, t, "113", f"r-b{a}"),
                kinesis_outcome(k, t + SEC, "113", "failed_exception", "from_this_record", f"r-b{a}",
                                error_type="IllegalStateException")]
    return out


def test_a_stream_counts_its_puts_attempts_and_failures(db, ingest):
    ingest(*stream_spans())
    flows, d = flows_by_key(db, now_ms=MS + 3 * 60_000)
    s = flows[STREAM]
    assert (s["kind"], s["name"], s["sent"]) == ("stream", "orders-stream", 4)
    assert s["stream"] == {"put": 4, "putFailed": 1, "putFailedNow": 1, "putOkNow": 4,
                           "putErrors": [{"code": "ProvisionedThroughputExceededException", "n": 1,
                                         "lastMs": MS + 4_000}],
                           "attempts": 5, "retries": 3, "processed": 2, "willBeRetried": 0, "blocking": 1,
                           "notDeliveredOld": 0, "shardsSeen": 1}
    assert d["entries"] == {"sent": 0, "published": 0, "put": 4}
    # 114 was put 3 minutes before now: not read yet only past TRAILBEAM_STREAM_NOT_READ_S
    later = flows_by_key(db, now_ms=MS + 10 * 60_000)[0][STREAM]["stream"]
    assert (later["notDeliveredOld"], later["putFailedNow"], later["putOkNow"]) == (1, 0, 0)


def test_the_stream_series(db, ingest):
    ingest(*stream_spans())
    d = api(db, "streams/orders-stream/series", now_ms=MS + 10 * 60_000, from_ms=MS - 60_000, to_ms=MS + 600_000,
            step_s=3600)
    assert d["stream"] == {"key": STREAM, "name": "orders-stream",
                           "arn": "arn:aws:kinesis:us-east-1:111122223333:stream/orders-stream",
                           "account": "111122223333", "region": "us-east-1"}
    [b] = d["series"]
    assert {k: b[k] for k in ("put", "put_failed", "attempts", "retries", "processed", "newly_blocked")} == {
        "put": 4, "put_failed": 1, "attempts": 5, "retries": 3, "processed": 2, "newly_blocked": 1}
    assert b["p95_stream_ms"] == 9500  # arrival on the stream to the first attempt
    [blocked] = d["blocked"]
    assert {k: blocked[k] for k in ("shard", "function", "sequence_number", "failed_in_a_row", "since_ms", "error_type",
                                    "later_not_processed")} == {
        "shard": "shardId-000000000000", "function": "stream-fn", "sequence_number": "113", "failed_in_a_row": 2,
        "since_ms": MS + 30_000, "error_type": "IllegalStateException", "later_not_processed": 1}
    assert [(s["shard"], s["state"]) for s in d["shards"]] == [("shardId-000000000000", "blocked")]
    assert d["not_delivered_old"] == 1
    assert d["put_errors"] == [{"code": "ProvisionedThroughputExceededException", "n": 1, "services": ["clicks"],
                                "last_ms": MS + 4_000}]
    assert d["putters"] == [{"service": "clicks", "put": 4, "failed": 1, "versions": [], "last_ms": MS + 4_000}]


def test_the_not_read_threshold_is_the_servers(db, ingest):
    ingest(*stream_spans())
    app = App(db, now=lambda: (MS + 3 * 60_000) * 1_000_000, stream_not_read_s=60)
    d = app.api("flows", {"from_ms": str(MS - 60_000), "to_ms": str(MS + 600_000)})
    assert next(f for f in d["flows"] if f["key"] == STREAM)["stream"]["notDeliveredOld"] == 1


# ---- upgrading a store ----------------------------------------------------------------------------------------------

def test_schema_37_moves_sns_deliveries_off_the_bare_topic_name(tmp_path):
    """Before 37 an SNS delivery straight to Lambda had its queue events under the bare topic name, and queue_rollup
    counted neither lambda_ok nor failed: 37 builds both again from the spans."""
    path = str(tmp_path / "s.sqlite")
    db = Database(path)
    spans = sns_spans()
    db.insert(decode(to_proto(spans).SerializeToString(), "application/x-protobuf").records)
    key = sns_delivery_key(SNS_IDS[0])
    db.close()
    c = sqlite3.connect(path)
    c.execute("UPDATE queue_events SET queue_key = 'orders-topic' WHERE queue_key = ?", (TOPIC,))
    c.execute("DELETE FROM queue_rollup")
    c.execute("UPDATE schema_version SET version = 36 WHERE version = 37")
    c.commit()
    c.close()
    db = Database(path)
    assert db.migrated == [37]
    assert TOPIC in db.queue_keys() and "orders-topic" not in db.queue_keys()
    assert {e[1] for e in db.queue_events([TOPIC], MS - 60_000, MS + 600_000) if e[6] == key} >= {"receive", "lambda_ok"}
    assert db.query("SELECT 1 FROM sqlite_master WHERE name = 'spans_put_failed'")
    flows = {f["key"]: f for f in App(db, now=lambda: T0).api("flows", {"from_ms": str(MS - 60_000),
                                                                         "to_ms": str(MS + 600_000)})["flows"]}
    assert flows[TOPIC]["topic"]["published"] == 2
    db.close()


def test_the_not_read_threshold_defaults_to_5_minutes(monkeypatch):
    from trailbeam.server.__main__ import build_parser
    monkeypatch.delenv("TRAILBEAM_STREAM_NOT_READ_S", raising=False)
    assert queues.STREAM_NOT_READ_MS == 300_000 and build_parser().parse_args([]).stream_not_read == 300
    monkeypatch.setenv("TRAILBEAM_STREAM_NOT_READ_S", "90")
    assert build_parser().parse_args([]).stream_not_read == 90
