"""Contract 9a (QV-890, QV-855): an SNS delivery to a function (sns.deliver) and a Kinesis receive have no observed
start, and are read as the moment the function got the event. An SQS Lambda receive keeps its unknown start."""
import json
from pathlib import Path

from spans import SEC, T0, Consumer, sns_delivery_key
from trailbeam.server import order as order_mod
from trailbeam.server import queries

FIXTURES = Path(__file__).resolve().parents[3] / "ui" / "test" / "fixtures"
P = Consumer("producer", service="orders-api")
F = Consumer("2026/11/28/[$LATEST]0a1b2c", service="orders-fn", scope="22222222-2222-4222-8222-222222222222")
F2 = Consumer("2026/11/28/[$LATEST]9f8e7d", service="orders-fn", scope="33333333-3333-4333-8333-333333333333")
SNS_ID = "7c1d2e3f-4a5b-5c6d-8e7f-0a1b2c3d4e5f"


def _timeline(db, ingest, *spans):
    ingest(*spans)
    return queries.message(db, sns_delivery_key(SNS_ID), T0 + 3600 * SEC, 900)


def _by_type(t, typ):
    return [e for e in t["events"] if e["type"] == typ]


def test_the_lambda_fixtures_have_no_concurrent_group():
    for name in ("sns-lambda-timelines.json", "sns-lambda-fanout-timelines.json", "kinesis-lambda-timelines.json"):
        ts = json.loads((FIXTURES / name).read_text())["timelines"]
        assert ts and all(t["concurrent_groups"] == 0 for t in ts), name


def test_the_publish_and_each_failed_attempt_come_before_the_next_delivery(db, ingest):
    spans = [P.publish(T0 + SEC, SNS_ID, publish_id="pub-1", start=T0)]
    for n in (1, 2):
        t = T0 + (2 + 60 * (n - 1)) * SEC
        spans += [F.sns_deliver(t, SNS_ID, f"req-{n}", publish_id="pub-1", order=(None, 10 * n)),
                  F.sns_outcome(t + SEC // 2, SNS_ID, "failed_exception", f"req-{n}", error_type="RuntimeError",
                                order=(10 * n + 1, 10 * n + 1))]
    t = _timeline(db, ingest, *spans)
    assert t["concurrent_groups"] == 0
    first, second = _by_type(t, "received")
    whys = [a["why"] for a in first["after"]]
    assert len(whys) == 1 and "before the function got this event" in whys[0] and "SNS delivered" not in whys[0]
    assert [a["type"] for a in second["after"]] == ["lambda_outcome"]
    assert "before the function got this event" in second["after"][0]["why"]


def test_a_publish_still_in_flight_stays_concurrent_with_the_delivery(db, ingest):
    # SNS can invoke the function before Publish returns: the publish ended after the function got the event.
    t = _timeline(db, ingest, P.publish(T0 + 3 * SEC, SNS_ID, publish_id="pub-1", start=T0),
                  F.sns_deliver(T0 + 2 * SEC, SNS_ID, "req-1", publish_id="pub-1"),
                  F.sns_outcome(T0 + 4 * SEC, SNS_ID, "success", "req-1", order=(1, 1)))
    assert t["concurrent_groups"] == 1
    assert _by_type(t, "received")[0]["after"] == []


def test_two_deliveries_with_overlapping_times_stay_concurrent(db, ingest):
    # A duplicate: SNS delivered the message again before the first attempt's outcome, to another container.
    t = _timeline(db, ingest, P.publish(T0 + SEC, SNS_ID, publish_id="pub-1", start=T0),
                  F.sns_deliver(T0 + 2 * SEC, SNS_ID, "req-1", publish_id="pub-1"),
                  F2.sns_deliver(T0 + 3 * SEC, SNS_ID, "req-2", publish_id="pub-1"),
                  F.sns_outcome(T0 + 5 * SEC, SNS_ID, "success", "req-1"),
                  F2.sns_outcome(T0 + 6 * SEC, SNS_ID, "success", "req-2"))
    assert t["concurrent_groups"] == 1
    for d in _by_type(t, "received"):
        assert [a["type"] for a in d["after"]] == ["published"]


def _row(**kw):
    r = {"kind": "receive", "start_ns": None, "time_ns": 0, "order_scope": None, "order_issued": None,
         "order_returned": None, "queue": None, "receive_count": None, "sent_ts_ms": None, "first_receive_ts_ms": None,
         "mid": None}
    r.update(kw)
    return r


def test_a_kinesis_receive_is_the_functions_moment():
    mid = "~aws.kinesis~orders-stream:shardId-000000000000:49590338271490256608559692538361571095921575989136588898"
    put = _row(kind="send", mid=mid, start_ns=0, time_ns=10)
    recv = _row(mid=mid, time_ns=20, order_scope="s", order_returned=5)
    out = _row(kind="outcome", mid=mid, start_ns=21, time_ns=22, order_scope="s", order_issued=6, order_returned=6)
    recv2 = _row(mid=mid, time_ns=30, order_scope="s", order_returned=7)
    assert order_mod._edge_sources(put, recv) == ["clock"]
    assert order_mod._edge_sources(out, recv2) == ["clock", "process_order"]
    assert order_mod._edge_sources(recv, recv2) == []  # two deliveries: only through an outcome


def test_an_sqs_lambda_receive_keeps_its_unknown_start():
    send = _row(kind="send", mid="m-1", queue="orders", start_ns=0, time_ns=10)
    recv = _row(mid="m-1", queue="orders", time_ns=20, order_scope="s", order_returned=5)
    assert not order_mod.is_moment(recv)
    assert order_mod._edge_sources(send, recv) == []
