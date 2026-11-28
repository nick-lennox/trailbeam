"""Kinesis Data Streams records (contract/span-contract-kinesis.md, schema version 4), through the Store interface
only: every backend keys a record ``~aws.kinesis~<stream>:<shardId>:<sequenceNumber>``, shows its put, each Lambda
attempt and that attempt's outcome on one timeline, says when Lambda will deliver it again, and flags the record that
keeps failing at the checkpoint as blocking its shard. SQS, SNS and RabbitMQ messages are not touched."""
import sys
from pathlib import Path

from trailbeam.server import queries
from trailbeam.server.otlp import decode

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "server"))
from spans import (SEC, T0, Consumer, kinesis_outcome, kinesis_put, kinesis_receive,  # noqa: E402
                   to_proto)

LT = 900
NOW = T0 + 3600 * SEC
SEQ = "49590338271490256608559692538361571095921575989136588898"
SEQ2 = "49590338271490256608559692540925702759324208523137515618"
SHARD = "shardId-000000000000"
KEY = f"~aws.kinesis~orders-stream:{SHARD}:{SEQ}"
KEY2 = f"~aws.kinesis~orders-stream:{SHARD}:{SEQ2}"

P = Consumer("producer", service="orders-api", scope="11111111-1111-4111-8111-111111111111")
F = Consumer("2026/11/28/[$LATEST]0a1b2c", service="orders-fn", scope="22222222-2222-4222-8222-222222222222")


def put(s, *spans):
    d = decode(to_proto(list(spans)).SerializeToString(), "application/x-protobuf")
    assert d.rejected == []
    return s.insert(d.records)


def types(t):
    return [e["type"] for e in t["events"]]


def codes(t):
    return [n["code"] for n in t["notices"]]


def listed(s, key=KEY, now=NOW):
    [item] = [i for i in queries.recent(s, now, LT, 100) if i["message_id"] == key]
    return item


def attempt(n, seq, outcome, retry, inv=None, error_type=None):
    """Attempt ``n`` of the function at the record, ten seconds apart; ``outcome`` None: no outcome."""
    t = T0 + (2 + 10 * (n - 1)) * SEC
    inv = inv or f"req-{n}"
    out = [kinesis_receive(F, t, seq, inv, arrival_ms=T0 // 1_000_000 + 500, order=(None, 10 * n))]
    if outcome is not None:
        out.append(kinesis_outcome(F, t + SEC // 2, seq, outcome, retry, inv, error_type=error_type,
                                   order=(10 * n + 1, 10 * n + 1)))
    return out


def test_put_delivery_and_outcome_are_one_record(new_store):
    s = new_store()
    put(s, kinesis_put(P, T0 + SEC, SEQ, start=T0, order=(1, 2)), *attempt(1, SEQ, "success", "none"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["message_id"] == KEY and types(t) == ["sent", "received", "lambda_outcome"]
    sent, rec, out = t["events"]
    assert (sent["queue"], sent["shard_id"], sent["sequence_number"]) == ("orders-stream", SHARD, SEQ)
    assert (rec["receive_count"], rec["start_observed"], rec["shard_id"]) == (None, False, SHARD)
    assert rec["stream_arn"] == "arn:aws:kinesis:us-east-1:111122223333:stream/orders-stream"
    assert rec["arrival_timestamp_ms"] == T0 // 1_000_000 + 500
    assert (out["outcome"], out["retry"], out["will_be_retried"], out["delivery"]) == ("success", "none", False, 1)
    assert t["state"] == "processed" and t["send_observed"] is True and codes(t) == []
    assert "deleted_by_lambda" not in types(t)  # no queue, no inferred delete
    assert t["kinesis"] == {"stream": "orders-stream", "stream_arn": rec["stream_arn"], "shard_id": SHARD,
                            "sequence_number": SEQ, "shard_blocked": False, "failed_in_a_row": 0}
    assert listed(s)["state"] == "processed"


def test_a_failed_batch_item_marks_the_records_after_it_will_be_retried(new_store):
    s = new_store()
    put(s, kinesis_put(P, T0 + SEC, SEQ, start=T0), kinesis_put(P, T0 + SEC, SEQ2, start=T0),
        *attempt(1, SEQ, "failed_reported", "from_this_record"),
        *attempt(1, SEQ2, "success", "after_earlier_failure"))
    t1, t2 = queries.message(s, KEY, NOW, LT), queries.message(s, KEY2, NOW, LT)
    assert t1["state"] == "will_be_retried" == t2["state"]
    assert codes(t1) == ["kinesis_will_be_retried"] == codes(t2)
    assert [e["will_be_retried"] for e in t2["events"] if e["type"] == "lambda_outcome"] == [True]
    assert listed(s, KEY)["state"] == "will_be_retried" == listed(s, KEY2)["state"]
    # Lambda resumes from the failed record, and both succeed this time
    put(s, *attempt(2, SEQ, "success", "none"), *attempt(2, SEQ2, "success", "none"))
    assert queries.message(s, KEY, NOW, LT)["state"] == "processed" == listed(s, KEY)["state"]
    assert queries.message(s, KEY2, NOW, LT)["state"] == "processed" == listed(s, KEY2)["state"]


def test_a_record_that_keeps_failing_at_the_checkpoint_blocks_its_shard(new_store):
    s = new_store()
    put(s, *attempt(1, SEQ, "failed_exception", "from_this_record", error_type="ValueError"))
    assert queries.message(s, KEY, NOW, LT)["state"] == "will_be_retried"
    put(s, *attempt(2, SEQ, "failed_exception", "from_this_record", error_type="ValueError"),
        *attempt(3, SEQ, "failed_exception", "from_this_record", error_type="ValueError"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "blocking_shard" and t["kinesis"]["shard_blocked"] is True
    assert t["kinesis"]["failed_in_a_row"] == 3 and t["deliveries"] == 3
    [n] = [n for n in t["notices"] if n["code"] == "kinesis_shard_blocked"]
    assert f"shard {SHARD} of stream orders-stream" in n["message"] and "MaximumRetryAttempts" in n["message"]
    assert listed(s)["state"] == "blocking_shard"
    assert queries.stuck(s, NOW, LT, 1, 100) == []  # on no queue: its state says it, not the Stuck list
    put(s, *attempt(4, SEQ, "success", "none"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "processed" and t["kinesis"]["shard_blocked"] is False
    assert listed(s)["state"] == "processed"


def test_records_retried_after_an_earlier_failure_do_not_block_the_shard(new_store):
    s = new_store()
    put(s, *attempt(1, SEQ2, "success", "after_earlier_failure"), *attempt(2, SEQ2, "success", "after_earlier_failure"),
        *attempt(3, SEQ2, "success", "after_earlier_failure"))
    t = queries.message(s, KEY2, NOW, LT)
    assert t["state"] == "will_be_retried" and t["kinesis"]["failed_in_a_row"] == 0
    assert listed(s, KEY2)["state"] == "will_be_retried"


def test_an_attempt_without_an_outcome_is_processing_then_will_be_retried(new_store):
    s = new_store()
    put(s, *attempt(1, SEQ, None, None))
    soon = T0 + 5 * SEC
    assert queries.message(s, KEY, soon, LT)["state"] == "processing" == listed(s, now=soon)["state"]
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "will_be_retried" == listed(s)["state"]
    assert "lambda_invocation_ended_without_outcome" in types(t)


def test_a_put_alone_is_not_delivered_and_a_failed_put_is_no_record(new_store):
    s = new_store()
    put(s, kinesis_put(P, T0 + SEC, SEQ, start=T0), kinesis_put(P, T0 + SEC, None, error="InternalFailure", start=T0, index=1))
    t = queries.message(s, KEY, NOW, LT)
    assert types(t) == ["sent"] and t["state"] == "not_delivered" == listed(s)["state"]
    assert [i["message_id"] for i in queries.recent(s, NOW, LT, 100)] == [KEY]  # the failed entry joins nothing


def test_one_sequence_number_on_two_shards_or_streams_is_two_records(new_store):
    s = new_store()
    put(s, *attempt(1, SEQ, "success", "none"),
        kinesis_receive(F, T0 + 3 * SEC, SEQ, "req-x", shard="shardId-000000000001"),
        kinesis_receive(F, T0 + 3 * SEC, SEQ, "req-y", stream="audit-stream"),
        Consumer().receive(T0 + 4 * SEC, f"{SHARD}:{SEQ}", "rh-x"))  # an SQS message with the same ID text
    ids = {i["message_id"] for i in queries.recent(s, NOW, LT, 100)}
    assert ids == {KEY, f"~aws.kinesis~orders-stream:shardId-000000000001:{SEQ}",
                   f"~aws.kinesis~audit-stream:{SHARD}:{SEQ}", f"{SHARD}:{SEQ}"}
    assert queries.message(s, KEY, NOW, LT)["deliveries"] == 1
    assert types(queries.message(s, f"{SHARD}:{SEQ}", NOW, LT)) == ["received"]


def test_ingest_rejects_what_k8_rejects(new_store):
    def reason(span):
        return decode(to_proto([span]).SerializeToString(), "application/x-protobuf").rejected

    ok = kinesis_receive(F, T0, SEQ, "req-1")
    assert reason(ok) == []
    bad = kinesis_receive(F, T0, SEQ, "req-1")
    bad.attrs["trailbeam.schema_version"] = 3
    assert reason(bad) == ["kinesis span with trailbeam.schema_version 3; needs 4"]
    bad = kinesis_receive(F, T0, SEQ, "req-1")
    bad.attrs["trailbeam.kinesis.stream_arn"] = "arn:aws:kinesis:us-east-1:111122223333:stream/other"
    assert reason(bad) == ["kinesis.receive span without a valid trailbeam.kinesis.stream_arn naming its stream"]
    bad = kinesis_outcome(F, T0, SEQ, "success", "maybe", "req-1")
    assert reason(bad)[0].startswith("kinesis.outcome span with trailbeam.kinesis.retry 'maybe'")
    bad = kinesis_receive(F, T0, "12x", "req-1")
    assert reason(bad) == ["kinesis.receive span without trailbeam.kinesis.sequence_number"]
    bad = kinesis_put(P, T0, SEQ)
    bad.attrs["messaging.system.name"] = "aws.sqs"
    assert reason(bad) == ["kinesis span with messaging.system.name 'aws.sqs'; needs 'aws.kinesis'"]
    bad = kinesis_put(P, T0, SEQ)
    del bad.attrs["trailbeam.kinesis.shard_id"]
    assert reason(bad)[0].startswith("kinesis.put_record span with trailbeam.result ok and no valid")
