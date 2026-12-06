"""Kinesis Data Streams records (contract/span-contract-kinesis.md, schema version 4), through the Store interface
only: every backend keys a record ``~aws.kinesis~<stream>:<shardId>:<sequenceNumber>``, shows its put, each Lambda
attempt and that attempt's outcome on one timeline, says when Lambda will deliver it again, and flags the record that
keeps failing at the checkpoint as blocking its shard. SQS, SNS and RabbitMQ messages are not touched."""
import sys
from pathlib import Path

import pytest

from trailbeam.server import causes, queries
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


def unfinished(s, now=NOW):
    """The cause groups of the store's unfinished messages, as GET /api/causes makes them."""
    r = causes.read_unfinished(s, now, LT, None, 1)
    return causes.group(r["classified"], r["first_seen"])


def types(t):
    return [e["type"] for e in t["events"]]


def codes(t):
    return [n["code"] for n in t["notices"]]


def listed(s, key=KEY, now=NOW):
    [item] = [i for i in queries.recent(s, now, LT, 100) if i["message_id"] == key]
    return item


ARRIVAL = T0 // 1_000_000 + 500
NO_ARRIVAL = object()


def attempt(n, seq, outcome, retry, inv=None, error_type=None, account="111122223333", function="orders-fn",
            arrival_ms=ARRIVAL, after=0):
    """Attempt ``n`` of the function at the record, ten seconds apart, ``after`` ns later; ``outcome`` None: no
    outcome. ``arrival_ms``: the record's arrival time (NO_ARRIVAL: none)."""
    t = T0 + after + (2 + 10 * (n - 1)) * SEC
    inv = inv or f"req-{n}"
    out = [kinesis_receive(F, t, seq, inv, arrival_ms=None if arrival_ms is NO_ARRIVAL else arrival_ms,
                           order=(None, 10 * n), account=account, function=function)]
    if outcome is not None:
        out.append(kinesis_outcome(F, t + SEC // 2, seq, outcome, retry, inv, error_type=error_type,
                                   order=(10 * n + 1, 10 * n + 1), account=account, function=function))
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
    assert rec["arrival_timestamp_ms"] == ARRIVAL
    assert (out["outcome"], out["retry"], out["will_be_retried"], out["delivery"]) == ("success", "none", False, 1)
    assert t["state"] == "processed" and t["send_observed"] is True and codes(t) == []
    assert "deleted_by_lambda" not in types(t)  # no queue, no inferred delete
    assert t["kinesis"] == {"stream": "orders-stream", "stream_arn": rec["stream_arn"], "shard_id": SHARD,
                            "sequence_number": SEQ, "shard_blocked": False, "failed_in_a_row": 0,
                            "function": "orders-fn",
                            "functions": [{"function": "orders-fn", "stream_arn": rec["stream_arn"],
                                           "state": "processed", "attempts": 1, "failed_in_a_row": 0}]}
    assert rec["function"] == out["function"] == "orders-fn"
    assert listed(s)["state"] == "processed"


@pytest.mark.parametrize("arrival_ms, shown", [(253_402_300_799_999, True), (253_402_300_800_000, False),
                                               (1_700_000_000_500_000, False)])
def test_an_arrival_time_a_date_cannot_hold_is_left_out_not_an_error(new_store, arrival_ms, shown):
    # K4: the last millisecond of the year 9999 is the latest the timeline shows. A later one (here a test event's
    # time in milliseconds, multiplied by 1000 by an older hook) used to fail the record's page with a ValueError.
    s = new_store()
    put(s, kinesis_receive(F, T0 + 2 * SEC, SEQ, "req-1", arrival_ms=arrival_ms, order=(None, 10)),
        kinesis_outcome(F, T0 + 3 * SEC, SEQ, "success", "none", "req-1", order=(11, 11)))
    t = queries.message(s, KEY, NOW, LT)
    rec = t["events"][0]
    assert rec["type"] == "received"
    assert ("arrival_timestamp_ms" in rec, "arrival_timestamp" in rec) == (shown, shown)
    assert t["state"] == "processed"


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
    # QV-872, QV-893: with a ParallelizationFactor above 1 Lambda promises the order only per partition key
    assert "at least the later records with this record's partition key are held back" in n["message"]
    assert listed(s)["state"] == "blocking_shard"
    # on no queue, and not processed: on the Stuck list, and its cause in Issues (QV-919)
    assert [i["state"] for i in queries.stuck(s, NOW, LT, 1, 100)] == ["blocking_shard"]
    [g] = unfinished(s)
    assert (g["kind"], g["count"], g["examples"]) == ("shard_blocked", 1, [KEY])
    assert g["label"] == "Kinesis shard blocked by orders-fn, which raised ValueError"
    put(s, *attempt(4, SEQ, "success", "none"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "processed" and t["kinesis"]["shard_blocked"] is False
    assert queries.stuck(s, NOW, LT, 1, 100) == [] and unfinished(s) == []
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


ARN_A = "arn:aws:kinesis:us-east-1:111122223333:stream/orders-stream"
ARN_B = "arn:aws:kinesis:us-east-1:999988887777:stream/orders-stream"
KEY1 = f"~aws.kinesis~orders-stream:{SHARD}:1"


def test_streams_of_one_name_in_two_accounts_are_told_apart_by_arn(new_store):
    """QV-870: two accounts' streams named orders-stream both give sequence number 1. The key is the same, so the
    rows share one timeline; the state is that of the account whose attempts are worst off, its ARN is shown, and a
    notice says the key holds more than one record. Either order: the other account's success, before or after,
    hides nothing."""
    for b_first in (False, True):
        s = new_store(name=f"b_first_{b_first}")
        a = attempt(3 if b_first else 1, "1", "success", "none", inv="a-1")
        b = [*attempt(1 if b_first else 2, "1", "failed_exception", "from_this_record", inv="b-1",
                      error_type="ValueError", account="999988887777"),
             *attempt(2 if b_first else 3, "1", "failed_exception", "from_this_record", inv="b-2",
                      error_type="ValueError", account="999988887777")]
        put(s, kinesis_put(P, T0 + SEC, "1", start=T0), *a, *b)
        t = queries.message(s, KEY1, NOW, LT)
        assert t["state"] == "blocking_shard", b_first
        assert t["kinesis"]["stream_arn"] == ARN_B and t["kinesis"]["failed_in_a_row"] == 2
        assert t["kinesis"]["shard_blocked"] is True
        assert codes(t) == ["kinesis_shard_blocked", "kinesis_records_merged"]
        merged = t["notices"][-1]["message"]
        assert ARN_A in merged and ARN_B in merged and f"The state is that of {ARN_B}" in merged
        assert sorted({e["stream_arn"] for e in t["events"] if e["type"] == "received"}) == [ARN_A, ARN_B]
        assert listed(s, KEY1)["state"] == "blocking_shard"


def test_one_sequence_number_returned_to_two_puts_is_flagged(new_store):
    """QV-870: moto numbers each shard's records 1, 2, 3, with one account and region, so a stream created again (a
    new test run) gives the same key to a new record. Two puts that Kinesis gave one sequence number are two records."""
    s = new_store()
    put(s, kinesis_put(P, T0 + SEC, "1", start=T0), *attempt(1, "1", "success", "none"),
        kinesis_put(P, T0 + 100 * SEC, "1", start=T0 + 99 * SEC))
    t = queries.message(s, KEY1, NOW, LT)
    assert t["state"] == "processed" and codes(t) == ["kinesis_records_merged"]
    assert "returned this shard and sequence number to 2 puts" in t["notices"][0]["message"]
    assert "The state is that of" not in t["notices"][0]["message"]  # one ARN: nothing to choose


RUN2 = 50 * 60 * SEC  # a second test run, fifty minutes later
ARRIVAL2 = ARRIVAL + RUN2 // 1_000_000


def test_a_stream_created_again_is_told_apart_by_arrival_time(new_store):
    """QV-885: moto, or a stream deleted and created again, gives a new record sequence number 1 under the same ARN.
    The puts were not traced, so only the arrival time (set once by Kinesis, the same on every delivery) tells the
    records apart: each record's attempts are counted apart, and the key is flagged. Each record failed once, so
    neither is blocking its shard."""
    fail = ("failed_exception", "from_this_record")
    s = new_store()
    put(s, *attempt(1, "1", *fail, inv="run1-1", error_type="ValueError"),
        *attempt(11, "1", *fail, inv="run2-1", error_type="ValueError", arrival_ms=ARRIVAL2, after=RUN2))
    t = queries.message(s, KEY1, NOW, LT)
    assert t["state"] == "will_be_retried" and t["kinesis"]["failed_in_a_row"] == 1
    assert t["kinesis"]["shard_blocked"] is False
    assert codes(t) == ["send_not_observed", "kinesis_will_be_retried", "kinesis_records_merged"]
    merged = t["notices"][-1]["message"]
    assert "the deliveries carry 2 different arrival times" in merged
    assert "The state is that of the record whose attempts are worst off." in merged
    # one entry per stream ARN and function: the deciding record's, with its own attempts
    assert t["kinesis"]["functions"] == [{"function": "orders-fn", "stream_arn": ARN_A, "state": "will_be_retried",
                                          "attempts": 1, "failed_in_a_row": 1}]
    assert sorted(e["arrival_timestamp_ms"] for e in t["events"] if e["type"] == "received") == [ARRIVAL, ARRIVAL2]
    assert listed(s, KEY1)["state"] == "will_be_retried"

    # The new record fails twice at the checkpoint: it is blocking, counted from its own attempts only.
    put(s, *attempt(12, "1", *fail, inv="run2-2", error_type="ValueError", arrival_ms=ARRIVAL2, after=RUN2))
    t = queries.message(s, KEY1, NOW, LT)
    assert t["state"] == "blocking_shard" and t["kinesis"]["failed_in_a_row"] == 2
    assert t["kinesis"]["functions"][0]["attempts"] == 2
    assert codes(t) == ["send_not_observed", "kinesis_shard_blocked", "kinesis_records_merged"]
    assert listed(s, KEY1)["state"] == "blocking_shard"


def test_the_old_records_failure_does_not_hide_the_new_records_success(new_store):
    """QV-885: the first run's record blocked its shard, then the stream was created again and the new record with
    that key was processed. The state stays that of the record worst off, and the key is flagged."""
    fail = ("failed_exception", "from_this_record")
    s = new_store()
    put(s, *attempt(1, "1", *fail, inv="r1-1", error_type="ValueError"),
        *attempt(2, "1", *fail, inv="r1-2", error_type="ValueError"),
        *attempt(11, "1", "success", "none", inv="r2-1", arrival_ms=ARRIVAL2, after=RUN2))
    t = queries.message(s, KEY1, NOW, LT)
    assert t["state"] == "blocking_shard" and t["kinesis"]["failed_in_a_row"] == 2
    assert codes(t)[-1] == "kinesis_records_merged"


def test_an_attempt_without_an_arrival_time_joins_its_record(new_store):
    """QV-885: an attempt whose span has no arrival time is counted with the record's other attempts when they all
    carry one arrival time, and the key is not flagged."""
    fail = ("failed_exception", "from_this_record")
    s = new_store()
    put(s, *attempt(1, "1", *fail, error_type="ValueError"),
        *attempt(2, "1", *fail, error_type="ValueError", arrival_ms=NO_ARRIVAL))
    t = queries.message(s, KEY1, NOW, LT)
    assert t["state"] == "blocking_shard" and t["kinesis"]["failed_in_a_row"] == 2
    assert codes(t) == ["send_not_observed", "kinesis_shard_blocked"]


def test_one_record_with_one_arn_is_not_flagged(new_store):
    s = new_store()
    put(s, kinesis_put(P, T0 + SEC, "1", start=T0), *attempt(1, "1", "failed_exception", "from_this_record",
                                                              error_type="ValueError"),
        *attempt(2, "1", "success", "none"))
    t = queries.message(s, KEY1, NOW, LT)
    assert t["state"] == "processed" and codes(t) == [] and t["kinesis"]["stream_arn"] == ARN_A


def test_two_functions_on_one_stream_each_have_their_own_state(new_store):
    """QV-869: two functions read one stream, each with its own event source mapping and checkpoint, and both get the
    record with the same key. search-fn fails it twice at the checkpoint and billing-fn then processes it: the record
    is blocking search-fn's shard, whatever billing-fn did. And a success by billing-fn between search-fn's failures
    does not reset search-fn's count in a row."""
    fail = ("failed_exception", "from_this_record")
    plans = {  # attempt number -> (function, outcome, retry)
        "after": {1: ("search-fn", *fail), 2: ("search-fn", *fail), 3: ("billing-fn", "success", "none")},
        "between": {1: ("search-fn", *fail), 2: ("billing-fn", "success", "none"), 3: ("search-fn", *fail)},
    }
    for name, plan in plans.items():
        s = new_store(name=name)
        spans = [kinesis_put(P, T0 + SEC, SEQ, start=T0)]
        for n, (fn, outcome, retry) in plan.items():
            spans += attempt(n, SEQ, outcome, retry, inv=f"{fn}-req-{n}", function=fn,
                             error_type="ValueError" if outcome != "success" else None)
        put(s, *spans)
        t = queries.message(s, KEY, NOW, LT)
        assert t["state"] == "blocking_shard", name
        k = t["kinesis"]
        assert (k["shard_blocked"], k["failed_in_a_row"], k["function"]) == (True, 2, "search-fn"), name
        assert sorted((f["function"], f["state"], f["attempts"], f["failed_in_a_row"]) for f in k["functions"]) == [
            ("billing-fn", "processed", 1, 0), ("search-fn", "blocking_shard", 2, 2)], name
        assert codes(t) == ["kinesis_shard_blocked"], name  # one record: not merged
        msg = t["notices"][0]["message"]
        assert msg.startswith("Function search-fn failed this record 2 times in a row"), name
        assert "not that of the 1 other function whose attempts are shown" in msg, name
        steps = [(e["type"], e.get("function")) for e in t["events"] if e["type"] in ("received", "lambda_outcome")]
        assert sorted(steps) == sorted([(ty, fn) for fn, *_ in plan.values()
                                        for ty in ("received", "lambda_outcome")]), name
        item = listed(s)
        assert item["state"] == "blocking_shard", name


def test_two_functions_one_will_retry_the_other_processed(new_store):
    """QV-869: one function's latest attempt left the record at the checkpoint, the other's processed it later:
    the record will be retried, to that function."""
    s = new_store()
    put(s, kinesis_put(P, T0 + SEC, SEQ, start=T0),
        *attempt(1, SEQ, "failed_reported", "from_this_record", inv="s-1", function="search-fn"),
        *attempt(2, SEQ, "success", "none", inv="b-1", function="billing-fn"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "will_be_retried" and t["kinesis"]["function"] == "search-fn"
    assert t["notices"][0]["message"].startswith("Lambda will deliver this record again to search-fn:")
    assert listed(s)["state"] == "will_be_retried"
