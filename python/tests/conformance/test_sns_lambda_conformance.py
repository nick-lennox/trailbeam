"""SNS delivered straight to a Lambda function (contract revision 3.8, section 29), through the Store interface only:
every backend keys one subscription's deliveries ``~aws.sns~<subscription ID>:<MessageId>`` (so each function on a topic
has its own message, QV-844), joins them to the recorded publish as the message's send,
pairs each attempt with its own outcome, and says when the function failed its last attempt. An SNS publish that also
reached SQS queues keeps the SQS messages' timelines as they were (section 21)."""
import sys
from pathlib import Path

import pytest

from trailbeam.server import causes, queries, timeline
from trailbeam.server.otlp import decode

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "server"))
from spans import SEC, T0, Consumer, sns_delivery_key, to_proto  # noqa: E402

LT = 900
NOW = T0 + 3600 * SEC
T0_MS = T0 // 1_000_000
SNS_ID = "95df01b4-ee98-5cb9-9903-4c221d41eb5e"
PID = "5f0c1b9e-2a33-4c1d-9d1e-6b1f3c2a4e10"
KEY = sns_delivery_key(SNS_ID)

P = Consumer("publisher", service="orders-api", scope="11111111-1111-4111-8111-111111111111")
F = Consumer("2026/11/28/[$LATEST]0a1b2c", service="orders-fn", scope="22222222-2222-4222-8222-222222222222")
C = Consumer()  # an SQS subscriber of the same topic (raw delivery off)


def put(s, *spans):
    d = decode(to_proto(list(spans)).SerializeToString(), "application/x-protobuf")
    assert d.rejected == []
    return s.insert(d.records)


def types(t):
    return [e["type"] for e in t["events"]]


def codes(t):
    return [n["code"] for n in t["notices"]]


def listed(s, now=NOW, key=KEY):
    """The message's list item (from its summary), which must say what its timeline says."""
    [item] = [i for i in queries.recent(s, now, LT, 100) if i["message_id"] == key]
    return item


def attempt(n, inv, outcome, error_type=None, t=None, tick=None):
    """Attempt ``n`` (1, 2, 3) of the function, one minute apart, with its outcome (None: no outcome)."""
    t = T0 + (2 + 60 * (n - 1)) * SEC if t is None else t
    tick = 10 * n if tick is None else tick
    out = [F.sns_deliver(t, SNS_ID, inv, sns_ts_ms=T0_MS + 1000, publish_id=PID, order=(None, tick))]
    if outcome is not None:
        out.append(F.sns_outcome(t + SEC // 2, SNS_ID, outcome, inv, error_type=error_type, order=(tick + 1, tick + 1)))
    return out


def test_publish_delivery_and_outcome_are_one_message(new_store):
    s = new_store()
    put(s, P.publish(T0 + SEC, SNS_ID, publish_id=PID, start=T0, order=(1, 2)), *attempt(1, "req-1", "success"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["message_id"] == KEY
    assert types(t) == ["published", "received", "lambda_outcome"]
    pub, rec, out = t["events"]
    assert pub["sends_this_message"] is True and pub["joined_by"] == ["envelope_message_id", "publish_id"]
    assert pub["reached"] == [{"queue": "orders-topic", "function": "orders-fn", "message_ids": [KEY]}]
    assert rec["function"] == "orders-fn"
    assert "this publish is its send" in pub["reason"]
    assert (rec["queue"], rec["receive_count"], rec["start_observed"]) == ("orders-topic", None, False)
    assert rec["topic_arn"] == "arn:aws:sns:us-east-1:111122223333:orders-topic"
    assert rec["subscription_arn"].startswith(rec["topic_arn"] + ":")
    assert (out["outcome"], out["delivery"]) == ("success", 1)
    assert t["state"] == "processed" and t["send_observed"] is True and t["deliveries"] == 1
    # QV-856: the publish is the send, so first seen is the publish's time, not the first delivery's
    assert (t["first_seen"], t["first_seen_clock"]) == (pub["time"], "host")
    assert codes(t) == []
    # No delete is inferred: nothing is on a queue (section 29.3)
    assert "deleted_by_lambda" not in types(t)
    # 9a (QV-890): the Lambda receive's start is not observed, so it is read as the moment the function got the event;
    # the publish ended before that on the hosts' clocks, and before the outcome, and the function's own ticks order
    # the delivery before its outcome. Nothing is concurrent.
    assert pub["group"] != rec["group"] != out["group"]
    assert t["order"]["edges"] == [{"from": "e1", "to": "e2", "sources": ["clock"]},
                                   {"from": "e1", "to": "e3", "sources": ["clock"]},
                                   {"from": "e2", "to": "e3", "sources": ["clock", "process_order"]}]
    item = listed(s)
    assert item["state"] == "processed"
    # QV-894: the messages list says the same first seen as the timeline's header, not the first delivery
    assert (item["first_seen"], item["first_seen_clock"]) == (t["first_seen"], t["first_seen_clock"]) == (pub["time"],
                                                                                                         "host")


def first_seen(x):
    return x["first_seen"], x["first_seen_clock"]


def test_a_publish_stored_after_its_deliveries_moves_their_first_seen_to_it(new_store):
    """QV-894: the publisher's export often arrives after the function's. Storing the publish rewrites the summary of
    each delivery it joins (here two functions'), so the list agrees with the timeline from then on; before it, both
    say the first delivery."""
    s = new_store()
    put(s, *fn_attempt("orders-fn", T0 + 2 * SEC, "req-o1", "success"))
    put(s, *fn_attempt("billing-fn", T0 + 3 * SEC, "req-b1", "success"))
    orders, billing = sns_delivery_key(SNS_ID, SUB_ORDERS), sns_delivery_key(SNS_ID, SUB_BILLING)
    for key, at in ((orders, T0 + 2 * SEC), (billing, T0 + 3 * SEC)):
        t = queries.message(s, key, NOW, LT)
        assert first_seen(listed(s, key=key)) == first_seen(t) == (timeline.iso(at), "host")
        assert t["events"][0]["type"] == "arrived_via_sns"
    put(s, P.publish(T0 + SEC, SNS_ID, publish_id=PID, start=T0))
    for key in (orders, billing):
        t = queries.message(s, key, NOW, LT)
        assert t["events"][0]["type"] == "published"
        assert first_seen(listed(s, key=key)) == first_seen(t) == (timeline.iso(T0 + SEC), "host")


def test_one_export_of_150_late_publishes_moves_every_delivery(new_store):
    """QV-909: one export's publishes together join more deliveries than a timeline lists (sns.MAX_REACHED); each
    delivery's summary is rewritten all the same, not only the first hundred."""
    s = new_store()
    ids = [f"95df01b4-ee98-5cb9-9903-{i:012x}" for i in range(150)]
    for i, sid in enumerate(ids):  # each message's function ran before the publisher's export came in
        put(s, F.sns_deliver(T0 + 2 * SEC + i, sid, f"req-{i}", sns_ts_ms=T0_MS + 1000))
    put(s, *[P.publish(T0 + SEC + i, sid, start=T0) for i, sid in enumerate(ids)])  # one export: 150 publishes
    items = {i["message_id"]: i for i in queries.recent(s, NOW, LT, 1000)}
    bad = [sid for sid in ids
           if first_seen(items[sns_delivery_key(sid)]) != first_seen(queries.message(s, sns_delivery_key(sid), NOW, LT))]
    assert bad == []


def test_three_failed_attempts_are_probably_dropped(new_store):
    s = new_store()
    put(s, P.publish(T0 + SEC, SNS_ID, publish_id=PID, start=T0),
        *attempt(1, "req-1", "failed_exception", "RuntimeError"),
        *attempt(2, "req-2", "failed_exception", "RuntimeError"),
        *attempt(3, "req-3", "failed_exception", "RuntimeError"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "probably_dropped" and t["deliveries"] == 3
    assert [e.get("delivery") for e in t["events"] if e["type"] == "lambda_outcome"] == [1, 2, 3]
    assert [e["error_type"] for e in t["events"] if e["type"] == "lambda_outcome"] == ["RuntimeError"] * 3
    [n] = [n for n in t["notices"] if n["code"] == "sns_probably_dropped"]
    assert "on-failure destination or a dead-letter queue" in n["message"]
    assert listed(s)["state"] == "probably_dropped"
    # on no queue, and not processed: on the Stuck list, and its cause in Issues (QV-919)
    assert [i["state"] for i in queries.stuck(s, NOW, LT, 1, 100)] == ["probably_dropped"]
    r = causes.read_unfinished(s, NOW, LT, None, 1)
    [g] = causes.group(r["classified"], r["first_seen"])
    assert (g["kind"], g["count"], g["examples"], g["queue"]) == ("exc", 1, [KEY], "orders-topic")
    assert g["label"] == "orders-fn raised RuntimeError (SNS delivery, probably dropped)"


def test_one_failed_attempt_may_still_be_retried(new_store):
    s = new_store()
    put(s, *attempt(1, "req-1", "failed_exception", "ValueError"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "failed" and "sns_attempt_failed" in codes(t)
    assert listed(s)["state"] == "failed"
    put(s, *attempt(2, "req-2", "success"))
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "processed" and t["successful_deliveries"] == 1
    assert not {"sns_attempt_failed", "sns_probably_dropped"} & set(codes(t))
    assert listed(s)["state"] == "processed"


def test_an_attempt_without_an_outcome_is_processing_then_failed(new_store):
    s = new_store()
    put(s, *attempt(1, "req-1", None))
    soon = T0 + 10 * SEC
    assert queries.message(s, KEY, soon, LT)["state"] == "processing" == listed(s, soon)["state"]
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "failed" == listed(s)["state"]
    assert "lambda_invocation_ended_without_outcome" in types(t)


def test_a_request_id_reused_on_a_retry_pairs_each_outcome_with_its_attempt(new_store):
    """29.4 leaves open whether Lambda's retries keep the request ID: either way, each outcome is its attempt's."""
    s = new_store()
    put(s, *attempt(1, "req-1", "failed_exception", "RuntimeError"), *attempt(2, "req-1", None))
    soon = T0 + 70 * SEC
    t = queries.message(s, KEY, soon, LT)
    assert t["state"] == "processing" == listed(s, soon)["state"]  # attempt 2 has no outcome yet
    put(s, *attempt(2, "req-1", "success")[1:])
    t = queries.message(s, KEY, NOW, LT)
    assert t["state"] == "processed" == listed(s)["state"]
    assert [e.get("delivery") for e in t["events"] if e["type"] == "lambda_outcome"] == [1, 2]


def test_without_a_recorded_publish_sns_is_shown_as_the_origin(new_store):
    s = new_store()
    put(s, *attempt(1, "req-1", "success"))
    t = queries.message(s, KEY, NOW, LT)
    assert types(t) == ["arrived_via_sns", "received", "lambda_outcome"]
    assert t["send_observed"] is False and "send_not_observed" in codes(t)
    assert t["events"][0]["sns_timestamp_ms"] == T0_MS + 1000
    assert first_seen(listed(s)) == first_seen(t)  # no publish to join: both the first delivery (QV-894)


def test_an_sqs_message_with_the_same_id_is_another_message(new_store):
    s = new_store()
    put(s, *attempt(1, "req-1", "success"), C.receive(T0 + 5 * SEC, SNS_ID, "rh-x"))
    assert types(queries.message(s, SNS_ID, NOW, LT)) == ["received"]
    assert queries.message(s, KEY, NOW, LT)["deliveries"] == 1


def sqs_fanout(s, with_lambda: bool):
    spans = [P.publish(T0 + SEC, SNS_ID, publish_id=PID, start=T0),
             C.sns_receive(T0 + 3 * SEC, "sqs-a", "rh-a", sns_id=SNS_ID, sns_ts_ms=T0_MS + 1000,
                           sent_ms=T0_MS + 1040, start=T0 + 2 * SEC),
             C.delete(T0 + 4 * SEC, "rh-a", mid="sqs-a", start=T0 + 4 * SEC - 1)]
    if with_lambda:
        spans += attempt(1, "req-1", "success")
    put(s, *spans)


def test_an_sns_to_sqs_timeline_is_unchanged_by_a_lambda_subscriber(new_store):
    """Section 21 still holds: the publish is the topic's step for an SQS subscriber, and only its list of what it
    reached grows by the function's delivery."""
    plain, both = new_store(name="plain"), new_store(name="both")
    sqs_fanout(plain, False)
    sqs_fanout(both, True)
    a, b = queries.message(plain, "sqs-a", NOW, LT), queries.message(both, "sqs-a", NOW, LT)
    assert types(a) == ["published", "received", "deleted"] and a["state"] == "deleted"
    assert "sends_this_message" not in a["events"][0] and "sends_this_message" not in b["events"][0]
    assert b["events"][0]["reached"] == [{"queue": "orders", "message_ids": ["sqs-a"]},
                                         {"queue": "orders-topic", "function": "orders-fn", "message_ids": [KEY]}]
    a["events"][0].pop("reached")
    b["events"][0].pop("reached")

    def strip(t):  # the span IDs differ between the two stores' copies of the same spans
        for e in t["events"]:
            e.pop("span", None)
        return t
    assert strip(a) == strip(b)


# ---- Several functions on one topic (QV-844): SNS gives every subscriber the same MessageId ---------------------
SUB_ORDERS, SUB_BILLING, SUB_AUDIT = ("21be56ed-a058-49f5-8c98-aedd2564c486", "7f3c2a10-6b1e-4d2a-9c3f-0e5b8a1d2c34",
                                      "c0ffee00-1234-4abc-8def-0123456789ab")
FNS = {"orders-fn": SUB_ORDERS, "billing-fn": SUB_BILLING, "audit-fn": SUB_AUDIT}


def fn_attempt(fn, t, inv, outcome, account="111122223333", subscription="by-fn"):
    """One attempt of function ``fn`` at the one SNS message, with its outcome."""
    sub = FNS[fn] if subscription == "by-fn" else subscription
    c = Consumer(f"2026/11/28/[$LATEST]{fn}", service=fn)
    kw = {"account": account, "function": fn, "subscription": sub}
    return [c.sns_deliver(t, SNS_ID, inv, sns_ts_ms=T0_MS + 1000, publish_id=PID, **kw),
            c.sns_outcome(t + SEC // 2, SNS_ID, outcome, inv, error_type=None if outcome == "success" else "E", **kw)]


def test_two_functions_on_one_topic_are_two_messages(new_store):
    """Issue step 1: orders-fn fails, billing-fn succeeds a second later. Each is its own message, with its own
    state; orders-fn's failure is not hidden by billing-fn's success."""
    s = new_store()
    put(s, P.publish(T0 + SEC, SNS_ID, publish_id=PID, start=T0),
        *fn_attempt("orders-fn", T0 + 2 * SEC, "req-o1", "failed_exception"),
        *fn_attempt("billing-fn", T0 + 3 * SEC, "req-b1", "success"))
    orders, billing = sns_delivery_key(SNS_ID, SUB_ORDERS), sns_delivery_key(SNS_ID, SUB_BILLING)
    o, b = queries.message(s, orders, NOW, LT), queries.message(s, billing, NOW, LT)
    assert (o["state"], o["deliveries"], b["state"], b["deliveries"]) == ("failed", 1, "processed", 1)
    assert "sns_attempt_failed" in codes(o) and codes(b) == []
    assert [e["function"] for e in o["events"] if e["type"] == "received"] == ["orders-fn"]
    assert [e["function"] for e in b["events"] if e["type"] == "received"] == ["billing-fn"]
    assert (listed(s, key=orders)["state"], listed(s, key=billing)["state"]) == ("failed", "processed")
    # The publish is each one's send, and lists one delivery per function
    reached = [{"queue": "orders-topic", "function": "billing-fn", "message_ids": [billing]},
               {"queue": "orders-topic", "function": "orders-fn", "message_ids": [orders]}]
    for t in (o, b):
        assert t["events"][0]["type"] == "published" and t["events"][0]["sends_this_message"] is True
        assert t["events"][0]["reached"] == reached
    assert queries.message(s, "~aws.sns~" + SNS_ID, NOW, LT) is None  # the MessageId alone names no message


def test_a_first_failure_of_three_functions_is_not_probably_dropped(new_store):
    """Issue step 2: three functions each fail their first attempt. None was retried, so none is probably dropped."""
    s = new_store()
    put(s, *[sp for n, fn in enumerate(FNS) for sp in fn_attempt(fn, T0 + (2 + n) * SEC, f"req-{n}", "failed_exception")])
    for sub in FNS.values():
        t = queries.message(s, sns_delivery_key(SNS_ID, sub), NOW, LT)
        assert (t["state"], t["deliveries"]) == ("failed", 1)
        assert "sns_probably_dropped" not in codes(t)
        assert [e["delivery"] for e in t["events"] if e["type"] == "received"] == [1]


def test_without_a_subscription_arn_each_function_is_its_own_message(new_store):
    """QV-845 and QV-865: a wrapper drops a malformed EventSubscriptionArn. The key is then the topic ARN (with its
    account ID) and the function, so the functions still do not merge."""
    s = new_store()
    put(s, *fn_attempt("orders-fn", T0 + 2 * SEC, "req-o1", "failed_exception", subscription=None),
        *fn_attempt("billing-fn", T0 + 3 * SEC, "req-b1", "success", subscription=None))
    arn = "arn:aws:sns:us-east-1:111122223333:orders-topic"
    o = queries.message(s, f"~aws.sns~{arn}:orders-fn:{SNS_ID}", NOW, LT)
    b = queries.message(s, f"~aws.sns~{arn}:billing-fn:{SNS_ID}", NOW, LT)
    assert (o["state"], b["state"]) == ("failed", "processed")
    assert "subscription_arn" not in o["events"][1]


@pytest.mark.parametrize("subscription", ["by-fn", None])
def test_another_account_with_the_same_topic_name_is_another_message(new_store, subscription):
    """Issue step 3: the same topic name and MessageId in account 999988887777 is not on account 111122223333's
    timeline, with or without a subscription ARN."""
    s = new_store()
    other_sub = "9e9e9e9e-0000-4000-8000-000000000001" if subscription else None
    put(s, *fn_attempt("orders-fn", T0 + 2 * SEC, "req-a", "success", subscription=subscription),
        *fn_attempt("orders-fn", T0 + 5 * SEC, "req-b", "failed_exception", account="999988887777",
                    subscription=other_sub if subscription else None))
    if subscription:
        mine, theirs = sns_delivery_key(SNS_ID, SUB_ORDERS), sns_delivery_key(SNS_ID, other_sub)
    else:
        mine, theirs = (f"~aws.sns~arn:aws:sns:us-east-1:{a}:orders-topic:orders-fn:{SNS_ID}"
                        for a in ("111122223333", "999988887777"))
    a, b = queries.message(s, mine, NOW, LT), queries.message(s, theirs, NOW, LT)
    assert (a["state"], a["deliveries"], b["state"], b["deliveries"]) == ("processed", 1, "failed", 1)


@pytest.mark.parametrize("change, reason", [
    ({"faas.invocation_id": None}, "without faas_invocation_id"),
    ({"messaging.system.name": "aws.sqs"}, "needs 'aws.sns'"),
    ({"aws.sns.topic.arn": "arn:aws:sns:us-east-1:111122223333:other-topic"}, "naming its topic"),
    ({"aws.sns.topic.arn": None}, "valid aws.sns.topic.arn"),
    ({"messaging.message.id": None}, "without message_id"),
    ({"messaging.operation.name": "ReceiveMessage"}, "unknown trailbeam.kind"),
    ({"messaging.message.id": "not:an:sns:id"}, "without a valid messaging.message.id"),
    ({"trailbeam.sns.subscription_arn": None, "faas.name": None}, "nor a valid faas.name"),
    ({"trailbeam.sns.subscription_arn": "arn:aws:sns:us-east-1:111122223333:orders-topic:x/y", "faas.name": "a:b"},
     "nor a valid faas.name"),
])
def test_a_delivery_span_without_its_keys_is_rejected(change, reason):
    sp = F.sns_deliver(T0, SNS_ID, "req-1")
    for k, v in change.items():
        if v is None:
            sp.attrs.pop(k)
        else:
            sp.attrs[k] = v
    d = decode(to_proto([sp]).SerializeToString(), "application/x-protobuf")
    assert d.records == [] and len(d.rejected) == 1 and reason in d.rejected[0]


@pytest.mark.parametrize("outcome", ["failed_reported", "failed_invalid_response", "nope"])
def test_an_sns_outcome_has_no_batch_item_failures(outcome):
    d = decode(to_proto([F.sns_outcome(T0, SNS_ID, outcome, "req-1")]).SerializeToString(), "application/x-protobuf")
    assert d.records == [] and "not success or failed_exception" in d.rejected[0]


def test_sqs_fields_on_a_delivery_are_not_read():
    sp = F.sns_deliver(T0, SNS_ID, "req-1")
    sp.attrs.update({"trailbeam.receive_count": 4, "trailbeam.receipt_handle.hmac": "ab" * 16,
                     "trailbeam.receipt_handle.key_id": "b5e633f7", "aws.sqs.queue.url": "https://example"})
    [r] = decode(to_proto([sp]).SerializeToString(), "application/x-protobuf").records
    assert (r["kind"], r["message_id"], r["queue"]) == ("receive", KEY, "orders-topic")
    assert (r["receive_count"], r["receipt_hmac"], r["key_id"], r["queue_url"]) == (None, None, None, None)
