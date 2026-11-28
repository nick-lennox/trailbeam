"""Make the UI's fixtures: Trailbeam's own GET /api/messages/{id} for each message in recorded spans, so the UI
is tested on what Trailbeam really returns.

- test/fixtures/timelines.json: the smoke-test spans (python/smoke/recorded-spans.pb)
- test/fixtures/contract-3.2-timelines.json: the contract 3.2 spans the Node.js package recorded
  (contract/fixtures/contract-3.2-spans.json), which the hosted app's tests read too
- test/fixtures/purge-timelines.json: contract 3.3 PurgeQueue (section 18): a message sent before a purge (purged),
  one sent during it (possibly purged), and one received after it (not purged), from the server tests' span builder
- test/fixtures/sns-timelines.json: contract 3.4 SNS fan-out (section 21): one publish that reached two queues, one
  through the envelope (raw delivery off) and one through the publish ID (raw delivery on), and a message that
  arrived via SNS from a publisher with no Trailbeam package, from the same span builder
- test/fixtures/origin-timelines.json: contract 3.5 (section 23): a message an EventBridge rule sent, one an S3
  notification sent (body captured: with the key), and S3's test message, from the same span builder
- test/fixtures/put-event-timelines.json: contract 3.6 EventBridge PutEvents (section 25): one recorded entry on
  orders-bus, with a sender-given Time, that reached two queues, and one on the default bus, from the same span builder
- test/fixtures/sns-lambda-timelines.json: contract 3.8 SNS delivered straight to a Lambda function (section 29): a
  publish whose delivery succeeded, one whose only attempt failed so far, and one whose 3 attempts all failed
- test/fixtures/kinesis-lambda-timelines.json: span-contract-kinesis.md: records of one shard put to a Kinesis stream
  and delivered to a Lambda function: processed, blocking_shard, will_be_retried and not_delivered
- test/fixtures/kinesis-two-functions-timelines.json: records read by two Lambda functions on one stream (QV-892),
  each with its own attempts: blocking_shard (twice) and will_be_retried by search-fn, and processed by both

    pip install -e ./python -e ./server   # from the repository root
    python ui/test/make-fixtures.py
"""
import base64
import json
import sys
from pathlib import Path

from trailbeam.server import queries
from trailbeam.server.db import Database
from trailbeam.server.otlp import decode

ROOT = Path(__file__).resolve().parents[2]


def timelines(blobs: list[tuple[bytes, str]]) -> list[dict]:
    db = Database(":memory:")
    for body, ctype in blobs:
        d = decode(body, ctype)
        assert not d.rejected, d.rejected
        db.insert(d.records)
    now = max(int(r["time_ns"]) for r in db.query("SELECT time_ns FROM spans")) + 3600 * 10**9
    mids = [r["mid"] for r in db.query("SELECT DISTINCT mid FROM spans WHERE mid IS NOT NULL ORDER BY mid")]
    return [queries.message(db, m, now, 900) for m in mids]


def write(name: str, note: str, ts: list[dict]) -> None:
    (ROOT / "ui" / "test" / "fixtures" / name).write_text(json.dumps({"note": note, "timelines": ts}, indent=1) + "\n")
    print(name, len(ts), "timelines,", sum(len(t["events"]) for t in ts), "events")


write("timelines.json",
      "GET /api/messages/{id} for the messages in python/smoke/recorded-spans.pb, made by Trailbeam itself (ui/test/make-fixtures.py).",
      timelines([((ROOT / "python" / "smoke" / "recorded-spans.pb").read_bytes(), "application/x-protobuf")]))
spans = json.loads((ROOT / "contract" / "fixtures" / "contract-3.2-spans.json").read_text())
write("contract-3.2-timelines.json",
      "GET /api/messages/{id} for the messages in contract/fixtures/contract-3.2-spans.json, made by Trailbeam itself "
      "(ui/test/make-fixtures.py), one hour after the last span, with the default Lambda timeout of 900 s.",
      timelines([(base64.b64decode(e["base64"]), e["contentType"]) for e in spans["exports"]]))
sys.path.insert(0, str(ROOT / "python" / "tests" / "server"))
from spans import SEC, SNS_SUBSCRIPTION, T0, Consumer, to_proto  # noqa: E402

P, C = Consumer("producer", service="orders-api"), Consumer("orders-worker")
write("purge-timelines.json",
      "GET /api/messages/{id} after a PurgeQueue call (contract 3.3, section 18), made by Trailbeam itself "
      "(ui/test/make-fixtures.py) from python/tests/server/spans.py: purge-sent-before is purged, purge-sent-during "
      "possibly purged, purge-received-after (received after the 60 s window) not affected.",
      timelines([(to_proto([P.send(T0, "purge-sent-before"), C.receive(T0 + SEC, "purge-sent-before", "rh-1"),
                            P.send(T0 + 9 * SEC + 1, "purge-sent-during"), P.send(T0, "purge-received-after"),
                            P.purge(T0 + 10 * SEC, start=T0 + 9 * SEC),
                            C.receive(T0 + 80 * SEC, "purge-received-after", "rh-2")]).SerializeToString(),
                  "application/x-protobuf")]))
T0_MS = T0 // 10**6
write("sns-timelines.json",
      "GET /api/messages/{id} after an SNS fan-out (contract 3.4, section 21), made by Trailbeam itself "
      "(ui/test/make-fixtures.py) from python/tests/server/spans.py: one Publish to orders-topic reached sns-orders "
      "(raw delivery off: joined by the envelope, with an SNS delivery time) and sns-billing (raw delivery on: joined "
      "by the publish ID, no delivery time); sns-arrived names the topic in its envelope, and no publish was recorded.",
      timelines([(to_proto([P.publish(T0 + SEC, "sns-msg-1", publish_id="pub-1", start=T0),
                            C.sns_receive(T0 + 3 * SEC, "sns-orders", "rh-o", sns_id="sns-msg-1", sns_ts_ms=T0_MS + 1000,
                                          sent_ms=T0_MS + 1040, queue="orders", start=T0 + 2 * SEC),
                            C.sns_receive(T0 + 3 * SEC, "sns-billing", "rh-b", publish_id="pub-1", queue="billing",
                                          sent_ms=T0_MS + 1050, start=T0 + 2 * SEC),
                            C.delete(T0 + 4 * SEC, "rh-o", "sns-orders", queue="orders", start=T0 + 3 * SEC + 500_000_000),
                            C.sns_receive(T0 + 9 * SEC, "sns-arrived", "rh-x", sns_id="sns-msg-2",
                                          topic="audit-topic", sns_ts_ms=T0_MS + 7000, sent_ms=T0_MS + 7025,
                                          start=T0 + 8 * SEC)]).SerializeToString(),
                  "application/x-protobuf")]))

EB_ATTRS = {"trailbeam.eventbridge.event_id": "6a7e8feb-b491-4cf7-a9f1-bf3703467718",
            "trailbeam.eventbridge.source": "com.example.orders", "trailbeam.eventbridge.detail_type": "OrderPlaced",
            "trailbeam.eventbridge.account": "111122223333", "trailbeam.eventbridge.region": "eu-west-1",
            "trailbeam.eventbridge.time_ms": T0_MS}
S3_ATTRS = {"trailbeam.s3.event_name": "ObjectCreated:Put", "trailbeam.s3.bucket": "uploads",
            "trailbeam.s3.region": "us-west-2", "trailbeam.s3.event_time_ms": T0_MS + 5000,
            "trailbeam.s3.configuration_id": "new-uploads", "trailbeam.s3.sequencer": "0055AED6DCD90281E5",
            "trailbeam.s3.object_key": "red+flower.jpg"}
S3_TEST_ATTRS = {"trailbeam.s3.event_name": "s3:TestEvent", "trailbeam.s3.bucket": "uploads",
                 "trailbeam.s3.event_time_ms": T0_MS + 8000}
write("origin-timelines.json",
      "GET /api/messages/{id} for messages an EventBridge rule or an S3 notification sent (contract 3.5, section 23), "
      "made by Trailbeam itself (ui/test/make-fixtures.py) from python/tests/server/spans.py: eb-order (an EventBridge "
      "event, delivered 1.2 s after its time), s3-upload (ObjectCreated:Put with the key, from a captured queue) and "
      "s3-test (S3's test message).",
      timelines([(to_proto([C.receive_with(T0 + 2 * SEC, "eb-order", "rh-e", EB_ATTRS, sent_ms=T0_MS + 1200,
                                           start=T0 + SEC),
                            C.delete(T0 + 3 * SEC, "rh-e", "eb-order", queue="orders", start=T0 + 2 * SEC + 500_000_000),
                            C.receive_with(T0 + 7 * SEC, "s3-upload", "rh-s", S3_ATTRS, sent_ms=T0_MS + 5400,
                                           start=T0 + 6 * SEC),
                            C.receive_with(T0 + 9 * SEC, "s3-test", "rh-t", S3_TEST_ATTRS, sent_ms=T0_MS + 8100,
                                           start=T0 + 8 * SEC)]).SerializeToString(),
                  "application/x-protobuf")]))

EVENT_A, EVENT_B = "11710aed-b79e-4468-a20b-bb3c0c3b4860", "5f0c2d1e-8a3b-4c7d-9e6f-0a1b2c3d4e5f"
write("put-event-timelines.json",
      "GET /api/messages/{id} for messages an EventBridge rule sent from a recorded PutEvents entry (contract 3.6, "
      "section 25), made by Trailbeam itself (ui/test/make-fixtures.py) from python/tests/server/spans.py: one entry "
      "on orders-bus, with a Time the sender gave, reached pe-orders (handled and deleted) and pe-billing; a failed "
      "entry in the same call joins nothing; pe-default came from an entry on the default bus, timed by EventBridge.",
      timelines([(to_proto([P.put_event(T0 + SEC, EVENT_A, bus="orders-bus", time_given=True, start=T0),
                            P.put_event(T0 + SEC, error="ThrottlingException", index=1, start=T0),
                            C.eb_receive(T0 + 3 * SEC, "pe-orders", "rh-po", EVENT_A, time_ms=T0_MS,
                                         sent_ms=T0_MS + 400, queue="orders", start=T0 + 2 * SEC),
                            C.eb_receive(T0 + 3 * SEC, "pe-billing", "rh-pb", EVENT_A, time_ms=T0_MS,
                                         sent_ms=T0_MS + 450, queue="billing", start=T0 + 2 * SEC),
                            C.delete(T0 + 4 * SEC, "rh-po", "pe-orders", queue="orders", start=T0 + 3 * SEC + 500_000_000),
                            P.put_event(T0 + 6 * SEC, EVENT_B, detail_type="OrderShipped", start=T0 + 5 * SEC),
                            C.eb_receive(T0 + 8 * SEC, "pe-default", "rh-pd", EVENT_B, detail_type="OrderShipped",
                                         time_ms=T0_MS + 6000, sent_ms=T0_MS + 6300, start=T0 + 7 * SEC)]).SerializeToString(),
                  "application/x-protobuf")]))

# Contract 3.8 (section 29): SNS delivered straight to a Lambda function, keyed ~aws.sns~<subscription ID>:<MessageId>
# (one message per function on the topic, QV-844). Attempts are a
# minute apart, as Lambda retries an asynchronous invocation; each attempt has its own request ID.
F = Consumer("2026/11/28/[$LATEST]0a1b2c", service="alerts-fn", scope="22222222-2222-4222-8222-222222222222")
SNS_OK, SNS_FAILED, SNS_DROPPED = ("0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0", "1a2b3c4d-5e6f-5a7b-8c9d-0e1f2a3b4c5d",
                                   "95df01b4-ee98-5cb9-9903-4c221d41eb5e")


def attempts(sns_id, outcomes, t0, pub, fn=F, function="alerts-fn", subscription=SNS_SUBSCRIPTION, publish=True):
    out = [P.publish(t0 + SEC, sns_id, topic="alerts-topic", publish_id=pub, start=t0)] if publish else []
    kw = {"topic": "alerts-topic", "function": function, "subscription": subscription}
    for n, outcome in enumerate(outcomes, 1):
        t = t0 + (2 + 60 * (n - 1)) * SEC
        inv = f"req-{sns_id[:4]}-{function}-{n}"
        out.append(fn.sns_deliver(t, sns_id, inv, publish_id=pub, sns_ts_ms=(t0 + SEC) // 10**6, order=(None, 10 * n),
                                  **kw))
        out.append(fn.sns_outcome(t + SEC // 2, sns_id, outcome, inv,
                                  error_type=None if outcome == "success" else "RuntimeError",
                                  order=(10 * n + 1, 10 * n + 1), **kw))
    return out


write("sns-lambda-timelines.json",
      "GET /api/messages/{id} for SNS messages delivered straight to a Lambda function (contract 3.8, section 29), "
      "made by Trailbeam itself (ui/test/make-fixtures.py) from python/tests/server/spans.py: one publish to "
      "alerts-topic whose delivery to alerts-fn succeeded (processed), one whose first attempt failed (failed), and "
      "one whose 3 attempts all failed (probably_dropped).",
      timelines([(to_proto(attempts(SNS_OK, ["success"], T0, "5f0c1b9e-2a33-4c1d-9d1e-6b1f3c2a4e10")
                           + attempts(SNS_FAILED, ["failed_exception"], T0 + 10 * SEC, "6a1d2c0f-3b44-4d2e-8e2f-7c2a4b3d5f21")
                           + attempts(SNS_DROPPED, ["failed_exception"] * 3, T0 + 20 * SEC,
                                      "7b2e3d1a-4c55-4e3f-9f3a-8d3b5c4e6a32")).SerializeToString(),
                  "application/x-protobuf")]))

# QV-844: one publish to alerts-topic, delivered to two functions with the same MessageId. alerts-fn fails its first
# attempt, audit-fn succeeds: two messages, each with its own state, and the publish lists one delivery per function.
AUDIT = Consumer("2026/11/28/[$LATEST]9f8e7d", service="audit-fn", scope="44444444-4444-4444-8444-444444444444")
SNS_FANOUT = "3c4d5e6f-7a8b-5c9d-8e0f-1a2b3c4d5e6f"
write("sns-lambda-fanout-timelines.json",
      "GET /api/messages/{id} for one SNS message delivered straight to two Lambda functions on one topic (QV-844), "
      "made by Trailbeam itself (ui/test/make-fixtures.py): alerts-fn failed its first attempt (failed), audit-fn "
      "succeeded (processed).",
      timelines([(to_proto(attempts(SNS_FANOUT, ["failed_exception"], T0, "8c3f4e2b-5d66-4f40-8a4b-9e4c6d5f7b43")
                           + attempts(SNS_FANOUT, ["success"], T0 + SEC, "8c3f4e2b-5d66-4f40-8a4b-9e4c6d5f7b43",
                                      fn=AUDIT, function="audit-fn",
                                      subscription="5e6f7a8b-9c0d-4e1f-8a2b-3c4d5e6f7a8b", publish=False)
                           ).SerializeToString(), "application/x-protobuf")]))

# span-contract-kinesis.md (K7): Kinesis Data Streams records delivered to a Lambda function, keyed
# ~aws.kinesis~<stream>:<shardId>:<sequenceNumber>. One shard; the first batch holds records 1 to 3, the handler
# reports record 2 failed, so Lambda checkpoints after record 1 and delivers records 2 and 3 again a minute later,
# where record 2 fails again. Record 4 was put and not delivered yet.
from spans import kinesis_outcome, kinesis_put, kinesis_receive  # noqa: E402

K = Consumer("orders-producer-1", service="orders-api", scope="33333333-3333-4333-8333-333333333333")
KF = Consumer("2026/11/28/[$LATEST]5d6e7f", service="orders-fn", scope="44444444-4444-4444-8444-444444444444")
KSEQ = ["49660000000000000000000000000000000000000000000000000001",
        "49660000000000000000000000000000000000000000000000000002",
        "49660000000000000000000000000000000000000000000000000003",
        "49660000000000000000000000000000000000000000000000000004"]
TK = T0 + 40 * SEC
kspans = [kinesis_put(K, TK + SEC, KSEQ[0], start=TK, order=(1, 2)),
          *(kinesis_put(K, TK + 2 * SEC, s, index=i, start=TK + SEC + SEC // 2, order=(3, 4))
            for i, s in enumerate(KSEQ[1:]))]
batches = [(TK + 3 * SEC, "req-k-1", [(KSEQ[0], "success", "none"), (KSEQ[1], "failed_reported", "from_this_record"),
                                      (KSEQ[2], "success", "after_earlier_failure")]),
           (TK + 63 * SEC, "req-k-2", [(KSEQ[1], "failed_reported", "from_this_record"),
                                       (KSEQ[2], "success", "after_earlier_failure")])]
for n, (t, inv, recs) in enumerate(batches, 1):
    for seq, _, _ in recs:
        kspans.append(kinesis_receive(KF, t, seq, inv, arrival_ms=(TK + 2 * SEC) // 10**6, order=(None, 10 * n)))
    for seq, outcome, retry in recs:
        kspans.append(kinesis_outcome(KF, t + SEC // 2, seq, outcome, retry, inv, order=(10 * n + 1, 10 * n + 1)))

write("kinesis-lambda-timelines.json",
      "GET /api/messages/{id} for Kinesis Data Streams records delivered to a Lambda function "
      "(span-contract-kinesis.md K7), made by Trailbeam itself (ui/test/make-fixtures.py) from "
      "python/tests/server/spans.py: on one shard of orders-stream, a record Lambda checkpointed past (processed), the "
      "record that failed at the checkpoint twice in a row (blocking_shard), the record after it that Lambda delivers "
      "again (will_be_retried), and a record put and not delivered yet (not_delivered).",
      timelines([(to_proto(kspans).SerializeToString(), "application/x-protobuf")]))

# QV-892: one record read by two functions on one stream (QV-869), each with its own event source mapping and
# checkpoint, and so its own attempts. Three records on shard 1 of search-stream: search-fn fails record 1 twice at the
# checkpoint, then billing-fn processes it (blocking_shard, decided by search-fn); search-fn reports record 2 failed
# once, then billing-fn processes it (will_be_retried, to search-fn); both functions process record 3 once (processed);
# billing-fn processes record 4 between search-fn's two failures (blocking_shard, search-fn's attempts 1 and 2).
KS = Consumer("2026/11/28/[$LATEST]6a7b8c", service="search-fn", scope="55555555-5555-4555-8555-555555555555")
KB = Consumer("2026/11/28/[$LATEST]9d0e1f", service="billing-fn", scope="66666666-6666-4666-8666-666666666666")
TWO = "search-stream"
TSEQ = ["49670000000000000000000000000000000000000000000000000001",
        "49670000000000000000000000000000000000000000000000000002",
        "49670000000000000000000000000000000000000000000000000003",
        "49670000000000000000000000000000000000000000000000000004"]
fail = ("failed_exception", "from_this_record", "ValueError")
plans = [(TSEQ[0], [("search-fn", *fail), ("search-fn", *fail), ("billing-fn", "success", "none", None)]),
         (TSEQ[1], [("search-fn", "failed_reported", "from_this_record", None),
                    ("billing-fn", "success", "none", None)]),
         (TSEQ[2], [("search-fn", "success", "none", None), ("billing-fn", "success", "none", None)]),
         (TSEQ[3], [("search-fn", *fail), ("billing-fn", "success", "none", None), ("search-fn", *fail)])]
TT = T0 + 200 * SEC
tspans = []
for r, (seq, plan) in enumerate(plans):
    t0 = TT + 100 * r * SEC
    tspans.append(kinesis_put(K, t0 + SEC, seq, stream=TWO, start=t0, order=(1, 2)))
    for n, (fn, outcome, retry, err) in enumerate(plan, 1):
        c, t, inv = (KS if fn == "search-fn" else KB), t0 + (2 + 10 * n) * SEC, f"{fn}-{r + 1}-{n}"
        tspans.append(kinesis_receive(c, t, seq, inv, stream=TWO, arrival_ms=(t0 + SEC) // 10**6,
                                      order=(None, 10 * n), function=fn))
        tspans.append(kinesis_outcome(c, t + SEC // 2, seq, outcome, retry, inv, stream=TWO, error_type=err,
                                      order=(10 * n + 1, 10 * n + 1), function=fn))

write("kinesis-two-functions-timelines.json",
      "GET /api/messages/{id} for Kinesis Data Streams records read by two Lambda functions on one stream (QV-869, "
      "QV-892), made by Trailbeam itself (ui/test/make-fixtures.py) from python/tests/server/spans.py: search-fn fails "
      "the first record twice at the checkpoint, then billing-fn processes it (blocking_shard); search-fn reports the "
      "second failed once, then billing-fn processes it (will_be_retried); both process the third (processed); "
      "billing-fn processes the fourth between search-fn's two failures at the checkpoint (blocking_shard).",
      timelines([(to_proto(tspans).SerializeToString(), "application/x-protobuf")]))
