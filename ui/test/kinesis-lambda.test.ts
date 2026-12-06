/*
  span-contract-kinesis.md K7: Kinesis Data Streams records delivered to a Lambda function, for timelines Trailbeam
  really returned (fixtures/kinesis-lambda-timelines.json, from make-fixtures.py). The timeline is in Kinesis's and
  Lambda's words: the put, each attempt Lambda made and the handler's outcome with what Lambda does next, and the
  record that holds back its shard says so. There is no queue and no SQS term. Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { TimelineView, stepTitles } from "../src/timeline/Timeline.tsx";
import { answerFor } from "../src/summary.ts";
import { stateLook } from "../src/design/pills.tsx";
import { isKinesisRecord, isSnsDelivery, shownId, systemOf } from "../src/systems.ts";
import { messageDetails, messageLanes } from "../src/message/lanes.ts";
import type { Timeline } from "../src/timeline/types.ts";

const { timelines } = JSON.parse(readFileSync(new URL("./fixtures/kinesis-lambda-timelines.json", import.meta.url), "utf8")) as { timelines: Timeline[] };
const byState = (s: Timeline["state"]) => timelines.find((t) => t.state === s)!;
const render = (t: Timeline) => renderToStaticMarkup(createElement(TimelineView, { t, answer: answerFor(t) }));
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/&rsquo;/g, "'").replace(/\s+/g, " ");
// SQS's words, which a record on no queue never shows
const SQS_TERMS = /visibility|receive count|Receive count|Queue now|deleted|Deleted|ReceiveMessage|DeleteMessage|SentTimestamp|Receive \d|receives? \d|The send/;
const SEQ = "4966000000000000000000000000000000000000000000000000000";

test("the key ~aws.kinesis~<stream>:<shard>:<sequence number> is an Amazon Kinesis record", () => {
  const t = byState("processed");
  assert.equal(systemOf(t.message_id), "aws.kinesis");
  assert.equal(shownId(t.message_id), `orders-stream:shardId-000000000000:${SEQ}1`);
  assert.ok(isKinesisRecord(t));
  assert.ok(!isSnsDelivery(t));
  assert.ok(!isKinesisRecord({ message_id: "orders-stream:shardId-000000000000:1" }));
});

test("put, delivery and outcome: a processed record reads as one timeline in Kinesis's and Lambda's words", () => {
  const t = byState("processed");
  assert.deepEqual(t.events.map((e) => e.type), ["sent", "received", "lambda_outcome"]);
  const words = text(render(t));
  assert.match(words, /Amazon Kinesis/);
  assert.match(words, /Put on stream orders-stream on shard shardId-000000000000 and delivered to orders-fn, whose handler succeeded, so Lambda checkpointed past it\./);
  assert.match(words, /State Processed Stream orders-stream Shard shardId-000000000000 Attempts 1 /);
  assert.match(words, / Put on stream orders-stream /);
  assert.match(words, / Delivered to orders-fn, attempt 1 /);
  assert.match(words, / Handler succeeded /);
  assert.match(words, /Stream ARN arn:aws:kinesis:us-east-1:111122223333:stream\/orders-stream/);
  assert.match(words, new RegExp(`Sequence number ${SEQ}1`));
  assert.match(words, /Arrival \(Kinesis clock\) 00:27:22\.000/);
  assert.match(words, /After e1 \(the put\)/);
  assert.match(words, /The put ended/);
  assert.doesNotMatch(words, SQS_TERMS);
  assert.doesNotMatch(words, /delivers it again|Blocking/);
});

test("the record that keeps failing at the checkpoint says it blocks its shard, on the state and its latest outcome", () => {
  const t = byState("blocking_shard");
  assert.equal(t.kinesis?.shard_blocked, true);
  const html = render(t);
  const words = text(html);
  assert.match(words, /whose handler failed it 2 times in a row\. Lambda resumes the shard from this record each time, so, until it succeeds or the retries run out, it holds back the later records of the shard \(with a ParallelizationFactor above 1, at least those with its partition key\)\./);
  assert.match(words, /State Blocking its shard/);
  assert.match(words, / Handler reported this record failed /);
  assert.match(words, /Delivered to orders-fn, attempt 2/);
  // attempt 1's outcome says what Lambda does next; the latest one carries the blocked-shard note
  const notes = [...html.matchAll(/data-kinesis-note="(\w+)">([^<]+)</g)].map((m) => [m[1], m[2]]);
  assert.deepEqual(notes.map(([k]) => k), ["retry", "blocked"]);
  assert.match(notes[0][1], /^Lambda resumes the shard from this record/);
  assert.match(notes[1][1], /^Blocking shard shardId-000000000000: this record failed at the checkpoint 2 times in a row/);
  assert.match(words, /Function orders-fn failed this record 2 times in a row/); // the server's notice
  assert.match(words, /Reported in batchItemFailures 2 times, attempts 1, 2 /);
  assert.doesNotMatch(words, SQS_TERMS);
});

test("a record the handler did not fail is delivered again after an earlier record of its batch failed", () => {
  const t = byState("will_be_retried");
  const html = render(t);
  const words = text(html);
  assert.match(words, /whose handler succeeded, but a record before it in the batch failed, so Lambda delivers it again unless the retries have run out\./);
  assert.match(words, /State Lambda may deliver again/);
  const notes = [...html.matchAll(/data-kinesis-note="(\w+)">([^<]+)</g)].map((m) => m[2]);
  assert.equal(notes.length, 2);
  for (const n of notes) assert.match(n, /^A record before this one in the batch failed, so Lambda delivers this one again/);
  assert.doesNotMatch(words, /Blocking/);
  assert.doesNotMatch(words, SQS_TERMS);
});

test("a record put and not delivered yet", () => {
  const t = byState("not_delivered");
  const words = text(render(t));
  assert.match(words, /Put on stream orders-stream on shard shardId-000000000000 and not delivered to a function yet\./);
  assert.match(words, /State Not delivered yet/);
  assert.match(words, /Attempts 0/);
  assert.doesNotMatch(words, SQS_TERMS);
});

test("the state pill says the Kinesis states, always with an icon and a label", () => {
  for (const [state, label] of [["processed", "Processed"], ["will_be_retried", "Lambda may deliver again"],
    ["blocking_shard", "Blocking its shard"], ["not_delivered", "Not delivered"]] as const) {
    const look = stateLook(byState(state));
    assert.equal(look.label, label);
    assert.ok(look.icon);
  }
});

test("the message page's lanes and Details card name the stream, the shard and the attempts", () => {
  const t = byState("will_be_retried");
  const lanes = messageLanes(t, stepTitles(t))!;
  assert.deepEqual(lanes.lanes.map((l) => l.role), ["Producer", "Stream", "Function"]);
  assert.deepEqual(lanes.steps.map((s) => s.name), ["Put", "Attempt 1", "Attempt 2"]);
  assert.deepEqual(lanes.steps.slice(1).map((s) => s.result), ["returned", "returned"]);
  const blocked = byState("blocking_shard");
  assert.deepEqual(messageLanes(blocked, stepTitles(blocked))!.steps.slice(1).map((s) => s.result), ["failed", "failed"]);
  const done = byState("processed");
  assert.equal(messageLanes(done, stepTitles(done))!.steps[1].result, "deleted");
  const rows = Object.fromEntries(messageDetails(t, lanes).map((r) => [r.label, r.value]));
  assert.equal(rows.Stream, "orders-stream");
  assert.equal(rows.Shard, "shardId-000000000000");
  assert.equal(rows.Attempts, "2");
  assert.ok(!("Queue" in rows) && !("Time in queue" in rows) && !("Receives" in rows));
  assert.equal(rows.Put, "00:27:22.000");
});

test("the Handler errors box counts Lambda's attempts, with no SQS receive or queue (QV-854)", () => {
  let boxes = 0;
  for (const t of timelines) {
    const html = text(render(t));
    const at = html.indexOf("Handler errors, by cause");
    if (at < 0) continue;
    boxes++;
    const box = html.slice(at);
    assert.doesNotMatch(box, /receive|queue/i, t.message_id);
    assert.match(box, /when the stream's name is listed in their error text setting/, t.message_id);
  }
  assert.ok(boxes >= 1, "the fixtures have failed Kinesis records");
});
