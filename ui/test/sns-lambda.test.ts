/*
  Contract 3.8, section 29: an SNS message delivered straight to a Lambda function, for timelines Trailbeam really
  returned (fixtures/sns-lambda-timelines.json, from make-fixtures.py). The timeline is in SNS's and Lambda's words:
  publish, the attempts SNS made through Lambda and the handler's outcome, with no queue and no SQS terms. Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { TimelineView } from "../src/timeline/Timeline.tsx";
import { answerFor } from "../src/summary.ts";
import { stateLook } from "../src/design/pills.tsx";
import { isSnsDelivery, shownId, systemOf } from "../src/systems.ts";
import type { Timeline } from "../src/timeline/types.ts";

const { timelines } = JSON.parse(readFileSync(new URL("./fixtures/sns-lambda-timelines.json", import.meta.url), "utf8")) as { timelines: Timeline[] };
const byState = (s: Timeline["state"]) => timelines.find((t) => t.state === s)!;
const render = (t: Timeline) => renderToStaticMarkup(createElement(TimelineView, { t, answer: answerFor(t) }));
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/\s+/g, " ");
// SQS's words, which a message on no queue never shows
const SQS_TERMS = /visibility|receive count|Receive count|Queue now|deleted|Deleted|ReceiveMessage|DeleteMessage|SentTimestamp/;

test("the key ~aws.sns~<subscription ID>:<MessageId> is an Amazon SNS message, shown by its SNS message ID", () => {
  const t = byState("processed");
  assert.equal(t.message_id, "~aws.sns~21be56ed-a058-49f5-8c98-aedd2564c486:0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0");
  assert.equal(systemOf(t.message_id), "aws.sns");
  assert.equal(shownId(t.message_id), "0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0");
  // without a valid subscription ARN the key is the topic ARN and the function (QV-844); a key before it, the ID alone
  assert.equal(shownId("~aws.sns~arn:aws:sns:us-east-1:111122223333:alerts-topic:alerts-fn:0f1e2d3c"), "0f1e2d3c");
  assert.equal(shownId("~aws.sns~0f1e2d3c"), "0f1e2d3c");
  assert.ok(isSnsDelivery(t));
  assert.ok(!isSnsDelivery({ message_id: "sns-orders" }));
});

test("publish, SNS delivery and outcome: the publish is the message's send, the delivery an attempt, in SNS's words", () => {
  const t = byState("processed");
  assert.deepEqual(t.events.map((e) => e.type), ["published", "received", "lambda_outcome"]);
  const html = text(render(t));
  assert.match(html, /Amazon SNS/);
  assert.match(html, /Published to topic alerts-topic and delivered straight to alerts-fn, whose handler succeeded\./);
  assert.match(html, / Published to topic alerts-topic /);
  assert.match(html, /Publish Joined by the SNS message ID/);
  assert.match(html, /Reached alerts-topic to alerts-fn: 0f1e2d3c…e1f0 \(this message\)/);
  assert.doesNotMatch(html, /~aws\.sns~/);
  assert.match(html, / Delivered by SNS to alerts-fn, attempt 1 /);
  assert.match(html, /Attempt 1 Asynchronous invocation Start not observed/);
  assert.match(html, / Handler succeeded /);
  assert.match(html, /Topic alerts-topic/);
  assert.match(html, /Attempts 1 \( 1 succeeded\)/);
  assert.match(html, /Subscription ARN arn:aws:sns:us-east-1:111122223333:alerts-topic:21be56ed/);
  assert.match(html, /After e2 \(attempt 1\)/);
  assert.match(html, /Attempt 1 ended/);
  assert.doesNotMatch(html, SQS_TERMS);
  assert.doesNotMatch(html, /Lambda retries|probably dropped/);
});

test("a failed attempt says Lambda may retry it", () => {
  const t = byState("failed");
  const html = text(render(t));
  assert.match(html, /whose handler failed the first attempt\. Lambda may retry it\./);
  assert.match(html, / Handler failed: RuntimeError /);
  assert.match(html, /Lambda retries a failed SNS delivery, by default twice, about 1 and then 2 minutes later\./);
  assert.match(html, /Failed, Lambda may retry/);
  assert.doesNotMatch(html, /probably dropped unless/);
  assert.doesNotMatch(html, SQS_TERMS);
});

test("the last attempt's failure reads probably dropped unless an on-failure destination is set", () => {
  const t = byState("probably_dropped");
  assert.equal(t.deliveries, 3);
  const html = render(t);
  const words = text(html);
  assert.match(words, /whose handler failed all 3 attempts: probably dropped unless an on-failure destination is set\./);
  assert.match(words, /Delivered by SNS to alerts-fn, attempt 3/);
  assert.match(words, /Probably dropped/);
  // only the last outcome carries it; the earlier ones say Lambda retried
  const notes = [...html.matchAll(/data-sns-note="">([^<]+)</g)].map((m) => m[1]);
  assert.deepEqual(notes.map((n) => n.startsWith("Last attempt: probably dropped unless an on-failure destination is set")), [false, false, true]);
  assert.match(words, /The function failed 3 attempts at this SNS message/); // the server's notice
  assert.doesNotMatch(words, SQS_TERMS);
});

test("the state pill says the SNS states in Lambda's words", () => {
  for (const [state, label] of [["processed", "Processed"], ["failed", "Failed, may be retried"], ["probably_dropped", "Probably dropped"]] as const) {
    const t = byState(state);
    assert.equal(stateLook(t).label, label);
  }
});

// QV-844: SNS gives every function on a topic the same MessageId. Each function's delivery is a message of its own.
const fanout = (JSON.parse(readFileSync(new URL("./fixtures/sns-lambda-fanout-timelines.json", import.meta.url), "utf8")) as { timelines: Timeline[] }).timelines;

test("two functions on one topic are two messages, each with its own state and attempts", () => {
  const [alerts, audit] = ["alerts-fn", "audit-fn"].map((fn) => fanout.find((t) => t.events.some((e) => e.type === "received" && e.function === fn))!);
  assert.notEqual(alerts.message_id, audit.message_id);
  assert.equal(shownId(alerts.message_id), shownId(audit.message_id)); // the same SNS MessageId
  assert.equal(alerts.state, "failed");
  assert.equal(audit.state, "processed");
  const a = text(render(alerts));
  assert.match(a, /delivered straight to alerts-fn, whose handler failed the first attempt\. Lambda may retry it\./);
  assert.match(a, / Delivered by SNS to alerts-fn, attempt 1 /);
  assert.doesNotMatch(a, /audit-fn, attempt|attempt 2/);
  assert.match(text(render(audit)), /delivered straight to audit-fn, whose handler succeeded\./);
});

test("a publish that reached two functions lists one delivery per function, each a link but this one", () => {
  const t = fanout.find((t) => t.state === "failed")!;
  const html = renderToStaticMarkup(createElement(TimelineView, { t, answer: answerFor(t), messageHref: (id: string) => `/m/${id}` }));
  assert.match(text(html), /Reached alerts-topic to alerts-fn: 3c4d5e6f…5e6f \(this message\) ?; alerts-topic to audit-fn: 3c4d5e6f…5e6f/);
  assert.match(html, /href="\/m\/~aws\.sns~5e6f7a8b-9c0d-4e1f-8a2b-3c4d5e6f7a8b:3c4d5e6f-7a8b-5c9d-8e0f-1a2b3c4d5e6f"/);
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
    assert.match(box, /attempts? \d/, t.message_id);
    assert.match(box, /for a function SNS delivers to only when the SNS topic's name is listed in their error text setting/, t.message_id);
  }
  assert.ok(boxes >= 2, "the fixtures have failed SNS deliveries");
});

test("first seen is the publish, the earliest step, on every SNS to Lambda message (QV-856)", () => {
  const fanout = JSON.parse(readFileSync(new URL("./fixtures/sns-lambda-fanout-timelines.json", import.meta.url), "utf8")) as { timelines: Timeline[] };
  for (const t of [...timelines, ...fanout.timelines]) {
    const pub = t.events[0];
    assert.equal(pub.type, "published", t.message_id);
    const earliest = t.events.flatMap((e) => (e.time ? [e.time] : [])).sort()[0];
    assert.equal(t.first_seen, pub.time, t.message_id);
    assert.equal(t.first_seen, earliest, t.message_id);
    assert.equal(t.first_seen_clock, "host", t.message_id);
  }
});
