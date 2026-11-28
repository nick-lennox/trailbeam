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

test("the key ~aws.sns~<MessageId> is an Amazon SNS message, shown by its SNS message ID", () => {
  const t = byState("processed");
  assert.equal(systemOf(t.message_id), "aws.sns");
  assert.equal(shownId(t.message_id), "0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0");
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
  assert.match(html, /Reached alerts-topic: 0f1e2d3c…e1f0 \(this message\)/);
  assert.doesNotMatch(html, /~aws\.sns~/);
  assert.match(html, / Delivered by SNS to the function, attempt 1 /);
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
  assert.match(words, /Delivered by SNS to the function, attempt 3/);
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
