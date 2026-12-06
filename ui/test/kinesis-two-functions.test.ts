/*
  QV-892: a Kinesis record read by two Lambda functions on one stream (QV-869). Each function has its own event source
  mapping, checkpoint and attempts, and the record's state is that of kinesis.function. So the step list names the
  function of each attempt and numbers attempts per function, the blocked-shard note sits under the deciding
  function's latest outcome, and the headline is about that function's attempts, with the other function after it.
  Timelines Trailbeam really returned (fixtures/kinesis-two-functions-timelines.json, from make-fixtures.py). Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { TimelineView, stepTitles } from "../src/timeline/Timeline.tsx";
import { answerFor } from "../src/summary.ts";
import type { Timeline } from "../src/timeline/types.ts";

const { timelines } = JSON.parse(readFileSync(new URL("./fixtures/kinesis-two-functions-timelines.json", import.meta.url), "utf8")) as { timelines: Timeline[] };
const [after, retried, both, between] = timelines;
const render = (t: Timeline) => renderToStaticMarkup(createElement(TimelineView, { t, answer: answerFor(t) }));
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/&rsquo;/g, "'").replace(/\s+/g, " ");
const titles = (t: Timeline) => {
  const title = stepTitles(t);
  return t.events.map((e) => `${e.id} ${title(e)}`);
};
/** The step under which the blocked-shard note is drawn. */
const blockedStep = (html: string) => {
  const at = html.indexOf('data-kinesis-note="blocked"');
  if (at < 0) return null;
  const ids = [...html.slice(0, at).matchAll(/>(e\d+)</g)];
  return ids[ids.length - 1]?.[1] ?? null;
};

test("the fixture is the issue's repro: search-fn decides, billing-fn processed it", () => {
  assert.deepEqual(timelines.map((t) => [t.state, t.kinesis?.function]), [
    ["blocking_shard", "search-fn"], ["will_be_retried", "search-fn"], ["processed", "billing-fn"], ["blocking_shard", "search-fn"]]);
});

test("each step names its function and numbers its attempts among that function's", () => {
  assert.deepEqual(titles(after), [
    "e1 Put on stream search-stream",
    "e2 Delivered to search-fn, attempt 1", "e3 search-fn's handler failed: ValueError",
    "e4 Delivered to search-fn, attempt 2", "e5 search-fn's handler failed: ValueError",
    "e6 Delivered to billing-fn, attempt 1", "e7 billing-fn's handler succeeded"]);
  // billing-fn's attempt between search-fn's two: search-fn's second attempt is its attempt 2, not 3
  assert.deepEqual(titles(between).slice(1), [
    "e2 Delivered to search-fn, attempt 1", "e3 search-fn's handler failed: ValueError",
    "e4 Delivered to billing-fn, attempt 1", "e5 billing-fn's handler succeeded",
    "e6 Delivered to search-fn, attempt 2", "e7 search-fn's handler failed: ValueError"]);
  const words = text(render(between));
  assert.match(words, /Attempts 3 \( search-fn 2 , billing-fn 1 \)/);
  assert.match(words, /e4 billing-fn's attempt 1 .* e6 search-fn's attempt 2 /);
  assert.match(words, /ValueError 2 times, attempts search-fn 1, search-fn 2 /);
});

test("the blocked-shard note is under the deciding function's latest outcome, not the other function's", () => {
  assert.equal(blockedStep(render(after)), "e5"); // search-fn's attempt 2, not billing-fn's success (e7)
  assert.equal(blockedStep(render(between)), "e7");
  assert.equal(blockedStep(render(retried)), null);
  assert.equal(blockedStep(render(both)), null);
});

test("the headline is about the deciding function's attempts, then names the other function's state", () => {
  assert.equal(answerFor(after), "Put on stream search-stream on shard shardId-000000000000 and delivered to search-fn, whose handler failed it 2 times in a row. Lambda resumes the shard from this record each time, so, until it succeeds or the retries run out, it holds back search-fn's processing of the later records of the shard (with a ParallelizationFactor above 1, at least those with its partition key). Reading the stream with its own checkpoint, billing-fn processed it.");
  // search-fn failed it, so the reason is search-fn's failure, not billing-fn's success
  assert.equal(answerFor(retried), "Put on stream search-stream on shard shardId-000000000000 and delivered to search-fn, whose handler failed it on attempt 1, so Lambda delivers it again unless the retries have run out. Reading the stream with its own checkpoint, billing-fn processed it.");
  assert.doesNotMatch(answerFor(retried), /whose handler succeeded/);
  // one attempt each, no retry
  assert.equal(answerFor(both), "Put on stream search-stream on shard shardId-000000000000 and delivered once to each of search-fn and billing-fn. Each handler succeeded, so Lambda checkpointed past it for every function.");
  assert.doesNotMatch(answerFor(both), /2 times|attempt 2/);
});

/*
  QV-902: the current server also sends kinesis.function null when the deciding lane's spans have no faas.name (it
  keys that lane (arn, None)). That is not an older server: the deciding lane is still the null-function one, so the
  note, the headline and the steps stay search-fn's, called by its consumer's service name.
*/
const unnamed = (() => {
  const t = structuredClone(after);
  for (const e of t.events) if ("function" in e && e.function === "search-fn") delete (e as { function?: string }).function;
  t.kinesis!.function = null;
  t.kinesis!.functions!.find((f) => f.function === "search-fn")!.function = null;
  return t;
})();

test("a lane with no faas.name decides like a named one, not like an older server", () => {
  assert.equal(blockedStep(render(unnamed)), "e5"); // not billing-fn's success (e7)
  assert.equal(answerFor(unnamed), answerFor(after));
  assert.deepEqual(titles(unnamed), titles(after));
});

test("an older server (no kinesis.functions) still counts every outcome", () => {
  const t = structuredClone(unnamed);
  delete t.kinesis!.functions;
  assert.equal(blockedStep(render(t)), "e7");
});
