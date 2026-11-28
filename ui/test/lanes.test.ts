/*
  The message page's lanes and Details card (QV-773): built from the timeline the API returns, for every recorded
  timeline (SQS, SNS, RabbitMQ, EventBridge, purges, dead-letter moves), and drawn on the shared MessagePage.
  Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { MessagePage } from "../src/design/index.ts";
import { stepTitles } from "../src/timeline/Timeline.tsx";
import { messageDetails, messageLanes } from "../src/message/lanes.ts";
import { laneScale } from "../src/message/MessageLanes.tsx";
import type { MessageHrefs, Timeline } from "../src/index.ts";

const load = (f: string) => (JSON.parse(readFileSync(new URL(`./fixtures/${f}.json`, import.meta.url), "utf8")) as { timelines: Timeline[] }).timelines;
const all = ["timelines", "sns-timelines", "sns-lambda-timelines", "put-event-timelines", "origin-timelines", "purge-timelines", "contract-3.2-timelines", "amqp-timelines"].flatMap(load);
const lanesOf = (t: Timeline) => messageLanes(t, stepTitles(t));
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/&amp;/g, "&").replace(/\s+/g, " ");
const href: MessageHrefs = { messages: "/m", queue: (q) => `/m?queue=${q}`, tab: (k) => (k === "body" ? "/x?tab=body" : "/x") };

test("every recorded timeline has lanes: steps in order, inside the drawing, every event in exactly one step", () => {
  assert.ok(all.length >= 30, String(all.length));
  for (const t of all) {
    const m = lanesOf(t);
    assert.ok(m, `${t.message_id}: lanes`);
    assert.ok(m.steps.length >= 1);
    assert.deepEqual(m.steps.flatMap((s) => s.events.map((e) => e.id)).sort(), t.events.map((e) => e.id).sort(), `${t.message_id}: each event once`);
    for (const [i, s] of m.steps.entries()) {
      assert.ok(s.start <= s.end && s.end <= m.total, `${t.message_id} ${s.name}: ${s.start} ${s.end} ${m.total}`);
      if (i) assert.ok(m.steps[i - 1].start <= s.start, `${t.message_id}: steps in order`);
      if (s.kind === "receive") assert.ok(s.handlerEnd! >= s.start && s.handlerEnd! <= s.end, `${t.message_id} ${s.name}: handler inside its step`);
    }
    assert.equal(m.steps.filter((s) => s.kind === "receive").length, t.events.filter((e) => e.type === "received").length, t.message_id);
    assert.ok(m.selected >= 0 && m.selected < m.steps.length);
    assert.deepEqual(m.lanes.slice(0, 3).map((l) => typeof l.name), ["string", "string", "string"]);
  }
});

test("a message received twice and deleted: Sent, Receive 1 back on the queue, Receive 2 deleted, and its lifetime", () => {
  const t = load("timelines").find((x) => x.state === "deleted" && x.deliveries === 2 && x.events.some((e) => e.type === "visibility_timeout_expired"))!;
  const m = lanesOf(t)!;
  assert.deepEqual(m.steps.map((s) => [s.name, s.result ?? null]), [["Sent", null], ["Receive 1", "returned"], ["Receive 2", "deleted"]]);
  assert.match(m.lifetime ?? "", /^Message lifetime \d/);
  assert.match(m.to, /^\d\d:\d\d:\d\d\.\d{3}$/);
  const rows = Object.fromEntries(messageDetails(t, m, "acme").map((r) => [r.label, r.value]));
  assert.equal(rows.Queue, t.source_queue);
  assert.equal(rows.Tenant, "acme");
  assert.equal(rows.Receives, "2");
  assert.match(rows["Time in queue"], /^\d+(ms|\.\ds)$/);
  assert.notEqual(rows["End to end"], "Not finished");
});

test("a message sent and never received is still in the queue, and not finished", () => {
  const t = load("timelines").find((x) => x.deliveries === 0 && x.events.length === 1)!;
  const m = lanesOf(t)!;
  assert.deepEqual(m.steps.map((s) => s.kind), ["sent"]);
  assert.equal(m.to, "still in the queue");
  assert.equal(m.lifetime, null);
  const rows = Object.fromEntries(messageDetails(t, m).map((r) => [r.label, r.value]));
  assert.equal(rows["End to end"], "Not finished");
  assert.equal(rows["Time in queue"], "Not received yet");
});

test("a purged message is not drawn as still in flight", () => {
  const t = load("purge-timelines").find((x) => x.state === "purged")!;
  assert.equal(lanesOf(t)!.to, "purged from the queue");
});

test("a dead-lettered message gets the dead-letter queue lane, named after the queue it moved to", () => {
  const dl = all.filter((t) => t.events.some((e) => e.type === "moved_to_dead_letter_queue"));
  assert.ok(dl.length >= 1);
  for (const t of dl) {
    const m = lanesOf(t)!;
    const move = t.events.find((e) => e.type === "moved_to_dead_letter_queue")!;
    assert.equal(m.lanes[3]?.role, "Dead-letter queue", t.message_id);
    assert.equal(m.lanes[3]?.name, move.type === "moved_to_dead_letter_queue" ? move.to_queue : "");
    assert.ok(m.steps.some((s) => s.kind === "dlq"));
    // receives after the move are from the dead-letter queue
    const after = m.steps.slice(m.steps.findIndex((s) => s.kind === "dlq")).filter((s) => s.kind === "receive");
    for (const s of after) assert.ok(s.fromDlq, `${t.message_id} ${s.name}`);
  }
});

test("a failed receive is the step open at first", () => {
  const failed = all.filter((t) => lanesOf(t)!.steps.some((s) => s.result === "failed"));
  assert.ok(failed.length >= 1, "a fixture with a failed receive");
  for (const t of failed) {
    const m = lanesOf(t)!;
    assert.equal(m.steps[m.selected].result, "failed", t.message_id);
  }
});

test("the scale keeps short spans visible and stays inside the width", () => {
  const { x, widened } = laneScale([0, 64, 30_000, 30_064, 96_000], 600);
  assert.ok(widened);
  assert.ok(x(64) - x(0) >= 63, String(x(64) - x(0)));
  assert.ok(Math.abs(x(96_000) - x(0) - 600) < 1);
  assert.equal(x(200_000), x(96_000), "past the end is the end");
  // twenty short steps still fit the width: the floor shrinks
  const many = laneScale(Array.from({ length: 21 }, (_, i) => i * 5), 600);
  assert.ok(Math.abs(many.x(100) - many.x(0) - 600) < 1, String(many.x(100) - many.x(0)));
});

test("the page draws the lanes and the Details card on the Timeline tab, and neither on the Body tab", () => {
  for (const t of all) {
    const html = renderToStaticMarkup(h(MessagePage, { t, href, tab: "timeline" }));
    assert.match(html, /data-lanes=""/, t.message_id);
    assert.match(html, /data-details=""/);
    assert.ok(text(html).indexOf("Details") < text(html).indexOf(" First seen "), `${t.message_id}: above the step list`);
    assert.doesNotMatch(html, / title="|<title>/, "hover notes are the Tooltip, never title");
    assert.doesNotMatch(html, /[→←↗↑×]/);
    assert.doesNotMatch(text(html), / · |—| – /);
  }
  const t = all[0];
  const body = renderToStaticMarkup(h(MessagePage, { t, href, tab: "body", body: h("p", null, "the body") }));
  assert.doesNotMatch(body, /data-lanes=""|data-details=""/);
});

test("Details labels are never mono, its values are, and a value it cannot read is said in words", () => {
  const t = load("timelines").find((x) => x.deliveries === 0)!;
  const html = renderToStaticMarkup(h(MessagePage, { t, href, tab: "timeline" }));
  const card = html.slice(html.indexOf('data-details=""'));
  for (const m of card.matchAll(/<dt class="([^"]*)"/g)) assert.doesNotMatch(m[1], /font-mono/);
  assert.match(card, /font-mono[^"]*">[^<]*</);
  assert.match(text(card), /End to end Not finished/);
});
