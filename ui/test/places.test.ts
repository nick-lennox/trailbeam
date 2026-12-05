/*
  QV-925 (QV-922 design §3–§5): queues, topics and streams on the Overview and in the sidebar. Each kind is judged from
  its own failures (topicHealth, streamHealth), every row counted as needing attention says why, and each dead-letter
  queue is listed under its source. On the QV-918 span mix as the QV-924 server answers it (places-fixture.ts). Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { kindOfKey, spanHealth, streamHealth, topicHealth, unfinishedDeliveries, type StreamFigures, type TopicFigures } from "../src/queue/model.ts";
import { kindLabels } from "../src/model/overview.ts";
import { selfHostedFlowsData } from "../src/overview/flows-data.ts";
import { OverviewFlows, type OverviewFlowsHrefs } from "../src/now/OverviewFlows.tsx";
import { attentionOf, orderPlaces, placesHeading } from "../src/now/places.tsx";
import { Sidebar, sidebarGroups, SIDEBAR_GROUP_MAX, type SidebarPlace } from "../src/design/Sidebar.tsx";
import { CAUSES, FLOWS, NOW, NOW_VIEWS, SERVED_FLOWS, STREAM_KEY, TOPIC_KEY, queue, sqsKey } from "./places-fixture.ts";

const W = { fromMs: NOW - 3_600_000, toMs: NOW, minutes: 60 };
const data = (flows = FLOWS) => selfHostedFlowsData({ range: "1h", window: W, flows, causes: CAUSES, now: NOW_VIEWS, causeHref: (id) => `/issues/${id}` });
const hrefs: OverviewFlowsHrefs = {
  range: (id) => `/overview?range=${id}`, queue: ({ name }) => `/queue?name=${name}`, place: ({ kind, name }) => `/${kind}?name=${name}`,
  issues: (q) => `/issues?queue=${q}`, cause: (c) => c.href ?? "/issues", events: (q) => `/events?q=${q}`, deadLettered: () => "/issues", message: (id) => `/message?id=${id}`,
};
const COPY = { noHealth: (n: number) => `${n} places`, spansOnly: ". From your services' spans only", noFigures: () => "No AWS read." };
const render = (flow?: string, d = data()) =>
  renderToStaticMarkup(createElement(OverviewFlows, { data: d, flow, copy: COPY, hrefs }));
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/\s+/g, " ");
/* the list only: the rows' section, up to the causes panel */
const listOf = (html: string) => html.slice(html.indexOf("<section"), html.indexOf('aria-labelledby="causes-h"'));

const topic = (o: Partial<TopicFigures> = {}): TopicFigures => ({ published: 30, failedNow: false, subscriptions: [], ...o });
const sub = (o: Partial<TopicFigures["subscriptions"][number]>) => ({
  id: "s", kind: "function" as const, name: "notify-fn-go", key: null, delivered: 30, attempts: 30, processed: 30, failed: 0, probablyDropped: 0, lastMs: NOW, ...o,
});
const stream = (o: Partial<StreamFigures> = {}): StreamFigures => ({
  put: 36, putFailed: 0, putFailedNow: 0, putOkNow: 4, putErrors: [], attempts: 40, retries: 0, processed: 36, willBeRetried: 0, blocking: 0, notDeliveredOld: 0, shardsSeen: 2, ...o,
});

test("the kind of a key: sns://topic/ a topic, kinesis://stream/ a stream, anything else a queue", () => {
  assert.equal(kindOfKey(TOPIC_KEY), "topic");
  assert.equal(kindOfKey(STREAM_KEY), "stream");
  assert.equal(kindOfKey("https://sqs.us-east-1.amazonaws.com/1/orders-topic"), "queue");
  assert.equal(kindOfKey("orders-topic"), "queue", "a name is never read for its kind");
});

test("topicHealth: dropped, failing now, failed, retried, published with no delivery seen, healthy, and no verdict without activity", () => {
  assert.deepEqual(topicHealth(topic({ subscriptions: [sub({ failed: 6, processed: 28, probablyDropped: 2 })] })),
    { tone: "critical", why: "Deliveries dropped (probably)", figure: "2 to notify-fn-go after 3 attempts", basis: "spans", inferred: true });
  assert.deepEqual(topicHealth(topic({ failedNow: true, subscriptions: [sub({ failed: 4, processed: 26 })] }))?.why, "Failing now");
  assert.deepEqual(topicHealth(topic({ subscriptions: [sub({ failed: 4, processed: 26 })] })),
    { tone: "warning", why: "Failed deliveries", figure: "4 to notify-fn-go, may be retried", basis: "spans" });
  // attempts that failed, each delivery run by a later one: retried, not failed deliveries, and not "failing now"
  assert.deepEqual(topicHealth(topic({ failedNow: true, subscriptions: [sub({ failed: 4, attempts: 34 })] })),
    { tone: "warning", why: "Retried", figure: "4 to notify-fn-go failed, then ran on a later attempt", basis: "spans" });
  // a queue subscription's trouble is its own queue's: it doesn't flag the topic
  assert.equal(topicHealth(topic({ subscriptions: [sub({ kind: "queue", name: "orders-from-sns", failed: 9 })] }))?.tone, "good");
  assert.deepEqual(topicHealth(topic())?.why, "No delivery seen");
  assert.equal(topicHealth(topic())?.inferred, true);
  assert.equal(topicHealth(topic({ subscriptions: [sub({})] }))?.tone, "good");
  assert.equal(topicHealth(topic({ published: 0 })), null);
  assert.equal(topicHealth(topic({ subscriptions: [sub({ failed: 1, processed: 29 }), sub({ name: "audit-fn", failed: 3, processed: 27 })] }))?.figure, "3 to audit-fn and 1 to notify-fn-go, may be retried");
});

test("a topic's unfinished deliveries are counted per delivery, not per failed attempt", () => {
  // one delivery, three failed attempts, then probably dropped: 1 unfinished, not 4
  const dropped = sub({ delivered: 1, attempts: 3, processed: 0, failed: 3, probablyDropped: 1 });
  assert.equal(unfinishedDeliveries(dropped), 1);
  assert.equal(topicHealth(topic({ published: 1, subscriptions: [dropped] }))?.figure, "1 to notify-fn-go after 3 attempts");
  // a failed attempt a later one put right leaves nothing unfinished
  assert.equal(unfinishedDeliveries(sub({ delivered: 1, attempts: 2, processed: 1, failed: 1 })), 0);
  // the server's own count, when it sends one, is taken as is
  assert.equal(unfinishedDeliveries(sub({ delivered: 5, processed: 0, unfinished: 2 })), 2);
  // never below the probably dropped, and never negative when a delivery started before the range
  assert.equal(unfinishedDeliveries(sub({ delivered: 0, processed: 3, probablyDropped: 1 })), 1);
  assert.equal(unfinishedDeliveries(sub({ delivered: 0, processed: 3 })), 0);
  // a queue subscription's messages are the queue's: delivered and not "processed" here, but nothing unfinished
  assert.equal(unfinishedDeliveries(sub({ kind: "queue", delivered: 30, processed: 0 })), 0);
  const d = data([{ ...SERVED_FLOWS.find((f) => f.kind === "topic")!, topic: { published: 1, publishers: [], failedNow: false, subscriptions: [dropped] } }]);
  assert.equal(d.queues[0].unfinished, 1);
});

test("streamHealth: a blocked shard, puts failing now or in the range, retries, records not read yet, healthy", () => {
  assert.deepEqual(streamHealth(stream({ blocking: 1 }))?.why, "Shard blocked");
  const thr = [{ code: "ProvisionedThroughputExceededException", n: 3, lastMs: NOW }];
  assert.deepEqual(streamHealth(stream({ putFailed: 3, putFailedNow: 3, putOkNow: 1, putErrors: thr })),
    { tone: "critical", why: "Puts failing", figure: "3 throttled (ProvisionedThroughputExceeded)", basis: "spans" });
  assert.equal(streamHealth(stream({ putFailed: 3, putFailedNow: 1, putOkNow: 4, putErrors: thr }))?.tone, "warning");
  assert.equal(streamHealth(stream({ putFailed: 4, putErrors: [{ code: "KMSThrottlingException", n: 3, lastMs: NOW }] }))?.figure, "4 puts failed, most failed (KMSThrottling)");
  assert.deepEqual(streamHealth(stream({ willBeRetried: 2 }))?.figure, "2 records will be retried");
  assert.equal(streamHealth(stream({ notDeliveredOld: 12 }))?.inferred, true);
  assert.equal(streamHealth(stream())?.tone, "good");
  assert.equal(streamHealth(stream({ put: 0, attempts: 0 })), null);
});

test("spanHealth gives the figure behind each verdict, for the reason line", () => {
  const base = { seenOnDlq: 0, moved: 0, stuck: 0, failingNow: false, retrying: false, active: true };
  assert.equal(spanHealth({ ...base, seenOnDlq: 3, dlq: "orders-dlq" })?.figure, "3 moved to orders-dlq in the past hour, received there");
  assert.equal(spanHealth({ ...base, failingNow: true, failing: "12 KeyError in refunds-fn" })?.figure, "12 KeyError in refunds-fn");
  assert.equal(spanHealth({ ...base, stuck: 7 })?.figure, "7 not finished");
  assert.equal(spanHealth({ ...base, retrying: true, retried: 2 })?.figure, "2 received again after failing");
});

test("orders-topic isn't Healthy while notify-fn-go has 4 failed deliveries, and clicks-stream's throttled puts flag it", () => {
  const d = data();
  assert.deepEqual([d.info["orders-topic"].health, d.info["orders-topic"].why, d.info["orders-topic"].figure], ["warning", "Failed deliveries", "4 to notify-fn-go, may be retried"]);
  assert.deepEqual([d.info["clicks-stream"].health, d.info["clicks-stream"].figure], ["warning", "3 throttled (ProvisionedThroughputExceeded)"]);
  const t = d.queues.find((q) => q.name === "orders-topic")!;
  // the server: 30 delivered to notify-fn-go, 26 processed, 4 attempts failed
  assert.deepEqual([t.kind, t.inPerMin, t.unfinished, t.subscriptions], ["topic", 0.5, 4, ["orders-from-sns", "notify-fn-go"]]);
  const s = d.queues.find((q) => q.name === "clicks-stream")!;
  assert.deepEqual([s.kind, s.inPerMin, s.unfinished], ["stream", 0.6, 0]);
  // the topic's publisher is its sender, though the server lists none among its producers; its function is a receiver
  assert.deepEqual(d.sends.filter((e) => e.to === "orders-topic").map((e) => e.from), ["checkout-java"]);
  assert.deepEqual(d.receives.filter((e) => e.from === "orders-topic").map((e) => e.to), ["orders-from-sns", "notify-fn-go"]);
  // an SNS-fed queue's In/min counts its arrivals: 0.5, not 0.0
  const ofs = d.queues.find((q) => q.name === "orders-from-sns")!;
  assert.deepEqual([ofs.sentPerMin, ofs.inPerMin, ofs.via], [0, 0.5, [{ topic: "orders-topic", publishers: ["checkout-java"], perMin: 0.5 }]]);
  // a DLQ a Lambda reads with nothing deleted: "handled" isn't known, rather than 0
  const lam = data([queue("jobs-dlq", { received: 4, consumers: [{ name: "jobs-fn", n: 4, lambda: true }] })]).queues[0];
  assert.equal(lam.handled, undefined);
  // a dead-letter queue knows its source: from the server's dlqOf, or from the source's dlq
  assert.equal(d.queues.find((q) => q.name === "orders-from-sns-dlq")!.dlqOf, "orders-from-sns");
  assert.equal(d.queues.find((q) => q.name === "orders-dlq")!.dlqOf, "orders");
  // a topic or stream has no /now: no "In ‹queue› now", no SQS figures
  assert.equal(d.info["orders-topic"].inQueue, null);
});

test("every row counted as needing attention says why: the heading's count is the number of reason lines", () => {
  const html = render();
  const list = listOf(html);
  const reasons = (list.match(/data-reason=""/g) ?? []).length;
  const counted = Number(/data-attention="(\d+)"/.exec(html)![1]);
  assert.equal(reasons, counted);
  assert.ok(counted >= 4, `${counted} flagged`);
  const t = text(list);
  // every place listed is counted, a DLQ under its source too; the idle RabbitMQ DLQ has no verdict
  assert.match(t, /5 of 9 need attention: 3 queues, 1 topic, 1 stream; 1 has no health data/);
  assert.match(t, /Failed deliveries : 4 to notify-fn-go, may be retried/);
  assert.match(t, /Puts failing : 3 throttled \(ProvisionedThroughputExceeded\)/);
  assert.match(t, /DLQ moves : 3 moved to orders-dlq in the past hour, received there/);
  assert.match(t, /DLQ moves : 5 moved to orders-from-sns-dlq in the past hour, received there/);
  assert.match(t, /Stuck messages : 3 not finished/);
  // the same rule, on any rows: every flagged row has a reason, and nothing else is counted
  for (const flows of [FLOWS.slice(0, 3), FLOWS.slice(3, 6), FLOWS.slice(5)]) {
    const h = render(undefined, data(flows));
    assert.equal((listOf(h).match(/data-reason=""/g) ?? []).length, Number(/data-attention="(\d+)"/.exec(h)![1]));
  }
});

test("the list switches by kind: each row's icon, tag, path line and figures, and DLQs under their sources", () => {
  const list = listOf(render());
  const t = text(list);
  assert.match(list, /<li data-place="topic">.*?lucide-radio-tower/);
  assert.match(list, /<li data-place="stream">.*?lucide-waves/);
  assert.match(t, /orders-topic topic checkout-java to 2 subscriptions/);
  assert.match(t, /clicks-stream stream clicks-go to stream-fn-java/);
  assert.match(t, /orders-from-sns checkout-java through orders-topic to fulfilment-dotnet/);
  assert.doesNotMatch(t, /orders-from-sns No producer reported/);
  assert.match(t, /Name In\/min Unfinished/);
  // a DLQ is a sub-row of its source, tagged, not a row that says "No producer reported"
  assert.match(list, /data-dlq-of="orders-from-sns".*?orders-from-sns-dlq.*?DLQ.*?5 moved in, 0 handled/);
  assert.match(list, /data-dlq-of="orders".*?orders-dlq/);
  assert.match(list, /data-dlq-of="rmq-orders".*?rmq-orders-dlq/);
  assert.equal((list.match(/<li data-place=/g) ?? []).length, 6, "six rows stand on their own; the three DLQs are under them");
  // no SQS words on a topic or stream row
  const rows = list.split('<li data-place="').filter((r) => r.startsWith("topic") || r.startsWith("stream"));
  for (const r of rows) assert.doesNotMatch(text(r), /Visibility timeout|maxReceiveCount|Standard queue|in queue|deleted|SQS console/i);
});

test("a topic or stream selected: its own words, no SQS settings, and its own page", () => {
  for (const [name, kind, words] of [["orders-topic", "topic", /Published .*Delivered .*Unfinished/], ["clicks-stream", "stream", /Put .*Attempts .*Unfinished/]] as const) {
    const html = render(name);
    const card = html.slice(html.indexOf(`aria-label="${kind === "topic" ? "Topic" : "Stream"} ${name}"`));
    assert.match(text(card), words);
    assert.doesNotMatch(text(card), /Visibility timeout|maxReceiveCount|Standard queue|In .* now|SQS console/);
    assert.match(card, new RegExp(`href="/${kind}\\?name=${name}"`));
    assert.match(text(card), kind === "topic" ? /Topic page/ : /Stream page/);
  }
  // an SNS-fed queue draws the topic its messages came through as a node on the left, instead of "No data" (QV-922 §11)
  const ofsHtml = render("orders-from-sns");
  assert.match(ofsHtml, /data-via="orders-topic"/);
  const ofs = text(ofsHtml);
  assert.match(ofs, /Topic, from checkout-java orders-topic/);
  assert.doesNotMatch(ofs, /No data\. No service reported a send/);
  assert.match(ofs, /Arrived 0\.5 \/min/);
});

test("the heading: the noun goes with more than one kind, and the flagged rows are split by kind", () => {
  assert.equal(placesHeading(6, 6, 5, { all: { queue: 4, topic: 1, stream: 1 }, troubled: { queue: 3, topic: 1, stream: 1 } }), "5 of 6 need attention: 3 queues, 1 topic, 1 stream");
  assert.equal(placesHeading(6, 6, 2, { all: { queue: 4, topic: 1, stream: 1 }, troubled: { queue: 2 } }), "2 of 6 need attention");
  assert.equal(placesHeading(6, 6, 0, { all: { queue: 4, topic: 1, stream: 1 }, troubled: {} }), "All 6 are healthy");
  assert.equal(placesHeading(4, 4, 2, { all: { queue: 4 }, troubled: { queue: 2 } }), "2 of 4 queues need attention");
  assert.equal(placesHeading(1, 1, 1, { all: { topic: 1 }, troubled: { topic: 1 } }), "The topic needs attention");
  assert.equal(placesHeading(3, 2, 1), "1 of 3 queues needs attention; 1 has no health data");
});

test("the order: critical, then warning, then by In/min; a DLQ follows its source", () => {
  const a = (tone: "warning" | "critical") => attentionOf({ health: tone, why: "x" });
  const rows = [
    { name: "quiet", inPerMin: 9, attention: null },
    { name: "warn", inPerMin: 1, attention: a("warning") },
    { name: "crit", inPerMin: 0.1, attention: a("critical") },
    { name: "warn-dlq", inPerMin: 0, attention: a("critical"), dlqOf: "warn" },
    { name: "orphan-dlq", inPerMin: 0, attention: null, dlqOf: "gone" },
  ];
  assert.deepEqual(orderPlaces(rows).map((r) => [r.row.name, r.dlqs.map((d) => d.name)]), [["crit", []], ["warn", ["warn-dlq"]], ["quiet", []], ["orphan-dlq", []]]);
  assert.equal(attentionOf({ health: "good", why: "Healthy" }), null);
  assert.equal(attentionOf({ health: null }), null);
});

test("the sidebar: Queues, Topics and Streams, flagged first, DLQs indented under their source, and why on the dot", () => {
  const places: SidebarPlace[] = [
    { name: "refunds", href: "/queue?name=refunds", health: "critical", why: "Failing now: 12 KeyError in refunds-fn" },
    { name: "orders", href: "/queue?name=orders", health: "good", kind: "queue" },
    { name: "orders-dlq", href: "/queue?name=orders-dlq", health: "good", kind: "queue", dlqOf: "orders" },
    { name: "clicks-stream", href: "/stream?name=clicks-stream", health: "warning", kind: "stream", why: "Puts failing: 3 throttled" },
    { name: "orders-topic", href: "/topic?name=orders-topic", health: "warning", kind: "topic", why: "Failed deliveries: 4 to notify-fn-go" },
  ];
  const g = sidebarGroups(places);
  assert.deepEqual(g.map((x) => [x.title, x.rows.map((r) => `${r.sub ? "  " : ""}${r.place.name}`)]),
    [["Queues", ["refunds", "orders", "  orders-dlq"]], ["Topics", ["orders-topic"]], ["Streams", ["clicks-stream"]]]);
  const html = renderToStaticMarkup(createElement(Sidebar, { groups: [], places }));
  const t = text(html);
  assert.match(t, /Queues refunds orders orders-dlq Topics orders-topic Streams clicks-stream/);
  assert.match(html, /aria-label="warning: Failed deliveries: 4 to notify-fn-go"/);
  assert.match(html, /lucide-radio-tower/);
  // one kind alone keeps today's single Queues heading
  assert.deepEqual(sidebarGroups(places.filter((p) => !p.kind || p.kind === "queue")).map((x) => x.title), ["Queues"]);
  // more than 12: the flagged ones and the first up to 12, then "Show ‹n› more"
  const many: SidebarPlace[] = Array.from({ length: 20 }, (_, i) => ({ name: `q${String(i).padStart(2, "0")}`, href: "/", health: i === 19 ? "critical" : "good" }));
  const [big] = sidebarGroups(many);
  assert.equal(big.shown, SIDEBAR_GROUP_MAX);
  assert.equal(big.rows[0].place.name, "q19");
  assert.match(text(renderToStaticMarkup(createElement(Sidebar, { groups: [], places: many }))), /Show 8 more/);
});

test("a queue and a topic of one name stay apart: each keeps its own verdict, senders and links", () => {
  // the server's labels are unique within a kind only: a queue orders-topic and the topic orders-topic are both "orders-topic"
  const same = queue("orders-topic", { sent: 6, received: 6, deleted: 6, producers: [{ name: "legacy-py", n: 6, lambda: false }], consumers: [{ name: "legacy-worker", n: 6, lambda: false }] });
  const flows = [...SERVED_FLOWS, same];
  assert.deepEqual(kindLabels(flows).filter((f) => f.name === "orders-topic").map((f) => [f.kind, f.queue]), [["topic", "orders-topic (topic)"], ["queue", "orders-topic"]]);
  assert.equal(kindLabels(SERVED_FLOWS), SERVED_FLOWS, "nothing shared, nothing renamed");
  const d = data(flows);
  assert.equal(d.info["orders-topic (topic)"].why, "Failed deliveries");
  assert.equal(d.info["orders-topic"].health === "warning" && d.info["orders-topic"].why === "Failed deliveries", false, "the queue doesn't take the topic's verdict");
  assert.deepEqual(d.sends.filter((e) => e.to === "orders-topic").map((e) => e.from), ["legacy-py"]);
  assert.deepEqual(d.sends.filter((e) => e.to === "orders-topic (topic)").map((e) => e.from), ["checkout-java"]);
  // a queue fed by the topic names it by the topic's label
  assert.deepEqual(d.queues.find((q) => q.name === "orders-from-sns")!.via, [{ topic: "orders-topic (topic)", publishers: ["checkout-java"], perMin: 0.5 }]);
  const list = listOf(render(undefined, d));
  assert.equal((list.match(/<li data-place="topic">/g) ?? []).length, 1);
  assert.match(text(list), /orders-topic \(topic\) topic/);
  assert.match(text(list), /orders-topic legacy-py to legacy-worker/);
});

test("a flagged dead-letter queue is counted in the heading and says why on its row under its source", () => {
  const d = data();
  d.info["orders-from-sns-dlq"] = { ...d.info["orders-from-sns-dlq"], health: "critical", why: "Near retention", figure: "oldest 3.6 days of 4" };
  const html = render(undefined, d);
  const list = listOf(html);
  assert.equal((list.match(/data-reason=""/g) ?? []).length, Number(/data-attention="(\d+)"/.exec(html)![1]));
  assert.match(text(list), /6 of 9 need attention: 4 queues, 1 topic, 1 stream/);
  const sub = list.slice(list.indexOf('data-dlq-of="orders-from-sns"'));
  assert.match(text(sub.slice(0, sub.indexOf("</li>"))), /orders-from-sns-dlq DLQ 5 moved in, 0 handled Near retention : oldest 3\.6 days of 4/);
});

test("the sidebar: a source whose dead-letter queue is flagged comes first, so the DLQ isn't behind Show more", () => {
  const many: SidebarPlace[] = Array.from({ length: 20 }, (_, i) => ({ name: `q${String(i).padStart(2, "0")}`, href: "/", health: "good" }));
  many.push({ name: "q19-dlq", href: "/", health: "critical", dlqOf: "q19" });
  const [g] = sidebarGroups(many);
  assert.deepEqual(g.rows.slice(0, 2).map((r) => r.place.name), ["q19", "q19-dlq"]);
  assert.ok(g.shown >= 2);
});
