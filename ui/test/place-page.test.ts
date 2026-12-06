/*
  QV-925 part 2 (QV-922 design §6–§11): the place page switches by kind. On the QV-918 span mix (places-fixture.ts: the
  QV-924 server's own answers), orders-topic and clicks-stream get their own pages in their own
  words, with none of the queue's (visibility timeout, maxReceiveCount, "Standard queue", the SQS console); the
  blind-spot block's wording is the design's; the Overview's map draws fan-out; and a message's breadcrumb names the
  topic or stream it came through, linking to its page. Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { MessagePage, PlacePage, type PlaceHrefs, type PlacePageProps } from "../src/design/index.ts";
import { atOfKey, fromStreamSeries, fromTopicSeries, kinesisConsoleUrl, placeKeyOf, redirectOf, snsConsoleUrl } from "../src/queue/place.ts";
import { selfHostedFlowsData } from "../src/overview/flows-data.ts";
import { OverviewFlows, type OverviewFlowsHrefs } from "../src/now/OverviewFlows.tsx";
import type { MessageHrefs } from "../src/message/types.ts";
import type { Timeline } from "../src/timeline/types.ts";
import { CAUSES, FLOWS, NOW, NOW_VIEWS, QUEUE_SERIES_ORDERS_TOPIC, STREAM_BLOCKED, STREAM_KEY, STREAM_SERIES, TOPIC_KEY, TOPIC_SERIES } from "./places-fixture.ts";

const flow = (name: string) => FLOWS.find((f) => f.name === name)!;
const WINDOW = { fromMs: NOW - 3_600_000, toMs: NOW, stepS: 300, endsNow: true };
const CAUSE_ROWS = [{ id: "c1", label: "TimeoutError in notify-fn-go", why: "Lambda may retry it", n: 4, lastMs: NOW - 120_000, inferred: false, href: "/issues/c1" }];
const topicData = (o: Partial<Parameters<typeof fromTopicSeries>[0]> = {}) => fromTopicSeries({ series: TOPIC_SERIES, flow: flow("orders-topic"), name: "orders-topic", window: WINDOW, causes: CAUSE_ROWS, ...o });
const streamData = (o: Partial<Parameters<typeof fromStreamSeries>[0]> = {}) => fromStreamSeries({ series: STREAM_SERIES, flow: flow("clicks-stream"), name: "clicks-stream", window: WINDOW, causes: [], ...o });

const placeHref: PlaceHrefs = {
  overview: "/overview", queue: (n) => `/queue?name=${n}`, events: (q) => `/events?q=${encodeURIComponent(q)}`, issues: (p) => `/issues?queue=${p}`,
  message: (id) => `/message?id=${encodeURIComponent(id)}`, messages: ({ place, view }) => (view === "published" || view === "put" ? `/?queue=${place}` : null), range: (r) => `/x?range=${r}`,
};
const page = (p: Partial<PlacePageProps> & Pick<PlacePageProps, "kind" | "name">) =>
  renderToStaticMarkup(h(PlacePage, { data: null, placeHref, sel: null, onSelect: () => {}, split: false, onSplit: () => {}, ...p }));
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/&amp;/g, "&").replace(/\s+/g, " ");

/* the queue's words (QV-922 §2): none may be on a topic's or stream's page */
const SQS_WORDS = /Visibility timeout|visibility timeout|maxReceiveCount|Standard queue|FIFO queue|\bin queue\b|\bdeleted\b|SQS console|Sends per minute|Stuck/;

test("orders-topic has its own page: its verdict from notify-fn-go's 4 failed deliveries, its subscriptions, and no SQS words", () => {
  const html = page({ kind: "topic", name: "orders-topic", data: topicData() });
  const t = text(html);
  // the header: breadcrumb with the kind's tag, the verdict and its basis, the topic's type, the SNS console by ARN
  assert.match(t, /Overview \/ orders-topic topic/);
  assert.match(t, /Failed deliveries from your services’ spans only/);
  assert.doesNotMatch(t, /Healthy/);
  assert.match(t, /Standard topic/);
  assert.ok(html.includes(`href="https://console.aws.amazon.com/sns/v3/home?region=us-east-1#/topic/${encodeURIComponent("arn:aws:sns:us-east-1:111122223333:orders-topic")}"`));
  // the Now row and the charts in the topic's words
  for (const w of ["Published per minute", "Delivered per minute", "Failed attempts 4", "Probably dropped 0", "p95 publish to delivery", "Published and delivered per minute", "Deliveries to functions per minute", "failed attempt (seen)", "probably dropped (inferred)"]) assert.ok(t.includes(w), w);
  assert.match(t, /Lines above Published mean fan-out, not extra messages\./);
  // subscriptions: the queue points to its own page, the function has its own figures, worst first
  const subs = html.slice(html.indexOf('id="subscriptions"'));
  assert.ok(subs.indexOf('data-subscription="function"') < subs.indexOf('data-subscription="queue"'), "the failing function is listed first");
  assert.match(subs, /href="\/queue\?name=orders-from-sns"/);
  assert.match(text(subs), /notify-fn-go function 30 26 4 0 980 ms 1\.2\.0/);
  assert.match(text(subs), /Subscriptions Trailbeam sees only when a subscriber reports a delivery\./);
  // the publishers and why deliveries didn't finish
  assert.match(t, /checkout-java 0\.5 none/);
  assert.match(t, /Why deliveries here didn’t finish All in Issues TimeoutError in notify-fn-go Lambda may retry it 4 , last at/);
  assert.doesNotMatch(t, SQS_WORDS);
});

test("clicks-stream has its own page: puts failing, its failed puts by error code, its shards, and no SQS words", () => {
  const html = page({ kind: "stream", name: "clicks-stream", data: streamData() });
  const t = text(html);
  assert.match(t, /Overview \/ clicks-stream stream/);
  assert.match(t, /Puts failing from your services’ spans only/);
  assert.ok(html.includes('href="https://console.aws.amazon.com/kinesis/home?region=us-east-1#/streams/details/clicks-stream/monitoring"'));
  for (const w of ["Put per minute", "Put failed 3", "Processed per minute", "Will be retried 0", "Blocking a shard 0", "p95 on the stream", "Put and processed per minute", "Attempts and retries per minute", "p95 time on the stream (s)", "failed put (seen)"]) assert.ok(t.includes(w), w);
  assert.match(t, /Failed puts 3 in the range/);
  assert.match(t, /ProvisionedThroughputExceededException 3 clicks-go/);
  assert.match(html, /href="\/events\?q=kind%3Akinesis\.put_record%20result%3Afailed%20stream%3Aclicks-stream"/);
  assert.match(t, /shardId-000000000000 stream-fn-java 37 37 8 ok/);
  assert.match(t, /Putters .* clicks-go 0\.6 3 0\.9\.0/);
  assert.match(t, /Consumers .* stream-fn-java 45 37 8 980 ms 3\.1\.0/);
  assert.match(t, /Every record Trailbeam saw was processed\./);
  assert.doesNotMatch(html, /id="blocked"/, "no Blocked shards block while nothing blocks");
  assert.doesNotMatch(t, SQS_WORDS);
});

test("a record blocking its shard: the block names the shard, the record at the checkpoint and the records waiting behind it", () => {
  const html = page({ kind: "stream", name: "clicks-stream", data: streamData({ series: STREAM_BLOCKED, flow: null }) });
  const t = text(html);
  assert.match(t, /Shard blocked/);
  const block = text(html.slice(html.indexOf('id="blocked"'), html.indexOf('id="shards"')));
  assert.match(block, /shardId-000000000002 stream-fn-java failed 3 in a row since \d\d:\d\d UTC/);
  assert.match(block, /At record …5841 \( KeyError \), open the record \. 4 later records not processed recorded puts only/);
  assert.match(block, /Lambda retries this record until it succeeds, its retries run out or it expires\./);
  assert.match(html, /href="\/message\?id=~kinesis~clicks-stream~49655841"/);
  // blocked shards sort first, and the chart marks the step it began blocking
  const shards = html.slice(html.indexOf('id="shards"'));
  assert.ok(shards.indexOf('data-shard="blocked"') < shards.indexOf('data-shard="ok"'));
  assert.match(t, /began blocking its shard/);
});

test("the blind-spot block: the design's words, the open-source or hosted first sentence, folded at 390 px", () => {
  const oss = text(page({ kind: "topic", name: "orders-topic", data: topicData() }));
  assert.match(oss, /Trailbeam makes no AWS calls\. It records what your services report, so on this topic it can’t see:/);
  for (const w of ["which subscriptions the topic has.", "messages a subscription’s filter policy kept out.", "publishes SNS refused.", "whether a delivery marked ‘probably dropped’", "NumberOfNotificationsFailed"]) assert.ok(oss.includes(w), w);
  assert.match(oss, /The SNS console’s topic page lists its subscriptions, and CloudWatch has its delivery metrics\. Open in the SNS console/);
  const hosted = text(page({ kind: "stream", name: "clicks-stream", data: streamData(), hosted: true }));
  assert.match(hosted, /Trailbeam doesn’t read SNS or Kinesis for your account yet\. It records what your services report, so on this stream it can’t see:/);
  for (const w of ["IteratorAge", "the stream’s shards, splits and merges", "ParallelizationFactor", "records that expired before any function read them", "records put or read by services without Trailbeam."]) assert.ok(hosted.includes(w), w);
  // at phone width the list is folded behind its count, and every item is still there
  const html = page({ kind: "stream", name: "clicks-stream", data: streamData() });
  assert.match(html, /Show what(’|&#x27;|&rsquo;)s missing \(5\)/);
  assert.match(html, /data-blind-list="" class="hidden sm:block"/);
});

test("every state keeps the design system's rules: no native title, no arrows, no dot fragments, no tracked capitals", () => {
  const pages = [
    page({ kind: "topic", name: "orders-topic", data: topicData() }), page({ kind: "topic", name: "orders-topic" }),
    page({ kind: "topic", name: "orders-topic", data: topicData(), sel: [NOW - 30 * 60_000, NOW - 20 * 60_000], split: true }),
    page({ kind: "stream", name: "clicks-stream", data: streamData({ series: STREAM_BLOCKED }) }), page({ kind: "stream", name: "clicks-stream", error: "boom", onRetry: () => {} }),
    page({ kind: "stream", name: "clicks-stream", data: streamData({ series: null }) }),
  ];
  for (const html of pages) {
    assert.doesNotMatch(html, / title="|<title>/, "hover notes are the Tooltip, never title");
    assert.doesNotMatch(html, /[→←↗↑×]/, "no arrows on links or notes");
    assert.doesNotMatch(html, /uppercase|tracking-/);
    assert.doesNotMatch(html, / · |—/, "no a · b fragments, no em dashes");
    assert.match(html, /font-serif text-title-sm/);
    assert.doesNotMatch(text(html), SQS_WORDS);
  }
  // the selected minutes keep only the links this host has
  assert.match(text(pages[2]), /Messages from .* Published \d+/);
});

test("on a server before QV-924 the page draws from the flow alone, and says why it has no charts", () => {
  const d = topicData({ series: null });
  assert.equal(d.seriesMissing, true);
  assert.deepEqual(d.subscriptions.map((s) => [s.name, s.failed]), [["orders-from-sns", 0], ["notify-fn-go", 4]]);
  const t = text(page({ kind: "topic", name: "orders-topic", data: d }));
  assert.match(t, /This server has no charts for topics yet\./);
  assert.match(t, /Failed deliveries/);
  // a topic no span named, with no flow either, is the host's unknown state: the adapter still names it
  assert.equal(fromStreamSeries({ series: null, flow: null, name: "x", window: WINDOW }).health, null);
});

test("PlacePage passes a queue to the queue page unchanged", () => {
  const html = renderToStaticMarkup(h(PlacePage, { kind: "queue", name: "orders", data: null, href: { queues: "/overview", queue: (n) => `/queue?name=${n}`, messages: () => null, stuck: () => "/issues", range: () => "/" }, sel: null, onSelect: () => {}, split: false, onSplit: () => {} }));
  assert.match(text(html), /Overview \/ orders/);
  assert.match(text(html), /Sends and handled per minute/);
});

test("console links: by ARN, by account and region, the region's list, and none without a region", () => {
  assert.equal(snsConsoleUrl({ name: "t", arn: null, account: "1", region: "eu-west-1" }), `https://console.aws.amazon.com/sns/v3/home?region=eu-west-1#/topic/${encodeURIComponent("arn:aws:sns:eu-west-1:1:t")}`);
  assert.equal(snsConsoleUrl({ name: "t", arn: null, account: null, region: "eu-west-1" }), "https://console.aws.amazon.com/sns/v3/home?region=eu-west-1#/topics");
  assert.equal(snsConsoleUrl({ name: "t", arn: null, account: "1", region: null }), null);
  assert.equal(kinesisConsoleUrl({ name: "s", arn: "arn:aws:kinesis:ap-south-1:1:stream/s", region: null }), "https://console.aws.amazon.com/kinesis/home?region=ap-south-1#/streams/details/s/monitoring");
});

/* ── finding the place: by key, and where an old link goes (§6) ───────── */

test("a page asks by key: a topic's from its account and region, a stream's always, else by name", () => {
  // a topic whose subscribers are all queues has no events under its name: by name the server finds nothing, by key it does
  assert.equal(placeKeyOf("topic", "orders-topic", "111122223333:us-east-1"), TOPIC_KEY);
  assert.equal(placeKeyOf("stream", "clicks-stream", null), STREAM_KEY);
  assert.equal(placeKeyOf("queue", "orders", "111122223333:us-east-1"), "111122223333/us-east-1/orders");
  assert.equal(placeKeyOf("topic", "orders-topic", null), null, "no account: the page finds the key among the flows");
  // `at` back from the keys the server sends in `others`
  assert.equal(atOfKey("topic", TOPIC_KEY), "111122223333:us-east-1");
  assert.equal(atOfKey("queue", "111122223333/us-east-1/orders"), "111122223333:us-east-1");
  assert.equal(atOfKey("queue", "https://sqs.eu-west-1.amazonaws.com/444455556666/orders"), "444455556666:eu-west-1");
  assert.equal(atOfKey("queue", "orders"), null);
  assert.equal(atOfKey("stream", STREAM_KEY), null);
  // the Overview's flows give the topic's key: the server's flow for orders-topic has its account and region
  const t = FLOWS.find((f) => f.kind === "topic")!;
  assert.equal(placeKeyOf("topic", t.name, `${t.account}:${t.region}`), t.key);
});

test("an old link goes on only when no place of its kind has the name and exactly one other place does", () => {
  // the server's own answer to /api/queues/orders-topic/series
  assert.deepEqual(redirectOf(QUEUE_SERIES_ORDERS_TOPIC), { kind: "topic", key: TOPIC_KEY, name: "orders-topic" });
  const topic = { kind: "topic" as const, key: TOPIC_KEY, name: "x" };
  const stream = { kind: "stream" as const, key: "kinesis://stream/x", name: "x" };
  const other = { kind: "topic" as const, key: "sns://topic/444455556666/eu-west-1/x", name: "x" };
  assert.equal(redirectOf({ found: false, others: [topic, stream] }), null, "a topic and a stream both called x: no guess");
  assert.equal(redirectOf({ found: false, others: [topic, other] }), null, "two topics called x in two accounts: no guess");
  assert.equal(redirectOf({ found: true, others: [topic] }), null, "the queue exists: stay, and say there is also a topic");
  assert.equal(redirectOf({ found: false, others: [] }), null);
  assert.equal(redirectOf({ others: [topic] }), null, "a server before QV-924 sends no found");
});

/* ── the Overview's map: fan-out (§11) ─────────────────────────────────── */

const W = { fromMs: NOW - 3_600_000, toMs: NOW, minutes: 60 };
const overview = (flowName: string) => renderToStaticMarkup(h(OverviewFlows, {
  data: selfHostedFlowsData({ range: "1h", window: W, flows: FLOWS, causes: CAUSES, now: NOW_VIEWS, causeHref: (id) => `/issues/${id}` }), flow: flowName,
  copy: { noHealth: (n: number) => `${n} places`, spansOnly: "", noFigures: () => "No AWS read." },
  hrefs: {
    range: (id) => `/overview?range=${id}`, queue: ({ name }) => `/queue?name=${name}`, place: ({ kind, name }) => `/${kind}?name=${name}`, issues: (q) => `/issues?queue=${q}`,
    cause: (c) => c.href ?? "/issues", events: (q) => `/events?q=${q}`, deadLettered: () => "/issues", message: (id) => `/message?id=${id}`,
  } satisfies OverviewFlowsHrefs,
}));

test("the map with orders-topic selected: each subscription a node, the failing one marked, and one column at 390 px", () => {
  const html = overview("orders-topic");
  const wide = html.slice(html.indexOf('aria-label="Topic orders-topic"'));
  assert.match(text(wide), /Subscription, queue orders-from-sns/);
  assert.match(text(wide), /Subscription, function notify-fn-go .*?4 failed/);
  assert.equal((wide.match(/data-sub-failed=""/g) ?? []).length, 1, "only the failing subscription is marked");
  assert.match(wide, /hidden sm:block/, "the wide map is for wider screens");
  // at phone width: publishers, the topic, its subscriptions, top to bottom, no wires
  const column = html.slice(html.indexOf('data-map="column"'), html.indexOf('aria-label="Topic orders-topic"'));
  assert.match(column, /sm:hidden/);
  assert.match(text(column), /Publishers checkout-java 0\.5\/min orders-topic topic Published 0\.5\/min .* Subscriptions orders-from-sns queue .* notify-fn-go function 4 failed/);
  assert.doesNotMatch(column, /<svg[^>]*class="[^"]*wires/);
  assert.doesNotMatch(text(html.slice(html.indexOf('data-map="column"'))), /Visibility timeout|maxReceiveCount/);
});

test("the map with clicks-stream selected: its function is a node, and the queue map's SQS figures are not on it", () => {
  const html = overview("clicks-stream");
  const wide = html.slice(html.indexOf('aria-label="Stream clicks-stream"'));
  assert.match(text(wide), /Putter clicks-go/);
  assert.match(text(wide), /Function stream-fn-java/);
  assert.match(text(html), /Putters clicks-go 0\.6\/min/);
  assert.doesNotMatch(text(wide.slice(0, wide.indexOf("Stream page"))), /Visibility timeout|maxReceiveCount|Retention/);
});

/* ── the message breadcrumb (§10, QV-918 rank 9) ───────────────────────── */

const timelines = (f: string) => (JSON.parse(readFileSync(new URL(`./fixtures/${f}`, import.meta.url), "utf8")) as { timelines: Timeline[] }).timelines;
const mhref: MessageHrefs = { messages: "/", queue: (n) => `/?queue=${n}`, place: (k, n) => `/${k}?name=${encodeURIComponent(n)}`, tab: () => "/m" };

test("a message's breadcrumb names the topic or stream it came through, and links to its page", () => {
  const sns = timelines("sns-lambda-timelines.json")[0];
  const a = renderToStaticMarkup(h(MessagePage, { t: sns, href: mhref, tab: "timeline" }));
  const crumbA = a.slice(a.indexOf('aria-label="Breadcrumb"'), a.indexOf("</nav>"));
  assert.match(crumbA, /data-crumb-place="topic"/);
  assert.ok(crumbA.includes(`href="/topic?name=${encodeURIComponent(sns.current_queue)}"`), crumbA);
  assert.match(text(crumbA), new RegExp(`Messages ${sns.current_queue} topic`));

  const kin = timelines("kinesis-lambda-timelines.json")[0];
  const b = renderToStaticMarkup(h(MessagePage, { t: kin, href: mhref, tab: "timeline" }));
  const crumbB = b.slice(b.indexOf('aria-label="Breadcrumb"'), b.indexOf("</nav>"));
  assert.match(crumbB, /data-crumb-place="stream"/);
  assert.ok(crumbB.includes(`href="/stream?name=${encodeURIComponent(kin.source_queue)}"`), crumbB);
  assert.doesNotMatch(crumbB, /truncate/, "the stream's name wraps, never cut");

  // without the host's place link, the name is still named, not a link
  const c = renderToStaticMarkup(h(MessagePage, { t: sns, href: { ...mhref, place: undefined }, tab: "timeline" }));
  const crumbC = c.slice(c.indexOf('aria-label="Breadcrumb"'), c.indexOf("</nav>"));
  assert.match(text(crumbC), new RegExp(`Messages ${sns.current_queue} topic`));
  assert.doesNotMatch(crumbC, /href="\/topic/);
});

test("the topic page counts unfinished deliveries by the series' own figure when the server sends one", () => {
  // QV-934's probe: a delivery whose first attempt fell before the range fails in it; the estimate would say 0
  const sub = { ...TOPIC_SERIES.subscriptions.find((x) => x.kind === "function")!, delivered: 0, attempts: 1, processed: 0, failed: 1, probably_dropped: 0 };
  const withFigure = { ...TOPIC_SERIES, subscriptions: [{ ...sub, unfinished: 1 }] };
  const fig = topicData({ series: withFigure, causes: [] });
  assert.equal(fig.subscriptions[0].unfinished, 1);
  assert.match(text(page({ kind: "topic", name: "orders-topic", data: fig })), /1 delivery on this topic that didn’t finish isn’t grouped into a cause yet\./);
  // an older series without the field: the field stays out, and the estimate applies
  const est = topicData({ series: { ...TOPIC_SERIES, subscriptions: [sub] }, causes: [] });
  assert.ok(!("unfinished" in est.subscriptions[0]));
  assert.match(text(page({ kind: "topic", name: "orders-topic", data: est })), /Every delivery Trailbeam saw finished\./);
});
