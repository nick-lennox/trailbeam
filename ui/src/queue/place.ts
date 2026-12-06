/*
  What the topic and stream pages take (QV-922 design §6–§9, §12.2, §12.4): one TopicPageData or StreamPageData, the
  same shape in both products, beside the queue page's QueuePageData. PlacePage (PlacePage.tsx) switches its sections by
  `kind`. Every figure is from your services' spans: neither product reads SNS or Kinesis yet (decision 8).

  The self-hosted adapters (fromTopicSeries, fromStreamSeries) read GET /api/topics/{topic}/series and
  GET /api/streams/{stream}/series as contract/openapi.yaml has them (QV-924). With a server from before QV-924 they
  take no series and draw the page from the place's flow alone (/api/flows), so a topic or stream always has its page.
*/
import { NOW_MS, streamHealth, topicHealth, type PlaceKind, type StreamFigures, type TopicSubscription, type Verdict } from "./model.ts";
import type { QueuePageData, Tone } from "./types.ts";
import type { Flow } from "./selfhosted.ts";

export type PlaceRange = QueuePageData["range"];
export type PlaceVersion = { service: string; version: string; firstMs: number };
export type PlaceByVersion = { version: string | null; processed: number; p95HandlerMs: number | null; handlerSamples: number };

/** A row of "Why deliveries (records) here didn't finish": a cause on this topic or stream (QV-919), as Issues lists it. */
export type PlaceCause = { id: string; label: string; why: string | null; n: number; lastMs: number; inferred: boolean; href: string };

/* ── topic ─────────────────────────────────────────────────────────── */

export type TopicBucket = {
  t: number;
  published: number;
  /** first receives on subscribed queues of messages that came through the topic */
  arrivedQueues: number;
  /** deliveries straight to functions (one per delivery) */
  firstAttempts: number;
  attempts: number;
  processed: number;
  failed: number;
  /** the 3rd or later attempt, the latest, failed: inferred */
  probablyDropped: number;
  noPublishDeliveries: number;
  p95DeliverMs: number | null;
  p95HandlerMs: number | null;
  byVersion?: PlaceByVersion[];
};
export type TopicSubscriptionRow = TopicSubscription & {
  versions: string[];
  p95HandlerMs: number | null;
  /** a subscribed queue's own verdict, from the Overview's: the row points to that queue's page */
  verdict?: { tone: Tone; why: string } | null;
};
export type TopicPageData = {
  kind: "topic";
  /** the host has no series for this kind (a server before QV-924): the page draws no charts, and says why */
  seriesMissing?: boolean;
  topic: { key: string; name: string; arn: string | null; account: string | null; region: string | null; fifo: boolean };
  range: PlaceRange;
  health: Verdict | null;
  series: TopicBucket[];
  versions: PlaceVersion[];
  publishers: { service: string; published: number; versions: string[]; lastMs: number | null }[];
  subscriptions: TopicSubscriptionRow[];
  /** null: this host doesn't list causes per topic */
  causes: PlaceCause[] | null;
};

/* ── stream ────────────────────────────────────────────────────────── */

export type StreamBucket = {
  t: number;
  /** successful puts */
  put: number;
  putFailed: number;
  attempts: number;
  /** outcomes after which Lambda delivers the record again */
  retries: number;
  processed: number;
  /** records found blocking their shard, at their latest attempt */
  newlyBlocked: number;
  /** Kinesis's arrival time to the record's first attempt */
  p95StreamMs: number | null;
  p95HandlerMs: number | null;
  byVersion?: PlaceByVersion[];
};
export type ShardState = "blocked" | "retrying" | "not_read" | "ok";
export type StreamShard = { shard: string; function: string | null; put: number; processed: number; retries: number; lastMs: number | null; state: ShardState };
export type StreamBlocked = {
  shard: string | null; function: string | null; messageId: string; sequenceNumber: string | null; failedInARow: number | null;
  sinceMs: number; errorType: string | null; laterNotProcessed: number | null;
};
export type StreamPageData = {
  kind: "stream";
  /** the host has no series for this kind (a server before QV-924): the page draws no charts, and says why */
  seriesMissing?: boolean;
  stream: { key: string; name: string; arn: string | null; account: string | null; region: string | null };
  range: PlaceRange;
  health: Verdict | null;
  series: StreamBucket[];
  versions: PlaceVersion[];
  putters: { service: string; put: number; failed: number; versions: string[]; lastMs: number | null }[];
  consumers: { function: string; attempts: number; processed: number; retries: number; versions: string[]; lastMs: number | null; p95HandlerMs: number | null }[];
  shards: StreamShard[];
  blocked: StreamBlocked[];
  putErrors: { code: string; n: number; services: string[]; lastMs: number }[];
  /** entries past the 500th of a PutRecords call: no span, so null unless a host can count them */
  entriesDropped: number | null;
  /** records whose latest attempt left them to be delivered again, not blocking; null when not known */
  willBeRetried: number | null;
  notDeliveredOld: number;
  causes: PlaceCause[] | null;
};

/** The place page's data: a queue's (QV-360), a topic's or a stream's (QV-922 §12.4). */
export type PlacePageData = (QueuePageData & { kind?: "queue" }) | TopicPageData | StreamPageData;

/* ── self-hosted answers (contract/openapi.yaml, QV-924) ───────────── */

type ApiByVersion = { version: string | null; processed: number; p95_handler_ms: number | null; handler_samples: number }[];
type ApiPlaceHead = { found?: boolean; others?: OtherPlace[]; from_ms: number; to_ms: number; step_s: number; versions: { service: string; version: string; first_ms: number }[] };
export type TopicSeriesResponse = ApiPlaceHead & {
  kind: "topic";
  topic: TopicPageData["topic"];
  series: { t_ms: number; published: number; arrived_queues: number; first_attempts: number; attempts: number; processed: number; failed: number; probably_dropped: number; no_publish_deliveries: number; p95_deliver_ms: number | null; p95_handler_ms: number | null; by_version?: ApiByVersion }[];
  publishers: { service: string; published: number; versions: string[]; last_ms: number }[];
  subscriptions: { id: string; kind: "queue" | "function"; name: string; key: string | null; delivered: number; attempts: number; processed: number; failed: number; probably_dropped: number; last_ms: number | null; versions: string[]; p95_handler_ms: number | null;
    /** deliveries that didn't finish, per delivery (QV-924 `687c099`); older servers leave it out */
    unfinished?: number }[];
  failed_now: boolean;
};
export type StreamSeriesResponse = ApiPlaceHead & {
  kind: "stream";
  stream: StreamPageData["stream"];
  entries_dropped: number | null;
  series: { t_ms: number; put: number; put_failed: number; attempts: number; retries: number; processed: number; newly_blocked: number; p95_stream_ms: number | null; p95_handler_ms: number | null; by_version?: ApiByVersion }[];
  putters: { service: string; put: number; failed: number; versions: string[]; last_ms: number }[];
  consumers: { function: string; attempts: number; processed: number; retries: number; versions: string[]; last_ms: number; p95_handler_ms: number | null }[];
  shards: { shard: string; function: string | null; put: number; processed: number; retries: number; last_ms: number; state: ShardState }[];
  blocked: { shard: string | null; function: string | null; message_id: string; sequence_number: string | null; failed_in_a_row: number | null; since_ms: number; error_type: string | null; later_not_processed: number | null }[];
  put_errors: { code: string; n: number; services: string[]; last_ms: number }[];
  not_delivered_old: number;
};

const byVersionOf = (v?: ApiByVersion) => v && { byVersion: v.map((x) => ({ version: x.version, processed: x.processed, p95HandlerMs: x.p95_handler_ms, handlerSamples: x.handler_samples })) };
const versionsOf = (v: ApiPlaceHead["versions"]) => v.map((x) => ({ service: x.service, version: x.version, firstMs: x.first_ms }));
const sum = <T>(xs: T[], f: (x: T) => number) => xs.reduce((n, x) => n + f(x), 0);
/** The buckets that end in the last 5 minutes of the range ("now" for a verdict, as the Overview's). */
const recent = <T extends { t: number }>(xs: T[], toMs: number) => xs.filter((b) => b.t >= toMs - NOW_MS);

/** A range for a page drawn from its flow alone: the flow's window, one step. */
/** A place the server names in `others`: another kind's place of the asked name (QV-924). */
export type OtherPlace = { kind: PlaceKind; key: string; name: string };

/**
 * The key a place's page asks the server for, from the name and `at` (<account>:<region>) in its URL (QV-922 §6).
 * Asking by key finds a topic whose subscribers are all queues, which has no events under its name. A stream's key is
 * its name; a topic's or queue's needs `at`. Null: ask by name.
 */
export function placeKeyOf(kind: PlaceKind, name: string, at: string | null | undefined): string | null {
  if (kind === "stream") return `kinesis://stream/${name}`;
  if (!at) return null;
  const [account, region = ""] = at.split(":");
  return kind === "topic" ? `sns://topic/${account}/${region}/${name}` : `${account}/${region}/${name}`;
}

/** `at` (<account>:<region>) for a key the server sent, so a link to it opens that one place; null when the key names neither. */
export function atOfKey(kind: PlaceKind, key: string): string | null {
  let account: string | undefined, region: string | undefined;
  if (kind === "topic") [, account, region] = /^sns:\/\/topic\/([^/]*)\/([^/]*)\//.exec(key) ?? [];
  else if (kind === "queue") {
    const own = /^(\d{12})\/([^/]*)\//.exec(key);
    const url = /^https?:\/\/sqs\.([^./]+)\.[^/]+\/(\d{12})\//.exec(key);
    [account, region] = own ? [own[1], own[2]] : url ? [url[2], url[1]] : [];
  }
  return account ? `${account}:${region ?? ""}` : null;
}

/**
 * Where an old link goes (QV-922 §6, the rule agreed with QV-924): to the one place of another kind with the asked
 * name, when the server found none of the asked kind. With none, or more than one, the page stays and lists them.
 */
export function redirectOf(r: { found?: boolean; others?: OtherPlace[] }): OtherPlace | null {
  return r.found === false && r.others?.length === 1 ? r.others[0] : null;
}

export type PlaceWindow = { fromMs: number; toMs: number; stepS: number; endsNow: boolean };

/**
 * The topic page's data from self-hosted answers: its series (null from a server before QV-924, then the flow alone
 * draws it), its flow from /api/flows, and its causes. `verdicts` are the subscribed queues' own, by queue name.
 */
export function fromTopicSeries(o: {
  series: TopicSeriesResponse | null; flow: Flow | null; name: string; window: PlaceWindow; causes?: PlaceCause[] | null;
  verdicts?: Record<string, { tone: Tone; why: string } | null>;
}): TopicPageData {
  const s = o.series;
  const f = o.flow;
  const series: TopicBucket[] = (s?.series ?? []).map((b) => ({
    t: b.t_ms, published: b.published, arrivedQueues: b.arrived_queues, firstAttempts: b.first_attempts, attempts: b.attempts, processed: b.processed,
    failed: b.failed, probablyDropped: b.probably_dropped, noPublishDeliveries: b.no_publish_deliveries, p95DeliverMs: b.p95_deliver_ms, p95HandlerMs: b.p95_handler_ms,
    ...byVersionOf(b.by_version),
  }));
  const subscriptions: TopicSubscriptionRow[] = s
    ? s.subscriptions.map((x) => ({ id: x.id, kind: x.kind, name: x.name, key: x.key, delivered: x.delivered, attempts: x.attempts, processed: x.processed, failed: x.failed, probablyDropped: x.probably_dropped, lastMs: x.last_ms, versions: x.versions, p95HandlerMs: x.p95_handler_ms, ...(x.unfinished == null ? {} : { unfinished: x.unfinished }) }))
    : (f?.topic?.subscriptions ?? []).map((x) => ({ ...x, versions: [], p95HandlerMs: null }));
  for (const x of subscriptions) if (x.kind === "queue" && o.verdicts && x.name in o.verdicts) x.verdict = o.verdicts[x.name];
  const published = s ? sum(s.series, (b) => b.published) : f?.topic?.published ?? 0;
  // the Overview's verdict when the flow has one, so the two pages agree; else the series' own figures
  const health = f?.topic ? topicHealth(f.topic) : topicHealth({ published, subscriptions, failedNow: s?.failed_now ?? false });
  const arn = s?.topic.arn ?? null;
  return {
    kind: "topic",
    ...(s ? {} : { seriesMissing: true }),
    topic: s?.topic ?? { key: f?.key ?? o.name, name: f?.name ?? o.name, arn, account: f?.account ?? null, region: f?.region ?? null, fifo: (f?.name ?? o.name).endsWith(".fifo") },
    range: s ? { fromMs: s.from_ms, toMs: s.to_ms, stepS: s.step_s, endsNow: o.window.endsNow } : o.window,
    health,
    series,
    versions: s ? versionsOf(s.versions) : [],
    publishers: s ? s.publishers.map((p) => ({ service: p.service, published: p.published, versions: p.versions, lastMs: p.last_ms }))
      : (f?.topic?.publishers ?? []).map((p) => ({ service: p.name, published: p.n, versions: [], lastMs: null })),
    subscriptions,
    causes: o.causes ?? null,
  };
}

/** The stream page's data from self-hosted answers, as fromTopicSeries. */
export function fromStreamSeries(o: { series: StreamSeriesResponse | null; flow: Flow | null; name: string; window: PlaceWindow; causes?: PlaceCause[] | null }): StreamPageData {
  const s = o.series;
  const f = o.flow;
  const series: StreamBucket[] = (s?.series ?? []).map((b) => ({
    t: b.t_ms, put: b.put, putFailed: b.put_failed, attempts: b.attempts, retries: b.retries, processed: b.processed, newlyBlocked: b.newly_blocked,
    p95StreamMs: b.p95_stream_ms, p95HandlerMs: b.p95_handler_ms, ...byVersionOf(b.by_version),
  }));
  const shards: StreamShard[] = (s?.shards ?? []).map((x) => ({ shard: x.shard, function: x.function, put: x.put, processed: x.processed, retries: x.retries, lastMs: x.last_ms, state: x.state }));
  const blocked: StreamBlocked[] = (s?.blocked ?? []).map((b) => ({
    shard: b.shard, function: b.function, messageId: b.message_id, sequenceNumber: b.sequence_number, failedInARow: b.failed_in_a_row,
    sinceMs: b.since_ms, errorType: b.error_type, laterNotProcessed: b.later_not_processed,
  }));
  const putErrors = s ? s.put_errors.map((e) => ({ code: e.code, n: e.n, services: e.services, lastMs: e.last_ms }))
    : (f?.stream?.putErrors ?? []).map((e) => ({ code: e.code, n: e.n, services: [], lastMs: e.lastMs }));
  const toMs = s?.to_ms ?? o.window.toMs;
  const now = recent(series, toMs);
  // the Overview's figures when the flow has them, so the two pages agree; else the series' own
  const figures: StreamFigures = f?.stream ?? {
    put: sum(series, (b) => b.put), putFailed: sum(series, (b) => b.putFailed), putFailedNow: sum(now, (b) => b.putFailed), putOkNow: sum(now, (b) => b.put),
    putErrors: putErrors.map((e) => ({ code: e.code, n: e.n, lastMs: e.lastMs })), attempts: sum(series, (b) => b.attempts), retries: sum(series, (b) => b.retries),
        // the series counts no records that will be retried (a retrying shard may hold several): without the flow, none is claimed
    processed: sum(series, (b) => b.processed), willBeRetried: 0, blocking: blocked.length,
    notDeliveredOld: s?.not_delivered_old ?? 0, shardsSeen: new Set(shards.map((x) => x.shard)).size,
  };
  return {
    kind: "stream",
    ...(s ? {} : { seriesMissing: true }),
    stream: s?.stream ?? { key: f?.key ?? o.name, name: f?.name ?? o.name, arn: null, account: f?.account ?? null, region: f?.region ?? null },
    range: s ? { fromMs: s.from_ms, toMs: s.to_ms, stepS: s.step_s, endsNow: o.window.endsNow } : o.window,
    health: streamHealth(figures),
    series,
    versions: s ? versionsOf(s.versions) : [],
    putters: s ? s.putters.map((p) => ({ service: p.service, put: p.put, failed: p.failed, versions: p.versions, lastMs: p.last_ms }))
      : (f?.producers ?? []).map((p) => ({ service: p.name, put: p.n, failed: 0, versions: [], lastMs: null })),
    consumers: s ? s.consumers.map((c) => ({ function: c.function, attempts: c.attempts, processed: c.processed, retries: c.retries, versions: c.versions, lastMs: c.last_ms, p95HandlerMs: c.p95_handler_ms }))
      : (f?.consumers ?? []).map((c) => ({ function: c.name, attempts: c.n, processed: 0, retries: 0, versions: [], lastMs: null, p95HandlerMs: null })),
    shards,
    blocked,
    putErrors,
    entriesDropped: s?.entries_dropped ?? null,
    willBeRetried: f?.stream?.willBeRetried ?? (s ? figures.willBeRetried : null),
    notDeliveredOld: f?.stream?.notDeliveredOld ?? s?.not_delivered_old ?? 0,
    causes: o.causes ?? null,
  };
}

/** The SNS console's page for a topic (QV-922 §6): by its ARN, or the region's topic list when only the region is known. */
export function snsConsoleUrl(t: { name: string; arn: string | null; account: string | null; region: string | null }): string | null {
  const region = t.region ?? (t.arn ? t.arn.split(":")[3] : null);
  if (!region) return null;
  const arn = t.arn ?? (t.account ? `arn:aws:sns:${region}:${t.account}:${t.name}` : null);
  return `https://console.aws.amazon.com/sns/v3/home?region=${region}#/${arn ? `topic/${encodeURIComponent(arn)}` : "topics"}`;
}

/** The Kinesis console's Monitoring tab for a stream (QV-922 §6): where iterator age and throttling per shard live. */
export function kinesisConsoleUrl(s: { name: string; arn: string | null; region: string | null }): string | null {
  const region = s.region ?? (s.arn ? s.arn.split(":")[3] : null);
  return region ? `https://console.aws.amazon.com/kinesis/home?region=${region}#/streams/details/${encodeURIComponent(s.name)}/monitoring` : null;
}
