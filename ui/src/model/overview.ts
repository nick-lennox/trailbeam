import { RABBITMQ, systemOfQueueUrl } from "../systems.ts";
import type { Flow } from "../queue/selfhosted.ts";
import { FAILING_NOW, kindOfKey, spanHealth, streamHealth, topicHealth, unfinishedDeliveries, type PlaceKind, type Verdict } from "../queue/model.ts";
import { dlqChange, health as healthWhy, type QueueLive, type Tone } from "./queue-live.ts";
import type { Cause } from "./causes.ts";
import type { Ev } from "./events.ts";

/** A queue as the Overview draws it (the hosted sample topology's Queue). */
export type Queue = {
  name: string;
  type: "Standard" | "FIFO";
  consumer: string;
  sentPerMin: number;
  p95WaitMs: number;
  stuck: number;
  dlq: number;
  health: "good" | "warning" | "critical";
  spark: number[];
  /** a RabbitMQ queue's (QV-308), from its flow's URL; an SQS queue leaves it out */
  system?: "rabbitmq";
  /* QV-922: recorded data fills these; the sample leaves them out, and every place in it is a queue */
  /** queue, topic or stream */
  kind?: PlaceKind;
  /** what comes in per minute: a queue's sends and arrivals through a topic, a topic's publishes, a stream's successful puts */
  inPerMin?: number;
  /** a topic's or stream's unfinished: failed and probably dropped deliveries to functions, or records that will be retried or block a shard. A queue's is the sum of its causes. */
  unfinished?: number;
  /** the label of the queue this is the dead-letter queue of: the Overview lists it under that queue */
  dlqOf?: string;
  /** the other sources this dead-letter queue serves, by label */
  dlqAlsoOf?: string[];
  /** a queue fed by topics: each topic's label (null: arrived from SNS by a topic not known, raw delivery without a publish ID), its publishers and its arrivals per minute */
  via?: { topic: string | null; publishers: string[]; perMin?: number }[];
  /** a topic's subscriptions that reported a delivery, by name */
  subscriptions?: string[];
  /** a topic's subscriptions with their figures, for the flow map's fan-out (QV-922 §11) */
  subs?: { name: string; kind: "queue" | "function"; delivered: number; attempts: number; processed: number; failed: number; probablyDropped: number; unfinished: number }[];
  /** a stream's records blocking their shard, and those that will be retried: the map's wires to its functions (QV-922 §11) */
  blocking?: number;
  willBeRetried?: number;
  /** a queue's deletes in the range: a dead-letter queue's row says how many were handled. Left out when a Lambda reads it and nothing was deleted: its successes aren't counted */
  handled?: number;
};
/** Sends from a producer to a queue, or receives from a queue by a consumer, per minute. */
export type Edge = { from: string; to: string; perMin: number };

/** The 95th percentile of xs, nearest rank; 0 with none. The dashboards' measure too. */
export function p95Of(xs: number[]): number {
  if (!xs.length) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.ceil(0.95 * s.length) - 1)];
}

/** What "In ‹queue› now" reads of a queue's messages (the hosted app's InQueueView, which has more). */
export type InQueueLike = {
  held: { receiveCount: number; state: "visible" | "in_flight"; leftS: number; sentMs: number }[];
  notSeenOnDlq: { timedOutMs: number }[];
  seenOnDlq: number;
};
/** What a host read about one queue, by flow key: its AWS triggers (T), its figures, and its messages now (V). */
export type QueueData<T = unknown, V extends InQueueLike = InQueueLike> = { aws: { triggers: T[] | null }; live: QueueLive; inQueue: V | null };

/*
  What the Overview draws for recorded data. It has the same shapes as the sample topology, built from the
  spans the services reported (GET /api/flows, or the hosted app's flows.ts: the same Flow). What spans can't say (queue depth, queue
  settings, why a message did not finish) is left out, and the page writes
  "No data" in its place.

  Each consumer's processing figures come from the range's events (eventsOfTimeline), the same
  events the dashboards chart "Handling time, p95" and "Handling errors" from: its deletes
  and processing errors. A consumer with neither in the range has none, and the page says "No data".
*/
export type OverviewData<T = unknown, V extends InQueueLike = InQueueLike> = {
  workspace: string;
  range: string;
  queues: Queue[];
  sends: Edge[];
  receives: Edge[];
  /* runtime: the key of the icon drawn for it (Lambda, ECS, ...), or ""; runsOn: what its spans' resource says it runs on */
  consumers: { name: string; runtime: string; queue: string; runsOn?: string }[];
  /* queue label to consumer name to its processing figures in the range (consumerFigures) */
  consumerStats: Record<string, Record<string, ConsumerFigures>>;
  /* true when the range had more messages than were read for consumerStats: they are of the most recently active ones */
  consumerStatsCapped: boolean;
  /* per producer, what it runs on, when its spans say: "Lambda" when its sends carried faas.name.
     The spans Trailbeam stores say nothing of other platforms, so other producers are not listed. */
  producerPlatform: Record<string, string>;
  /* per queue, the average body size of its sends in the range, when the sends reported one */
  avgBytes: Record<string, number>;
  /* queue name to its dead-letter queue, when a receive on that queue named this one as its source.
     A queue's name is its label: the name, with its account or region when another queue has the same name. */
  dlq: Record<string, { name: string; received: number }>;
  /* where each queue lives, read from its URL */
  places: Record<string, { account: string | null; region: string | null }>;
  /* what AWS and the spans say about each queue, by its label */
  info: Record<string, QueueInfo<T, V>>;
  /* per Lambda function, from its own log: invocations in the range that timed out or ran out of memory.
     Only functions whose logs Trailbeam read are in it. */
  functionEnds: Record<string, { timeouts: number; oom: number }>;
  /* why messages didn't finish, one row per cause (toCause), worst outcome first; queue is the flow's label */
  causes: Cause[];
  /* more messages were unfinished than were read for causes: they are of the most recently active ones */
  causesCapped: boolean;
  now: number;
};

/*
  One consumer's processing in the range. processed: its deletes that succeeded and its processing errors,
  failed: the processing errors of those. p95Ms: the 95th percentile of their processing times, over the
  events that have one (null when none does). A DeleteMessage call that failed says nothing about the
  handler, so it is in neither count, though its time is in p95Ms, as on the dashboards.
*/
export type ConsumerFigures = { p95Ms: number | null; processed: number; failed: number; failPct: number };

/* Events to the flow they belong to: the queue's name, and its account and region where both sides know them. */
function flowOfEvent(flows: Flow[], e: Ev): Flow | undefined {
  const same = flows.filter((f) => f.name === e.queue);
  if (same.length <= 1) return same[0];
  const account = e.attrs?.["queue.account"], region = e.attrs?.["queue.region"];
  return same.find((f) => (!account || f.account === account) && (!region || f.region === region));
}

/** Each consumer's processing figures, by queue label then consumer, from the events in [sinceMs, nowMs]. */
export function consumerFigures(events: Ev[], flows: Flow[], sinceMs: number, nowMs: number): Record<string, Record<string, ConsumerFigures>> {
  const acc = new Map<string, { label: string; consumer: string; times: number[]; processed: number; failed: number }>();
  for (const e of events) {
    if ((e.event !== "delete" && e.event !== "processing_error") || !e.consumer || e.ms < sinceMs || e.ms > nowMs) continue;
    const f = flowOfEvent(flows, e);
    if (!f) continue;
    const k = `${f.queue}\u0000${e.consumer}`;
    const a = acc.get(k) ?? { label: f.queue, consumer: e.consumer, times: [], processed: 0, failed: 0 };
    if (e.durationMs !== undefined && Number.isFinite(e.durationMs)) a.times.push(e.durationMs);
    if (e.event === "processing_error") { a.processed++; a.failed++; } else if (e.status === "ok") a.processed++;
    acc.set(k, a);
  }
  const out: Record<string, Record<string, ConsumerFigures>> = {};
  for (const a of acc.values()) {
    (out[a.label] ??= {})[a.consumer] = {
      p95Ms: a.times.length ? Math.round(p95Of(a.times)) : null, processed: a.processed, failed: a.failed,
      failPct: a.processed ? Math.round((1000 * a.failed) / a.processed) / 10 : 0,
    };
  }
  return out;
}

/* Each flow's p95 processing time over [sinceMs, nowMs], all consumers together, for health()'s "Near timeout": the
   same events and measure as consumerFigures and the dashboards' queue health (measures.ts p95Processing). */
export function queueP95(events: Ev[], flows: Flow[], sinceMs: number, nowMs: number): Map<Flow, number> {
  const times = new Map<Flow, number[]>();
  for (const e of events) {
    if ((e.event !== "delete" && e.event !== "processing_error") || e.durationMs === undefined || !Number.isFinite(e.durationMs) || e.ms < sinceMs || e.ms > nowMs) continue;
    const f = flowOfEvent(flows, e);
    if (f) (times.get(f) ?? times.set(f, []).get(f)!).push(e.durationMs);
  }
  return new Map([...times].map(([f, xs]) => [f, p95Of(xs)]));
}

/* What overviewData reads besides the flows: the range's events, for the consumers' processing figures,
   and the services, for what each consumer runs on. */
export type OverviewExtras = { events?: Ev[]; eventsCapped?: boolean; services?: { name: string; runsOn: string | null; platform: string | null }[];
  /* the unfinished messages' causes, by flow label, with what span-only health reads from each */
  causes?: { row: Cause; lastMs: number; retrying: number }[]; causesCapped?: boolean;
  /* give a health verdict from spans alone where AWS wasn't read (spanHealth) */
  spanHealth?: boolean };

/* At most this many messages of a queue are sent to the page for "In ‹queue› now"; the rest are counted. */
export const HELD_LIMIT = 200;

export type QueueInfo<T = unknown, V extends InQueueLike = InQueueLike> = {
  live: QueueLive;
  health: Tone | null;
  /* the reason for it, in a word or two */
  why: string | null;
  /* what the verdict rests on: AWS's figures, or the spans alone (spanHealth) */
  healthBasis: "aws" | "spans" | null;
  triggers: T[] | null;
  inQueue: V | null;
  /* messages in the queue that were worked out, before HELD_LIMIT */
  heldTotal: number;
  /* moves to the dead-letter queue in the range: worked out from receive counts (moved), and receives
     SQS made on the dead-letter queue that name this queue (dlqReceives) */
  moved: number;
  dlqReceives: number;
  /* the dead-letter queue's depth change over the range, from CloudWatch */
  dlqChange: number | null;
  /* the figure behind the verdict, for the Overview's reason line and the sidebar's hover (QV-922 §3.3) */
  figure?: string | null;
  /* the verdict is inferred (a dashed tag): "probably dropped", "no delivery seen", "not read yet" */
  inferred?: boolean;
};

/** A topic's or stream's figures when no AWS was read: Trailbeam reads neither (QV-922 decision 8). */
const NO_LIVE: QueueLive = {
  status: "not_configured", detail: null, readAt: null, visibilityTimeoutS: null, retentionS: null, maxReceiveCount: null, dlq: null, fifo: null,
  visible: null, inFlight: null, oldestS: null, dlqDepth: null, oldestAsOf: null, dlqAsOf: null, oldestUnpublished: false, dlqUnpublished: false,
  windows: [], stuck: null, nearDlq: null,
};

/** The kind of a flow: the server's, else its key's (a server before QV-924 sends none). */
export const flowKind = (f: Pick<Flow, "key" | "kind">): PlaceKind => f.kind ?? kindOfKey(f.key);

/**
 * The flows with labels unique across kinds. The server's labels are unique within a kind only: a queue and a topic
 * may both be "orders". The Overview, the sidebar and their links know each place by its label, so a topic or stream
 * whose label another kind's flow also has is "orders (topic)", as two queues of one name are told apart by their
 * region or account. A queue keeps its label. The same array when no label is shared.
 */
export function kindLabels<F extends Pick<Flow, "key" | "kind" | "queue">>(flows: F[]): F[] {
  const kinds = new Map<string, Set<PlaceKind>>();
  for (const f of flows) (kinds.get(f.queue) ?? kinds.set(f.queue, new Set()).get(f.queue)!).add(flowKind(f));
  if (![...kinds.values()].some((k) => k.size > 1)) return flows;
  return flows.map((f) => {
    const k = flowKind(f);
    return k !== "queue" && kinds.get(f.queue)!.size > 1 ? { ...f, queue: `${f.queue} (${k})` } : f;
  });
}

/**
 * The flow a dead-letter queue belongs under (QV-922 §3.1): the server's dlqOf, else every queue in the same account
 * and region whose own `dlq` names it. A queue that is its own source, or a source that isn't listed, has none.
 */
export function dlqSources(flows: Flow[], f: Flow): Flow[] {
  if (f.dlqOf) { const s = flows.find((g) => g.key === f.dlqOf && g !== f); if (s) return [s]; }
  return flows.filter((g) => g !== f && g.dlq?.name === f.name && g.account === f.account && g.region === f.region)
    .sort((a, b) => a.name.localeCompare(b.name));
}

/* the order "In ‹queue› now" lists messages in: closest to the dead-letter queue first */
const closest = (a: InQueueLike["held"][number], b: InQueueLike["held"][number]) =>
  b.receiveCount - a.receiveCount || (a.state === b.state ? (a.state === "in_flight" ? a.leftS - b.leftS : a.sentMs - b.sentMs) : a.state === "in_flight" ? -1 : 1);

export function overviewData<T = unknown, V extends InQueueLike = InQueueLike>(workspace: string, range: string, minutes: number, given: Flow[], queueData: Record<string, QueueData<T, V>> = {}, now = Date.now(),
  functionEnds: OverviewData["functionEnds"] = {}, extras: OverviewExtras = {}): OverviewData<T, V> {
  // every map below is by label: a topic and a queue of one name must not share an entry (kindLabels)
  const flows = kindLabels(given);
  const perMin = (n: number) => Math.round((n / minutes) * 10) / 10;
  const since = now - minutes * 60_000;
  const data: OverviewData<T, V> = { workspace, range, queues: [], sends: [], receives: [], consumers: [], producerPlatform: {}, avgBytes: {}, dlq: {}, places: {}, info: {}, functionEnds, now,
    consumerStats: consumerFigures(extras.events ?? [], flows, since, now), consumerStatsCapped: !!extras.eventsCapped,
    causes: (extras.causes ?? []).map((c) => c.row), causesCapped: !!extras.causesCapped };
  const services = new Map((extras.services ?? []).map((s) => [s.name, s]));
  const p95 = queueP95(extras.events ?? [], flows, since, now);
  const labelOf = new Map(flows.map((f) => [f.key, f.queue]));
  for (const f of flows) {
    const kind = flowKind(f);
    const qd = queueData[f.key];
    let health: Tone | null = null;
    if (kind !== "queue") {
      // a topic or stream is judged from its own failures, always from spans: there is no AWS verdict to wait for (QV-922 §5)
      const v: Verdict | null = kind === "topic" ? (f.topic ? topicHealth(f.topic) : null) : f.stream ? streamHealth(f.stream) : null;
      health = v?.tone ?? null;
      data.info[f.queue] = {
        live: NO_LIVE, health, why: v?.why ?? null, healthBasis: v ? "spans" : null, triggers: null, inQueue: null, heldTotal: 0, moved: 0, dlqReceives: 0, dlqChange: null,
        figure: v?.figure || null, ...(v?.inferred ? { inferred: true } : {}),
      };
    } else if (qd) {
      const view = qd.inQueue;
      const moved = view ? view.notSeenOnDlq.filter((m) => m.timedOutMs >= since).length : 0;
      const mine = (extras.causes ?? []).filter((c) => c.row.queue === f.queue);
      const aws = healthWhy(qd.live, p95.get(f) ?? null);
      const failing = mine.filter((c) => c.row.count >= FAILING_NOW.messages && now - c.lastMs <= FAILING_NOW.withinMs).sort((a, b) => b.row.count - a.row.count)[0];
      const h = aws ?? (extras.spanHealth ? spanHealth({
        seenOnDlq: view?.seenOnDlq ?? 0, moved, stuck: qd.live.stuck ?? 0,
        failingNow: !!failing,
        retrying: mine.some((c) => c.retrying > 0), active: f.sent > 0 || (f.arrived ?? 0) > 0 || f.consumers.some((c) => c.n > 0),
        dlq: f.dlq?.name ?? qd.live.dlq, failing: failing && `${failing.row.count.toLocaleString("en-US")} ${failing.row.title}`, retried: mine.reduce((a, c) => a + c.retrying, 0),
      }) : null);
      health = h?.tone ?? null;
      const w = qd.live.windows[0];
      data.info[f.queue] = {
        live: qd.live, health, why: h?.why ?? null, healthBasis: aws ? "aws" : h ? "spans" : null, triggers: qd.aws.triggers,
        inQueue: view ? { ...view, held: [...view.held].sort(closest).slice(0, HELD_LIMIT) } : null,
        heldTotal: view?.held.length ?? 0,
        moved,
        dlqReceives: f.dlq?.received ?? 0,
        dlqChange: w ? dlqChange(w, since) : null,
        figure: h?.figure || null,
      };
    }
    const fifo = qd?.live.fifo ?? f.queue.endsWith(".fifo");
    const sources = kind === "queue" ? dlqSources(flows, f) : [];
    const inN = kind === "topic" ? f.topic?.published ?? f.sent : kind === "stream" ? f.stream?.put ?? f.sent : f.sent + (f.arrived ?? 0);
    const fns = f.topic?.subscriptions.filter((x) => x.kind === "function") ?? [];
    // per delivery, not per attempt: one delivery dropped after 3 failed attempts is 1 (unfinishedDeliveries)
    const unfinished = kind === "topic" ? fns.reduce((a, x) => a + unfinishedDeliveries(x), 0) : kind === "stream" && f.stream ? f.stream.willBeRetried + f.stream.blocking : undefined;
    data.queues.push({ name: f.queue, type: fifo ? "FIFO" : "Standard", consumer: f.consumers[0]?.name ?? "", sentPerMin: perMin(f.sent), p95WaitMs: 0,
      stuck: qd?.live.stuck ?? 0, dlq: qd?.live.dlqDepth ?? 0, health: health ?? "good", spark: [],
      ...(systemOfQueueUrl(f.url ?? f.key) === RABBITMQ ? { system: "rabbitmq" as const } : {}),
      kind, inPerMin: perMin(inN),
      // the server counts a queue's deletes, not a Lambda's successes on it: with a Lambda reading it and no delete, "handled" isn't known
      ...(f.deleted > 0 || !f.consumers.some((c) => c.lambda) ? { handled: f.deleted } : {}),
      ...(unfinished !== undefined ? { unfinished } : {}),
      ...(sources.length ? { dlqOf: sources[0].queue, ...(sources.length > 1 ? { dlqAlsoOf: sources.slice(1).map((x) => x.queue) } : {}) } : {}),
      ...(f.via?.length ? { via: f.via.map((v) => ({ topic: (v.key && labelOf.get(v.key)) || v.topic, publishers: v.publishers.map((p) => p.name), perMin: perMin(v.n) })) } : {}),
      ...(f.topic ? {
        subscriptions: f.topic.subscriptions.map((x) => x.name),
        subs: f.topic.subscriptions.map((x) => ({ name: x.name, kind: x.kind, delivered: x.delivered, attempts: x.attempts, processed: x.processed, failed: x.failed, probablyDropped: x.probablyDropped, unfinished: unfinishedDeliveries(x) })),
      } : {}),
      ...(f.stream ? { blocking: f.stream.blocking, willBeRetried: f.stream.willBeRetried } : {}) });
    // a topic's publishers and subscriptions are its senders and receivers on the map (QV-922 §11)
    const senders = kind === "topic" && f.topic ? f.topic.publishers.map((p) => ({ ...p, lambda: false })) : f.producers;
    for (const p of senders) {
      data.sends.push({ from: p.name, to: f.queue, perMin: perMin(p.n) });
      if (p.lambda) data.producerPlatform[p.name] = "Lambda";
    }
    if (f.avgBytes !== null) data.avgBytes[f.queue] = f.avgBytes;
    if (kind === "topic" && f.topic) {
      for (const x of f.topic.subscriptions) {
        data.consumers.push({ name: x.name, runtime: x.kind === "function" ? "Lambda" : "", queue: f.queue });
        data.receives.push({ from: f.queue, to: x.name, perMin: perMin(x.delivered) });
      }
    } else {
      // every consumer, each with its own receives
      for (const c of f.consumers) {
        const svc = services.get(c.name);
        data.consumers.push({ name: c.name, runtime: c.lambda ? "Lambda" : svc?.platform ?? "", queue: f.queue, ...(svc?.runsOn ? { runsOn: svc.runsOn } : {}) });
        data.receives.push({ from: f.queue, to: c.name, perMin: perMin(c.n) });
      }
    }
    if (f.dlq) data.dlq[f.queue] = f.dlq;
    data.places[f.queue] = { account: f.account, region: f.region };
  }
  return data;
}
