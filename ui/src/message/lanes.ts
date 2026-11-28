/*
  A message's lanes (QV-773): where the message was over time, drawn above the step list on the message page in both
  products. Each lane is a party that can hold the message (the producer, the queue, the consumer, the dead-letter
  queue); a step is a send, a receive, the move to the dead-letter queue or a drop by an event filter; every other
  event of the timeline belongs to the step before it, or to the receive it names.

  Built only from the timeline the API returns (GET /api/messages/{id}): no store field is added for it. Steps keep
  the API's order, which is the proven order. A step with no time of its own (the DLQ move, an inferred step) sits in
  the middle of its window, or else where the step before it ended.

  Pure: the page builds the model on the server and hands it, as plain data, to the client view (MessageLanes.tsx).
*/
import type { Timeline, TimelineEvent } from "../timeline/types.ts";
import { isKinesisRecord, isRabbitMq, isSnsDelivery } from "../systems.ts";
import { consumersOf } from "../summary.ts";
import { clock } from "../timeline/words.ts";
import { stillInDlq } from "../model/dlq.ts";
import { fmtMs } from "../model/format.ts";

export type LaneStepKind = "sent" | "receive" | "dlq" | "filtered";
/** how a receive ended: deleted (or acked, or the handler succeeded), failed, back on the queue with no outcome, open */
export type LaneResult = "deleted" | "failed" | "returned" | "open";

export type LaneEvent = {
  id: string;
  /** ms after the lanes' start */
  at: number;
  /** "14:41:07.212", or null for a step with no time of its own */
  clock: string | null;
  title: string;
  /** the service that made the call, when one did */
  who: string | null;
  inferred: boolean;
};

export type LaneStep = {
  kind: LaneStepKind;
  /** "Sent", "Receive 2", "Dead-lettered", "Filtered out" */
  name: string;
  /** the name where the step is too narrow for it: "2", "DLQ" */
  short: string;
  clock: string | null;
  start: number;
  /** when the next step starts, or the end of the drawing */
  end: number;
  /** receive only: when the consumer let go of the message */
  handlerEnd?: number;
  result?: LaneResult;
  /** receive only: received from the dead-letter queue, not the source queue */
  fromDlq?: boolean;
  events: LaneEvent[];
};

/** `words`: the name is words ("Not recorded", "None yet"), not a value, so it is not drawn in the mono face */
export type Lane = { role: string; name: string; words?: boolean };

export type MessageLanesModel = {
  lanes: Lane[];
  steps: LaneStep[];
  /** ms from the first step to the right edge */
  total: number;
  /** the first step's time, under the left edge */
  from: string | null;
  /** under the right edge: the last step's time, or where the message still is ("still in flight") */
  to: string;
  toIsWords: boolean;
  /** "Message lifetime 1m 36s" when the message finished, from its send */
  lifetime: string | null;
  /** the step open at first: the first failed receive, else the last step */
  selected: number;
};

export type DetailRow = { label: string; value: string; mono: boolean };

const ms = (iso: string) => {
  const [, frac = "0"] = iso.replace("Z", "").split(".");
  return Date.parse(iso.slice(0, 19) + "Z") + Number(`0.${frac}`) * 1000;
};

/** The event's own time, or for a step with none, the middle of its window, or else the end it has. */
function timeOf(e: TimelineEvent): string | null {
  if (e.time) return e.time;
  if (!("window" in e) || !e.window) return null;
  const { from, to } = e.window;
  if (from && to) return new Date((ms(from) + ms(to)) / 2).toISOString();
  return to ?? from ?? null;
}

const whoOf = (e: TimelineEvent): string | null =>
  "consumer" in e && e.consumer && typeof e.consumer === "object" ? (e.consumer as { service_name?: string }).service_name ?? null : null;

/** The step's end of the handler, from an event that recorded it. */
const observedEnd = (e: TimelineEvent): string | null => (!e.inferred && "end" in e && typeof e.end === "string" ? e.end : e.time ?? null);

/** How an event ends the receive it belongs to, or undefined when it does not. */
function endsReceive(e: TimelineEvent, sns: boolean, kin = false): LaneResult | undefined {
  // a Kinesis record (K5): done once Lambda checkpointed past it; delivered again after an earlier record failed
  if (kin && e.type === "lambda_outcome" && e.outcome === "success") return e.retry === "after_earlier_failure" ? "returned" : "deleted";
  switch (e.type) {
    case "deleted": return e.result === "ok" && e.status === "final" ? "deleted" : undefined;
    case "acked": return e.result === "ok" && e.status === "final" ? "deleted" : undefined;
    case "deleted_by_lambda": return "deleted";
    case "lambda_outcome": return e.outcome === "success" ? (sns ? "deleted" : undefined) : "failed";
    case "rejected": case "requeued": case "channel_closed": return "failed";
    case "lambda_invocation_ended_without_outcome": return "failed";
    case "aws_step":
      return e.aws_kind === "trigger_delete" ? "deleted" : e.aws_kind === "timeout" || e.aws_kind === "out_of_memory" ? "failed" : undefined;
    case "visibility_timeout_expired": case "returned_to_queue": return "returned";
    case "visibility_changed": return e.result === "ok" && e.visibility_timeout_s === 0 ? "returned" : undefined;
    default: return undefined;
  }
}

/** The send that put the message on its queue, or the publish that did when none was recorded. */
function isSend(e: TimelineEvent): boolean {
  if (e.type === "sent") return !e.deduplicated && !e.published_again && (e.result === undefined || e.result === "ok");
  if (e.type === "published") return true;
  if (e.type === "put_event") return true;
  return false;
}

/**
 * The lanes of one message. `title` names an event as the step list does (the timeline's own words), so the lanes and
 * the list below them agree.
 */
export function messageLanes(t: Timeline, title: (e: TimelineEvent) => string): MessageLanesModel | null {
  const kin = isKinesisRecord(t);
  // a Kinesis record is on no queue either: its receives are Lambda's attempts
  const sns = isSnsDelivery(t) || kin;
  const amqp = isRabbitMq(t);
  const timed = t.events.map(timeOf).filter((x): x is string => !!x);
  if (!t.events.length || !timed.length) return null;
  const t0 = Math.min(...timed.map(ms));
  const steps: LaneStep[] = [];
  const pending: LaneEvent[] = [];
  const byDelivery = new Map<number, LaneStep>();
  const decided = new Set<LaneStep>();
  let prevAt = 0;
  let afterDlq = false;
  let sendSeen = false;

  for (const e of t.events) {
    const iso = timeOf(e);
    const at = iso ? Math.max(0, ms(iso) - t0) : prevAt;
    prevAt = Math.max(prevAt, at);
    const ev: LaneEvent = { id: e.id, at, clock: e.time ? clock(e.time) : null, title: title(e), who: whoOf(e), inferred: e.inferred };
    const step = (kind: LaneStepKind, name: string, extra: Partial<LaneStep> = {}) => {
      const short = kind === "receive" ? name.replace(/^\D+/, "") : kind === "dlq" ? "DLQ" : kind === "filtered" ? "Filtered" : name;
      const s: LaneStep = { kind, name, short, clock: ev.clock, start: at, end: at, events: [...pending.splice(0), ev], ...extra };
      steps.push(s);
      return s;
    };

    if (!sendSeen && isSend(e)) {
      sendSeen = true;
      step("sent", e.type === "sent" ? (amqp ? "Published" : kin ? "Put" : "Sent") : e.type === "published" ? "Published" : "Put on EventBridge");
    } else if (e.type === "received") {
      const n = e.receive_count ?? e.delivery;
      const fromDlq = afterDlq || !!e.dlq_source_arn || !!e.dead_letter;
      const s = step("receive", sns ? `Attempt ${e.delivery}` : amqp ? `Delivery ${e.delivery}` : `Receive ${n}`, { result: "open", fromDlq });
      byDelivery.set(e.delivery, s);
    } else if (e.type === "moved_to_dead_letter_queue") {
      afterDlq = true;
      step("dlq", "Dead-lettered");
    } else if (e.type === "aws_step" && e.aws_kind === "filter_drop") {
      step("filtered", "Filtered out");
    } else {
      const d = "delivery" in e && typeof e.delivery === "number" ? e.delivery : undefined;
      const target = (d !== undefined ? byDelivery.get(d) : undefined) ?? steps[steps.length - 1];
      if (!target) { pending.push(ev); continue; }
      target.events.push(ev);
      if (target.kind !== "receive") continue;
      const r = endsReceive(e, sns, kin);
      // the first outcome decides, except that a failure outranks the return to the queue it led to
      if (r && (!decided.has(target) || (r === "failed" && target.result === "returned"))) {
        const end = r === "returned" ? undefined : observedEnd(e);
        if (!decided.has(target) || target.handlerEnd === undefined) target.handlerEnd = end ? Math.max(target.start, ms(end) - t0) : undefined;
        target.result = r;
        decided.add(target);
      }
    }
  }
  if (!steps.length) return null;
  if (pending.length) steps[steps.length - 1].events.push(...pending);

  // a receive followed by another step with no outcome recorded went back to its queue
  steps.forEach((s, i) => {
    if (s.kind === "receive" && s.result === "open" && steps[i + 1]) s.result = "returned";
  });

  const last = Math.max(...steps.flatMap((s) => s.events.map((e) => e.at)));
  const tail = steps[steps.length - 1];
  // a recorded PurgeQueue call removed it (contract 3.3): it is no longer anywhere
  const purged = t.state === "purged";
  const waiting = !purged && ((tail.kind === "receive" && tail.result === "open") || tail.kind === "sent");
  const total = waiting ? last + Math.max(last * 0.35, 1) : Math.max(last, 1);
  steps.forEach((s, i) => {
    s.end = steps[i + 1]?.start ?? total;
    if (s.kind !== "receive") return;
    // with no recorded end, the handler held it until its last recorded call in the step, or until the next step
    if (s.handlerEnd === undefined) {
      const calls = s.events.filter((e) => !e.inferred).map((e) => e.at);
      s.handlerEnd = s.result === "open" ? s.end : Math.max(s.start, ...calls);
    }
    s.handlerEnd = Math.min(Math.max(s.handlerEnd, s.start), s.end);
  });

  const dlq = steps.find((s) => s.kind === "dlq");
  const dlqEvent = dlq && t.events.find((e) => e.type === "moved_to_dead_letter_queue");
  const sent = t.events.find(isSend);
  const lanes: Lane[] = [
    (sent && whoOf(sent)) ? { role: amqp ? "Publisher" : "Producer", name: whoOf(sent)! } : { role: amqp ? "Publisher" : "Producer", name: "Not recorded", words: true },
    { role: kin ? "Stream" : sns ? "Topic" : "Queue", name: sns ? t.current_queue : t.source_queue },
    consumersOf(t).length ? { role: sns ? "Function" : "Consumer", name: consumersOf(t).join(", ") } : { role: sns ? "Function" : "Consumer", name: "None yet", words: true },
    ...(dlqEvent?.type === "moved_to_dead_letter_queue" ? [{ role: "Dead-letter queue", name: dlqEvent.to_queue }] : []),
  ];

  const firstFail = steps.findIndex((s) => s.result === "failed");
  const doneAt = finishedAt(t, steps);
  const to = purged ? "purged from the queue"
    : tail.kind === "sent" ? "still in the queue"
    : waiting ? "still in flight"
    : tail.kind === "dlq" && stillInDlq(t) ? "in the dead-letter queue"
    : clockAt(t0, last);
  return {
    lanes,
    steps,
    total,
    from: clockAt(t0, 0),
    to,
    toIsWords: !/^\d/.test(to),
    lifetime: sent && doneAt !== null ? `Message lifetime ${fmtMs(Math.round(doneAt - steps[0].start))}` : null,
    selected: firstFail >= 0 ? firstFail : steps.length - 1,
  };
}

const clockAt = (t0: number, at: number) => new Date(t0 + at).toISOString().slice(11, 23);

/** When the message was done with (its last receive deleted it, or a filter dropped it), in lane time; else null. */
function finishedAt(t: Timeline, steps: LaneStep[]): number | null {
  const tail = steps[steps.length - 1];
  if (tail.kind === "filtered") return tail.start;
  if (tail.kind === "receive" && tail.result === "deleted" && !["processing", "not_deleted"].includes(t.state)) return tail.handlerEnd ?? null;
  return null;
}

/**
 * The Details card beside the lanes: the queue, the tenant, who sent it, how many times it was received, how long it
 * waited for its first receive and how long it took end to end, and when it was sent. Every value is read from the
 * timeline; one it cannot read says so.
 */
export function messageDetails(t: Timeline, lanes: MessageLanesModel | null, tenant?: string | null): DetailRow[] {
  const kin = isKinesisRecord(t);
  const sns = isSnsDelivery(t) || kin;
  const amqp = isRabbitMq(t);
  const sent = t.events.find(isSend);
  const firstReceive = t.events.find((e) => e.type === "received");
  const rows: DetailRow[] = [
    { label: kin ? "Stream" : sns ? "Topic" : "Queue", value: sns ? t.current_queue : t.source_queue, mono: true },
  ];
  if (kin && t.kinesis?.shard_id) rows.push({ label: "Shard", value: t.kinesis.shard_id, mono: true });
  if (tenant) rows.push({ label: "Tenant", value: tenant, mono: true });
  const producer = sent && whoOf(sent);
  rows.push(producer ? { label: amqp ? "Publisher" : "Producer", value: producer, mono: true } : { label: amqp ? "Publisher" : "Producer", value: "Not recorded", mono: false });
  rows.push({ label: sns ? "Attempts" : amqp ? "Deliveries" : "Receives", value: String(t.deliveries), mono: true });
  if (!sns) {
    const wait = sent?.time && firstReceive?.time ? Math.max(0, ms(firstReceive.time) - ms(sent.time)) : null;
    rows.push(wait !== null
      ? { label: "Time in queue", value: fmtMs(Math.round(wait)), mono: true }
      : { label: "Time in queue", value: firstReceive ? "Send not recorded" : "Not received yet", mono: false });
  }
  const done = lanes ? finishedAt(t, lanes.steps) : null;
  rows.push(done !== null && sent && lanes
    ? { label: "End to end", value: fmtMs(Math.round(done - lanes.steps[0].start)), mono: true }
    : { label: "End to end", value: "Not finished", mono: false });
  const sentLabel = kin ? "Put" : "Sent";
  rows.push(sent?.time ? { label: sentLabel, value: clock(sent.time), mono: true } : { label: sentLabel, value: "Not recorded", mono: false });
  return rows;
}
