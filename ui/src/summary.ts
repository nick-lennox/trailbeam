import type { KinesisFunctionFacts, Timeline } from "./timeline/types.ts";
import { isKinesisRecord, isRabbitMq, isSnsDelivery } from "./systems.ts";
import { RETURN_CAUSES } from "./timeline/words.ts";
import { leftDlq } from "./model/dlq.ts";

const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;
const names = (xs: string[]) => (xs.length <= 1 ? xs.join("") : `${xs.slice(0, -1).join(", ")} and ${xs[xs.length - 1]}`);

/** The services that received the message, in the order they first did. */
export function consumersOf(t: Timeline): string[] {
  return [...new Set(t.events.flatMap((e) => (e.type === "received" && e.consumer.service_name ? [e.consumer.service_name] : [])))];
}

/**
  Why a message received twice was received again: receive 1 released with ChangeMessageVisibility to 0,
  or its visibility timeout expired. Null when the timeline shows neither, so the headline stays as it was.
*/
function againFor(t: Timeline): string | null {
  if (t.deliveries !== 2) return null;
  const second = t.events.find((e) => e.type === "received" && e.delivery === 2);
  const name = second?.type === "received" ? second.consumer.service_name : undefined;
  const by = name ? ` by ${name}` : "";
  const released = t.events.some((e) => e.type === "visibility_changed" && e.delivery === 1 && e.result === "ok" && e.visibility_timeout_s === 0);
  if (released) return `Released with ChangeMessageVisibility after receive 1, received again${by} and deleted.`;
  const expired = t.events.some((e) => e.type === "visibility_timeout_expired" && e.after_delivery === 1);
  if (expired) return `The visibility timeout expired during receive 1; received again${by} and deleted.`;
  return null;
}

const exchangeName = (x: string) => (x === "" || x === "amq.default" ? "the default exchange" : `exchange ${x}`);

/** What happened on the dead-letter queue after the move, when the message is no longer there (QV-795). */
function afterDlq(t: Timeline): string {
  if (!leftDlq(t)) return "";
  if (t.state === "purged") return " Then removed from it by a PurgeQueue call.";
  if (t.state === "deleted_inferred") return " Then handled from it; the Lambda trigger deleted it.";
  return isRabbitMq(t) ? " Then delivered from it and acked." : " Then received from it and deleted.";
}

/** A RabbitMQ message's sentence (QV-308), in RabbitMQ's terms: published, delivered, acked, requeued, dead-lettered. */
function amqpAnswer(t: Timeline): string {
  const consumers = consumersOf(t);
  const by = consumers.length ? ` by ${names(consumers)}` : "";
  const n = t.deliveries;
  const copies = t.copies ?? [];
  const pubs = t.publishes ?? 0;
  if (t.in_dead_letter_queue) {
    const before = t.events.filter((e) => e.type === "received" && e.queue === t.source_queue).length;
    return (before
      ? `Dead-lettered to ${t.current_queue} after ${plural(before, "delivery", "deliveries")} on ${t.source_queue}.`
      : `Dead-lettered from ${t.source_queue} to ${t.current_queue}. No delivery on ${t.source_queue} was observed.`) + afterDlq(t);
  }
  if (t.dead_letter_queue_move === "not_seen_on_dlq_yet") return `Returned to ${t.source_queue} more times than its x-delivery-limit allows, so RabbitMQ dead-letters it, or drops it with no dead-letter exchange. Not seen on a dead-letter queue yet.`;
  if (n === 0) {
    const returned = t.events.find((e) => e.type === "returned");
    if (returned?.type === "returned") return `Published to ${exchangeName(returned.exchange)}, and no queue took it: the broker returned it to the publisher with basic.return.`;
    return `Published to ${t.source_queue} and not delivered yet.`;
  }
  if (t.state === "deleted") {
    if (copies.length > 1) return `Routed to ${plural(copies.length, "queue")}, ${names(copies.map((c) => c.queue))}. Each queue's copy was delivered${by} and acked.`;
    if (pubs > 1) return `Published ${plural(pubs, "time")} under one message ID, delivered ${plural(n, "time")}${by} and acked.`;
    if (n === 1) return `Delivered once${by} and acked.`;
    const back = t.events.find((e) => e.type === "returned_to_queue" && e.after_delivery === 1);
    if (n === 2 && back?.type === "returned_to_queue") return `Returned to the queue after delivery 1 (${RETURN_CAUSES[back.cause] ?? back.cause}), delivered again${by} and acked.`;
    return `Delivered ${plural(n, "time")}${by}, then acked.`;
  }
  return `Delivered ${plural(n, "time")}${by}. No ack seen yet.`;
}

/**
  An SNS message delivered straight to a Lambda function (contract section 29), in SNS's and Lambda's terms: it is on
  no queue, so nothing is received, deleted or left in a queue; the function's attempts succeed or fail.
*/
function snsAnswer(t: Timeline): string {
  // One subscription's delivery (QV-844): the function its attempts were made to, else the consumers' service names
  const fns = [...new Set(t.events.flatMap((e) => (e.type === "received" && e.function ? [e.function] : [])))];
  const consumers = fns.length ? fns : consumersOf(t);
  const fn = consumers.length ? names(consumers) : "the function";
  const published = t.events.some((e) => e.type === "published");
  const from = published ? `Published to topic ${t.current_queue} and delivered` : `Delivered by SNS topic ${t.current_queue}`;
  const n = t.deliveries;
  switch (t.state) {
    case "processed":
      return n === 1 ? `${from} straight to ${fn}, whose handler succeeded.`
        : `${from} straight to ${fn}. The handler failed ${plural(n - 1, "attempt")}, then succeeded on attempt ${n}.`;
    case "processing":
      return `${from} straight to ${fn}, probably being handled now (inferred): attempt ${n} has no outcome yet.`;
    case "failed":
      return `${from} straight to ${fn}, whose handler failed ${n === 1 ? "the first attempt" : `all ${n} attempts so far`}. Lambda may retry it.`;
    case "probably_dropped":
      return `${from} straight to ${fn}, whose handler failed all ${n} attempts: probably dropped unless an on-failure destination is set.`;
    default:
      return `${from} straight to ${fn}.`;
  }
}

/**
  A Kinesis Data Streams record (span-contract-kinesis.md K7), in Kinesis's and Lambda's terms: it was put on a shard of
  a stream and delivered to a function; each attempt either let Lambda checkpoint past it or left it to be delivered
  again. It is on no queue, so nothing is received, deleted or left in a queue.
*/
function kinesisAnswer(t: Timeline): string {
  const k = t.kinesis;
  const stream = k?.stream ?? t.current_queue;
  const shard = k?.shard_id ? ` on shard ${k.shard_id}` : "";
  const put = t.send_observed ? `Put on stream ${stream}${shard} and delivered` : `Delivered from stream ${stream}${shard}`;
  if (t.state === "not_delivered") return `Put on stream ${stream}${shard} and not delivered to a function yet.`;
  // Each function reading the stream has its own checkpoint and attempts (QV-869). The record's state is that of
  // kinesis.function, so the sentence is about its attempts; the others' are named after it (QV-892).
  // With kinesis.functions, the deciding lane is the one kinesis.function and kinesis.stream_arn name, null included: a
  // lane whose spans have no faas.name is keyed (arn, None) by the server. Only an older server, without
  // kinesis.functions, leaves the function out to mean every outcome (QV-902).
  const lanes = k?.functions ?? [];
  const byLane = lanes.length > 0;
  const deciding = k?.function ?? null;
  const lane = !byLane ? undefined
    : lanes.find((f) => f.function === deciding && (!k?.stream_arn || f.stream_arn === k.stream_arn)) ?? lanes.find((f) => f.function === deciding);
  // A lane with no function name is called by its consumers' service names, as its steps are
  const consumers = lane && deciding === null
    ? [...new Set(t.events.flatMap((e) => (e.type === "received" && e.function == null && (!lane.stream_arn || !e.stream_arn || e.stream_arn === lane.stream_arn) && e.consumer.service_name ? [e.consumer.service_name] : [])))]
    : consumersOf(t);
  const fn = deciding ?? (consumers.length ? names(consumers) : "the function");
  const n = lane?.attempts ?? t.deliveries;
  const outs = t.events.filter((e) => e.type === "lambda_outcome" && ((deciding === null && !byLane) || e.function == null || e.function === deciding));
  const last = outs[outs.length - 1];
  const others = lanes.filter((f) => f !== lane);
  const fnNames = [...new Set(lanes.map((f) => f.function ?? "an unnamed function"))];
  if (t.state === "processed" && others.length && lanes.every((f) => f.state === "processed")) {
    return lanes.every((f) => f.attempts === 1)
      ? `${put} once to each of ${names(fnNames)}. Each handler succeeded, so Lambda checkpointed past it for every function.`
      : `${put} to ${names(fnNames)}. Lambda checkpointed past it for every function: ${lanes.map((f) => `${f.function ?? "an unnamed function"} on attempt ${f.attempts}`).join(", ")}.`;
  }
  return decidingSentence(t.state, put, fn, n, last, k?.failed_in_a_row, others.length > 0) + othersSentence(others);
}

/** The sentence about the deciding function's attempts at a Kinesis record. `shared`: other functions read the stream. */
function decidingSentence(state: Timeline["state"], put: string, fn: string, n: number, last: Timeline["events"][number] | undefined,
                          failedInARow: number | undefined, shared: boolean): string {
  switch (state) {
    case "processed":
      return n === 1 ? `${put} to ${fn}, whose handler succeeded, so Lambda checkpointed past it.`
        : `${put} to ${fn} ${plural(n, "time")}. On attempt ${n} Lambda checkpointed past it.`;
    case "processing":
      return `${put} to ${fn}, probably being handled now (inferred): attempt ${n} has no outcome yet.`;
    case "blocking_shard":
      return `${put} to ${fn}, whose handler failed it ${plural(failedInARow ?? n, "time")} in a row. Lambda resumes the shard from this record each time, so, until it succeeds or the retries run out, it holds back ${shared ? `${fn}'s processing of ` : ""}the later records of the shard (with a ParallelizationFactor above 1, at least those with its partition key).`;
    case "will_be_retried":
      if (last?.type === "lambda_outcome" && last.outcome === "success")
        return `${put} to ${fn}, whose handler succeeded, but a record before it in the batch failed, so Lambda delivers it again unless the retries have run out.`;
      if (last?.type === "lambda_outcome")
        return `${put} to ${fn}, whose handler failed it on attempt ${n}, so Lambda delivers it again unless the retries have run out.`;
      return `${put} to ${fn}. Attempt ${n} ended with no outcome, so Lambda delivers it again unless the retries have run out.`;
    default:
      return `${put} to ${fn}.`;
  }
}

/** What the other functions on the stream did with the record, each from its own attempts (QV-892). */
const OTHER_STATE: Partial<Record<Timeline["state"], string>> = {
  processed: "processed it",
  processing: "is probably handling it now",
  will_be_retried: "may get it again, unless its retries have run out",
  blocking_shard: "failed it at its checkpoint too",
};
function othersSentence(others: KinesisFunctionFacts[]): string {
  if (!others.length) return "";
  const parts = others.map((f) => `${f.function ?? "an unnamed function"} ${OTHER_STATE[f.state as Timeline["state"]] ?? "read it too"}`);
  return ` ${others.length === 1 ? "Reading" : "Each reading"} the stream with its own checkpoint, ${names(parts)}.`;
}

/** The one sentence at the top of a timeline: what happened to the message, from the timeline itself. */
export function answerFor(t: Timeline): string {
  if (isRabbitMq(t)) return amqpAnswer(t);
  if (isSnsDelivery(t)) return snsAnswer(t);
  if (isKinesisRecord(t)) return kinesisAnswer(t);
  const consumers = consumersOf(t);
  const by = consumers.length ? ` by ${names(consumers)}` : "";
  const n = t.deliveries;
  if (t.in_dead_letter_queue) {
    // Receives on the source queue only: the receive from the dead-letter queue is how the move was seen, not one before it.
    const before = t.events.filter((e) => e.type === "received" && e.queue === t.source_queue).length;
    return (before
      ? `Moved to the dead-letter queue ${t.current_queue} after ${plural(before, "observed receive")} on ${t.source_queue}.`
      : `Moved from ${t.source_queue} to the dead-letter queue ${t.current_queue}. No receive on ${t.source_queue} was observed.`) + afterDlq(t);
  }
  if (t.dead_letter_queue_move === "not_seen_on_dlq_yet") return "SQS's receive count reached its queue's maxReceiveCount. Unless the last receive deletes it, SQS moves it to the dead-letter queue (inferred); not seen there yet.";
  if (t.state === "deleted") return n === 1
      ? `Received once${by} and deleted.`
      : againFor(t) ?? `Received ${plural(n, "time")}${by}, then deleted.`;
  if (t.state === "deleted_inferred") return n === 1 ? `Handled once${by}. The Lambda trigger deleted it.` : `Received ${plural(n, "time")}${by}. The last invocation succeeded, so the Lambda trigger deleted it.`;
  if (t.state === "purged") return `${n === 0 ? `Sent to ${t.current_queue}` : `Received ${plural(n, "time")}${by}`}, then removed by a PurgeQueue call on ${t.current_queue}. No delete was seen.`;
  if (t.state === "processing") return `Probably being handled${by} now (inferred): the Lambda invocation has no outcome yet and started less than the Lambda timeout ago.`;
  if (n === 0) return `Sent to ${t.source_queue} and not received yet.`;
  return `Received ${plural(n, "time")}${by}. No delete seen yet.`;
}
