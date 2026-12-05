/*
  QV-925: the QV-918 span mix (qv918-gen-spans.py, on QV-918) as the QV-924 server answers it. The JSON in
  fixtures/places/ is the server's own output, not written by hand: QV-924's branch at 9427198, run with
  `python -m trailbeam.server --db <new file>`, the spans sent with `QV918_NOW=1796434836000000000 python3 gen.py
  http://localhost:<port>/v1/traces`, then read from
    /api/flows?since_s=3600                   flows.json
    /api/causes?limit=50                      causes.json
    /api/queues/now?keys=<the queues>         now.json
    /api/topics/orders-topic/series           topic-series.json
    /api/streams/clicks-stream/series         stream-series.json
    /api/queues/orders-topic/series           queue-series-orders-topic.json (an old /queue link to the topic)
  So keys are `account/region/name`, a subscription's lastMs in /api/flows is null, a topic's function is among its
  consumers and it has no producers, and a stream's `sent` is its put count, as the server sends them.

  The mix has no queue with its own dead-letter queue fed by producers, and no RabbitMQ: EXTRA adds those in the
  server's shapes (the demo's orders and orders-dlq, and a RabbitMQ pair), so the list has a DLQ under a queue it sends to.
*/
import { readFileSync } from "node:fs";
import type { Flow, FlowsResponse } from "../src/queue/selfhosted.ts";
import type { CausePage } from "../src/causes/types.ts";
import type { InQueueView } from "../src/model/in-queue.ts";
import type { StreamSeriesResponse, TopicSeriesResponse } from "../src/queue/place.ts";

const json = <T,>(name: string): T => JSON.parse(readFileSync(new URL(`./fixtures/places/${name}`, import.meta.url), "utf8")) as T;

const SERVED = json<FlowsResponse & { from_ms: number; to_ms: number }>("flows.json");
/** The end of the range the flows were read over. */
export const NOW = SERVED.to_ms;
const ACCOUNT = "111122223333", REGION = "us-east-1";
/** A queue's key as the server makes it from an SQS URL. */
export const sqsKey = (name: string) => `${ACCOUNT}/${REGION}/${name}`;

export const TOPIC_KEY = `sns://topic/${ACCOUNT}/${REGION}/orders-topic`;
export const STREAM_KEY = "kinesis://stream/clicks-stream";

/** A queue as /api/flows sends it, with nothing in the range. */
export const queue = (name: string, o: Partial<Flow> = {}): Flow => ({
  key: sqsKey(name), queue: name, name, url: null, account: ACCOUNT, region: REGION, lastSeen: NOW - 30_000,
  sent: 0, received: 0, deleted: 0, visibilityChanges: 0, producers: [], consumers: [], avgBytes: null, dlq: null,
  kind: "queue", dlqOf: null, arrived: 0, via: [], ...o,
});

const RMQ = "amqp://rabbitmq:5672/%2F/";
const EXTRA: Flow[] = [
  queue("orders", {
    sent: 24, received: 30, deleted: 21, producers: [{ name: "trailbeam-demo-py-producer", n: 24, lambda: false }],
    consumers: [{ name: "trailbeam-demo-py-consumer", n: 30, lambda: false }], dlq: { name: "orders-dlq", received: 3 },
  }),
  queue("orders-dlq", { received: 3, deleted: 3, consumers: [{ name: "trailbeam-demo-py-consumer", n: 3, lambda: false }], dlqOf: sqsKey("orders") }),
  queue("rmq-orders", {
    key: `${RMQ}rmq-orders`, url: `${RMQ}rmq-orders`, account: null, region: null,
    sent: 12, received: 12, deleted: 12, producers: [{ name: "rmq-publisher", n: 12, lambda: false }], consumers: [{ name: "rmq-worker", n: 12, lambda: false }],
    dlq: { name: "rmq-orders-dlq", received: 0 },
  }),
  queue("rmq-orders-dlq", { key: `${RMQ}rmq-orders-dlq`, url: `${RMQ}rmq-orders-dlq`, account: null, region: null }),
];

/** The server's flows for the QV-918 mix: orders-from-sns, its DLQ, orders-topic, refunds and clicks-stream. */
export const SERVED_FLOWS: Flow[] = SERVED.flows;
export const FLOWS: Flow[] = [...SERVED_FLOWS, ...EXTRA];
export const CAUSES: CausePage = json<CausePage>("causes.json");

const NOW_SERVED = json<{ queues: Record<string, InQueueView> }>("now.json").queues;
const empty = (): InQueueView => ({
  nowMs: NOW, config: { visibilityTimeoutS: null, retentionS: null, maxReceiveCount: null, dlq: null, arn: null, visibilityKnown: false },
  held: [], capped: false, instrumented: { visible: 0, inFlight: 0 }, totals: null, uninstrumented: null, notSeenOnDlq: [], seenOnDlq: 0,
  deleted: [], producers: [],
});
/** GET /api/queues/now's answers, by key: the queues only (a topic or stream has no /now). */
export const NOW_VIEWS: Record<string, InQueueView> = {
  ...NOW_SERVED,
  [sqsKey("orders")]: { ...empty(), seenOnDlq: 3 },
  [sqsKey("orders-dlq")]: empty(),
  [`${RMQ}rmq-orders`]: empty(),
  [`${RMQ}rmq-orders-dlq`]: empty(),
};

export const TOPIC_SERIES = json<TopicSeriesResponse>("topic-series.json");
export const STREAM_SERIES = json<StreamSeriesResponse>("stream-series.json");
/** GET /api/queues/orders-topic/series: an old /queue link to the topic. found false, the topic in `others`. */
export const QUEUE_SERIES_ORDERS_TOPIC = json<{ found: boolean; others: { kind: "queue" | "topic" | "stream"; key: string; name: string }[] }>("queue-series-orders-topic.json");

/* The mix blocks no shard. clicks-stream with a record blocking a second shard, in the server's shapes, for the stream
   page's Blocked shards: the one part of this fixture written by hand. */
const shard0 = STREAM_SERIES.shards[0];
export const STREAM_BLOCKED: StreamSeriesResponse = {
  ...STREAM_SERIES,
  series: STREAM_SERIES.series.map((b, i, all) => (i === all.length - 4 ? { ...b, newly_blocked: 1 } : b)),
  shards: [...STREAM_SERIES.shards, { ...shard0, shard: "shardId-000000000002", put: 6, processed: 2, retries: 3, last_ms: NOW - 30_000, state: "blocked" }],
  blocked: [{ shard: "shardId-000000000002", function: shard0.function, message_id: "~kinesis~clicks-stream~49655841", sequence_number: "49655000000000000000000000000000000005841", failed_in_a_row: 3, since_ms: NOW - 13 * 60_000, error_type: "KeyError", later_not_processed: 4 }],
};
