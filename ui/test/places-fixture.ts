/*
  QV-925: the QV-918 span mix (qv918-gen-spans.py) as GET /api/flows, GET /api/causes and GET /api/queues/now answer it
  once QV-924 adds the QV-922 §12.1 fields: queues, the orders-topic topic with a queue and a function subscribed, the
  clicks-stream stream, and the dead-letter queues. Built by hand to the §12 shapes until the server sends them; the
  tests and the screenshot harness both read it.
*/
import type { Flow } from "../src/queue/selfhosted.ts";
import type { CauseGroup, CausePage } from "../src/causes/types.ts";
import type { InQueueView } from "../src/model/in-queue.ts";

export const NOW = Date.UTC(2026, 11, 4, 23, 15, 0);
const ACCOUNT = "111122223333", REGION = "us-east-1";
const sqs = (name: string) => `https://sqs.${REGION}.amazonaws.com/${ACCOUNT}/${name}`;

const queue = (name: string, o: Partial<Flow> = {}): Flow => ({
  key: sqs(name), queue: name, name, url: sqs(name), account: ACCOUNT, region: REGION, lastSeen: NOW - 30_000,
  sent: 0, received: 0, deleted: 0, visibilityChanges: 0, producers: [], consumers: [], avgBytes: 240, dlq: null,
  kind: "queue", dlqOf: null, arrived: 0, via: [], ...o,
});

export const TOPIC_KEY = `sns://topic/${ACCOUNT}/${REGION}/orders-topic`;
export const STREAM_KEY = "kinesis://stream/clicks-stream";

export const FLOWS: Flow[] = [
  queue("orders-from-sns", {
    received: 42, deleted: 35, arrived: 42, consumers: [{ name: "fulfilment-dotnet", n: 42, lambda: false }],
    via: [{ topic: "orders-topic", key: TOPIC_KEY, n: 42, publishers: [{ name: "checkout-java", n: 30 }] }],
    dlq: { name: "orders-from-sns-dlq", received: 5 },
  }),
  queue("orders-from-sns-dlq", { received: 5, deleted: 0, consumers: [{ name: "fulfilment-dotnet", n: 5, lambda: false }], dlqOf: sqs("orders-from-sns") }),
  {
    key: TOPIC_KEY, queue: "orders-topic", name: "orders-topic", url: null, account: ACCOUNT, region: REGION, lastSeen: NOW - 20_000,
    sent: 0, received: 0, deleted: 0, visibilityChanges: 0, producers: [{ name: "checkout-java", n: 30, lambda: false }], consumers: [], avgBytes: 310, dlq: null,
    kind: "topic", dlqOf: null, arrived: 0, via: [],
    topic: {
      published: 30, publishers: [{ name: "checkout-java", n: 30 }], failedNow: false,
      subscriptions: [
        { id: "orders-from-sns", kind: "queue", name: "orders-from-sns", key: sqs("orders-from-sns"), delivered: 30, attempts: 30, processed: 0, failed: 0, probablyDropped: 0, lastMs: NOW - 60_000 },
        { id: "notify-fn-go", kind: "function", name: "notify-fn-go", key: null, delivered: 30, attempts: 34, processed: 26, failed: 4, probablyDropped: 0, lastMs: NOW - 70_000 },
      ],
    },
  },
  queue("orders", {
    sent: 24, received: 30, deleted: 21, producers: [{ name: "trailbeam-demo-py-producer", n: 24, lambda: false }],
    consumers: [{ name: "trailbeam-demo-py-consumer", n: 30, lambda: false }], dlq: { name: "orders-dlq", received: 3 },
  }),
  queue("orders-dlq", { received: 3, deleted: 3, consumers: [{ name: "trailbeam-demo-py-consumer", n: 3, lambda: false }] }),
  {
    key: STREAM_KEY, queue: "clicks-stream", name: "clicks-stream", url: null, account: ACCOUNT, region: REGION, lastSeen: NOW - 15_000,
    sent: 0, received: 40, deleted: 0, visibilityChanges: 0, producers: [{ name: "clicks-go", n: 36, lambda: false }],
    consumers: [{ name: "stream-fn-java", n: 40, lambda: true }], avgBytes: 120, dlq: null, kind: "stream", dlqOf: null, arrived: 0, via: [],
    stream: {
      put: 36, putFailed: 3, putFailedNow: 1, putOkNow: 4, putErrors: [{ code: "ProvisionedThroughputExceededException", n: 3, lastMs: NOW - 300_000 }],
      attempts: 40, retries: 4, processed: 36, willBeRetried: 0, blocking: 0, notDeliveredOld: 0, shardsSeen: 2,
    },
  },
  queue("refunds", {
    sent: 18, received: 21, deleted: 6, producers: [{ name: "checkout-java", n: 18, lambda: false }], consumers: [{ name: "refunds-fn", n: 21, lambda: true }],
  }),
  {
    ...queue("rmq-orders"), key: "amqp://rabbitmq:5672/%2F/rmq-orders", url: "amqp://rabbitmq:5672/%2F/rmq-orders", account: null, region: null,
    sent: 12, received: 12, deleted: 12, producers: [{ name: "rmq-publisher", n: 12, lambda: false }], consumers: [{ name: "rmq-worker", n: 12, lambda: false }],
    dlq: { name: "rmq-orders-dlq", received: 0 },
  },
  { ...queue("rmq-orders-dlq"), key: "amqp://rabbitmq:5672/%2F/rmq-orders-dlq", url: "amqp://rabbitmq:5672/%2F/rmq-orders-dlq", account: null, region: null },
];

const group = (queue: string, o: Partial<CauseGroup>): CauseGroup => ({
  id: `${queue}-cause`, key: "k", kind: "exc", signature: "s", label: "Handler failed", basis: "spans", inferred: false, why: null,
  queue, queueKey: sqs(queue), consumer: "", outcome: "stuck", count: 1, counts: { stuck: 1, dead_lettered: 0, filtered: 0 }, dlqInferred: 0,
  firstMs: NOW - 40 * 60_000, lastMs: NOW - 2 * 60_000, times: [NOW - 40 * 60_000, NOW - 2 * 60_000], tenants: [], sampleError: null,
  sampleMid: `${queue}-m1`, examples: [`${queue}-m1`], earlier: [], retrying: 0, versions: [], ...o,
});

export const CAUSES: CausePage = {
  older_than_s: 300, from_ms: NOW - 3_600_000, to_ms: NOW, capped: false, read_limit: 5000, total: 22, in_dead_letter_queue: 5,
  groups: [
    group("orders-from-sns", { label: "Not deleted after receive in fulfilment-dotnet", consumer: "fulfilment-dotnet", count: 2, counts: { stuck: 2, dead_lettered: 0, filtered: 0 } }),
    group("orders-from-sns", { id: "ofs-dlq", label: "Moved to orders-from-sns-dlq", consumer: "fulfilment-dotnet", outcome: "dead_lettered", count: 5, counts: { stuck: 0, dead_lettered: 5, filtered: 0 } }),
    group("refunds", { label: "KeyError in refunds-fn", consumer: "refunds-fn", count: 12, counts: { stuck: 12, dead_lettered: 0, filtered: 0 }, lastMs: NOW - 60_000 }),
  ],
  dead_letter_queues: [], cause: null, listed: 0, messages: [],
};

const view = (o: Partial<InQueueView> = {}): InQueueView => ({
  nowMs: NOW, config: { visibilityTimeoutS: 30, retentionS: null, maxReceiveCount: 3, dlq: null, arn: null, visibilityKnown: false },
  held: [], capped: false, instrumented: { visible: 0, inFlight: 0 }, totals: null, uninstrumented: null, notSeenOnDlq: [], seenOnDlq: 0,
  deleted: [], producers: [], ...o,
});

/** GET /api/queues/now's answers, by key: the queues only (a topic or stream has no /now). */
export const NOW_VIEWS: Record<string, InQueueView> = {
  [sqs("orders-from-sns")]: view({ config: { visibilityTimeoutS: 30, retentionS: null, maxReceiveCount: 3, dlq: "orders-from-sns-dlq", arn: null, visibilityKnown: true } }),
  [sqs("orders-from-sns-dlq")]: view(),
  [sqs("orders")]: view({ seenOnDlq: 3, config: { visibilityTimeoutS: 30, retentionS: null, maxReceiveCount: 3, dlq: "orders-dlq", arn: null, visibilityKnown: true } }),
  [sqs("orders-dlq")]: view(),
  [sqs("refunds")]: view(),
  "amqp://rabbitmq:5672/%2F/rmq-orders": view(),
  "amqp://rabbitmq:5672/%2F/rmq-orders-dlq": view(),
};
