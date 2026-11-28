'use strict';
// Lambda wrapper with SNS records (contract revision 3.8, section 29): one `sns.deliver` receive before the handler
// and one `sns.outcome` after it, per `aws:sns` record. The same cases as python/tests/test_aws_lambda_sns.py.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const { BatchSpanProcessor, InMemorySpanExporter } = require('@opentelemetry/sdk-trace-base');

const trailbeam = require('../src/index');
const { snsRecords } = require('../src/lambda');

const FIXTURES = path.join(__dirname, '..', '..', 'python', 'tests', 'fixtures');
const DOCS = JSON.parse(fs.readFileSync(path.join(FIXTURES, 'aws_docs_sns_event.json'), 'utf8')).event;
const TOPIC_ARN = 'arn:aws:sns:us-east-1:123456789012:sns-lambda';
const SUB_ARN = `${TOPIC_ARN}:21be56ed-a058-49f5-8c98-aedd2564c486`;
const MID = '95df01b4-ee98-5cb9-9903-4c221d41eb5e';
const KEY = 'example-key-0123456789abcdef';
const clone = (x) => JSON.parse(JSON.stringify(x));
const ctx = (awsRequestId = 'req-1', functionName = 'orders-fn') => ({ awsRequestId, functionName });

function wrapped(fn, options = {}) {
  // BatchSpanProcessor, as in production: the receive must be flushed before the handler runs
  const exporter = new InMemorySpanExporter();
  const spanProcessor = new BatchSpanProcessor(exporter, { scheduledDelayMillis: 60000 });
  const handler = trailbeam.wrapHandler(fn, { receiptHashKey: KEY, spanProcessor, ...options });
  return { handler, spans: () => exporter.getFinishedSpans() };
}

function event(sns = {}) {
  const e = clone(DOCS);
  Object.assign(e.Records[0].Sns, sns);
  return e;
}

function withEnv(t, name, value) {
  const saved = process.env[name];
  process.env[name] = value;
  t.after(() => { if (saved === undefined) delete process.env[name]; else process.env[name] = saved; });
}

const ns = ([s, n]) => BigInt(s) * 1000000000n + BigInt(n);

test('the documented event gets a delivery before the handler and an outcome after', async (t) => {
  withEnv(t, 'AWS_LAMBDA_LOG_STREAM_NAME', '2026/11/28/[$LATEST]abc');
  const seen = [];
  const w = wrapped(async () => { seen.push(...w.spans().map((s) => s.name)); return 'ok'; });
  assert.strictEqual(await w.handler(clone(DOCS), ctx()), 'ok');
  assert.deepStrictEqual(seen, ['trailbeam receive']); // flushed before the handler
  const [rec, out] = w.spans();
  const r = { ...rec.attributes };
  const o = { ...out.attributes };
  assert.deepStrictEqual(r, {
    'trailbeam.schema_version': 3, 'trailbeam.kind': 'sns.deliver', 'trailbeam.source': 'lambda',
    'messaging.system.name': 'aws.sns', 'messaging.operation.type': 'receive',
    'messaging.operation.name': 'LambdaEvent', 'messaging.client.id': '2026/11/28/[$LATEST]abc',
    'process.pid': process.pid, 'messaging.destination.name': 'sns-lambda', 'trailbeam.start_observed': false,
    'trailbeam.order.scope': r['trailbeam.order.scope'], 'trailbeam.order.returned': r['trailbeam.order.returned'],
    'messaging.message.id': MID, 'aws.sns.topic.arn': TOPIC_ARN, 'trailbeam.sns.subscription_arn': SUB_ARN,
    'trailbeam.sns.message_id': MID, 'trailbeam.sns.topic_arn': TOPIC_ARN,
    'trailbeam.sns.timestamp_ms': 1546433107000,
    'faas.name': 'orders-fn', 'faas.invocation_id': 'req-1',
  });
  assert.strictEqual(rec.name, 'trailbeam receive');
  assert.strictEqual(ns(rec.startTime), ns(rec.endTime));
  assert.strictEqual(out.name, 'trailbeam outcome');
  assert.strictEqual(ns(out.startTime), ns(out.endTime));
  assert.ok(ns(out.endTime) >= ns(rec.endTime));
  assert.deepStrictEqual([o['trailbeam.kind'], o['messaging.operation.type'], o['trailbeam.outcome'], o['messaging.system.name']],
    ['sns.outcome', 'process', 'success', 'aws.sns']);
  assert.strictEqual(o['trailbeam.order.issued'], o['trailbeam.order.returned']);
  assert.ok(o['trailbeam.order.returned'] > r['trailbeam.order.returned']);
  assert.deepStrictEqual([o['messaging.message.id'], o['aws.sns.topic.arn'], o['faas.invocation_id'], o['trailbeam.sns.subscription_arn']],
    [MID, TOPIC_ARN, 'req-1', SUB_ARN]);
  // 29.2: the outcome carries none of 21.3's join fields, and no start_observed
  for (const k of ['trailbeam.sns.message_id', 'trailbeam.sns.topic_arn', 'trailbeam.sns.timestamp_ms', 'trailbeam.start_observed']) {
    assert.ok(!(k in o), k);
  }
  // Nothing an SQS record has: no queue URL, receipt hash, receive count or batch fields
  for (const a of [r, o]) {
    assert.deepStrictEqual(Object.keys(a).filter((k) => /^(aws\.sqs|trailbeam\.receipt|trailbeam\.receive_count|trailbeam\.batch)/.test(k)), []);
  }
  // The message, its subject and the signature are never exported
  const text = JSON.stringify([r, o]);
  assert.ok(!text.includes('Hello from SNS') && !text.includes('TestInvoke'));
});

test('a thrown error is failed_exception and is thrown again', async () => {
  const fail = async () => { throw new TypeError('card 4111 1111 1111 1111 declined'); };
  let w = wrapped(fail);
  await assert.rejects(w.handler(event(), ctx()), TypeError);
  let o = w.spans().at(-1).attributes;
  assert.deepStrictEqual([o['trailbeam.outcome'], o['trailbeam.error_type']], ['failed_exception', 'TypeError']);
  assert.ok(!('trailbeam.error_message' in o)); // error text is off unless the topic is listed
  w = wrapped(fail, { capture: { errorQueues: ['sns-lambda'] } });
  await assert.rejects(w.handler(event(), ctx()), TypeError);
  o = w.spans().at(-1).attributes;
  assert.ok(o['trailbeam.error_message'].includes('declined'));
  assert.ok(!o['trailbeam.error_message'].includes('4111 1111 1111 1111')); // redacted (section 15.3)
});

test('a callback-style handler that fails is failed_exception', async () => {
  const w = wrapped((e, c, cb) => cb(new RangeError('no')));
  await assert.rejects(w.handler(event(), ctx()), RangeError);
  assert.strictEqual(w.spans().at(-1).attributes['trailbeam.error_type'], 'RangeError');
});

test('batchItemFailures mean nothing to an SNS trigger', async () => {
  const w = wrapped(async () => ({ batchItemFailures: [{ itemIdentifier: MID }] }));
  await w.handler(event(), ctx());
  assert.strictEqual(w.spans().at(-1).attributes['trailbeam.outcome'], 'success');
  assert.ok(!('trailbeam.batch.reported_failure_count' in w.spans().at(-1).attributes));
});

test('the publish ID is read from the message attributes', async () => {
  const pid = '5f0c1b9e-2a33-4c1d-9d1e-6b1f3c2a4e10';
  let w = wrapped(async () => undefined);
  await w.handler(event({ MessageAttributes: { 'trailbeam.publish_id': { Type: 'String', Value: pid } } }), ctx());
  assert.strictEqual(w.spans()[0].attributes['trailbeam.sns.publish_id'], pid);
  assert.ok(!('trailbeam.sns.publish_id' in w.spans()[1].attributes));
  for (const bad of [{ Type: 'Binary', Value: pid }, { Type: 'String', Value: 'not valid!' }]) {
    w = wrapped(async () => undefined);
    await w.handler(event({ MessageAttributes: { 'trailbeam.publish_id': bad } }), ctx());
    assert.ok(!('trailbeam.sns.publish_id' in w.spans()[0].attributes));
  }
});

for (const change of [{ MessageId: '' }, { TopicArn: 'not-an-arn' }, { Type: 'SubscriptionConfirmation' }]) {
  test(`a record without a valid message ID and topic gets no span: ${JSON.stringify(change)}`, async () => {
    const calls = [];
    const w = wrapped(async (e) => { calls.push(e); });
    await w.handler(event(change), ctx());
    assert.strictEqual(calls.length, 1);
    assert.deepStrictEqual(w.spans(), []);
  });
}

test('a subscription ARN of another topic is not recorded', async () => {
  const e = event();
  e.Records[0].EventSubscriptionArn = 'arn:aws:sns:us-east-1:123456789012:other:21be56ed';
  const w = wrapped(async () => undefined);
  await w.handler(e, ctx());
  assert.ok(!('trailbeam.sns.subscription_arn' in w.spans()[0].attributes));
});

const SUB_VECTORS = JSON.parse(fs.readFileSync(path.join(__dirname, '..', '..', 'contract', 'span-contract-vectors.json'),
  'utf8')).sns.subscription_arns;
const subValue = (v) => (v !== null && typeof v === 'object' ? v.prefix + v.repeat.repeat(v.times) : v);

// Contract vectors, section 29.1 (QV-845): a long, control-character or other-topic EventSubscriptionArn is left off
// both spans, and the delivery is still recorded; a valid one is kept verbatim. A lone surrogate (JSON.parse of
// "\ud800" gives one) is not a letter, digit or '-' either, so it never reaches the proto exporter.
const SUB_CASES = [...SUB_VECTORS.cases, { name: 'a lone surrogate', subscription_arn: `${TOPIC_ARN}:\ud800`, valid: false }];
for (const c of SUB_CASES) {
  test(`subscription ARN: ${c.name}`, async () => {
    assert.strictEqual(DOCS.Records[0].Sns.TopicArn, SUB_VECTORS.topic_arn);
    const e = event();
    e.Records[0].EventSubscriptionArn = subValue(c.subscription_arn);
    const w = wrapped(async () => undefined);
    await w.handler(e, ctx());
    const spans = w.spans();
    assert.deepStrictEqual(spans.map((s) => s.attributes['trailbeam.kind']), ['sns.deliver', 'sns.outcome']);
    for (const s of spans) {
      assert.strictEqual(s.attributes['trailbeam.sns.subscription_arn'], c.valid ? c.subscription_arn : undefined);
    }
  });
}

test('a timeout leaves a delivery without an outcome', async () => {
  const w = wrapped(() => new Promise(() => {}));
  w.handler(event(), ctx());
  await new Promise((r) => setTimeout(r, 50));
  assert.deepStrictEqual(w.spans().map((s) => s.attributes['trailbeam.kind']), ['sns.deliver']);
});

test('snsRecords reads only aws:sns records', () => {
  assert.deepStrictEqual(snsRecords(null), []);
  assert.deepStrictEqual(snsRecords({ Records: [{ eventSource: 'aws:sqs', messageId: 'm' }] }), []);
  const [[record, fields]] = snsRecords(clone(DOCS));
  assert.strictEqual(record.EventSource, 'aws:sns');
  assert.deepStrictEqual(fields, { 'trailbeam.sns.message_id': MID, 'trailbeam.sns.topic_arn': TOPIC_ARN, 'trailbeam.sns.timestamp_ms': 1546433107000 });
});
