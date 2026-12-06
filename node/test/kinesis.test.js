'use strict';
// Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): the KinesisClient hook's `trailbeam
// put_record` per PutRecord / PutRecords entry, and the Lambda wrapper's `kinesis.receive` before the handler and
// `kinesis.outcome` after it per `aws:kinesis` record, with Lambda's checkpoint rule. Shared vectors:
// contract/span-contract-kinesis-vectors.json, which python/tests/test_kinesis.py checks too.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const api = require('@opentelemetry/api');
const { AsyncLocalStorageContextManager } = require('@opentelemetry/context-async-hooks');
const { BatchSpanProcessor, InMemorySpanExporter } = require('@opentelemetry/sdk-trace-base');
const Kinesis = require('@aws-sdk/client-kinesis');

const trailbeam = require('../src/index');
const kinesis = require('../src/kinesis');
const capture = require('../src/capture');
const { memoryExporter } = require('./helpers');

api.context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const ROOT = path.join(__dirname, '..', '..');
const VECTORS = JSON.parse(fs.readFileSync(path.join(ROOT, 'contract', 'span-contract-kinesis-vectors.json'), 'utf8'));
const DOCS = JSON.parse(fs.readFileSync(path.join(ROOT, 'python', 'tests', 'fixtures', 'aws_docs_kinesis_event.json'), 'utf8')).event;
const ARN = 'arn:aws:kinesis:us-east-2:123456789012:stream/lambda-stream';
const [S1, S2] = DOCS.Records.map((r) => r.kinesis.sequenceNumber);
const KEY = 'unit-test-key-0123456789';
const clone = (x) => JSON.parse(JSON.stringify(x));
const ctx = (awsRequestId = 'req-1', functionName = 'orders-fn') => ({ awsRequestId, functionName });

// ---- the producer: PutRecord / PutRecords (K3) ------------------------------------------------------------------

/** A KinesisClient that never touches the network: `respond(operation, input)` returns the output or throws. */
function stubKinesis(respond) {
  const client = new Kinesis.KinesisClient({
    region: 'us-east-1',
    endpoint: 'http://localhost:4567',
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    maxAttempts: 1,
  });
  const calls = [];
  client.middlewareStack.add((next, context) => async (args) => {
    const operation = context.commandName.replace(/Command$/, '');
    calls.push({ operation, input: args.input });
    const output = await respond(operation, args.input);
    return { output: { $metadata: { httpStatusCode: 200 }, ...output }, response: {} };
  }, { step: 'initialize', priority: 'low', name: 'testKinesisStubResponder' });
  return { client, calls };
}

function setup(t, respond, bodyQueues = []) {
  const { exporter, spanProcessor } = memoryExporter();
  trailbeam.install({ receiptHashKey: KEY, spanProcessor, capture: { bodyQueues } });
  const { client, calls } = stubKinesis(respond);
  trailbeam.instrument(client);
  t.after(() => trailbeam.uninstall());
  return { client, calls, spans: () => exporter.getFinishedSpans().filter((s) => s.instrumentationScope.name === 'trailbeam') };
}

/** The vector's request as the SDK takes it: Data as bytes. */
function request(c) {
  const req = clone(c.request);
  if ('data_b64' in req) {
    req.Data = new Uint8Array(Buffer.from(req.data_b64, 'base64'));
    delete req.data_b64;
  }
  if (typeof req.Data === 'string') req.Data = new Uint8Array(Buffer.from(req.Data, 'utf8'));
  if ('records_repeat' in c) req.Records = Array.from({ length: c.records_repeat }, () => clone(req.Records[0]));
  for (const r of req.Records || []) r.Data = new Uint8Array(Buffer.from(r.Data, 'utf8'));
  return req;
}

const COMMANDS = { PutRecord: Kinesis.PutRecordCommand, PutRecords: Kinesis.PutRecordsCommand };
const PUT = VECTORS.put_record;

for (const c of PUT.cases) {
  test(`put_record vector: ${c.name}`, async (t) => {
    const { client, spans } = setup(t, (op) => {
      assert.strictEqual(op, c.operation);
      if (c.error) throw Object.assign(new Error(c.error), { name: c.error });
      return clone(c.response);
    }, c.capture ? c.capture.body_queues : []);
    const input = request(c);
    const before = request(c);
    const cmd = new COMMANDS[c.operation](input);
    if (c.error) await assert.rejects(client.send(cmd), (e) => e.name === c.error);
    else await client.send(cmd);
    assert.deepStrictEqual(input, before); // the request is never changed
    const got = spans();
    const count = c.span_count === undefined ? c.spans.length : c.span_count;
    assert.strictEqual(got.length, count, JSON.stringify(got.slice(0, 3).map((s) => s.attributes)));
    const captureOn = Boolean(c.capture);
    const pick = (a, want) => Object.fromEntries(Object.keys(want).map((k) => [k, a[k] === undefined ? null : a[k]]));
    got.forEach((s, i) => {
      const want = c.spans[i] || {};
      assert.strictEqual(s.name, 'trailbeam put_record');
      const a = s.attributes;
      assert.deepStrictEqual(pick(a, want), want);
      assert.deepStrictEqual(pick(a, c.every_span || {}), c.every_span || {});
      for (const k of PUT.present) assert.ok(k in a, `${k} missing`);
      const absent = PUT.absent.filter((k) => !(captureOn && k === 'trailbeam.body')); // K6: the partition key never
      for (const k of absent) assert.ok(!(k in a), `${k} present`);
      assert.ok(a['trailbeam.order.issued'] < a['trailbeam.order.returned']);
    });
  });
}

test('a PutRecords call gets spans for its first 500 entries only (K3)', () => {
  const config = new capture.Config({});
  const input = { StreamName: 'orders', Records: Array(100000).fill({ Data: new Uint8Array(1), PartitionKey: 'k' }) };
  // a call Kinesis rejected whole gets one span, not 500 identical ones (QV-911)
  const got = kinesis.putRecordAttrs(config, 'PutRecords', input, undefined, 'ValidationException');
  assert.strictEqual(got.length, 1);
  assert.strictEqual(got[0]['trailbeam.kinesis.entry_index'], 0);
  assert.strictEqual(got[0]['trailbeam.kinesis.entries_dropped'], 99999);
  assert.strictEqual(got[0]['trailbeam.error_code'], 'ValidationException');
  const failed500 = kinesis.putRecordAttrs(config, 'PutRecords', { StreamName: 'orders', Records: Array(500).fill({}) },
    undefined, 'AccessDeniedException');
  assert.strictEqual(failed500.length, 500);
  // an emulator that answers more than 500 entries gets 500 spans
  const ok = { ShardId: 'shardId-000000000000', SequenceNumber: '1' };
  const big = kinesis.putRecordAttrs(config, 'PutRecords', { StreamName: 'orders', Records: Array(501).fill({}) },
    { Records: Array(501).fill(ok) }, undefined);
  assert.strictEqual(big.length, kinesis.MAX_PUT_ENTRIES);
  assert.strictEqual(big.length, 500);
  assert.deepStrictEqual(big.map((a) => a['trailbeam.kinesis.entry_index']), [...Array(500).keys()]);
  assert.ok(big.every((a) => a['trailbeam.kinesis.entries_dropped'] === 1));
  const five = kinesis.putRecordAttrs(config, 'PutRecords', { StreamName: 'orders', Records: Array(500).fill({}) },
    { Records: Array(500).fill(ok) }, undefined);
  assert.strictEqual(five.length, 500);
  assert.ok(!('trailbeam.kinesis.entries_dropped' in five[0]));
});

test('a call that threw without a service error code fails every entry with the error type', async (t) => {
  const { client, spans } = setup(t, () => { throw new TypeError('socket hang up'); });
  await assert.rejects(client.send(new Kinesis.PutRecordsCommand({
    StreamName: 's', Records: [{ Data: new Uint8Array([97]), PartitionKey: '1' }],
  })));
  const [s] = spans();
  assert.deepStrictEqual([s.attributes['trailbeam.result'], s.attributes['trailbeam.error_code']], ['failed', 'TypeError']);
});

test('other Kinesis operations have no span', async (t) => {
  const { client, spans } = setup(t, () => ({ Records: [] }));
  await client.send(new Kinesis.GetRecordsCommand({ ShardIterator: 'x' }));
  assert.deepStrictEqual(spans(), []);
});

// ---- the Lambda wrapper (K4, K5) ----------------------------------------------------------------------------------

function wrapped(fn, options = {}) {
  // BatchSpanProcessor, as in production: the receives must be flushed before the handler runs
  const exporter = new InMemorySpanExporter();
  const spanProcessor = new BatchSpanProcessor(exporter, { scheduledDelayMillis: 60000 });
  const handler = trailbeam.wrapHandler(fn, { receiptHashKey: KEY, spanProcessor, ...options });
  return { handler, spans: () => exporter.getFinishedSpans(), attrs: (name) => exporter.getFinishedSpans().filter((s) => s.name === name).map((s) => ({ ...s.attributes })) };
}

function withEnv(t, name, value) {
  const saved = process.env[name];
  process.env[name] = value;
  t.after(() => { if (saved === undefined) delete process.env[name]; else process.env[name] = saved; });
}

for (const c of VECTORS.lambda_records) {
  test(`lambda record vector: ${c.name}`, async () => {
    const w = wrapped(async () => undefined);
    await w.handler({ Records: [clone(c.record)] }, ctx());
    const got = w.attrs('trailbeam receive');
    if (c.want === null) {
      assert.deepStrictEqual(w.spans(), []);
      return;
    }
    assert.strictEqual(got.length, 1);
    assert.deepStrictEqual(Object.fromEntries(Object.keys(c.want).map((k) => [k, got[0][k] ?? null])), c.want);
  });
}

for (const c of VECTORS.outcomes) {
  test(`checkpoint vector: ${c.name}`, () => {
    const report = c.report_batch_item_failures !== undefined ? c.report_batch_item_failures : true;
    const got = kinesis.decideOutcomes(c.batch, c.result === undefined ? undefined : c.result, report, Boolean(c.thrown));
    assert.deepStrictEqual(got, c.want);
  });
}

test('the documented event gets receives before the handler and outcomes after', async (t) => {
  withEnv(t, 'AWS_LAMBDA_LOG_STREAM_NAME', '2026/11/28/[$LATEST]abc');
  const seen = [];
  const answer = { batchItemFailures: [{ itemIdentifier: S1 }] };
  const w = wrapped(async () => { seen.push(...w.spans().map((s) => s.name)); return answer; });
  assert.deepStrictEqual(await w.handler(clone(DOCS), ctx()), answer);
  assert.deepStrictEqual(seen, ['trailbeam receive', 'trailbeam receive']); // flushed before the handler
  const spans = w.spans();
  const [r1, r2, o1, o2] = spans.map((s) => ({ ...s.attributes }));
  assert.deepStrictEqual(r1, {
    'trailbeam.schema_version': 4, 'trailbeam.kind': 'kinesis.receive', 'trailbeam.source': 'lambda',
    'messaging.system.name': 'aws.kinesis', 'messaging.operation.type': 'receive',
    'messaging.operation.name': 'LambdaEvent', 'messaging.client.id': '2026/11/28/[$LATEST]abc',
    'process.pid': process.pid, 'messaging.destination.name': 'lambda-stream', 'trailbeam.start_observed': false,
    'trailbeam.order.scope': r1['trailbeam.order.scope'], 'trailbeam.order.returned': r1['trailbeam.order.returned'],
    'messaging.message.id': `shardId-000000000006:${S1}`, 'trailbeam.kinesis.stream_arn': ARN,
    'trailbeam.kinesis.shard_id': 'shardId-000000000006', 'trailbeam.kinesis.sequence_number': S1,
    'trailbeam.kinesis.arrival_timestamp_ms': 1545084650987,
    'faas.name': 'orders-fn', 'faas.invocation_id': 'req-1', 'trailbeam.batch.size': 2, 'trailbeam.batch.index': 0,
    'messaging.message.body.size': 22, 'trailbeam.body.capture_status': 'off',
  });
  assert.strictEqual(r2['trailbeam.batch.index'], 1);
  assert.strictEqual(r2['trailbeam.kinesis.sequence_number'], S2);
  assert.deepStrictEqual(spans[0].startTime, spans[0].endTime);
  // The first record failed: Lambda resumes the shard from it, and delivers the second again (K5)
  assert.deepStrictEqual(
    [o1['trailbeam.kind'], o1['messaging.operation.type'], o1['trailbeam.outcome'], o1['trailbeam.kinesis.retry']],
    ['kinesis.outcome', 'process', 'failed_reported', 'from_this_record'],
  );
  assert.deepStrictEqual([o2['trailbeam.outcome'], o2['trailbeam.kinesis.retry']], ['success', 'after_earlier_failure']);
  assert.strictEqual(o1['trailbeam.order.issued'], o1['trailbeam.order.returned']);
  assert.ok(o1['trailbeam.order.returned'] > r1['trailbeam.order.returned']);
  assert.ok(!('trailbeam.start_observed' in o1) && !('trailbeam.kinesis.arrival_timestamp_ms' in o1));
  for (const a of [r1, r2, o1, o2]) { // nothing an SQS record has; no data without capture
    assert.deepStrictEqual(Object.keys(a).filter((k) => /^(aws\.sqs|trailbeam\.receipt|trailbeam\.receive_count)/.test(k)), []);
    assert.ok(!('trailbeam.body' in a) && !('trailbeam.kinesis.partition_key' in a));
  }
});

test('data is decoded only with capture on', async () => {
  const off = wrapped(async () => undefined);
  await off.handler(clone(DOCS), ctx());
  assert.ok(!('trailbeam.body' in off.attrs('trailbeam receive')[0]));
  const on = wrapped(async () => undefined, { capture: { bodyQueues: ['lambda-stream'] } });
  await on.handler(clone(DOCS), ctx());
  const a = on.attrs('trailbeam receive')[0];
  assert.deepStrictEqual(
    [a['trailbeam.body'], a['trailbeam.body.capture_status'], a['trailbeam.body.format'], a['messaging.message.body.size']],
    ['Hello, this is a test.', 'captured', 'text', 22],
  );
  assert.ok(!('trailbeam.kinesis.partition_key' in a)); // K6: never exported
});

test('with capture on, data that is not UTF-8 or not base64 is not exported', async () => {
  const e = clone(DOCS);
  e.Records[0].kinesis.data = '//79AA==';
  e.Records[1].kinesis.data = 'not base64!';
  const w = wrapped(async () => undefined, { capture: { bodyQueues: ['*'] } });
  await w.handler(e, ctx());
  const [a, b] = w.attrs('trailbeam receive');
  assert.deepStrictEqual([a['trailbeam.body.capture_status'], a['messaging.message.body.size'], a['trailbeam.body']], ['not_text', 4, undefined]);
  assert.deepStrictEqual([b['trailbeam.body.capture_status'], b['messaging.message.body.size']], ['not_text', undefined]);
});

test('a thrown error fails the batch from its first record and is thrown again', async () => {
  const w = wrapped(async () => { throw new RangeError('bad record'); }, { capture: { errorQueues: ['lambda-stream'] } });
  await assert.rejects(w.handler(clone(DOCS), ctx()), RangeError);
  const [o1, o2] = w.attrs('trailbeam outcome');
  assert.deepStrictEqual([o1, o2].map((o) => [o['trailbeam.outcome'], o['trailbeam.kinesis.retry'], o['trailbeam.error_type']]), [
    ['failed_exception', 'from_this_record', 'RangeError'], ['failed_exception', 'after_earlier_failure', 'RangeError']]);
  assert.strictEqual(o1['trailbeam.error_message'], 'bad record');
});

test('with reportBatchItemFailures off, the response is ignored', async () => {
  const w = wrapped(async () => ({ batchItemFailures: [{ itemIdentifier: S1 }] }), { reportBatchItemFailures: false });
  await w.handler(clone(DOCS), ctx());
  assert.deepStrictEqual(w.attrs('trailbeam outcome').map((o) => o['trailbeam.kinesis.retry']), ['none', 'none']);
});

test('events without stream records are untouched', async () => {
  const w = wrapped(async () => 'same');
  assert.strictEqual(await w.handler({ Records: [{ eventSource: 'aws:dynamodb' }] }, ctx()), 'same');
  assert.deepStrictEqual(w.spans(), []);
});
