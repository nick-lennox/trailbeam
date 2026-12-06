'use strict';
// Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): the AWS SDK v3 hook for PutRecord and
// PutRecords (K3), the record checks and attributes of the Lambda wrapper's `kinesis.receive` and `kinesis.outcome`
// spans (K4, K5), and Lambda's checkpoint rule for a batch of stream records. Python's _kinesis.py does the same.
//
//     const trailbeam = require('trailbeam');
//     const kinesis = trailbeam.instrument(new KinesisClient({}));   // one trailbeam put_record per entry
//
// A stream record is keyed by its stream, shard and sequence number (K2). Its data is read only to count its bytes,
// unless body capture is on for the stream (its name, or `*`, in `capture.bodyQueues`): only then is a Lambda
// record's base64 `data` decoded, and the text it holds captured as an SQS body is (section 15, K6). The hook never
// changes the request.

const api = require('@opentelemetry/api');

const capture = require('./capture');
const contract = require('./contract');
const order = require('./order');
const { Emitter, nowMs, SERVICE_INSTANCE_ID } = require('./emitter');
const { errorCode } = require('./sqs');

const SPAN_PUT_RECORD = 'trailbeam put_record';
contract.KINDS[SPAN_PUT_RECORD] = ['kinesis.put_record', 'send'];
contract.SYSTEMS[SPAN_PUT_RECORD] = 'aws.kinesis';

const SYSTEM_KINESIS = 'aws.kinesis';
const KINESIS_SCHEMA_VERSION = 4;
const KIND_KINESIS_RECEIVE = 'kinesis.receive';
const KIND_KINESIS_OUTCOME = 'kinesis.outcome';

const PUT_OPERATIONS = new Set(['PutRecord', 'PutRecords']);
const KINESIS_CLIENT = 'KinesisClient';
const MIDDLEWARE_NAME = 'trailbeamKinesisMiddleware';
const NO_SEQUENCE = 'NoSequenceNumber'; // an entry accepted without a valid shard ID and sequence number
const STATUS_NOT_TEXT = 'not_text'; // K6: the record's data is not UTF-8 text, so it is not exported

// trailbeam.kinesis.retry on a kinesis.outcome (K5): what Lambda does with this record next.
const RETRY_NONE = 'none'; // checkpointed: Lambda will not deliver it again
const RETRY_FROM_HERE = 'from_this_record'; // the checkpoint: Lambda retries the shard from this record
const RETRY_AFTER = 'after_earlier_failure'; // a record before it in the batch failed: Lambda delivers it again

const {
  OUTCOME_SUCCESS, OUTCOME_FAILED_REPORTED, OUTCOME_FAILED_INVALID_RESPONSE, OUTCOME_FAILED_EXCEPTION,
} = contract;

// Kinesis API patterns (API_PutRecords.html, API_PutRecordsResultEntry.html).
const STREAM_RE = /^[a-zA-Z0-9_.-]{1,128}$/;
const STREAM_ARN_RE = /^arn:aws[a-z-]*:kinesis:[a-z0-9-]{1,32}:[0-9]{12}:stream\/([a-zA-Z0-9_.-]{1,128})$/;
const SHARD_RE = STREAM_RE;
const SEQUENCE_RE = /^(?:0|[1-9][0-9]{0,128})$/;
const ERROR_CODE_RE = /^[A-Za-z0-9_.:#-]{1,128}$/;
const B64_RE = /^[A-Za-z0-9+/]*={0,2}$/;

function debug(what, err) {
  api.diag.debug(`trailbeam: ${what} failed`, err);
}

const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
const validStream = (v) => typeof v === 'string' && STREAM_RE.test(v);
const validShard = (v) => typeof v === 'string' && SHARD_RE.test(v);
const validSequence = (v) => typeof v === 'string' && SEQUENCE_RE.test(v);

/** The stream name of a stream ARN (`arn:aws:kinesis:<region>:<account>:stream/<name>`), else undefined. */
function streamOfArn(arn) {
  const m = typeof arn === 'string' ? STREAM_ARN_RE.exec(arn) : null;
  return m ? m[1] : undefined;
}

/** `messaging.message.id` of a stream record: `<ShardId>:<SequenceNumber>`, the form of a Lambda record's eventID. */
const recordId = (shardId, sequenceNumber) => `${shardId}:${sequenceNumber}`;

/** Sequence numbers compared as numbers (up to 129 digits, no leading zero): by length, then as text. */
const compareSequence = (a, b) => (a.length - b.length) || (a < b ? -1 : a > b ? 1 : 0);

/** [stream name, stream ARN] of a PutRecord(s) request: `StreamName`, else the name in `StreamARN`. */
function streamOf(input) {
  const arn = input.StreamARN;
  const arnName = streamOfArn(arn);
  if (validStream(input.StreamName)) return [input.StreamName, arnName === input.StreamName ? arn : undefined];
  return [arnName, arnName ? arn : undefined];
}

/** The decoded length of base64 text, worked out without decoding it; undefined if it is not base64. */
function b64Size(data) {
  if (data.length % 4 || !B64_RE.test(data)) return undefined;
  const pad = data.endsWith('==') ? 2 : data.endsWith('=') ? 1 : 0;
  return (data.length / 4) * 3 - pad;
}

/** A record's data as bytes: a Uint8Array (the SDK's type) or a string (encoded as UTF-8); else undefined. */
function dataBytes(data) {
  if (data instanceof Uint8Array) return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  if (typeof data === 'string') return Buffer.from(data, 'utf8');
  return undefined;
}

const UTF8 = new TextDecoder('utf-8', { fatal: true });

/**
 * K6: the size of one record's data, and with body capture on for `stream`, its text, captured and redacted as a
 * body is (section 15). `raw`: the bytes a producer put; `b64`: a Lambda record's base64 `data`, decoded only when
 * capture is on. The partition key is never exported (K6).
 */
function dataAttrs(config, stream, raw, b64) {
  const out = {};
  const size = raw !== undefined ? raw.length : (typeof b64 === 'string' ? b64Size(b64) : undefined);
  if (size !== undefined) out['messaging.message.body.size'] = size;
  if (raw === undefined && typeof b64 !== 'string') return out;
  if (!config.bodyOn(stream)) {
    out['trailbeam.body.capture_status'] = capture.STATUS_OFF;
    return out;
  }
  if (raw === undefined) {
    if (size === undefined) {
      out['trailbeam.body.capture_status'] = STATUS_NOT_TEXT;
      return out;
    }
    raw = Buffer.from(b64, 'base64');
  }
  let text;
  try {
    text = UTF8.decode(raw);
  } catch (e) {
    out['trailbeam.body.capture_status'] = STATUS_NOT_TEXT;
    return out;
  }
  let body;
  try {
    body = capture.contentAttrs(config, stream, text, undefined, undefined);
  } catch (e) {
    body = { 'trailbeam.body.capture_status': capture.STATUS_REDACTION_FAILED };
  }
  delete body['messaging.message.body.size']; // the byte count above, the same number
  return Object.assign(out, body);
}

/**
 * K3: the attributes of one trailbeam put_record per entry of a PutRecord or PutRecords request, in entry order,
 * each with `messaging.destination.name`. `callError`: the call failed as a whole, and every entry with it. An entry
 * Kinesis accepted carries its shard ID and sequence number; a failed one its error code and no key. Nothing is
 * emitted for a request without a valid stream name or ARN. Only the first MAX_PUT_ENTRIES entries get spans, each
 * with `trailbeam.kinesis.entries_dropped` when the request has more; when it has more and the call failed as a whole,
 * only the first entry gets one.
 */
// K3: a PutRecords call gets spans for its first 500 entries only, the most Kinesis takes in one call: a longer one is
// rejected whole, and one span per entry would flood the exporter's queue. Such a rejected call gets one span, for its
// first entry: its other spans would all say the same, and a producer that retries it would fill the queue anyway.
const MAX_PUT_ENTRIES = 500;

function putRecordAttrs(config, operation, input, output, callError) {
  if (!PUT_OPERATIONS.has(operation) || !isObject(input)) return [];
  const [stream, arn] = streamOf(input);
  if (stream === undefined) return [];
  let entries;
  let results;
  if (operation === 'PutRecord') {
    entries = [input];
    results = callError === undefined ? [isObject(output) ? output : {}] : undefined;
  } else {
    entries = Array.isArray(input.Records) ? input.Records : [];
    if (callError === undefined) {
      results = isObject(output) ? output.Records : undefined;
      if (!Array.isArray(results)) return [];
    }
  }
  const limit = callError !== undefined && entries.length > MAX_PUT_ENTRIES ? 1 : MAX_PUT_ENTRIES;
  const dropped = Math.max(0, entries.length - limit);
  const out = [];
  for (let i = 0; i < Math.min(entries.length, limit); i++) {
    const entry = entries[i];
    if (!isObject(entry)) continue;
    if (results !== undefined && (i >= results.length || !isObject(results[i]))) continue;
    const a = { 'trailbeam.schema_version': KINESIS_SCHEMA_VERSION, 'messaging.destination.name': stream };
    if (arn) a['trailbeam.kinesis.stream_arn'] = arn;
    if (operation === 'PutRecords') a['trailbeam.kinesis.entry_index'] = i;
    if (dropped > 0) a['trailbeam.kinesis.entries_dropped'] = dropped;
    if (callError !== undefined) {
      a['trailbeam.result'] = 'failed';
      a['trailbeam.error_code'] = callError;
    } else {
      const { ShardId: shard, SequenceNumber: seq, ErrorCode: code } = results[i];
      if (validShard(shard) && validSequence(seq) && !code) {
        Object.assign(a, {
          'trailbeam.result': 'ok',
          'messaging.message.id': recordId(shard, seq),
          'trailbeam.kinesis.shard_id': shard,
          'trailbeam.kinesis.sequence_number': seq,
        });
      } else {
        a['trailbeam.result'] = 'failed';
        a['trailbeam.error_code'] = typeof code === 'string' && ERROR_CODE_RE.test(code) ? code : NO_SEQUENCE;
      }
    }
    Object.assign(a, dataAttrs(config, stream, dataBytes(entry.Data)));
    out.push(a);
  }
  return out;
}

// ---- the Lambda event (K4, K5) --------------------------------------------------------------------------------

/**
 * The fields of one `aws:kinesis` record of a Lambda event, or undefined if it is not one with a valid
 * `eventSourceARN` naming a stream and an `eventID` of `<shard>:<kinesis.sequenceNumber>`.
 */
const MAX_ARRIVAL_SECONDS = 1e11; // K4: an arrival time at or above this is not a time in seconds

function lambdaRecord(r) {
  if (!isObject(r) || r.eventSource !== 'aws:kinesis') return undefined;
  const k = r.kinesis;
  const arn = r.eventSourceARN;
  const stream = streamOfArn(arn);
  if (!isObject(k) || stream === undefined) return undefined;
  const seq = k.sequenceNumber;
  const eventId = r.eventID;
  if (!validSequence(seq) || typeof eventId !== 'string') return undefined;
  const sep = eventId.lastIndexOf(':');
  const shard = eventId.slice(0, sep);
  if (sep < 0 || eventId.slice(sep + 1) !== seq || !validShard(shard)) return undefined;
  const out = { stream, streamArn: arn, shardId: shard, sequenceNumber: seq };
  const ts = k.approximateArrivalTimestamp;
  // K4: seconds, so 1e11 (the year 5138) or more is not one: most likely milliseconds in a hand-written test event.
  if (typeof ts === 'number' && Number.isFinite(ts) && ts > 0 && ts < MAX_ARRIVAL_SECONDS) {
    out.arrivalMs = Math.round(ts * 1000);
  }
  return out;
}

/** The event's `aws:kinesis` records with valid fields, each as [record, fields]; others get no span. */
function kinesisRecords(event) {
  if (!isObject(event) || !Array.isArray(event.Records)) return [];
  const out = [];
  for (const r of event.Records) {
    const f = lambdaRecord(r);
    if (f !== undefined) out.push([r, f]);
  }
  return out;
}

/** The sequence numbers of every `aws:kinesis` record in the batch, spans or not: what `batchItemFailures` may name. */
function kinesisSequenceNumbers(event) {
  if (!isObject(event) || !Array.isArray(event.Records)) return [];
  const out = [];
  for (const r of event.Records) {
    const seq = isObject(r) && r.eventSource === 'aws:kinesis' && isObject(r.kinesis) ? r.kinesis.sequenceNumber : undefined;
    if (validSequence(seq)) out.push(seq);
  }
  return out;
}

/**
 * `sequence number -> [trailbeam.outcome, trailbeam.kinesis.retry]` for the records of one batch after the handler
 * returned `result` (or threw, `threw`), by Lambda's rules for stream batches (services-kinesis-batchfailurereporting):
 * a throw fails the whole batch, retried from its first record; with ReportBatchItemFailures on, a null or empty
 * `batchItemFailures` is a success, else Lambda checkpoints at the lowest sequence number listed and retries every
 * record from there; an `itemIdentifier` that is null, empty, under another key or not in the batch fails the whole
 * batch (K9); with it off, Lambda ignores what the handler returned. Sequence numbers are compared as numbers.
 */
function decideOutcomes(sequenceNumbers, result, reportBatchItemFailures = true, threw = false) {
  const ordered = [...new Set(sequenceNumbers)].sort(compareSequence);
  if (!ordered.length) return {};
  const first = ordered[0];
  const whole = (outcome) => Object.fromEntries(ordered.map((s) => [s, [outcome, s === first ? RETRY_FROM_HERE : RETRY_AFTER]]));
  if (threw) return whole(OUTCOME_FAILED_EXCEPTION);
  const failed = new Set();
  if (reportBatchItemFailures && isObject(result)) {
    const items = result.batchItemFailures;
    if (items !== undefined && items !== null) {
      if (!Array.isArray(items)) return whole(OUTCOME_FAILED_INVALID_RESPONSE);
      const batch = new Set(ordered);
      for (const item of items) {
        const ident = isObject(item) ? item.itemIdentifier : undefined;
        if (typeof ident !== 'string' || !batch.has(ident)) return whole(OUTCOME_FAILED_INVALID_RESPONSE);
        failed.add(ident);
      }
    }
  }
  if (!failed.size) return Object.fromEntries(ordered.map((s) => [s, [OUTCOME_SUCCESS, RETRY_NONE]]));
  const lowest = [...failed].sort(compareSequence)[0];
  return Object.fromEntries(ordered.map((s) => {
    const outcome = failed.has(s) ? OUTCOME_FAILED_REPORTED : OUTCOME_SUCCESS;
    const c = compareSequence(s, lowest);
    return [s, [outcome, c < 0 ? RETRY_NONE : c === 0 ? RETRY_FROM_HERE : RETRY_AFTER]];
  }));
}

/** The attributes both spans of one stream record carry (K4). */
function lambdaBase(f) {
  return {
    'trailbeam.schema_version': KINESIS_SCHEMA_VERSION,
    'messaging.message.id': recordId(f.shardId, f.sequenceNumber),
    'trailbeam.kinesis.stream_arn': f.streamArn,
    'trailbeam.kinesis.shard_id': f.shardId,
    'trailbeam.kinesis.sequence_number': f.sequenceNumber,
  };
}

// ---- the client hook (K3) -------------------------------------------------------------------------------------

/** Turns PutRecord(s) calls into Trailbeam spans. Never throws. */
class KinesisHooks {
  constructor(emitter, config = new capture.Config()) {
    this.emitter = emitter;
    this.config = config;
  }

  /** `output` is the response, or undefined if the call threw `err`. */
  onPut(operation, input, output, err, parentContext, { startTime, endTime, issued, returned } = {}) {
    const callError = output === undefined ? errorCode(err) : undefined;
    for (const attrs of putRecordAttrs(this.config, operation, input, output, callError)) {
      const stream = attrs['messaging.destination.name'];
      delete attrs['messaging.destination.name'];
      this.emitter.emit(SPAN_PUT_RECORD, operation, stream, undefined, attrs, {
        parentContext, startTime, endTime, order: { issued, returned },
      });
    }
  }
}

/** The AWS SDK v3 middleware. Looks up the hooks on every call, so `detach` turns it off. */
function kinesisMiddleware(getHooks) {
  return (next, context) => async (args) => {
    const hooks = getHooks();
    const cmd = context && context.commandName;
    const operation = typeof cmd === 'string' ? cmd.replace(/Command$/, '') : undefined;
    if (!hooks || context.clientName !== KINESIS_CLIENT || !PUT_OPERATIONS.has(operation) || !args || !args.input) return next(args);
    const input = args.input;
    const parentContext = api.context.active();
    const issued = order.tick(); // contract section 2a: immediately before the start
    const startTime = nowMs();
    let result;
    try {
      result = await next(args);
    } catch (err) {
      const times = { startTime, endTime: nowMs(), issued, returned: order.tick() };
      try { hooks.onPut(operation, input, undefined, err, parentContext, times); } catch (e) { debug('kinesis put hook', e); }
      throw err;
    }
    const times = { startTime, endTime: nowMs(), issued, returned: order.tick() };
    try {
      hooks.onPut(operation, input, (result && result.output) || {}, undefined, parentContext, times);
    } catch (e) {
      debug('kinesis put hook', e);
    }
    return result;
  };
}

let hooks = null;

/** Called by index.js's `install` with the Trailbeam provider it made, as s3.js's `attach`. */
function attach(provider, options = {}) {
  const config = capture.resolveConfig(options.tenant, options.capture, options.sns);
  const resource = provider && provider._resource;
  const clientId = resource && resource.attributes ? resource.attributes[SERVICE_INSTANCE_ID] : undefined;
  // Kinesis spans carry no receipt handle, so the hasher is never used.
  hooks = new KinesisHooks(new Emitter(provider, null, 'client', clientId), config);
}

function detach() {
  hooks = null;
}

const attached = () => hooks !== null;

/** Add the middleware to a client. It acts only on a KinesisClient. Returns the client. */
function instrument(client) {
  client.middlewareStack.add(kinesisMiddleware(() => hooks), {
    step: 'initialize',
    priority: 'high',
    name: MIDDLEWARE_NAME,
    override: true,
  });
  return client;
}

module.exports = {
  SPAN_PUT_RECORD,
  SYSTEM_KINESIS,
  KINESIS_SCHEMA_VERSION,
  KIND_KINESIS_RECEIVE,
  KIND_KINESIS_OUTCOME,
  STATUS_NOT_TEXT,
  RETRY_NONE,
  RETRY_FROM_HERE,
  RETRY_AFTER,
  MIDDLEWARE_NAME,
  KinesisHooks,
  kinesisMiddleware,
  MAX_PUT_ENTRIES,
  putRecordAttrs,
  dataAttrs,
  lambdaRecord,
  lambdaBase,
  kinesisRecords,
  kinesisSequenceNumbers,
  decideOutcomes,
  streamOfArn,
  attach,
  detach,
  attached,
  instrument,
};
