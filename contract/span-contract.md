# Trailbeam span contract, schema version 3 (revision 3.8)

This file defines the OpenTelemetry spans that the `trailbeam` Python package, the `trailbeam` Node.js
package and the Java jar `trailbeam-aws-sdk-v2` emit, and that the Trailbeam reads. The packages and Trailbeam
are built and tested against it; what is particular to Java is in section 20. A change to anything below is a
contract change: bump `trailbeam.schema_version`, and update this file, every package and Trailbeam in the same
change. A revision only adds (3.1, 3.5) an optional attribute that
older stores ignore and that Trailbeam does not require, or (3.3, 3.4, 3.6, 3.7, 3.8) an optional span; it keeps
`trailbeam.schema_version = 3` (sections 14, 16, 19, 22, 24, 26, 28 and 30). Section 17 (the test span of `trailbeam doctor`) is not emitted by the packages and changes nothing they
send.

The keywords **must**, **must not**, **should** and **may** are used as in RFC 2119.

**Schema version 4 (revision 4.1)** adds broker-neutral kinds (`<family>.<operation>`) and the RabbitMQ
(AMQP 0-9-1) spans, in [`span-contract-amqp.md`](span-contract-amqp.md). It changes nothing in the SQS and
SNS spans below: their packages keep sending `trailbeam.schema_version = 3`, and a 4.0 Trailbeam also
accepts `4` on them with the same meaning.

## 1. Summary

| Span name | `trailbeam.kind` | `messaging.operation.type` | Emitted by | When |
|---|---|---|---|---|
| `trailbeam send` | `sqs.send` | `send` | client hooks | once per message that SQS accepted in `SendMessage` / `SendMessageBatch` |
| `trailbeam receive` | `sqs.receive` | `receive` | client hooks, Lambda wrapper | once per message returned by `ReceiveMessage`, or once per record in a Lambda SQS event |
| `trailbeam delete` | `sqs.settle` | `settle` | client hooks | once per receipt handle in `DeleteMessage` / `DeleteMessageBatch` |
| `trailbeam change_visibility` | `sqs.settle` | `settle` | client hooks | once per receipt handle in `ChangeMessageVisibility` / `ChangeMessageVisibilityBatch` |
| `trailbeam outcome` | `sqs.outcome` | `process` | Lambda wrapper | once per record, after the handler returns or throws |
| `trailbeam purge` | `sqs.purge` | `purge` | client hooks | once per `PurgeQueue` call, after the response or error (3.3, section 18) |
| `trailbeam publish` | `sns.publish` | `send` | client hooks (SNS clients) | once per message that SNS accepted in `Publish` / `PublishBatch` to a topic (3.4, section 21) |
| `trailbeam put_event` | `eventbridge.put_event` | `send` | client hooks (EventBridge clients) | once per entry of a `PutEvents` call, accepted or failed (3.6, section 25) |
| `trailbeam s3_upload` | `s3.upload` | `send` | client hooks (S3 clients) | once per `PutObject`, `CompleteMultipartUpload` or `CopyObject` call, ok or failed (3.7, section 27) |
| `trailbeam receive` | `sns.deliver` | `receive` | Lambda wrapper (Python, Node.js, Java) | once per `aws:sns` record of a Lambda event, before the handler: SNS delivered a message straight to the function (3.8, section 29) |
| `trailbeam outcome` | `sns.outcome` | `process` | Lambda wrapper (Python, Node.js, Java) | once per `aws:sns` record, after the handler returns or throws (3.8, section 29) |

"Client hooks" are the boto3 hooks (Python), the AWS SDK v3 hooks (Node.js) and the global
`ExecutionInterceptor` for the AWS SDK for Java v2 (Java, section 20). "Lambda wrapper" is the handler wrapper
in each package. In 0.1, `trailbeam outcome` comes only from the Lambda wrappers; for
other consumers, the outcome of processing is the `trailbeam delete` (or its absence).

Trailbeam **must** identify Trailbeam spans by instrumentation scope name `trailbeam` and the attribute
`trailbeam.schema_version`, and classify them by `trailbeam.kind` and `messaging.operation.name`. It **must not**
parse span names; they are for people reading traces. Span names **must not** contain the queue
name or any other variable part. (The QV-9/QV-11 prototypes put the queue name in the delete and
change-visibility span names; that is dropped.)

## 2. Transport and span shape

- Each package creates its **own** `TracerProvider` with an always-on sampler, so Trailbeam spans are never
  sampled away by the application's own sampling. This is what the prototypes did, and what QV-9 and
  QV-11 measured.
- Export is OTLP over HTTP (protobuf) to `TRAILBEAM_OTLP_TRACES_ENDPOINT`, default
  `http://localhost:4318/v1/traces`. Trailbeam accepts OTLP/HTTP on that path. The Collector
  configuration in `collector/` **must** pass every span with scope `trailbeam` through unsampled.
- Instrumentation scope: name `trailbeam`, version = the package version.
- Span kind: `INTERNAL`.
- Parent: in the client hooks, the stock AWS SDK instrumentation span for the same call
  (`opentelemetry-instrumentation-botocore` in Python, `@opentelemetry/instrumentation-aws-sdk` in
  Node.js), so the Trailbeam span shares its trace ID. Java reads it from the request's trace header instead,
  and a `ReceiveMessage` in a polling loop has none (section 20.1). In the Lambda wrapper, the active span at
  invocation time, or none (a root span).
- Time (changed in schema version 2, see section 12): a span from the client hooks is an
  **interval** that contains the moment SQS acted:
  - start = just before the request is sent: the hook runs before the SDK serializes, signs and
    sends the request (and before any retry), so the start is a lower bound;
  - end = when the response (or the error) arrived back in the hook, an upper bound.

  Every span of one call (each entry of a batch, each message of a `ReceiveMessage`) gets that call's
  interval. Both times are read from the system's wall clock, so spans from processes on one host can
  be compared. Python reads `time.time_ns()` (nanoseconds). Node.js reads `Date.now()` (whole
  milliseconds). Node.js rounding is always down. It can make two intervals look like they touch, but
  it never reverses "A ended before B started".
- Lambda wrapper: Lambda's event source mapping makes the `ReceiveMessage` call, so the wrapper does
  not see when it started or ended. All the wrapper knows is that the receive happened **no later
  than** the moment the wrapper got the event, before the handler runs. A `trailbeam receive` from the
  wrapper is therefore zero-length at that moment and carries `trailbeam.start_observed = false`: its end
  is an upper bound and its start is **not known**. The wrapper **must not** put any other time in
  its start. `trailbeam outcome` is zero-length at the moment the wrapper decided the outcome, after the
  handler returned or threw; that moment is observed, so it has no `trailbeam.start_observed`.
- A consumer **must not** read an order into two spans whose intervals overlap from their times
  alone: SQS may have acted on either first. Another observed fact can still order them (the call
  order in one process, section 2a, or SQS's receive count and timestamps); section 9a lists the
  sources and says how Trailbeam shows what none of them orders.
- One span per message. A batch call produces one Trailbeam span per entry, all children of the one
  stock span.
- Trailbeam reads only Trailbeam spans. Stock SQS spans pass through the Collector but are not read by
  Trailbeam 0.1.

## 2a. Call order inside one process (schema version 3)

The clocks have millisecond resolution, and a consumer often issues its delete in the same
millisecond its receive returned, so the clocks cannot order the two. The process itself can: it
returned from one call before it issued the next. Each package keeps one **call-order counter** per
process and records it on every span:

- `trailbeam.order.scope` names the counter: a random UUID v4 chosen when the package is loaded. Python
  chooses a new one in a forked child (`os.register_at_fork`), whose counter starts again at 1.
  Node.js has one per realm, so each `worker_thread` has its own. Counters with different scopes are
  never compared.
- `trailbeam.order.issued` is a tick of the counter taken in the request hook just before the start time
  is read, so it is no later than the request being sent.
- `trailbeam.order.returned` is a tick taken when the response (or error) arrived, just after the end time
  is read, so it is no earlier than the response.
- `tick()` returns a strictly increasing integer (1, 2, 3, ...), safe to call from any thread.

Every span of one call shares its `issued` and `returned`. If `A.returned < B.issued` with the same
scope, A's call returned before B's was issued, so SQS acted on A before B, whatever the clocks say
and whichever threads made the calls. Calls in flight at the same time (`B.issued < A.returned` and
`A.issued < B.returned`) are not ordered. Trailbeam never compares ticks of different scopes
(section 9a).

**The scope is the whole process (Python), the whole realm (Node.js) or the class loader (Java, section 20.2), not one thread or async task.**
One counter is shared by every thread of a Python process (behind a lock) and by every async task of a
Node.js realm (which runs on one thread), so a call on one thread can be ordered before a call on another.
That is sound, for the same reason it is sound within one thread. An edge needs A to have *returned*
before B was *issued*. Both ticks come from one counter whose increments happen one at a time (a lock in
Python, the single thread of a realm in Node.js), so the tick order is the real-time order of those two
moments, as a perfect clock's would be. And `returned` is taken after A's response arrived, `issued`
before B's request was sent. Two calls in flight together never get an edge, whichever threads made them.
Measured in QV-32: 96 of 1,302 call-order edges joined calls on different threads or async tasks, all of
them true against the drivers' own records, and 95 of them also proven by the clocks. This scope is a
decision that can be revisited (narrowing it to one thread or task would order fewer steps); Trailbeam
and the packages implement exactly what this section says.

Lambda wrapper: a `trailbeam receive` carries `trailbeam.order.returned` (a tick when the wrapper got the event,
with its end time) and **no** `trailbeam.order.issued`, because Lambda's poller made the call; a
`trailbeam outcome` carries `trailbeam.order.issued` = `trailbeam.order.returned` = one tick when the outcome was
decided, after the handler returned or threw. So a handler's outcome is ordered after its own receive,
and nothing is ordered *before* a Lambda receive by this source: it has no `issued` tick. The clocks
don't order anything before it either, because its start is not observed (`trailbeam.start_observed`
= `false`). Its end time and `returned` tick can still order it before later steps. An SNS delivery to a function
(section 29) and a Kinesis receive (`span-contract-kinesis.md` K7) are the exception: section 9a reads each as the
moment the function got the event, so its end and `returned` tick order earlier steps before it too.

## 3. Attributes on every Trailbeam span

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.schema_version` | int | must | `3` |
| `trailbeam.kind` | string | must | `sqs.send`, `sqs.receive`, `sqs.settle`, `sqs.outcome`, (3.3) `sqs.purge`, (3.4) `sns.publish`, (3.6) `eventbridge.put_event`, (3.7) `s3.upload`, or (3.8) `sns.deliver` or `sns.outcome` |
| `trailbeam.source` | string | must | `client` (client hooks) or `lambda` (Lambda wrapper) |
| `messaging.system.name` | string | must | `aws.sqs`; (3.4) `aws.sns` on `trailbeam publish` and (3.8) on `sns.deliver` and `sns.outcome`; (3.6) `aws.eventbridge` on `trailbeam put_event`; (3.7) `aws.s3` on `trailbeam s3_upload` |
| `messaging.operation.type` | string | must | from the table in section 1 |
| `messaging.operation.name` | string | must | the SQS API action: `SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`, `DeleteMessageBatch`, `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch`, (3.3) `PurgeQueue`; (3.4) the SNS action `Publish` or `PublishBatch`; or `LambdaEvent` for spans from the Lambda wrapper |
| `messaging.destination.name` | string | must | queue name, the last path segment of the queue URL, or the last `:` field of the event source ARN; (3.4) on `trailbeam publish`, the topic name, the last `:` field of the topic ARN |
| `aws.sqs.queue.url` | string | must, except (3.4) `trailbeam publish` and (3.8) `sns.deliver` and `sns.outcome` | queue URL (section 6). A publish, and an SNS delivery to a function, have a topic instead: `aws.sns.topic.arn` (sections 21.1 and 29.1). |
| `messaging.client.id` | string | must | consumer or producer identity (section 5) |
| `process.pid` | int | must | OS process ID |
| `thread.name` | string | should (Python) | `threading.current_thread().name`; not set in Node.js |
| `trailbeam.order.scope` | string | must (v3) | the process's call-order counter (section 2a) |
| `trailbeam.order.issued` | int | must (v3, except Lambda receive) | counter tick just before the request was sent (section 2a) |
| `trailbeam.order.returned` | int | must (v3) | counter tick when the response or error arrived (section 2a) |
| `trailbeam.start_observed` | bool | must (Lambda receive) | `false` when the span's start time is not the start of the SQS call (section 2). Omitted otherwise: absent means the start was observed. |

The `messaging.*`, `aws.sqs.queue.url`, `process.pid` and `thread.name` names are OpenTelemetry
semantic conventions; `trailbeam.*` names are ours. `messaging.system.name` replaces the deprecated
`messaging.system`; the stock instrumentations seen in QV-11 still emit `messaging.system` with the
old value `aws_sqs`, which is one more reason Trailbeam reads only Trailbeam spans.

Absent values: an attribute without a value **must** be omitted, never sent as `""`, `0` or `-1`.
(The prototypes sent empty strings and `-1`; that is dropped.)

## 4. Attributes per span

### 4.1 `trailbeam send`

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `messaging.message.id` | string | must | `MessageId` from the response |
| `trailbeam.batch_entry_id` | string | must for batch | the entry `Id` from `SendMessageBatch` |

Emitted from the response, only for messages SQS accepted. Failed batch entries have no message ID
and produce no `trailbeam send` span in 0.1.

### 4.2 `trailbeam receive`

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `messaging.message.id` | string | must | `MessageId` (`messageId` in a Lambda record) |
| `trailbeam.receive_count` | int | must | system attribute `ApproximateReceiveCount` |
| `trailbeam.receipt_handle.hmac` | string | must | keyed hash of this delivery's receipt handle (section 7) |
| `trailbeam.receipt_handle.key_id` | string | must | ID of the key used (section 7) |
| `trailbeam.sent_timestamp_ms` | int | should | system attribute `SentTimestamp`, epoch milliseconds |
| `trailbeam.first_receive_timestamp_ms` | int | may | system attribute `ApproximateFirstReceiveTimestamp`, epoch milliseconds |
| `trailbeam.aws_trace_header` | string | may | system attribute `AWSTraceHeader`, verbatim |
| `trailbeam.dead_letter_queue_source_arn` | string | must when SQS returns it (3.1) | system attribute `DeadLetterQueueSourceArn`, verbatim: the ARN of the queue SQS moved the message from. SQS sets it only on a receive from a dead-letter queue (section 9b). |
| `trailbeam.queue.arn` | string | must (Lambda) | the record's `eventSourceARN`, verbatim (section 6) |
| `faas.name` | string | must (Lambda) | function name, from the context, else `AWS_LAMBDA_FUNCTION_NAME` |
| `faas.invocation_id` | string | must (Lambda) | `aws_request_id` / `awsRequestId` |
| `trailbeam.sns.publish_id`, `trailbeam.sns.message_id`, `trailbeam.sns.topic_arn`, `trailbeam.sns.timestamp_ms` | | when present (3.4) | the SNS publish the message came from (section 21.3) |
| `trailbeam.eventbridge.*`, `trailbeam.s3.*` | | when present (3.5) | the EventBridge event or S3 notification the body is (section 23) |

- **Client hooks** **must** add `ApproximateReceiveCount`, `SentTimestamp`,
  `ApproximateFirstReceiveTimestamp`, `AWSTraceHeader`, (3.1) `DeadLetterQueueSourceArn` and (3.2)
  `MessageGroupId` and `SequenceNumber` to the request's `MessageSystemAttributeNames` before the call,
  unless the caller already asked for them or for `All`. They **must not** remove anything the caller
  asked for. The only message attributes they may add to `MessageAttributeNames` are the configured tenant
  attribute (3.2, section 15.2), the Extended Client size attributes (15.2) and (3.4) `trailbeam.publish_id`
  (section 21.3). What they read from the body, and when they export it, is section 15.
- **Lambda wrapper** copies `DeadLetterQueueSourceArn` from the record's `attributes` when it is there.
  Whether Lambda's SQS records carry it is **not verified**; the AWS sample events do not show it.
- **Lambda wrapper** emits one `trailbeam receive` per record **before** the user handler runs, with
  `trailbeam.start_observed = false` (section 2), and flushes it, so a timeout or out-of-memory kill cannot lose it, as the QV-9 and QV-11 prototype wrappers did.
- A `ReceiveMessage` that returns no messages produces no Trailbeam span.

### 4.3 `trailbeam delete` and `trailbeam change_visibility`

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.receipt_handle.hmac` | string | must | keyed hash of the receipt handle in the request |
| `trailbeam.receipt_handle.key_id` | string | must | ID of the key used |
| `messaging.message.id` | string | should | the message ID, if this process received the handle (section 8); otherwise omitted |
| `trailbeam.batch_entry_id` | string | must for batch | the entry `Id` |
| `trailbeam.visibility_timeout` | int | must (`change_visibility`) | `VisibilityTimeout` from the request, in seconds. `0` is a real value: it makes the message visible again at once. |
| `trailbeam.result` | string | must | `ok` if SQS returned success for this handle or entry, `failed` otherwise |
| `trailbeam.error_code` | string | must if failed | the SQS error code, such as `ReceiptHandleIsInvalid`, or the SDK error name if there is no code |

Settle spans are emitted **after** the response, so that `trailbeam.result` is known. (The prototypes
emitted them from the request hook, before the result.) If the call throws before any response,
one span per handle is still emitted with `trailbeam.result = failed`.

`trailbeam.result = ok` means SQS accepted the call, **not** that the message was removed. The
[DeleteMessage API reference](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessage.html)
says: "If you use an old `ReceiptHandle`, the request will succeed, but the message might not be
deleted." Trailbeam therefore treats a delete as final only when its `trailbeam.receipt_handle.hmac`
matches the hash of the message's **latest** `trailbeam receive`. A delete that matches an earlier
receive is shown as a delete with a stale receipt handle.

### 4.4 `trailbeam outcome`

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `messaging.message.id` | string | must | record `messageId` |
| `trailbeam.outcome` | string | must | one of the values below |
| `trailbeam.error_type` | string | must if `failed_exception` | the exception's class name, such as `RuntimeError` or `TypeError`; in Java the fully qualified name, such as `java.lang.RuntimeException` (section 20.3) |
| `trailbeam.error_message` | string | may (3.2) | the exception's message, redacted, only for queues with error text turned on (section 15.5) |
| `faas.name` | string | must | function name |
| `faas.invocation_id` | string | must | `aws_request_id` / `awsRequestId` |

`trailbeam.outcome` values, decided per record after the handler returns:

| Value | Meaning |
|---|---|
| `success` | the handler returned normally, and this record was not in a valid `batchItemFailures` list. Lambda's event source mapping then deletes the message; that delete is **not observed**, and Trailbeam marks it as inferred. |
| `failed_reported` | the record's ID was in `batchItemFailures` |
| `failed_invalid_response` | `batchItemFailures` contained an `itemIdentifier` that is not a record ID in this batch; Lambda treats this as a failure of the whole batch, so every record gets this value |
| `failed_exception` | the handler threw; every record gets this value |

The exception **message** is not recorded by default, only its class name, because messages often
contain message contents. (The prototypes recorded `repr(e)`.) From 3.2 it is recorded, redacted, for
queues the user turned error text on for (section 15.5). If the function times out or runs out of
memory, no `trailbeam outcome` is emitted; Trailbeam infers it from the `trailbeam receive` with no outcome.
The prototype value `success_deleted_by_lambda` is renamed `success`, because the delete is not seen.

### 4.5 What Trailbeam requires

Trailbeam ([`otlp.py`](../server/src/trailbeam/server/otlp.py)) reads a span only if its instrumentation scope
is `trailbeam`. It counts spans of other scopes as ignored. A span of kind `trailbeam.probe` (the test span of
`trailbeam doctor`) is checked only as section 17 says; no other rule of this section applies to it. It
rejects any other Trailbeam span, and reports the reason in the OTLP `partial_success` field, when any of these is
true:

- `trailbeam.schema_version` is not `2` or `3` (from 4.0: `2`, `3` or `4`, and only `4` on an `amqp.*` span;
  [`span-contract-amqp.md`](span-contract-amqp.md) section A1);
- `trailbeam.kind` is unknown, `sqs.settle` comes with a `messaging.operation.name` that is not a delete
  or visibility-change action, or (3.3) `sqs.purge` comes with one that is not `PurgeQueue`;
- the trace ID, span ID, start time or end time is missing, a time is above 2^63 − 1 nanoseconds (after 2262),
  or the span ends before it starts;
- a required field for its kind is missing or has the wrong type:

  | Kind | Required attributes |
  |---|---|
  | send | `messaging.destination.name`, `messaging.message.id` |
  | receive | `messaging.destination.name`, `messaging.message.id`, `trailbeam.receive_count`, `trailbeam.receipt_handle.hmac`, `trailbeam.receipt_handle.key_id` |
  | delete, change_visibility | `messaging.destination.name`, `trailbeam.receipt_handle.hmac`, `trailbeam.receipt_handle.key_id`, `trailbeam.result` |
  | outcome | `messaging.destination.name`, `messaging.message.id`, `trailbeam.outcome` |
  | purge (3.3) | `messaging.destination.name`, `trailbeam.result` |
  | publish (3.4) | `messaging.destination.name`, `messaging.message.id`, `aws.sns.topic.arn` |

- `trailbeam.result` is not `ok` or `failed`, or `trailbeam.outcome` is not one of the four values in section 4.4.

A Trailbeam built before revision 3.3 rejects a `trailbeam purge` as an unknown kind, with that reason; nothing else
in the export is affected (section 18). One built before 3.4 does the same with a `trailbeam publish` (section 21),
and one built before 3.8 with `sns.deliver` and `sns.outcome` (section 29, which has their own checks, 29.3).

Trailbeam reads integer attributes sent as decimal strings as integers. It keeps every attribute of
the span as JSON in the row, and uses only the ones this contract names.

## 5. Consumer identity

`messaging.client.id` identifies the process, or Lambda execution environment, that emitted the
span. Trailbeam uses it to tell consumers apart (duplicate deliveries to different consumers,
which consumer held a message when it got stuck).

- **Client hooks:** the `service.instance.id` resource attribute of the package's tracer provider,
  if set (for example through `OTEL_RESOURCE_ATTRIBUTES`). Otherwise a random UUID v4, which the
  package also sets as `service.instance.id`. The package generates it when it creates the tracer
  provider: on each `install` call, and once for each wrapped Lambda handler.
- **Lambda wrapper:** the `AWS_LAMBDA_LOG_STREAM_NAME` environment variable, which names one
  execution environment. If it is not set, the wrapper's `service.instance.id` as above.

Trailbeam also displays the resource attribute `service.name` (**must** be set; the packages
default it to `OTEL_SERVICE_NAME`, then to `unknown_service`), `process.pid` and `thread.name`.
`thread.name` matters in Python, where several consumer threads share one process: QV-9 and QV-11
ran three processes of four consumers each.

## 6. Queue URL

`aws.sqs.queue.url` is the queue URL:

- **Client hooks:** the `QueueUrl` request parameter, verbatim.
- **Lambda wrapper:** built from the record's `eventSourceARN` (`arn:aws:sqs:<region>:<account>:<name>`)
  as `https://sqs.<region>.amazonaws.com/<account>/<name>`. The wrapper also sets `trailbeam.queue.arn`
  to the ARN.

Trailbeam groups messages by `messaging.destination.name`, not by URL, because one queue can be
reached by more than one URL (an emulator on `localhost` and on a Docker network name, or AWS's
legacy and current endpoint forms). In 0.1, two queues with the same name in different accounts or
regions are therefore merged; this is a known limitation.

## 7. Receipt-handle hash

A receipt handle lets anyone who holds it delete the message or change its visibility while the
handle is valid, so the packages **must not** export receipt handles. They export a keyed hash
instead, which is enough for Trailbeam to join a delete to the receive it belongs to.

```
trailbeam.receipt_handle.hmac   = lower_hex(HMAC-SHA256(key, receipt_handle))[0:32]
trailbeam.receipt_handle.key_id = lower_hex(HMAC-SHA256(key, "trailbeam key id"))[0:8]
```

Both `key` and `receipt_handle` are encoded as UTF-8. 32 hex characters is 128 bits.

**Configuring the key**

- Environment variable `TRAILBEAM_RECEIPT_HASH_KEY`. Its value, as UTF-8 bytes, is the key. Each package
  also accepts the key as an explicit argument to its install or wrap function, which takes
  precedence over the environment variable.
- Every service that receives or settles messages on the same queues **must** use the same key,
  or Trailbeam cannot join their deletes to their receives. `trailbeam.receipt_handle.key_id` lets
  Trailbeam detect a key mismatch and show it, instead of showing missing deletes.
- If no key is configured, the packages use the published default key
  `trailbeam-default-receipt-hash-key` and log one warning per process. Trailbeam shows a notice for
  spans with the default key's ID, `b5e633f7`. The default exists so the local demo works without
  setup; it gives no protection.
- A key shorter than 16 bytes is used, with one warning per process.
- The key is a secret. It **must not** be committed, logged or exported in spans.

Why a keyed hash rather than a plain SHA-256 (what the prototypes used, truncated to 16 hex
characters): a receipt handle is long and random, so a plain hash is not reversible either. The key
adds two things [judgment]: someone who finds a receipt handle elsewhere, such as in an
application log, cannot match it to a Trailbeam record without the key; and hashes from different
deployments cannot be linked to each other. The attribute name changed from
`qv2.receipt_handle.sha256` (the prototypes, under the product's old name) to `trailbeam.receipt_handle.hmac` so prototype data and 0.1 data cannot
be mixed by accident.

**Test vectors** are in [`span-contract-vectors.json`](span-contract-vectors.json). The Python and
Node.js tests in this repository check them with each language's standard library, and each
package's hash function **must** be tested against them.

## 8. Message ID on settle spans

`DeleteMessage` and `ChangeMessageVisibility` take a receipt handle, not a message ID. The client
hooks keep an in-process map from receipt handle to message ID, filled by `ReceiveMessage`
responses, and set `messaging.message.id` on a settle span when the handle is in the map. The map
**must** be safe for concurrent use and **must** be bounded; entries **should** be dropped on a
successful delete and after 12 hours, the longest SQS visibility timeout.

When the handle is not in the map (another process received it, the process restarted, or the
entry was evicted), the span carries only the hash. Trailbeam joins it to a message through the
`trailbeam receive` with the same `trailbeam.receipt_handle.hmac`. Trailbeam **must** support this join; the
map is an optimisation, not a requirement for a correct timeline.

## 9. What Trailbeam infers

These events have no span. Trailbeam shows each one as **inferred**, never as observed:

- **Visibility timeout expired:** a `trailbeam receive` on a queue follows an earlier `trailbeam receive` on the
  same queue with a lower `trailbeam.receive_count`. A delete that SQS accepted for the earlier delivery
  does not prevent it: the later receive shows the delete came too late.
- **Deliveries not observed:** `trailbeam.receive_count` goes up by more than 1 between two receives on one
  queue, or the first receive on the source queue has `trailbeam.receive_count` above 1. A consumer without
  Trailbeam, or lost spans, made the missing receives.
- **Deleted by Lambda:** after `trailbeam outcome = success`.
- **Lambda invocation killed (timeout or out of memory):** a Lambda `trailbeam receive` with no `trailbeam outcome`
  for the same `faas.invocation_id`, once Trailbeam's configured Lambda timeout has passed
  (`--lambda-timeout`, default 900 s, the Lambda maximum). Trailbeam does not know the function's
  real timeout.

The move to a dead-letter queue is **not** inferred (3.1). It is shown only when SQS reports it
(section 9b). A `PurgeQueue` call is observed from 3.3 (section 18).

**Not seen at all: the end of the retention period.** SQS deletes a message that is still in the queue when
the queue's `MessageRetentionPeriod` (1 minute to 14 days) ends. No API call is made and no later receive
reports it, so no span can observe it and Trailbeam does not infer it. Such a message keeps its last observed
step, with no delete; Trailbeam's Stuck list says this can be the reason.

## 9a. Order of steps in Trailbeam

Trailbeam shows step A before step B only when at least one observed fact, a **source**, proves it.
Every ordered edge records its sources; Trailbeam's API and screen show them ([API reference](https://docs.trailbeam.app/reference/api)).

| Source | A before B when |
|---|---|
| `clock` | `A.end < B.start` on the hosts' clocks (section 2). |
| `process_order` | Same `trailbeam.order.scope` and `A.order.returned < B.order.issued` (section 2a). The scope is one process (Python) or realm (Node.js), shared by all its threads and async tasks. |
| `receive_count` | A and B are receives of the message on one queue, and A's `trailbeam.receive_count` is lower: SQS's delivery n came before delivery n + 1. |
| `sqs_timestamps` | A is the send, B is the receive with `trailbeam.receive_count = 1` on the send's queue, and B's `trailbeam.sent_timestamp_ms` is lower than its `trailbeam.first_receive_timestamp_ms`. Both are SQS's clock; Trailbeam never compares them with a host clock. The same millisecond proves nothing. |

Order is transitive (A before B by one source, B before C by another), and the edges show the chain.
Steps that no chain orders are shown as **concurrent**: Trailbeam lists the steps in an order that agrees
with every edge and draws a box labelled "concurrent, order unknown" around each run that can't be cut
into "everything here is before everything after". Trailbeam never re-orders steps by what caused what:
"a receive comes after its send" or "a release comes before its redelivery" are not sources. If the
sources contradict each other (a cycle), Trailbeam shows no order between the steps on the cycle and says
so. Inferred steps (section 9) are placed between the observed steps they were inferred from, and are
ordered against other steps only through those anchors.

**A Lambda delivery with no queue is the moment the function got the event** (QV-890). An `sns.deliver` (section
29.1) and a `kinesis.receive` (`span-contract-kinesis.md` K4) have no observed start. Trailbeam reads each as a
zero-length step at the moment the wrapper got the event, which is observed: for `clock` its start is its end
(`A.end < B.end`), and for `process_order` its `issued` tick is its `returned` tick (`A.returned < B.returned`). Each
edge into such a step is still an observed fact on a host's clock or a process's ticks, and its "why" says so: "the
publish ended (00:27:01) before the function got this event (00:27:02)", never "before SNS delivered it". It is not
a cause: two deliveries of one event (SNS and Kinesis deliver at least once) are ordered only when one's outcome was
observed before the function got the other, and two whose times overlap stay concurrent. Its sources stay `clock`
and `process_order`; the step's API fields are unchanged (`start_observed` stays `false`, with no start time).
- **Not SQS.** A Lambda `trailbeam receive` of an SQS record keeps its unknown start. Its step stands for SQS's
  `ReceiveMessage`, which sets the receive count and starts the visibility timeout, and Lambda's poller can hold a
  batch for up to 5 minutes before invoking the function ("a batch window from 0 to 300 seconds", [verified 2026-11-28: SQS event source mapping](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html)).
  Reading it as the function's moment would order other consumers' steps from that window before it, against what
  SQS did, and against `receive_count`, a cycle that removes order (above). An SQS timeline is mostly ordered by
  `receive_count` and `sqs_timestamps` already.
- **Clock offset.** The edge from the publish (or the put) compares the publisher's host clock with the function's,
  as a send and a receive on two hosts are compared (below): an offset larger than the time from the publish to the
  function getting the event can show a wrong order [estimate: AWS hosts sync to the Amazon Time Sync Service; not
  measured].

The `clock` source relies on every process reading the same clock. It holds for processes on one host
(the local demo) and, to within the hosts' clock offset, across hosts; Trailbeam does not correct for
clock offset between hosts in 0.1 (a known limit). `receive_count` relies on SQS's
`ApproximateReceiveCount`, which SQS calls approximate; `sqs_timestamps` relies on SQS's timestamps
coming from one clock, which is a single host in ElasticMQ and a distributed service on AWS [estimate:
not measured on AWS].

## 9b. The move to a dead-letter queue (3.1)

SQS makes no API call that Trailbeam could observe when it moves a message to a dead-letter queue. It
reports the move afterwards: the next receive of the message, on the dead-letter queue, carries the
same `MessageId` and the system attribute `DeadLetterQueueSourceArn` naming the queue it came from.

- **Observed move:** a `trailbeam receive` with `trailbeam.dead_letter_queue_source_arn` whose last `:` field is
  the name of another queue. Trailbeam shows one event "moved to the dead-letter queue" for each
  pair of source queue and dead-letter queue, observed, with source `sqs_dlq_source`. The earliest
  dead-letter receive that carries the attribute reports it. The event has no time of its own (SQS
  gives none). It is placed after the last receive on the source queue (or the send, if no receive
  there was observed) and before the reporting receive. It is ordered against other events only
  through those two and the proven edges of section 9a.
- **No report, no move.** A receive on another queue without the attribute (an older package, a
  consumer without Trailbeam, or an SQS that does not set it) shows no move. Trailbeam **must not** infer one
  from the message ID alone.
- **Not seen on the DLQ yet:** when a message's highest observed `trailbeam.receive_count` on its source
  queue has reached the queue's `maxReceiveCount` and no receive carrying the attribute is stored,
  Trailbeam says "receive count exceeded `maxReceiveCount`; not seen on the DLQ yet" and shows no
  move. Trailbeam does not know `maxReceiveCount` from spans; it is configured
  ([API reference](https://docs.trailbeam.app/reference/api)). Trailbeam **must not** receive from the dead-letter queue to check: a receive
  changes the message's state (receive count, visibility, receipt handle).
- **Moves back** (redrive) are out of scope for 3.1: a receive on the source queue after the
  dead-letter queue shows no move step.

Verified on ElasticMQ 1.6.15 (QV-31): the dead-letter receive carries `DeadLetterQueueSourceArn`, the
same `MessageId`, the original `SentTimestamp` and `ApproximateFirstReceiveTimestamp`. The attribute
is in botocore's SQS model and in `@aws-sdk/client-sqs`'s `MessageSystemAttributeName`. Not verified:
the same behaviour on AWS SQS, and whether the receive count carries over there.

## 10. Example

A `trailbeam receive` from the Python client hooks, as attributes (not OTLP wire format):

```json
{
  "name": "trailbeam receive",
  "scope": {"name": "trailbeam", "version": "0.1.0.dev0"},
  "resource": {"service.name": "orders-worker", "service.instance.id": "6f1c2a1e-6e9f-4b7e-9a0c-2f3b6b9d1c11"},
  "attributes": {
    "trailbeam.schema_version": 3,
    "trailbeam.kind": "sqs.receive",
    "trailbeam.source": "client",
    "messaging.system.name": "aws.sqs",
    "messaging.operation.type": "receive",
    "messaging.operation.name": "ReceiveMessage",
    "messaging.destination.name": "orders",
    "aws.sqs.queue.url": "http://localhost:9324/000000000000/orders",
    "messaging.client.id": "6f1c2a1e-6e9f-4b7e-9a0c-2f3b6b9d1c11",
    "process.pid": 41233,
    "thread.name": "worker-2",
    "messaging.message.id": "5fea7756-0ea4-451a-a703-a558b933e274",
    "trailbeam.receive_count": 2,
    "trailbeam.receipt_handle.hmac": "b8cf1504a45e5fadf383d469cfa5ae3e",
    "trailbeam.receipt_handle.key_id": "05769f58",
    "trailbeam.sent_timestamp_ms": 1763080041095,
    "trailbeam.first_receive_timestamp_ms": 1763080041120,
    "trailbeam.order.scope": "0b6a52d1-2a59-4f86-9a61-0d4bd1b8b9f4",
    "trailbeam.order.issued": 1841,
    "trailbeam.order.returned": 1846
  },
  "start_time_unix_nano": 1763080041102331000,
  "end_time_unix_nano": 1763080041131877000
}
```

The span's start and end are the interval of the `ReceiveMessage` call that returned the message
(here a long poll that waited 30 ms). A `trailbeam receive` from the Lambda wrapper has the same
attributes with `"trailbeam.source": "lambda"`, `"messaging.operation.name": "LambdaEvent"`,
`"trailbeam.start_observed": false`, the `faas.*` attributes, and equal start and end.

## 11. Where this came from

Source: the hooks in the QV-9 and QV-11 evidence bundles (`pyrun.py`, `node__noderun.js`,
`bin__hooks.py`, `bin__b2node.js`, `lambda__py__src__app.py`, `lambda__node__src__index.js`), and a
tally of the 1,820 spans with scope `qv2.hooks` that the client hooks exported in QV-11
(`raw__otel__ours_all_spans.jsonl`). The prototypes ran under the product's old name, so their names
start with `trailbeam` where this contract's start with `trailbeam`; prototype names below are as recorded.

Kept from the prototypes (with the prefix renamed): span names `trailbeam send`, `trailbeam receive`, `trailbeam outcome`; `trailbeam.kind` values;
`trailbeam.receive_count`, `trailbeam.batch_entry_id`, `trailbeam.visibility_timeout`, `trailbeam.aws_trace_header`;
`messaging.message.id` and `messaging.destination.name`; the handle-to-ID map; the Lambda wrapper's
receive-before-handler order and its outcome rules; a separate always-on tracer provider.

Changed, each described where it is defined above:

| Prototype | Contract v1 |
|---|---|
| `qv2.receipt_handle.sha256`, plain SHA-256, 16 hex | `trailbeam.receipt_handle.hmac`, HMAC-SHA256, 32 hex, plus `trailbeam.receipt_handle.key_id` |
| `trailbeam delete <queue>`, `trailbeam change_visibility <queue>` | `trailbeam delete`, `trailbeam change_visibility` |
| settle spans from the request hook | from the response, with `trailbeam.result` and `trailbeam.error_code` |
| `qv2.operation` | `messaging.operation.name` |
| queue name only | also `aws.sqs.queue.url` |
| `process.pid`, `thread.name`, `service.name` only | also `messaging.client.id` |
| `qv2.sent_timestamp` as a string | `trailbeam.sent_timestamp_ms` as an int |
| `qv2.t_ns` | dropped; span start time is used |
| `qv2.tenant`, `qv2.tenant.source`, `tenant` message attribute | dropped in 0.1; back in 3.2 as `trailbeam.tenant` and `trailbeam.tenant.source`, from a configured attribute or body path (section 15.2) |
| `qv2.error = repr(e)` | `trailbeam.error_type`, class name only; 3.2 adds an opt-in, redacted `trailbeam.error_message` |
| `success_deleted_by_lambda` | `success` |
| empty strings and `-1` for absent values | attribute omitted |
| Node.js hooks without batch settle or tenant | Node.js and Python emit the same spans |

Semantic-convention names (`messaging.system.name` and its value `aws.sqs`,
`messaging.operation.type` and its values, `messaging.operation.name`, `messaging.client.id`,
`messaging.message.id`, `messaging.destination.name`, `aws.sqs.queue.url`) were checked against
[`model/messaging/registry.yaml`](https://github.com/open-telemetry/semantic-conventions/blob/main/model/messaging/registry.yaml)
and the [AWS attribute registry](https://opentelemetry.io/docs/specs/semconv/registry/attributes/aws/)
on 2026-11-13. All of them are at `development` stability and may still be renamed upstream; if
they are, this contract keeps its names until a schema version bump.

## 12. Changes in schema version 2

Schema version 1 (the 0.1 build up to QV-28) made every span zero-length, stamped when the response
arrived, and Trailbeam sorted by that stamp. SQS acts **before** its response returns, so under
concurrency the stamps of two calls can come in the opposite order to what SQS did: in the QV-20
concurrency check, 4 to 32% of messages showed a receive before its send, or a redelivery before the
`ChangeMessageVisibility` that released it.

| Version 1 | Version 2 |
|---|---|
| `trailbeam.schema_version = 1` | `2`. Trailbeam rejects version 1 spans: their single time is the response time, which cannot be ordered correctly. |
| zero-length span at the response | client hooks: interval from just before the request to the response (section 2) |
| Lambda `trailbeam receive` at the wrapper's start, read as the receive time | zero-length at that moment, `trailbeam.start_observed = false`: an upper bound only |
| Node.js time from `performance.timeOrigin + performance.now()` | `Date.now()`, the same system clock as other processes |
| Trailbeam's order: by time, and a settle placed after its receive | concurrent groups (section 9a); nothing re-ordered by cause |

Unchanged: span names, kinds and every other attribute, the receipt-handle hash and its test
vectors, consumer identity, and Trailbeam's joins.

## 13. Changes in schema version 3

Schema version 2 could order steps only by the clocks, and left most of them concurrent: in the QV-29
recheck, send before receive in 7 of 1,374 pairs and release before redelivery in 0 of 174 on a local
machine (QV-31).

| Version 2 | Version 3 |
|---|---|
| `trailbeam.schema_version = 2` | `3`. Trailbeam still reads version 2 spans; they carry no call order, so only the other sources order them. |
| no call order | `trailbeam.order.scope`, `trailbeam.order.issued`, `trailbeam.order.returned` (section 2a) |
| Trailbeam's order: clock intervals only | four sources, each recorded on the edge it proves (section 9a) |

Unchanged: span names, kinds, times and every other attribute. The client hooks already asked SQS for
`SentTimestamp` and `ApproximateFirstReceiveTimestamp` (section 4.2), and the Lambda wrapper already
copied them from the record. ElasticMQ 1.6.15 fills both (checked for QV-31: the first-receive timestamp
is set at the first receive and kept on later ones).

## 14. Changes in revision 3.1

| 3.0 | 3.1 |
|---|---|
| Trailbeam inferred a move to the dead-letter queue from the message ID on another queue | the move is shown only when SQS reports it (section 9b), source `sqs_dlq_source`; nothing is inferred |
| receive hooks asked for four system attributes | also `DeadLetterQueueSourceArn`, recorded as `trailbeam.dead_letter_queue_source_arn` |

`trailbeam.schema_version` stays `3`: the attribute is optional, a Trailbeam built for contract 3.0 ignores it, and one built for 3.1
reads 3.0 spans (they simply never show a move).

## 15. Message contents (revision 3.2)

Revision 3.2 reads message contents for the first time: body size, the tenant, FIFO fields, an
opt-in captured body and opt-in Lambda error text. Every attribute in this section is optional.
Trailbeam builds for 3.0 and 3.1 ignore them, and a 3.2 Trailbeam reads older spans, which just
don't have them.

**The packages make no SQS calls of their own.** They read only the parameters and responses of the
calls the application makes, and the Lambda event. (3.4: they make no SNS calls either; the one change they
make to a message, `trailbeam.publish_id` on an SNS publish, is section 20.2.) They never call `ReceiveMessage` to fetch a body,
including a "peek" with `VisibilityTimeout = 0`: a receive raises the message's receive count,
changes its visibility and issues a new receipt handle, so it can push the message to the
dead-letter queue early. They never call `ChangeMessageVisibility`, and never fetch an offloaded body
from S3. Each package has a test that fails if the hooks make an SQS request
(`python/tests/test_capture.py`, `node/test/capture.test.js`).

### 15.1 Configuration

Configuration is per process. Each option group is given to `trailbeam.boto.install` /
`trailbeam.aws_lambda.wrap` (Python) or `install` / `wrapHandler` (Node.js). If a group is not given,
the package reads its environment variables instead. A group that is given replaces its environment
variables as a whole.

| Option (Python / Node.js) | Environment variable | Default |
|---|---|---|
| `tenant.message_attribute` / `tenant.messageAttribute` | `TRAILBEAM_TENANT_ATTRIBUTE` | none |
| `tenant.body_path` / `tenant.bodyPath` | `TRAILBEAM_TENANT_BODY_PATH` | none |
| `capture.body_queues` / `capture.bodyQueues` | `TRAILBEAM_CAPTURE_BODY_QUEUES` (comma-separated) | none: no body is captured |
| `capture.error_queues` / `capture.errorQueues` | `TRAILBEAM_CAPTURE_ERROR_QUEUES` | none: no error text is recorded |
| `capture.redact_keys` / `capture.redactKeys` | `TRAILBEAM_REDACT_KEYS` | added to the default keys (15.3) |
| `capture.redact_patterns` / `capture.redactPatterns` | `TRAILBEAM_REDACT_PATTERNS` | all built-in patterns (15.3) |
| `capture.max_body_bytes` / `capture.maxBodyBytes` | `TRAILBEAM_CAPTURE_MAX_BYTES` | 16384; at most 262144 |

The Java jar has no install call: it reads only the environment variables (section 20.4).

A queue list holds queue names (`messaging.destination.name`), or `*` for every queue. Capture is
**opt-in per queue**: a body is exported only for a listed queue. Trailbeam adds a second gate when it
stores spans. That gate belongs to the server, not to this contract:

- The open-source server stores a body only for the queues in `TRAILBEAM_STORE_BODIES` (none by
  default). For other queues it removes `trailbeam.body`, `trailbeam.body.format`,
  `trailbeam.body.redacted_count` and `trailbeam.body.envelope` before writing, keeps
  `trailbeam.body.capture_status`, and marks the span as having had its body dropped.
- The hosted Trailbeam app stores a body only for queues an admin opted in under Settings, and shows
  bodies to owners and admins only.

How both show a body, or the reason there is none, and search bodies is in [body-view.md](body-view.md).

### 15.2 Attributes

On every `trailbeam send` and `trailbeam receive` (client hooks and Lambda wrapper), when the body is
known:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `messaging.message.body.size` | int | must | UTF-8 length of the body in bytes. Message attributes are not counted. |
| `trailbeam.body.capture_status` | string | must | 15.4 |
| `trailbeam.body` | string | when captured | the redacted body (15.3) |
| `trailbeam.body.format` | string | when captured | `json` if the body is a JSON document, else `text` |
| `trailbeam.body.redacted_count` | int | when captured | how many values redaction replaced; `0` is a real value |
| `trailbeam.body.offloaded_size` | int | when the body is a pointer and the size attribute is there | the SQS Extended Client's payload size in bytes, from the message attribute `ExtendedPayloadSize`, else the legacy `SQSLargePayloadSize`: a `StringValue` of 1 to 15 digits. Set only when the body is a pointer (15.4, the class-name test), with or without capture. `messaging.message.body.size` stays the size of the pointer itself. |
| `trailbeam.body.envelope` | string | may | `sns` (a JSON object with `"Type": "Notification"` and `TopicArn`) or `eventbridge` (with `detail-type`, `detail` and `source`): the body is a delivery envelope, not the producer's own payload |
| `trailbeam.tenant` | string | when configured and found | the tenant, at most 256 characters |
| `trailbeam.tenant.source` | string | with `trailbeam.tenant` | `message_attribute` or `body_path` |
| `trailbeam.message_group_id` | string | when SQS has one | `MessageGroupId`: from the request on a send, from the system attribute on a receive |
| `trailbeam.sequence_number` | string | when SQS returns one | `SequenceNumber` (FIFO queues): from the send response, or from the system attribute on a receive. A string, because it is a decimal number of up to 128 bits. |

Where each value comes from:

| | Send (client hooks) | Receive (client hooks) | Lambda wrapper |
|---|---|---|---|
| body | `MessageBody` of the request (`SendMessage`), or of the request entry whose `Id` equals the `Successful[]` entry's `Id` (`SendMessageBatch`) | `Messages[].Body` | `Records[].body` |
| MD5 checked against | `MD5OfMessageBody` of the response or `Successful[]` entry | `MD5OfBody` | `md5OfBody` |
| tenant attribute | `MessageAttributes[name].StringValue` of the request (entry) | `MessageAttributes[name].StringValue` | `messageAttributes[name].stringValue` |
| offloaded size | `MessageAttributes[ExtendedPayloadSize or SQSLargePayloadSize].StringValue` of the request (entry) | the same, of `Messages[].MessageAttributes` | `messageAttributes[...].stringValue` |
| sequence number | `SequenceNumber` of the response or entry | system attribute `SequenceNumber` | `attributes.SequenceNumber` |

A failed batch entry produces no `trailbeam send` (section 4.1), so it has no body either.

**Tenant.** The message attribute is tried first, then the body path. The body path is a dotted path of
object keys (`customer.id`) into a JSON body; the value must be a string or a number, and a number is
written as the language prints it, so `42` becomes `"42"` (use string IDs if they can exceed 2^53).
A value that is empty, longer than 256 characters (code points) or holds a lone UTF-16 surrogate (which a JSON
escape such as `\ud800` can carry, and which cannot be exported as UTF-8) is not found: the attribute falls
through to the body path, and neither `trailbeam.tenant` nor `trailbeam.tenant.source` is set (QV-549).
Reading the tenant from the body parses the body in the process. That does not export the body; only
capture does. For a receive, the hooks add the tenant attribute name to `MessageAttributeNames` unless
the caller already asked for it, `All` or `.*`, and do the same for `ExtendedPayloadSize` and
`SQSLargePayloadSize`. That changes what SQS returns, not the message's state; a message without
those attributes comes back as before.

The Lambda wrapper also sets, on every `trailbeam receive` and `trailbeam outcome`:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.batch.size` | int | must (3.2) | number of SQS records in the event |
| `trailbeam.batch.index` | int | must (3.2) | 0-based position of this record among them |
| `trailbeam.batch.reported_failure_count` | int | outcome, when the handler returned (3.2) | how many records were in a valid `batchItemFailures` list, `0` when there was none. Omitted when the list was invalid (every record is then `failed_invalid_response`) and when the handler threw. |

These are not `messaging.batch.message_count`: the semantic conventions say not to set it on spans
that operate on a single message, and each of these spans is one record.

### 15.3 Redaction

Redaction runs in the package, before the span is exported. Both packages implement exactly the rules
below, and both are tested against the `capture` vectors in
[`span-contract-vectors.json`](span-contract-vectors.json).

**JSON bodies.** A body is JSON if it parses as one strict JSON document (RFC 8259), with
whitespace allowed around it. The package copies the body and rewrites only what it redacts, so the
output keeps the input's formatting and number text:

- A member whose key matches a **redact key** has its whole value (string, number, object or array)
  replaced by the string `"[REDACTED]"`. A key without a `.` matches the member's name at any depth. A
  key with a `.` matches the full path of object keys from the root (`customer.name`); arrays add no
  segment. Keys compare ASCII-case-insensitively. Each replaced value counts 1.
- Any other string value whose text, after whitespace, starts with `{` or `[` and is itself JSON (an SNS
  envelope's `Message`, for one) is redacted by these same rules. If that changed anything, it is
  written back as a JSON string.
- Any other string value gets the text rules below. A string that changes is written back as a JSON
  string, with no `\u` escapes beyond the ones JSON requires.
- Nesting deeper than 100 levels is a redaction failure.

**S3 pointers are not redacted.** A body that parses as exactly an SQS Extended Client pointer, a
two-item array whose first item is `"software.amazon.payloadoffloading.PayloadS3Pointer"` and whose
second is an object with exactly the members `s3BucketName` and `s3Key`, both strings, is exported
without any redaction: `redacted_count` is `0`. It holds no payload, and the patterns would rewrite
it (`long_number` matched 14,878 of 100,000 uuid4 keys, and every bucket name with a 12-digit
account ID), so the stored pointer would name an S3 object that does not exist (QV-60). It is
written back in one compact form, `["software.amazon.payloadoffloading.PayloadS3Pointer",{"s3BucketName":B,"s3Key":K}]`,
with `B` and `K` encoded as JSON strings as above, so that nothing beyond the bucket and the key
(the losing copy of a duplicate member, say) is exported. Any other shape, an extra member for one,
is redacted as usual. This applies to the whole body only, not to a pointer inside a string.

**Text bodies** (anything that is not JSON), and Lambda error messages, get the text rules:

1. `key=value` and `key: value` pairs for the redact keys without a `.`: the value (to the next space,
   tab, newline, `,`, `;` or `&`, or a whole `"..."` or `'...'`) is replaced by `[REDACTED]`.
2. The built-in patterns, in this order, each match replaced by `[REDACTED]`:

| Pattern | Matches |
|---|---|
| `aws_access_key` | `AKIA` or `ASIA` and 16 upper-case letters or digits |
| `bearer` | `Bearer ` or `bearer ` and the token after it |
| `email` | an email address |
| `long_number` | 9 or more digits, single spaces or hyphens allowed between them: card numbers, phone numbers, US SSNs. It also hides AWS account IDs and long order numbers; turn it off if that is too much. |

The regular expressions are in `_capture.py` and `capture.js`. They use ASCII classes only, so
Python's `re` and JavaScript's `RegExp` match the same strings.

Default redact keys: `password`, `passwd`, `secret`, `token`, `access_token`, `refresh_token`,
`authorization`, `api_key`, `apikey`, `ssn`, `card_number`, `cardnumber`, `cvv`, `cvc`. A configured
key may contain only `A-Z a-z 0-9 _ . -`; a package refuses anything else at install time, as it does
an unknown pattern name.

**Fail closed.** If redaction throws, or its result cannot be encoded as UTF-8 (a lone surrogate), the
body is not exported (`redaction_failed`). Redaction is pattern matching. It removes what the keys and
patterns describe, and nothing else; that is why capture is opt-in per queue.

### 15.4 `trailbeam.body.capture_status`

Set by a 3.2 package on every send and receive whose body it saw. Checked in this order:

| Value | Meaning |
|---|---|
| `off` | the queue is not in the body queue list |
| `md5_mismatch` | the MD5 of the body's UTF-8 bytes does not equal SQS's MD5 for the message, so the body the package holds is not the one SQS stored. Not exported. If there is no MD5 to check against, the check is skipped. |
| `redaction_failed` | 15.3. Not exported. |
| `exceeds_capture_limit` | the redacted body is longer than the capture limit in UTF-8 bytes. Not exported, not truncated. |
| `offloaded_to_s3` | the body is an SQS Extended Client pointer: a JSON array of two items whose first is `"software.amazon.payloadoffloading.PayloadS3Pointer"`. The pointer is exported as the body, unredacted if it has exactly the shape in 15.3; the payload in S3 is never fetched. Its size is `trailbeam.body.offloaded_size` (15.2). |
| `captured` | exported in `trailbeam.body` |

Trailbeam **should** work out two more reasons itself, for a message with no captured body: **producer not
instrumented** (no `trailbeam send`, and no receive captured it) and **package too old** (spans from
before 3.2, with no status). It shows the reason instead of an empty body.

**Which copy Trailbeam keeps.** With capture on, a body can arrive from the send and from each receive.
Trailbeam keeps one body per message ID, preferring the send's, because the producer's copy is the
payload before any delivery envelope. The receive copies are the fallback for producers that don't run
a Trailbeam package. The packages don't try to avoid the duplicate: telling a receive that its producer
was instrumented would mean adding a marker to the message, and the packages don't change SQS messages (the
SNS publish ID of section 21.2 is the one marker they add, on SNS publishes only).

The default limit of 16 KiB, and the hard limit of 256 KiB, are a judgment, not measured. A body
travels as one span attribute in an OTLP export batch. The OpenTelemetry SDKs set no attribute length
limit by default, but large spans mean large export requests, and many collectors and Trailbeam's
ingest bound the request size [estimate: not measured]. SQS itself accepts bodies up to 1 MiB
(1,048,576 bytes) since August 2025
([announcement](https://aws.amazon.com/about-aws/whats-new/2025/08/amazon-sqs-max-payload-size-1mib),
[quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)).

### 15.5 Lambda error text

When a handler throws, and the record's queue is in the error queue list, each record's
`trailbeam outcome` carries `trailbeam.error_message`: the thrown error's message (`str(e)` in Python;
`err.message` in Node.js, or the value itself if a string was thrown), after the text rules of 15.3,
cut to its first 1,024 Unicode code points. If redaction fails, the attribute is omitted. Error text
for other consumers is not in 3.2: they have no handler wrapper, so the packages never see the
exception.

Error text has one gate, the package's error queue list. Unlike bodies (15.1), the servers add no second
gate: `TRAILBEAM_STORE_BODIES` does not cover `trailbeam.error_message`, and the open-source server
stores it whenever a package sends it.

### 15.6 Verified and not verified

Verified:

- The FIFO record fields (`MessageGroupId`, `SequenceNumber`, `md5OfBody`, `messageAttributes`, `body`) are
  in the AWS sample events in
  [Using Lambda with Amazon SQS](https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html) (checked
  2026-11-16).
- `messaging.message.body.size` (int, bytes) and the advice not to set `messaging.batch.message_count` on
  single-message spans are from the
  [messaging attribute registry](https://opentelemetry.io/docs/specs/semconv/registry/attributes/messaging/)
  (checked 2026-11-16). The semantic conventions have no generic message group attribute, so the FIFO
  names are ours.
- The pointer class name `software.amazon.payloadoffloading.PayloadS3Pointer`, from
  [payload-offloading-java-common-lib-for-aws](https://github.com/awslabs/payload-offloading-java-common-lib-for-aws/blob/master/src/main/java/software/amazon/payloadoffloading/PayloadS3Pointer.java).
- Both packages produce identical redaction, tenant and error-text output for every vector.
- Body, MD5 check, tenant attribute and message group against moto's SQS (Python tests).

- The pointer as a two-item array with members `s3BucketName` and `s3Key`, and the
  `ExtendedPayloadSize` message attribute on the send request and the receive response, on real SQS
  and S3 with AWS's Python Extended Client (`amazon-sqs-extended-client` 1.0.1) (QV-60, 2026-11-16).

Not verified:

- The Java and Node.js Extended Clients' pointer bytes. The Python client writes the same class name
  and member names as the Java library.
- `SequenceNumber` on a real FIFO queue: moto returns none, so the tests check it on canned responses.
  ElasticMQ and AWS were not run for 3.2.
- How large a span Trailbeam's ingest and common collectors accept (15.4).

## 16. Changes in revision 3.2

| 3.1 | 3.2 |
|---|---|
| no message contents: "the hooks must not request message attributes or read the body" | body size always; tenant, FIFO group and sequence number when present; body and Lambda error text opt-in per queue, redacted in the package (section 15) |
| receive hooks asked for five system attributes | also `MessageGroupId` and `SequenceNumber`, and the configured tenant message attribute |
| Lambda spans did not say where a record sat in its batch | `trailbeam.batch.size`, `trailbeam.batch.index`, and on outcomes `trailbeam.batch.reported_failure_count` |
| exception class name only | plus `trailbeam.error_message`, opt-in and redacted |
| | before release (QV-63): an exact S3 pointer is exported unredacted (15.3); `trailbeam.body.offloaded_size` from the Extended Client's size attribute, which the receive hooks ask for |

`trailbeam.schema_version` stays `3`: every new attribute is optional, Trailbeam requires none of them
(section 4.5 is unchanged), and a Trailbeam built for 3.1 ignores them.

## 17. The test span of `trailbeam doctor` (QV-148)

`trailbeam doctor` checks that a span sent to ingest is stored and can be read back. It sends one **probe**: a
span in the `trailbeam` scope that the packages never emit, which Trailbeam stores apart from the spans so it
never shows as a message.

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.schema_version` | int | must | `2` or `3`, as any span (section 4.5) |
| `trailbeam.kind` | string | must | `trailbeam.probe` |
| `trailbeam.probe.id` | string | must | 8 to 64 characters, each a letter, a digit, `-` or `_` |

Trailbeam reads no other attribute of a probe, and not its times or trace: it records the probe's ID and when it
stored it (its own clock). A probe is **not** a span: it has no row, it is in no message, page, count, rollup,
retention pass or `last_row`/`last_span_ns`, and it is not counted as inserted. Probes are stored after the
spans of the same export, on the same writer (so a probe stored says the export path works), and are kept for
at least a day. `GET /api/probes/{id}` answers when it was stored, or 404 ([`openapi.yaml`](openapi.yaml)).

An export carries at most **8** probes (`trailbeam doctor` sends 1); Trailbeam rejects the rest, with the
reason. The probes of one export are stored in one write transaction, whose time counts toward backpressure as
the spans' write does.

A rejected probe is rejected as a span would be: it counts as one rejected span, in
`partial_success.rejected_spans` and in `GET /api/health` `ingest.rejected`, and its reason is in
`partial_success.error_message`. Each reason starts with fixed text, so `trailbeam doctor` tells the cases apart:

| Reason starts with | When |
|---|---|
| `probe span without a trailbeam.probe.id` | the probe has no valid `trailbeam.probe.id` |
| `probe span not stored:` | the store does not keep probes |
| `probe span over the limit of` | the export carries more than 8 probes |
| `unknown trailbeam.kind 'trailbeam.probe'` | the answer of a Trailbeam older than this section (0.3 and before); nothing else in that export is affected |

A wrong `trailbeam.schema_version` is rejected with the reason any span gets (section 4.5). `trailbeam doctor`
reports each case as such, and does not count its own rejected probe among the rejected spans it reports.

`trailbeam.schema_version` stays `3`: nothing the packages send changes.

## 18. `trailbeam purge` (revision 3.3)

`PurgeQueue` deletes every message in a queue, including messages in flight, without a receipt handle and
without a `DeleteMessage` per message. Before 3.3 no span recorded it, so a message sent and then purged kept
one "Sent" step and no delete, and Trailbeam showed it as stuck until retention removed it (QV-245).

The client hooks emit one `trailbeam purge` per `PurgeQueue` call, after the response or the error, with the
attributes of section 3 (its `messaging.operation.name` is `PurgeQueue`, its interval and call-order ticks
are the call's, section 2 and 2a) and these:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.result` | string | must | `ok` if SQS returned success, `failed` otherwise |
| `trailbeam.error_code` | string | must if failed | the SQS error code as the SDK reports it, without a protocol namespace, such as `PurgeQueueInProgress` (an SDK may report the legacy query code instead, such as `AWS.SimpleQueueService.NonExistentQueue` for `QueueDoesNotExist`), or the SDK error name if there is no code |

A purge span carries no `messaging.message.id` and no receipt-handle hash: SQS does not say which messages it
deleted. If the call throws before any response, the span is still emitted, with `trailbeam.result = failed`.
`messaging.operation.type` is `purge`, a custom value: the OpenTelemetry messaging conventions define none for
purging a queue. Test vectors: `purge` in [`span-contract-vectors.json`](span-contract-vectors.json); each
package **must** produce exactly the attributes of each case.

**What SQS does.** The
[PurgeQueue API reference](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_PurgeQueue.html)
says the deletion "takes up to 60 seconds", that messages sent before the call "might be received but are
deleted within the next minute", and that messages sent after it "might be deleted while the queue is being
purged" (checked 2026-11-23). So a successful purge removes every message that was in the queue when the call started, and may
remove messages that arrive within 60 seconds of its end. Trailbeam calls that span of time, from the call's
start to 60 seconds after its end, the purge's **window**.

**How Trailbeam reads it.** Only `trailbeam.result = ok` purges count. A message is on the queue of its latest
receive, else of its send (its `current_queue` in the API). A purge is of the queue its span names, matched by
**queue key**: the account, region and name that `aws.sqs.queue.url` says, as for every other queue view, not by
name alone. Two queues called `orders` in different accounts or regions are two queues, and a purge of one changes
no message of the other. A key that says less (no URL, or an emulator's URL that names no region) is the one queue
it fits that says more, when there is exactly one; when two fit, it is neither. For a message on a purged queue
that has no final delete (section 4.3) and no delete inferred from a Lambda outcome:

- **Purged:** the purge started after the message's newest step ended, on the hosts' clocks (`clock`, section
  9a: newest step's end < purge's start). Trailbeam shows it as "Purged (observed: PurgeQueue at *start of the
  purge*)", not as stuck. If several purges qualify, the earliest one is shown. The purge is observed; that it
  removed this message is what SQS's documentation says it does, so the step says so and carries the purge's
  span. `process_order` is not used: two calls of one process are on one clock, and a purge made in another
  process can only be ordered by the clock.
- **Possibly purged:** not purged by the rule above, but the message's newest step ended inside a purge's window
  (from its start to 60 seconds after its end). SQS may or may not have deleted it. Trailbeam shows "possibly
  purged (PurgeQueue at *start*)". It stays on the Stuck list, with that label, because a message that was not
  purged and has no delete really is stuck.
- A message whose newest step ended after the window is not affected by the purge.

A step after the purge (a later receive) means the message was not purged by it, and the rules above are
applied to that newest step. A failed purge is stored and changes no message. The purge is shown on the
message's timeline as an observed step of the queue (`queue_purged`), placed by the proven order (section 9a).

**Older Trailbeams.** A Trailbeam built before 3.3 rejects the span as an unknown `trailbeam.kind` and says
so in `partial_success`; the other spans of the export are stored as usual, and its messages show as before.
A 3.3 Trailbeam reads spans from older packages, which never purge.

**Not observed.** A purge made by a client without Trailbeam (the AWS console, the CLI, another SDK) is not
seen; its messages still show as stuck.

## 19. Changes in revision 3.3

| 3.2 | 3.3 |
|---|---|
| `PurgeQueue` was not hooked: purged messages showed as stuck | `trailbeam purge`, kind `sqs.purge`, one per call, with `trailbeam.result` and the call's interval and ticks (section 18) |
| | Trailbeam shows messages a purge removed as "Purged", and messages in its window as "possibly purged" |
| | the end of the retention period is named as unobservable (section 9) |

`trailbeam.schema_version` stays `3`: the span is optional, Trailbeam requires it for nothing, and spans of
3.2 and before are read as they were.

## 20. The Java package (QV-319)

The jar `trailbeam-aws-sdk-v2` ([`java/`](../java/README.md)) emits the spans of this contract, revision 3.3,
for the AWS SDK for Java v2 (2.17 or later, Java 11 or later). It registers a global `ExecutionInterceptor`
through the SDK's classpath file `software/amazon/awssdk/global/handlers/execution.interceptors`, so the
application changes no code, and it ships a Lambda handler wrapper. Like the other packages it has its own
always-on tracer provider (a relocated copy of the OpenTelemetry SDK) and exports OTLP over HTTP. Everything
in sections 1 to 19 applies to it as written, except where this section says how Java does it. It adds no
attribute and changes no rule, so `trailbeam.schema_version` stays `3`. Its evidence is the QV-312 spike
(report document `report` on QV-312, section 3) and the conformance kit, which CI runs alone, beside the
OpenTelemetry Java agent (also at 0% sampling), beside dd-java-agent and in Spring Boot executable jars.

### 20.1 Parent

The SDK runs global interceptors in `HashMap` order, not classpath order, so the jar can't rely on running
after an agent's interceptor and reading the active span. It reads the parent from the outgoing HTTP request in
`beforeTransmission`, after every interceptor has changed it: the `X-Amzn-Trace-Id` header (`Root=...;Parent=...`)
if it has one, else `traceparent`. The OpenTelemetry Java agent and dd-java-agent both put one there, also when
their sampler dropped the span, so the Trailbeam span shares the stock span's trace ID either way. With no
header, the span is a root span.

**A `ReceiveMessage` in a polling loop has no stock span.** Neither agent creates a span for a receive unless a
span is already active, and a consumer's polling loop usually has none. Its `trailbeam receive` spans are then
root spans. Trailbeam reads only Trailbeam spans, so its timeline doesn't change; only a trace viewer shows
the receive in a trace of its own. The conformance kit checks exactly this (its variant option
`receive_roots`): beside either agent, every send and settle span has a parent, and receives may be roots.

### 20.2 Time, call order and identity

- Times are `Instant.now()` in nanoseconds since the epoch, the wall clock (section 2). In `beforeExecution`,
  `trailbeam.order.issued` is ticked, then the start is read, before the SDK marshals, signs and sends the request and
  before any retry. The end is read and `trailbeam.order.returned` ticked in `afterExecution` or
  `onExecutionFailure`.
- The call-order counter (section 2a) is one per class loader that loads the jar: one per process for a normal
  application, one per webapp in an application server. It is an `AtomicLong`, so it is strictly increasing
  and safe from every thread, which is what section 2a's argument needs.
- `thread.name` is read in `beforeExecution`, on the thread that made the call. An async client completes its
  response on an SDK thread, which says nothing about the consumer.
- `service.instance.id` and `messaging.client.id` follow section 5; the random ID is chosen once per class
  loader, when the jar's tracer provider is created.
- **SnapStart.** One snapshot becomes many execution environments, which would share one counter scope and one
  instance ID. After a restore the jar chooses a new `trailbeam.order.scope` (its counter starts again at 1)
  and a new `service.instance.id`, through the `org.crac` hooks SnapStart runs, and it flushes before the
  snapshot. Without `org.crac` on the classpath, the application calls `Trailbeam.afterRestore()` itself.

### 20.3 Lambda wrapper

The wrapper is a handler class (`app.trailbeam.sqs.TrailbeamSqsLambdaWrapper::handleRequest`) that loads the
real handler named in `TRAILBEAM_LAMBDA_HANDLER`, or a base class the handler extends (`TrailbeamSqsHandler`).
It follows sections 2, 2a, 4.4 and 15.5 like the other wrappers. `trailbeam.error_type` is the fully qualified
class name (`java.lang.RuntimeException`), because that is what Lambda's Java runtime reports as `errorType`,
and the kit compares the two. Its parent is the invocation's X-Ray trace header (the system property
`com.amazonaws.xray.traceHeader`, else `_X_AMZN_TRACE_ID`), or none.

### 20.4 Configuration and failure

The jar reads the environment variables of sections 2, 7 and 15.1; there are no options in code. It never
throws into an SQS call or an invocation. Where Python and Node.js refuse a bad setting at install time (an
invalid redact key, an unknown pattern, an out-of-range `TRAILBEAM_CAPTURE_MAX_BYTES`), the jar logs one
warning and exports no body and no error text: the spans of a listed queue carry
`trailbeam.body.capture_status = redaction_failed` until the setting is fixed (section 15.4).

To read the receive count and the other attributes Trailbeam needs, the interceptor adds their names to each
`ReceiveMessage` request: in `messageSystemAttributeNames` on SDK 2.25 and later, in `attributeNames` before
that, plus the tenant message attribute (if configured) and the SQS Extended Client's size attributes. It
keeps every name the application asked for and leaves `All` (and `.*`) alone. This changes what SQS returns,
not the message, and the jar makes no SQS call of its own.

### 20.5 Not covered

AWS SDK for Java v1 and Java 8 are not supported (QV-312 report, section 9). A client built without the global
interceptor file on its classpath (an uber jar that dropped it, see the Java README) emits nothing until the
interceptor is registered by hand.

## 21. SNS fan-out (revision 3.4)

A message that reaches SQS through an SNS topic has no `SendMessage` that Trailbeam could see: SNS makes that call.
Before 3.4 its timeline started at the first receive, with no sender. Revision 3.4 records the `Publish` and joins
it to the receives, through one of two keys:

- **Raw delivery off** (the default for a subscription): the SQS body is SNS's JSON envelope, and its `MessageId` is
  the publish's SNS message ID. The receive reads it (21.3).
- **Raw delivery on**: the body is the message as published, and the SNS message ID does not reach the queue. SNS
  passes the published message attributes on as SQS message attributes, so the publish hooks add one,
  `trailbeam.publish_id` (21.2), and the receive reads it.

One publish to a topic with several queue subscriptions reaches each queue as a different SQS message, with its own
SQS message ID. All of them join the one publish.

The Python and Node.js packages implement this section. The .NET add-on implements the publish side, 21.1 and 21.2
(its pipeline handler hooks SNS clients too, QV-935), and its SNS Lambda wrapper reads the publish ID (section 29).
The Go add-on implements the publish side too (SNS clients built with its middleware, QV-937), and its SNS Lambda
wrapper reads the publish ID as well. The Java add-on (section 20) hooks no SNS client, so a publish from it is not
recorded. The SQS receives of the Java, .NET and Go add-ons read neither the `trailbeam.publish_id` attribute nor the envelope, so they
carry no SNS attributes. With body capture on, the Java and .NET add-ons label a captured SNS or EventBridge body
`trailbeam.body.envelope` (section 15); that is the only use their SQS receives make of it.

### 21.1 `trailbeam publish`

The client hooks of SNS clients (boto3 `sns` clients in Python; `SNSClient` passed to `instrument` in Node.js; SNS
clients built with `trailbeamsqs.AppendMiddlewares` in Go)
emit one `trailbeam publish` per message SNS accepted, from the response: one for a `Publish`, one per
`Successful[]` entry of a `PublishBatch`. A failed publish or entry has no span. A `Publish` without a `TopicArn`
(to a phone number, or with `TargetArn` to a mobile endpoint) has no span and is not changed: it has no topic, so
no queue subscription. The span has the attributes of section 3, with the call's interval and call-order ticks
(sections 2 and 2a), and these:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `messaging.system.name` | string | must | `aws.sns` |
| `messaging.destination.name` | string | must | the topic name, the last `:` field of `TopicArn` |
| `aws.sns.topic.arn` | string | must | the request's `TopicArn`, verbatim (an OpenTelemetry semantic-convention name) |
| `messaging.message.id` | string | must | the SNS `MessageId` from the response or `Successful[]` entry |
| `trailbeam.batch_entry_id` | string | must for batch | the entry `Id` |
| `trailbeam.sns.publish_id` | string | when added | the `trailbeam.publish_id` the hooks added to this message (21.2) |
| `trailbeam.sns.publish_id_skipped` | string | when not added | why not: `off`, `json_structure`, `attribute_limit` or `size_limit` (21.2) |
| `messaging.message.body.size` | int | unless `MessageStructure` is `json` | UTF-8 length of `Message` in bytes. With `MessageStructure: json`, `Message` holds one text per protocol, and its size is not the size any queue receives. |
| `trailbeam.message_group_id` | string | when there is one | `MessageGroupId` of the request (entry): FIFO topics |
| `trailbeam.sequence_number` | string | when SNS returns one | `SequenceNumber` of the response (entry): FIFO topics |

The span carries no `aws.sqs.queue.url`. Its parent is the stock instrumentation's span for the call, as for SQS
(section 2). Test vectors: `sns.publish` in [`span-contract-vectors.json`](span-contract-vectors.json).

### 21.2 The publish ID

Before a `Publish` or `PublishBatch` to a topic is sent, the hooks add to each message the attribute
`trailbeam.publish_id`, `DataType` `String`, value a new lower-case UUID v4, and record it on the message's span. They
add it to a copy: the caller's request, entries and attribute maps are never modified. A `trailbeam.publish_id`
already in the request (a consumer that republishes a message with all its attributes) is replaced with a new value,
so a republished message is not joined to the earlier publish.

The hooks skip a message, and record why in `trailbeam.sns.publish_id_skipped`, in this order:

| Reason | When | Why |
|---|---|---|
| `off` | injection is turned off (21.4) | |
| `json_structure` | `MessageStructure` is `json` | SNS sends no message attributes for such a message |
| `attribute_limit` | the message already has 10 attributes besides a `trailbeam.publish_id` | with raw delivery on, SNS **discards** a message with more than 10 attributes, "treating them as client-side errors"; the publish itself still succeeds, so the loss would be silent |
| `size_limit` | the call would pass 262,144 bytes with the IDs added | the topic's message size limit (default 262,144) counts `Message` and every attribute's name, type and value; for `PublishBatch` the limit is for the whole batch, so every entry that would get an ID is skipped |

For the size, the hooks count, in UTF-8 bytes, `Message`, `Subject`, and each attribute's name, `DataType` and
`StringValue` or `BinaryValue`, over every entry of the call, plus 62 bytes (name, type and a 36-character UUID)
per ID they would add. They use the default limit even for a topic set to a larger `MaximumMessageSize`, which they
cannot see without an SNS call; such a topic just gets no IDs on messages near 256 KiB. Test vectors: `sns.inject`.

**The stock instrumentation's own attributes.** `opentelemetry-instrumentation-botocore` and
`@opentelemetry/instrumentation-aws-sdk` add trace-context attributes (`traceparent`, and the other fields of the
configured propagator) to a `Publish` when they fit in 10. Both add them before the Trailbeam hook runs (botocore: the
SNS extension's `before_service_call`, called before the `request_hook`; Node.js: `requestPostSpanHook`, called before
the client's middleware stack), so the hook counts them. Checked in `opentelemetry-instrumentation-botocore`
0.66b2 and `@opentelemetry/instrumentation-aws-sdk` 0.78, in the tests. A request hook of the application's own that
runs after Trailbeam's and adds attributes is not counted.

Adding the attribute changes what consumers see: an SQS consumer of a raw-delivery subscription that lists every
message attribute gets one more, and the message has one slot fewer of its 10. Subscription filter policies match
on the attribute names they list, so the extra attribute should not change which subscriptions get a message [not
tested].

### 21.3 On a receive

On every `trailbeam receive` (client hooks and Lambda wrapper):

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.sns.publish_id` | string | when the message has one | the message attribute `trailbeam.publish_id`'s `StringValue` (`stringValue` in a Lambda record), if it is 1 to 64 letters, digits or `-` |
| `trailbeam.sns.message_id` | string | envelope read and found | the envelope's `MessageId` |
| `trailbeam.sns.topic_arn` | string | with `trailbeam.sns.message_id` | the envelope's `TopicArn` |
| `trailbeam.sns.timestamp_ms` | int | with `trailbeam.sns.message_id`, when valid | the envelope's `Timestamp`, epoch milliseconds |

The client receive hooks add `trailbeam.publish_id` to `MessageAttributeNames` (section 4.2); a Lambda record
carries every message attribute.

**The envelope.** The body is an SNS envelope if it is one JSON object with `Type` equal to `Notification`, a
`MessageId` of 1 to 100 letters, digits or `-`, and a `TopicArn` of the form `arn:<partition>:sns:<region>:<12-digit
account>:<topic name>`. `Timestamp` is SNS's publish time in the form `2021-02-16T21:41:19.978Z` (UTC, 0 to 9
fractional digits, which are cut, not rounded, to milliseconds); a missing or invalid one is omitted, and the other
two fields are still recorded. Nothing else in the envelope (`Message`, `Subject`, `MessageAttributes`, the
signature) is read or exported. Test vectors: `sns.timestamps` and `sns.receive`.

**When the envelope is read.** On every queue, including queues whose body is not captured (section 15.1). This is
an exception to body capture being off by default, and it is limited to the three fields above. (3.5: section 23 is the
other, for EventBridge and S3 bodies.) The body itself,
and every other envelope field, is never exported. No option turns it on or off. (Board decision, QV-302,
2026-11-23.) The publish ID is a message attribute, not the body, and is also read on every queue.

**Which bodies are read** (here and in section 23). A body is read for an envelope only if it starts (after
whitespace) with `{`, contains `"Notification"` (section 23's markers for its readings), is at most 524,288 UTF-8
bytes, and has at most 10,000 JSON objects and arrays, nested ones included (counted as the `{` and `[` outside its
strings). Any other body is not parsed at all, and its receive has none of these attributes. A real envelope fits both:
SNS and EventBridge documented 256 KiB as their largest message and event [not checked for this change whether either
has raised it], and an envelope's own fields are at depth 1 or 2. The limits keep a crafted body (SQS allows 1 MiB) from costing the consumer much time on a queue that never
asked for its bodies to be read. A receive parses its body at most once for this section and section 23 together.
(QV-515.)

### 21.4 Configuration

| Option (Python / Node.js) | Environment variable | Default |
|---|---|---|
| `sns.inject` / `sns.inject` | `TRAILBEAM_SNS_INJECT`: `off`, `false`, `0` or `no` turn it off | on |

The `sns` group is given to `install` and to the Lambda wrappers like the groups of section 15.1, and replaces its
environment variables as a whole. Injection is configured where messages are published. Envelope reading has no
option (21.3).

### 21.5 How Trailbeam reads it

- A receive **joins** a publish when its `trailbeam.sns.message_id` and `trailbeam.sns.topic_arn` equal the
  publish's `messaging.message.id` and `aws.sns.topic.arn`, or its `trailbeam.sns.publish_id` equals the publish's.
  Every SQS message whose receives join one publish shows that publish as an observed step, "Published to topic
  *name*", with its span. A publish lists the SQS messages it reached, by queue.
- A message that also has a `trailbeam send` is not joined through `trailbeam.sns.publish_id`: SNS made no send that a
  package could see, so its publish ID was copied by a process that re-sent the message.
- **SNS delivery time**: `trailbeam.sent_timestamp_ms − trailbeam.sns.timestamp_ms` of the message's first receive,
  shown on the publish step. Both are AWS clocks (SNS's and SQS's), not a host clock; Trailbeam shows the value as
  measured, and does not compare either timestamp with a host clock. Raw delivery has no envelope timestamp, so no
  delivery time.
- **Order** is section 9a's: the publish is ordered before a receive only by `clock` or `process_order`. "A receive
  comes after its publish" is not a source.
- **Arrived via SNS**: a receive with `trailbeam.sns.topic_arn` and no joined publish (the publisher runs no Trailbeam
  package) shows "Arrived via SNS topic *name*", observed from the envelope, before that receive and ordered only
  through it, like the dead-letter move of section 9b. A message that also has a `trailbeam send` shows no such step:
  the send put it on the queue, so the envelope is in a body a process re-sent, not proof that SNS delivered it (as
  for section 23.3's inferred steps).
- SNS can deliver one publish to a queue more than once [not checked for 3.4: standard topics are documented as
  at-least-once]. Each delivery is its own SQS message; each joins the publish.

In the API (`GET /api/messages/{message_id}`, [`openapi.yaml`](openapi.yaml)) the publish is a `published` step
(`source: sns_publish`, `joined_by`, `reached`, `sns_delivery_ms` when joined through the envelope) and the arrival
an `arrived_via_sns` step (`source: sns_envelope`, a window ending at the receive, no time of its own). A publish is
the topic's step, not the message's: it does not change the message's first seen, last seen, state or list pages.
Each store keeps publishes apart from messages, like purges (SQLite: rows of `spans` with no message, schema 20;
Postgres: `sns_publishes` and `sns_receives`, schema 13), and retention drops a publish by its own time against the
cutoff of the topic's name (`--retention-queues` takes it like a queue name).

### 21.6 Verified and not verified

Verified:

- The envelope's fields, that `MessageId` is the same on SNS's retries, and the `Timestamp` format, from
  [HTTP/HTTPS notification JSON format](https://docs.aws.amazon.com/sns/latest/dg/http-notification-json.html) and
  [Amazon SNS raw message delivery](https://docs.aws.amazon.com/sns/latest/dg/sns-large-payload-raw-message-delivery.html)
  (checked 2026-11-23).
- The 10-attribute limit with raw delivery on, and that SNS discards a message over it; the attribute name rules
  (`trailbeam.publish_id` is allowed: letters, digits, `_`, `-`, `.`, not starting with `AWS.` or `Amazon.`); that
  attribute names, types and values count toward the size limit; and that a message with `MessageStructure: json`
  carries no attributes: [Amazon SNS message attributes](https://docs.aws.amazon.com/sns/latest/dg/sns-message-attributes.html)
  (checked 2026-11-23). The batch size rule: [PublishBatch](https://docs.aws.amazon.com/sns/latest/api/API_PublishBatch.html).
- `aws.sns.topic.arn` and `messaging.system.name = aws.sns` in the semantic conventions
  ([`model/aws/registry.yaml`](https://github.com/open-telemetry/semantic-conventions/blob/main/model/aws/registry.yaml),
  [`model/messaging/registry.yaml`](https://github.com/open-telemetry/semantic-conventions/blob/main/model/messaging/registry.yaml),
  checked 2026-11-23; both `development`).
- End to end in moto 5.2.6 (Python tests): one publish to a topic with a raw and a non-raw queue subscription; the
  envelope's `MessageId` equals the publish's, the raw delivery carries `trailbeam.publish_id`, and the two SQS
  message IDs differ from the SNS one. The order of the stock trace-context attributes and the publish ID, with the
  stock instrumentation of each language.

Not verified:

- SNS and SQS on AWS. moto's envelope matches AWS's documented one; AWS was not run for 3.4.
- How far apart SNS's `Timestamp` and SQS's `SentTimestamp` clocks can be on AWS, so how exact the delivery time is.

## 22. Changes in revision 3.4

| 3.3 | 3.4 |
|---|---|
| a message that came through SNS had no sender | `trailbeam publish`, kind `sns.publish`, from SNS clients' `Publish` and `PublishBatch` (21.1) |
| the packages never changed a message | SNS publishes get one `trailbeam.publish_id` attribute, unless it would cost the message (21.2), or injection is off |
| | receives carry the publish ID and, on every queue, the SNS envelope's `MessageId`, `TopicArn` and `Timestamp`, and nothing else from the body (21.3) |
| | Trailbeam joins receives to their publish, shows the SNS delivery time, and "Arrived via SNS" for publishers without a package (21.5) |

`trailbeam.schema_version` stays `3`: the span and the receive attributes are optional, Trailbeam requires them for
nothing, and spans of 3.3 and before are read as they were. A Trailbeam built before 3.4 rejects `trailbeam publish` as
an unknown kind, in `partial_success`, and stores the rest of the export.

## 23. EventBridge and S3 notification origins (revision 3.5)

An EventBridge rule with an SQS target, and an S3 bucket's event notification to SQS, send messages that no call of the
team's code sends: EventBridge and S3 call `SendMessage` themselves. Before 3.5 the timeline of such a message started at
its first receive. Revision 3.5 reads, from the body, what the event says about where it came from, and Trailbeam shows
an **inferred** first step: "Arrived via an EventBridge rule" or "S3 object created" (the S3 event's name). Joining the
message to the `PutEvents` or `PutObject` that caused it is not part of 3.5 (3.6 joins `PutEvents`: section 25; 3.7
joins `PutObject`, `CompleteMultipartUpload` and `CopyObject`: section 27).

The attributes below are on `trailbeam receive` (client hooks and Lambda wrapper), read only when the body is not an SNS
envelope (section 21.3: a receive with `trailbeam.sns.message_id` has none of them). They are read on every queue,
including queues whose body is not captured, except the S3 object key (23.2). Nothing else in the body is read or
exported: not EventBridge's `detail` or `resources`, nor S3's `userIdentity`, `requestParameters` (the requester's IP
address), `responseElements`, object size, `eTag` or `versionId`. Test vectors: `origin.receive` in
[`span-contract-vectors.json`](span-contract-vectors.json).

A body is read only if it starts (after whitespace) with `{`, contains `"detail-type"`, `"aws:s3"` or `s3:TestEvent`, is
within the size and object-and-array limits of section 21.3, and parses as JSON. The same parse serves section 21.3. Texts (`source`, `detail-type`, event name, bucket, configuration ID) are recorded only if they are 1 to
256 characters (Unicode code points); a longer one is left out, or, for a field the match needs, makes the body not
match. Times use the format and rules of the SNS `Timestamp` (section 21.3).

The Python and Node.js packages implement this section. The Java, .NET and Go add-ons read nothing from the body for
it, so their receives carry none of these attributes and get no inferred first step. With body capture on, the Java and .NET add-ons
label a captured SNS or EventBridge body `trailbeam.body.envelope` (section 15); that is the only use they make of it.

### 23.1 EventBridge events

The body is an EventBridge event if it is one JSON object with a `detail` member, an `id` of 1 to 100 letters, digits or
`-`, a non-empty `source` and `detail-type`, and an `account` of 12 digits.

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.eventbridge.event_id` | string | must | `id` |
| `trailbeam.eventbridge.source` | string | must | `source`, for example `aws.ec2` or a custom `com.example.orders` |
| `trailbeam.eventbridge.detail_type` | string | must | `detail-type` |
| `trailbeam.eventbridge.account` | string | must | `account` |
| `trailbeam.eventbridge.region` | string | when valid | `region`, 1 to 32 of `a-z`, `0-9`, `-` |
| `trailbeam.eventbridge.time_ms` | int | when valid | `time`, epoch milliseconds: when the event happened, by EventBridge's or the sender's account |

A rule whose target has an input transformer (or a constant input) sends something else, and matches nothing here; such
a message keeps its timeline as before. The EventBridge event does not name the rule that matched it, so the step cannot
name the rule either.

### 23.2 S3 event notifications

The body is an S3 event notification if it is one JSON object whose `Records` is a non-empty array whose first item has
`eventSource` equal to `aws:s3`, a non-empty `eventName` and a non-empty `s3.bucket.name`. Only the first record is
read.

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.s3.event_name` | string | must | `eventName` as S3 writes it, without the `s3:` prefix: `ObjectCreated:Put`, `ObjectRemoved:Delete`, ...; or `s3:TestEvent` (below) |
| `trailbeam.s3.bucket` | string | must | `s3.bucket.name` (`Bucket` in the test message) |
| `trailbeam.s3.record_count` | int | when more than 1 | the length of `Records` |
| `trailbeam.s3.region` | string | when valid | `awsRegion` |
| `trailbeam.s3.event_time_ms` | int | when valid | `eventTime` (`Time` in the test message), epoch milliseconds: when S3 finished the request |
| `trailbeam.s3.configuration_id` | string | when present | `s3.configurationId`, the ID of the bucket's notification configuration that sent it |
| `trailbeam.s3.sequencer` | string | when valid | `s3.object.sequencer`, 1 to 64 hex digits; S3 sets it only for PUT and DELETE |
| `trailbeam.s3.object_key` | string | only if the queue's body is captured | `s3.object.key` as S3 encodes it (URL-encoded, `red+flower.jpg`), at most 3,072 UTF-8 bytes, redacted by the body's rules (section 15.3) |
| `trailbeam.s3.etag` | string | only if the queue's body is captured, and valid | `s3.object.eTag`, verbatim (S3 writes it without the quotes the call's response has), not redacted (3.7, QV-562) |
| `trailbeam.s3.version_id` | string | only if the queue's body is captured, and valid | `s3.object.versionId`, verbatim, not redacted: present when the bucket has versioning on (3.7, QV-562) |

"Valid" for the eTag and version ID is 27.1's: 1 to 1,024 characters (Unicode code points) with no control character.
They are read only where the key is, because their one use is to tell two writes of that key apart (27.3); on such a
queue the whole body, which holds them, is captured already.

**The object key** is the one field here that is often the team's own data (user IDs, email addresses and file names
are common in keys), so it follows body capture (section 15.1): on a queue whose body is not captured it is not read.
(Board decision, QV-314, 2026-11-24: see 23.5.)

**The test message.** When a notification configuration is saved, S3 sends a message of a different form: one object
with `Service` equal to `Amazon S3`, `Event` equal to `s3:TestEvent`, `Time`, `Bucket`, `RequestId` and `HostId`. Its
receive records `trailbeam.s3.event_name = s3:TestEvent`, the bucket and the time.

S3 can also send to EventBridge (an event with `source` `aws.s3`, read by 23.1) or to an SNS topic (the S3 record is in
the envelope's `Message`, which section 21.3 does not read: such a message shows "Arrived via SNS" only).

### 23.3 How Trailbeam reads it

- A message's receives carrying `trailbeam.eventbridge.event_id` or `trailbeam.s3.event_name` show an **inferred** step
  (`inferred: true`), before the earliest such receive and ordered only through it, like "Arrived via SNS" (21.5):
  `arrived_via_eventbridge` (`source: eventbridge_event`) or `s3_event` (`source: s3_event`). Its label names the
  event's `source` and `detail-type`, or the S3 event name and bucket (and key when recorded); "S3 test message" for
  `s3:TestEvent`.
- It is inferred because nothing observed it: the body has the shape of an event, and anything can send such a body.
  The step is **not** shown when the message has a `trailbeam send` (a process that re-sent the body, a DLQ redrive
  tool for one, made the send that Trailbeam saw), a joined SNS publish, or an "Arrived via SNS" step.
- The step has no time of its own. The event's time is shown beside it, and the **delivery time**,
  `trailbeam.sent_timestamp_ms` of the receive minus the event's time, both AWS clocks, as section 21.5 does for SNS.
  EventBridge's `time` has whole seconds, so its delivery time can be up to a second too long. A negative value is
  shown as measured.
- The step changes nothing else: not the message's first seen, state or list pages. The attributes are stored with the
  receive, as every other attribute (section 4), so no store schema changes.

### 23.4 Verified and not verified

Verified (2026-11-24):

- The EventBridge event's top-level fields, from the
  [event structure reference](https://docs.aws.amazon.com/eventbridge/latest/ref/overiew-event-structure.html) and its
  example (whose `time`, `2022-04-31T17:00:00Z`, is not a date: a vector checks that it is left out).
- The S3 record's fields, that the key is URL-encoded, that `sequencer` is set only for PUT and DELETE, that `eventName`
  has no `s3:` prefix, and the test message, from
  [Event message structure](https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html).
  The page does not say how many records one message holds; both packages read the first and count the rest.

Not verified:

- That an SQS target of a rule receives the event exactly in this form (it is EventBridge's documented target input
  when no input transformer is set; not run on AWS for 3.5).
- S3 and EventBridge on AWS, and how far their clocks and SQS's are apart.
- That messages in an EventBridge target's dead-letter queue (which carry `RULE_ARN` and `ERROR_CODE` message
  attributes) have the event as their body; 3.5 does not read those attributes.

### 23.5 Board decision

Reading these fields on queues whose body is not captured went beyond the board's SNS decision (QV-302, section 21.3),
which covered three SNS fields, so it was put to the board on QV-314. The board decided (2026-11-24): the routing and ID
fields of 23.1 and 23.2 are read on every queue, including queues whose body is not captured; the S3 object key is read
only on a queue whose body is captured, and redacted like the body. No option turns this on or off. Like the SNS
envelope, this is an exception to body capture being off by default, limited to the fields listed above.

## 24. Changes in revision 3.5

| 3.4 | 3.5 |
|---|---|
| a message from an EventBridge rule or an S3 notification had no first step | receives carry the event's routing fields (23.1, 23.2), on every queue; the S3 object key only where the body is captured |
| | Trailbeam shows an inferred "Arrived via an EventBridge rule" or "S3 *event*" step before the receive (23.3) |

`trailbeam.schema_version` stays `3`: the attributes are optional, Trailbeam requires them for nothing, and a Trailbeam
before 3.5 keeps them with the receive and ignores them.

## 25. EventBridge PutEvents (revision 3.6)

Section 23 gives a message that an EventBridge rule sent to SQS an inferred first step, read from its body. Revision 3.6
records the sender: the `PutEvents` call that put the event on the bus. Trailbeam joins it to the receives through the
event's ID: the `EventId` that `PutEvents` returns for an entry is the `id` of the event the rule's SQS target receives,
which the receive already records as `trailbeam.eventbridge.event_id` (23.1). Nothing new is read from the body.

One event can match several rules, and one rule can have several SQS targets. Each target queue gets its own SQS
message, with its own SQS message ID, and all of them join the one `PutEvents` entry.

The Python and Node.js packages implement this section. The Java (section 20), .NET and Go add-ons do not hook
EventBridge clients, and their receives record no event ID (section 23).

### 25.1 `trailbeam put_event`

The client hooks of EventBridge clients (boto3 `events` clients in Python; `EventBridgeClient` passed to `instrument`
in Node.js) emit one `trailbeam put_event` per entry of a `PutEvents` request, in entry order, after the response or
error. An entry EventBridge accepted, one it failed (`FailedEntryCount`, an entry with an `ErrorCode`), and, when the
whole call failed, every entry of the request each get a span. The request is never changed. The span has the
attributes of section 3, with the call's interval and call-order ticks (sections 2 and 2a), and these:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `messaging.system.name` | string | must | `aws.eventbridge`. The semantic conventions define no value for EventBridge [not checked against the registry for 3.6]; this one follows `aws.sns`. |
| `messaging.destination.name` | string | must | the event bus's name: the entry's `EventBusName`, its last `/` field when it is an ARN; `default` when the entry has none |
| `trailbeam.eventbridge.entry_index` | int | must | the entry's index in `Entries`, from 0. The response's entry with the same index is its result. |
| `trailbeam.result` | string | must | `ok` when the result entry has an `EventId`, else `failed` |
| `messaging.message.id` | string | when `ok` | the result entry's `EventId`, if it is 1 to 64 letters, digits or `-`. A result with neither a valid `EventId` nor an `ErrorCode` is `failed`, with the error code `NoEventId`. |
| `trailbeam.error_code` | string | when `failed` | the result entry's `ErrorCode`; for a call that failed as a whole, the call's error code (section 18: no protocol namespace), or the exception's type name when there was no response |
| `trailbeam.eventbridge.event_bus` | string | when the entry has one | `EventBusName`, verbatim: a name or an ARN |
| `trailbeam.eventbridge.source` | string | when valid | the entry's `Source` |
| `trailbeam.eventbridge.detail_type` | string | when valid | the entry's `DetailType` |
| `trailbeam.eventbridge.time_given` | boolean | when the entry has a `Time` | `true`: the event's `time` is the sender's, not EventBridge's (25.3) |
| `messaging.message.body.size` | int | when the entry has a `Detail` string | UTF-8 length of `Detail` in bytes |

`Source` and `DetailType` follow section 23's text rule: recorded only if 1 to 256 characters (Unicode code points).
**Never recorded:** the entry's `Detail` (the event's payload), `Resources`, `TraceHeader`, `Time`'s value, the
result's `ErrorMessage` (it can quote the request), and the request's `EndpointId`. A request whose `Entries` is not a
list, or an entry that is not an object, gets no span for it; an entry with no result entry (a response shorter than
the request) gets none either.

The span carries no `aws.sqs.queue.url`. Its parent is the stock instrumentation's span for the call. Test vectors:
`eventbridge.put_events` in [`span-contract-vectors.json`](span-contract-vectors.json).

### 25.2 On a receive

Nothing changes: section 23.1's attributes, read on every queue under the QV-314 board decision (23.5), are the join's
key (`trailbeam.eventbridge.event_id`) and its time (`trailbeam.eventbridge.time_ms`).

### 25.3 How Trailbeam reads it

- A receive **joins** a `put_event` when its `trailbeam.eventbridge.event_id` equals the span's `messaging.message.id`
  and the span's `trailbeam.result` is `ok`. Every SQS message whose receives join one entry shows it as an
  **observed** step, "Put on EventBridge bus *name*", with its `source` and `detail-type` and the SQS messages it reached,
  by queue. A message that also has a `trailbeam send` (a process re-sent the body) is still joined: the event did
  come from that entry.
- A joined entry replaces section 23.3's inferred "Arrived via an EventBridge rule" step on that message.
- **EventBridge delivery time**: `trailbeam.sent_timestamp_ms − trailbeam.eventbridge.time_ms` of the message's first
  receive, shown on the step. Both are AWS clocks when the entry had no `Time`. With `trailbeam.eventbridge.time_given`
  the event's time is the sender's own value, from the sender's clock or from anywhere, and Trailbeam says so beside
  the value. EventBridge's `time` has whole seconds (23.3), so the value can be up to a second too long. A negative
  value is shown as measured.
- **Order** is section 9a's: the entry is ordered before a receive only by `clock` or `process_order`, as an SNS
  publish (21.5).
- A failed entry reaches no queue and joins nothing. It is stored, and dropped by
  retention like an accepted one.

In the API (`GET /api/messages/{message_id}`, [`openapi.yaml`](openapi.yaml)) the entry is a `put_event` step
(`source: eventbridge_put_events`, `joined_by: event_id`, `reached`, `eventbridge_delivery_ms`). Like an SNS publish
it is the bus's step, not the message's: it does not change the message's first seen, last seen, state or list
pages. Each store keeps `put_event` spans apart from messages (SQLite: rows of `spans` with no message, schema 23;
Postgres: `eventbridge_events`, and the receives' keys in `sns_receives` as `b:<event ID>`, schema 17), and retention
drops one by its own time against the cutoff of the bus's name (`--retention-queues` takes it like a queue name).

### 25.4 Verified and not verified

Verified (2026-11-24):

- `PutEvents`' request and result entries, that a result's index is its request entry's, at most 10 entries, the
  `EventId` length (at most 64), that `EventBusName` is a name or an ARN, that an entry without `Time` gets the call's
  time, and the entry error codes, from [PutEvents](https://docs.aws.amazon.com/eventbridge/latest/APIReference/API_PutEvents.html),
  [PutEventsRequestEntry](https://docs.aws.amazon.com/eventbridge/latest/APIReference/API_PutEventsRequestEntry.html) and
  [PutEventsResultEntry](https://docs.aws.amazon.com/eventbridge/latest/APIReference/API_PutEventsResultEntry.html).
- In moto 5.2.6: a rule with an SQS target receives the event with `id` equal to the returned `EventId`, and an entry
  without `DetailType` fails with `InvalidArgument` while the call succeeds.

Not verified:

- That on AWS the delivered event's `id` is the returned `EventId`. The API reference calls `EventId` "the ID of the
  event" and does not say so in as many words; moto does it. Not run on AWS for 3.6.
- moto's delivered event has no `account`, which section 23.1 requires, so in moto a receive records no
  `trailbeam.eventbridge.*` and the join is tested with bodies in AWS's documented form.
- Global endpoints (`EndpointId`): whether the event ID stays the same when the event is replicated to the secondary
  Region.

## 26. Changes in revision 3.6

| 3.5 | 3.6 |
|---|---|
| a message from an EventBridge rule had an inferred first step and no sender | `trailbeam put_event`, kind `eventbridge.put_event`, one per `PutEvents` entry, accepted or failed (25.1) |
| | Trailbeam joins receives to their entry by the event ID, shows it as an observed step with the EventBridge delivery time, and drops the inferred step for that message (25.3) |

`trailbeam.schema_version` stays `3`: the span is optional and the receive is unchanged. A Trailbeam built before 3.6
rejects `trailbeam put_event` as an unknown kind, in `partial_success`, and stores the rest of the export.

## 27. S3 uploads (revision 3.7)

Section 23 gives a message that an S3 bucket notification sent to SQS an inferred first step, read from its body.
Revision 3.7 records the sender: the S3 call that created the object. Three calls raise an `ObjectCreated` event:
`PutObject` (`ObjectCreated:Put`), `CompleteMultipartUpload` (`ObjectCreated:CompleteMultipartUpload`) and `CopyObject`
(`ObjectCreated:Copy`). A browser form upload (`ObjectCreated:Post`) goes to S3 without the AWS SDK, so it has no
sender here.

S3's event names no request of the caller's: it has the bucket, the object key, `eventTime`, the object's `eTag`, its
`versionId` and a `sequencer`, and section 23.2 reads, on every queue, only the bucket, the event name and time, the
region, the configuration ID and the sequencer. None of those names one upload. So Trailbeam joins an upload to a
receive by the bucket, the **object key** and the event time, and checks the object's ETag and version ID where both
sides have them. The key is the team's own data, so it follows body capture
on both sides (the board's QV-314 decision, 23.5): the receive records it only on a queue whose body is captured
(23.2), and the upload records it only when body capture is on for the bucket (27.1). **Where either side does not
capture, nothing is joined**, and the message keeps the inferred step of section 23.3. Where the key is read, the
receive also reads `eTag` and `versionId` (23.2): another process's write of the same key a moment later, one no
Trailbeam package saw, has another version ID, or another ETag, so it is not taken for the recorded upload (QV-562).

One upload's notification can go to several queues (one notification configuration each). Each queue gets its own SQS
message, with its own SQS message ID, and all of them join the one upload.

The Python and Node.js packages implement this section. The Java (section 20), .NET and Go add-ons do not hook S3
clients, and their receives record no S3 fields (section 23).

### 27.1 `trailbeam s3_upload`

The client hooks of S3 clients (boto3 `s3` clients in Python; an `S3Client` passed to `instrument` in Node.js) emit one
`trailbeam s3_upload` per `PutObject`, `CompleteMultipartUpload` or `CopyObject` call, after the response or error, ok or
failed. Other S3 calls, and these operations on other services' clients, get none. The request is never changed. The
span has the attributes of section 3, with the call's interval and call-order ticks (sections 2 and 2a), and these:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `messaging.system.name` | string | must | `aws.s3`. The semantic conventions define no value for S3 [not checked against the registry for 3.7]; this one follows `aws.sns`. |
| `messaging.operation.name` | string | must | `PutObject`, `CompleteMultipartUpload` or `CopyObject` |
| `messaging.destination.name` | string | must | the request's `Bucket`, 1 to 255 of `A-Z`, `a-z`, `0-9`, `.`, `_`, `-` (old us-east-1 bucket names allow upper case and `_`). A `Bucket` that is not a name (an access point or Object Lambda ARN) gets no span: its notification names the bucket behind it, which the call does not say. |
| `trailbeam.result` | string | must | `ok` when S3 answered with success, else `failed` |
| `trailbeam.error_code` | string | when `failed` | the call's error code (section 18: no protocol namespace), or the exception's type name when there was no response |
| `trailbeam.s3.etag` | string | when `ok` and valid | the response's `ETag` (`CopyObjectResult.ETag` for `CopyObject`), verbatim, quotes included |
| `trailbeam.s3.version_id` | string | when `ok` and valid | the response's `VersionId`: present in a bucket with versioning on, `null` where it is suspended |
| `trailbeam.s3.object_key` | string | only if body capture is on for the bucket | the request's `Key` as given (not URL-encoded), if 1 to 1,024 UTF-8 bytes (S3's limit), redacted by the body's rules (section 15.3) |

"Valid" for the ETag and version ID is 1 to 1,024 characters (Unicode code points) with no control character
(U+0000 to U+001F, U+007F to U+009F).

**Body capture for a bucket** is the queue list of section 15.1 (`capture.body_queues` / `capture.bodyQueues`,
`TRAILBEAM_CAPTURE_BODY_QUEUES`), which takes a bucket's name as it takes a queue's (as the RabbitMQ package takes an
exchange's, span-contract-amqp.md): the key is recorded when the list has the bucket's name or `*`. No other option
changes it.

**The server's gate.** As for a body (15), the server stores the key only for a bucket its `TRAILBEAM_STORE_BODIES`
names (or `*`): for any other bucket it removes `trailbeam.s3.object_key` before writing the span, and the stored upload
has no key. The same holds for a receive's `trailbeam.s3.object_key` (27.2), by the receive's queue. So a join (27.3)
needs the server's opt-in for the bucket and for the queue, as well as the packages'.

**Never recorded:** the object's contents (`Body`), its user metadata (`Metadata`, the `x-amz-meta-*` headers),
`CopySource` (it names another object's key), `Tagging`, `ContentType` and the other object headers, checksums,
encryption keys and their MD5s, `UploadId`, the parts list, and the response's `Location`, `Bucket` and `Key` (the
`Location` holds the key). The span carries no `aws.sqs.queue.url` and no `messaging.message.id`. Its parent is the
stock instrumentation's span for the call. Test vectors: `s3.uploads` in
[`span-contract-vectors.json`](span-contract-vectors.json).

### 27.2 On a receive

Section 23.2's attributes: the bucket, event name and `trailbeam.s3.event_time_ms` on every queue, and, only on a queue
whose body is captured, `trailbeam.s3.object_key` (URL-encoded, as S3 writes it), `trailbeam.s3.etag` and
`trailbeam.s3.version_id`. The server keeps the key only for a queue in its `TRAILBEAM_STORE_BODIES` (27.1); the ETag
and version ID it keeps as it does an upload's.

### 27.3 How Trailbeam reads it

- A receive **joins** an `s3_upload` when all of these hold: the upload's `trailbeam.result` is `ok`; both have the
  object key; the buckets are the same, and the keys are the same once the receive's is URL-decoded (`+` is a space,
  `%XX` a UTF-8 byte); the receive's event name is the one the upload's operation raises; the receive's
  `trailbeam.s3.event_time_ms` (when S3 finished the request, S3's clock) is within the upload's span widened by
  2 seconds on each side for the distance between the host's clock and S3's [judgment; not measured]; the receive's
  `trailbeam.s3.etag` is the upload's with its quotes taken off, and its `trailbeam.s3.version_id` is the upload's,
  each compared only when both have it; the receive has a `trailbeam.s3.etag` when the upload has one (S3 writes
  `eTag` in every `ObjectCreated` record, so a record without it is not S3's, QV-565); and exactly one recorded upload
  meets all of that. When two do (the same key
  written twice within a few seconds, with the same ETag and no version ID), the receive joins neither: Trailbeam does
  not guess which write the event was.
- **A write Trailbeam did not see** (the console, `aws s3 cp`, a Lambda or service without a Trailbeam package) of the
  same key within the window is told apart by its version ID in a bucket with versioning on, and otherwise by its
  ETag. It is joined to the recorded upload, wrongly, only when the bucket has no versioning and the write's bytes
  are the recorded upload's (the same ETag). Its message then shows the recorded upload as its sender.
- **A notification made by hand.** Nothing in a receive shows that S3 sent it: anyone allowed to `SendMessage` to the
  queue can post a body that parses as an `ObjectCreated` record. One without an `eTag` joins nothing. One that has
  the bucket, the key, an event time within the upload's window and the upload's ETag joins the upload as if S3 had
  sent it: its message shows the upload as its sender, and the upload lists it among the messages it reached, on the
  genuine messages' timelines too. Unlike the SNS and EventBridge joins (21, 25), whose IDs are random, these fields
  can be found: the key and the time are often in the team's own logs, and the ETag is in S3's own notification on
  every queue it reached, in `HeadObject`, and, for a single-part upload without SSE-KMS or SSE-C, the MD5 of the
  object's bytes. In a versioned bucket the forger needs the version ID too, unless they leave it out: a record with
  no `versionId` is still compared on the ETag alone (27.4). Trailbeam shows what the queue received; it is not a
  check on who may write to it (the queue's policy is).
- Every SQS message whose receives join one upload shows it as an **observed** step, "Uploaded to S3 bucket *name* by
  *operation*", with the key, the ETag and version ID, and the SQS messages it reached, by queue. A message that also
  has a `trailbeam send` (a process re-sent the body) is still joined, as in 25.3.
- A joined upload replaces section 23.3's inferred "S3 *event*" step on that message. A message that joins nothing,
  including every message where the receive or the upload has no key (body capture off on either side, in the package
  or on the server), keeps that inferred step.
- **S3 delivery time** (dwell): `trailbeam.sent_timestamp_ms − trailbeam.s3.event_time_ms` of the message's first
  receive with the notification, shown on the step. Both are AWS clocks. A negative value is shown as measured.
- **Order** is section 9a's: the upload is ordered before a receive only by `clock` or `process_order`, as an SNS
  publish (21.5).
- A failed upload created no object and joins nothing. It is stored, and dropped by retention like an ok one.

In the API (`GET /api/messages/{message_id}`, [`openapi.yaml`](openapi.yaml)) the upload is an `s3_upload` step
(`source: s3_upload`, `joined_by: bucket_key_time`, `reached`, `s3_delivery_ms`). Like an SNS publish it is the bucket's
step, not the message's: it does not change the message's first seen, last seen, state or list pages. Each store keeps
`s3_upload` spans apart from messages (SQLite: rows of `spans` with no message, the key in `message_id`, schema 24, and the receives' notifications by
decoded key in `s3_receives` from schema 25; Postgres: `s3_uploads`, and the receives' notifications in `s3_receives`, schema 18, with their ETag and version ID
from schema 19), and retention drops one by its own time against the cutoff of the bucket's name
(`--retention-queues` takes it like a queue name).

### 27.4 Verified and not verified

Verified (2026-11-24):

- The `ObjectCreated` event names, that `eventTime` is when S3 finished processing the request, that the key in the
  event is URL-encoded (`red flower.jpg` becomes `red+flower.jpg`), that a record has the bucket, key, `eTag`,
  `versionId` and `sequencer`, and that notifications are delivered at least once, so the same upload can reach a
  queue twice, from [Event message structure](https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html)
  and [Event notification types](https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-how-to-event-types-and-destinations.html).
- The response fields the hooks read (`ETag`, `CopyObjectResult.ETag`, `VersionId`), from boto3 and AWS SDK v3
  responses in moto and the SDKs' models. The API reference pages of the three calls were not re-read for 3.7.
- In moto 5.2.6: a bucket notification to SQS sends `ObjectCreated:Put` for `PutObject` and `ObjectCreated:Copy` for
  `CopyObject`, with the key URL-encoded the way Python's `quote_plus` does (`/` as `%2F`); URL-decoding it gives the
  request's `Key`. moto also sends an `ObjectCreated:Put` for a `CompleteMultipartUpload`, besides its
  `ObjectCreated:CompleteMultipartUpload`; that one joins nothing, since its name is not the operation's.

Not verified:

- That on AWS the encoded key decodes to the request's `Key` for every character (AWS documents the encoding by example
  only). A key that does not decode to it is not joined; nothing is joined wrongly.
- How far S3's `eventTime` and a host's clock are apart on AWS. The 2-second allowance is a judgment; a host clock off
  by more joins nothing.
- The record's `responseElements.x-amz-request-id` is, by the event structure page, the request ID S3 returned to the
  call, which would join an upload exactly and without the key. Section 23 does not read `responseElements`, and
  reading it on every queue is outside the QV-314 decision, so 3.7 does not use it.
- A key whose redaction (section 15.3) changes it differently in its two forms (an email address matches the pattern
  in the request's key, not in the URL-encoded one, where `@` is `%40`) is not joined. Different keys that redact to
  the same text (`[REDACTED]` replaces a long number in each) share one join key; their ETags tell them apart unless
  the objects' bytes are the same.
- That S3 writes `eTag` in every `ObjectCreated` record on AWS. The event structure page lists it in the record;
  moto 5.2.6 writes it for all three operations. If AWS left it out of some record, that record would join nothing
  (QV-565): nothing is joined wrongly.
- What SQS's `SenderId` is for a message S3 sent. It would tell S3's notification from one made by hand (SQS sets
  it from the caller; a sender can't choose it), but no receive records it (section 23), and AWS documents no value
  for S3. Not used in 3.7.
- That on AWS the record's `eTag` is the call's `ETag` without its quotes for all three operations, and that
  `versionId` is the response's `VersionId`. Checked in moto 5.2.6 for the ETag only (2026-11-27): the event's `eTag`
  is the response's without quotes for `PutObject`, `CopyObject` and `CompleteMultipartUpload` (`"…-1"`). moto puts no
  `versionId` in the record, even in a versioned bucket, where AWS's event structure page says S3 does. If AWS writes
  either differently, a recorded upload no longer joins its own event: the message keeps its inferred step, and
  nothing is joined wrongly.

## 28. Changes in revision 3.7

| 3.6 | 3.7 |
|---|---|
| a message from an S3 notification had an inferred first step and no sender | `trailbeam s3_upload`, kind `s3.upload`, one per `PutObject`, `CompleteMultipartUpload` or `CopyObject` call, ok or failed (27.1) |
| | Trailbeam joins receives to their upload by bucket, object key (body capture on both sides only) and event time, shows it as an observed step with the S3 delivery time, and drops the inferred step for that message (27.3) |
| a receive of an S3 notification read the key only | on a queue whose body is captured it reads the record's `eTag` and `versionId` too (23.2), and the join requires them to be the upload's where both have them, so another process's write of the key is not joined (27.3, QV-562) |
| | a receive without an `eTag` does not join an upload that has one, so a notification made by hand without it is not joined; one with the upload's ETag still is, and 27.3 says so (QV-565) |

`trailbeam.schema_version` stays `3`: the span is optional and the receive is unchanged. A Trailbeam built before 3.7
rejects `trailbeam s3_upload` as an unknown kind, in `partial_success`, and stores the rest of the export.

## 29. SNS delivered straight to a Lambda function (revision 3.8)

A topic can have a Lambda function as a subscriber, with no queue in between. SNS then invokes the function
asynchronously with one `aws:sns` record per invocation ([Lambda with SNS](https://docs.aws.amazon.com/lambda/latest/dg/with-sns.html)).
Before 3.8 the wrappers saw no SQS record in such an event and emitted nothing, so the publish of section 21 joined no
message and the delivery was not on any timeline. Lambda handles a failed asynchronous invocation itself: by default
it tries twice more, about 1 and then 2 minutes later, and then **discards** the event unless the function has an
on-failure destination or a dead-letter queue ([error handling for asynchronous invocation](https://docs.aws.amazon.com/lambda/latest/dg/invocation-async-error-handling.html)).
That loss is what 3.8 makes visible.

The Python, Node.js, Java, .NET and Go Lambda wrappers implement this section. A Java handler takes one event type, so
the jar has a wrapper of its own for SNS, `TrailbeamSnsLambdaWrapper` (and the base class `TrailbeamSnsHandler`); Python's
and Node.js's one wrapper handles both. The .NET add-on has the same two names (QV-935): `TrailbeamSnsLambdaWrapper.HandleAsync`
around the handler's body, or the base class `TrailbeamSnsHandler`; for Kinesis events it has `TrailbeamKinesisLambdaWrapper`
(QV-936), and none for SQS yet. Go's is `trailbeamsqs.WrapSNSHandler` (and `WrapSNSHandlerWithResult`), for SNS events only
(QV-937). HTTP/S subscribers and FIFO topics are not covered (Lambda supports SNS triggers for standard topics only).

### 29.1 `sns.deliver`

For each record with `EventSource` `aws:sns` whose `Sns` object has a `MessageId` and a `TopicArn` that pass section
21.3's envelope checks (`Type` `Notification`, the ID and ARN forms there), the wrapper emits one `trailbeam receive`
before the handler runs, and flushes it, as for an SQS record (section 4.2). A record that fails the checks gets no
span. The span has the attributes of section 3 with `trailbeam.source = lambda`, `messaging.operation.name =
LambdaEvent`, `trailbeam.start_observed = false` and a `trailbeam.order.returned` tick and no `issued` tick (sections 2
and 2a: Lambda's asynchronous queue made the delivery, out of the wrapper's sight), and these:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.kind` | string | must | `sns.deliver` |
| `messaging.system.name` | string | must | `aws.sns` |
| `messaging.operation.type` | string | must | `receive` |
| `messaging.destination.name` | string | must | the topic name, the last `:` field of `Sns.TopicArn` |
| `messaging.message.id` | string | must | `Sns.MessageId` |
| `aws.sns.topic.arn` | string | must | `Sns.TopicArn`, verbatim |
| `trailbeam.sns.message_id`, `trailbeam.sns.topic_arn` | string | must | the same two values: the `Sns` object is the envelope of section 21.3, so 21.5's join applies to it unchanged |
| `trailbeam.sns.timestamp_ms` | int | when valid | `Sns.Timestamp`, as section 21.3 reads an envelope's |
| `trailbeam.sns.publish_id` | string | when present | `Sns.MessageAttributes["trailbeam.publish_id"].Value`, when its `Type` is `String` and it passes 21.3's check (a Lambda record writes message attributes as `{"Type", "Value"}`) |
| `trailbeam.sns.subscription_arn` | string | when valid | the record's `EventSubscriptionArn`, verbatim, when it is `<Sns.TopicArn>:<ID>` with an ID of 1 to 100 letters, digits and `-` (below) |
| `faas.name`, `faas.invocation_id` | string | must | as section 4.2 |

**The subscription ARN's valid form** (QV-845). SNS's subscription ARN is the topic ARN, `:` and a UUID, such as
`arn:aws:sns:us-east-1:123456789012:sns-lambda:21be56ed-a058-49f5-8c98-aedd2564c486` in the documented sample event
([Lambda with SNS](https://docs.aws.amazon.com/lambda/latest/dg/with-sns.html)). A wrapper records the value only when
it is exactly the record's `Sns.TopicArn`, then `:`, then an ID matching `^[A-Za-z0-9-]{1,100}$` (the whole rest of
the string: no second `:`, no newline before the end), which is section 29.3's subscription ID. Anything else (not a
string, another topic's, an empty, longer or other ID, control characters, markup) is left off **both** spans, and the
delivery is still recorded, keyed by function (29.3). The rule bounds the value to the topic ARN and 101 more
characters and keeps out what a hand-made event could put there: SNS itself always
sends a UUID, but anyone allowed to invoke the function can send any record. The test vectors are
`sns.subscription_arns` in `contract/span-contract-vectors.json`; the server applies the same rule when it reads the
span (29.3), so a span from a wrapper without the check is stored and shown without the attribute.

**The timestamp in .NET** (QV-949). The .NET wrapper gets the record after the Lambda runtime's serializer has
parsed `Sns.Timestamp` into a `DateTime`, so it cannot apply 21.3's check to the text. It records the time only when
the serializer marked it UTC, which it does for a time written with `Z` and not for one with an offset (even
`+00:00`) or with no zone. One `sns.timestamps` vector still differs: the serializer reads `2026-11-23T20:46:14.Z`
exactly as the valid `2026-11-23T20:46:14Z`, and the wrapper records that second. A value the serializer refuses
(eight of the vectors, such as `2023-02-29T00:00:00.000Z`) fails the invocation before any handler runs, with or
without Trailbeam. Checked with `Amazon.Lambda.Serialization.SystemTextJson` 3.0.1, in the tests.

The span carries **no** `aws.sqs.queue.url`, `trailbeam.receive_count`, receipt-handle hash, `trailbeam.queue.arn`,
`trailbeam.batch.*`, body or tenant attributes: SNS gives no receipt handle and no receive count, and 3.8 captures no
body (`Sns.Message`, `Subject` and the signature are never read or exported).

### 29.2 `sns.outcome`

After the handler returns or throws, one `trailbeam outcome` per such record, zero-length at that moment, with
`issued = returned` (section 2a), the attributes of section 3 and of 29.1's table but `trailbeam.sns.message_id`,
`trailbeam.sns.topic_arn`, `trailbeam.sns.timestamp_ms`, `trailbeam.sns.publish_id` and `trailbeam.start_observed`,
and:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.kind` | string | must | `sns.outcome` |
| `messaging.operation.type` | string | must | `process` |
| `trailbeam.outcome` | string | must | `success` (the handler returned) or `failed_exception` (it threw) |
| `trailbeam.error_type` | string | must if `failed_exception` | as section 4.4; in .NET the type's name (`InvalidOperationException`), which is what the .NET Lambda runtime reports as `errorType` |
| `trailbeam.error_message` | string | may | as section 15.5, with the **topic's** name in the error-text list (`capture.error_queues`) |

Lambda ignores what an asynchronous invocation returns, so there is no `batchItemFailures` and no
`failed_reported` or `failed_invalid_response`. A timeout or out-of-memory kill leaves the delivery with no outcome,
as for SQS.

### 29.3 How Trailbeam reads it

- **One message per subscription.** SNS gives every subscriber of a topic the **same** `MessageId`, so the MessageId
  alone does not name a delivery: when two functions subscribe to one topic (fan-out), keying by it would merge their
  attempts and work out one state across both (QV-844). Trailbeam reads `sns.deliver` as a receive and `sns.outcome`
  as an outcome of the message
  - **`~aws.sns~<subscription ID>:<MessageId>`** when `trailbeam.sns.subscription_arn` is `<aws.sns.topic.arn>:<ID>`
    with an ID of 1 to 100 letters, digits and `-` (SNS's are UUIDs);
  - else **`~aws.sns~<topic ARN>:<faas.name>:<MessageId>`**, with a `faas.name` of 1 to 64 letters, digits, `-` and
    `_` (Lambda's function names). A wrapper leaves out a subscription ARN not of that form (29.1), so
    this key is needed in every language, not only for hand-made spans. The server drops such an attribute from a
    span when it reads it (it is neither stored nor shown on a `received` step), whichever wrapper sent it.

  `aws.sns` is a system with named keys (`server/src/trailbeam/server/systems.py`), so neither key is ever the SQS
  message of a queue subscriber, whose ID differs, nor an SQS message whose application chose the same text. The
  MessageId is the key's part after its last `:`; a page shows that part. Both spans of one delivery carry the same
  subscription ARN and function (29.2), so an attempt and its outcome get the same key. What each key keeps apart:
  - **Functions on one topic**: each function's subscription has its own ID, and without one, its own `faas.name`. Each
    is its own message, with its own attempts (numbered 1, 2, 3 per function) and its own state, so one function's
    success never hides another's failure, and three functions failing once each is three `failed` messages, never
    one `probably_dropped`.
  - **Another account**: a topic of the same name in another account has another ARN (the account ID is in it), and
    its subscriptions other IDs.
  - **A hand-made event** (anyone allowed `lambda:InvokeFunction` can invoke the function with an event of SNS's
    shape): with a copied `MessageId` but another or no subscription ARN, its attempts are a message of their own. One
    that copies the whole record, subscription ARN included, cannot be told from SNS's delivery, and is shown as an
    attempt at it. The publish join of section 21.5 is unchanged: it keys by the topic ARN too.

  It rejects a delivery span, in `partial_success`, whose `messaging.operation.name` is not `LambdaEvent` (as an
  unknown kind), whose `messaging.system.name` is not `aws.sns`, that lacks `messaging.destination.name`,
  `messaging.message.id` or `faas.invocation_id`, whose `messaging.message.id` is not 1 to 100 letters, digits and `-`
  (section 21.3's check, which the wrappers apply), whose `aws.sns.topic.arn` is not a valid topic ARN naming that
  topic, that has neither a valid subscription ARN nor a valid `faas.name`, or (outcome) whose `trailbeam.outcome` is
  not `success` or `failed_exception`. SQS's fields on such a span (queue URL, receipt hash, receive count) are not
  read.
- **Attempts.** Each `sns.deliver` is one attempt, numbered in time order. An outcome belongs to the latest attempt
  with its `faas.invocation_id` that is not after it, so the pairing holds whether or not Lambda reuses the request
  ID on a retry (29.4).
- **The publish is the message's send.** A recorded `trailbeam publish` joins the deliveries exactly as section 21.5
  joins receives (by `trailbeam.sns.message_id` and topic ARN, or by publish ID), and is shown as the observed
  `published` step with `sends_this_message: true`; `send_observed` is true, and the timeline's `first_seen` is the publish's end on its host's clock, as a send's is (QV-856), as is the message's list item's, whichever span arrived first (QV-894). For an SQS subscriber of the same topic
  the publish stays the topic's step of section 21.5, unchanged, and lists the function's delivery among the messages
  it reached, under the topic's name. The publish lists each function's delivery as an entry of its own, with the
  topic's name and the `function` (`faas.name`), so a publish that reached two functions links to two messages.
  Without a recorded publish, the message shows section 21.5's "Arrived via SNS".
- **Order** is section 9a's, with the delivery read as the moment the function got the event (9a, QV-890). The
  clocks order the publish before a delivery when the publish ended before the function got the event, and attempt
  n's outcome before attempt n + 1 when it was decided before the function got attempt n + 1; the clocks and the
  function's ticks order each delivery before its outcome. A publish still in flight when the function got the event
  (SNS can invoke it before `Publish` returns) is concurrent with that delivery, as are two deliveries of one message
  whose times overlap.
- **State**, worked out from the latest attempt, with no queue and no delete: `processed` when its handler returned;
  `processing` while it has no outcome and Trailbeam's Lambda timeout has not passed; otherwise (it threw, or ended
  with no outcome, which Lambda retries like an error) `probably_dropped` when 3 or more attempts were seen, the first
  and Lambda's default 2 retries, else `failed`. Both come with a notice (`sns_probably_dropped`,
  `sns_attempt_failed`) that names the on-failure destination and the dead-letter queue. Trailbeam does not read the
  function's `MaximumRetryAttempts`, maximum event age or destinations, so a function set to fewer retries shows
  `failed` where its event was in fact discarded, and one with a destination shows `probably_dropped` where the event
  was kept.
- Such a message is on no queue: it is never on the Stuck list, no purge applies to it, and no delete is inferred
  after a success.

In the API (`GET /api/messages/{message_id}`, [`openapi.yaml`](openapi.yaml)) the deliveries are `received` steps with
`topic_arn` and `subscription_arn` and a `receive_count` of null, the outcomes `lambda_outcome` steps, and the states
above are values of `State`. A delivery's `received` steps carry the `function`, and a publish's `reached` entries for
deliveries carry it too. Each store keeps the spans as message rows (no schema change). A store written by a build
before QV-844 (none released) keeps those deliveries under `~aws.sns~<MessageId>`, where they still open; spans
stored after the upgrade go to the new key, so a delivery whose attempts straddle the upgrade shows as two.

### 29.4 Verified and not verified

Verified (2026-11-28):

- The event's shape (`EventSource`, `EventSubscriptionArn`, the `Sns` object with `Type`, `MessageId`, `TopicArn`,
  `Timestamp`, `MessageAttributes` as `{"Type", "Value"}`), that SNS invokes the function asynchronously, at least
  once, and for standard topics only: [Lambda with SNS](https://docs.aws.amazon.com/lambda/latest/dg/with-sns.html).
  The sample event is `python/tests/fixtures/aws_docs_sns_event.json`.
- Two retries by default, the waits, and that an event that fails every attempt or expires is discarded unless an
  on-failure destination or a dead-letter queue is set: [error handling for asynchronous invocation](https://docs.aws.amazon.com/lambda/latest/dg/invocation-async-error-handling.html).
- The Python, Node.js and Java wrappers on the Lambda base images' Runtime Interface Emulator, with events of that
  shape: the conformance kit's step 6 ([`SCENARIO-LAMBDA.md`](../conformance/SCENARIO-LAMBDA.md)).
- The .NET wrapper (QV-935, 2026-12-05) in unit tests only: the sample event and the `sns.subscription_arns`,
  `sns.receive` and (QV-949) `sns.timestamps` vectors, read by the runtime's own serializer (`Amazon.Lambda.Serialization.SystemTextJson`), and
  locally, its spans and a .NET publish exported to the open-source server, which joined them as 29.3 says. The
  kit's Lambda scenario starts with SQS steps, which the .NET add-on has no wrapper for. That the .NET Lambda runtime
  finds a handler method inherited from `TrailbeamSnsHandler`, reads the serializer from the function's assembly and
  sets `_X_AMZN_TRACE_ID` before each invocation is read from its source
  ([`UserCodeLoader.cs`](https://github.com/aws/aws-lambda-dotnet/blob/master/Libraries/src/Amazon.Lambda.RuntimeSupport/Bootstrap/UserCodeLoader.cs),
  [`LambdaBootstrap.cs`](https://github.com/aws/aws-lambda-dotnet/blob/master/Libraries/src/Amazon.Lambda.RuntimeSupport/Bootstrap/LambdaBootstrap.cs)),
  not run.

Not verified (they need a run on AWS):

- That the `Sns.MessageId` a function gets is the `MessageId` the `Publish` returned. The docs' sample shows one ID,
  and the HTTP/S envelope's `MessageId` is the publish's (section 21.6), but no page says so for Lambda. If it differs,
  a delivery joins no publish by the envelope key, and shows "Arrived via SNS" unless the publish ID joins it.
- Whether `aws_request_id` repeats across Lambda's retries of one event. 29.3's pairing works either way.
- That published message attributes, `trailbeam.publish_id` among them, reach the function's record.

## 30. Changes in revision 3.8

| 3.7 | 3.8 |
|---|---|
| an SNS message delivered straight to a Lambda function had no span, and its publish joined nothing | the Python, Node.js and Java wrappers emit `sns.deliver` before the handler and `sns.outcome` after it, per `aws:sns` record (29.1, 29.2) |
| | Trailbeam keys these deliveries by subscription, `~aws.sns~<subscription ID>:<MessageId>` (else by topic ARN and function), so each function on a topic is its own message; joins the publish as the message's send, and shows `processed`, `failed` or `probably_dropped` from the latest attempt (29.3) |
| | Trailbeam reads a delivery as the moment the function got the event, so the clocks and ticks order the publish and the previous attempt before it (9a, 29.3; QV-890) |

`trailbeam.schema_version` stays `3`: the two kinds are optional, and nothing else changes. A Trailbeam built before
3.8 rejects both as unknown kinds, in `partial_success`, and stores the rest of the export.
