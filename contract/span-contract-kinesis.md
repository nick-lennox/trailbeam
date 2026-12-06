# Trailbeam span contract, schema version 4 (revision 4.2): Kinesis Data Streams

This file is part of the span contract. [`span-contract.md`](span-contract.md) defines the SQS spans and the rules every
Trailbeam span follows, and [`span-contract-amqp.md`](span-contract-amqp.md) defines schema version 4 and its
`<family>.<operation>` kinds (A1, A2). This file adds the `kinesis` family: a record put on an Amazon Kinesis data
stream, its delivery to a Lambda function through an event source mapping, and what the function did with it. Where
this file says nothing, `span-contract.md` applies. Where the two differ for a `kinesis.*` span, this file wins.

The keywords **must**, **must not**, **should** and **may** are used as in RFC 2119. **[verified]** marks a claim
checked in the AWS documents linked; **[estimate]** marks a judgment; K9 lists what needs a run on AWS.

Why: before 4.2 a record put on a stream joined nothing, so a user could not see the record a Lambda consumer keeps
failing on. Lambda processes a shard in order and, by default, retries a failed batch until its records expire, so one
such record holds back every record after it in its shard, for up to the stream's retention period
([Lambda with Kinesis](https://docs.aws.amazon.com/lambda/latest/dg/with-kinesis.html),
[failed batches](https://docs.aws.amazon.com/lambda/latest/dg/kinesis-on-failure-destination.html)) [verified].

Scope of 4.2:

- The Python, Node.js, Java and .NET packages: the hook for `PutRecord` and `PutRecords` (K3; boto3, AWS SDK v3's
  `KinesisClient`, the AWS SDK for Java v2 interceptor `TrailbeamKinesisExecutionInterceptor`, the AWS SDK for .NET
  v4 pipeline handler) and the Lambda wrapper for events whose records have `eventSource` `aws:kinesis` (K4, K5; in
  Java, `TrailbeamKinesisLambdaWrapper` or `TrailbeamKinesisHandler`, since a Java handler takes one event type; in
  .NET the same two names, QV-936), and the Go module (`trailbeamsqs`: the aws-sdk-go-v2 middleware and
  `WrapKinesisHandler`, with capture always off, QV-938).
- Not covered: consumers that read the stream themselves (the Kinesis Client Library, `GetRecords`), records the
  Kinesis Producer Library aggregated (a Lambda record that holds a KPL aggregate is one record here; its user
  records are not split out), DynamoDB Streams, Kinesis Data Firehose, and tumbling windows.

## K1. Schema version

Every `kinesis.*` span **must** carry `trailbeam.schema_version` `4`. A Trailbeam built before 4.2 accepts schema 4
but knows no `kinesis.*` kind, so it rejects each such span as an unknown kind, in `partial_success`, and stores the
rest of the export. A Trailbeam of 4.2 rejects a `kinesis.*` span with any other version (K8). SQS, SNS and RabbitMQ
spans do not change.

| Family | `messaging.system.name` | Kinds | Step (A2) |
|---|---|---|---|
| `kinesis` | `aws.kinesis` | `kinesis.put_record` | sent |
| | | `kinesis.receive` | received |
| | | `kinesis.outcome` | outcome |

## K2. Attributes on every Kinesis span

The attributes of `span-contract.md` section 3 (`trailbeam.source`, `messaging.client.id`, `process.pid`,
`thread.name`, the call-order attributes of section 2a), and:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.schema_version` | int | must | `4` |
| `trailbeam.kind` | string | must | one of K1's kinds |
| `messaging.system.name` | string | must | `aws.kinesis` |
| `messaging.destination.name` | string | must | the stream's name (1 to 128 of `a-z A-Z 0-9 _ . -`) |
| `trailbeam.kinesis.stream_arn` | string | must on `kinesis.receive` and `kinesis.outcome`; when known on `kinesis.put_record` | `arn:<partition>:kinesis:<region>:<account>:stream/<name>`, naming the stream of `messaging.destination.name` |
| `messaging.message.id` | string | must when the record has a key | `<ShardId>:<SequenceNumber>`, the form of a Lambda record's `eventID` |
| `trailbeam.kinesis.shard_id` | string | must when the record has a key | the shard (1 to 128 of `a-z A-Z 0-9 _ . -`) |
| `trailbeam.kinesis.sequence_number` | string | must when the record has a key | the sequence number, as decimal text (`0` or 1 to 129 digits, no leading zero) |

A record's **key** is (stream, shard, sequence number). Kinesis assigns the sequence number when it writes the record,
"unique to all records in the stream" ([PutRecords](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html))
[verified]; Trailbeam keys by shard too, as Lambda's `eventID` does. Unlike an SQS message ID (a random UUID), a
sequence number is **not** unique across streams, and shard IDs repeat in every stream (`shardId-000000000000`). So two
records can share a key: streams of one name in two accounts or regions (whether real AWS sequence numbers ever
collide this way is not documented either way), a stream deleted and created again under its old name, and emulators.
moto numbers each shard's records `1, 2, 3...` under one account and region
([`moto/kinesis/models.py`](https://github.com/getmoto/moto/blob/master/moto/kinesis/models.py), `Shard.put_record`)
[verified: moto 5.2.6], so every recreated test stream gives the same keys again. The key has no account or region
because a put rarely carries them: `PutRecord(s)` called with `StreamName` has no ARN (K3), and the client knows no
account. With them in the key, such a put would join no delivery. What still tells such records apart is the
arrival time: Kinesis sets `approximateArrivalTimestamp` once, when it writes the record, and every Lambda delivery of
the record carries the same value (K4). K7 says how Trailbeam shows a key that holds more than one record, and which
cases it can't tell apart. `aws.sqs.queue.url`, the receipt-handle attributes and `trailbeam.receive_count` are never set:
Kinesis has none of them.

## K3. `trailbeam put_record`

One span per entry of a `PutRecord` call (one entry) or a `PutRecords` call (one per `Records` entry, up to 500), accepted
or failed, after the response, as a child of the stock span of the call. Only the first 500 entries of a `PutRecords`
request get spans, whatever the outcome: Kinesis takes at most 500 records per call ("Maximum number of 500 items",
[PutRecords](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html)) [verified], so it rejects a
longer request whole, and one span per entry of a request with thousands would fill the exporter's queue (OTel's
default holds 2,048 spans) and drop the application's other spans. Each of those 500 spans then carries
`trailbeam.kinesis.entries_dropped`. When such a request failed as a whole, as Kinesis answers it, only its first entry
gets a span: the other 499 would all say the same (`failed`, the call's error code, no key), and a producer that
retries the call would fill that queue in five calls, within one export interval (default `scheduledDelayMillis` 5000,
[OTel SDK](https://opentelemetry.io/docs/specs/otel/trace/sdk/)) [verified] (QV-911). A request of
500 or fewer entries keeps a span per entry whatever the outcome. The package reads no entry past the 500th, and reads an entry's `Data` itself only
when capture is on for the stream (K6); its size it takes without a copy where the SDK allows. The span is the interval of the call (start
observed, both order ticks), `messaging.operation.type` `send`, `messaging.operation.name` the operation, and:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.kind` | string | must | `kinesis.put_record` |
| `messaging.destination.name` | string | must | `StreamName`, else the name in `StreamARN`. A request with neither valid gets no span. |
| `trailbeam.kinesis.stream_arn` | string | when the request has it | `StreamARN`, when it names that stream |
| `trailbeam.result` | string | must | `ok` when Kinesis returned a `ShardId` and `SequenceNumber` for the entry, else `failed` |
| `messaging.message.id`, `trailbeam.kinesis.shard_id`, `trailbeam.kinesis.sequence_number` | string | must when `ok` | from the response entry. A failed entry was never written: it has **no key** |
| `trailbeam.error_code` | string | must when `failed` | the entry's `ErrorCode` (`ProvisionedThroughputExceededException`, `InternalFailure`); the call's error code without a namespace when the whole call failed (every entry gets it); `NoSequenceNumber` for an entry answered with neither a sequence number nor an error code |
| `trailbeam.kinesis.entry_index` | int | must on `PutRecords` | the entry's index in the request. The response's `Records` match the request's in order [verified: PutRecords] |
| `trailbeam.kinesis.entries_dropped` | int | must when the request has more than 500 entries | the number of the request's entries that got no span: those past the 500th, or all but the first when the call failed as a whole |
| `messaging.message.body.size` | int | should | the entry's `Data` in bytes |
| body attributes | | K6 | |

`ErrorMessage`, `ExplicitHashKey`, `SequenceNumberForOrdering` and `EncryptionType` are not exported. The package
never changes the request.

## K4. `kinesis.receive`

For each record of a Lambda event with `eventSource` `aws:kinesis`, an `eventSourceARN` that is a stream ARN, a
`kinesis.sequenceNumber` of K2's form and an `eventID` of `<shard>:<that sequence number>`, the wrapper emits one
`trailbeam receive` before the handler runs, and flushes it, as for an SQS record (section 4.2). A record that fails
these checks gets no span. The span is zero-length, `trailbeam.start_observed` `false`, with a `returned` tick and no
`issued` tick (Lambda's poller read the shard out of the wrapper's sight, sections 2 and 2a), and:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.kind` | string | must | `kinesis.receive` |
| `trailbeam.source` | string | must | `lambda` |
| `messaging.operation.type`, `messaging.operation.name` | string | must | `receive`, `LambdaEvent` |
| `messaging.destination.name` | string | must | the stream name in `eventSourceARN` |
| `trailbeam.kinesis.stream_arn` | string | must | `eventSourceARN` |
| `messaging.message.id` | string | must | `eventID` |
| `trailbeam.kinesis.shard_id`, `trailbeam.kinesis.sequence_number` | string | must | from `eventID` |
| `trailbeam.kinesis.arrival_timestamp_ms` | int | when present | `kinesis.approximateArrivalTimestamp` (seconds, with a fraction) in milliseconds, when it is above 0 and under 1e11 seconds (the year 5138). A larger value is not a time in seconds (most likely milliseconds in a hand-written test event), so it is left out rather than multiplied. Exception: the .NET Lambda serializer reads a value above 253402300799.999 (the last second of the year 9999) as milliseconds before the wrapper sees it [verified: Amazon.Lambda.Serialization.SystemTextJson 3.0.1], so the .NET wrapper exports that time, and the serializer fails the invocation on a value too large for that. Kinesis's clock: shown, never used to order steps. The server shows it only up to 253402300799999 ms, the last millisecond of the year 9999 |
| `faas.name`, `faas.invocation_id` | string | must | as section 4.2 |
| `trailbeam.batch.size`, `trailbeam.batch.index` | int | should | the number of stream records in the event and this record's position |
| `messaging.message.body.size` | int | should | the decoded size of `kinesis.data`, worked out from the base64 text's length |
| body attributes | | K6 | |

## K5. `kinesis.outcome` and Lambda's checkpoint

After the handler returns or throws, one `trailbeam outcome` per record that had a receive, zero-length at that moment,
`issued = returned`, with K4's attributes but `trailbeam.start_observed`, the arrival time and the body attributes,
`messaging.operation.type` `process`, and:

| Attribute | Type | Req. | Value |
|---|---|---|---|
| `trailbeam.kind` | string | must | `kinesis.outcome` |
| `trailbeam.outcome` | string | must | `success`, `failed_reported`, `failed_invalid_response` or `failed_exception`, as below |
| `trailbeam.kinesis.retry` | string | must | `none` (Lambda checkpointed past the record), `from_this_record` (Lambda resumes the shard from it), `after_earlier_failure` (a record before it in the batch failed, so Lambda delivers it again) |
| `trailbeam.error_type` | string | must if `failed_exception` | as section 4.4 |
| `trailbeam.error_message` | string | may | as section 15.5, with the **stream's** name in the error-text list (`capture.error_queues`) |

Lambda's rules for a batch from a stream ([partial batch response](https://docs.aws.amazon.com/lambda/latest/dg/services-kinesis-batchfailurereporting.html))
[verified], which the wrapper applies with `report_batch_item_failures` set as the mapping's `FunctionResponseTypes`:

- The handler **throws**: the batch failed. Every record is `failed_exception`; Lambda retries the batch from its first
  record (`from_this_record`), and the others are `after_earlier_failure`.
- It returns a null or empty `batchItemFailures` (or no response): the batch succeeded. Every record is `success`,
  `none`.
- It lists records by `itemIdentifier` (their sequence numbers): Lambda checkpoints at the **lowest** sequence number
  listed and retries every record from there. Listed records are `failed_reported`, the others `success`. Records
  below the checkpoint are `none`; the checkpoint's record is `from_this_record`; records above it are
  `after_earlier_failure`, listed or not.
- An `itemIdentifier` that is an empty string, null, under another key name, or (K9) a sequence number not in the batch:
  the batch failed as a whole. Every record is `failed_invalid_response`, with `retry` as for a throw.
- With `ReportBatchItemFailures` off, Lambda ignores what the handler returned: every record is `success`, `none`.

Sequence numbers are compared as numbers, not as text. A batch holds records of one shard [verified: with-kinesis.html].
A timeout or out-of-memory kill leaves the records with no outcome; Lambda retries such a batch as a failed one.

`retry` says what Lambda does next **if it retries at all**. It retries until the handler succeeds, the mapping's
`MaximumRetryAttempts` run out, or the record is older than `MaximumRecordAgeInSeconds` or the stream's retention.
Then it discards the batch, or sends its description to the on-failure destination, and moves on
([failed batches](https://docs.aws.amazon.com/lambda/latest/dg/kinesis-on-failure-destination.html)) [verified].
`BisectBatchOnFunctionError` splits a failed batch, so a retry may deliver fewer records [verified]. The wrapper reads
none of these settings.

## K6. Record data

A record's data is bytes, not necessarily text. It follows section 15's capture rules, with the **stream's name** in
the body list (`capture.body_queues`, `TRAILBEAM_CAPTURE_BODY_QUEUES`):

- Capture off for the stream: only `messaging.message.body.size` and `trailbeam.body.capture_status` `off`. On a
  Lambda record the data is **not decoded**; its size comes from the length of the base64 text.
- Capture on: the data (decoded from base64 on a Lambda record) is captured as an SQS body is (redaction, the size limit,
  `trailbeam.body`, `trailbeam.body.format`, `trailbeam.body.redacted_count`, section 15.2). Data that is not UTF-8
  text, or a Lambda record's `data` that is not valid base64, is not exported: `trailbeam.body.capture_status`
  `not_text`, a value added by 4.2. There is no MD5 to check against.
- The partition key is **never** exported, capture on or off: `trailbeam.kinesis.partition_key` must not be set.
  Partition keys are often a customer or device ID [estimate], and Trailbeam shows no partition key anywhere, so it
  would only keep personal data it never shows. A failed call's key is also unchecked: Kinesis allows 1 to 256
  Unicode characters ([PutRecord](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecord.html))
  [verified], but a call it rejected still gets its spans (K3). If a later revision shows the key, it must define
  its length limit first.
- The tenant (section 15.2, `tenants.md`) comes only from the body path, so only with capture on.

## K7. How Trailbeam reads it

- A `kinesis.*` span is a step of the message **`~aws.kinesis~<stream>:<shardId>:<sequenceNumber>`**
  (`server/src/trailbeam/server/systems.py`). It is never an SQS, SNS or RabbitMQ message, even when an ID's text is
  the same. A failed put has no key and belongs to no message; it is kept and counted, as a RabbitMQ publish without a
  message ID is. The stream's rows have the place `kinesis://stream/<name>`, so a stream is never counted as the SQS
  queue of the same name.
- `kinesis.put_record` is the record's `sent` step, `kinesis.receive` a `received` step (attempt n, with the shard,
  sequence number, stream ARN and arrival time, and a `receive_count` of null), `kinesis.outcome` a `lambda_outcome`
  step with `retry` and `will_be_retried` (`retry` is not `none`). Each attempt is paired with its own outcome, as for
  an SNS delivery (`span-contract.md` 29.3), whether or not Lambda reuses the request ID on a retry.
- **Order** is section 9a's, with the receive read as the moment the function got the event (9a, QV-890): the clocks
  order the put before a receive when the put ended before the function got the record, and attempt n's outcome
  before attempt n + 1 when it was decided before the function got attempt n + 1; the clocks and the function's ticks
  order each receive before its outcome. A put still in flight then, or two receives whose times overlap, stay
  concurrent.
- **State**, from the latest attempt: `processed` when its outcome's `retry` is `none`; `processing` while it has no
  outcome and Trailbeam's Lambda timeout has not passed; `blocking_shard` when the record's latest 2 or more attempts
  each ended at `from_this_record`; otherwise `will_be_retried`. A put with no delivery yet is `not_delivered`.
  `blocking_shard` and `will_be_retried` come with a notice (`kinesis_shard_blocked`, `kinesis_will_be_retried`).
  With a `ParallelizationFactor` above 1, Lambda promises the order only per partition key, so a `blocking_shard`
  record holds back at least the later records with its partition key; AWS does not say whether the rest of the
  shard waits too (K9). The notice and `shard_blocked` say so. Trailbeam does not read the mapping's settings, so it can't tell which case applies.
- **More than one function on a stream.** Every Lambda function reading a stream has its own event source mapping,
  with its own checkpoint in each shard, and receives the same record with the same `eventID`, so their attempts
  share the record's key. The attempts are counted per stream ARN and function (`faas.name`): the state above is
  worked out for each, and the record shows the worst, as below. One function blocking its shard is never hidden by
  another function's success, and another function's success never resets the count of failures in a row. Each
  `received` and `lambda_outcome` step names its `function`, and the `kinesis` object lists each function's state
  (`functions`).
- **More than one record under one key** (K2). The attempts are counted apart per stream ARN, function and arrival
  time (`trailbeam.kinesis.arrival_timestamp_ms`, K4): the state above is worked out for each, and the record shows the
  worst (`blocking_shard`, then `will_be_retried`, then an attempt with no outcome yet, then `processed`; a tie goes to
  the one seen last), with its ARN as the record's `stream_arn`. So a success in one account never hides another
  account's record blocking its shard, and the attempts at a stream's record are never added to those at an earlier
  record with its key (a stream created again under its old name, or moto), even when no put was traced. An attempt
  without an arrival time is counted with the attempts of its ARN and function when those carry one arrival time, and
  apart when they carry several. The record has the notice `kinesis_records_merged` when the key's spans name two or
  more stream ARNs; when two or more puts were given this sequence number (Kinesis never gives one to two records of
  one stream, so these are different records); or when the deliveries carry two or more arrival times. A put is not
  compared with the arrival times, since a hand-written test event carries a made-up one. Its steps stay on one timeline, each with its own `stream_arn` when its span had one.
  **Not told apart:** records with one ARN and no traced puts whose deliveries carry no arrival time (a hand-written
  test event without one, or with one out of K4's range), and records written in the same millisecond. Their
  attempts are counted as one record's, with no notice.
  Trailbeam does not read the mapping's retry settings, so a record whose retries ran out, or that expired, stays in
  the last state it was seen in.
- The timeline has a `kinesis` object: the stream, its ARN (the deciding ARN when there are several), the shard, the sequence number, `shard_blocked` (the state
  is `blocking_shard`), `failed_in_a_row`, the deciding `function`, and `functions`: per stream ARN and function, its
  state, attempts and failures in a row (those of the record worst off, when the key holds several).
- Such a record is on no queue: no purge applies to it and no delete is inferred. Until it is `processed` it is on
  the Stuck list and in Issues (`GET /api/causes`, QV-919): `shard_blocked` while it is `blocking_shard`,
  `behind_failure` when it was handled but an earlier record of its batch failed, `never_received` when it was put
  and never delivered, else its latest attempt's failure. Only the latest attempt decides. A record put and never
  delivered while a record with a lower sequence number in the same shard of the same stream is `blocking_shard`
  waits behind that record: it is counted in that record's `shard_blocked` issue, not as `never_received` (QV-940).

In the API (`GET /api/messages/{message_id}`, [`openapi.yaml`](openapi.yaml)) the new states are values of `State` and
the new notices of `Notice`. Each store keeps the spans as message rows (no schema change).

## K8. What Trailbeam requires

Trailbeam rejects a `kinesis.*` span, in `partial_success`, whose `trailbeam.schema_version` is not `4`, whose
`messaging.system.name` is not `aws.kinesis`, whose `messaging.operation.name` is not one K3 or K4 allow for its kind,
whose times are missing, reversed or after 2262 (section 4.5), whose `messaging.destination.name` is not a valid stream name, or whose
`trailbeam.kinesis.stream_arn` (required on receive and outcome, checked whenever present) does not name that stream.
It also rejects:

- a `kinesis.put_record` with an unobserved start, a `trailbeam.result` that is not `ok` or `failed`, or `ok` without a
  valid shard ID and sequence number;
- a `kinesis.receive` or `kinesis.outcome` without `faas.invocation_id` or a valid shard ID and sequence number;
- a `kinesis.outcome` whose `trailbeam.outcome` or `trailbeam.kinesis.retry` is not one of K5's values.

The key is built from `trailbeam.kinesis.shard_id` and `trailbeam.kinesis.sequence_number`; `messaging.message.id` is
not read.

## K9. Verified and not verified

Verified (2026-11-28) in the documents linked above: the Lambda event's shape (the sample event is
`python/tests/fixtures/aws_docs_kinesis_event.json`), that a batch comes from one shard and a shard is processed in
order, the partial batch response rules of K5, the default retry until expiry and the discard after it, and the
`PutRecord`/`PutRecords` response shapes and their in-order `Records`. The boto3 hook was run against moto's Kinesis.
The wrapper was run with events of the documented shape built from moto's `PutRecord(s)` responses (moto runs no
Lambda).

Not verified (they need a run on AWS):

- That the `eventID` of a delivered record is `<ShardId>:<SequenceNumber>` with the `ShardId` and `SequenceNumber`
  `PutRecord(s)` returned for it. The sample shows this form, but no page says so. If not, a delivery joins no put, and
  its timeline shows the delivery alone.
- What Lambda does with an `itemIdentifier` that is a valid sequence number not in the batch. The documentation lists
  empty, null and wrongly named identifiers as a complete failure and says nothing of this case. The wrapper counts it
  as a complete failure too (`failed_invalid_response`), as the SQS wrapper does.
- Whether `aws_request_id` repeats across Lambda's retries of a batch. K7's pairing works either way.
- With `BisectBatchOnFunctionError` or `ParallelizationFactor` above 1, the attempts of one record may come in smaller
  batches or interleave with other batches of its shard; the state still comes from the record's own latest attempt
  [estimate].
- What a failing record holds back with `ParallelizationFactor` above 1. The documents promise only that Lambda "still
  ensures in-order processing at the partition-key level"
  ([Lambda with Kinesis](https://docs.aws.amazon.com/lambda/latest/dg/with-kinesis.html), retrieved 2026-12-05), so
  at least the later records with its partition key wait (K7). They do not say whether records with other keys go
  on; the same page says only that Lambda "stops processing additional records in a shard if your function returns
  an error". Trailbeam claims no more than "at least" until a run on AWS checks it.

## K10. Test vectors

[`span-contract-kinesis-vectors.json`](span-contract-kinesis-vectors.json): the spans of `PutRecord(s)` calls
(`put_record`), K5's rule (`outcomes`) and K4's record checks (`lambda_records`). Each package that implements this
file checks them (Python: `python/tests/test_kinesis.py`; Node.js: `node/test/kinesis.test.js`; Java:
`java/src/test/java/app/trailbeam/sqs/KinesisTest.java`; .NET: `dotnet/test/Trailbeam.Sqs.Tests/KinesisTests.cs`;
Go: `go/trailbeamsqs/kinesis_test.go`, which plays the capture cases with capture off and skips the arrival time too
large for a float, an event aws-lambda-go fails to decode before any handler runs). The store's behaviour is in
`python/tests/conformance/test_kinesis_conformance.py`. The conformance kit plays K4 and K5 against the Python, Node.js
and Java Lambda wrappers in the Lambda base image (`conformance/SCENARIO-LAMBDA.md`, step 7); .NET and Go have no
driver for that scenario yet, so their wrappers are checked by their unit tests, on events read by each runtime's
Lambda serializer.

## K11. Changes in revision 4.2

| 4.1 | 4.2 |
|---|---|
| a record put on a Kinesis stream, and its delivery to a Lambda function, had no span | the Python hook emits `kinesis.put_record` per entry (K3), the Python wrapper `kinesis.receive` and `kinesis.outcome` per record (K4, K5) |
| | Trailbeam keys a record `~aws.kinesis~<stream>:<shardId>:<sequenceNumber>`, shows its put, attempts and outcomes, and flags the record that keeps failing at the checkpoint as `blocking_shard` (K7) |
| | `trailbeam.body.capture_status` has the value `not_text` (K6) |
| | a key's attempts are counted per stream ARN, and a key that holds more than one record has the notice `kinesis_records_merged` (K2, K7) |
| | a key's attempts are counted per function too, and each step and the `kinesis` object name the function (K7) |
| | a receive is read as the moment the function got the record, so the put and the previous attempt are ordered before it (K7, `span-contract.md` 9a; QV-890) |
| | a `PutRecords` call gets spans for its first 500 entries only, each with `trailbeam.kinesis.entries_dropped` when the request had more (K3; QV-881) |
