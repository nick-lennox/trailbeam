# Trailbeam for the AWS SDK for .NET

**Pre-release, not published yet.** This package is being built in stages under QV-320. The NuGet package ID
`Trailbeam.Sqs` is a placeholder until the board decides how Trailbeam publishes to NuGet.

Add one line at startup, before the first SQS, SNS or Kinesis client is created, and every SQS call, SNS publish and
Kinesis put made through the AWS SDK for .NET v4 emits the spans of the [Trailbeam span contract](../contract/span-contract.md):

```csharp
Trailbeam.Sqs.TrailbeamSqs.Register();
```

`Register` adds a pipeline handler to every `AmazonSQSClient`, `AmazonSimpleNotificationServiceClient` and
`AmazonKinesisClient` created after it, through the SDK's `RuntimePipelineCustomizerRegistry`, which is the hook OpenTelemetry.Instrumentation.AWS
uses too. A client created before the call isn't traced. In an ASP.NET Core or worker app, put it at the top of `Program.cs`, before
`builder.Services.AddAWSService<IAmazonSQS>()` resolves a client. Calling it again does nothing.

It works with no other tracing, and beside OpenTelemetry.Instrumentation.AWS 1.21.0, in either registration order
and when the application's sampler drops everything. The [conformance kit](../conformance) checks all of these in
CI. Trailbeam has its own always-on tracer provider and exporter, so the application's sampler, exporter and
`OTEL_EXPORTER_OTLP_*` settings (its headers, for one) never apply to Trailbeam's spans. It doesn't change or
suppress the stock spans.

Requires the AWS SDK for .NET v4 (`AWSSDK.SQS`, `AWSSDK.SimpleNotificationService` and `AWSSDK.Kinesis` 4.0.2.5 or
later) on .NET 8 or later. The package also depends on `Amazon.Lambda.Core` 2.5.0 and `Amazon.Lambda.SNSEvents` 2.1.0
or later, for the [SNS Lambda wrapper](#aws-lambda); an application on version 3 of either gets that one, which the
tests run on. The Kinesis Lambda wrapper needs `Amazon.Lambda.KinesisEvents` 3.0.0 or later, the first version built on
the AWS SDK v4 (tested on 3.0.2). It is also built for .NET
Standard 2.0 (.NET Framework 4.7.2 and later), which is not tested yet. It depends on `OpenTelemetry.Exporter.OpenTelemetryProtocol`
1.15.3 or later. .NET has no relocation, so if your application uses OpenTelemetry too, both share one copy of
its assemblies, at the higher of the two versions. CI runs the kit on .NET 10 with `AWSSDK.SQS` 4.1 and
OpenTelemetry 1.21. The version matrix is a later stage of QV-320.

## What it records

| SQS call | Spans |
|---|---|
| `SendMessage`, `SendMessageBatch` | one `trailbeam send` per message SQS accepted, with body size, tenant and FIFO fields, and the redacted body if you turned capture on |
| `ReceiveMessage` | one `trailbeam receive` per message, with the keyed receipt-handle hash, receive count, timestamps and dead-letter source ARN |
| `DeleteMessage`, `DeleteMessageBatch` | one `trailbeam delete` per receipt handle, with its result and error code |
| `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch` | one `trailbeam change_visibility` per receipt handle |
| `PurgeQueue` | one `trailbeam purge` |
| SNS `Publish`, `PublishBatch` to a topic | one `trailbeam publish` per message SNS accepted, with the topic, SNS's message ID, body size and FIFO fields (contract section 21.1). A publish to a phone number or mobile endpoint, a failed publish and a failed batch entry have none. |
| Kinesis `PutRecord`, `PutRecords` | one `trailbeam put_record` per entry, accepted or failed ([span-contract-kinesis.md](../contract/span-contract-kinesis.md) K3): the stream, and the shard ID and sequence number Kinesis gave the record, or the entry's error code. Only the first 500 entries of a `PutRecords` get spans, and only the first one of a longer call Kinesis rejected. A request with no valid `StreamName` or `StreamARN` has none. |

**Kinesis puts** (K3, K6). The handler never changes the request. An entry's `Data` is counted, not read, unless body
capture is on for the stream (`TRAILBEAM_CAPTURE_BODY_QUEUES` takes stream names too): then it is captured and
redacted as an SQS body is, or marked `not_text` when it is not UTF-8. The partition key is never exported, capture on
or off. A record put here joins its deliveries to a Lambda function wrapped by any language's
[Kinesis wrapper](#aws-lambda), by stream, shard and sequence number.

**SNS publishes** (contract section 21). Before a publish is sent, the handler gives each message a
`trailbeam.publish_id` message attribute, a new UUID, and records it on the message's span. Trailbeam joins the
publish to what each subscriber received: an SQS queue's receives (when that consumer runs the Python or Node.js
package, which read the envelope or the attribute), and a Lambda function's deliveries (any language's
[SNS wrapper](#aws-lambda), this one included). So the publish is the first step of each subscriber's timeline,
and lists every message it reached. A message with `MessageStructure` `json` (SNS sends it no attributes), 10
attributes already (SNS would drop it on a raw-delivery subscription), or that would pass SNS's 256 KiB limit with
the ID gets none, and its span says why (`trailbeam.sns.publish_id_skipped`). `TRAILBEAM_SNS_INJECT=off` turns
the attribute off; the spans stay. The handler adds the attribute to a copy of the message's attribute
dictionary and puts yours back once the call returns, as it does for a receive, so your dictionaries are never
changed. The SNS message body is never read beyond its size.

The SQS receives read no SNS, EventBridge or S3 fields from the body, so the timeline of an SQS message that came
through one of them starts at its first receive, with no step for where it came from, and a .NET SQS consumer's
receives are not joined to an SNS publish (contract sections 21.3, 23, 25 and 27; the Python and Node.js packages
do). EventBridge `PutEvents` and S3 uploads are not recorded. With body capture on, a captured SNS or EventBridge
body is only labelled `trailbeam.body.envelope`.

To read the receive count and the other system attributes, the handler adds their names to each
`ReceiveMessage` request before the SDK marshals it. It also asks for the tenant message attribute (if you
configured one) and the SQS Extended Client's size attributes. It keeps every name you asked for, and leaves `All`
(and `.*`) alone. If you use only the deprecated `AttributeNames`, it adds them there. Your request object is put
back as it was once the call returns. That changes what SQS returns, not the message. It never makes an SQS call
of its own.

Each span's parent is the span active when the call was made. With OpenTelemetry.Instrumentation.AWS, that is
the SDK's own span for the call (the SDK v4 starts it in its outermost handler), so every Trailbeam span,
receives included, is a child of the stock span. Without an active span, Trailbeam falls back to an
`X-Amzn-Trace-Id` or `traceparent` header that another handler (the AWS X-Ray SDK, say) put on the request.
Otherwise the span is a root. Trailbeam reads only its own spans, so its timeline is the same either way.

## Configuration

Environment variables, as for the Python, Node.js and Java packages:

| Variable | Default |
|---|---|
| `TRAILBEAM_OTLP_TRACES_ENDPOINT` | `http://localhost:4318/v1/traces` (OTLP over HTTP, protobuf) |
| `TRAILBEAM_RECEIPT_HASH_KEY` | the published default key, with one warning. Use the same key on every service that uses the same queues (contract section 7). |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | `unknown_service`, and a random `service.instance.id` |
| `OTEL_RESOURCE_ATTRIBUTES=service.version=1.4.2` | no version. With it, Trailbeam shows each consumer's version on the timeline and on the lists, which can be filtered by `version`. |
| `TRAILBEAM_MAX_QUEUE_SIZE` | 16384 spans waiting for export |
| `TRAILBEAM_SNS_INJECT` | on. `off`, `false`, `0` or `no`: publishes get no `trailbeam.publish_id` (contract section 21.4). |

### Tenants and message bodies

These follow contract section 15, the same rules as the other packages, tested against the same vectors. Every
send and receive span carries the body's size. The rest is off until you turn it on:

| Variable | Default |
|---|---|
| `TRAILBEAM_TENANT_ATTRIBUTE` | none. A message attribute holding the tenant (`trailbeam.tenant`), tried first. |
| `TRAILBEAM_TENANT_BODY_PATH` | none. A dotted path into a JSON body (`customer.id`). The value must be a string or a number. Reading it doesn't export the body. |
| `TRAILBEAM_CAPTURE_BODY_QUEUES` | none: no body leaves the process. Comma-separated queue names, or `*`. |
| `TRAILBEAM_REDACT_KEYS` | added to the default keys (`password`, `secret`, `token`, `authorization`, `api_key`, `ssn`, `card_number`, `cvv` and others). A key with a `.` matches that path only. |
| `TRAILBEAM_REDACT_PATTERNS` | `aws_access_key,bearer,email,long_number`. Set it to an empty value for none. |
| `TRAILBEAM_CAPTURE_MAX_BYTES` | 16384, at most 262144. A longer redacted body is not exported, and not cut. |

A captured body is redacted inside your process before it is exported. The span's
`trailbeam.body.capture_status` says what happened (`captured`, `off`, `md5_mismatch`, `redaction_failed`,
`exceeds_capture_limit` or `offloaded_to_s3`). Redaction is pattern matching, so turn capture on only for queues
whose contents you are willing to store, and check what you get. Trailbeam's server stores bodies only for the
queues in its own `TRAILBEAM_STORE_BODIES`, so you need both.

`Register` never throws into your SQS calls. A bad redact key, an unknown pattern or an out-of-range limit gets
one warning on standard error, and no body is exported at all: a listed queue's spans say `redaction_failed`
until the setting is fixed (as in the Java package).

Spans are exported in the background and flushed when the process exits. A program that has to be sure they
have left before it continues can call `TrailbeamSqs.Flush(TimeSpan)`. Diagnostics go to the EventSource
`Trailbeam-Sqs` (`dotnet-trace`, `dotnet-monitor` or an `EventListener`).

## AWS Lambda

**A function subscribed to an SNS topic** (contract section 29, revision 3.8). Wrap your handler's body in one
call:

```csharp
public Task FunctionHandler(SNSEvent snsEvent, ILambdaContext context) =>
    TrailbeamSnsLambdaWrapper.HandleAsync(snsEvent, context, async (e, c) =>
    {
        // your code, unchanged
    });
```

`HandleAsync` also takes a handler that returns a value, and `Handle` a synchronous one. Or extend
`TrailbeamSnsHandler`, put your code in `HandleSnsEventAsync(SNSEvent, ILambdaContext)`, and set the function's
handler to `MyAssembly::MyNamespace.AlertsHandler::FunctionHandler` (the Lambda runtime finds the inherited
method, and reads the `LambdaSerializer` attribute from your assembly as usual). Its constructor calls
`TrailbeamSqs.Register()`.

For each `aws:sns` record, the wrapper emits a `trailbeam receive` of kind `sns.deliver`, exported before your code
runs, with the topic, SNS's `MessageId`, its timestamp, the publish ID if the publisher added one, and the
subscription, and a `trailbeam outcome` of kind `sns.outcome` after it: `success`, or `failed_exception` with the
exception's type name (`InvalidOperationException`, what the .NET Lambda runtime reports as `errorType`). What your
code returns or throws reaches Lambda unchanged, so Lambda retries a failed event as usual. Trailbeam joins the
deliveries to a recorded publish (from any package), so publish, each attempt and its outcome are one message per
subscribed function, and says when the function probably dropped the event after Lambda's retries. The exception's
message is recorded, redacted, only for topics in `TRAILBEAM_CAPTURE_ERROR_QUEUES`. `Sns.Message`, `Subject` and
the signature are never read.

The spans' parent is the current `Activity` (OpenTelemetry's Lambda instrumentation starts one around the handler),
else the invocation's X-Ray header (`_X_AMZN_TRACE_ID`). Each execution environment is one consumer, named by its
log stream. Spans are flushed before your code runs and after it, for at most 2 seconds each.

**A function reading a Kinesis data stream** ([span-contract-kinesis.md](../contract/span-contract-kinesis.md) K4, K5).
Wrap your handler's body the same way:

```csharp
public Task<StreamsEventResponse> FunctionHandler(KinesisEvent kinesisEvent, ILambdaContext context) =>
    TrailbeamKinesisLambdaWrapper.HandleAsync(kinesisEvent, context, async (e, c) =>
    {
        // your code, unchanged: return the records that failed in BatchItemFailures, or null
    });
```

`HandleAsync` also takes a handler that returns nothing, and `Handle` a synchronous one. Or extend
`TrailbeamKinesisHandler` and put your code in `HandleKinesisEventAsync(KinesisEvent, ILambdaContext)`. The wrapper
must know whether the event source mapping reports batch item failures (`FunctionResponseTypes`
`ReportBatchItemFailures`), since Lambda ignores your response without it: `HandleAsync` reads
`TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES` (on unless `false`) or takes it as an argument, and the base class has
`ReportBatchItemFailures` to override (default true).

For each `aws:kinesis` record, the wrapper emits a `trailbeam receive` of kind `kinesis.receive`, exported before your
code runs, with the stream, shard, sequence number, arrival time and the data's size (and the data, with capture on
for the stream), and a `trailbeam outcome` of kind `kinesis.outcome` after it. The outcome says what Lambda does
next, by its checkpoint rule: a throw fails the batch from its first record; a response that lists records makes
Lambda resume the shard at the lowest one listed, so that record is `from_this_record` and every later one
`after_earlier_failure`; an identifier that is empty, null or not in the batch fails the whole batch. Trailbeam shows
a record that keeps failing at the checkpoint as blocking its shard. What your code returns or throws reaches Lambda
unchanged.

The arrival time differs from the other wrappers in one case: the .NET Lambda serializer reads an
`approximateArrivalTimestamp` above the last second of the year 9999 as milliseconds, so a hand-written test event
that gives one in milliseconds shows that time, where the other wrappers drop it (K4). One beyond that range fails the
invocation in the serializer, before any handler runs.

Not yet: the wrapper for `Amazon.Lambda.SQSEvents` (an SQS-triggered function). The conformance kit's Lambda scenario
starts with SQS steps, so the SNS and Kinesis wrappers are checked by unit tests against the contract's vectors and
AWS's sample events, read by the Lambda runtime's own serializer, not on the kit's Lambda emulator.

## Building

```
dotnet test dotnet/test/Trailbeam.Sqs.Tests                    # unit tests (contract vectors, real SQS, SNS and Kinesis clients over a stub HTTP layer, the SNS and Kinesis Lambda wrappers)
dotnet build -c Release conformance/drivers/dotnet             # the conformance driver
python conformance/kit.py run conformance/drivers/dotnet/driver.json
```
