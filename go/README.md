# Trailbeam for the AWS SDK for Go v2

**Pre-release, not published yet.** This module is being built in stages under QV-321. The module path below is
a placeholder until the first release is tagged.

One line where the AWS config is built, and every SQS call, SNS publish and Kinesis put made through the AWS SDK for
Go v2 emits the spans of the [Trailbeam span contract](../contract/span-contract.md):

```go
import "github.com/nick-lennox/trailbeam/go/trailbeamsqs"

cfg, err := config.LoadDefaultConfig(ctx)
trailbeamsqs.AppendMiddlewares(&cfg.APIOptions)
client := sqs.NewFromConfig(cfg)
topics := sns.NewFromConfig(cfg) // SNS publishes are recorded too
streams := kinesis.NewFromConfig(cfg) // and Kinesis PutRecord(s)

// before the program exits, so the last spans are exported:
defer trailbeamsqs.Shutdown(context.Background())
```

This is the same hook as otelaws (`otelaws.AppendMiddlewares(&cfg.APIOptions)`) and dd-trace-go
(`awstrace.AppendMiddleware(&cfg)`), and it works beside either, in any order. Clients of other services are left
alone. Adding it twice emits each span once. The first SQS call logs `trailbeam: middleware active` once, through
`log/slog`.

The package has its own always-on tracer provider (the OpenTelemetry Go SDK, exporting OTLP over HTTP), so your
application's sampler never drops a Trailbeam span. It doesn't change or suppress your own spans.

Requires Go 1.23 or later, aws-sdk-go-v2 `service/sqs` v1.32.0, `service/sns` v1.29.4 and `service/kinesis` v1.27.4
or later, aws-lambda-go v1.47.0 or later and OpenTelemetry Go v1.38.0 or later.
CI runs the unit tests on Go 1.23 with those minimum versions and on the newest Go. It also runs the
[conformance kit](../conformance) on the newest SDK, alone, beside otelaws (also with the application's sampler
at 0) and beside dd-trace-go v2.

## What it records

| SQS call | Spans |
|---|---|
| `SendMessage`, `SendMessageBatch` | one `trailbeam send` per message SQS accepted, with the body size and FIFO fields |
| `ReceiveMessage` | one `trailbeam receive` per message, with the keyed receipt-handle hash, receive count, timestamps and dead-letter source ARN |
| `DeleteMessage`, `DeleteMessageBatch` | one `trailbeam delete` per receipt handle, with its result and error code |
| `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch` | one `trailbeam change_visibility` per receipt handle |
| `PurgeQueue` | one `trailbeam purge` |
| SNS `Publish`, `PublishBatch` to a topic | one `trailbeam publish` per message SNS accepted, with the topic ARN, SNS message ID, body size, FIFO fields and publish ID (contract section 21) |
| Kinesis `PutRecord`, `PutRecords` | one `trailbeam put_record` per entry, accepted or failed, with the stream, shard, sequence number or error code, and the data's size ([Kinesis contract](../contract/span-contract-kinesis.md) K3; see [Kinesis](#kinesis-data-streams)) |

Trailbeam joins a publish to the messages it reached: to each SQS queue subscribed to the topic, and to each Lambda
function subscribed to it that is wrapped as in [SNS straight to a Lambda function](#sns-straight-to-a-lambda-function).
A `Publish` with no `TopicArn` (to a phone number, or `TargetArn` to a mobile endpoint) has no span and is sent
unchanged. Other SNS calls, EventBridge `PutEvents` and S3 uploads are not recorded.

The `ReceiveMessage` spans don't yet read an SNS envelope or the publish ID (contract section 21.3), and never read
a message body: the timeline of a message that a Go consumer receives from a queue subscribed to a topic, an
EventBridge rule or an S3 notification starts at its first receive, with no step for where it came from (contract
sections 21, 23, 25 and 27; the Python and Node.js packages read them).

### The publish ID

With raw message delivery on, the SNS message ID doesn't reach the queue, so before a publish is sent the middleware
adds one message attribute to each message, `trailbeam.publish_id` (a new UUID), and records it on the span
(contract section 21.2). It works on a copy of your input. It skips a message, and records why in
`trailbeam.sns.publish_id_skipped`, when `MessageStructure` is `json` (SNS sends no attributes then), when the message
already has 10 attributes (SNS would drop it on a raw-delivery subscription), or when the call would pass SNS's
256 KiB limit with the IDs added. The attribute takes one of the message's 10, and consumers that list every message
attribute see it. Set `TRAILBEAM_SNS_INJECT=off` to send every message as you wrote it.

To read the receive count and the other system attributes, the middleware adds their names to each
`ReceiveMessage` request's `MessageSystemAttributeNames`, or to the deprecated `AttributeNames` if that is the only
list you use. It works on a copy of your input, keeps every name you asked for, and leaves `All` alone. That
changes what SQS returns, not the message. It never makes an SQS call of its own.

Each span's parent is the span in the call's `context.Context` when the middleware reads it, after every other
middleware has started its span: otelaws's span for the same call, or your own span. Without one, it is the
request's `traceparent` header, then `X-Amzn-Trace-Id`. dd-trace-go keeps its span in the context as a Datadog
span, not an OpenTelemetry one, and puts no trace header on the request, so beside it Trailbeam's spans are root
spans. Trailbeam reads only its own spans, so its timeline is the same either way.

## Kinesis Data Streams

A Kinesis client made from the same config emits one `trailbeam put_record` per `PutRecord` call and per
`PutRecords` entry, after the response ([Kinesis contract](../contract/span-contract-kinesis.md), schema version 4).
An entry Kinesis wrote carries its key (`<shard ID>:<sequence number>`), the same key Lambda gives the record when it
delivers it, so Trailbeam joins the put to each delivery. An entry Kinesis refused carries its `ErrorCode`, and a call
that failed as a whole gives each entry the call's error code. Only the first 500 entries of a `PutRecords` call get
spans (the most Kinesis takes in one call), each with `trailbeam.kinesis.entries_dropped` when there were more; and
when such a call failed as a whole, only its first entry gets one. A request with neither a valid `StreamName` nor a
stream `StreamARN` gets no span. Other Kinesis calls, and readers that call `GetRecords` themselves (the KCL), are
not recorded.

The middleware never changes the request. It reads each entry's data only to count its bytes, and never reads the
partition key: partition keys are often customer or device IDs, and Trailbeam never exports them.

### A Lambda function reading a stream

Wrap the handler of a function with a Kinesis event source mapping:

```go
func handle(ctx context.Context, event events.KinesisEvent) (events.KinesisEventResponse, error) {
	var failed []events.KinesisBatchItemFailure
	...
	return events.KinesisEventResponse{BatchItemFailures: failed}, nil
}

func main() {
	lambda.Start(trailbeamsqs.WrapKinesisHandlerWithResult(handle))
}
```

A handler that returns only an error takes `trailbeamsqs.WrapKinesisHandler(handle)`. Each `aws:kinesis` record gets
a `trailbeam receive` (`kinesis.receive`), exported before your handler runs, with the shard, sequence number, arrival
time and data size, and a `trailbeam outcome` (`kinesis.outcome`) after it, with `trailbeam.kinesis.retry`: whether
Lambda delivers the record again. The wrapper works that out as Lambda does (contract K5): it reads the
`batchItemFailures` of the JSON your returned value becomes, so any type of that shape works; Lambda checkpoints at
the lowest sequence number listed and retries every record from there. A returned error or a panic fails the whole
batch, and reaches Lambda unchanged. An empty or unknown `itemIdentifier` fails the whole batch too. Set
`TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES=false` when the event source mapping does not have
`ReportBatchItemFailures`: Lambda then ignores what the handler returns.

So a record your function keeps failing on shows as blocking its shard on the message page. Each wrapper call waits up
to two seconds for the export, before and after your handler. The spans' parent is as for an SNS delivery. The
records' data, already decoded by aws-lambda-go, is only counted; the partition key is never read.

## Configuration

Environment variables, as for the other packages:

| Variable | Default |
|---|---|
| `TRAILBEAM_OTLP_TRACES_ENDPOINT` | `http://localhost:4318/v1/traces` (OTLP over HTTP, protobuf) |
| `TRAILBEAM_RECEIPT_HASH_KEY` | the published default key, with one warning. Use the same key on every service that uses the same queues (contract section 7). |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | `unknown_service`, and a random `service.instance.id` |
| `TRAILBEAM_MAX_QUEUE_SIZE` | 16384 spans waiting for export |
| `TRAILBEAM_SNS_INJECT` | on. `off`, `false`, `0` or `no` add no `trailbeam.publish_id` to SNS publishes (contract section 21.4) |
| `TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES` | on. `false` (or `off`, `0`, `no`) when the Kinesis event source mapping does not report batch item failures |

## SNS straight to a Lambda function

For a function subscribed to an SNS topic, wrap its handler (contract section 29):

```go
import (
	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/nick-lennox/trailbeam/go/trailbeamsqs"
)

func handle(ctx context.Context, event events.SNSEvent) error {
	...
}

func main() {
	lambda.Start(trailbeamsqs.WrapSNSHandler(handle))
}
```

A handler that also returns a value takes `trailbeamsqs.WrapSNSHandlerWithResult(handle)`. Each `aws:sns` record
gets a `trailbeam receive` (`sns.deliver`), exported before your handler runs, and a `trailbeam outcome`
(`sns.outcome`) after it: `success` when it returns no error, `failed_exception` when it returns an error or panics,
with `trailbeam.error_type` set to the type name Lambda reports (`errorString` for `errors.New`). Your error, or your
panic, reaches Lambda unchanged, so Lambda retries the event as usual. Each wrapper call waits up to two seconds for
the export, before and after your handler.

Trailbeam shows each subscription's delivery as a message of its own, keyed by the subscription
(`~aws.sns~<subscription ID>:<MessageId>`): two functions on one topic are two messages, each with its own attempts
and state, and both join the publish that sent them. The spans' parent is the span in the invocation's context
(otellambda's), else the invocation's X-Ray trace header. aws-lambda-go parses `Sns.Timestamp` before the wrapper sees
the event; `trailbeam.sns.timestamp_ms` is that time cut to milliseconds. The message's body, subject and signature
are never read.

The kit's Lambda conformance scenario (`conformance/SCENARIO-LAMBDA.md`) starts with SQS event source mapping
steps, and this module has no wrapper for SQS events yet, so the SNS and Kinesis wrappers are checked by unit tests
against the contract's vectors instead. A wrapper for SQS events, tenants and opt-in body capture (contract section 15) are later
stages of QV-321.
