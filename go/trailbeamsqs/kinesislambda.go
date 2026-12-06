package trailbeamsqs

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"go.opentelemetry.io/otel/attribute"
)

// A Lambda function reading a Kinesis data stream (contract/span-contract-kinesis.md K4, K5).

const (
	outcomeReported        = "failed_reported"
	outcomeInvalidResponse = "failed_invalid_response"

	// trailbeam.kinesis.retry (K5): what Lambda does with the record next.
	retryNone  = "none"
	retryFrom  = "from_this_record"
	retryAfter = "after_earlier_failure"

	// maxArrivalMs: an arrival time at or above 1e11 seconds (the year 5138) is not a time in seconds, most likely
	// milliseconds in a hand-written test event (K4).
	maxArrivalMs = 100_000_000_000_000
)

// WrapKinesisHandler wraps the handler of a Lambda function reading a Kinesis data stream, for aws-lambda-go:
//
//	lambda.Start(trailbeamsqs.WrapKinesisHandler(handle))
//
// where handle is a func(context.Context, events.KinesisEvent) error. Each aws:kinesis record gets a trailbeam
// receive (kinesis.receive), exported before handle runs, and a trailbeam outcome (kinesis.outcome) after it,
// which says whether Lambda delivers the record again. The error, or the panic, reaches Lambda unchanged. A
// handler that reports batch item failures takes WrapKinesisHandlerWithResult.
func WrapKinesisHandler(handle func(context.Context, events.KinesisEvent) error) func(context.Context, events.KinesisEvent) error {
	return func(ctx context.Context, event events.KinesisEvent) error {
		return invokeKinesis(ctx, os.Getenv, event, func() (interface{}, error) { return nil, handle(ctx, event) })
	}
}

// WrapKinesisHandlerWithResult is WrapKinesisHandler for a handler that returns a value with its error, most
// often an events.KinesisEventResponse listing the records that failed:
//
//	lambda.Start(trailbeamsqs.WrapKinesisHandlerWithResult(handle))
//
// The value is handed to Lambda unchanged. The wrapper reads its batchItemFailures from the JSON aws-lambda-go
// sends Lambda, as Lambda does, so any type of that shape works. Set TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES
// to false when the event source mapping does not have ReportBatchItemFailures.
func WrapKinesisHandlerWithResult[T any](handle func(context.Context, events.KinesisEvent) (T, error)) func(context.Context, events.KinesisEvent) (T, error) {
	return func(ctx context.Context, event events.KinesisEvent) (T, error) {
		var out T
		err := invokeKinesis(ctx, os.Getenv, event, func() (interface{}, error) {
			var err error
			out, err = handle(ctx, event)
			return out, err
		})
		return out, err
	}
}

// kinesisDelivery is one aws:kinesis record that passed K4's checks.
type kinesisDelivery struct {
	stream, streamArn, shardID, sequenceNumber string
	arrivalMs                                  int64 // 0: none
	size                                       int
}

func (d kinesisDelivery) base(a []attribute.KeyValue) []attribute.KeyValue {
	return append(a,
		attribute.String("messaging.message.id", recordID(d.shardID, d.sequenceNumber)),
		attribute.String("trailbeam.kinesis.stream_arn", d.streamArn),
		attribute.String("trailbeam.kinesis.shard_id", d.shardID),
		attribute.String("trailbeam.kinesis.sequence_number", d.sequenceNumber))
}

// kinesisRecord checks one record (K4): eventSource aws:kinesis, an eventSourceARN that names a stream, a valid
// sequence number and an eventID of <shard>:<that sequence number>. aws-lambda-go has decoded the data already;
// only its length is read. The partition key is never read (K6).
func kinesisRecord(r events.KinesisEventRecord) (kinesisDelivery, bool) {
	seq := r.Kinesis.SequenceNumber
	if r.EventSource != "aws:kinesis" || !validSequence(seq) {
		return kinesisDelivery{}, false
	}
	stream := streamOfArn(r.EventSourceArn)
	sep := strings.LastIndex(r.EventID, ":")
	if stream == "" || sep < 0 || r.EventID[sep+1:] != seq || !validStreamOrShard(r.EventID[:sep]) {
		return kinesisDelivery{}, false
	}
	return kinesisDelivery{stream: stream, streamArn: r.EventSourceArn, shardID: r.EventID[:sep], sequenceNumber: seq,
		arrivalMs: arrivalMs(r.Kinesis.ApproximateArrivalTimestamp.Time), size: len(r.Kinesis.Data)}, true
}

// arrivalMs is approximateArrivalTimestamp in milliseconds, rounded as the other packages round it, when it is
// above 0 and under 1e11 seconds (K4), else 0. aws-lambda-go has parsed the seconds into a time.Time already.
func arrivalMs(t time.Time) int64 {
	if t.IsZero() || t.Unix() <= 0 || t.Unix() >= maxArrivalMs/1000 {
		return 0
	}
	ms := int64(math.Round(float64(t.Unix())*1000 + float64(t.Nanosecond())/1e6))
	if ms <= 0 || ms >= maxArrivalMs {
		return 0
	}
	return ms
}

// kinesisSequenceNumbers are the sequence numbers of every aws:kinesis record, spans or not: what
// batchItemFailures may name.
func kinesisSequenceNumbers(event events.KinesisEvent) []string {
	var out []string
	for _, r := range event.Records {
		if r.EventSource == "aws:kinesis" && validSequence(r.Kinesis.SequenceNumber) {
			out = append(out, r.Kinesis.SequenceNumber)
		}
	}
	return out
}

// bySequence compares sequence numbers as numbers (up to 129 digits, no leading zero): by length, then as text.
func bySequence(a, b string) int {
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	return strings.Compare(a, b)
}

// failureIdentifiers reads what the handler returned as Lambda reads its JSON: listed is false when there is no
// batchItemFailures list (no response, not an object, or null), valid is false when the list is not a list, and
// each identifier that is not a string under the key itemIdentifier is "".
func failureIdentifiers(result interface{}) (ids []string, listed, valid bool) {
	if result == nil {
		return nil, false, true
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, false, true
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return nil, false, true // not an object: no list
	}
	list, ok := obj["batchItemFailures"]
	if !ok || string(list) == "null" {
		return nil, false, true
	}
	var items []json.RawMessage
	if json.Unmarshal(list, &items) != nil {
		return nil, true, false
	}
	for _, item := range items {
		var fields map[string]json.RawMessage
		var id string
		// The JSON keys are matched exactly, as Lambda does: Go's case-insensitive struct matching would not.
		if json.Unmarshal(item, &fields) == nil {
			_ = json.Unmarshal(fields["itemIdentifier"], &id)
		}
		ids = append(ids, id)
	}
	return ids, true, true
}

// kinesisDecision is K5's [trailbeam.outcome, trailbeam.kinesis.retry] for one record.
type kinesisDecision struct{ outcome, retry string }

// decideKinesisOutcomes applies Lambda's rules for a batch of stream records (K5,
// services-kinesis-batchfailurereporting.html) to the batch's sequence numbers:
//
//   - a thrown error fails the whole batch: Lambda retries it from its first record;
//   - with ReportBatchItemFailures on, no list or an empty one is a success. Otherwise Lambda checkpoints at the
//     lowest sequence number listed and retries every record from there;
//   - an identifier that is empty (or null, or under another key) or not in the batch fails the whole batch (the
//     last case is not in Lambda's documentation; K9);
//   - with it off, Lambda ignores what the handler returned.
func decideKinesisOutcomes(sequenceNumbers []string, result interface{}, report, threw bool) map[string]kinesisDecision {
	seen := map[string]bool{}
	var order []string
	for _, s := range sequenceNumbers {
		if !seen[s] {
			seen[s] = true
			order = append(order, s)
		}
	}
	sort.Slice(order, func(i, j int) bool { return bySequence(order[i], order[j]) < 0 })
	out := map[string]kinesisDecision{}
	if len(order) == 0 {
		return out
	}
	whole := func(outcome string) map[string]kinesisDecision {
		for i, s := range order {
			out[s] = kinesisDecision{outcome, retryAfter}
			if i == 0 {
				out[s] = kinesisDecision{outcome, retryFrom}
			}
		}
		return out
	}
	if threw {
		return whole(outcomeException)
	}
	failed := map[string]bool{}
	lowest := ""
	if report {
		ids, _, valid := failureIdentifiers(result)
		if !valid {
			return whole(outcomeInvalidResponse)
		}
		for _, id := range ids {
			if id == "" || !seen[id] {
				return whole(outcomeInvalidResponse)
			}
			failed[id] = true
			if lowest == "" || bySequence(id, lowest) < 0 {
				lowest = id
			}
		}
	}
	for _, s := range order {
		d := kinesisDecision{outcomeSuccess, retryNone}
		if failed[s] {
			d.outcome = outcomeReported
		}
		if lowest != "" {
			switch c := bySequence(s, lowest); {
			case c == 0:
				d.retry = retryFrom
			case c > 0:
				d.retry = retryAfter
			}
		}
		out[s] = d
	}
	return out
}

// kinesisSpan emits one span of a stream record.
func (inv lambdaInvocation) kinesisSpan(r *runtime, d kinesisDelivery, name, kind, opType string, t time.Time,
	issued, returned int64, attrs []attribute.KeyValue) {
	r.emitSpan(spanData{
		name: name, kind: kind, schema: kinesisSchemaVersion, system: systemKinesis, operationType: opType,
		operation: lambdaOperation, source: "lambda", clientID: inv.clientID, destination: d.stream,
		issued: issued, returned: returned, start: t, end: t, parent: inv.parent, attrs: attrs,
	})
}

// invokeKinesis runs the handler with one kinesis.receive per record before it and one kinesis.outcome after it,
// and returns what it returned or panics with what it panicked with. Trailbeam's own failures never reach the
// invocation.
func invokeKinesis(ctx context.Context, env func(string) string, event events.KinesisEvent,
	run func() (interface{}, error)) error {
	var deliveries []kinesisDelivery
	for _, r := range event.Records {
		if d, ok := kinesisRecord(r); ok {
			deliveries = append(deliveries, d)
		}
	}
	if len(deliveries) == 0 {
		_, err := run()
		return err
	}
	var (
		r      *runtime
		inv    lambdaInvocation
		report = !isOff(env("TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES"))
	)
	func() {
		defer func() {
			if recover() != nil {
				r = nil
			}
		}()
		r = get()
		inv = newLambdaInvocation(ctx, env)
		// Lambda's poller read the shard out of the wrapper's sight: the start is not observed, and the span has a
		// returned tick and no issued tick (sections 2, 2a; K4).
		t, returned := time.Now(), tick()
		for i, d := range deliveries {
			a := d.base(nil)
			if d.arrivalMs != 0 {
				a = append(a, attribute.Int64("trailbeam.kinesis.arrival_timestamp_ms", d.arrivalMs))
			}
			a = inv.faas(a)
			a = append(a, attribute.Int64("trailbeam.batch.size", int64(len(deliveries))),
				attribute.Int64("trailbeam.batch.index", int64(i)))
			a = dataAttrs(a, d.size)
			a = append(a, attribute.Bool("trailbeam.start_observed", false))
			inv.kinesisSpan(r, d, spanReceive, kindKinesisReceive, "receive", t, 0, returned, a)
		}
		flush(r)
	}()
	returned := false
	defer func() {
		if returned {
			return
		}
		p := recover()
		if p == nil {
			return // runtime.Goexit: no response reaches Lambda, so no outcome
		}
		kinesisOutcomes(r, inv, event, deliveries, nil, report, lambdaErrorType(p))
		panic(p)
	}()
	result, err := run()
	returned = true
	errorType := ""
	if err != nil {
		errorType = lambdaErrorType(err)
	}
	kinesisOutcomes(r, inv, event, deliveries, result, report, errorType)
	return err
}

// kinesisOutcomes emits one kinesis.outcome per record, zero-length, with issued = returned (K5). An empty
// errorType means the handler returned without an error, and result is what it returned.
func kinesisOutcomes(r *runtime, inv lambdaInvocation, event events.KinesisEvent, deliveries []kinesisDelivery,
	result interface{}, report bool, errorType string) {
	if r == nil {
		return
	}
	defer func() { _ = recover() }()
	decided := decideKinesisOutcomes(kinesisSequenceNumbers(event), result, report, errorType != "")
	t, tk := time.Now(), tick()
	for i, d := range deliveries {
		o := decided[d.sequenceNumber]
		a := d.base(nil)
		a = append(a, attribute.String("trailbeam.outcome", o.outcome), attribute.String("trailbeam.kinesis.retry", o.retry))
		a = putString(a, "trailbeam.error_type", errorType)
		a = inv.faas(a)
		a = append(a, attribute.Int64("trailbeam.batch.size", int64(len(deliveries))),
			attribute.Int64("trailbeam.batch.index", int64(i)))
		inv.kinesisSpan(r, d, spanOutcome, kindKinesisOutcome, "process", t, tk, tk, a)
	}
	flush(r)
}
