package trailbeamsqs

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda/messages"
	"github.com/aws/aws-lambda-go/lambdacontext"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const (
	testTopic = "arn:aws:sns:us-east-1:123456789012:sns-lambda"
	testSub   = testTopic + ":21be56ed-a058-49f5-8c98-aedd2564c486"
)

// docsEvent is AWS's sample SNS event (the fixture the Python tests use).
func docsEvent(t *testing.T) events.SNSEvent {
	t.Helper()
	raw, err := os.ReadFile("../../python/tests/fixtures/aws_docs_sns_event.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct{ Event events.SNSEvent }
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f.Event
}

func lambdaEnv(t *testing.T) {
	t.Setenv("AWS_LAMBDA_FUNCTION_NAME", "alerts-fn")
	t.Setenv("AWS_LAMBDA_LOG_STREAM_NAME", "2026/12/05/[$LATEST]0123456789abcdef0123456789abcdef")
	t.Setenv("_X_AMZN_TRACE_ID", "")
}

func invocation(requestID string) context.Context {
	return lambdacontext.NewContext(context.Background(), &lambdacontext.LambdaContext{AwsRequestID: requestID})
}

func onlySpans(t *testing.T, exp *tracetest.InMemoryExporter, want int) []tracetest.SpanStub {
	t.Helper()
	spans := exp.GetSpans()
	if len(spans) != want {
		for _, s := range spans {
			t.Log(describe(s))
		}
		t.Fatalf("%d spans, want %d", len(spans), want)
	}
	return spans
}

func TestSNSLambdaSuccess(t *testing.T) {
	lambdaEnv(t)
	exp := installTest(t, nil)
	event := docsEvent(t)
	event.Records[0].SNS.MessageAttributes[publishIDAttribute] = map[string]interface{}{
		"Type": "String", "Value": "0b6a52d1-2a59-4f86-9a61-0d4bd1b8b9f4"}
	var spansBefore int
	h := WrapSNSHandler(func(ctx context.Context, e events.SNSEvent) error {
		spansBefore = len(exp.GetSpans()) // the delivery is exported before the handler runs
		return nil
	})
	if err := h(invocation("req-1"), event); err != nil {
		t.Fatal(err)
	}
	if spansBefore != 1 {
		t.Fatalf("%d spans exported before the handler ran", spansBefore)
	}
	spans := onlySpans(t, exp, 2)
	recv, out := spans[0], spans[1]
	if recv.Name != spanReceive || out.Name != spanOutcome {
		t.Fatalf("names %s, %s", recv.Name, out.Name)
	}
	common := map[string]interface{}{
		"trailbeam.schema_version":       int64(3),
		"trailbeam.source":               "lambda",
		"messaging.system.name":          "aws.sns",
		"messaging.operation.name":       "LambdaEvent",
		"messaging.destination.name":     "sns-lambda",
		"messaging.message.id":           "95df01b4-ee98-5cb9-9903-4c221d41eb5e",
		"aws.sns.topic.arn":              testTopic,
		"trailbeam.sns.subscription_arn": testSub,
		"faas.name":                      "alerts-fn",
		"faas.invocation_id":             "req-1",
		"messaging.client.id":            "2026/12/05/[$LATEST]0123456789abcdef0123456789abcdef",
	}
	r, o := attrs(recv), attrs(out)
	for k, v := range common {
		if r[k] != v || o[k] != v {
			t.Errorf("%s: receive %v, outcome %v, want %v", k, r[k], o[k], v)
		}
	}
	wantR := map[string]interface{}{
		"trailbeam.kind":             "sns.deliver",
		"messaging.operation.type":   "receive",
		"trailbeam.sns.message_id":   "95df01b4-ee98-5cb9-9903-4c221d41eb5e",
		"trailbeam.sns.topic_arn":    testTopic,
		"trailbeam.sns.timestamp_ms": int64(1546433107000),
		"trailbeam.sns.publish_id":   "0b6a52d1-2a59-4f86-9a61-0d4bd1b8b9f4",
		"trailbeam.start_observed":   false,
	}
	for k, v := range wantR {
		if r[k] != v {
			t.Errorf("receive %s = %v (%T), want %v", k, r[k], r[k], v)
		}
	}
	wantO := map[string]interface{}{
		"trailbeam.kind":           "sns.outcome",
		"messaging.operation.type": "process",
		"trailbeam.outcome":        "success",
	}
	for k, v := range wantO {
		if o[k] != v {
			t.Errorf("outcome %s = %v, want %v", k, o[k], v)
		}
	}
	// Section 29.1: none of SQS's attributes; 29.2: the outcome has none of the receive's own.
	for _, k := range []string{"aws.sqs.queue.url", "trailbeam.receive_count", "trailbeam.receipt_handle.hmac",
		"trailbeam.queue.arn", "trailbeam.batch.size", "trailbeam.batch.index", "messaging.message.body.size",
		"trailbeam.order.issued"} {
		if _, ok := r[k]; ok {
			t.Errorf("receive has %s", k)
		}
	}
	for _, k := range []string{"trailbeam.sns.message_id", "trailbeam.sns.topic_arn", "trailbeam.sns.timestamp_ms",
		"trailbeam.sns.publish_id", "trailbeam.start_observed", "trailbeam.error_type", "aws.sqs.queue.url"} {
		if _, ok := o[k]; ok {
			t.Errorf("outcome has %s", k)
		}
	}
	// Zero-length spans; one scope; the outcome's issued = returned, after the receive's tick (section 2a).
	if !recv.StartTime.Equal(recv.EndTime) || !out.StartTime.Equal(out.EndTime) || out.StartTime.Before(recv.StartTime) {
		t.Errorf("times: receive %v-%v, outcome %v-%v", recv.StartTime, recv.EndTime, out.StartTime, out.EndTime)
	}
	if o["trailbeam.order.issued"] != o["trailbeam.order.returned"] ||
		o["trailbeam.order.issued"].(int64) <= r["trailbeam.order.returned"].(int64) ||
		o["trailbeam.order.scope"] != r["trailbeam.order.scope"] {
		t.Errorf("ticks: receive %v, outcome %v", r, o)
	}
	if recv.Parent.IsValid() || out.Parent.IsValid() {
		t.Error("a parent without a trace header")
	}
}

type alertError struct{ msg string }

func (e *alertError) Error() string { return e.msg }

func TestSNSLambdaHandlerError(t *testing.T) {
	lambdaEnv(t)
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"errors.New", errors.New("boom"), "errorString"},
		{"a pointer type", &alertError{"boom"}, "alertError"},
		{"InvokeResponse_Error", messages.InvokeResponse_Error{Type: "Custom", Message: "x"}, "Custom"},
	} {
		t.Run(c.name, func(t *testing.T) {
			exp := installTest(t, nil)
			h := WrapSNSHandlerWithResult(func(context.Context, events.SNSEvent) (string, error) { return "r", c.err })
			res, err := h(invocation("req-2"), docsEvent(t))
			if !reflect.DeepEqual(err, c.err) || res != "r" {
				t.Fatalf("returned %q, %v; want the handler's", res, err)
			}
			o := attrs(onlySpans(t, exp, 2)[1])
			if o["trailbeam.outcome"] != "failed_exception" || o["trailbeam.error_type"] != c.want {
				t.Errorf("outcome %v, error type %v, want %s", o["trailbeam.outcome"], o["trailbeam.error_type"], c.want)
			}
			if _, ok := o["trailbeam.error_message"]; ok {
				t.Error("error text without capture")
			}
		})
	}
}

func TestSNSLambdaPanic(t *testing.T) {
	lambdaEnv(t)
	exp := installTest(t, nil)
	h := WrapSNSHandler(func(context.Context, events.SNSEvent) error { panic(&alertError{"boom"}) })
	func() {
		defer func() {
			if p, ok := recover().(*alertError); !ok || p.msg != "boom" {
				t.Fatalf("panic value %v", p)
			}
		}()
		_ = h(invocation("req-3"), docsEvent(t))
		t.Fatal("no panic")
	}()
	o := attrs(onlySpans(t, exp, 2)[1])
	if o["trailbeam.outcome"] != "failed_exception" || o["trailbeam.error_type"] != "alertError" {
		t.Errorf("outcome %v", o)
	}
}

// The parent is the invocation's X-Ray trace header, which aws-lambda-go puts in the context.
func TestSNSLambdaParent(t *testing.T) {
	lambdaEnv(t)
	exp := installTest(t, nil)
	ctx := context.WithValue(invocation("req-4"), "x-amzn-trace-id", //nolint:staticcheck // aws-lambda-go's key
		"Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1")
	_ = WrapSNSHandler(func(context.Context, events.SNSEvent) error { return nil })(ctx, docsEvent(t))
	for _, s := range onlySpans(t, exp, 2) {
		if s.Parent.TraceID().String() != "5759e988bd862e3fe1be46a994272793" || s.Parent.SpanID().String() != "53995c3f42cd8ad8" {
			t.Errorf("%s parent %v", s.Name, s.Parent)
		}
	}
}

// Records that fail section 21.3's checks get no span; the handler still runs and gets the whole event.
func TestSNSLambdaRecordChecks(t *testing.T) {
	lambdaEnv(t)
	exp := installTest(t, nil)
	good := docsEvent(t).Records[0]
	bad := func(f func(r *events.SNSEventRecord)) events.SNSEventRecord {
		r := good
		f(&r)
		return r
	}
	event := events.SNSEvent{Records: []events.SNSEventRecord{
		bad(func(r *events.SNSEventRecord) { r.EventSource = "aws:sqs" }),
		bad(func(r *events.SNSEventRecord) { r.SNS.Type = "SubscriptionConfirmation" }),
		bad(func(r *events.SNSEventRecord) { r.SNS.MessageID = "x<script>" }),
		bad(func(r *events.SNSEventRecord) { r.SNS.MessageID = strings.Repeat("a", 101) }),
		bad(func(r *events.SNSEventRecord) { r.SNS.TopicArn = "arn:aws:sqs:us-east-1:123456789012:q" }),
		bad(func(r *events.SNSEventRecord) {
			r.SNS.Timestamp = time.Time{}
			r.SNS.MessageAttributes = map[string]interface{}{publishIDAttribute: map[string]interface{}{"Type": "Binary", "Value": "abc"}}
			r.EventSubscriptionArn = "arn:aws:sns:us-east-1:123456789012:other:21be56ed"
		}),
	}}
	var got int
	err := WrapSNSHandler(func(_ context.Context, e events.SNSEvent) error {
		got = len(e.Records)
		return nil
	})(invocation("req-5"), event)
	if err != nil || got != len(event.Records) {
		t.Fatalf("handler got %d records, %v", got, err)
	}
	spans := onlySpans(t, exp, 2) // only the last record passes the checks
	r := attrs(spans[0])
	for _, k := range []string{"trailbeam.sns.timestamp_ms", "trailbeam.sns.publish_id", "trailbeam.sns.subscription_arn"} {
		if _, ok := r[k]; ok {
			t.Errorf("receive has %s: %v", k, r[k])
		}
	}
	if _, ok := attrs(spans[1])["trailbeam.sns.subscription_arn"]; ok {
		t.Error("outcome has the invalid subscription ARN")
	}

	// An event with no aws:sns record runs the handler with no span at all.
	exp2 := installTest(t, nil)
	if err := WrapSNSHandler(func(context.Context, events.SNSEvent) error { return nil })(invocation("req-6"), events.SNSEvent{}); err != nil {
		t.Fatal(err)
	}
	onlySpans(t, exp2, 0)
}

func TestSNSSubscriptionArnVectors(t *testing.T) {
	var sv struct {
		TopicArn string `json:"topic_arn"`
		Cases    []struct {
			Name            string          `json:"name"`
			SubscriptionArn json.RawMessage `json:"subscription_arn"`
			Valid           bool            `json:"valid"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(snsVectors(t)["subscription_arns"], &sv); err != nil {
		t.Fatal(err)
	}
	if len(sv.Cases) < 10 {
		t.Fatalf("only %d cases", len(sv.Cases))
	}
	for _, c := range sv.Cases {
		v, _ := expand(t, c.SubscriptionArn) // not a string: aws-lambda-go would not decode it; "" stands in
		got := snsSubscriptionArn(v, sv.TopicArn)
		if c.Valid && got != v || !c.Valid && got != "" {
			t.Errorf("%s: recorded %q", c.Name, truncate(got))
		}
	}
}

func truncate(s string) string {
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}

// Section 21.3's timestamps, as far as Go reads them: aws-lambda-go parses Sns.Timestamp as RFC 3339 before the
// wrapper sees the event, so an event whose Timestamp is not RFC 3339 does not reach the handler at all. Every
// vector that decodes must give the contract's value, cut (not rounded) to milliseconds, or no value when the
// contract gives none (an offset such as +00:00, QV-954).
func TestSNSTimestampVectors(t *testing.T) {
	var vs [][2]interface{}
	if err := json.Unmarshal(snsVectors(t)["timestamps"], &vs); err != nil {
		t.Fatal(err)
	}
	// Two more offsets that RFC 3339 allows and 21.3 rejects (QV-954).
	vs = append(vs, [2]interface{}{"2026-11-23T20:46:14.978+05:00", nil}, [2]interface{}{"2026-11-23T20:46:14.978-00:00", nil})
	decoded, rejected := 0, 0
	for _, v := range vs {
		raw, _ := json.Marshal(v[0])
		var e events.SNSEntity
		if json.Unmarshal([]byte(`{"Timestamp":`+string(raw)+`}`), &e) != nil {
			continue
		}
		d := snsDeliveries(events.SNSEvent{Records: []events.SNSEventRecord{{EventSource: "aws:sns",
			SNS: events.SNSEntity{Type: "Notification", MessageID: "m", TopicArn: testTopic, Timestamp: e.Timestamp}}}})
		if len(d) != 1 {
			t.Fatalf("%v: no delivery", v[0])
		}
		want, valid := v[1].(float64)
		if !valid {
			rejected++
			if d[0].hasTimestamp {
				t.Errorf("%q: recorded %d, want none", v[0], d[0].timestampMs)
			}
			continue
		}
		decoded++
		if !d[0].hasTimestamp || d[0].timestampMs != int64(want) {
			t.Errorf("%q: %d (%v), want %d", v[0], d[0].timestampMs, d[0].hasTimestamp, int64(want))
		}
	}
	if decoded < 5 || rejected < 5 {
		t.Fatalf("only %d valid and %d rejected timestamps decoded", decoded, rejected)
	}
}
