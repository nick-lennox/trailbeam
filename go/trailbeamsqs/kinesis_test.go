package trailbeamsqs

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/smithy-go/middleware"
	"go.opentelemetry.io/otel/trace"
)

const (
	testStream    = "lambda-stream"
	testStreamArn = "arn:aws:kinesis:us-east-2:123456789012:stream/lambda-stream"
	testSeq       = "49590338271490256608559692538361571095921575989136588898"
)

func kinesisVectors(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	raw, err := os.ReadFile("../../contract/span-contract-kinesis-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var d map[string]json.RawMessage
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// stubKinesis is a canned Kinesis endpoint (awsJson1_1) at the HTTP layer, for a real kinesis.Client.
type stubKinesis struct {
	mu       sync.Mutex
	bodies   []map[string]interface{}
	status   int
	response interface{}
}

func (s *stubKinesis) Do(r *http.Request) (*http.Response, error) {
	raw, _ := io.ReadAll(r.Body)
	var body map[string]interface{}
	_ = json.Unmarshal(raw, &body)
	s.mu.Lock()
	s.bodies = append(s.bodies, body)
	status, out := s.status, s.response
	s.mu.Unlock()
	if status == 0 {
		status = 200
	}
	b, _ := json.Marshal(out)
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/x-amz-json-1.1"}},
		Body: io.NopCloser(bytes.NewReader(b)), ContentLength: int64(len(b)), Request: r}, nil
}

func (s *stubKinesis) client() *kinesis.Client {
	var apiOptions []func(*middleware.Stack) error
	AppendMiddlewares(&apiOptions)
	return kinesis.New(kinesis.Options{
		Region:           "us-east-2",
		BaseEndpoint:     aws.String("http://kinesis.stub"),
		Credentials:      aws.AnonymousCredentials{},
		HTTPClient:       s,
		APIOptions:       apiOptions,
		RetryMaxAttempts: 1,
	})
}

// putCase is one case of the put_record vectors.
type putCase struct {
	Name          string                       `json:"name"`
	Operation     string                       `json:"operation"`
	Error         string                       `json:"error"`
	Capture       json.RawMessage              `json:"capture"`
	Request       map[string]json.RawMessage   `json:"request"`
	Response      json.RawMessage              `json:"response"`
	RecordsRepeat int                          `json:"records_repeat"`
	SpanCount     *int                         `json:"span_count"`
	EverySpan     map[string]json.RawMessage   `json:"every_span"`
	Spans         []map[string]json.RawMessage `json:"spans"`
	AbsentToo     []string                     `json:"absent_too"`
}

func vectorData(t *testing.T, entry map[string]json.RawMessage) []byte {
	t.Helper()
	var s string
	if raw, ok := entry["data_b64"]; ok {
		_ = json.Unmarshal(raw, &s)
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if raw, ok := entry["Data"]; ok {
		_ = json.Unmarshal(raw, &s)
		return []byte(s)
	}
	return nil
}

func vectorString(m map[string]json.RawMessage, key string) *string {
	raw, ok := m[key]
	if !ok {
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return nil
	}
	return &s
}

// checkAttr compares an exported attribute with a vector's value; a null want means not exported.
func checkAttr(t *testing.T, span map[string]interface{}, key string, want json.RawMessage) {
	t.Helper()
	got, has := span[key]
	if string(want) == "null" {
		if has {
			t.Errorf("%s = %v, want it absent", key, got)
		}
		return
	}
	var w interface{}
	dec := json.NewDecoder(bytes.NewReader(want))
	dec.UseNumber()
	if err := dec.Decode(&w); err != nil {
		t.Fatal(err)
	}
	if n, ok := w.(json.Number); ok {
		i, err := n.Int64()
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		w = i
	}
	if !has || got != w {
		t.Errorf("%s = %v (%T), want %v (%T)", key, got, got, w, w)
	}
}

// The capture cases are played with capture off, the only mode of this module: their body attributes are left
// out and trailbeam.body.capture_status must be off; everything else must hold as written.
func isBodyAttr(key string) bool { return strings.HasPrefix(key, "trailbeam.body") }

func TestKinesisPutRecordVectors(t *testing.T) {
	var v struct {
		Present []string  `json:"present"`
		Absent  []string  `json:"absent"`
		Cases   []putCase `json:"cases"`
	}
	if err := json.Unmarshal(kinesisVectors(t)["put_record"], &v); err != nil {
		t.Fatal(err)
	}
	for _, c := range v.Cases {
		t.Run(c.Name, func(t *testing.T) {
			exp := installTest(t, nil)
			stub := &stubKinesis{}
			if c.Error != "" {
				stub.status, stub.response = 400, map[string]interface{}{"__type": c.Error, "message": "stub error"}
			} else {
				var resp interface{}
				_ = json.Unmarshal(c.Response, &resp)
				stub.response = resp
			}
			client := stub.client()
			name, arn := vectorString(c.Request, "StreamName"), vectorString(c.Request, "StreamARN")
			var err error
			switch c.Operation {
			case "PutRecord":
				_, err = client.PutRecord(context.Background(), &kinesis.PutRecordInput{StreamName: name, StreamARN: arn,
					Data: vectorData(t, c.Request), PartitionKey: vectorString(c.Request, "PartitionKey")})
			case "PutRecords":
				var entries []map[string]json.RawMessage
				_ = json.Unmarshal(c.Request["Records"], &entries)
				var records []kinesistypes.PutRecordsRequestEntry
				for _, e := range entries {
					records = append(records, kinesistypes.PutRecordsRequestEntry{Data: vectorData(t, e),
						PartitionKey: vectorString(e, "PartitionKey")})
				}
				for n := len(records); n < c.RecordsRepeat; n++ {
					records = append(records, records[0])
				}
				_, err = client.PutRecords(context.Background(), &kinesis.PutRecordsInput{StreamName: name,
					StreamARN: arn, Records: records})
			default:
				t.Fatalf("operation %s", c.Operation)
			}
			if (c.Error != "") != (err != nil) {
				t.Fatalf("error %v", err)
			}
			spans := spansNamed(exp, spanPutRecord)
			want := len(c.Spans)
			if c.SpanCount != nil {
				want = *c.SpanCount
			}
			if len(spans) != want || len(exp.GetSpans()) != want {
				t.Fatalf("%d spans, want %d", len(exp.GetSpans()), want)
			}
			// The partition key is never exported (K6).
			for i, s := range spans {
				a := attrs(s)
				for _, k := range v.Present {
					if _, ok := a[k]; !ok {
						t.Errorf("span %d lacks %s", i, k)
					}
				}
				for _, k := range append(v.Absent, c.AbsentToo...) {
					if _, ok := a[k]; ok {
						t.Errorf("span %d has %s", i, k)
					}
				}
				if a["trailbeam.schema_version"] != int64(4) || a["trailbeam.kind"] != kindPutRecord ||
					a["messaging.system.name"] != "aws.kinesis" || a["trailbeam.source"] != "client" {
					t.Errorf("span %d: %v", i, a)
				}
				for k, w := range c.EverySpan {
					if !isBodyAttr(k) {
						checkAttr(t, a, k, w)
					}
				}
				if i < len(c.Spans) {
					for k, w := range c.Spans[i] {
						if !isBodyAttr(k) {
							checkAttr(t, a, k, w)
						}
					}
				}
				if _, sized := a["messaging.message.body.size"]; sized && a["trailbeam.body.capture_status"] != "off" {
					t.Errorf("span %d: capture_status %v", i, a["trailbeam.body.capture_status"])
				}
				for k := range a {
					if strings.Contains(k, "partition") {
						t.Errorf("span %d has %s", i, k)
					}
				}
			}
		})
	}
}

// K3: a PutRecords call of more than 500 entries that Kinesis answered gets 500 spans, each with the number left
// out; the request itself goes out whole.
func TestKinesisPutRecordsSpanCap(t *testing.T) {
	exp := installTest(t, nil)
	var results []interface{}
	for i := 0; i < 501; i++ {
		results = append(results, map[string]interface{}{"ShardId": "shardId-000000000000", "SequenceNumber": "1"})
	}
	stub := &stubKinesis{response: map[string]interface{}{"FailedRecordCount": 0, "Records": results}}
	records := make([]kinesistypes.PutRecordsRequestEntry, 502)
	for i := range records {
		records[i] = kinesistypes.PutRecordsRequestEntry{Data: []byte("x"), PartitionKey: aws.String("k")}
	}
	if _, err := stub.client().PutRecords(context.Background(), &kinesis.PutRecordsInput{
		StreamName: aws.String(testStream), Records: records}); err != nil {
		t.Fatal(err)
	}
	spans := spansNamed(exp, spanPutRecord)
	if len(spans) != 500 {
		t.Fatalf("%d spans", len(spans))
	}
	for i, s := range spans {
		a := attrs(s)
		if a["trailbeam.kinesis.entries_dropped"] != int64(2) || a["trailbeam.kinesis.entry_index"] != int64(i) ||
			a["trailbeam.result"] != "ok" {
			t.Fatalf("span %d: %v", i, a)
		}
	}
	if sent, _ := stub.bodies[0]["Records"].([]interface{}); len(sent) != 502 {
		t.Errorf("the request had %d records", len(sent))
	}
}

// Each span is the interval of the call, a child of the span in the call's context, with the call's ticks.
func TestKinesisPutRecordTimesAndParent(t *testing.T) {
	exp := installTest(t, nil)
	stub := &stubKinesis{response: map[string]interface{}{"FailedRecordCount": 1, "Records": []interface{}{
		map[string]interface{}{"ShardId": "shardId-000000000000", "SequenceNumber": testSeq},
		map[string]interface{}{"ErrorCode": "InternalFailure", "ErrorMessage": "x"},
	}}}
	parent := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2},
		TraceFlags: trace.FlagsSampled})
	ctx := trace.ContextWithSpanContext(context.Background(), parent)
	in := &kinesis.PutRecordsInput{StreamARN: aws.String(testStreamArn), Records: []kinesistypes.PutRecordsRequestEntry{
		{Data: []byte("a"), PartitionKey: aws.String("1")}, {Data: []byte("bb"), PartitionKey: aws.String("2")}}}
	if _, err := stub.client().PutRecords(ctx, in); err != nil {
		t.Fatal(err)
	}
	spans := onlySpans(t, exp, 2)
	a, b := attrs(spans[0]), attrs(spans[1])
	if !spans[0].StartTime.Equal(spans[1].StartTime) || !spans[0].EndTime.Equal(spans[1].EndTime) ||
		!spans[0].EndTime.After(spans[0].StartTime) {
		t.Errorf("times %v-%v, %v-%v", spans[0].StartTime, spans[0].EndTime, spans[1].StartTime, spans[1].EndTime)
	}
	if a["trailbeam.order.issued"] != b["trailbeam.order.issued"] ||
		a["trailbeam.order.issued"].(int64) >= a["trailbeam.order.returned"].(int64) {
		t.Errorf("ticks %v, %v", a, b)
	}
	for _, s := range spans {
		if s.Parent.SpanID() != parent.SpanID() || s.SpanContext.TraceID() != parent.TraceID() {
			t.Errorf("parent %v", s.Parent)
		}
	}
	if a["messaging.destination.name"] != testStream || a["trailbeam.kinesis.stream_arn"] != testStreamArn ||
		b["trailbeam.error_code"] != "InternalFailure" || b["trailbeam.kinesis.shard_id"] != nil {
		t.Errorf("attributes %v, %v", a, b)
	}
	if len(in.Records) != 2 || in.Records[0].PartitionKey == nil {
		t.Error("the input was changed")
	}
}

// Other Kinesis calls, and a put to no valid stream, make no span and pass through.
func TestKinesisOtherOperationsAreLeftAlone(t *testing.T) {
	exp := installTest(t, nil)
	stub := &stubKinesis{response: map[string]interface{}{"StreamDescriptionSummary": map[string]interface{}{}}}
	_, _ = stub.client().DescribeStreamSummary(context.Background(),
		&kinesis.DescribeStreamSummaryInput{StreamName: aws.String(testStream)})
	stub.response = map[string]interface{}{"ShardId": "shardId-000000000000", "SequenceNumber": "1"}
	if _, err := stub.client().PutRecord(context.Background(), &kinesis.PutRecordInput{
		StreamName: aws.String("not a stream name"), Data: []byte("x"), PartitionKey: aws.String("k")}); err != nil {
		t.Fatal(err)
	}
	if n := len(exp.GetSpans()); n != 0 || len(stub.bodies) != 2 {
		t.Fatalf("%d spans, %d requests", n, len(stub.bodies))
	}
}

// -- the Lambda wrapper (K4, K5) ---------------------------------------------------------------------

func TestKinesisOutcomeVectors(t *testing.T) {
	var cases []struct {
		Name   string               `json:"name"`
		Batch  []string             `json:"batch"`
		Result json.RawMessage      `json:"result"`
		Thrown bool                 `json:"thrown"`
		Report *bool                `json:"report_batch_item_failures"`
		Want   map[string][2]string `json:"want"`
	}
	if err := json.Unmarshal(kinesisVectors(t)["outcomes"], &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			var result interface{}
			if len(c.Result) > 0 {
				_ = json.Unmarshal(c.Result, &result)
			}
			got := decideKinesisOutcomes(c.Batch, result, c.Report == nil || *c.Report, c.Thrown)
			if len(got) != len(c.Want) {
				t.Errorf("%d outcomes, want %d", len(got), len(c.Want))
			}
			for seq, w := range c.Want {
				if g := got[seq]; g.outcome != w[0] || g.retry != w[1] {
					t.Errorf("%s: %v, want %v", seq, g, w)
				}
			}
		})
	}
}

// The handler's typed response is read from its JSON: an events.KinesisEventResponse, a pointer to one, nil.
func TestKinesisFailureIdentifiersOfTypedResponses(t *testing.T) {
	batch := []string{"9", "10", "11"}
	for _, c := range []struct {
		name   string
		result interface{}
		want   [3]string
	}{
		{"value", events.KinesisEventResponse{BatchItemFailures: []events.KinesisBatchItemFailure{{ItemIdentifier: "10"}}},
			[3]string{retryNone, retryFrom, retryAfter}},
		{"pointer", &events.KinesisEventResponse{BatchItemFailures: []events.KinesisBatchItemFailure{{ItemIdentifier: "11"}}},
			[3]string{retryNone, retryNone, retryFrom}},
		{"nil pointer", (*events.KinesisEventResponse)(nil), [3]string{retryNone, retryNone, retryNone}},
		{"zero value", events.KinesisEventResponse{}, [3]string{retryNone, retryNone, retryNone}},
		{"a string", "done", [3]string{retryNone, retryNone, retryNone}},
		{"empty identifier", events.KinesisEventResponse{BatchItemFailures: []events.KinesisBatchItemFailure{{}}},
			[3]string{retryFrom, retryAfter, retryAfter}},
		{"list not a list", map[string]interface{}{"batchItemFailures": "10"}, [3]string{retryFrom, retryAfter, retryAfter}},
	} {
		got := decideKinesisOutcomes(batch, c.result, true, false)
		for i, s := range batch {
			if got[s].retry != c.want[i] {
				t.Errorf("%s: %s %v, want retry %s", c.name, s, got[s], c.want[i])
			}
		}
	}
}

// kinesisDocsEvent is AWS's sample Kinesis event (two records of one shard, the fixture the Python tests use).
func kinesisDocsEvent(t *testing.T) events.KinesisEvent {
	t.Helper()
	raw, err := os.ReadFile("../../python/tests/fixtures/aws_docs_kinesis_event.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct{ Event events.KinesisEvent }
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Event.Records) != 2 {
		t.Fatalf("%d records", len(f.Event.Records))
	}
	return f.Event
}

func TestKinesisLambdaRecordVectors(t *testing.T) {
	lambdaEnv(t)
	var cases []struct {
		Name   string                     `json:"name"`
		Record json.RawMessage            `json:"record"`
		Want   map[string]json.RawMessage `json:"want"`
	}
	if err := json.Unmarshal(kinesisVectors(t)["lambda_records"], &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			var r events.KinesisEventRecord
			if err := json.Unmarshal(c.Record, &r); err != nil {
				// aws-lambda-go parses approximateArrivalTimestamp as a float64: an event with a number beyond
				// float64 fails to decode before any handler or wrapper runs, so there is nothing to record.
				if c.Name != "arrival_time_too_large_for_a_float_is_dropped" {
					t.Fatal(err)
				}
				return
			}
			exp := installTest(t, nil)
			h := WrapKinesisHandler(func(context.Context, events.KinesisEvent) error { return nil })
			if err := h(invocation("req-v"), events.KinesisEvent{Records: []events.KinesisEventRecord{r}}); err != nil {
				t.Fatal(err)
			}
			if c.Want == nil {
				onlySpans(t, exp, 0)
				return
			}
			spans := onlySpans(t, exp, 2)
			a := attrs(spans[0])
			for k, w := range c.Want {
				checkAttr(t, a, k, w)
			}
		})
	}
}

func TestKinesisLambdaReportedFailure(t *testing.T) {
	lambdaEnv(t)
	exp := installTest(t, nil)
	event := kinesisDocsEvent(t)
	second := event.Records[1].Kinesis.SequenceNumber
	var spansBefore int
	h := WrapKinesisHandlerWithResult(func(ctx context.Context, e events.KinesisEvent) (events.KinesisEventResponse, error) {
		spansBefore = len(exp.GetSpans())
		return events.KinesisEventResponse{BatchItemFailures: []events.KinesisBatchItemFailure{{ItemIdentifier: second}}}, nil
	})
	out, err := h(invocation("req-k"), event)
	if err != nil || len(out.BatchItemFailures) != 1 || out.BatchItemFailures[0].ItemIdentifier != second {
		t.Fatalf("returned %v, %v", out, err)
	}
	if spansBefore != 2 {
		t.Fatalf("%d spans exported before the handler ran", spansBefore)
	}
	spans := onlySpans(t, exp, 4)
	for i, s := range spans {
		a := attrs(s)
		rec := event.Records[i%2]
		common := map[string]interface{}{
			"trailbeam.schema_version":          int64(4),
			"trailbeam.source":                  "lambda",
			"messaging.system.name":             "aws.kinesis",
			"messaging.operation.name":          "LambdaEvent",
			"messaging.destination.name":        testStream,
			"messaging.message.id":              rec.EventID,
			"trailbeam.kinesis.stream_arn":      testStreamArn,
			"trailbeam.kinesis.shard_id":        "shardId-000000000006",
			"trailbeam.kinesis.sequence_number": rec.Kinesis.SequenceNumber,
			"faas.name":                         "alerts-fn",
			"faas.invocation_id":                "req-k",
			"messaging.client.id":               "2026/12/05/[$LATEST]0123456789abcdef0123456789abcdef",
			"trailbeam.batch.size":              int64(2),
			"trailbeam.batch.index":             int64(i % 2),
		}
		for k, v := range common {
			if a[k] != v {
				t.Errorf("span %d %s = %v, want %v", i, k, a[k], v)
			}
		}
		for _, k := range []string{"aws.sqs.queue.url", "trailbeam.receive_count", "trailbeam.receipt_handle.hmac",
			"trailbeam.kinesis.partition_key", "trailbeam.error_type", "trailbeam.body"} {
			if _, ok := a[k]; ok {
				t.Errorf("span %d has %s", i, k)
			}
		}
	}
	r0, r1, o0, o1 := attrs(spans[0]), attrs(spans[1]), attrs(spans[2]), attrs(spans[3])
	if spans[0].Name != spanReceive || spans[2].Name != spanOutcome || r0["trailbeam.kind"] != "kinesis.receive" ||
		o0["trailbeam.kind"] != "kinesis.outcome" || r0["messaging.operation.type"] != "receive" ||
		o0["messaging.operation.type"] != "process" {
		t.Errorf("kinds %v, %v", r0, o0)
	}
	if r0["trailbeam.kinesis.arrival_timestamp_ms"] != int64(1545084650987) || r0["messaging.message.body.size"] != int64(22) ||
		r0["trailbeam.body.capture_status"] != "off" || r0["trailbeam.start_observed"] != false {
		t.Errorf("receive %v", r0)
	}
	if _, ok := r0["trailbeam.order.issued"]; ok {
		t.Error("the receive has an issued tick")
	}
	for _, k := range []string{"trailbeam.kinesis.arrival_timestamp_ms", "messaging.message.body.size",
		"trailbeam.body.capture_status", "trailbeam.start_observed"} {
		if _, ok := o0[k]; ok {
			t.Errorf("outcome has %s", k)
		}
	}
	if o0["trailbeam.outcome"] != "success" || o0["trailbeam.kinesis.retry"] != "none" ||
		o1["trailbeam.outcome"] != "failed_reported" || o1["trailbeam.kinesis.retry"] != "from_this_record" {
		t.Errorf("outcomes %v, %v", o0, o1)
	}
	if o0["trailbeam.order.issued"] != o0["trailbeam.order.returned"] ||
		o0["trailbeam.order.issued"].(int64) <= r1["trailbeam.order.returned"].(int64) {
		t.Errorf("ticks %v, %v", r1, o0)
	}
	if !spans[0].StartTime.Equal(spans[0].EndTime) || spans[2].StartTime.Before(spans[0].EndTime) {
		t.Errorf("times %v %v", spans[0].StartTime, spans[2].StartTime)
	}
}

func TestKinesisLambdaReportingOff(t *testing.T) {
	lambdaEnv(t)
	t.Setenv("TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES", "false")
	exp := installTest(t, nil)
	event := kinesisDocsEvent(t)
	h := WrapKinesisHandlerWithResult(func(ctx context.Context, e events.KinesisEvent) (*events.KinesisEventResponse, error) {
		return &events.KinesisEventResponse{BatchItemFailures: []events.KinesisBatchItemFailure{{ItemIdentifier: "x"}}}, nil
	})
	if _, err := h(invocation("req-o"), event); err != nil {
		t.Fatal(err)
	}
	for _, s := range spansNamed(exp, spanOutcome) {
		if a := attrs(s); a["trailbeam.outcome"] != "success" || a["trailbeam.kinesis.retry"] != "none" {
			t.Errorf("outcome %v", a)
		}
	}
}

func TestKinesisLambdaHandlerErrorAndPanic(t *testing.T) {
	lambdaEnv(t)
	for _, c := range []struct {
		name     string
		run      func() error
		wantType string
	}{
		{"error", func() error { return &alertError{"stream down"} }, "alertError"},
		{"errors.New", func() error { return errors.New("x") }, "errorString"},
	} {
		t.Run(c.name, func(t *testing.T) {
			exp := installTest(t, nil)
			h := WrapKinesisHandler(func(context.Context, events.KinesisEvent) error { return c.run() })
			if err := h(invocation("req-e"), kinesisDocsEvent(t)); err == nil {
				t.Fatal("the error was swallowed")
			}
			outs := spansNamed(exp, spanOutcome)
			if len(outs) != 2 {
				t.Fatalf("%d outcomes", len(outs))
			}
			a, b := attrs(outs[0]), attrs(outs[1])
			if a["trailbeam.outcome"] != "failed_exception" || a["trailbeam.kinesis.retry"] != "from_this_record" ||
				b["trailbeam.kinesis.retry"] != "after_earlier_failure" || a["trailbeam.error_type"] != c.wantType ||
				b["trailbeam.error_type"] != c.wantType {
				t.Errorf("outcomes %v, %v", a, b)
			}
		})
	}
	t.Run("panic", func(t *testing.T) {
		exp := installTest(t, nil)
		h := WrapKinesisHandler(func(context.Context, events.KinesisEvent) error { panic(&alertError{"boom"}) })
		func() {
			defer func() {
				if p := recover(); p == nil {
					t.Error("the panic was swallowed")
				}
			}()
			_ = h(invocation("req-p"), kinesisDocsEvent(t))
		}()
		outs := spansNamed(exp, spanOutcome)
		if len(outs) != 2 || attrs(outs[0])["trailbeam.outcome"] != "failed_exception" ||
			attrs(outs[0])["trailbeam.error_type"] != "alertError" {
			t.Fatalf("outcomes %d", len(outs))
		}
	})
}

// A record that fails K4's checks gets no span, but its sequence number still counts for batchItemFailures.
func TestKinesisLambdaSkipsBadRecords(t *testing.T) {
	lambdaEnv(t)
	exp := installTest(t, nil)
	event := kinesisDocsEvent(t)
	event.Records[0].EventSourceArn = "arn:aws:sqs:us-east-2:123456789012:queue"
	second := event.Records[1].Kinesis.SequenceNumber
	first := event.Records[0].Kinesis.SequenceNumber
	h := WrapKinesisHandlerWithResult(func(ctx context.Context, e events.KinesisEvent) (events.KinesisEventResponse, error) {
		return events.KinesisEventResponse{BatchItemFailures: []events.KinesisBatchItemFailure{{ItemIdentifier: first}}}, nil
	})
	if _, err := h(invocation("req-s"), event); err != nil {
		t.Fatal(err)
	}
	spans := onlySpans(t, exp, 2)
	a := attrs(spans[1])
	if a["trailbeam.kinesis.sequence_number"] != second || a["trailbeam.outcome"] != "success" ||
		a["trailbeam.kinesis.retry"] != "after_earlier_failure" || attrs(spans[0])["trailbeam.batch.size"] != int64(1) {
		t.Errorf("outcome %v", a)
	}
}
