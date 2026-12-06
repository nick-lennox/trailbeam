package trailbeamsqs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/smithy-go/middleware"
)

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func snsVectors(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	var d map[string]json.RawMessage
	if err := json.Unmarshal(vectors(t)["sns"], &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// expand reads a vector string, written either as a string or as {"repeat": c, "times": n} (with an optional
// "prefix").
func expand(t *testing.T, raw json.RawMessage) (string, bool) {
	t.Helper()
	if len(raw) == 0 || string(raw) == "null" {
		return "", false
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, true
	}
	var r struct {
		Prefix string `json:"prefix"`
		Repeat string `json:"repeat"`
		Times  int    `json:"times"`
	}
	if err := json.Unmarshal(raw, &r); err != nil || r.Repeat == "" {
		return "", false // not a string: 42
	}
	return r.Prefix + strings.Repeat(r.Repeat, r.Times), true
}

type vectorEntry struct {
	ID                string                     `json:"Id"`
	Message           json.RawMessage            `json:"Message"`
	Subject           *string                    `json:"Subject"`
	MessageStructure  *string                    `json:"MessageStructure"`
	MessageGroupID    *string                    `json:"MessageGroupId"`
	MessageAttributes map[string]json.RawMessage `json:"MessageAttributes"`
}

func (v vectorEntry) attributes(t *testing.T) map[string]snstypes.MessageAttributeValue {
	if v.MessageAttributes == nil {
		return nil
	}
	out := map[string]snstypes.MessageAttributeValue{}
	for name, raw := range v.MessageAttributes {
		var a struct {
			DataType    string          `json:"DataType"`
			StringValue json.RawMessage `json:"StringValue"`
		}
		if err := json.Unmarshal(raw, &a); err != nil {
			t.Fatal(err)
		}
		mv := snstypes.MessageAttributeValue{DataType: aws.String(a.DataType)}
		if s, ok := expand(t, a.StringValue); ok {
			mv.StringValue = aws.String(s)
		}
		out[name] = mv
	}
	return out
}

func (v vectorEntry) message(t *testing.T) *string {
	if s, ok := expand(t, v.Message); ok {
		return aws.String(s)
	}
	return nil
}

func TestSNSInjectVectors(t *testing.T) {
	var cases []struct {
		Name    string        `json:"name"`
		Inject  bool          `json:"inject"`
		Entries []vectorEntry `json:"entries"`
		Results []string      `json:"results"`
	}
	if err := json.Unmarshal(snsVectors(t)["inject"], &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) < 10 {
		t.Fatalf("only %d inject cases", len(cases))
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			// The Publish (one entry) or PublishBatch input the vector describes, and a deep copy to compare.
			var params, before interface{}
			if len(c.Entries) == 1 && c.Entries[0].ID == "" {
				e := c.Entries[0]
				mk := func() *sns.PublishInput {
					return &sns.PublishInput{TopicArn: aws.String("arn:aws:sns:us-east-1:123456789012:t"), Message: e.message(t),
						Subject: e.Subject, MessageStructure: e.MessageStructure, MessageAttributes: e.attributes(t)}
				}
				params, before = mk(), mk()
			} else {
				mk := func() *sns.PublishBatchInput {
					in := &sns.PublishBatchInput{TopicArn: aws.String("arn:aws:sns:us-east-1:123456789012:t")}
					for _, e := range c.Entries {
						in.PublishBatchRequestEntries = append(in.PublishBatchRequestEntries, snstypes.PublishBatchRequestEntry{
							Id: aws.String(e.ID), Message: e.message(t), Subject: e.Subject, MessageStructure: e.MessageStructure,
							MessageAttributes: e.attributes(t)})
					}
					return in
				}
				params, before = mk(), mk()
			}
			sent, plan := injectPublishIDs(c.Inject, params)
			if !reflect.DeepEqual(params, before) {
				t.Fatal("the caller's input changed")
			}
			var sentAttrs []map[string]snstypes.MessageAttributeValue
			switch p := sent.(type) {
			case *sns.PublishInput:
				sentAttrs = append(sentAttrs, p.MessageAttributes)
			case *sns.PublishBatchInput:
				for _, e := range p.PublishBatchRequestEntries {
					sentAttrs = append(sentAttrs, e.MessageAttributes)
				}
			}
			if len(plan) != len(c.Results) || len(sentAttrs) != len(c.Results) {
				t.Fatalf("%d decisions, %d entries sent, want %d", len(plan), len(sentAttrs), len(c.Results))
			}
			for i, want := range c.Results {
				got := sentAttrs[i][publishIDAttribute]
				if want == "injected" {
					if !uuidV4.MatchString(plan[i].id) || plan[i].skipped != "" {
						t.Errorf("entry %d: %+v, want a UUID v4", i, plan[i])
					}
					if aws.ToString(got.DataType) != "String" || aws.ToString(got.StringValue) != plan[i].id {
						t.Errorf("entry %d: sent %v, want the span's ID %s", i, got, plan[i].id)
					}
					continue
				}
				if plan[i].skipped != want || plan[i].id != "" {
					t.Errorf("entry %d: %+v, want skipped %s", i, plan[i], want)
				}
				// Not injected: the entry is sent as the caller wrote it (a carried-over ID stays as it was).
				if !reflect.DeepEqual(sentAttrs[i], c.Entries[i].attributes(t)) {
					t.Errorf("entry %d: attributes changed though nothing was added", i)
				}
			}
		})
	}
}

// stubSNS is a canned SNS endpoint (the query protocol: a form request, an XML response), so a real sns.Client
// runs its whole middleware stack.
type stubSNS struct {
	mu    sync.Mutex
	forms []url.Values
	reply func(form url.Values) (int, string)
}

func (s *stubSNS) Do(r *http.Request) (*http.Response, error) {
	raw, _ := io.ReadAll(r.Body)
	form, _ := url.ParseQuery(string(raw))
	s.mu.Lock()
	s.forms = append(s.forms, form)
	s.mu.Unlock()
	status, body := s.reply(form)
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"text/xml"}},
		Body: io.NopCloser(bytes.NewReader([]byte(body))), ContentLength: int64(len(body)), Request: r}, nil
}

func (s *stubSNS) client(extra ...func(*middleware.Stack) error) *sns.Client {
	var apiOptions []func(*middleware.Stack) error
	AppendMiddlewares(&apiOptions)
	apiOptions = append(apiOptions, extra...)
	return sns.New(sns.Options{Region: "us-east-2", BaseEndpoint: aws.String("http://sns.stub"),
		Credentials: aws.AnonymousCredentials{}, HTTPClient: s, APIOptions: apiOptions, RetryMaxAttempts: 1})
}

func xmlResult(op string, inner string) (int, string) {
	return 200, fmt.Sprintf(`<%sResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/"><%sResult>%s</%sResult>`+
		`<ResponseMetadata><RequestId>r</RequestId></ResponseMetadata></%sResponse>`, op, op, inner, op, op)
}

func xmlError(code string) (int, string) {
	return 404, fmt.Sprintf(`<ErrorResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/"><Error><Type>Sender</Type>`+
		`<Code>%s</Code><Message>stub</Message></Error><RequestId>r</RequestId></ErrorResponse>`, code)
}

func tag(name, v string) string {
	if v == "" {
		return ""
	}
	return "<" + name + ">" + v + "</" + name + ">"
}

func TestSNSPublishVectors(t *testing.T) {
	var pv struct {
		Present []string `json:"present"`
		Absent  []string `json:"absent"`
		Cases   []struct {
			Name      string `json:"name"`
			Operation string `json:"operation"`
			Request   struct {
				vectorEntry
				TopicArn  *string       `json:"TopicArn"`
				TargetArn *string       `json:"TargetArn"`
				Phone     *string       `json:"PhoneNumber"`
				Entries   []vectorEntry `json:"PublishBatchRequestEntries"`
			} `json:"request"`
			Response map[string]json.RawMessage `json:"response"`
			Spans    []map[string]interface{}   `json:"spans"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(snsVectors(t)["publish"], &pv); err != nil {
		t.Fatal(err)
	}
	if len(pv.Cases) < 6 {
		t.Fatalf("only %d publish cases", len(pv.Cases))
	}
	for _, c := range pv.Cases {
		t.Run(c.Name, func(t *testing.T) {
			exp := installTest(t, map[string]string{"TRAILBEAM_SNS_INJECT": "off"})
			stub := &stubSNS{reply: func(url.Values) (int, string) {
				if e, ok := c.Response["Error"]; ok {
					var er struct{ Code string }
					_ = json.Unmarshal(e, &er)
					return xmlError(er.Code)
				}
				str := func(k string) string {
					var s string
					_ = json.Unmarshal(c.Response[k], &s)
					return s
				}
				if c.Operation == "Publish" {
					return xmlResult("Publish", tag("MessageId", str("MessageId"))+tag("SequenceNumber", str("SequenceNumber")))
				}
				var ok []struct{ Id, MessageId, SequenceNumber string }
				var failed []struct {
					Id, Code    string
					SenderFault bool
				}
				_ = json.Unmarshal(c.Response["Successful"], &ok)
				_ = json.Unmarshal(c.Response["Failed"], &failed)
				inner := "<Successful>"
				for _, s := range ok {
					inner += "<member>" + tag("Id", s.Id) + tag("MessageId", s.MessageId) + tag("SequenceNumber", s.SequenceNumber) + "</member>"
				}
				inner += "</Successful><Failed>"
				for _, f := range failed {
					inner += fmt.Sprintf("<member><Id>%s</Id><Code>%s</Code><SenderFault>%v</SenderFault></member>", f.Id, f.Code, f.SenderFault)
				}
				return xmlResult("PublishBatch", inner+"</Failed>")
			}}
			client := stub.client()
			rq := c.Request
			if c.Operation == "Publish" {
				_, _ = client.Publish(context.Background(), &sns.PublishInput{TopicArn: rq.TopicArn, TargetArn: rq.TargetArn,
					PhoneNumber: rq.Phone, Message: rq.message(t), Subject: rq.Subject, MessageStructure: rq.MessageStructure,
					MessageGroupId: rq.MessageGroupID, MessageAttributes: rq.attributes(t)})
			} else {
				in := &sns.PublishBatchInput{TopicArn: rq.TopicArn}
				for _, e := range rq.Entries {
					in.PublishBatchRequestEntries = append(in.PublishBatchRequestEntries, snstypes.PublishBatchRequestEntry{
						Id: aws.String(e.ID), Message: e.message(t), Subject: e.Subject, MessageStructure: e.MessageStructure,
						MessageGroupId: e.MessageGroupID, MessageAttributes: e.attributes(t)})
				}
				_, _ = client.PublishBatch(context.Background(), in)
			}
			if len(stub.forms) != 1 {
				t.Fatalf("%d requests", len(stub.forms))
			}
			spans := spansNamed(exp, spanPublish)
			if len(exp.GetSpans()) != len(c.Spans) || len(spans) != len(c.Spans) {
				t.Fatalf("%d spans (%d publish), want %d", len(exp.GetSpans()), len(spans), len(c.Spans))
			}
			for i, want := range c.Spans {
				got := attrs(spans[i])
				for k, w := range want {
					if f, ok := w.(float64); ok {
						w = int64(f)
					}
					if got[k] != w {
						t.Errorf("span %d: %s = %v (%T), want %v", i, k, got[k], got[k], w)
					}
				}
				for _, k := range pv.Present {
					if _, ok := got[k]; !ok {
						t.Errorf("span %d: no %s", i, k)
					}
				}
				for _, k := range pv.Absent {
					if _, ok := got[k]; ok {
						t.Errorf("span %d: has %s", i, k)
					}
				}
			}
		})
	}
}

// With injection on (the default), the request carries the ID the span records, and the caller's input is
// unchanged.
func TestSNSPublishInjectsTheID(t *testing.T) {
	exp := installTest(t, nil)
	stub := &stubSNS{reply: func(form url.Values) (int, string) {
		if form.Get("Action") == "Publish" {
			return xmlResult("Publish", "<MessageId>m-1</MessageId>")
		}
		return xmlResult("PublishBatch", "<Successful><member><Id>a</Id><MessageId>m-a</MessageId></member>"+
			"<member><Id>b</Id><MessageId>m-b</MessageId></member></Successful><Failed></Failed>")
	}}
	client := stub.client()
	attrsIn := map[string]snstypes.MessageAttributeValue{"k": {DataType: aws.String("String"), StringValue: aws.String("v")}}
	in := &sns.PublishInput{TopicArn: aws.String("arn:aws:sns:us-east-2:111122223333:orders-topic"), Message: aws.String("hi"),
		MessageAttributes: attrsIn}
	if _, err := client.Publish(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if len(in.MessageAttributes) != 1 || len(attrsIn) != 1 {
		t.Fatal("the caller's attributes changed")
	}
	sentID := func(form url.Values, prefix string) string {
		for i := 1; i <= 11; i++ {
			p := fmt.Sprintf("%sMessageAttributes.entry.%d.", prefix, i)
			if form.Get(p+"Name") == publishIDAttribute && form.Get(p+"Value.DataType") == "String" {
				return form.Get(p + "Value.StringValue")
			}
		}
		return ""
	}
	id := sentID(stub.forms[0], "")
	if !uuidV4.MatchString(id) || stub.forms[0].Get("MessageAttributes.entry.1.Name") == "" {
		t.Fatalf("sent publish ID %q, form %v", id, stub.forms[0])
	}
	span := spansNamed(exp, spanPublish)
	if len(span) != 1 || attrs(span[0])[attrPublishID] != id {
		t.Fatalf("span %v, want publish ID %s", span, id)
	}
	if _, ok := attrs(span[0])[attrPublishIDSkipped]; ok {
		t.Error("both the ID and a skip reason")
	}

	batch := &sns.PublishBatchInput{TopicArn: in.TopicArn, PublishBatchRequestEntries: []snstypes.PublishBatchRequestEntry{
		{Id: aws.String("a"), Message: aws.String("1")}, {Id: aws.String("b"), Message: aws.String("2"), MessageStructure: aws.String("json")}}}
	if _, err := client.PublishBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if batch.PublishBatchRequestEntries[0].MessageAttributes != nil {
		t.Fatal("the caller's entry changed")
	}
	idA := sentID(stub.forms[1], "PublishBatchRequestEntries.member.1.")
	if !uuidV4.MatchString(idA) || sentID(stub.forms[1], "PublishBatchRequestEntries.member.2.") != "" {
		t.Fatalf("sent %v", stub.forms[1])
	}
	spans := spansNamed(exp, spanPublish)[1:]
	if len(spans) != 2 || attrs(spans[0])[attrPublishID] != idA || attrs(spans[1])[attrPublishIDSkipped] != skipJSONStructure {
		for _, s := range spans {
			t.Log(describe(s))
		}
		t.Fatal("batch spans")
	}
	if a := attrs(spans[1]); a["trailbeam.batch_entry_id"] != "b" || a["messaging.message.id"] != "m-b" {
		t.Errorf("second batch span %v", a)
	}
}

// A publish's span shares the call's interval, parent and call-order ticks, like an SQS span (sections 2, 2a).
func TestSNSPublishTimesAndParent(t *testing.T) {
	exp := installTest(t, nil)
	stub := &stubSNS{reply: func(url.Values) (int, string) { return xmlResult("Publish", "<MessageId>m-1</MessageId>") }}
	client := stub.client(func(s *middleware.Stack) error {
		return s.Build.Add(middleware.BuildMiddlewareFunc("tp", func(ctx context.Context, in middleware.BuildInput,
			next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
			setHeader(in.Request, "traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
			return next.HandleBuild(ctx, in)
		}), middleware.After)
	})
	if _, err := client.Publish(context.Background(), &sns.PublishInput{TopicArn: aws.String("arn:aws:sns:us-east-2:111122223333:t"),
		Message: aws.String("x")}); err != nil {
		t.Fatal(err)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("%d spans", len(spans))
	}
	s := spans[0]
	a := attrs(s)
	if s.Parent.TraceID().String() != "0af7651916cd43dd8448eb211c80319c" || s.Parent.SpanID().String() != "b7ad6b7169203331" {
		t.Errorf("parent %v", s.Parent)
	}
	if a["trailbeam.order.issued"].(int64) >= a["trailbeam.order.returned"].(int64) || s.EndTime.Before(s.StartTime) {
		t.Errorf("ticks or times: %v %v %v", a, s.StartTime, s.EndTime)
	}
	if _, ok := a["aws.sqs.queue.url"]; ok {
		t.Error("a queue URL on a publish")
	}
}

// Clients of other services than SQS and SNS are left alone: no span, the request unchanged.
func TestSNSOtherOperationsAreLeftAlone(t *testing.T) {
	exp := installTest(t, nil)
	stub := &stubSNS{reply: func(url.Values) (int, string) {
		return xmlResult("ListTopics", "<Topics></Topics>")
	}}
	if _, err := stub.client().ListTopics(context.Background(), &sns.ListTopicsInput{}); err != nil {
		t.Fatal(err)
	}
	if n := len(exp.GetSpans()); n != 0 {
		t.Fatalf("%d spans for ListTopics", n)
	}
}
