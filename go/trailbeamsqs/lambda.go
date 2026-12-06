package trailbeamsqs

import (
	"context"
	"os"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda/messages"
	"github.com/aws/aws-lambda-go/lambdacontext"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// SNS delivered straight to a Lambda function (contract revision 3.8, section 29).

const (
	kindSNSDeliver   = "sns.deliver"
	kindSNSOutcome   = "sns.outcome"
	lambdaOperation  = "LambdaEvent"
	flushTimeout     = 2 * time.Second
	outcomeSuccess   = "success"
	outcomeException = "failed_exception"
)

var (
	snsMessageIDPattern      = regexp.MustCompile(`^[A-Za-z0-9-]{1,100}$`)
	snsSubscriptionIDPattern = regexp.MustCompile(`^[A-Za-z0-9-]{1,100}$`) // SNS's are UUIDs (29.1, QV-845)
	publishIDPattern         = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
	topicArnPattern          = regexp.MustCompile(`^arn:[a-z0-9-]+:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_-]{1,256}(?:[.]fifo)?$`)
)

// WrapSNSHandler wraps the handler of a Lambda function subscribed to an SNS topic, for aws-lambda-go:
//
//	lambda.Start(trailbeamsqs.WrapSNSHandler(handle))
//
// where handle is a func(context.Context, events.SNSEvent) error. Each aws:sns record gets a trailbeam receive
// (sns.deliver), exported before handle runs, and a trailbeam outcome (sns.outcome) after it returns (success)
// or returns an error or panics (failed_exception). The error, or the panic, reaches Lambda unchanged, so Lambda
// retries the event as usual. For a handler that also returns a value, use WrapSNSHandlerWithResult.
func WrapSNSHandler(handle func(context.Context, events.SNSEvent) error) func(context.Context, events.SNSEvent) error {
	return func(ctx context.Context, event events.SNSEvent) error {
		return invokeSNS(ctx, os.Getenv, event, func() error { return handle(ctx, event) })
	}
}

// WrapSNSHandlerWithResult is WrapSNSHandler for a handler that returns a value with its error. The value is
// handed to Lambda unchanged; Lambda ignores it for an SNS trigger.
func WrapSNSHandlerWithResult[T any](handle func(context.Context, events.SNSEvent) (T, error)) func(context.Context, events.SNSEvent) (T, error) {
	return func(ctx context.Context, event events.SNSEvent) (T, error) {
		var out T
		err := invokeSNS(ctx, os.Getenv, event, func() error {
			var err error
			out, err = handle(ctx, event)
			return err
		})
		return out, err
	}
}

// snsDelivery is one aws:sns record that passed section 29.1's checks.
type snsDelivery struct {
	topicArn, messageID, subscriptionArn, publishID string
	timestampMs                                     int64
	hasTimestamp                                    bool
}

// snsDeliveries are the event's aws:sns records whose Sns object has Type Notification and a valid MessageId
// and TopicArn (section 21.3's checks); any other record gets no span. Message, Subject and the signature are
// never read.
func snsDeliveries(event events.SNSEvent) []snsDelivery {
	var out []snsDelivery
	for _, r := range event.Records {
		s := r.SNS
		if r.EventSource != "aws:sns" || s.Type != "Notification" || !snsMessageIDPattern.MatchString(s.MessageID) ||
			!topicArnPattern.MatchString(s.TopicArn) {
			continue
		}
		d := snsDelivery{topicArn: s.TopicArn, messageID: s.MessageID,
			subscriptionArn: snsSubscriptionArn(r.EventSubscriptionArn, s.TopicArn),
			publishID:       snsPublishID(s.MessageAttributes)}
		if t, ok := snsTimestampMs(s.Timestamp); ok {
			d.timestampMs, d.hasTimestamp = t, true
		}
		out = append(out, d)
	}
	return out
}

// snsTimestampMs is Sns.Timestamp in epoch milliseconds when section 21.3 accepts it, as in Python and Node.js
// (QV-954). aws-lambda-go has already parsed the text as RFC 3339, so the wrapper sees a time.Time, not the
// text. That parser accepts a zone offset (+00:00, +05:00), which 21.3 rejects, but it gives location UTC only to
// a value that ends in Z: an offset, even +00:00 with TZ=UTC, gives a fixed zone or Local. Text that is not RFC
// 3339 fails the whole event in aws-lambda-go, before any handler runs. 21.3 reads a time from 1970 on.
func snsTimestampMs(t time.Time) (int64, bool) {
	if t.IsZero() || t.Location() != time.UTC || t.UnixMilli() < 0 {
		return 0, false
	}
	return t.UnixMilli(), true
}

// snsSubscriptionArn is the record's EventSubscriptionArn when it is <topic ARN>:<ID> with an ID of 1 to 100
// letters, digits and - (section 29.1, QV-845), else "".
func snsSubscriptionArn(value, topicArn string) string {
	id, ok := strings.CutPrefix(value, topicArn+":")
	if !ok || len(id) > 100 || !snsSubscriptionIDPattern.MatchString(id) {
		return ""
	}
	return value
}

// snsPublishID is MessageAttributes["trailbeam.publish_id"].Value when its Type is String and it passes 21.3's
// check (a Lambda record writes message attributes as {"Type", "Value"}), else "".
func snsPublishID(attrs map[string]interface{}) string {
	a, ok := attrs[publishIDAttribute].(map[string]interface{})
	if !ok || a["Type"] != "String" {
		return ""
	}
	v, _ := a["Value"].(string)
	if !publishIDPattern.MatchString(v) {
		return ""
	}
	return v
}

// lambdaInvocation is what every span of one invocation shares.
type lambdaInvocation struct {
	clientID, functionName, requestID string
	parent                            trace.SpanContext
}

func newLambdaInvocation(ctx context.Context, env func(string) string) lambdaInvocation {
	inv := lambdaInvocation{
		clientID:     env("AWS_LAMBDA_LOG_STREAM_NAME"), // one execution environment = one log stream (section 5)
		functionName: env("AWS_LAMBDA_FUNCTION_NAME"),
	}
	if lc, ok := lambdacontext.FromContext(ctx); ok && lc != nil {
		inv.requestID = lc.AwsRequestID
	}
	// The span active at invocation time (section 2): otellambda's, or the application's own, else the
	// invocation's X-Ray trace header, which aws-lambda-go puts in the context and in _X_AMZN_TRACE_ID.
	inv.parent = trace.SpanContextFromContext(ctx)
	if !inv.parent.IsValid() {
		header, _ := ctx.Value("x-amzn-trace-id").(string)
		if header == "" {
			header = env("_X_AMZN_TRACE_ID")
		}
		inv.parent = fromXray(header)
	}
	return inv
}

func (inv lambdaInvocation) faas(a []attribute.KeyValue) []attribute.KeyValue {
	a = putString(a, "faas.name", inv.functionName)
	return putString(a, "faas.invocation_id", inv.requestID)
}

// span emits one span of a delivery: at time t, with the returned tick, and issued when it is not 0.
func (inv lambdaInvocation) span(r *runtime, d snsDelivery, name, kind, opType string, t time.Time, issued, returned int64,
	attrs []attribute.KeyValue) {
	a := []attribute.KeyValue{
		attribute.String("messaging.message.id", d.messageID),
		attribute.String("aws.sns.topic.arn", d.topicArn),
	}
	a = putString(a, "trailbeam.sns.subscription_arn", d.subscriptionArn)
	a = append(a, attrs...)
	a = inv.faas(a)
	r.emitSpan(spanData{
		name: name, kind: kind, system: systemSNS, operationType: opType, operation: lambdaOperation, source: "lambda",
		clientID: inv.clientID, destination: topicName(d.topicArn), issued: issued, returned: returned,
		start: t, end: t, parent: inv.parent, attrs: a,
	})
}

// invokeSNS runs the handler with one sns.deliver per delivery before it and one sns.outcome after it, and
// returns what it returned or panics with what it panicked with. Trailbeam's own failures never reach the
// invocation.
func invokeSNS(ctx context.Context, env func(string) string, event events.SNSEvent, run func() error) error {
	deliveries := snsDeliveries(event)
	if len(deliveries) == 0 {
		return run()
	}
	var (
		r   *runtime
		inv lambdaInvocation
	)
	func() {
		defer func() {
			if recover() != nil {
				r = nil
			}
		}()
		r = get()
		inv = newLambdaInvocation(ctx, env)
		// SNS invoked the function through Lambda's asynchronous queue, out of the wrapper's sight: the start is
		// not observed, and the span has a returned tick and no issued tick (sections 2, 2a, 29.1).
		t, returned := time.Now(), tick()
		for _, d := range deliveries {
			a := []attribute.KeyValue{
				attribute.String("trailbeam.sns.message_id", d.messageID),
				attribute.String("trailbeam.sns.topic_arn", d.topicArn),
			}
			if d.hasTimestamp {
				a = append(a, attribute.Int64("trailbeam.sns.timestamp_ms", d.timestampMs))
			}
			a = putString(a, "trailbeam.sns.publish_id", d.publishID)
			a = append(a, attribute.Bool("trailbeam.start_observed", false))
			inv.span(r, d, spanReceive, kindSNSDeliver, "receive", t, 0, returned, a)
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
			return // runtime.Goexit: no response reaches Lambda, so no outcome (since Go 1.21 panic(nil) is not nil)
		}
		snsOutcomes(r, inv, deliveries, lambdaErrorType(p))
		panic(p)
	}()
	err := run()
	returned = true
	errorType := ""
	if err != nil {
		errorType = lambdaErrorType(err)
	}
	snsOutcomes(r, inv, deliveries, errorType)
	return err
}

// snsOutcomes emits one sns.outcome per delivery, zero-length, with issued = returned (section 29.2). An empty
// errorType means the handler returned without an error.
func snsOutcomes(r *runtime, inv lambdaInvocation, deliveries []snsDelivery, errorType string) {
	if r == nil {
		return
	}
	defer func() { _ = recover() }()
	t, tk := time.Now(), tick()
	for _, d := range deliveries {
		var a []attribute.KeyValue
		if errorType == "" {
			a = append(a, attribute.String("trailbeam.outcome", outcomeSuccess))
		} else {
			a = append(a, attribute.String("trailbeam.outcome", outcomeException),
				attribute.String("trailbeam.error_type", errorType))
		}
		inv.span(r, d, spanOutcome, kindSNSOutcome, "process", t, tk, tk, a)
	}
	flush(r)
}

// flush exports the spans so far, but never holds the invocation longer than flushTimeout.
func flush(r *runtime) {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	_ = r.provider.ForceFlush(ctx)
}

// lambdaErrorType is the errorType aws-lambda-go reports for a returned error or a panic value (section 4.4):
// its type's name, without the pointer (errors.New gives errorString), or the Type of a
// messages.InvokeResponse_Error.
func lambdaErrorType(v interface{}) string {
	switch e := v.(type) {
	case messages.InvokeResponse_Error:
		return nonEmpty(e.Type, "Error")
	}
	t := reflect.TypeOf(v)
	if t == nil {
		return "Error"
	}
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return nonEmpty(t.Name(), "Error")
}
