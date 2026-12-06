package trailbeamsqs

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Version is the package version, which is also the instrumentation scope version.
const Version = "0.1.0-dev"

const (
	schemaVersion       = 3
	scopeName           = "trailbeam"
	defaultKey          = "trailbeam-default-receipt-hash-key"
	defaultEndpoint     = "http://localhost:4318/v1/traces"
	minKeyBytes         = 16
	defaultMaxQueueSize = 16384

	spanSend             = "trailbeam send"
	spanReceive          = "trailbeam receive"
	spanDelete           = "trailbeam delete"
	spanChangeVisibility = "trailbeam change_visibility"
	spanPurge            = "trailbeam purge"
	spanPublish          = "trailbeam publish" // revision 3.4, section 21
	spanOutcome          = "trailbeam outcome" // section 4.4; here for SNS deliveries (29.2) and stream records (K5)

	systemSQS = "aws.sqs"
	systemSNS = "aws.sns"
)

// runtime is Trailbeam's state in this process: its own always-on tracer provider (contract section 2), the
// receipt-hash key (section 7), the consumer identity (section 5) and the handle map (section 8).
type runtime struct {
	provider *sdktrace.TracerProvider
	tracer   trace.Tracer
	hasher   *receiptHasher
	clientID string
	endpoint string
	handles  *handleMap
	pid      int64
	// snsInject: add trailbeam.publish_id to SNS publishes (section 21.4, TRAILBEAM_SNS_INJECT).
	snsInject bool
}

var (
	mu       sync.Mutex
	instance *runtime
	warned   sync.Map
)

// get returns the runtime, started on the first SQS call.
func get() *runtime {
	mu.Lock()
	defer mu.Unlock()
	if instance == nil {
		instance = newRuntime(os.Getenv, nil)
	}
	return instance
}

// Flush exports every span emitted so far, or returns ctx's error when ctx ends first.
func Flush(ctx context.Context) error {
	mu.Lock()
	r := instance
	mu.Unlock()
	if r == nil {
		return nil
	}
	return r.provider.ForceFlush(ctx)
}

// Shutdown flushes and stops the tracer provider. Call it before the program exits: spans wait up to five
// seconds in memory before they are exported. A later SQS call starts a new provider.
func Shutdown(ctx context.Context) error {
	mu.Lock()
	r := instance
	instance = nil
	mu.Unlock()
	if r == nil {
		return nil
	}
	return r.provider.Shutdown(ctx)
}

// newRuntime builds the runtime from env. Tests pass their own processor; nil means the OTLP exporter.
func newRuntime(env func(string) string, processor sdktrace.SpanProcessor) *runtime {
	res := buildResource(env)
	r := &runtime{
		endpoint:  nonEmpty(env("TRAILBEAM_OTLP_TRACES_ENDPOINT"), defaultEndpoint),
		hasher:    hasherFromKey(env("TRAILBEAM_RECEIPT_HASH_KEY")),
		handles:   newHandleMap(handleMaxEntries, handleMaxAge, time.Now),
		pid:       int64(os.Getpid()),
		snsInject: !isOff(env("TRAILBEAM_SNS_INJECT")),
	}
	for _, kv := range res.Attributes() {
		if kv.Key == "service.instance.id" {
			r.clientID = kv.Value.AsString()
		}
	}
	if processor == nil {
		exp, err := otlptracehttp.New(context.Background(), otlptracehttp.WithEndpointURL(r.endpoint))
		if err != nil {
			warnOnce("exporter", "trailbeam: cannot export spans to "+r.endpoint+": "+err.Error())
		} else {
			processor = sdktrace.NewBatchSpanProcessor(exp,
				sdktrace.WithMaxQueueSize(positiveInt(env("TRAILBEAM_MAX_QUEUE_SIZE"), defaultMaxQueueSize)))
		}
	}
	opts := []sdktrace.TracerProviderOption{sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithResource(res)}
	if processor != nil {
		opts = append(opts, sdktrace.WithSpanProcessor(processor))
	}
	r.provider = sdktrace.NewTracerProvider(opts...)
	r.tracer = r.provider.Tracer(scopeName, trace.WithInstrumentationVersion(Version))
	return r
}

// emit emits one Trailbeam span of an SQS call with the attributes every Trailbeam span carries (section 3)
// and attrs on top. The span is the interval [c.start, end] of the call (section 2), with its ticks (2a).
func (r *runtime) emit(name, queueURL string, attrs []attribute.KeyValue, c *call, end time.Time, returned int64) {
	r.emitSpan(spanData{
		name: name, kind: kind(name), system: systemSQS, operationType: operationType(name), operation: c.operation,
		source: "client", queueURL: queueURL, destination: queueName(queueURL), issued: c.issued, returned: returned,
		start: c.start, end: end, parent: c.getParent(), attrs: attrs,
	})
}

// spanData is one Trailbeam span: section 3's attributes, then attrs.
type spanData struct {
	name, kind, system, operationType, operation, source string
	schema                                               int64  // 0 means schemaVersion (3); Kinesis spans are 4
	clientID                                             string // "" means the runtime's service.instance.id
	queueURL, destination                                string // either may be ""
	issued                                               int64  // 0: no issued tick (section 2a, a Lambda receive)
	returned                                             int64
	start, end                                           time.Time
	parent                                               trace.SpanContext
	attrs                                                []attribute.KeyValue
}

func (r *runtime) emitSpan(d spanData) {
	clientID := d.clientID
	if clientID == "" {
		clientID = r.clientID
	}
	schema := d.schema
	if schema == 0 {
		schema = schemaVersion
	}
	all := make([]attribute.KeyValue, 0, len(d.attrs)+14)
	all = append(all,
		attribute.Int64("trailbeam.schema_version", schema),
		attribute.String("trailbeam.kind", d.kind),
		attribute.String("trailbeam.source", d.source),
		attribute.String("messaging.system.name", d.system),
		attribute.String("messaging.operation.type", d.operationType),
		attribute.String("messaging.operation.name", d.operation),
		attribute.String("messaging.client.id", clientID),
		attribute.Int64("process.pid", r.pid),
		attribute.String("trailbeam.order.scope", order.scope),
	)
	if d.issued != 0 {
		all = append(all, attribute.Int64("trailbeam.order.issued", d.issued))
	}
	all = append(all, attribute.Int64("trailbeam.order.returned", d.returned))
	if d.queueURL != "" {
		all = append(all, attribute.String("aws.sqs.queue.url", d.queueURL))
	}
	if d.destination != "" {
		all = append(all, attribute.String("messaging.destination.name", d.destination))
	}
	all = append(all, d.attrs...)
	start := d.start
	if d.end.Before(start) {
		start = d.end
	}
	opts := []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindInternal), trace.WithTimestamp(start),
		trace.WithAttributes(all...)}
	parent := context.Background()
	if d.parent.IsValid() {
		parent = trace.ContextWithSpanContext(parent, d.parent)
	} else {
		opts = append(opts, trace.WithNewRoot())
	}
	_, span := r.tracer.Start(parent, d.name, opts...)
	span.End(trace.WithTimestamp(d.end))
}

func kind(spanName string) string {
	switch spanName {
	case spanSend:
		return "sqs.send"
	case spanReceive:
		return "sqs.receive"
	case spanPurge:
		return "sqs.purge"
	case spanPublish:
		return kindSNSPublish
	default:
		return "sqs.settle"
	}
}

func operationType(spanName string) string {
	switch spanName {
	case spanSend, spanPublish:
		return "send"
	case spanReceive:
		return "receive"
	case spanPurge:
		return "purge" // a custom value: the semantic conventions define none for a purge
	default:
		return "settle"
	}
}

// queueName is the last path segment of the queue URL (section 3), or "".
func queueName(u string) string {
	u = strings.TrimRight(u, "/")
	return u[strings.LastIndex(u, "/")+1:]
}

// -- configuration ----------------------------------------------------------------------------------

func hasherFromKey(key string) *receiptHasher {
	switch {
	case key == "":
		warnOnce("default-key", "trailbeam: no receipt-hash key configured (TRAILBEAM_RECEIPT_HASH_KEY); using the "+
			"published default key, which gives no protection. Set the same key on every service that uses these queues.")
		key = defaultKey
	case len(key) < minKeyBytes:
		warnOnce("short-key", fmt.Sprintf("trailbeam: the receipt-hash key is shorter than %d bytes", minKeyBytes))
	}
	return newReceiptHasher(key)
}

// buildResource reads OTEL_RESOURCE_ATTRIBUTES, then OTEL_SERVICE_NAME (default unknown_service, section 5),
// and adds a random service.instance.id unless one is configured.
func buildResource(env func(string) string) *resource.Resource {
	values := map[string]string{}
	var keys []string
	set := func(k, v string) {
		if _, ok := values[k]; !ok {
			keys = append(keys, k)
		}
		values[k] = v
	}
	for _, pair := range strings.Split(env("OTEL_RESOURCE_ATTRIBUTES"), ",") {
		k, v, ok := strings.Cut(pair, "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || k == "" {
			continue
		}
		if d, err := url.PathUnescape(v); err == nil {
			v = d
		}
		if v != "" {
			set(k, v)
		}
	}
	if s := strings.TrimSpace(env("OTEL_SERVICE_NAME")); s != "" {
		set("service.name", s)
	}
	if s := values["service.name"]; s == "" || strings.HasPrefix(s, "unknown_service") {
		set("service.name", "unknown_service")
	}
	if values["service.instance.id"] == "" {
		set("service.instance.id", newUUID())
	}
	kvs := []attribute.KeyValue{
		attribute.String("telemetry.sdk.language", "go"),
		attribute.String("telemetry.sdk.name", "opentelemetry"),
	}
	for _, k := range keys {
		kvs = append(kvs, attribute.String(k, values[k]))
	}
	return resource.NewSchemaless(kvs...)
}

// newUUID returns a random UUID v4.
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func positiveInt(raw string, dflt int) int {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v <= 0 {
		return dflt
	}
	return v
}

// isOff: off, false, 0 or no, in any case (section 21.4).
func isOff(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "off", "false", "0", "no":
		return true
	}
	return false
}

func nonEmpty(v, dflt string) string {
	if v = strings.TrimSpace(v); v == "" {
		return dflt
	}
	return v
}

func warnOnce(tag, msg string) {
	if _, seen := warned.LoadOrStore(tag, true); !seen {
		slog.Warn(msg)
	}
}

func infoOnce(tag, msg string) {
	if _, seen := warned.LoadOrStore(tag, true); !seen {
		slog.Info(msg)
	}
}
