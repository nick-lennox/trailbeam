package app.trailbeam.sqs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.KinesisEvent;
import com.amazonaws.services.lambda.runtime.events.StreamsEventResponse;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.PutRecordRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequestEntry;

/**
 * Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): the interceptor's
 * {@code trailbeam put_record} per PutRecord / PutRecords entry, and the Lambda wrapper's {@code kinesis.receive}
 * before the handler and {@code kinesis.outcome} after it per {@code aws:kinesis} record, with Lambda's checkpoint
 * rule. Shared vectors: contract/span-contract-kinesis-vectors.json, which the Python and Node.js tests check too.
 */
class KinesisTest {
  static final ObjectMapper JSON = new ObjectMapper();
  static final String ARN = "arn:aws:kinesis:us-east-2:123456789012:stream/lambda-stream";
  static final String STREAM = "2026/11/28/[$LATEST]abc";

  static JsonNode vectors;
  static JsonNode docs;

  InMemorySpanExporter spans;
  Map<String, String> env;

  static volatile Throwable nextError;
  static volatile Object nextResult;
  static volatile int receivesSeenByHandler;
  static InMemorySpanExporter current;

  @BeforeAll
  static void load() throws IOException {
    // The stub answers in JSON; the Kinesis client speaks CBOR unless this is off.
    System.setProperty("aws.cborEnabled", "false");
    vectors = JSON.readTree(Path.of("..", "contract", "span-contract-kinesis-vectors.json").toFile());
    docs = JSON.readTree(Path.of("..", "python", "tests", "fixtures", "aws_docs_kinesis_event.json").toFile()).get("event");
  }

  @BeforeEach
  void setUp() {
    env = new HashMap<>();
    env.put("TRAILBEAM_RECEIPT_HASH_KEY", LambdaWrapperTest.KEY);
    env.put("AWS_LAMBDA_LOG_STREAM_NAME", STREAM);
    install();
    nextError = null;
    nextResult = null;
    receivesSeenByHandler = -1;
  }

  void install() {
    spans = InMemorySpanExporter.create();
    current = spans;
    Trailbeam.install(env::get, SimpleSpanProcessor.create(spans));
  }

  static Map<String, Object> attrs(SpanData s) {
    Map<String, Object> out = new LinkedHashMap<>();
    s.getAttributes().forEach((k, v) -> out.put(k.getKey(), v));
    return out;
  }

  static Object plain(JsonNode v) {
    if (v == null || v.isNull()) {
      return null;
    }
    if (v.isIntegralNumber()) {
      return v.asLong();
    }
    if (v.isBoolean()) {
      return v.asBoolean();
    }
    return v.asText();
  }

  static List<SpanData> named(InMemorySpanExporter e, String name) {
    return e.getFinishedSpanItems().stream().filter(s -> s.getName().equals(name)).collect(Collectors.toList());
  }

  // -- the producer (K3) -------------------------------------------------------------------------

  /** A Kinesis client over a canned HTTP layer (JSON protocol): each request is answered by {@code handler}. */
  static final class StubKinesis implements SdkHttpClient {
    final List<String> requests = new ArrayList<>();
    private final Function<String, String[]> handler; // operation -> {status, body}

    StubKinesis(Function<String, String[]> handler) {
      this.handler = handler;
    }

    KinesisClient client() {
      return KinesisClient.builder()
          .httpClient(this)
          .region(Region.US_EAST_1)
          .endpointOverride(URI.create("http://localhost:4567"))
          .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("x", "x")))
          .overrideConfiguration(c -> c.retryStrategy(AwsRetryStrategy.doNotRetry()))
          .build();
    }

    @Override
    public ExecutableHttpRequest prepareRequest(HttpExecuteRequest request) {
      return new ExecutableHttpRequest() {
        @Override
        public HttpExecuteResponse call() throws IOException {
          String body = request.contentStreamProvider().isPresent()
              ? new String(request.contentStreamProvider().get().newStream().readAllBytes(), StandardCharsets.UTF_8)
              : "";
          String target = request.httpRequest().firstMatchingHeader("X-Amz-Target").orElse("");
          requests.add(body);
          String[] res = handler.apply(target.substring(target.indexOf('.') + 1));
          byte[] bytes = res[1].getBytes(StandardCharsets.UTF_8);
          SdkHttpResponse h = SdkHttpResponse.builder().statusCode(Integer.parseInt(res[0]))
              .putHeader("Content-Type", "application/x-amz-json-1.1")
              .putHeader("Content-Length", String.valueOf(bytes.length)).build();
          return HttpExecuteResponse.builder().response(h)
              .responseBody(AbortableInputStream.create(new ByteArrayInputStream(bytes))).build();
        }

        @Override
        public void abort() {}
      };
    }

    @Override
    public void close() {}
  }

  static SdkBytes data(JsonNode req) {
    if (req.has("data_b64")) {
      return SdkBytes.fromByteArray(Base64.getDecoder().decode(req.get("data_b64").asText()));
    }
    return SdkBytes.fromUtf8String(req.get("Data").asText());
  }

  @TestFactory
  List<DynamicTest> putRecordVectors() {
    List<DynamicTest> out = new ArrayList<>();
    JsonNode put = vectors.get("put_record");
    for (JsonNode c : put.get("cases")) {
      out.add(DynamicTest.dynamicTest(c.get("name").asText(), () -> putRecordCase(put, c)));
    }
    return out;
  }

  void putRecordCase(JsonNode put, JsonNode c) throws Exception {
    boolean captureOn = c.has("capture");
    env.remove("TRAILBEAM_CAPTURE_BODY_QUEUES"); // dynamic tests share this instance
    if (captureOn) {
      List<String> queues = new ArrayList<>();
      c.get("capture").get("body_queues").forEach(q -> queues.add(q.asText()));
      env.put("TRAILBEAM_CAPTURE_BODY_QUEUES", String.join(",", queues));
    }
    install();
    String op = c.get("operation").asText();
    StubKinesis stub = new StubKinesis(o -> {
      assertEquals(op, o);
      if (c.has("error")) {
        return new String[] {"400", "{\"__type\":\"" + c.get("error").asText() + "\",\"message\":\"stub\"}"};
      }
      return new String[] {"200", c.get("response").toString()};
    });
    JsonNode req = c.get("request");
    try (KinesisClient client = stub.client()) {
      Runnable call;
      if ("PutRecord".equals(op)) {
        PutRecordRequest.Builder b = PutRecordRequest.builder().data(data(req))
            .partitionKey(req.get("PartitionKey").asText());
        if (req.has("StreamName")) {
          b.streamName(req.get("StreamName").asText());
        }
        if (req.has("StreamARN")) {
          b.streamARN(req.get("StreamARN").asText());
        }
        PutRecordRequest r = b.build();
        call = () -> client.putRecord(r);
      } else {
        List<PutRecordsRequestEntry> entries = new ArrayList<>();
        for (JsonNode e : req.get("Records")) {
          entries.add(PutRecordsRequestEntry.builder().data(data(e)).partitionKey(e.get("PartitionKey").asText()).build());
        }
        if (c.has("records_repeat")) {
          entries = new ArrayList<>(Collections.nCopies(c.get("records_repeat").asInt(), entries.get(0)));
        }
        PutRecordsRequest r = PutRecordsRequest.builder().streamName(req.get("StreamName").asText()).records(entries).build();
        call = () -> client.putRecords(r);
      }
      if (c.has("error")) {
        assertThrows(RuntimeException.class, call::run);
      } else {
        try {
          call.run();
        } catch (RuntimeException e) {
          // no_stream_no_span: the SDK may refuse a request with neither StreamName nor StreamARN; no span either way
          assertEquals("no_stream_no_span", c.get("name").asText(), e.toString());
        }
      }
    }
    List<SpanData> got = named(spans, "trailbeam put_record");
    assertEquals(spans.getFinishedSpanItems().size(), got.size());
    int count = c.has("span_count") ? c.get("span_count").asInt() : c.get("spans").size();
    assertEquals(count, got.size(), got.size() > 3 ? got.subList(0, 3).toString() : got.toString());
    for (int i = 0; i < got.size(); i++) {
      Map<String, Object> a = attrs(got.get(i));
      List<JsonNode> wants = new ArrayList<>();
      if (i < c.get("spans").size()) {
        wants.add(c.get("spans").get(i));
      }
      if (c.has("every_span")) {
        wants.add(c.get("every_span"));
      }
      for (JsonNode want : wants) {
        for (Iterator<Map.Entry<String, JsonNode>> it = want.fields(); it.hasNext(); ) {
          Map.Entry<String, JsonNode> w = it.next();
          assertEquals(plain(w.getValue()), a.get(w.getKey()), w.getKey());
        }
      }
      for (JsonNode k : put.get("present")) {
        assertTrue(a.containsKey(k.asText()), k.asText());
      }
      for (JsonNode k : put.get("absent")) {
        String n = k.asText();
        if (captureOn && n.equals("trailbeam.body")) { // K6: the partition key never
          continue;
        }
        assertFalse(a.containsKey(n), n);
      }
      assertTrue((Long) a.get("trailbeam.order.issued") < (Long) a.get("trailbeam.order.returned"));
      assertEquals(Thread.currentThread().getName(), a.get("thread.name"));
    }
  }

  @Test
  void otherKinesisOperationsHaveNoSpan() {
    StubKinesis stub = new StubKinesis(o -> new String[] {"200", "{\"StreamNames\":[],\"HasMoreStreams\":false}"});
    try (KinesisClient client = stub.client()) {
      client.listStreams();
    }
    assertEquals(Collections.emptyList(), spans.getFinishedSpanItems());
  }

  @Test
  void aPutRecordsCallGetsSpansForItsFirst500EntriesOnlyAndReadsNoDataWithCaptureOff() {
    // K3: Kinesis rejects a call of more than 500 entries whole; one span per entry would flood the exporter
    List<Kinesis.Entry> entries = new ArrayList<>();
    for (int i = 0; i < Kinesis.MAX_PUT_ENTRIES; i++) {
      entries.add(new Kinesis.Entry(1, () -> {
        throw new AssertionError("data copied with capture off");
      }));
    }
    List<Kinesis.Result> ok = new ArrayList<>();
    for (int i = 0; i < Kinesis.MAX_PUT_ENTRIES; i++) {
      ok.add(new Kinesis.Result("shardId-000000000000", String.valueOf(i + 1), null));
    }
    // an emulator that answers more than 500 entries gets 500 spans
    List<Map<String, Object>> got = Kinesis.putRecordAttrs(Capture.Config.off(), "PutRecords",
        new String[] {"orders", null}, entries, 100000, ok, null);
    assertEquals(500, got.size());
    for (int i = 0; i < got.size(); i++) {
      assertEquals((long) i, got.get(i).get("trailbeam.kinesis.entry_index"));
      assertEquals(99500L, got.get(i).get("trailbeam.kinesis.entries_dropped"));
      assertEquals(1L, got.get(i).get("messaging.message.body.size"));
    }
    // a call Kinesis rejected whole gets one span, not 500 identical ones (QV-911)
    List<Map<String, Object>> rejected = Kinesis.putRecordAttrs(Capture.Config.off(), "PutRecords",
        new String[] {"orders", null}, entries, 100000, null, "ValidationException");
    assertEquals(1, rejected.size());
    assertEquals(0L, rejected.get(0).get("trailbeam.kinesis.entry_index"));
    assertEquals(99999L, rejected.get(0).get("trailbeam.kinesis.entries_dropped"));
    assertEquals("ValidationException", rejected.get(0).get("trailbeam.error_code"));
    assertEquals(1, Kinesis.putSpanLimit(501, true));
    assertEquals(500, Kinesis.putSpanLimit(500, true));
    assertEquals(500, Kinesis.putSpanLimit(501, false));
    List<Map<String, Object>> exact = Kinesis.putRecordAttrs(Capture.Config.off(), "PutRecords",
        new String[] {"orders", null}, entries, 500, null, "ValidationException");
    assertEquals(500, exact.size());
    assertFalse(exact.get(0).containsKey("trailbeam.kinesis.entries_dropped"));
  }

  @Test
  void anIoErrorFailsEveryEntryWithTheExceptionType() {
    StubKinesis stub = new StubKinesis(o -> {
      throw new java.io.UncheckedIOException(new IOException("down"));
    });
    try (KinesisClient client = stub.client()) {
      assertThrows(RuntimeException.class, () -> client.putRecords(PutRecordsRequest.builder().streamName("s")
          .records(PutRecordsRequestEntry.builder().data(SdkBytes.fromUtf8String("a")).partitionKey("1").build()).build()));
    }
    SpanData s = named(spans, "trailbeam put_record").get(0);
    assertEquals("failed", s.getAttributes().get(AttributeKey.stringKey("trailbeam.result")));
    assertFalse(s.getAttributes().get(AttributeKey.stringKey("trailbeam.error_code")).isEmpty());
  }

  // -- the Lambda wrapper (K4, K5) ---------------------------------------------------------------

  /** A record of the documented event's shape, as the Java runtime deserializes it: data decoded, time as a Date. */
  static KinesisEvent.KinesisEventRecord record(JsonNode r) {
    KinesisEvent.KinesisEventRecord out = new KinesisEvent.KinesisEventRecord();
    out.setEventSource(text(r, "eventSource"));
    out.setEventID(text(r, "eventID"));
    out.setEventSourceARN(text(r, "eventSourceARN"));
    out.setEventName(text(r, "eventName"));
    JsonNode k = r.get("kinesis");
    if (k != null) {
      KinesisEvent.Record rec = new KinesisEvent.Record();
      rec.setSequenceNumber(text(k, "sequenceNumber"));
      rec.setPartitionKey(text(k, "partitionKey"));
      if (k.has("data")) {
        rec.setData(ByteBuffer.wrap(Base64.getDecoder().decode(k.get("data").asText())));
      }
      if (k.has("approximateArrivalTimestamp")) {
        rec.setApproximateArrivalTimestamp(new Date(Math.round(k.get("approximateArrivalTimestamp").asDouble() * 1000)));
      }
      out.setKinesis(rec);
    }
    return out;
  }

  static String text(JsonNode n, String k) {
    return n.has(k) && !n.get(k).isNull() ? n.get(k).asText() : null;
  }

  static KinesisEvent event(JsonNode... records) {
    KinesisEvent e = new KinesisEvent();
    List<KinesisEvent.KinesisEventRecord> rs = new ArrayList<>();
    for (JsonNode r : records) {
      rs.add(record(r));
    }
    e.setRecords(rs);
    return e;
  }

  static KinesisEvent docsEvent() {
    List<JsonNode> rs = new ArrayList<>();
    docs.get("Records").forEach(rs::add);
    return event(rs.toArray(new JsonNode[0]));
  }

  static String seq(int i) {
    return docs.get("Records").get(i).get("kinesis").get("sequenceNumber").asText();
  }

  /** {@code RequestHandler<KinesisEvent, Object>}, named in TRAILBEAM_LAMBDA_HANDLER. */
  public static class Typed implements RequestHandler<KinesisEvent, Object> {
    @Override
    public Object handleRequest(KinesisEvent event, Context context) {
      receivesSeenByHandler = named(current, "trailbeam receive").size();
      if (nextError != null) {
        throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(nextError);
      }
      return nextResult;
    }
  }

  /** The base-class option. */
  public static class Based extends TrailbeamKinesisHandler {
    @Override
    protected StreamsEventResponse handleKinesisEvent(KinesisEvent event, Context context) {
      if (nextError != null) {
        throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(nextError);
      }
      return (StreamsEventResponse) nextResult;
    }
  }

  TrailbeamKinesisLambdaWrapper wrapper() {
    env.put("TRAILBEAM_LAMBDA_HANDLER", Typed.class.getName());
    return new TrailbeamKinesisLambdaWrapper(env::get);
  }

  @TestFactory
  List<DynamicTest> lambdaRecordVectors() {
    List<DynamicTest> out = new ArrayList<>();
    for (JsonNode c : vectors.get("lambda_records")) {
      out.add(DynamicTest.dynamicTest(c.get("name").asText(), () -> {
        install();
        wrapper().handleRequest(event(c.get("record")), new LambdaWrapperTest.Ctx("req-1"));
        if (c.get("want").isNull()) {
          assertEquals(Collections.emptyList(), spans.getFinishedSpanItems());
          return;
        }
        List<SpanData> got = named(spans, "trailbeam receive");
        assertEquals(1, got.size());
        Map<String, Object> a = attrs(got.get(0));
        for (Iterator<Map.Entry<String, JsonNode>> it = c.get("want").fields(); it.hasNext(); ) {
          Map.Entry<String, JsonNode> w = it.next();
          assertEquals(plain(w.getValue()), a.get(w.getKey()), w.getKey());
        }
      }));
    }
    return out;
  }

  @TestFactory
  List<DynamicTest> checkpointVectors() {
    List<DynamicTest> out = new ArrayList<>();
    for (JsonNode c : vectors.get("outcomes")) {
      out.add(DynamicTest.dynamicTest(c.get("name").asText(), () -> {
        List<String> batch = new ArrayList<>();
        c.get("batch").forEach(s -> batch.add(s.asText()));
        Object result = c.has("result") ? JSON.convertValue(c.get("result"), Object.class) : null;
        boolean report = !c.has("report_batch_item_failures") || c.get("report_batch_item_failures").asBoolean();
        boolean thrown = c.has("thrown") && c.get("thrown").asBoolean();
        Map<String, String[]> got = Kinesis.decideOutcomes(batch,
            thrown ? null : LambdaRecorder.streamFailureIdentifiers(result), report, thrown);
        Map<String, List<String>> plainGot = new LinkedHashMap<>();
        got.forEach((k, v) -> plainGot.put(k, List.of(v)));
        Map<String, List<String>> want = new LinkedHashMap<>();
        c.get("want").fields().forEachRemaining(w -> want.put(w.getKey(), List.of(w.getValue().get(0).asText(), w.getValue().get(1).asText())));
        assertEquals(want, plainGot);
      }));
    }
    return out;
  }

  @Test
  void theDocumentedEventGetsReceivesBeforeTheHandlerAndOutcomesAfter() {
    nextResult = Map.of("batchItemFailures", List.of(Map.of("itemIdentifier", seq(0))));
    StreamsEventResponse res = wrapper().handleRequest(docsEvent(), new LambdaWrapperTest.Ctx("req-1"));
    assertEquals(seq(0), res.getBatchItemFailures().get(0).getItemIdentifier());
    assertEquals(2, receivesSeenByHandler, "the receives are exported before the handler runs");
    List<SpanData> s = spans.getFinishedSpanItems();
    assertEquals(4, s.size());
    Map<String, Object> r1 = attrs(s.get(0));
    for (String k : new String[] {"process.pid", "thread.name", "trailbeam.order.scope", "trailbeam.order.returned"}) {
      assertTrue(r1.remove(k) != null, k);
    }
    Map<String, Object> want = new HashMap<>();
    want.put("trailbeam.schema_version", 4L);
    want.put("trailbeam.kind", "kinesis.receive");
    want.put("trailbeam.source", "lambda");
    want.put("messaging.system.name", "aws.kinesis");
    want.put("messaging.operation.type", "receive");
    want.put("messaging.operation.name", "LambdaEvent");
    want.put("messaging.client.id", STREAM);
    want.put("messaging.destination.name", "lambda-stream");
    want.put("trailbeam.start_observed", false);
    want.put("messaging.message.id", "shardId-000000000006:" + seq(0));
    want.put("trailbeam.kinesis.stream_arn", ARN);
    want.put("trailbeam.kinesis.shard_id", "shardId-000000000006");
    want.put("trailbeam.kinesis.sequence_number", seq(0));
    want.put("trailbeam.kinesis.arrival_timestamp_ms", 1545084650987L);
    want.put("faas.name", "orders-fn");
    want.put("faas.invocation_id", "req-1");
    want.put("trailbeam.batch.size", 2L);
    want.put("trailbeam.batch.index", 0L);
    want.put("messaging.message.body.size", 22L);
    want.put("trailbeam.body.capture_status", "off");
    assertEquals(want, r1);
    assertEquals(s.get(0).getStartEpochNanos(), s.get(0).getEndEpochNanos());
    Map<String, Object> r2 = attrs(s.get(1));
    assertEquals(1L, r2.get("trailbeam.batch.index"));
    assertEquals(seq(1), r2.get("trailbeam.kinesis.sequence_number"));
    // The first record failed: Lambda resumes the shard from it, and delivers the second again (K5)
    Map<String, Object> o1 = attrs(s.get(2));
    Map<String, Object> o2 = attrs(s.get(3));
    assertEquals("trailbeam outcome", s.get(2).getName());
    assertEquals(List.of("kinesis.outcome", "process", "failed_reported", "from_this_record"), List.of(
        o1.get("trailbeam.kind"), o1.get("messaging.operation.type"), o1.get("trailbeam.outcome"),
        o1.get("trailbeam.kinesis.retry")));
    assertEquals(List.of("success", "after_earlier_failure"), List.of(o2.get("trailbeam.outcome"), o2.get("trailbeam.kinesis.retry")));
    assertEquals(o1.get("trailbeam.order.issued"), o1.get("trailbeam.order.returned"));
    assertTrue((Long) o1.get("trailbeam.order.returned") > (Long) attrs(s.get(0)).get("trailbeam.order.returned"));
    assertFalse(o1.containsKey("trailbeam.start_observed") || o1.containsKey("trailbeam.kinesis.arrival_timestamp_ms"));
    for (SpanData x : s) { // nothing an SQS record has; no data without capture
      for (String n : attrs(x).keySet()) {
        assertTrue(!n.startsWith("aws.sqs") && !n.startsWith("trailbeam.receipt") && !n.equals("trailbeam.receive_count")
            && !n.equals("trailbeam.body") && !n.equals("trailbeam.kinesis.partition_key"), n);
      }
    }
  }

  @Test
  void dataIsCapturedOnlyWithCaptureOn() {
    env.put("TRAILBEAM_CAPTURE_BODY_QUEUES", "lambda-stream");
    install();
    wrapper().handleRequest(docsEvent(), new LambdaWrapperTest.Ctx("req-1"));
    Map<String, Object> a = attrs(named(spans, "trailbeam receive").get(0));
    assertEquals(List.of("Hello, this is a test.", "captured", "text", 22L), List.of(a.get("trailbeam.body"),
        a.get("trailbeam.body.capture_status"), a.get("trailbeam.body.format"), a.get("messaging.message.body.size")));
    assertFalse(a.containsKey("trailbeam.kinesis.partition_key")); // K6: never exported
  }

  @Test
  void dataThatIsNotUtf8IsNotExported() {
    env.put("TRAILBEAM_CAPTURE_BODY_QUEUES", "*");
    install();
    KinesisEvent e = docsEvent();
    e.getRecords().get(0).getKinesis().setData(ByteBuffer.wrap(Base64.getDecoder().decode("//79AA==")));
    wrapper().handleRequest(e, new LambdaWrapperTest.Ctx("req-1"));
    Map<String, Object> a = attrs(named(spans, "trailbeam receive").get(0));
    assertEquals("not_text", a.get("trailbeam.body.capture_status"));
    assertEquals(4L, a.get("messaging.message.body.size"));
    assertNull(a.get("trailbeam.body"));
  }

  @Test
  void aThrownErrorFailsTheBatchFromItsFirstRecordAndIsThrownAgain() {
    env.put("TRAILBEAM_CAPTURE_ERROR_QUEUES", "lambda-stream");
    install();
    nextError = new IllegalStateException("bad record");
    TrailbeamKinesisLambdaWrapper w = wrapper();
    assertThrows(IllegalStateException.class, () -> w.handleRequest(docsEvent(), new LambdaWrapperTest.Ctx("req-1")));
    List<SpanData> o = named(spans, "trailbeam outcome");
    assertEquals(2, o.size());
    Map<String, Object> o1 = attrs(o.get(0));
    Map<String, Object> o2 = attrs(o.get(1));
    assertEquals(List.of("failed_exception", "from_this_record", "java.lang.IllegalStateException"),
        List.of(o1.get("trailbeam.outcome"), o1.get("trailbeam.kinesis.retry"), o1.get("trailbeam.error_type")));
    assertEquals(List.of("failed_exception", "after_earlier_failure"),
        List.of(o2.get("trailbeam.outcome"), o2.get("trailbeam.kinesis.retry")));
    assertEquals("bad record", o1.get("trailbeam.error_message"));
  }

  @Test
  void withReportingOffTheResponseIsIgnored() {
    env.put("TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES", "false");
    nextResult = new StreamsEventResponse(List.of(new StreamsEventResponse.BatchItemFailure(seq(0))));
    wrapper().handleRequest(docsEvent(), new LambdaWrapperTest.Ctx("req-1"));
    assertEquals(List.of("none", "none"), named(spans, "trailbeam outcome").stream()
        .map(x -> x.getAttributes().get(AttributeKey.stringKey("trailbeam.kinesis.retry"))).collect(Collectors.toList()));
  }

  @Test
  void theBaseClassRecordsTheSameSpans() {
    nextResult = new StreamsEventResponse(List.of(new StreamsEventResponse.BatchItemFailure(seq(1))));
    StreamsEventResponse res = new Based().handleRequest(docsEvent(), new LambdaWrapperTest.Ctx("req-1"));
    assertEquals(seq(1), res.getBatchItemFailures().get(0).getItemIdentifier());
    assertEquals(List.of("none", "from_this_record"), named(spans, "trailbeam outcome").stream()
        .map(x -> x.getAttributes().get(AttributeKey.stringKey("trailbeam.kinesis.retry"))).collect(Collectors.toList()));
  }

  @Test
  void eventsWithoutStreamRecordsAreUntouched() {
    nextResult = null;
    KinesisEvent e = new KinesisEvent();
    KinesisEvent.KinesisEventRecord r = new KinesisEvent.KinesisEventRecord();
    r.setEventSource("aws:dynamodb");
    e.setRecords(List.of(r));
    assertNull(wrapper().handleRequest(e, new LambdaWrapperTest.Ctx("req-1")));
    assertEquals(0, receivesSeenByHandler);
    assertEquals(Collections.emptyList(), spans.getFinishedSpanItems());
  }
}
