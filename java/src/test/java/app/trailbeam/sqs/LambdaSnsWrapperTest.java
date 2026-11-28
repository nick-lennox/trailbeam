package app.trailbeam.sqs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SNSEvent;
import com.fasterxml.jackson.databind.JsonNode;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The Lambda wrapper with an SNS event (contract revision 3.8, section 29): one {@code sns.deliver} receive before the
 * handler and one {@code sns.outcome} after it per {@code aws:sns} record. The same cases as the Python and Node.js
 * tests (python/tests/test_aws_lambda_sns.py), on the event of AWS's documentation
 * (python/tests/fixtures/aws_docs_sns_event.json).
 */
class LambdaSnsWrapperTest {
  static final String TOPIC_ARN = "arn:aws:sns:us-east-1:123456789012:sns-lambda";
  static final String SUB_ARN = TOPIC_ARN + ":21be56ed-a058-49f5-8c98-aedd2564c486";
  static final String MID = "95df01b4-ee98-5cb9-9903-4c221d41eb5e";
  static final String STREAM = "2026/11/28/[$LATEST]abc";

  InMemorySpanExporter spans;
  Map<String, String> env;
  static volatile Throwable nextError;
  static volatile Object nextResult;
  static volatile int receivesSeenByHandler;
  static InMemorySpanExporter current;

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

  /** {@code RequestHandler<SNSEvent, Object>}, named in TRAILBEAM_LAMBDA_HANDLER. */
  public static class Typed implements RequestHandler<SNSEvent, Object> {
    @Override
    public Object handleRequest(SNSEvent event, Context context) {
      receivesSeenByHandler = (int) current.getFinishedSpanItems().stream()
          .filter(s -> s.getName().equals("trailbeam receive")).count();
      if (nextError != null) {
        throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(nextError);
      }
      return nextResult;
    }
  }

  /** A POJO handler with a one-argument method. */
  public static class Pojo {
    public void handle(SNSEvent event) {
      receivesSeenByHandler = current.getFinishedSpanItems().size();
    }
  }

  /** The base-class option. */
  public static class Based extends TrailbeamSnsHandler {
    @Override
    protected void handleSnsEvent(SNSEvent event, Context context) {
      if (nextError != null) {
        throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(nextError);
      }
    }
  }

  TrailbeamSnsLambdaWrapper wrapper(String handler) {
    env.put("TRAILBEAM_LAMBDA_HANDLER", handler);
    return new TrailbeamSnsLambdaWrapper(env::get);
  }

  /** The documented sample event, as the Java runtime deserializes it. */
  static SNSEvent docs() {
    SNSEvent.SNS sns = new SNSEvent.SNS();
    sns.setSignatureVersion("1");
    sns.setTimestamp(new DateTime(2019, 1, 2, 12, 45, 7, 0, DateTimeZone.UTC));
    sns.setSignature("tcc6faL2yUC6dgZdmrwh1Y4cGa/ebXEkAi6RibDsvpi+tE/1+82j...65r==");
    sns.setSigningCertUrl("https://sns.us-east-1.amazonaws.com/SimpleNotificationService-ac565b8b1a6c5d002d285f9598aa1d9b.pem");
    sns.setMessageId(MID);
    sns.setMessage("Hello from SNS!");
    Map<String, SNSEvent.MessageAttribute> attrs = new HashMap<>();
    attrs.put("Test", new SNSEvent.MessageAttribute().withType("String").withValue("TestString"));
    attrs.put("TestBinary", new SNSEvent.MessageAttribute().withType("Binary").withValue("TestBinary"));
    sns.setMessageAttributes(attrs);
    sns.setType("Notification");
    sns.setUnsubscribeUrl("https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe&SubscriptionArn=" + SUB_ARN);
    sns.setTopicArn(TOPIC_ARN);
    sns.setSubject("TestInvoke");
    SNSEvent.SNSRecord r = new SNSEvent.SNSRecord();
    r.setEventVersion("1.0");
    r.setEventSubscriptionArn(SUB_ARN);
    r.setEventSource("aws:sns");
    r.setSns(sns);
    SNSEvent e = new SNSEvent();
    e.setRecords(Collections.singletonList(r));
    return e;
  }

  static String str(SpanData s, String k) {
    return s.getAttributes().get(AttributeKey.stringKey(k));
  }

  static Long num(SpanData s, String k) {
    return s.getAttributes().get(AttributeKey.longKey(k));
  }

  List<SpanData> all() {
    return spans.getFinishedSpanItems();
  }

  @Test
  void theDocumentedEventGetsADeliveryBeforeTheHandlerAndAnOutcomeAfter() {
    nextResult = "ok";
    assertEquals("ok", wrapper(Typed.class.getName()).handleRequest(docs(), new LambdaWrapperTest.Ctx("req-1")));
    assertEquals(1, receivesSeenByHandler, "the delivery is exported before the handler runs");
    List<SpanData> s = all();
    assertEquals(2, s.size());
    SpanData r = s.get(0);
    SpanData o = s.get(1);
    assertEquals("trailbeam receive", r.getName());
    Map<String, Object> want = new HashMap<>();
    want.put("trailbeam.schema_version", 3L);
    want.put("trailbeam.kind", "sns.deliver");
    want.put("trailbeam.source", "lambda");
    want.put("messaging.system.name", "aws.sns");
    want.put("messaging.operation.type", "receive");
    want.put("messaging.operation.name", "LambdaEvent");
    want.put("messaging.client.id", STREAM);
    want.put("messaging.destination.name", "sns-lambda");
    want.put("trailbeam.start_observed", false);
    want.put("messaging.message.id", MID);
    want.put("aws.sns.topic.arn", TOPIC_ARN);
    want.put("trailbeam.sns.subscription_arn", SUB_ARN);
    want.put("trailbeam.sns.message_id", MID);
    want.put("trailbeam.sns.topic_arn", TOPIC_ARN);
    want.put("trailbeam.sns.timestamp_ms", 1546433107000L);
    want.put("faas.name", "orders-fn");
    want.put("faas.invocation_id", "req-1");
    Map<String, Object> got = r.getAttributes().asMap().entrySet().stream()
        .collect(Collectors.toMap(e -> e.getKey().getKey(), Map.Entry::getValue));
    for (String k : new String[] {"process.pid", "thread.name", "trailbeam.order.scope", "trailbeam.order.returned"}) {
      assertTrue(got.remove(k) != null, k);
    }
    assertEquals(want, got);
    assertEquals(r.getStartEpochNanos(), r.getEndEpochNanos());

    assertEquals("trailbeam outcome", o.getName());
    assertEquals("sns.outcome", str(o, "trailbeam.kind"));
    assertEquals("aws.sns", str(o, "messaging.system.name"));
    assertEquals("process", str(o, "messaging.operation.type"));
    assertEquals("success", str(o, "trailbeam.outcome"));
    assertEquals(MID, str(o, "messaging.message.id"));
    assertEquals(TOPIC_ARN, str(o, "aws.sns.topic.arn"));
    assertEquals(SUB_ARN, str(o, "trailbeam.sns.subscription_arn"));
    assertEquals("sns-lambda", str(o, "messaging.destination.name"));
    assertEquals("req-1", str(o, "faas.invocation_id"));
    assertEquals(num(o, "trailbeam.order.issued"), num(o, "trailbeam.order.returned"));
    assertTrue(num(o, "trailbeam.order.returned") > num(r, "trailbeam.order.returned"));
    assertTrue(o.getEndEpochNanos() >= r.getEndEpochNanos());
    // 29.2: the outcome has none of 21.3's join fields and no start_observed
    for (String k : new String[] {"trailbeam.sns.message_id", "trailbeam.sns.topic_arn", "trailbeam.sns.timestamp_ms",
        "trailbeam.start_observed"}) {
      assertTrue(o.getAttributes().asMap().keySet().stream().noneMatch(a -> a.getKey().equals(k)), k);
    }
    // Nothing an SQS record has, and never the message, its subject or the signature
    for (SpanData x : s) {
      for (AttributeKey<?> k : x.getAttributes().asMap().keySet()) {
        String n = k.getKey();
        assertTrue(!n.startsWith("aws.sqs") && !n.startsWith("trailbeam.receipt") && !n.startsWith("trailbeam.batch")
            && !n.equals("trailbeam.receive_count") && !n.equals("trailbeam.queue.arn"), n);
      }
      String text = x.getAttributes().toString();
      assertTrue(!text.contains("Hello from SNS") && !text.contains("TestInvoke") && !text.contains("tcc6faL2"));
    }
  }

  @Test
  void aThrownExceptionIsFailedExceptionAndIsThrownAgain() {
    nextError = new IllegalStateException("card 4111 1111 1111 1111 declined");
    TrailbeamSnsLambdaWrapper w = wrapper(Typed.class.getName());
    assertThrows(IllegalStateException.class, () -> w.handleRequest(docs(), new LambdaWrapperTest.Ctx("r")));
    SpanData o = all().get(1);
    assertEquals("failed_exception", str(o, "trailbeam.outcome"));
    assertEquals("java.lang.IllegalStateException", str(o, "trailbeam.error_type"));
    assertNull(str(o, "trailbeam.error_message"), "error text is off unless the topic is listed");

    env.put("TRAILBEAM_CAPTURE_ERROR_QUEUES", "sns-lambda");
    install();
    TrailbeamSnsLambdaWrapper listed = wrapper(Typed.class.getName());
    assertThrows(IllegalStateException.class, () -> listed.handleRequest(docs(), new LambdaWrapperTest.Ctx("r")));
    assertEquals("card [REDACTED] declined", str(all().get(1), "trailbeam.error_message"));
  }

  @Test
  void theBaseClassAndAPojoMethodWorkToo() {
    nextError = new IllegalArgumentException("no");
    assertThrows(IllegalArgumentException.class, () -> new Based().handleRequest(docs(), new LambdaWrapperTest.Ctx("r")));
    // TrailbeamSnsHandler reads the process environment; the installed runtime is the test's
    assertEquals("failed_exception", str(all().get(1), "trailbeam.outcome"));
    install();
    wrapper(Pojo.class.getName() + "::handle").handleRequest(docs(), new LambdaWrapperTest.Ctx("r"));
    assertEquals(1, receivesSeenByHandler);
    assertEquals("success", str(all().get(1), "trailbeam.outcome"));
  }

  @Test
  void aHandlerWithoutAnSnsMethodFailsTheInitPlainly() {
    IllegalStateException e = assertThrows(IllegalStateException.class, () -> wrapper(Pojo.class.getName() + "::nope"));
    assertTrue(e.getMessage().contains("nope(SNSEvent, Context)"), e.getMessage());
    assertThrows(IllegalStateException.class, () -> wrapper(TrailbeamSnsLambdaWrapper.class.getName()));
  }

  @Test
  void thePublishIdIsReadFromTheMessageAttributes() {
    String pid = "5f0c1b9e-2a33-4c1d-9d1e-6b1f3c2a4e10";
    SNSEvent e = docs();
    e.getRecords().get(0).getSNS().getMessageAttributes().put("trailbeam.publish_id",
        new SNSEvent.MessageAttribute().withType("String").withValue(pid));
    wrapper(Typed.class.getName()).handleRequest(e, new LambdaWrapperTest.Ctx("r"));
    assertEquals(pid, str(all().get(0), "trailbeam.sns.publish_id"));
    assertNull(str(all().get(1), "trailbeam.sns.publish_id"));
    for (SNSEvent.MessageAttribute bad : new SNSEvent.MessageAttribute[] {
        new SNSEvent.MessageAttribute().withType("Binary").withValue(pid),
        new SNSEvent.MessageAttribute().withType("String").withValue("not valid!")}) {
      install();
      SNSEvent b = docs();
      b.getRecords().get(0).getSNS().getMessageAttributes().put("trailbeam.publish_id", bad);
      wrapper(Typed.class.getName()).handleRequest(b, new LambdaWrapperTest.Ctx("r"));
      assertNull(str(all().get(0), "trailbeam.sns.publish_id"));
    }
  }

  @Test
  void aRecordWithoutAValidMessageIdAndTopicGetsNoSpan() {
    String[][] changes = {{"MessageId", ""}, {"TopicArn", "not-an-arn"}, {"Type", "SubscriptionConfirmation"}};
    for (String[] c : changes) {
      install();
      SNSEvent e = docs();
      SNSEvent.SNS sns = e.getRecords().get(0).getSNS();
      switch (c[0]) {
        case "MessageId": sns.setMessageId(c[1]); break;
        case "TopicArn": sns.setTopicArn(c[1]); break;
        default: sns.setType(c[1]);
      }
      receivesSeenByHandler = -1;
      wrapper(Typed.class.getName()).handleRequest(e, new LambdaWrapperTest.Ctx("r"));
      assertEquals(0, receivesSeenByHandler, c[0] + ": the handler still runs");
      assertEquals(0, all().size(), c[0]);
    }
  }

  @Test
  void aSubscriptionArnOfAnotherTopicIsNotRecorded() {
    SNSEvent e = docs();
    e.getRecords().get(0).setEventSubscriptionArn("arn:aws:sns:us-east-1:123456789012:other:21be56ed");
    wrapper(Typed.class.getName()).handleRequest(e, new LambdaWrapperTest.Ctx("r"));
    assertNull(str(all().get(0), "trailbeam.sns.subscription_arn"));
  }

  /**
   * Contract vectors, section 29.1 (QV-845): a long, control-character or other-topic EventSubscriptionArn is left off
   * both spans, and the delivery is still recorded; a valid one is kept verbatim. A lone surrogate is not a letter,
   * digit or '-' either. A non-string vector can't be set on the typed event, so it is skipped here.
   */
  @Test
  void theSubscriptionArnIsRecordedOnlyInItsValidForm() throws Exception {
    JsonNode v = ContractVectorsTest.vectors().get("sns").get("subscription_arns");
    assertEquals(TOPIC_ARN, v.get("topic_arn").asText());
    List<String[]> cases = new ArrayList<>();
    for (JsonNode c : v.get("cases")) {
      JsonNode a = c.get("subscription_arn");
      String value = a.isObject() ? a.get("prefix").asText() + a.get("repeat").asText().repeat(a.get("times").asInt())
          : a.isTextual() ? a.asText() : null;
      if (value != null) {
        cases.add(new String[] {c.get("name").asText(), value, c.get("valid").asBoolean() ? value : null});
      }
    }
    assertTrue(cases.size() >= 12, "the vectors were read");
    cases.add(new String[] {"a lone surrogate", TOPIC_ARN + ":\ud800", null});
    for (String[] c : cases) {
      install();
      SNSEvent e = docs();
      e.getRecords().get(0).setEventSubscriptionArn(c[1]);
      wrapper(Typed.class.getName()).handleRequest(e, new LambdaWrapperTest.Ctx("r"));
      List<SpanData> got = all();
      assertEquals(2, got.size(), c[0]);
      for (SpanData s : got) {
        assertEquals(c[2], str(s, "trailbeam.sns.subscription_arn"), c[0]);
      }
    }
  }
}
