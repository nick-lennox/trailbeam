package app.trailbeam.sqs;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.events.KinesisEvent;
import com.amazonaws.services.lambda.runtime.events.SNSEvent;
import com.amazonaws.services.lambda.runtime.events.SQSBatchResponse;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.amazonaws.services.lambda.runtime.events.StreamsEventResponse;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.SpanContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * The Lambda wrapper's spans (contract sections 4.2, 4.4 and 15.2), shared by {@link TrailbeamSqsHandler} and
 * {@link TrailbeamSqsLambdaWrapper}. For each SQS record it emits one {@code trailbeam receive} and flushes it
 * before the handler runs, so a timeout or out-of-memory kill cannot lose it. After the handler returns or
 * throws it emits one {@code trailbeam outcome} per record. A killed invocation has no outcome; Trailbeam infers
 * it.
 *
 * <p>For an SNS event (a function subscribed to a topic, contract revision 3.8, section 29), {@link #invokeSns} emits
 * the same two spans per {@code aws:sns} record, with kinds {@code sns.deliver} and {@code sns.outcome}: SNS invokes
 * the function asynchronously, so there is no receipt handle, no receive count and no {@code batchItemFailures}.
 *
 * <p>For a Kinesis event (a function reading a data stream, contract/span-contract-kinesis.md K4, K5),
 * {@link #invokeKinesis} emits a {@code kinesis.receive} and a {@code kinesis.outcome} per {@code aws:kinesis} record.
 * The outcome says whether Lambda delivers the record again: Lambda checkpoints a stream batch at the lowest sequence
 * number in {@code batchItemFailures} (or at the batch's first record when the handler throws) and retries every
 * record from there.
 */
final class LambdaRecorder {
  static final String OPERATION = "LambdaEvent";
  static final String SUCCESS = "success";
  static final String FAILED_REPORTED = "failed_reported";
  static final String FAILED_INVALID_RESPONSE = "failed_invalid_response";
  static final String FAILED_EXCEPTION = "failed_exception";
  static final long FLUSH_TIMEOUT_MS = 2000;

  static final String KIND_SNS_DELIVER = "sns.deliver";
  static final String KIND_SNS_OUTCOME = "sns.outcome";
  static final String SYSTEM_SNS = "aws.sns";
  static final String PUBLISH_ID_ATTRIBUTE = "trailbeam.publish_id";
  // Section 21.3's checks on an envelope's fields, as the Python and Node.js packages make them.
  static final Pattern SNS_MESSAGE_ID = Pattern.compile("^[A-Za-z0-9-]{1,100}$");
  /** Section 29.1 (QV-845): the ID after {@code <topic ARN>:} in a recorded subscription ARN. SNS's are UUIDs. */
  static final Pattern SNS_SUBSCRIPTION_ID = Pattern.compile("^[A-Za-z0-9-]{1,100}$");
  static final Pattern TOPIC_ARN = Pattern.compile("^arn:[a-z0-9-]+:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_-]{1,256}(?:[.]fifo)?$");
  static final Pattern PUBLISH_ID = Pattern.compile("^[A-Za-z0-9-]{1,64}$");

  /** The user's handler, called once per invocation. */
  interface Handler<E> {
    Object call(E event, Context context) throws Throwable;
  }

  private final Function<String, String> env;

  LambdaRecorder(Function<String, String> env) {
    this.env = env;
  }

  /**
   * Runs {@code handler} on {@code event}, with the spans around it, and returns what it returned or throws what
   * it threw. Nothing the recorder does can fail the invocation: a failure to emit is logged at debug level.
   */
  Object invoke(Handler<SQSEvent> handler, SQSEvent event, Context context, boolean reportBatchItemFailures) throws Throwable {
    List<SQSEvent.SQSMessage> records = sqsRecords(event);
    if (records.isEmpty()) {
      return handler.call(event, context);
    }
    Trailbeam tb = null;
    SpanContext parent = null;
    try {
      tb = Trailbeam.get();
      parent = parent(env);
      receives(tb, records, context, parent);
    } catch (RuntimeException | LinkageError e) {
      debug("receive spans", e);
    }
    List<String> ids = new ArrayList<>(records.size());
    for (SQSEvent.SQSMessage r : records) {
      ids.add(r.getMessageId());
    }
    Object result;
    try {
      result = handler.call(event, context);
    } catch (Throwable err) {
      Map<String, String> outcomes = new HashMap<>();
      for (String id : ids) {
        outcomes.put(id, FAILED_EXCEPTION);
      }
      safeOutcomes(tb, records, context, outcomes, parent, err);
      throw err;
    }
    safeOutcomes(tb, records, context, decideOutcomes(ids, result, reportBatchItemFailures), parent, null);
    return result;
  }

  /**
   * 3.8 (section 29): runs {@code handler} on an SNS event, with one {@code sns.deliver} before it and one
   * {@code sns.outcome} after it per {@code aws:sns} record, and returns what it returned or throws what it threw.
   * Lambda ignores what an asynchronous invocation returns, so the outcome is {@code success} or
   * {@code failed_exception}.
   */
  Object invokeSns(Handler<SNSEvent> handler, SNSEvent event, Context context) throws Throwable {
    List<SnsDelivery> deliveries = snsRecords(event);
    if (deliveries.isEmpty()) {
      return handler.call(event, context);
    }
    Trailbeam tb = null;
    SpanContext parent = null;
    try {
      tb = Trailbeam.get();
      parent = parent(env);
      snsReceives(tb, deliveries, context, parent);
    } catch (RuntimeException | LinkageError e) {
      debug("receive spans", e);
    }
    Object result;
    try {
      result = handler.call(event, context);
    } catch (Throwable err) {
      safeSnsOutcomes(tb, deliveries, context, parent, err);
      throw err;
    }
    safeSnsOutcomes(tb, deliveries, context, parent, null);
    return result;
  }

  /**
   * K4, K5: runs {@code handler} on a Kinesis event, with one {@code kinesis.receive} before it and one
   * {@code kinesis.outcome} after it per {@code aws:kinesis} record, and returns what it returned or throws what it
   * threw.
   */
  Object invokeKinesis(Handler<KinesisEvent> handler, KinesisEvent event, Context context,
                       boolean reportBatchItemFailures) throws Throwable {
    List<Kinesis.Delivery> records = kinesisRecords(event);
    if (records.isEmpty()) {
      return handler.call(event, context);
    }
    Trailbeam tb = null;
    SpanContext parent = null;
    try {
      tb = Trailbeam.get();
      parent = parent(env);
      kinesisReceives(tb, records, context, parent);
    } catch (RuntimeException | LinkageError e) {
      debug("receive spans", e);
    }
    Object result;
    try {
      result = handler.call(event, context);
    } catch (Throwable err) {
      safeKinesisOutcomes(tb, event, records, context, parent, null, reportBatchItemFailures, err);
      throw err;
    }
    safeKinesisOutcomes(tb, event, records, context, parent, result, reportBatchItemFailures, null);
    return result;
  }

  // -- spans -------------------------------------------------------------------------------------

  private void receives(Trailbeam tb, List<SQSEvent.SQSMessage> records, Context context, SpanContext parent) {
    String clientId = clientId();
    // Lambda's poller made the ReceiveMessage call, out of sight of the wrapper. All the wrapper knows is that it
    // happened no later than now (section 2): the span ends now, and its start is marked as not observed rather
    // than invented. Likewise the call order (section 2a): one "returned" tick, and no "issued" tick.
    long t = Trailbeam.nowNanos();
    CallOrder.Tick returned = CallOrder.tick();
    String thread = Thread.currentThread().getName();
    int size = records.size();
    for (int index = 0; index < size; index++) {
      SQSEvent.SQSMessage r = records.get(index);
      String arn = r.getEventSourceArn();
      String[] queue = queueFromArn(arn);
      Map<String, String> a = r.getAttributes() == null ? Collections.emptyMap() : r.getAttributes();
      AttributesBuilder b = Attributes.builder().put("messaging.message.id", r.getMessageId());
      if (!empty(r.getReceiptHandle())) {
        b.put("trailbeam.receipt_handle.hmac", tb.hasher.hash(r.getReceiptHandle()));
        b.put("trailbeam.receipt_handle.key_id", tb.hasher.keyId());
      }
      putLong(b, "trailbeam.receive_count", a.get("ApproximateReceiveCount"));
      putLong(b, "trailbeam.sent_timestamp_ms", a.get("SentTimestamp"));
      putLong(b, "trailbeam.first_receive_timestamp_ms", a.get("ApproximateFirstReceiveTimestamp"));
      put(b, "trailbeam.aws_trace_header", a.get("AWSTraceHeader"));
      put(b, "trailbeam.dead_letter_queue_source_arn", a.get("DeadLetterQueueSourceArn"));
      put(b, "trailbeam.queue.arn", arn);
      faas(b, context);
      b.put("trailbeam.batch.size", (long) size);
      b.put("trailbeam.batch.index", (long) index);
      put(b, "trailbeam.message_group_id", a.get("MessageGroupId"));
      put(b, "trailbeam.sequence_number", a.get("SequenceNumber"));
      try {
        for (Map.Entry<String, Object> c : Capture.contentAttrs(tb.capture, queue[0], r.getBody(),
            stringValues(r.getMessageAttributes()), r.getMd5OfBody()).entrySet()) {
          Object v = c.getValue();
          if (v instanceof Long) {
            b.put(c.getKey(), (Long) v);
          } else {
            b.put(c.getKey(), (String) v);
          }
        }
      } catch (RuntimeException | StackOverflowError e) {
        debug("content attributes", e);
        b.put("trailbeam.body.capture_status", Capture.STATUS_REDACTION_FAILED);
      }
      b.put("trailbeam.start_observed", false);
      tb.emit(Trailbeam.SPAN_RECEIVE, OPERATION, "lambda", clientId, queue[0], queue[1], b.build(), parent, t, t,
          thread, null, returned);
    }
    flush();
  }

  private void safeOutcomes(Trailbeam tb, List<SQSEvent.SQSMessage> records, Context context,
                            Map<String, String> outcomes, SpanContext parent, Throwable err) {
    if (tb == null) {
      return;
    }
    try {
      outcomes(tb, records, context, outcomes, parent, err);
    } catch (RuntimeException | LinkageError e) {
      debug("outcome spans", e);
    }
  }

  private void outcomes(Trailbeam tb, List<SQSEvent.SQSMessage> records, Context context,
                        Map<String, String> outcomes, SpanContext parent, Throwable err) {
    String clientId = clientId();
    int size = records.size();
    Long reported = err != null ? null : reportedFailureCount(outcomes);
    // The outcome is decided now, after the handler returned or threw: one moment, one tick.
    long t = Trailbeam.nowNanos();
    CallOrder.Tick tick = CallOrder.tick();
    String thread = Thread.currentThread().getName();
    for (int index = 0; index < size; index++) {
      SQSEvent.SQSMessage r = records.get(index);
      String[] queue = queueFromArn(r.getEventSourceArn());
      String outcome = outcomes.get(r.getMessageId());
      AttributesBuilder b = Attributes.builder()
          .put("messaging.message.id", r.getMessageId())
          .put("trailbeam.outcome", outcome);
      if (FAILED_EXCEPTION.equals(outcome) && err != null) {
        b.put("trailbeam.error_type", errorType(err));
        put(b, "trailbeam.error_message", Capture.errorMessage(tb.capture, queue[0], err.getLocalizedMessage()));
      }
      faas(b, context);
      b.put("trailbeam.batch.size", (long) size);
      b.put("trailbeam.batch.index", (long) index);
      if (reported != null) {
        b.put("trailbeam.batch.reported_failure_count", reported);
      }
      tb.emit(Trailbeam.SPAN_OUTCOME, OPERATION, "lambda", clientId, queue[0], queue[1], b.build(), parent, t, t,
          thread, tick, tick);
    }
    flush();
  }

  /** One {@code aws:sns} record that passed section 21.3's checks, with what both of its spans carry. */
  static final class SnsDelivery {
    final String topic;
    final String topicArn;
    final String messageId;
    final String subscriptionArn;
    final Long timestampMs;
    final String publishId;

    SnsDelivery(String topicArn, String messageId, String subscriptionArn, Long timestampMs, String publishId) {
      this.topicArn = topicArn;
      this.topic = topicArn.substring(topicArn.lastIndexOf(':') + 1);
      this.messageId = messageId;
      this.subscriptionArn = subscriptionArn;
      this.timestampMs = timestampMs;
      this.publishId = publishId;
    }

    /** 29.1's attributes that the delivery and its outcome both carry. */
    AttributesBuilder base() {
      AttributesBuilder b = Attributes.builder()
          // These two replace the span name's sqs.* kind and aws.sqs system, which Trailbeam.emit puts first.
          .put("messaging.system.name", SYSTEM_SNS)
          .put("messaging.message.id", messageId)
          .put("aws.sns.topic.arn", topicArn);
      put(b, "trailbeam.sns.subscription_arn", subscriptionArn);
      return b;
    }
  }

  private void snsReceives(Trailbeam tb, List<SnsDelivery> deliveries, Context context, SpanContext parent) {
    String clientId = clientId();
    // SNS invoked the function through Lambda's asynchronous queue: as for an SQS record, the wrapper sees only that
    // the delivery happened no later than now (section 2), so the start is not observed.
    long t = Trailbeam.nowNanos();
    CallOrder.Tick returned = CallOrder.tick();
    String thread = Thread.currentThread().getName();
    for (SnsDelivery d : deliveries) {
      AttributesBuilder b = d.base()
          .put("trailbeam.kind", KIND_SNS_DELIVER)
          // 21.3's attributes: the Sns object is the envelope, so 21.5's join applies unchanged
          .put("trailbeam.sns.message_id", d.messageId)
          .put("trailbeam.sns.topic_arn", d.topicArn);
      if (d.timestampMs != null) {
        b.put("trailbeam.sns.timestamp_ms", d.timestampMs);
      }
      put(b, "trailbeam.sns.publish_id", d.publishId);
      faas(b, context);
      b.put("trailbeam.start_observed", false);
      tb.emit(Trailbeam.SPAN_RECEIVE, OPERATION, "lambda", clientId, d.topic, null, b.build(), parent, t, t,
          thread, null, returned);
    }
    flush();
  }

  private void safeSnsOutcomes(Trailbeam tb, List<SnsDelivery> deliveries, Context context, SpanContext parent,
                               Throwable err) {
    if (tb == null) {
      return;
    }
    try {
      String clientId = clientId();
      long t = Trailbeam.nowNanos();
      CallOrder.Tick tick = CallOrder.tick();
      String thread = Thread.currentThread().getName();
      for (SnsDelivery d : deliveries) {
        AttributesBuilder b = d.base()
            .put("trailbeam.kind", KIND_SNS_OUTCOME)
            .put("trailbeam.outcome", err == null ? SUCCESS : FAILED_EXCEPTION);
        if (err != null) {
          b.put("trailbeam.error_type", errorType(err));
          put(b, "trailbeam.error_message", Capture.errorMessage(tb.capture, d.topic, err.getLocalizedMessage()));
        }
        faas(b, context);
        tb.emit(Trailbeam.SPAN_OUTCOME, OPERATION, "lambda", clientId, d.topic, null, b.build(), parent, t, t,
            thread, tick, tick);
      }
      flush();
    } catch (RuntimeException | LinkageError e) {
      debug("outcome spans", e);
    }
  }

  // -- Kinesis Data Streams (contract/span-contract-kinesis.md) -----------------------------------

  private void kinesisReceives(Trailbeam tb, List<Kinesis.Delivery> records, Context context, SpanContext parent) {
    String clientId = clientId();
    // Lambda's poller read the shard out of the wrapper's sight, as for an SQS record (section 2).
    long t = Trailbeam.nowNanos();
    CallOrder.Tick returned = CallOrder.tick();
    String thread = Thread.currentThread().getName();
    int size = records.size();
    for (int index = 0; index < size; index++) {
      Kinesis.Delivery d = records.get(index);
      AttributesBuilder b = Attributes.builder().put("trailbeam.kind", Kinesis.KIND_RECEIVE);
      d.base(b);
      if (d.arrivalMs != null) {
        b.put("trailbeam.kinesis.arrival_timestamp_ms", d.arrivalMs);
      }
      faas(b, context);
      b.put("trailbeam.batch.size", (long) size);
      b.put("trailbeam.batch.index", (long) index);
      try {
        Kinesis.putAll(b, Kinesis.dataAttrs(tb.capture, d.stream, d.data, d.partitionKey));
      } catch (RuntimeException | StackOverflowError e) {
        debug("record data attributes", e);
        b.put("trailbeam.body.capture_status", Capture.STATUS_REDACTION_FAILED);
      }
      b.put("trailbeam.start_observed", false);
      tb.emit(Trailbeam.SPAN_RECEIVE, OPERATION, "lambda", clientId, d.stream, null, b.build(), parent, t, t,
          thread, null, returned);
    }
    flush();
  }

  private void safeKinesisOutcomes(Trailbeam tb, KinesisEvent event, List<Kinesis.Delivery> records, Context context,
                                   SpanContext parent, Object result, boolean reportBatchItemFailures, Throwable err) {
    if (tb == null) {
      return;
    }
    try {
      Map<String, String[]> decided = Kinesis.decideOutcomes(kinesisSequenceNumbers(event),
          err != null ? null : streamFailureIdentifiers(result), reportBatchItemFailures, err != null);
      String clientId = clientId();
      long t = Trailbeam.nowNanos();
      CallOrder.Tick tick = CallOrder.tick();
      String thread = Thread.currentThread().getName();
      int size = records.size();
      for (int index = 0; index < size; index++) {
        Kinesis.Delivery d = records.get(index);
        String[] o = decided.get(d.sequenceNumber);
        AttributesBuilder b = Attributes.builder().put("trailbeam.kind", Kinesis.KIND_OUTCOME);
        d.base(b);
        b.put("trailbeam.outcome", o[0]).put("trailbeam.kinesis.retry", o[1]);
        if (err != null) {
          b.put("trailbeam.error_type", errorType(err));
          put(b, "trailbeam.error_message", Capture.errorMessage(tb.capture, d.stream, err.getLocalizedMessage()));
        }
        faas(b, context);
        b.put("trailbeam.batch.size", (long) size);
        b.put("trailbeam.batch.index", (long) index);
        tb.emit(Trailbeam.SPAN_OUTCOME, OPERATION, "lambda", clientId, d.stream, null, b.build(), parent, t, t,
            thread, tick, tick);
      }
      flush();
    } catch (RuntimeException | LinkageError e) {
      debug("outcome spans", e);
    }
  }

  /** Flush, but never hold the invocation longer than the flush timeout or fail it. */
  private static void flush() {
    try {
      Trailbeam.flush(FLUSH_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    } catch (RuntimeException e) {
      debug("flush", e);
    }
  }

  /** One Lambda execution environment = one log stream (section 5); else the runtime's service.instance.id. */
  private String clientId() {
    String stream = env.apply("AWS_LAMBDA_LOG_STREAM_NAME");
    return empty(stream) ? null : stream;
  }

  private void faas(AttributesBuilder b, Context context) {
    String name = context == null ? null : context.getFunctionName();
    put(b, "faas.name", empty(name) ? env.apply("AWS_LAMBDA_FUNCTION_NAME") : name);
    put(b, "faas.invocation_id", context == null ? null : context.getAwsRequestId());
  }

  /**
   * The span active at invocation time (section 2): the Lambda runtime puts the invocation's X-Ray trace header in
   * the system property {@code com.amazonaws.xray.traceHeader} (and, on older runtimes, {@code _X_AMZN_TRACE_ID}).
   * The OpenTelemetry Java agent's Lambda span is made from the same header. Without one, the spans are roots.
   */
  static SpanContext parent(Function<String, String> env) {
    String header = System.getProperty("com.amazonaws.xray.traceHeader");
    if (empty(header)) {
      header = env.apply("_X_AMZN_TRACE_ID");
    }
    return empty(header) ? null : TraceHeaders.fromXray(header);
  }

  // -- decisions ---------------------------------------------------------------------------------

  /** The SQS records of the event, or none if it is not an SQS event. */
  static List<SQSEvent.SQSMessage> sqsRecords(SQSEvent event) {
    if (event == null || event.getRecords() == null) {
      return Collections.emptyList();
    }
    List<SQSEvent.SQSMessage> out = new ArrayList<>();
    for (SQSEvent.SQSMessage r : event.getRecords()) {
      if (r != null && "aws:sqs".equals(r.getEventSource()) && !empty(r.getMessageId())) {
        out.add(r);
      }
    }
    return out;
  }

  /**
   * 3.8 (section 29.1): the event's {@code aws:sns} records whose {@code Sns} object has a {@code Type} of
   * {@code Notification} and a valid {@code MessageId} and {@code TopicArn}; any other record gets no span. Nothing
   * else ({@code Message}, {@code Subject}, the signature) is read.
   */
  /**
   * Section 29.1 (QV-845): a record's {@code EventSubscriptionArn} when it is {@code <topic ARN>:<ID>} with an ID of 1
   * to 100 letters, digits and {@code -} (SNS's are UUIDs), else null, so no unbounded or control-character value is
   * exported. {@code topicArn} is the record's valid {@code Sns.TopicArn}.
   */
  static String snsSubscriptionArn(String value, String topicArn) {
    if (value == null || !value.startsWith(topicArn + ":")) {
      return null;
    }
    return SNS_SUBSCRIPTION_ID.matcher(value).region(topicArn.length() + 1, value.length()).matches() ? value : null;
  }

  static List<SnsDelivery> snsRecords(SNSEvent event) {
    if (event == null || event.getRecords() == null) {
      return Collections.emptyList();
    }
    List<SnsDelivery> out = new ArrayList<>();
    for (SNSEvent.SNSRecord r : event.getRecords()) {
      SNSEvent.SNS sns = r == null || !"aws:sns".equals(r.getEventSource()) ? null : r.getSNS();
      if (sns == null || !"Notification".equals(sns.getType())) {
        continue;
      }
      String mid = sns.getMessageId();
      String arn = sns.getTopicArn();
      if (mid == null || arn == null || !SNS_MESSAGE_ID.matcher(mid).matches() || !TOPIC_ARN.matcher(arn).matches()) {
        continue;
      }
      String sub = r.getEventSubscriptionArn();
      Long ts = null;
      // The runtime parsed Sns.Timestamp (ISO 8601, UTC) into a Joda DateTime; 21.3 reads it from 1970 on.
      if (sns.getTimestamp() != null && sns.getTimestamp().getMillis() >= 0) {
        ts = sns.getTimestamp().getMillis();
      }
      String publishId = null;
      SNSEvent.MessageAttribute a = sns.getMessageAttributes() == null ? null : sns.getMessageAttributes().get(PUBLISH_ID_ATTRIBUTE);
      if (a != null && "String".equals(a.getType()) && a.getValue() != null && PUBLISH_ID.matcher(a.getValue()).matches()) {
        publishId = a.getValue();
      }
      out.add(new SnsDelivery(arn, mid, snsSubscriptionArn(sub, arn), ts, publishId));
    }
    return out;
  }

  /**
   * K4: the event's {@code aws:kinesis} records that pass K4's checks; any other record gets no span. The runtime
   * has decoded each record's base64 {@code data} already; it is read only to count its bytes, unless body capture
   * is on for the stream.
   */
  static List<Kinesis.Delivery> kinesisRecords(KinesisEvent event) {
    if (event == null || event.getRecords() == null) {
      return Collections.emptyList();
    }
    List<Kinesis.Delivery> out = new ArrayList<>();
    for (KinesisEvent.KinesisEventRecord r : event.getRecords()) {
      KinesisEvent.Record k = r == null ? null : r.getKinesis();
      if (k == null) {
        continue;
      }
      java.util.Date arrival = k.getApproximateArrivalTimestamp();
      byte[] data = null;
      java.nio.ByteBuffer buf = k.getData();
      if (buf != null) {
        java.nio.ByteBuffer copy = buf.duplicate();
        data = new byte[copy.remaining()];
        copy.get(data);
      }
      Kinesis.Delivery d = Kinesis.delivery(r.getEventSource(), r.getEventSourceARN(), r.getEventID(),
          k.getSequenceNumber(), arrival == null ? null : arrival.getTime(), data, k.getPartitionKey());
      if (d != null) {
        out.add(d);
      }
    }
    return out;
  }

  /** The sequence numbers of every {@code aws:kinesis} record, spans or not: what {@code batchItemFailures} may name. */
  static List<String> kinesisSequenceNumbers(KinesisEvent event) {
    List<String> out = new ArrayList<>();
    if (event == null || event.getRecords() == null) {
      return out;
    }
    for (KinesisEvent.KinesisEventRecord r : event.getRecords()) {
      String seq = r == null || !"aws:kinesis".equals(r.getEventSource()) || r.getKinesis() == null
          ? null : r.getKinesis().getSequenceNumber();
      if (Kinesis.validSequence(seq)) {
        out.add(seq);
      }
    }
    return out;
  }

  /**
   * The {@code itemIdentifier}s of what a stream handler returned: a {@link StreamsEventResponse}, an
   * {@link SQSBatchResponse} (the same JSON), or a {@code Map} of that shape. Null when there is no list; an entry
   * Lambda can't read (not text, under another key, a list that is not a list) is null.
   */
  static List<String> streamFailureIdentifiers(Object result) {
    List<?> items;
    if (result instanceof StreamsEventResponse) {
      items = ((StreamsEventResponse) result).getBatchItemFailures();
    } else {
      items = failureItems(result);
    }
    if (items == null) {
      return null;
    }
    List<String> out = new ArrayList<>();
    for (Object item : items) {
      Object ident = null;
      if (item instanceof StreamsEventResponse.BatchItemFailure) {
        ident = ((StreamsEventResponse.BatchItemFailure) item).getItemIdentifier();
      } else if (item instanceof SQSBatchResponse.BatchItemFailure) {
        ident = ((SQSBatchResponse.BatchItemFailure) item).getItemIdentifier();
      } else if (item instanceof Map) {
        ident = ((Map<?, ?>) item).get("itemIdentifier");
      }
      out.add(ident instanceof String ? (String) ident : null);
    }
    return out;
  }

  /**
   * Outcome per record ID after the handler returned {@code result} (section 4.4), by Lambda's partial batch
   * response rules: no {@code batchItemFailures}, null or empty means success; an entry whose
   * {@code itemIdentifier} is missing, empty or not in the batch fails the whole batch. {@code result} is an
   * {@link SQSBatchResponse}, a {@code Map} of the same shape, or anything else (no list).
   */
  static Map<String, String> decideOutcomes(List<String> recordIds, Object result, boolean reportBatchItemFailures) {
    Set<String> ids = new HashSet<>(recordIds);
    Set<String> failed = new HashSet<>();
    List<?> items = reportBatchItemFailures ? failureItems(result) : null;
    if (items != null) {
      boolean valid = true;
      for (Object item : items) {
        String ident = itemIdentifier(item);
        if (ident != null && ids.contains(ident)) {
          failed.add(ident);
        } else {
          valid = false;
        }
      }
      if (!valid) {
        Map<String, String> out = new LinkedHashMap<>();
        for (String id : recordIds) {
          out.put(id, FAILED_INVALID_RESPONSE);
        }
        return out;
      }
    }
    Map<String, String> out = new LinkedHashMap<>();
    for (String id : recordIds) {
      out.put(id, failed.contains(id) ? FAILED_REPORTED : SUCCESS);
    }
    return out;
  }

  private static List<?> failureItems(Object result) {
    if (result instanceof SQSBatchResponse) {
      return ((SQSBatchResponse) result).getBatchItemFailures();
    }
    if (result instanceof Map) {
      Object items = ((Map<?, ?>) result).get("batchItemFailures");
      if (items == null) {
        return null;
      }
      // Not a list: Lambda can't read it, so the batch fails (an invalid response).
      return items instanceof List ? (List<?>) items : Collections.singletonList(null);
    }
    return null;
  }

  private static String itemIdentifier(Object item) {
    Object ident = null;
    if (item instanceof SQSBatchResponse.BatchItemFailure) {
      ident = ((SQSBatchResponse.BatchItemFailure) item).getItemIdentifier();
    } else if (item instanceof Map) {
      ident = ((Map<?, ?>) item).get("itemIdentifier");
    }
    return ident instanceof String && !((String) ident).isEmpty() ? (String) ident : null;
  }

  /** Records listed in a valid {@code batchItemFailures} (0 if none); null if the list was invalid. */
  static Long reportedFailureCount(Map<String, String> outcomes) {
    long n = 0;
    for (String v : outcomes.values()) {
      if (FAILED_INVALID_RESPONSE.equals(v)) {
        return null;
      }
      if (FAILED_REPORTED.equals(v)) {
        n++;
      }
    }
    return n;
  }

  /**
   * The thrown class's name, never its message (messages often contain message contents). The fully qualified
   * name, which is what Lambda's Java runtime reports as the invocation's {@code errorType}.
   */
  static String errorType(Throwable err) {
    return err.getClass().getName();
  }

  /** {@code arn:aws:sqs:<region>:<account>:<name>} to {name, https://sqs.<region>.amazonaws.com/<account>/<name>}. */
  static String[] queueFromArn(String arn) {
    String[] parts = arn == null ? new String[0] : arn.split(":", -1);
    if (parts.length < 6 || parts[5].isEmpty()) {
      return new String[] {parts.length == 0 ? null : parts[parts.length - 1], null};
    }
    String name = String.join(":", java.util.Arrays.copyOfRange(parts, 5, parts.length));
    return new String[] {name, "https://sqs." + parts[3] + ".amazonaws.com/" + parts[4] + "/" + name};
  }

  private static Map<String, String> stringValues(Map<String, SQSEvent.MessageAttribute> attributes) {
    if (attributes == null || attributes.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<String, String> out = new HashMap<>();
    for (Map.Entry<String, SQSEvent.MessageAttribute> a : attributes.entrySet()) {
      if (a.getValue() != null && a.getValue().getStringValue() != null) {
        out.put(a.getKey(), a.getValue().getStringValue());
      }
    }
    return out;
  }

  private static void put(AttributesBuilder b, String name, String value) {
    if (!empty(value)) { // section 3: an absent value is omitted, never ""
      b.put(name, value);
    }
  }

  private static void putLong(AttributesBuilder b, String name, String value) {
    if (empty(value)) {
      return;
    }
    try {
      b.put(name, Long.parseLong(value.trim()));
    } catch (NumberFormatException ignored) {
    }
  }

  private static boolean empty(String s) {
    return s == null || s.isEmpty();
  }

  private static void debug(String what, Throwable t) {
    Trailbeam.LOG.log(System.Logger.Level.DEBUG, "trailbeam: Lambda " + what + " failed", t);
  }
}
