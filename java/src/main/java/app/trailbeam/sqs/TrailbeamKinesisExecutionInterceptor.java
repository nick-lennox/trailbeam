package app.trailbeam.sqs;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.SpanContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.SdkField;
import software.amazon.awssdk.core.SdkPojo;
import software.amazon.awssdk.core.SdkRequest;
import software.amazon.awssdk.core.SdkResponse;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttribute;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.interceptor.SdkExecutionAttribute;

/**
 * Trailbeam's AWS SDK for Java v2 interceptor for Kinesis Data Streams (contract/span-contract-kinesis.md K3): one
 * {@code trailbeam put_record} span per entry of a {@code PutRecord} or {@code PutRecords} call, accepted or failed.
 *
 * <p>The SDK loads it for every client from the same {@code execution.interceptors} file as
 * {@link TrailbeamSqsExecutionInterceptor}; it acts only on Kinesis clients. It reads the request and response
 * through the SDK's generic {@link SdkPojo} fields, so it needs no Kinesis class: an application without the
 * {@code kinesis} module loads it as well. To register it by hand:
 * {@code KinesisClient.builder().overrideConfiguration(c -> c.addExecutionInterceptor(new TrailbeamKinesisExecutionInterceptor()))}.
 *
 * <p>It never changes the request and never throws into the application's call.
 */
public final class TrailbeamKinesisExecutionInterceptor implements ExecutionInterceptor {
  /** The state of one PutRecord(s) call, owned by the instance that claimed it (as in the SQS interceptor). */
  static final class Call {
    final TrailbeamKinesisExecutionInterceptor owner;
    final String operation;
    final String threadName;
    final CallOrder.Tick issued;
    final long startNanos;
    volatile SpanContext parent;

    Call(TrailbeamKinesisExecutionInterceptor owner, String operation, String threadName, CallOrder.Tick issued,
         long startNanos) {
      this.owner = owner;
      this.operation = operation;
      this.threadName = threadName;
      this.issued = issued;
      this.startNanos = startNanos;
    }
  }

  static final ExecutionAttribute<Call> CALL = new ExecutionAttribute<>("trailbeam.kinesis.call@"
      + Integer.toHexString(System.identityHashCode(TrailbeamKinesisExecutionInterceptor.class)));

  public TrailbeamKinesisExecutionInterceptor() {}

  @Override
  public void beforeExecution(Context.BeforeExecution context, ExecutionAttributes ea) {
    try {
      if (!"Kinesis".equals(ea.getAttribute(SdkExecutionAttribute.SERVICE_NAME))) {
        return;
      }
      String op = ea.getAttribute(SdkExecutionAttribute.OPERATION_NAME);
      if (!("PutRecord".equals(op) || "PutRecords".equals(op)) || ea.getAttribute(CALL) != null) {
        return;
      }
      Trailbeam tb = Trailbeam.get();
      Trailbeam.infoOnce("active-kinesis", "Trailbeam interceptor active: Kinesis PutRecord(s) calls are traced "
          + "(trailbeam " + Trailbeam.VERSION + ", exporting to " + tb.endpoint + ")");
      String thread = Thread.currentThread().getName();
      CallOrder.Tick issued = CallOrder.tick(); // section 2a: just before the start time is read
      ea.putAttribute(CALL, new Call(this, op, thread, issued, Trailbeam.nowNanos()));
    } catch (Throwable t) {
      debug("beforeExecution", t);
    }
  }

  @Override
  public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes ea) {
    try {
      Call call = mine(ea);
      if (call != null) {
        SpanContext parent = TraceHeaders.parent(context.httpRequest().headers());
        if (parent != null) {
          call.parent = parent;
        }
      }
    } catch (Throwable t) {
      debug("beforeTransmission", t);
    }
  }

  @Override
  public void afterExecution(Context.AfterExecution context, ExecutionAttributes ea) {
    finish(ea, context.request(), context.response(), null);
  }

  @Override
  public void onExecutionFailure(Context.FailedExecution context, ExecutionAttributes ea) {
    finish(ea, context.request(), context.response().orElse(null), context.exception());
  }

  private void finish(ExecutionAttributes ea, SdkRequest request, SdkResponse response, Throwable error) {
    Call call;
    try {
      call = mine(ea);
    } catch (Throwable t) {
      return;
    }
    if (call == null) {
      return;
    }
    long endNanos = Trailbeam.nowNanos();
    CallOrder.Tick returned = CallOrder.tick();
    try {
      Trailbeam tb = Trailbeam.get();
      String callError = TrailbeamSqsExecutionInterceptor.plainCode(
          TrailbeamSqsExecutionInterceptor.callError(response, error));
      String[] stream = Kinesis.stream(field(request, "StreamName", String.class),
          field(request, "StreamARN", String.class));
      List<Kinesis.Entry> entries = new ArrayList<>();
      List<Kinesis.Result> results = null;
      int requestEntries;
      if ("PutRecord".equals(call.operation)) {
        entries.add(entry(request));
        requestEntries = 1;
        if (callError == null) {
          results = Collections.singletonList(result(response));
        }
      } else {
        // K3: only the entries that get spans are looked at
        List<?> records = list(request, "Records");
        requestEntries = records.size();
        int limit = Kinesis.putSpanLimit(requestEntries, callError != null);
        for (Object e : records.subList(0, Math.min(records.size(), limit))) {
          entries.add(e instanceof SdkPojo ? entry((SdkPojo) e) : null);
        }
        if (callError == null) {
          List<?> got = list(response, "Records");
          results = new ArrayList<>();
          for (Object r : got.subList(0, Math.min(got.size(), Kinesis.MAX_PUT_ENTRIES))) {
            results.add(r instanceof SdkPojo ? result((SdkPojo) r) : null);
          }
        }
      }
      for (Map<String, Object> a : Kinesis.putRecordAttrs(tb.capture, call.operation, stream, entries,
          requestEntries, results, callError)) {
        String name = (String) a.remove("messaging.destination.name");
        AttributesBuilder b = Attributes.builder();
        Kinesis.putAll(b, a);
        tb.emit(Kinesis.SPAN_PUT_RECORD, call.operation, "client", null, name, null, b.build(), call.parent,
            call.startNanos, endNanos, call.threadName, call.issued, returned);
      }
    } catch (Throwable t) {
      debug("afterExecution", t);
    }
  }

  private static Kinesis.Entry entry(SdkPojo e) {
    SdkBytes data = field(e, "Data", SdkBytes.class);
    if (data == null) {
      return new Kinesis.Entry(null);
    }
    // the size without a copy; the bytes are copied out only if capture is on for the stream
    return new Kinesis.Entry(data.asByteBuffer().remaining(), data::asByteArray);
  }

  private static Kinesis.Result result(SdkPojo r) {
    if (r == null) {
      return new Kinesis.Result(null, null, null);
    }
    return new Kinesis.Result(field(r, "ShardId", String.class), field(r, "SequenceNumber", String.class),
        field(r, "ErrorCode", String.class));
  }

  /** A member of a request, response or entry by its API name, or null if it has none of that type. */
  static <T> T field(SdkPojo pojo, String member, Class<T> type) {
    if (pojo == null) {
      return null;
    }
    for (SdkField<?> f : pojo.sdkFields()) {
      if (member.equals(f.memberName())) {
        Object v = f.getValueOrDefault(pojo);
        return type.isInstance(v) ? type.cast(v) : null;
      }
    }
    return null;
  }

  private static List<?> list(SdkPojo pojo, String member) {
    List<?> v = field(pojo, member, List.class);
    return v == null ? Collections.emptyList() : v;
  }

  private Call mine(ExecutionAttributes ea) {
    Call c = ea.getAttribute(CALL);
    return c != null && c.owner == this ? c : null;
  }

  private static void debug(String hook, Throwable t) {
    Trailbeam.LOG.log(System.Logger.Level.DEBUG, "trailbeam kinesis " + hook + " hook failed", t);
  }
}
