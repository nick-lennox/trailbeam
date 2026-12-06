package app.trailbeam.sqs;

import io.opentelemetry.api.common.AttributesBuilder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): the attributes of the interceptor's
 * {@code trailbeam put_record} spans (K3) and of the Lambda wrapper's {@code kinesis.receive} and
 * {@code kinesis.outcome} spans (K4, K5), and Lambda's checkpoint rule for a batch of stream records. The Python
 * ({@code _kinesis.py}) and Node.js ({@code kinesis.js}) packages do the same.
 *
 * <p>No AWS SDK or Lambda class is used here, so both the interceptor and the Lambda wrapper can load it without the
 * other's dependencies.
 *
 * <p>A stream record is keyed by its stream, shard and sequence number (K2). Its data is read only to count its bytes,
 * unless body capture is on for the stream: only then is it decoded as UTF-8 and captured as an SQS body is (K6).
 */
final class Kinesis {
  static final String SYSTEM = "aws.kinesis";
  static final long SCHEMA_VERSION = 4;
  /**
   * K4: an arrival time at or above 1e11 seconds (the year 5138) is not a time in seconds, most likely milliseconds
   * in a hand-written test event, which the runtime has multiplied by 1000 again.
   */
  static final long MAX_ARRIVAL_MS = 100_000_000_000_000L;
  static final String SPAN_PUT_RECORD = "trailbeam put_record";
  static final String KIND_PUT_RECORD = "kinesis.put_record";
  static final String KIND_RECEIVE = "kinesis.receive";
  static final String KIND_OUTCOME = "kinesis.outcome";
  static final String NO_SEQUENCE = "NoSequenceNumber"; // an entry accepted without a valid shard ID and sequence number
  static final String STATUS_NOT_TEXT = "not_text"; // K6: the record's data is not UTF-8 text, so it is not exported

  // trailbeam.kinesis.retry on a kinesis.outcome (K5): what Lambda does with this record next.
  static final String RETRY_NONE = "none";
  static final String RETRY_FROM_HERE = "from_this_record";
  static final String RETRY_AFTER = "after_earlier_failure";

  // Kinesis API patterns (API_PutRecords.html, API_PutRecordsResultEntry.html).
  static final Pattern STREAM = Pattern.compile("^[a-zA-Z0-9_.-]{1,128}$");
  static final Pattern STREAM_ARN =
      Pattern.compile("^arn:aws[a-z-]*:kinesis:[a-z0-9-]{1,32}:[0-9]{12}:stream/([a-zA-Z0-9_.-]{1,128})$");
  static final Pattern SEQUENCE = Pattern.compile("^(?:0|[1-9][0-9]{0,128})$");
  static final Pattern ERROR_CODE = Pattern.compile("^[A-Za-z0-9_.:#-]{1,128}$");

  /** Sequence numbers compared as numbers (up to 129 digits, no leading zero): by length, then as text. */
  static final Comparator<String> BY_NUMBER = Comparator.comparingInt(String::length).thenComparing(s -> s);

  private Kinesis() {}

  static boolean validStream(String v) {
    return v != null && STREAM.matcher(v).matches();
  }

  static boolean validShard(String v) {
    return v != null && STREAM.matcher(v).matches(); // the same pattern as a stream name
  }

  static boolean validSequence(String v) {
    return v != null && SEQUENCE.matcher(v).matches();
  }

  /** The stream name of a stream ARN ({@code arn:aws:kinesis:<region>:<account>:stream/<name>}), else null. */
  static String streamOfArn(String arn) {
    if (arn == null) {
      return null;
    }
    Matcher m = STREAM_ARN.matcher(arn);
    return m.matches() ? m.group(1) : null;
  }

  /** {@code messaging.message.id} of a stream record: {@code <ShardId>:<SequenceNumber>}, a Lambda record's eventID. */
  static String recordId(String shardId, String sequenceNumber) {
    return shardId + ":" + sequenceNumber;
  }

  // -- data (K6) ---------------------------------------------------------------------------------

  /**
   * The size of one record's data, and with body capture on for {@code stream}, its text, captured and redacted as a
   * body is (section 15), in insertion order. The partition key is never exported (K6).
   */
  static Map<String, Object> dataAttrs(Capture.Config config, String stream, byte[] raw) {
    return raw == null ? new LinkedHashMap<>() : dataAttrs(config, stream, raw.length, () -> raw);
  }

  /**
   * {@link #dataAttrs(Capture.Config, String, byte[])} for data of {@code size} bytes that {@code read} copies out
   * only when capture is on for the stream, so a put with capture off copies no entry's data.
   */
  static Map<String, Object> dataAttrs(Capture.Config config, String stream, long size, Supplier<byte[]> read) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("messaging.message.body.size", size);
    if (!config.bodyOn(stream)) {
      out.put("trailbeam.body.capture_status", Capture.STATUS_OFF);
      return out;
    }
    byte[] raw = read.get();
    String text;
    try {
      text = StandardCharsets.UTF_8.newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(raw)).toString();
    } catch (CharacterCodingException e) {
      out.put("trailbeam.body.capture_status", STATUS_NOT_TEXT);
      return out;
    }
    Map<String, Object> body;
    try {
      body = Capture.contentAttrs(config, stream, text, null, null);
    } catch (RuntimeException | StackOverflowError e) {
      body = new LinkedHashMap<>();
      body.put("trailbeam.body.capture_status", Capture.STATUS_REDACTION_FAILED);
    }
    body.remove("messaging.message.body.size"); // the byte count above, the same number
    out.putAll(body);
    return out;
  }

  // -- the producer (K3) -------------------------------------------------------------------------

  /** K3: a PutRecords call gets spans for its first 500 entries only, the most Kinesis takes in one call. */
  static final int MAX_PUT_ENTRIES = 500;

  /**
   * K3: how many entries of a put request get spans. A request of more than {@link #MAX_PUT_ENTRIES} entries that
   * failed as a whole gets one, for its first entry: its other spans would all say the same, and a producer that
   * retries it would fill the exporter's queue anyway.
   */
  static int putSpanLimit(int requestEntries, boolean callFailed) {
    return callFailed && requestEntries > MAX_PUT_ENTRIES ? 1 : MAX_PUT_ENTRIES;
  }

  /**
   * One entry of a PutRecord(s) request: the size of its data in bytes, and how to copy the data out (null if it has
   * none). The data is read only when capture is on. Its partition key is never read (K6).
   */
  static final class Entry {
    final long size;
    final Supplier<byte[]> data;

    Entry(long size, Supplier<byte[]> data) {
      this.size = size;
      this.data = data;
    }

    Entry(byte[] data) {
      this(data == null ? 0 : data.length, data == null ? null : () -> data);
    }
  }

  /** One entry of a PutRecord(s) response. */
  static final class Result {
    final String shardId;
    final String sequenceNumber;
    final String errorCode;

    Result(String shardId, String sequenceNumber, String errorCode) {
      this.shardId = shardId;
      this.sequenceNumber = sequenceNumber;
      this.errorCode = errorCode;
    }
  }

  /** The stream of a request: {@code StreamName}, else the name in {@code StreamARN}; {name, arn or null}, or null. */
  static String[] stream(String streamName, String streamArn) {
    String arnName = streamOfArn(streamArn);
    if (validStream(streamName)) {
      return new String[] {streamName, streamName.equals(arnName) ? streamArn : null};
    }
    return arnName == null ? null : new String[] {arnName, streamArn};
  }

  /**
   * K3: the attributes of one {@code trailbeam put_record} per entry, in entry order, each with
   * {@code messaging.destination.name}. {@code results} is null when the call failed as a whole with
   * {@code callError}, and every entry with it. An entry Kinesis accepted carries its shard ID and sequence number; a
   * failed one its error code and no key. A null entry, or one with no result, gets no span. {@code requestEntries}
   * is the number of entries in the request: only the first {@link #MAX_PUT_ENTRIES} get spans (so {@code entries}
   * need hold no more), and each of those then carries {@code trailbeam.kinesis.entries_dropped}. When the request
   * has more and the call failed as a whole, only the first entry gets one (see {@link #putSpanLimit}).
   */
  static List<Map<String, Object>> putRecordAttrs(Capture.Config config, String operation, String[] stream,
                                                  List<Entry> entries, int requestEntries, List<Result> results,
                                                  String callError) {
    List<Map<String, Object>> out = new ArrayList<>();
    if (stream == null) {
      return out;
    }
    boolean batch = "PutRecords".equals(operation);
    int limit = putSpanLimit(requestEntries, results == null);
    long dropped = Math.max(0, requestEntries - limit);
    int n = Math.min(entries.size(), limit);
    for (int i = 0; i < n; i++) {
      Entry entry = entries.get(i);
      if (entry == null) {
        continue;
      }
      Result r = null;
      if (results != null) {
        r = i < results.size() ? results.get(i) : null;
        if (r == null) {
          continue;
        }
      }
      Map<String, Object> a = new LinkedHashMap<>();
      a.put("trailbeam.schema_version", SCHEMA_VERSION);
      a.put("trailbeam.kind", KIND_PUT_RECORD);
      a.put("messaging.system.name", SYSTEM);
      a.put("messaging.operation.type", "send");
      a.put("messaging.destination.name", stream[0]);
      if (stream[1] != null) {
        a.put("trailbeam.kinesis.stream_arn", stream[1]);
      }
      if (batch) {
        a.put("trailbeam.kinesis.entry_index", (long) i);
      }
      if (dropped > 0) {
        a.put("trailbeam.kinesis.entries_dropped", dropped);
      }
      if (r == null) {
        a.put("trailbeam.result", "failed");
        a.put("trailbeam.error_code", callError);
      } else if (validShard(r.shardId) && validSequence(r.sequenceNumber)
          && (r.errorCode == null || r.errorCode.isEmpty())) {
        a.put("trailbeam.result", "ok");
        a.put("messaging.message.id", recordId(r.shardId, r.sequenceNumber));
        a.put("trailbeam.kinesis.shard_id", r.shardId);
        a.put("trailbeam.kinesis.sequence_number", r.sequenceNumber);
      } else {
        a.put("trailbeam.result", "failed");
        a.put("trailbeam.error_code",
            r.errorCode != null && ERROR_CODE.matcher(r.errorCode).matches() ? r.errorCode : NO_SEQUENCE);
      }
      if (entry.data != null) {
        a.putAll(dataAttrs(config, stream[0], entry.size, entry.data));
      }
      out.add(a);
    }
    return out;
  }

  // -- the Lambda event (K4, K5) -----------------------------------------------------------------

  /** One {@code aws:kinesis} record of a Lambda event that passed K4's checks. */
  static final class Delivery {
    final String stream;
    final String streamArn;
    final String shardId;
    final String sequenceNumber;
    final Long arrivalMs;
    final byte[] data;

    Delivery(String stream, String streamArn, String shardId, String sequenceNumber, Long arrivalMs, byte[] data) {
      this.stream = stream;
      this.streamArn = streamArn;
      this.shardId = shardId;
      this.sequenceNumber = sequenceNumber;
      this.arrivalMs = arrivalMs;
      this.data = data;
    }

    /** The attributes both spans of the record carry (K4), over the sqs.* kind and system Trailbeam.emit puts first. */
    void base(AttributesBuilder b) {
      b.put("trailbeam.schema_version", SCHEMA_VERSION)
          .put("messaging.system.name", SYSTEM)
          .put("messaging.message.id", recordId(shardId, sequenceNumber))
          .put("trailbeam.kinesis.stream_arn", streamArn)
          .put("trailbeam.kinesis.shard_id", shardId)
          .put("trailbeam.kinesis.sequence_number", sequenceNumber);
    }
  }

  /**
   * K4: the record's fields, or null unless its {@code eventSource} is {@code aws:kinesis}, its
   * {@code eventSourceARN} names a stream, its sequence number is valid and its {@code eventID} is
   * {@code <shard>:<that sequence number>}.
   */
  static Delivery delivery(String eventSource, String eventSourceArn, String eventId, String sequenceNumber,
                           Long arrivalMs, byte[] data) {
    if (!"aws:kinesis".equals(eventSource) || !validSequence(sequenceNumber) || eventId == null) {
      return null;
    }
    String stream = streamOfArn(eventSourceArn);
    int sep = eventId.lastIndexOf(':');
    if (stream == null || sep < 0) {
      return null;
    }
    String shard = eventId.substring(0, sep);
    if (!eventId.substring(sep + 1).equals(sequenceNumber) || !validShard(shard)) {
      return null;
    }
    return new Delivery(stream, eventSourceArn, shard, sequenceNumber,
        arrivalMs != null && arrivalMs > 0 && arrivalMs < MAX_ARRIVAL_MS ? arrivalMs : null, data);
  }

  /**
   * {@code sequence number -> {trailbeam.outcome, trailbeam.kinesis.retry}} for the records of one batch after the
   * handler returned or threw, by Lambda's rules for stream batches (services-kinesis-batchfailurereporting.html):
   *
   * <ul>
   *   <li>a throw fails the whole batch: Lambda retries it from its first record;
   *   <li>with ReportBatchItemFailures on, no list ({@code identifiers} null) or an empty one is a success. Otherwise
   *       Lambda checkpoints at the lowest sequence number listed and retries every record from there;
   *   <li>an identifier that is null (missing, empty, under another key or not text) or not in the batch fails the
   *       whole batch (the last case is not in Lambda's documentation; K9);
   *   <li>with it off, Lambda ignores what the handler returned.
   * </ul>
   */
  static Map<String, String[]> decideOutcomes(List<String> sequenceNumbers, List<String> identifiers,
                                              boolean reportBatchItemFailures, boolean threw) {
    TreeSet<String> order = new TreeSet<>(BY_NUMBER);
    order.addAll(sequenceNumbers);
    Map<String, String[]> out = new LinkedHashMap<>();
    if (order.isEmpty()) {
      return out;
    }
    if (threw) {
      return whole(order, LambdaOutcomes.FAILED_EXCEPTION);
    }
    TreeSet<String> failed = new TreeSet<>(BY_NUMBER);
    if (reportBatchItemFailures && identifiers != null) {
      for (String ident : identifiers) {
        if (ident == null || ident.isEmpty() || !order.contains(ident)) {
          return whole(order, LambdaOutcomes.FAILED_INVALID_RESPONSE);
        }
        failed.add(ident);
      }
    }
    if (failed.isEmpty()) {
      for (String s : order) {
        out.put(s, new String[] {LambdaOutcomes.SUCCESS, RETRY_NONE});
      }
      return out;
    }
    String lowest = failed.first();
    for (String s : order) {
      String outcome = failed.contains(s) ? LambdaOutcomes.FAILED_REPORTED : LambdaOutcomes.SUCCESS;
      int c = BY_NUMBER.compare(s, lowest);
      out.put(s, new String[] {outcome, c < 0 ? RETRY_NONE : c == 0 ? RETRY_FROM_HERE : RETRY_AFTER});
    }
    return out;
  }

  private static Map<String, String[]> whole(TreeSet<String> order, String outcome) {
    Map<String, String[]> out = new LinkedHashMap<>();
    String first = order.first();
    for (String s : order) {
      out.put(s, new String[] {outcome, s.equals(first) ? RETRY_FROM_HERE : RETRY_AFTER});
    }
    return out;
  }

  /** Puts each value of {@code attrs} (String, Long or Boolean) on the builder. */
  static void putAll(AttributesBuilder b, Map<String, Object> attrs) {
    for (Map.Entry<String, Object> a : attrs.entrySet()) {
      Object v = a.getValue();
      if (v instanceof Long) {
        b.put(a.getKey(), (Long) v);
      } else if (v instanceof Boolean) {
        b.put(a.getKey(), (Boolean) v);
      } else if (v != null) {
        b.put(a.getKey(), v.toString());
      }
    }
  }

  /** Lambda's outcome values (section 4.4), without loading LambdaRecorder, which needs the Lambda event types. */
  static final class LambdaOutcomes {
    static final String SUCCESS = "success";
    static final String FAILED_REPORTED = "failed_reported";
    static final String FAILED_INVALID_RESPONSE = "failed_invalid_response";
    static final String FAILED_EXCEPTION = "failed_exception";

    private LambdaOutcomes() {}
  }
}
