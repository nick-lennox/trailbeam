package trailbeam.kit;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.KinesisEvent;
import com.amazonaws.services.lambda.runtime.events.StreamsEventResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The conformance kit's Lambda function for a Kinesis data stream (Java, span-contract-kinesis.md, SCENARIO-LAMBDA.md
 * step 7). It knows nothing of Trailbeam: the function's handler is {@code app.trailbeam.sqs.TrailbeamKinesisLambdaWrapper},
 * which loads this class from {@code TRAILBEAM_LAMBDA_HANDLER}. Each record's data is {@code {"case": ...}}: it throws
 * if any is {@code kinesis-throw}, and otherwise lists the {@code kinesis-report} records' sequence numbers in
 * {@code batchItemFailures}. Its first act is the KIT_HANDLER log line the poller reads.
 */
public class KinesisHandler implements RequestHandler<KinesisEvent, StreamsEventResponse> {
  @Override
  public StreamsEventResponse handleRequest(KinesisEvent event, Context context) {
    Instant now = Instant.now();
    long started = now.getEpochSecond() * 1_000_000_000L + now.getNano();
    List<KinesisEvent.KinesisEventRecord> records = event.getRecords() == null ? Collections.emptyList() : event.getRecords();
    StringBuilder ids = new StringBuilder("[");
    for (KinesisEvent.KinesisEventRecord r : records) {
      ids.append(ids.length() > 1 ? "," : "").append(LambdaHandler.json(r.getEventID()));
    }
    String stream = System.getenv("AWS_LAMBDA_LOG_STREAM_NAME");
    System.out.println("KIT_HANDLER {\"started_unix_nano\":\"" + started + "\",\"request_id\":"
        + LambdaHandler.json(context.getAwsRequestId()) + ",\"function_name\":" + LambdaHandler.json(context.getFunctionName())
        + ",\"log_stream\":" + (stream == null ? "null" : LambdaHandler.json(stream)) + ",\"message_ids\":" + ids + "]}");
    System.out.flush();
    List<StreamsEventResponse.BatchItemFailure> failures = new ArrayList<>();
    for (KinesisEvent.KinesisEventRecord r : records) {
      ByteBuffer data = r.getKinesis().getData().duplicate();
      byte[] bytes = new byte[data.remaining()];
      data.get(bytes);
      String text = new String(bytes, StandardCharsets.UTF_8);
      if (text.matches(".*\"case\"\\s*:\\s*\"kinesis-throw\".*")) {
        throw new RuntimeException("conformance kit: the handler threw (case kinesis-throw)");
      }
      if (text.matches(".*\"case\"\\s*:\\s*\"kinesis-report\".*")) {
        failures.add(new StreamsEventResponse.BatchItemFailure(r.getKinesis().getSequenceNumber()));
      }
    }
    StreamsEventResponse out = new StreamsEventResponse();
    out.setBatchItemFailures(failures);
    return out;
  }
}
