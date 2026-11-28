package trailbeam.kit;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SNSEvent;
import java.time.Instant;
import java.util.Collections;
import java.util.List;

/**
 * The conformance kit's Lambda function for SNS (Java, contract 3.8, SCENARIO-LAMBDA.md step 6). It knows nothing of
 * Trailbeam: the function's handler is {@code app.trailbeam.sqs.TrailbeamSnsLambdaWrapper}, which loads this class
 * from {@code TRAILBEAM_LAMBDA_HANDLER}. A record whose {@code Sns.Message} has the case {@code sns-throw} throws;
 * anything else returns. Its first act is the KIT_HANDLER log line the poller reads.
 */
public class SnsHandler implements RequestHandler<SNSEvent, Void> {
  @Override
  public Void handleRequest(SNSEvent event, Context context) {
    Instant now = Instant.now();
    long started = now.getEpochSecond() * 1_000_000_000L + now.getNano();
    List<SNSEvent.SNSRecord> records = event.getRecords() == null ? Collections.emptyList() : event.getRecords();
    StringBuilder ids = new StringBuilder("[");
    for (SNSEvent.SNSRecord r : records) {
      ids.append(ids.length() > 1 ? "," : "").append(LambdaHandler.json(r.getSNS().getMessageId()));
    }
    String stream = System.getenv("AWS_LAMBDA_LOG_STREAM_NAME");
    System.out.println("KIT_HANDLER {\"started_unix_nano\":\"" + started + "\",\"request_id\":"
        + LambdaHandler.json(context.getAwsRequestId()) + ",\"function_name\":" + LambdaHandler.json(context.getFunctionName())
        + ",\"log_stream\":" + (stream == null ? "null" : LambdaHandler.json(stream)) + ",\"message_ids\":" + ids + "]}");
    System.out.flush();
    for (SNSEvent.SNSRecord r : records) {
      String m = r.getSNS().getMessage();
      if (m != null && m.matches(".*\"case\"\\s*:\\s*\"sns-throw\".*")) {
        throw new RuntimeException("conformance kit: the handler threw (case sns-throw)");
      }
    }
    return null;
  }
}
