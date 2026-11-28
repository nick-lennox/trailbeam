package app.trailbeam.sqs;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.KinesisEvent;
import com.amazonaws.services.lambda.runtime.events.StreamsEventResponse;

/**
 * A base class for a Lambda function reading a Kinesis data stream (contract/span-contract-kinesis.md K4, K5). Extend
 * it instead of implementing {@code RequestHandler<KinesisEvent, StreamsEventResponse>} yourself, and put your code in
 * {@link #handleKinesisEvent}:
 *
 * <pre>{@code
 * public class OrdersHandler extends TrailbeamKinesisHandler {
 *   protected StreamsEventResponse handleKinesisEvent(KinesisEvent event, Context context) {
 *     ...
 *   }
 * }
 * }</pre>
 *
 * <p>Each record gets a {@code trailbeam receive} ({@code kinesis.receive}), exported before your code runs, and a
 * {@code trailbeam outcome} ({@code kinesis.outcome}) after it returns or throws. Return the records that failed in
 * {@code batchItemFailures} (their sequence numbers), or null. {@link #reportBatchItemFailures} must match the event
 * source mapping's {@code FunctionResponseTypes}. To wrap a handler without changing its code, use
 * {@link TrailbeamKinesisLambdaWrapper} instead.
 */
public abstract class TrailbeamKinesisHandler implements RequestHandler<KinesisEvent, StreamsEventResponse> {
  private final LambdaRecorder recorder = new LambdaRecorder(System::getenv);

  protected TrailbeamKinesisHandler() {
    TrailbeamSqsLambdaWrapper.start();
  }

  /** Your handler. Throw to fail the whole batch: Lambda then retries it from its first record. */
  protected abstract StreamsEventResponse handleKinesisEvent(KinesisEvent event, Context context);

  /** Whether the event source mapping reports batch item failures ({@code ReportBatchItemFailures}). Default true. */
  protected boolean reportBatchItemFailures() {
    return true;
  }

  @Override
  public final StreamsEventResponse handleRequest(KinesisEvent event, Context context) {
    try {
      return (StreamsEventResponse) recorder.invokeKinesis(this::handleKinesisEvent, event, context,
          reportBatchItemFailures());
    } catch (Throwable t) {
      throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(t);
    }
  }
}
