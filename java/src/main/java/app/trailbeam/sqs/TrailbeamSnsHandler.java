package app.trailbeam.sqs;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SNSEvent;

/**
 * A base class for a Lambda function subscribed to an SNS topic (contract revision 3.8, section 29). Extend it
 * instead of implementing {@code RequestHandler<SNSEvent, Void>} yourself, and put your code in
 * {@link #handleSnsEvent}:
 *
 * <pre>{@code
 * public class AlertsHandler extends TrailbeamSnsHandler {
 *   protected void handleSnsEvent(SNSEvent event, Context context) {
 *     ...
 *   }
 * }
 * }</pre>
 *
 * <p>Each record gets a {@code trailbeam receive} ({@code sns.deliver}), exported before your code runs, and a
 * {@code trailbeam outcome} ({@code sns.outcome}) after it returns or throws. What you throw reaches Lambda
 * unchanged. To wrap a handler without changing its code, use {@link TrailbeamSnsLambdaWrapper} instead.
 */
public abstract class TrailbeamSnsHandler implements RequestHandler<SNSEvent, Void> {
  private final LambdaRecorder recorder = new LambdaRecorder(System::getenv);

  protected TrailbeamSnsHandler() {
    TrailbeamSqsLambdaWrapper.start();
  }

  /** Your handler. Throw to fail the delivery: Lambda then retries it, by default twice. */
  protected abstract void handleSnsEvent(SNSEvent event, Context context);

  @Override
  public final Void handleRequest(SNSEvent event, Context context) {
    try {
      recorder.invokeSns((e, c) -> {
        handleSnsEvent(e, c);
        return null;
      }, event, context);
      return null;
    } catch (Throwable t) {
      throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(t);
    }
  }
}
