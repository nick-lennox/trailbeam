package app.trailbeam.sqs;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SNSEvent;
import java.util.function.Function;

/**
 * Wraps the handler of a Lambda function subscribed to an SNS topic (contract revision 3.8, section 29), with no
 * change to its code. Set the function's handler to {@code app.trailbeam.sqs.TrailbeamSnsLambdaWrapper::handleRequest}
 * and name your own handler in {@code TRAILBEAM_LAMBDA_HANDLER}, as for {@link TrailbeamSqsLambdaWrapper}:
 * {@code com.example.AlertsHandler} for a {@code RequestHandler<SNSEvent, ...>}, or
 * {@code com.example.AlertsHandler::handle} for a public method that takes {@code (SNSEvent, Context)} or
 * {@code (SNSEvent)}.
 *
 * <p>Each {@code aws:sns} record gets a {@code trailbeam receive} of kind {@code sns.deliver}, exported before your
 * handler runs, and a {@code trailbeam outcome} of kind {@code sns.outcome} after it returns ({@code success}) or
 * throws ({@code failed_exception}). What your handler returns is handed to Lambda unchanged; Lambda ignores it for
 * an SNS trigger. What it throws reaches Lambda unchanged, so Lambda retries the event as usual.
 */
public final class TrailbeamSnsLambdaWrapper implements RequestHandler<SNSEvent, Object> {
  private final LambdaRecorder recorder;
  private final LambdaRecorder.Handler<SNSEvent> target;

  /** Called by the Lambda runtime once per execution environment, at init: loads the handler named in the environment. */
  public TrailbeamSnsLambdaWrapper() {
    this(System::getenv);
  }

  TrailbeamSnsLambdaWrapper(Function<String, String> env) {
    TrailbeamSqsLambdaWrapper.start();
    this.recorder = new LambdaRecorder(env);
    this.target = TrailbeamSqsLambdaWrapper.load(env.apply(TrailbeamSqsLambdaWrapper.HANDLER_VARIABLE), SNSEvent.class,
        TrailbeamSnsLambdaWrapper.class);
  }

  @Override
  public Object handleRequest(SNSEvent event, Context context) {
    try {
      return recorder.invokeSns(target, event, context);
    } catch (Throwable t) {
      throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(t);
    }
  }
}
