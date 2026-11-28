package app.trailbeam.sqs;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.KinesisEvent;
import com.amazonaws.services.lambda.runtime.events.StreamsEventResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * Wraps the handler of a Lambda function reading a Kinesis data stream (contract/span-contract-kinesis.md K4, K5),
 * with no change to its code. Set the function's handler to
 * {@code app.trailbeam.sqs.TrailbeamKinesisLambdaWrapper::handleRequest} and name your own handler in
 * {@code TRAILBEAM_LAMBDA_HANDLER}, as for {@link TrailbeamSqsLambdaWrapper}: {@code com.example.OrdersHandler} for a
 * {@code RequestHandler<KinesisEvent, ...>}, or {@code com.example.OrdersHandler::handle} for a public method that
 * takes {@code (KinesisEvent, Context)} or {@code (KinesisEvent)}.
 *
 * <p>Each {@code aws:kinesis} record gets a {@code trailbeam receive} of kind {@code kinesis.receive}, exported before
 * your handler runs, and a {@code trailbeam outcome} of kind {@code kinesis.outcome} after it, which says whether
 * Lambda delivers the record again. Your handler returns a {@link StreamsEventResponse}, a {@code Map} of the same
 * shape, or nothing; the wrapper hands it to Lambda as a {@code StreamsEventResponse}. Set
 * {@code TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES} to {@code false} when the event source mapping does not report
 * batch item failures. What your handler throws reaches Lambda unchanged.
 */
public final class TrailbeamKinesisLambdaWrapper implements RequestHandler<KinesisEvent, StreamsEventResponse> {
  private final LambdaRecorder recorder;
  private final LambdaRecorder.Handler<KinesisEvent> target;
  private final boolean reportBatchItemFailures;

  /** Called by the Lambda runtime once per execution environment, at init: loads the handler named in the environment. */
  public TrailbeamKinesisLambdaWrapper() {
    this(System::getenv);
  }

  TrailbeamKinesisLambdaWrapper(Function<String, String> env) {
    TrailbeamSqsLambdaWrapper.start();
    this.recorder = new LambdaRecorder(env);
    this.target = TrailbeamSqsLambdaWrapper.load(env.apply(TrailbeamSqsLambdaWrapper.HANDLER_VARIABLE),
        KinesisEvent.class, TrailbeamKinesisLambdaWrapper.class);
    String report = env.apply("TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES");
    this.reportBatchItemFailures = report == null || !"false".equalsIgnoreCase(report.trim());
  }

  @Override
  public StreamsEventResponse handleRequest(KinesisEvent event, Context context) {
    Object result;
    try {
      result = recorder.invokeKinesis(target, event, context, reportBatchItemFailures);
    } catch (Throwable t) {
      throw TrailbeamSqsLambdaWrapper.<RuntimeException>rethrow(t);
    }
    return toResponse(result);
  }

  /** What the handler returned, as the StreamsEventResponse Lambda reads. */
  static StreamsEventResponse toResponse(Object result) {
    if (result == null || result instanceof StreamsEventResponse) {
      return (StreamsEventResponse) result;
    }
    List<String> ids = LambdaRecorder.streamFailureIdentifiers(result);
    if (ids == null && !(result instanceof java.util.Map)
        && !(result instanceof com.amazonaws.services.lambda.runtime.events.SQSBatchResponse)) {
      Trailbeam.warnOnce("lambda-kinesis-result", "trailbeam: the Lambda handler returned a "
          + result.getClass().getName() + ", not a StreamsEventResponse; the wrapper returns nothing to Lambda in its place");
      return null;
    }
    StreamsEventResponse out = new StreamsEventResponse();
    if (ids != null) {
      List<StreamsEventResponse.BatchItemFailure> items = new ArrayList<>();
      for (String id : ids) {
        items.add(new StreamsEventResponse.BatchItemFailure(id)); // an unreadable entry fails the batch, as recorded
      }
      out.setBatchItemFailures(items);
    }
    return out;
  }
}
