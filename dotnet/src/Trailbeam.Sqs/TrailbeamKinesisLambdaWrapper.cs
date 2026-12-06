using System;
using System.Threading.Tasks;
using Amazon.Lambda.Core;
using Amazon.Lambda.KinesisEvents;

namespace Trailbeam.Sqs
{
    /// <summary>
    /// Traces a Lambda function reading a Kinesis data stream (span-contract-kinesis.md K4, K5) with one line around
    /// its handler's body:
    ///
    /// <code>
    /// public Task&lt;StreamsEventResponse&gt; FunctionHandler(KinesisEvent kinesisEvent, ILambdaContext context) =>
    ///     TrailbeamKinesisLambdaWrapper.HandleAsync(kinesisEvent, context, async (e, c) =>
    ///     {
    ///         ... // your code, unchanged
    ///     });
    /// </code>
    ///
    /// Each <c>aws:kinesis</c> record gets a <c>trailbeam receive</c> of kind <c>kinesis.receive</c>, exported before
    /// your code runs, and a <c>trailbeam outcome</c> of kind <c>kinesis.outcome</c> after it, which says whether Lambda
    /// delivers the record again: your code returns the records that failed in <c>BatchItemFailures</c> (their sequence
    /// numbers), or null, and a throw fails the whole batch. What your code returns or throws reaches Lambda unchanged.
    ///
    /// The wrapper must know whether the event source mapping reports batch item failures
    /// (<c>FunctionResponseTypes</c> <c>ReportBatchItemFailures</c>): by default it reads
    /// <c>TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES</c> (on unless <c>false</c>), or pass it. To trace without
    /// wrapping, extend <see cref="TrailbeamKinesisHandler"/> instead.
    /// </summary>
    public static class TrailbeamKinesisLambdaWrapper
    {
        /// <summary>Runs <paramref name="handler"/> with the spans around it, and returns what it returned.</summary>
        public static Task<StreamsEventResponse> HandleAsync(KinesisEvent kinesisEvent, ILambdaContext context,
            Func<KinesisEvent, ILambdaContext, Task<StreamsEventResponse>> handler) =>
            HandleAsync(kinesisEvent, context, handler, LambdaRecorder.Default.ReportBatchItemFailuresFromEnv());

        /// <summary>
        /// Runs <paramref name="handler"/> with the spans around it, and returns what it returned.
        /// <paramref name="reportBatchItemFailures"/> must match the event source mapping's <c>FunctionResponseTypes</c>.
        /// </summary>
        public static Task<StreamsEventResponse> HandleAsync(KinesisEvent kinesisEvent, ILambdaContext context,
            Func<KinesisEvent, ILambdaContext, Task<StreamsEventResponse>> handler, bool reportBatchItemFailures)
        {
            if (handler == null)
            {
                throw new ArgumentNullException(nameof(handler));
            }
            return LambdaRecorder.Default.InvokeKinesisAsync(kinesisEvent, context, handler, reportBatchItemFailures);
        }

        /// <summary>
        /// Runs a <paramref name="handler"/> that returns no response with the spans around it: the batch succeeds
        /// unless it throws.
        /// </summary>
        public static Task HandleAsync(KinesisEvent kinesisEvent, ILambdaContext context, Func<KinesisEvent, ILambdaContext, Task> handler)
        {
            if (handler == null)
            {
                throw new ArgumentNullException(nameof(handler));
            }
            return LambdaRecorder.Default.InvokeKinesisAsync<object?>(kinesisEvent, context, async (e, c) =>
            {
                await handler(e, c).ConfigureAwait(false);
                return null;
            }, LambdaRecorder.Default.ReportBatchItemFailuresFromEnv());
        }

        /// <summary>
        /// Runs a synchronous <paramref name="handler"/> with the spans around it. The handler runs on the calling
        /// thread; the call returns what it returned when it has, and throws what it threw.
        /// </summary>
        public static StreamsEventResponse Handle(KinesisEvent kinesisEvent, ILambdaContext context,
            Func<KinesisEvent, ILambdaContext, StreamsEventResponse> handler)
        {
            if (handler == null)
            {
                throw new ArgumentNullException(nameof(handler));
            }
            // Nothing in InvokeKinesisAsync awaits anything but the handler's task, which is already complete here, so
            // this never blocks on another thread; GetResult() rethrows the handler's own exception, not an
            // AggregateException.
            return LambdaRecorder.Default.InvokeKinesisAsync(kinesisEvent, context, (e, c) => Task.FromResult(handler(e, c)),
                LambdaRecorder.Default.ReportBatchItemFailuresFromEnv()).GetAwaiter().GetResult();
        }
    }

    /// <summary>
    /// A base class for a Lambda function reading a Kinesis data stream (span-contract-kinesis.md K4, K5). Extend it
    /// instead of writing the handler method yourself, put your code in <see cref="HandleKinesisEventAsync"/>, and set
    /// the function's handler to <c>MyAssembly::MyNamespace.OrdersHandler::FunctionHandler</c>:
    ///
    /// <code>
    /// public class OrdersHandler : TrailbeamKinesisHandler
    /// {
    ///     protected override async Task&lt;StreamsEventResponse&gt; HandleKinesisEventAsync(KinesisEvent kinesisEvent, ILambdaContext context)
    ///     {
    ///         ...
    ///     }
    /// }
    /// </code>
    ///
    /// The spans are those of <see cref="TrailbeamKinesisLambdaWrapper"/>. Override
    /// <see cref="ReportBatchItemFailures"/> when the event source mapping does not report batch item failures. The
    /// constructor also calls <see cref="TrailbeamSqs.Register"/>, so SQS, SNS and Kinesis clients the function creates
    /// afterwards are traced too.
    /// </summary>
    public abstract class TrailbeamKinesisHandler
    {
        /// <summary>Calls <see cref="TrailbeamSqs.Register"/>.</summary>
        protected TrailbeamKinesisHandler()
        {
            TrailbeamSqs.Register();
        }

        /// <summary>
        /// Your handler. Return the records that failed in <c>BatchItemFailures</c>, or null. Throw to fail the whole
        /// batch: Lambda then retries it from its first record.
        /// </summary>
        protected abstract Task<StreamsEventResponse> HandleKinesisEventAsync(KinesisEvent kinesisEvent, ILambdaContext context);

        /// <summary>Whether the event source mapping reports batch item failures (<c>ReportBatchItemFailures</c>). Default true.</summary>
        protected virtual bool ReportBatchItemFailures => true;

        /// <summary>The method Lambda calls: name it in the function's handler string.</summary>
        public Task<StreamsEventResponse> FunctionHandler(KinesisEvent kinesisEvent, ILambdaContext context) =>
            LambdaRecorder.Default.InvokeKinesisAsync(kinesisEvent, context, HandleKinesisEventAsync, ReportBatchItemFailures);
    }
}
