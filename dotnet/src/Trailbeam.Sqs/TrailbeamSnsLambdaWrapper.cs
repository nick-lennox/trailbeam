using System;
using System.Threading.Tasks;
using Amazon.Lambda.Core;
using Amazon.Lambda.SNSEvents;

namespace Trailbeam.Sqs
{
    /// <summary>
    /// Traces a Lambda function subscribed to an SNS topic (contract revision 3.8, section 29) with one line around
    /// its handler's body:
    ///
    /// <code>
    /// public Task FunctionHandler(SNSEvent snsEvent, ILambdaContext context) =>
    ///     TrailbeamSnsLambdaWrapper.HandleAsync(snsEvent, context, async (e, c) =>
    ///     {
    ///         ... // your code, unchanged
    ///     });
    /// </code>
    ///
    /// Each <c>aws:sns</c> record gets a <c>trailbeam receive</c> of kind <c>sns.deliver</c>, exported before your code
    /// runs, and a <c>trailbeam outcome</c> of kind <c>sns.outcome</c> after it returns (<c>success</c>) or throws
    /// (<c>failed_exception</c>, with the exception's type name). What your code returns or throws reaches Lambda
    /// unchanged, so Lambda retries a failed event as usual. To trace without wrapping, extend
    /// <see cref="TrailbeamSnsHandler"/> instead.
    /// </summary>
    public static class TrailbeamSnsLambdaWrapper
    {
        /// <summary>Runs <paramref name="handler"/> with the spans around it.</summary>
        public static Task HandleAsync(SNSEvent snsEvent, ILambdaContext context, Func<SNSEvent, ILambdaContext, Task> handler)
        {
            if (handler == null)
            {
                throw new ArgumentNullException(nameof(handler));
            }
            return LambdaRecorder.Default.InvokeSnsAsync<object?>(snsEvent, context, async (e, c) =>
            {
                await handler(e, c).ConfigureAwait(false);
                return null;
            });
        }

        /// <summary>Runs <paramref name="handler"/> with the spans around it, and returns what it returned.</summary>
        public static Task<T> HandleAsync<T>(SNSEvent snsEvent, ILambdaContext context, Func<SNSEvent, ILambdaContext, Task<T>> handler)
        {
            if (handler == null)
            {
                throw new ArgumentNullException(nameof(handler));
            }
            return LambdaRecorder.Default.InvokeSnsAsync(snsEvent, context, handler);
        }

        /// <summary>
        /// Runs a synchronous <paramref name="handler"/> with the spans around it. The handler runs on the calling
        /// thread; the call returns when it has, and throws what it threw.
        /// </summary>
        public static void Handle(SNSEvent snsEvent, ILambdaContext context, Action<SNSEvent, ILambdaContext> handler)
        {
            if (handler == null)
            {
                throw new ArgumentNullException(nameof(handler));
            }
            // Nothing in InvokeSnsAsync awaits anything but the handler's task, which is already complete here, so
            // this never blocks on another thread; GetResult() rethrows the handler's own exception, not an
            // AggregateException.
            LambdaRecorder.Default.InvokeSnsAsync<object?>(snsEvent, context, (e, c) =>
            {
                handler(e, c);
                return Task.FromResult<object?>(null);
            }).GetAwaiter().GetResult();
        }
    }

    /// <summary>
    /// A base class for a Lambda function subscribed to an SNS topic (contract revision 3.8, section 29). Extend it
    /// instead of writing the handler method yourself, put your code in <see cref="HandleSnsEventAsync"/>, and set the
    /// function's handler to <c>MyAssembly::MyNamespace.AlertsHandler::FunctionHandler</c>:
    ///
    /// <code>
    /// public class AlertsHandler : TrailbeamSnsHandler
    /// {
    ///     protected override async Task HandleSnsEventAsync(SNSEvent snsEvent, ILambdaContext context)
    ///     {
    ///         ...
    ///     }
    /// }
    /// </code>
    ///
    /// The spans are those of <see cref="TrailbeamSnsLambdaWrapper"/>. The constructor also calls
    /// <see cref="TrailbeamSqs.Register"/>, so SQS and SNS clients the function creates afterwards are traced too.
    /// </summary>
    public abstract class TrailbeamSnsHandler
    {
        /// <summary>Calls <see cref="TrailbeamSqs.Register"/>.</summary>
        protected TrailbeamSnsHandler()
        {
            TrailbeamSqs.Register();
        }

        /// <summary>Your handler. Throw to fail the delivery: Lambda then retries it, by default twice.</summary>
        protected abstract Task HandleSnsEventAsync(SNSEvent snsEvent, ILambdaContext context);

        /// <summary>The method Lambda calls: name it in the function's handler string.</summary>
        public Task FunctionHandler(SNSEvent snsEvent, ILambdaContext context) =>
            TrailbeamSnsLambdaWrapper.HandleAsync(snsEvent, context, HandleSnsEventAsync);
    }
}
