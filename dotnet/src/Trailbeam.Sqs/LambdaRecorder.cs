using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Lambda.Core;
using Amazon.Lambda.KinesisEvents;
using Amazon.Lambda.SNSEvents;

namespace Trailbeam.Sqs
{
    /// <summary>
    /// The Lambda wrapper's spans for a function subscribed to an SNS topic (contract revision 3.8, section 29), shared
    /// by <see cref="TrailbeamSnsHandler"/> and <see cref="TrailbeamSnsLambdaWrapper"/>. For each <c>aws:sns</c> record
    /// it emits one <c>trailbeam receive</c> of kind <c>sns.deliver</c> and flushes it before the handler runs, so that a
    /// timeout or out-of-memory kill cannot lose it, and after the handler returns or throws, one
    /// <c>trailbeam outcome</c> of kind <c>sns.outcome</c>. SNS invokes the function asynchronously: there is no
    /// receipt handle, no receive count and no <c>batchItemFailures</c>.
    ///
    /// For a function reading a Kinesis data stream (span-contract-kinesis.md K4, K5), shared by
    /// <see cref="TrailbeamKinesisHandler"/> and <see cref="TrailbeamKinesisLambdaWrapper"/>, it emits one
    /// <c>kinesis.receive</c> per <c>aws:kinesis</c> record, flushed before the handler runs, and one
    /// <c>kinesis.outcome</c> after it, by Lambda's checkpoint rule for the batch.
    ///
    /// Nothing the recorder does can fail the invocation or change what the handler returns or throws.
    /// </summary>
    internal sealed class LambdaRecorder
    {
        internal const string Operation = "LambdaEvent";
        internal const string Source = "lambda";
        internal const string Success = "success";
        internal const string FailedException = "failed_exception";
        internal const string KindSnsDeliver = "sns.deliver";
        internal const string KindSnsOutcome = "sns.outcome";
        internal static readonly TimeSpan FlushTimeout = TimeSpan.FromSeconds(2);
        internal const string EnvReportBatchItemFailures = "TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES";

        private readonly Func<string, string?> _env;

        internal LambdaRecorder(Func<string, string?> env)
        {
            _env = env;
        }

        internal static readonly LambdaRecorder Default = new LambdaRecorder(Environment.GetEnvironmentVariable);

        /// <summary>One <c>aws:sns</c> record that passed section 21.3's checks, with what both of its spans carry.</summary>
        internal sealed class SnsDelivery
        {
            internal SnsDelivery(string topicArn, string messageId, string? subscriptionArn, long? timestampMs, string? publishId)
            {
                TopicArn = topicArn;
                Topic = Sns.TopicName(topicArn);
                MessageId = messageId;
                SubscriptionArn = subscriptionArn;
                TimestampMs = timestampMs;
                PublishId = publishId;
            }

            internal string TopicArn { get; }
            internal string Topic { get; }
            internal string MessageId { get; }
            internal string? SubscriptionArn { get; }
            internal long? TimestampMs { get; }
            internal string? PublishId { get; }

            /// <summary>29.1's attributes that the delivery and its outcome both carry.</summary>
            internal List<KeyValuePair<string, object?>> Base(string kind)
            {
                var b = new List<KeyValuePair<string, object?>>
                {
                    // These two replace the SQS kind and system the runtime puts first.
                    new KeyValuePair<string, object?>("trailbeam.kind", kind),
                    new KeyValuePair<string, object?>("messaging.system.name", Sns.SystemName),
                    new KeyValuePair<string, object?>("messaging.message.id", MessageId),
                    new KeyValuePair<string, object?>("aws.sns.topic.arn", TopicArn),
                };
                Put(b, "trailbeam.sns.subscription_arn", SubscriptionArn);
                return b;
            }
        }

        /// <summary>
        /// Section 29.1: the event's <c>aws:sns</c> records whose <c>Sns</c> object has a <c>Type</c> of
        /// <c>Notification</c> and a valid <c>MessageId</c> and <c>TopicArn</c>; any other record gets no span. Nothing
        /// else (<c>Message</c>, <c>Subject</c>, the signature) is read.
        /// </summary>
        internal static List<SnsDelivery> SnsRecords(SNSEvent? snsEvent)
        {
            var output = new List<SnsDelivery>();
            if (snsEvent?.Records == null)
            {
                return output;
            }
            foreach (SNSEvent.SNSRecord r in snsEvent.Records)
            {
                SNSEvent.SNSMessage? sns = r == null || r.EventSource != "aws:sns" ? null : r.Sns;
                if (sns == null || sns.Type != "Notification")
                {
                    continue;
                }
                string? mid = sns.MessageId;
                string? arn = sns.TopicArn;
                if (mid == null || arn == null || !Sns.MessageId.IsMatch(mid) || !Sns.TopicArn.IsMatch(arn))
                {
                    continue;
                }
                string? publishId = null;
                if (sns.MessageAttributes != null && sns.MessageAttributes.TryGetValue(Sns.PublishIdAttribute, out var a) && a != null)
                {
                    publishId = Sns.PublishIdOf(a.Type, a.Value);
                }
                output.Add(new SnsDelivery(arn, mid, Sns.SubscriptionArn(r!.EventSubscriptionArn, arn), Sns.TimestampMs(sns.Timestamp), publishId));
            }
            return output;
        }

        /// <summary>
        /// Runs <paramref name="handler"/> on an SNS event with the spans around it, and returns what it returned or
        /// throws what it threw. Lambda ignores what an asynchronous invocation returns, so the outcome is
        /// <c>success</c> or <c>failed_exception</c>.
        /// </summary>
        internal async Task<T> InvokeSnsAsync<T>(SNSEvent snsEvent, ILambdaContext? context, Func<SNSEvent, ILambdaContext, Task<T>> handler)
        {
            List<SnsDelivery> deliveries;
            try
            {
                deliveries = SnsRecords(snsEvent);
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("lambda records", e);
                deliveries = new List<SnsDelivery>();
            }
            if (deliveries.Count == 0)
            {
                return await handler(snsEvent, context!).ConfigureAwait(false);
            }
            TrailbeamRuntime? tb = null;
            ActivityContext? parent = null;
            try
            {
                tb = TrailbeamRuntime.Get();
                parent = Parent(_env);
                SnsReceives(tb, deliveries, context, parent);
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("lambda receive spans", e);
            }
            T result;
            try
            {
                result = await handler(snsEvent, context!).ConfigureAwait(false);
            }
            catch (Exception err)
            {
                SnsOutcomes(tb, deliveries, context, parent, err);
                throw;
            }
            SnsOutcomes(tb, deliveries, context, parent, null);
            return result;
        }

        // -- Kinesis Data Streams (span-contract-kinesis.md) -------------------------------------------------------

        /// <summary>
        /// Whether the event source mapping reports batch item failures: true unless
        /// <c>TRAILBEAM_LAMBDA_REPORT_BATCH_ITEM_FAILURES</c> is <c>false</c>, as for the Java wrapper.
        /// </summary>
        internal bool ReportBatchItemFailuresFromEnv()
        {
            string? v = _env(EnvReportBatchItemFailures);
            return v == null || Capture.AsciiLower(v.Trim()) != "false";
        }

        /// <summary>
        /// K4: the event's <c>aws:kinesis</c> records that pass K4's checks; any other record gets no span. The Lambda
        /// serializer has decoded each record's base64 <c>data</c> already; it is read only to count its bytes, unless
        /// body capture is on for the stream. The partition key is never read.
        /// </summary>
        internal static List<Kinesis.Delivery> KinesisRecords(KinesisEvent? kinesisEvent)
        {
            var output = new List<Kinesis.Delivery>();
            if (kinesisEvent?.Records == null)
            {
                return output;
            }
            foreach (KinesisEvent.KinesisEventRecord r in kinesisEvent.Records)
            {
                KinesisEvent.Record? k = r?.Kinesis;
                if (k == null)
                {
                    continue;
                }
                Kinesis.Delivery? d = Kinesis.DeliveryOf(r!.EventSource, r.EventSourceARN, r.EventId, k.SequenceNumber,
                    Kinesis.ArrivalMs(k.ApproximateArrivalTimestamp), k.Data);
                if (d != null)
                {
                    output.Add(d);
                }
            }
            return output;
        }

        /// <summary>The sequence numbers of every <c>aws:kinesis</c> record, spans or not: what <c>batchItemFailures</c> may name.</summary>
        internal static List<string> KinesisSequenceNumbers(KinesisEvent? kinesisEvent)
        {
            var output = new List<string>();
            if (kinesisEvent?.Records == null)
            {
                return output;
            }
            foreach (KinesisEvent.KinesisEventRecord r in kinesisEvent.Records)
            {
                string? seq = r == null || r.EventSource != "aws:kinesis" ? null : r.Kinesis?.SequenceNumber;
                if (Kinesis.ValidSequence(seq))
                {
                    output.Add(seq!);
                }
            }
            return output;
        }

        /// <summary>
        /// The <c>itemIdentifier</c>s of what a stream handler returned, or null when it returned no list (null, or a
        /// <see cref="StreamsEventResponse"/> without <c>BatchItemFailures</c>). A null entry, or one without an
        /// identifier, is null: Lambda can't read it, so it fails the batch (K5).
        /// </summary>
        internal static List<string?>? StreamFailureIdentifiers(object? result)
        {
            IList<StreamsEventResponse.BatchItemFailure>? items = (result as StreamsEventResponse)?.BatchItemFailures;
            if (items == null)
            {
                return null;
            }
            var output = new List<string?>();
            foreach (StreamsEventResponse.BatchItemFailure? item in items)
            {
                output.Add(item?.ItemIdentifier);
            }
            return output;
        }

        /// <summary>
        /// K4, K5: runs <paramref name="handler"/> on a Kinesis event, with one <c>kinesis.receive</c> before it and one
        /// <c>kinesis.outcome</c> after it per <c>aws:kinesis</c> record, and returns what it returned or throws what it
        /// threw. What it returned is read as a <see cref="StreamsEventResponse"/> when
        /// <paramref name="reportBatchItemFailures"/> is on.
        /// </summary>
        internal async Task<T> InvokeKinesisAsync<T>(KinesisEvent kinesisEvent, ILambdaContext? context,
            Func<KinesisEvent, ILambdaContext, Task<T>> handler, bool reportBatchItemFailures)
        {
            List<Kinesis.Delivery> records;
            try
            {
                records = KinesisRecords(kinesisEvent);
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("lambda records", e);
                records = new List<Kinesis.Delivery>();
            }
            if (records.Count == 0)
            {
                return await handler(kinesisEvent, context!).ConfigureAwait(false);
            }
            TrailbeamRuntime? tb = null;
            ActivityContext? parent = null;
            try
            {
                tb = TrailbeamRuntime.Get();
                parent = Parent(_env);
                KinesisReceives(tb, records, context, parent);
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("lambda receive spans", e);
            }
            T result;
            try
            {
                result = await handler(kinesisEvent, context!).ConfigureAwait(false);
            }
            catch (Exception err)
            {
                KinesisOutcomes(tb, kinesisEvent, records, context, parent, null, reportBatchItemFailures, err);
                throw;
            }
            KinesisOutcomes(tb, kinesisEvent, records, context, parent, result, reportBatchItemFailures, null);
            return result;
        }

        private void KinesisReceives(TrailbeamRuntime tb, List<Kinesis.Delivery> records, ILambdaContext? context, ActivityContext? parent)
        {
            string? clientId = ClientId();
            // Lambda's poller read the shard out of the wrapper's sight, as for an SQS record (section 2): the span ends
            // now, its start is not observed, and it has a "returned" tick and no "issued" tick (2a).
            DateTimeOffset t = DateTimeOffset.UtcNow;
            CallOrder.Tick returned = CallOrder.Next();
            string? thread = Thread.CurrentThread.Name;
            int size = records.Count;
            for (int index = 0; index < size; index++)
            {
                Kinesis.Delivery d = records[index];
                var b = d.Base(Kinesis.KindReceive);
                if (d.ArrivalMs != null)
                {
                    b.Add(new KeyValuePair<string, object?>("trailbeam.kinesis.arrival_timestamp_ms", d.ArrivalMs.Value));
                }
                Faas(b, context);
                b.Add(new KeyValuePair<string, object?>("trailbeam.batch.size", (long)size));
                b.Add(new KeyValuePair<string, object?>("trailbeam.batch.index", (long)index));
                if (d.Data != null)
                {
                    try
                    {
                        b.AddRange(Kinesis.DataAttrs(tb.Capture, d.Stream, d.Data.Length, d.Data.ToArray));
                    }
                    catch (Exception e)
                    {
                        TrailbeamEventSource.Log.Failed("record data attributes", e);
                        b.Add(new KeyValuePair<string, object?>("trailbeam.body.capture_status", Capture.StatusRedactionFailed));
                    }
                }
                b.Add(new KeyValuePair<string, object?>("trailbeam.start_observed", false));
                tb.Emit(TrailbeamRuntime.SpanReceive, Operation, Source, clientId, d.Stream, null, b, parent, t, t, thread, null, returned);
            }
            Flush();
        }

        private void KinesisOutcomes(TrailbeamRuntime? tb, KinesisEvent kinesisEvent, List<Kinesis.Delivery> records, ILambdaContext? context,
            ActivityContext? parent, object? result, bool reportBatchItemFailures, Exception? err)
        {
            if (tb == null)
            {
                return;
            }
            try
            {
                var decided = Kinesis.DecideOutcomes(KinesisSequenceNumbers(kinesisEvent),
                    err != null ? null : StreamFailureIdentifiers(result), reportBatchItemFailures, err != null);
                string? clientId = ClientId();
                // The outcome is decided now, after the handler returned or threw: one moment, one tick.
                DateTimeOffset t = DateTimeOffset.UtcNow;
                CallOrder.Tick tick = CallOrder.Next();
                string? thread = Thread.CurrentThread.Name;
                int size = records.Count;
                for (int index = 0; index < size; index++)
                {
                    Kinesis.Delivery d = records[index];
                    var o = decided[d.SequenceNumber];
                    var b = d.Base(Kinesis.KindOutcome);
                    b.Add(new KeyValuePair<string, object?>("trailbeam.outcome", o.Outcome));
                    b.Add(new KeyValuePair<string, object?>("trailbeam.kinesis.retry", o.Retry));
                    if (err != null)
                    {
                        b.Add(new KeyValuePair<string, object?>("trailbeam.error_type", ErrorType(err)));
                        Put(b, "trailbeam.error_message", Capture.ErrorMessage(tb.Capture, d.Stream, err.Message));
                    }
                    Faas(b, context);
                    b.Add(new KeyValuePair<string, object?>("trailbeam.batch.size", (long)size));
                    b.Add(new KeyValuePair<string, object?>("trailbeam.batch.index", (long)index));
                    tb.Emit(TrailbeamRuntime.SpanOutcome, Operation, Source, clientId, d.Stream, null, b, parent, t, t, thread, tick, tick);
                }
                Flush();
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("lambda outcome spans", e);
            }
        }

        private void SnsReceives(TrailbeamRuntime tb, List<SnsDelivery> deliveries, ILambdaContext? context, ActivityContext? parent)
        {
            string? clientId = ClientId();
            // SNS invoked the function through Lambda's asynchronous queue, out of the wrapper's sight: all it knows is
            // that the delivery happened no later than now (section 2), so the span ends now and its start is marked as
            // not observed. Likewise the call order (2a): one "returned" tick and no "issued" tick.
            DateTimeOffset t = DateTimeOffset.UtcNow;
            CallOrder.Tick returned = CallOrder.Next();
            string? thread = Thread.CurrentThread.Name;
            foreach (SnsDelivery d in deliveries)
            {
                var b = d.Base(KindSnsDeliver);
                // 21.3's attributes: the Sns object is the envelope, so 21.5's join applies unchanged
                b.Add(new KeyValuePair<string, object?>("trailbeam.sns.message_id", d.MessageId));
                b.Add(new KeyValuePair<string, object?>("trailbeam.sns.topic_arn", d.TopicArn));
                if (d.TimestampMs != null)
                {
                    b.Add(new KeyValuePair<string, object?>("trailbeam.sns.timestamp_ms", d.TimestampMs.Value));
                }
                Put(b, "trailbeam.sns.publish_id", d.PublishId);
                Faas(b, context);
                b.Add(new KeyValuePair<string, object?>("trailbeam.start_observed", false));
                tb.Emit(TrailbeamRuntime.SpanReceive, Operation, Source, clientId, d.Topic, null, b, parent, t, t, thread, null, returned);
            }
            Flush();
        }

        private void SnsOutcomes(TrailbeamRuntime? tb, List<SnsDelivery> deliveries, ILambdaContext? context, ActivityContext? parent,
            Exception? err)
        {
            if (tb == null)
            {
                return;
            }
            try
            {
                string? clientId = ClientId();
                // The outcome is decided now, after the handler returned or threw: one moment, one tick.
                DateTimeOffset t = DateTimeOffset.UtcNow;
                CallOrder.Tick tick = CallOrder.Next();
                string? thread = Thread.CurrentThread.Name;
                foreach (SnsDelivery d in deliveries)
                {
                    var b = d.Base(KindSnsOutcome);
                    b.Add(new KeyValuePair<string, object?>("trailbeam.outcome", err == null ? Success : FailedException));
                    if (err != null)
                    {
                        b.Add(new KeyValuePair<string, object?>("trailbeam.error_type", ErrorType(err)));
                        Put(b, "trailbeam.error_message", Capture.ErrorMessage(tb.Capture, d.Topic, err.Message));
                    }
                    Faas(b, context);
                    tb.Emit(TrailbeamRuntime.SpanOutcome, Operation, Source, clientId, d.Topic, null, b, parent, t, t, thread, tick, tick);
                }
                Flush();
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("lambda outcome spans", e);
            }
        }

        /// <summary>
        /// The exception's type name, never its message (messages often hold message contents): what the .NET Lambda
        /// runtime reports as the invocation's <c>errorType</c> (<c>Exception.GetType().Name</c>).
        /// </summary>
        internal static string ErrorType(Exception err) => err.GetType().Name;

        /// <summary>Flush, but never hold the invocation longer than the flush timeout or fail it.</summary>
        private static void Flush()
        {
            try
            {
                TrailbeamRuntime.Flush(FlushTimeout);
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("lambda flush", e);
            }
        }

        /// <summary>One Lambda execution environment = one log stream (section 5); else the runtime's service.instance.id.</summary>
        private string? ClientId()
        {
            string? stream = _env("AWS_LAMBDA_LOG_STREAM_NAME");
            return string.IsNullOrEmpty(stream) ? null : stream;
        }

        private void Faas(List<KeyValuePair<string, object?>> b, ILambdaContext? context)
        {
            string? name = context?.FunctionName;
            Put(b, "faas.name", string.IsNullOrEmpty(name) ? _env("AWS_LAMBDA_FUNCTION_NAME") : name);
            Put(b, "faas.invocation_id", context?.AwsRequestId);
        }

        /// <summary>
        /// The span active at invocation time (section 2): the current <see cref="Activity"/> (OpenTelemetry's Lambda
        /// instrumentation starts one around the handler), else the invocation's X-Ray header, which the .NET Lambda
        /// runtime puts in <c>_X_AMZN_TRACE_ID</c> before each invocation. Without either, the spans are roots.
        /// </summary>
        internal static ActivityContext? Parent(Func<string, string?> env)
        {
            Activity? current = Activity.Current;
            if (current != null && current.TraceId != default)
            {
                return current.Context;
            }
            string? header = env("_X_AMZN_TRACE_ID");
            return string.IsNullOrEmpty(header) ? null : TraceHeaders.FromXray(header);
        }

        private static void Put(List<KeyValuePair<string, object?>> b, string name, string? value)
        {
            if (!string.IsNullOrEmpty(value))
            {
                b.Add(new KeyValuePair<string, object?>(name, value)); // section 3: an absent value is omitted, never ""
            }
        }
    }
}
