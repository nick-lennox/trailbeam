using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Runtime;
using Amazon.Runtime.Internal;
using Amazon.SQS.Model;
using KinesisModel = Amazon.Kinesis.Model;
using SnsModel = Amazon.SimpleNotificationService.Model;

namespace Trailbeam.Sqs
{
    /// <summary>
    /// Trailbeam's AWS SDK for .NET pipeline handler: one span per SQS message, receipt handle or purge (contract
    /// sections 4.1 to 4.3 and 18), one per message an SNS topic accepted (section 21), and one per entry of a Kinesis
    /// <c>PutRecord</c> or <c>PutRecords</c> call (span-contract-kinesis.md K3). <see cref="TrailbeamSqs.Register"/> adds
    /// it, before the SDK's <c>Marshaller</c>, to every SQS, SNS and Kinesis client created afterwards.
    ///
    /// Where it sits: the SDK's own <c>MetricsHandler</c>, the outermost handler, starts the stock span that
    /// OpenTelemetry.Instrumentation.AWS records, so that span is <see cref="Activity.Current"/> here, whichever of
    /// the two customizers was registered first. Before the marshaller, so a <c>ReceiveMessage</c> can still ask for
    /// the attributes Trailbeam needs.
    ///
    /// The handler never throws into the application's call: what it adds is in try blocks, and the SDK's own
    /// exception is rethrown untouched.
    /// </summary>
    internal sealed class TrailbeamSqsPipelineHandler : PipelineHandler
    {
        /// <summary>System attributes the receive hook asks for (section 4.2).</summary>
        internal static readonly IReadOnlyList<string> ReceiveSystemAttributes = new[]
        {
            "ApproximateReceiveCount",
            "SentTimestamp",
            "ApproximateFirstReceiveTimestamp",
            "AWSTraceHeader",
            "DeadLetterQueueSourceArn", // 3.1: set only on a receive from a dead-letter queue
            "MessageGroupId", // 3.2: FIFO queues (and fair standard queues)
            "SequenceNumber", // 3.2: FIFO queues only
        };

        /// <summary>The state of one SQS call.</summary>
        private sealed class Call
        {
            internal Call(string operation, string? threadName, CallOrder.Tick issued, DateTimeOffset start, ActivityContext? parent)
            {
                Operation = operation;
                ThreadName = threadName;
                Issued = issued;
                Start = start;
                Parent = parent;
            }

            internal string Operation { get; }
            internal string? ThreadName { get; }
            internal CallOrder.Tick Issued { get; }
            internal DateTimeOffset Start { get; }
            internal ActivityContext? Parent { get; set; }
            internal Action? Restore { get; set; }

            /// <summary>Section 21.2, per message of a publish: the publish ID added, or why none was.</summary>
            internal KeyValuePair<string, object?>[]? Injected { get; set; }
        }

        public override void InvokeSync(IExecutionContext executionContext)
        {
            Call? call = Begin(executionContext);
            try
            {
                base.InvokeSync(executionContext);
            }
            catch (Exception e)
            {
                Finish(call, executionContext, e);
                throw;
            }
            Finish(call, executionContext, null);
        }

        public override async Task<T> InvokeAsync<T>(IExecutionContext executionContext)
        {
            Call? call = Begin(executionContext);
            T result;
            try
            {
                result = await base.InvokeAsync<T>(executionContext).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                Finish(call, executionContext, e);
                throw;
            }
            Finish(call, executionContext, null);
            return result;
        }

        // -- before the call -------------------------------------------------------------------------------

        private static Call? Begin(IExecutionContext ec)
        {
            try
            {
                AmazonWebServiceRequest? request = ec.RequestContext?.OriginalRequest;
                string? op = Operation(request);
                if (op == null)
                {
                    return null;
                }
                TrailbeamRuntime tb = TrailbeamRuntime.Get();
                TrailbeamRuntime.InfoOnce("active", "Trailbeam pipeline handler active: SQS calls are traced (trailbeam "
                    + TrailbeamRuntime.Version + ", exporting to " + tb.Endpoint + ")");
                Activity? current = Activity.Current;
                ActivityContext? parent = current != null && current.TraceId != default ? current.Context : (ActivityContext?)null;
                // Section 2a: the issued tick just before the start time is read. This handler runs before the SDK
                // marshals, signs and sends the request (and before any retry), so the start is a lower bound.
                CallOrder.Tick issued = CallOrder.Next();
                var call = new Call(op, Thread.CurrentThread.Name, issued, DateTimeOffset.UtcNow, parent);
                if (request is ReceiveMessageRequest r)
                {
                    UseCopy(ec, call, request, WithReceiveNames(r, tb.Capture.TenantAttribute));
                }
                else if (request is SnsModel.PublishRequest || request is SnsModel.PublishBatchRequest)
                {
                    try
                    {
                        UseCopy(ec, call, request, InjectPublishIds(call, request, tb.SnsInject));
                    }
                    catch (Exception e)
                    {
                        // The publish goes on as the caller made it, and still gets its span.
                        call.Restore?.Invoke();
                        call.Restore = null;
                        call.Injected = null;
                        TrailbeamEventSource.Log.Failed("publish request", e);
                    }
                }
                return call;
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("request", e);
                return null;
            }
        }

        internal static string? Operation(AmazonWebServiceRequest? request)
        {
            switch (request)
            {
                case SendMessageRequest _: return "SendMessage";
                case SendMessageBatchRequest _: return "SendMessageBatch";
                case ReceiveMessageRequest _: return "ReceiveMessage";
                case DeleteMessageRequest _: return "DeleteMessage";
                case DeleteMessageBatchRequest _: return "DeleteMessageBatch";
                case ChangeMessageVisibilityRequest _: return "ChangeMessageVisibility";
                case ChangeMessageVisibilityBatchRequest _: return "ChangeMessageVisibilityBatch";
                case PurgeQueueRequest _: return "PurgeQueue";
                // Section 21.1: a publish without a TopicArn (a phone number, a mobile endpoint) has no span and is
                // not changed.
                case SnsModel.PublishRequest p: return string.IsNullOrEmpty(p.TopicArn) ? null : "Publish";
                case SnsModel.PublishBatchRequest p: return string.IsNullOrEmpty(p.TopicArn) ? null : "PublishBatch";
                // Kinesis K3: a request with no valid stream gets no span, decided after the call.
                case KinesisModel.PutRecordRequest _: return "PutRecord";
                case KinesisModel.PutRecordsRequest _: return "PutRecords";
                default: return null;
            }
        }

        /// <summary>
        /// The SDK marshals <see cref="IRequestContext.OriginalRequest"/>, the caller's own object. To send more than
        /// the caller set, the handler hands this call's request context a copy instead and puts the caller's object
        /// back when the call returns. The context belongs to this one call, so overlapping calls that share a request
        /// object (QV-948) never see each other's changes, and the caller's request, lists, entries and attribute
        /// maps are never written to (section 21.2).
        /// </summary>
        private static void UseCopy(IExecutionContext ec, Call call, AmazonWebServiceRequest original, AmazonWebServiceRequest? copy)
        {
            if (copy == null)
            {
                return;
            }
            IRequestContext context = ec.RequestContext;
            context.OriginalRequest = copy;
            call.Restore = () => context.OriginalRequest = original;
        }

        private static readonly MethodInfo MemberwiseCloneMethod =
            typeof(object).GetMethod("MemberwiseClone", BindingFlags.Instance | BindingFlags.NonPublic)!;

        /// <summary>
        /// A shallow copy of an SDK model object: every field, including ones a later SDK version adds, so the copy
        /// sends exactly what the caller's object would. Only fields the handler then replaces on the copy differ.
        /// </summary>
        internal static T ShallowCopy<T>(T o) where T : class => (T)MemberwiseCloneMethod.Invoke(o, null)!;

        /// <summary>
        /// Asks for the system attributes Trailbeam needs (section 4.2), the configured tenant attribute and the
        /// Extended Client's size attributes (15.2), keeping everything the caller asked for. That changes what SQS
        /// returns, not the message's state. Returns a copy of the request that asks for them, or null if the caller's
        /// already does; the caller's request and lists are not changed (see <see cref="UseCopy"/>).
        /// </summary>
        internal static ReceiveMessageRequest? WithReceiveNames(ReceiveMessageRequest r, string? tenantAttribute)
        {
#pragma warning disable CS0618 // AttributeNames is deprecated for MessageSystemAttributeNames; callers may still use it
            List<string>? legacy = r.AttributeNames;
            List<string>? current = r.MessageSystemAttributeNames;
            List<string>? messageNames = r.MessageAttributeNames;

            var asked = new HashSet<string>(StringComparer.Ordinal);
            if (legacy != null)
            {
                asked.UnionWith(legacy);
            }
            if (current != null)
            {
                asked.UnionWith(current);
            }
            var missing = new List<string>();
            if (!asked.Contains("All"))
            {
                foreach (string n in ReceiveSystemAttributes)
                {
                    if (!asked.Contains(n))
                    {
                        missing.Add(n);
                    }
                }
            }
            bool changedSystem = missing.Count > 0;
            List<string>? newLegacy = null;
            List<string>? newCurrent = null;
            if (changedSystem)
            {
                // A caller that uses only the deprecated AttributeNames keeps using it.
                if (legacy != null && legacy.Count > 0 && (current == null || current.Count == 0))
                {
                    newLegacy = new List<string>(legacy);
                    newLegacy.AddRange(missing);
                }
                else
                {
                    newCurrent = current == null ? new List<string>() : new List<string>(current);
                    newCurrent.AddRange(missing);
                }
            }

            var wanted = new List<string>();
            if (tenantAttribute != null)
            {
                wanted.Add(tenantAttribute);
            }
            wanted.AddRange(Capture.OffloadedSizeAttributes);
            var messageAsked = messageNames == null ? new List<string>() : new List<string>(messageNames);
            bool changedMessage = false;
            if (!messageAsked.Contains("All") && !messageAsked.Contains(".*"))
            {
                foreach (string name in wanted)
                {
                    if (!messageAsked.Contains(name))
                    {
                        messageAsked.Add(name);
                        changedMessage = true;
                    }
                }
            }
            if (!changedSystem && !changedMessage)
            {
                return null;
            }
            ReceiveMessageRequest copy = ShallowCopy(r);
            if (newLegacy != null)
            {
                copy.AttributeNames = newLegacy;
            }
            if (newCurrent != null)
            {
                copy.MessageSystemAttributeNames = newCurrent;
            }
            if (changedMessage)
            {
                copy.MessageAttributeNames = messageAsked;
            }
            return copy;
#pragma warning restore CS0618
        }

        /// <summary>
        /// Section 21.2: adds a <c>trailbeam.publish_id</c> to each message of a <c>Publish</c> or <c>PublishBatch</c>
        /// that can take one, and records on the call what each message got. Returns a copy of the request that carries
        /// the IDs, or null if no message gets one: each such message's copy has a copy of its attribute dictionary,
        /// and a batch's copy has its own entry list. The caller's request, entries, dictionaries and values are never
        /// changed (see <see cref="UseCopy"/>).
        /// </summary>
        private static AmazonWebServiceRequest? InjectPublishIds(Call call, AmazonWebServiceRequest request, bool inject)
        {
            var entries = new List<Sns.Entry>();
            var originals = new List<Dictionary<string, SnsModel.MessageAttributeValue>?>();
            var p = request as SnsModel.PublishRequest;
            var b = request as SnsModel.PublishBatchRequest;
            SnsModel.PublishBatchRequestEntry?[]? batch = null;
            if (p != null)
            {
                entries.Add(new Sns.Entry(p.Message, p.Subject, p.MessageStructure, p.MessageAttributes));
                originals.Add(p.MessageAttributes);
            }
            else if (b?.PublishBatchRequestEntries != null)
            {
                batch = b.PublishBatchRequestEntries.ToArray();
                foreach (SnsModel.PublishBatchRequestEntry? x in batch)
                {
                    entries.Add(x == null
                        ? new Sns.Entry(null, null, null, null)
                        : new Sns.Entry(x.Message, x.Subject, x.MessageStructure, x.MessageAttributes));
                    originals.Add(x?.MessageAttributes);
                }
            }
            string?[] reasons = Sns.Decide(inject, entries);
            var injected = new KeyValuePair<string, object?>[entries.Count];
            var withId = new Dictionary<string, SnsModel.MessageAttributeValue>?[entries.Count];
            bool any = false;
            for (int i = 0; i < entries.Count; i++)
            {
                if (batch != null && batch[i] == null)
                {
                    continue;
                }
                if (reasons[i] != null)
                {
                    injected[i] = new KeyValuePair<string, object?>("trailbeam.sns.publish_id_skipped", reasons[i]);
                    continue;
                }
                withId[i] = Sns.WithPublishId(originals[i], out string id);
                any = true;
                injected[i] = new KeyValuePair<string, object?>("trailbeam.sns.publish_id", id);
            }
            call.Injected = injected;
            if (!any)
            {
                return null;
            }
            if (p != null)
            {
                SnsModel.PublishRequest copy = ShallowCopy(p);
                copy.MessageAttributes = withId[0];
                return copy;
            }
            var sent = new List<SnsModel.PublishBatchRequestEntry>(batch!.Length);
            for (int i = 0; i < batch.Length; i++)
            {
                SnsModel.PublishBatchRequestEntry? entry = batch[i];
                if (entry != null && withId[i] != null)
                {
                    entry = ShallowCopy(entry);
                    entry.MessageAttributes = withId[i];
                }
                sent.Add(entry!);
            }
            SnsModel.PublishBatchRequest batchCopy = ShallowCopy(b!);
            batchCopy.PublishBatchRequestEntries = sent;
            return batchCopy;
        }

        // -- after the call --------------------------------------------------------------------------------

        private static void Finish(Call? call, IExecutionContext ec, Exception? error)
        {
            if (call == null)
            {
                return;
            }
            // Section 2: the span ends when the response (or error) arrived; the returned tick just after.
            DateTimeOffset end = DateTimeOffset.UtcNow;
            CallOrder.Tick returned = CallOrder.Next();
            // What was sent: this call's copy, if it has one (the spans describe it; their indices are its entries').
            AmazonWebServiceRequest? request = ec.RequestContext?.OriginalRequest;
            try
            {
                call.Restore?.Invoke(); // first, so the SDK and outer handlers get the caller's object back whatever happens
                if (request == null)
                {
                    return;
                }
                if (call.Parent == null)
                {
                    // No ambient span: a trace header another handler put on the request (the X-Ray SDK's, say).
                    call.Parent = TraceHeaders.Parent(ec.RequestContext?.Request?.Headers);
                }
                TrailbeamRuntime tb = TrailbeamRuntime.Get();
                var emit = new Emitter(tb, call, end, returned);
                AmazonWebServiceResponse? response = error == null ? ec.ResponseContext?.Response : null;
                switch (request)
                {
                    case SendMessageRequest r: OnSend(emit, r, response as SendMessageResponse); break;
                    case SendMessageBatchRequest r: OnSendBatch(emit, r, response as SendMessageBatchResponse); break;
                    case ReceiveMessageRequest r: OnReceive(emit, r, response as ReceiveMessageResponse); break;
                    case PurgeQueueRequest r: OnPurge(emit, r, response, error); break;
                    case SnsModel.PublishRequest r: OnPublish(emit, r, response as SnsModel.PublishResponse); break;
                    case SnsModel.PublishBatchRequest r: OnPublishBatch(emit, r, response as SnsModel.PublishBatchResponse); break;
                    case KinesisModel.PutRecordRequest _:
                    case KinesisModel.PutRecordsRequest _: OnPutRecords(emit, request, response, error); break;
                    default: OnSettle(emit, request, response, error); break;
                }
            }
            catch (Exception e)
            {
                TrailbeamEventSource.Log.Failed("response", e);
            }
        }

        /// <summary>Emits the spans of one call: every span shares the call's interval and ticks.</summary>
        private sealed class Emitter
        {
            internal Emitter(TrailbeamRuntime tb, Call call, DateTimeOffset end, CallOrder.Tick returned)
            {
                Tb = tb;
                CallState = call;
                End = end;
                Returned = returned;
            }

            internal TrailbeamRuntime Tb { get; }
            internal Call CallState { get; }
            internal DateTimeOffset End { get; }
            internal CallOrder.Tick Returned { get; }

            internal void Span(string name, string? queueUrl, List<KeyValuePair<string, object?>> attrs) =>
                Tb.Emit(name, CallState.Operation, queueUrl, attrs, CallState.Parent, CallState.Start, End,
                    CallState.ThreadName, CallState.Issued, Returned);

            /// <summary>A span to an SNS topic: its name is the destination, and there is no queue URL.</summary>
            internal void TopicSpan(string name, string topicArn, List<KeyValuePair<string, object?>> attrs) =>
                Tb.Emit(name, CallState.Operation, "client", Tb.ClientId, Sns.TopicName(topicArn), null, attrs, CallState.Parent,
                    CallState.Start, End, CallState.ThreadName, CallState.Issued, Returned);

            /// <summary>A span to a Kinesis stream: its name is the destination, and there is no queue URL.</summary>
            internal void StreamSpan(string name, string stream, List<KeyValuePair<string, object?>> attrs) =>
                Tb.Emit(name, CallState.Operation, "client", Tb.ClientId, stream, null, attrs, CallState.Parent,
                    CallState.Start, End, CallState.ThreadName, CallState.Issued, Returned);

            internal KeyValuePair<string, object?>? Injected(int index) =>
                CallState.Injected != null && index < CallState.Injected.Length && CallState.Injected[index].Key != null
                    ? CallState.Injected[index]
                    : (KeyValuePair<string, object?>?)null;
        }

        private static void OnSend(Emitter e, SendMessageRequest req, SendMessageResponse? r)
        {
            if (r == null || string.IsNullOrEmpty(r.MessageId))
            {
                return;
            }
            var b = Attrs();
            Put(b, "messaging.message.id", r.MessageId);
            Contents(e.Tb, b, req.QueueUrl, req.MessageBody, StringValues(req.MessageAttributes), r.MD5OfMessageBody);
            Fifo(b, req.MessageGroupId, r.SequenceNumber);
            e.Span(TrailbeamRuntime.SpanSend, req.QueueUrl, b);
        }

        private static void OnSendBatch(Emitter e, SendMessageBatchRequest req, SendMessageBatchResponse? r)
        {
            if (r == null)
            {
                return;
            }
            var entries = new Dictionary<string, SendMessageBatchRequestEntry>(StringComparer.Ordinal);
            foreach (var entry in req.Entries ?? new List<SendMessageBatchRequestEntry>())
            {
                if (entry?.Id != null)
                {
                    entries[entry.Id] = entry;
                }
            }
            // Only entries SQS accepted: a failed entry has no message ID and produces no span (section 4.1).
            foreach (var ok in r.Successful ?? new List<SendMessageBatchResultEntry>())
            {
                if (ok == null || string.IsNullOrEmpty(ok.MessageId))
                {
                    continue;
                }
                var b = Attrs();
                Put(b, "messaging.message.id", ok.MessageId);
                Put(b, "trailbeam.batch_entry_id", ok.Id);
                if (ok.Id != null && entries.TryGetValue(ok.Id, out var sent))
                {
                    // the body comes from the request entry with the same Id
                    Contents(e.Tb, b, req.QueueUrl, sent.MessageBody, StringValues(sent.MessageAttributes), ok.MD5OfMessageBody);
                    Fifo(b, sent.MessageGroupId, ok.SequenceNumber);
                }
                e.Span(TrailbeamRuntime.SpanSend, req.QueueUrl, b);
            }
        }

        private static void OnReceive(Emitter e, ReceiveMessageRequest req, ReceiveMessageResponse? r)
        {
            if (r?.Messages == null)
            {
                return;
            }
            foreach (Message m in r.Messages)
            {
                if (m == null || string.IsNullOrEmpty(m.ReceiptHandle) || string.IsNullOrEmpty(m.MessageId))
                {
                    continue;
                }
                e.Tb.Handles.Put(m.ReceiptHandle, m.MessageId);
                Dictionary<string, string> a = m.Attributes ?? new Dictionary<string, string>();
                var b = Attrs();
                Put(b, "messaging.message.id", m.MessageId);
                Hash(e.Tb, b, m.ReceiptHandle);
                PutLong(b, "trailbeam.receive_count", Get(a, "ApproximateReceiveCount"));
                PutLong(b, "trailbeam.sent_timestamp_ms", Get(a, "SentTimestamp"));
                PutLong(b, "trailbeam.first_receive_timestamp_ms", Get(a, "ApproximateFirstReceiveTimestamp"));
                Put(b, "trailbeam.aws_trace_header", Get(a, "AWSTraceHeader"));
                Put(b, "trailbeam.dead_letter_queue_source_arn", Get(a, "DeadLetterQueueSourceArn"));
                Fifo(b, Get(a, "MessageGroupId"), Get(a, "SequenceNumber"));
                Contents(e.Tb, b, req.QueueUrl, m.Body, StringValues(m.MessageAttributes), m.MD5OfBody);
                e.Span(TrailbeamRuntime.SpanReceive, req.QueueUrl, b);
            }
        }

        /// <summary>Section 21.1: one <c>trailbeam publish</c> for a <c>Publish</c> SNS accepted. A failed one has no span.</summary>
        private static void OnPublish(Emitter e, SnsModel.PublishRequest req, SnsModel.PublishResponse? r)
        {
            if (r == null || string.IsNullOrEmpty(r.MessageId) || string.IsNullOrEmpty(req.TopicArn))
            {
                return;
            }
            e.TopicSpan(TrailbeamRuntime.SpanPublish, req.TopicArn,
                PublishAttrs(req.TopicArn, r.MessageId, null, e.Injected(0), req.Message, req.MessageStructure, req.MessageGroupId, r.SequenceNumber));
        }

        /// <summary>Section 21.1: one <c>trailbeam publish</c> per <c>Successful[]</c> entry, matched to its request entry by <c>Id</c>.</summary>
        private static void OnPublishBatch(Emitter e, SnsModel.PublishBatchRequest req, SnsModel.PublishBatchResponse? r)
        {
            if (r?.Successful == null || string.IsNullOrEmpty(req.TopicArn))
            {
                return;
            }
            var byId = new Dictionary<string, int>(StringComparer.Ordinal);
            var sent = req.PublishBatchRequestEntries ?? new List<SnsModel.PublishBatchRequestEntry>();
            for (int i = 0; i < sent.Count; i++)
            {
                if (sent[i]?.Id != null && !byId.ContainsKey(sent[i].Id))
                {
                    byId[sent[i].Id] = i;
                }
            }
            foreach (var ok in r.Successful)
            {
                if (ok == null || string.IsNullOrEmpty(ok.MessageId))
                {
                    continue;
                }
                SnsModel.PublishBatchRequestEntry? entry = null;
                KeyValuePair<string, object?>? injected = null;
                if (ok.Id != null && byId.TryGetValue(ok.Id, out int index))
                {
                    entry = sent[index];
                    injected = e.Injected(index);
                }
                e.TopicSpan(TrailbeamRuntime.SpanPublish, req.TopicArn, PublishAttrs(req.TopicArn, ok.MessageId, ok.Id, injected,
                    entry?.Message, entry?.MessageStructure, entry?.MessageGroupId, ok.SequenceNumber));
            }
        }

        private static List<KeyValuePair<string, object?>> PublishAttrs(string topicArn, string messageId, string? entryId,
            KeyValuePair<string, object?>? injected, string? message, string? messageStructure, string? groupId, string? sequenceNumber)
        {
            var b = Attrs();
            b.Add(new KeyValuePair<string, object?>("aws.sns.topic.arn", topicArn));
            b.Add(new KeyValuePair<string, object?>("messaging.message.id", messageId));
            Put(b, "trailbeam.batch_entry_id", entryId);
            if (injected != null)
            {
                b.Add(injected.Value);
            }
            // With MessageStructure json, Message holds one text per protocol: not the size any subscriber gets.
            if (message != null && Capture.AsciiLower(messageStructure ?? string.Empty) != "json")
            {
                b.Add(new KeyValuePair<string, object?>("messaging.message.body.size", Capture.Utf8Length(message)));
            }
            Fifo(b, groupId, sequenceNumber);
            return b;
        }

        /// <summary>
        /// Kinesis K3: one <c>trailbeam put_record</c> per entry of a <c>PutRecord</c> or <c>PutRecords</c> call, accepted
        /// or failed; every entry of a call that failed as a whole fails with the call's error code. Only the entries
        /// that get spans are looked at (the first 500, or the first one of a longer request Kinesis rejected), and an
        /// entry's data is copied out only when capture is on for the stream. The partition key is never read.
        /// </summary>
        private static void OnPutRecords(Emitter e, AmazonWebServiceRequest request, AmazonWebServiceResponse? response, Exception? error)
        {
            string? callError = PlainCode(CallError(response, error));
            var entries = new List<Kinesis.Entry?>();
            List<Kinesis.Result?>? results = null;
            int requestEntries;
            (string Name, string? Arn)? stream;
            if (request is KinesisModel.PutRecordRequest one)
            {
                stream = Kinesis.StreamOf(one.StreamName, one.StreamARN);
                entries.Add(PutEntry(one.Data));
                requestEntries = 1;
                if (callError == null)
                {
                    var r = response as KinesisModel.PutRecordResponse;
                    results = new List<Kinesis.Result?> { new Kinesis.Result(r?.ShardId, r?.SequenceNumber, null) };
                }
            }
            else if (request is KinesisModel.PutRecordsRequest batch)
            {
                stream = Kinesis.StreamOf(batch.StreamName, batch.StreamARN);
                List<KinesisModel.PutRecordsRequestEntry> records = batch.Records ?? new List<KinesisModel.PutRecordsRequestEntry>();
                requestEntries = records.Count;
                int limit = Math.Min(records.Count, Kinesis.PutSpanLimit(requestEntries, callError != null));
                for (int i = 0; i < limit; i++)
                {
                    entries.Add(records[i] == null ? null : PutEntry(records[i].Data));
                }
                if (callError == null)
                {
                    List<KinesisModel.PutRecordsResultEntry> got = (response as KinesisModel.PutRecordsResponse)?.Records
                        ?? new List<KinesisModel.PutRecordsResultEntry>();
                    results = new List<Kinesis.Result?>();
                    for (int i = 0; i < Math.Min(got.Count, Kinesis.MaxPutEntries); i++)
                    {
                        var r = got[i];
                        results.Add(r == null ? null : new Kinesis.Result(r.ShardId, r.SequenceNumber, r.ErrorCode));
                    }
                }
            }
            else
            {
                return;
            }
            if (stream == null)
            {
                return;
            }
            foreach (var a in Kinesis.PutRecordAttrs(e.Tb.Capture, e.CallState.Operation, stream, entries, requestEntries, results, callError))
            {
                e.StreamSpan(Kinesis.SpanPutRecord, stream.Value.Name, a);
            }
        }

        /// <summary>
        /// One entry's data: its length now, and a copy only if capture asks for it. The SDK marshals the whole stream
        /// (<see cref="System.IO.MemoryStream.ToArray"/>), whatever its position, so both read it whole too.
        /// </summary>
        private static Kinesis.Entry PutEntry(System.IO.MemoryStream? data) =>
            data == null ? new Kinesis.Entry(0, null) : new Kinesis.Entry(data.Length, data.ToArray);

        /// <summary>3.3 (section 18): one span per PurgeQueue call, ok or failed. SQS does not say which messages went.</summary>
        private static void OnPurge(Emitter e, PurgeQueueRequest req, AmazonWebServiceResponse? response, Exception? error)
        {
            string? code = CallError(response, error);
            var b = Attrs();
            b.Add(new KeyValuePair<string, object?>("trailbeam.result", code == null ? "ok" : "failed"));
            Put(b, "trailbeam.error_code", PlainCode(code));
            e.Span(TrailbeamRuntime.SpanPurge, req.QueueUrl, b);
        }

        /// <summary>One handle (or batch entry) of a settle call.</summary>
        private struct Settle
        {
            internal string? EntryId;
            internal string? Handle;
            internal int? VisibilityTimeout;
        }

        private static void OnSettle(Emitter e, AmazonWebServiceRequest request, AmazonWebServiceResponse? response, Exception? error)
        {
            string spanName;
            string queueUrl;
            bool batch;
            var entries = new List<Settle>();
            var okIds = new HashSet<string>(StringComparer.Ordinal);
            var failed = new Dictionary<string, string>(StringComparer.Ordinal);
            switch (request)
            {
                case DeleteMessageRequest r:
                    spanName = TrailbeamRuntime.SpanDelete;
                    queueUrl = r.QueueUrl;
                    batch = false;
                    entries.Add(new Settle { Handle = r.ReceiptHandle });
                    break;
                case DeleteMessageBatchRequest r:
                    spanName = TrailbeamRuntime.SpanDelete;
                    queueUrl = r.QueueUrl;
                    batch = true;
                    foreach (var x in r.Entries ?? new List<DeleteMessageBatchRequestEntry>())
                    {
                        entries.Add(new Settle { EntryId = x?.Id, Handle = x?.ReceiptHandle });
                    }
                    if (response is DeleteMessageBatchResponse dres)
                    {
                        foreach (var ok in dres.Successful ?? new List<DeleteMessageBatchResultEntry>())
                        {
                            if (ok?.Id != null)
                            {
                                okIds.Add(ok.Id);
                            }
                        }
                        CollectFailed(dres.Failed, failed);
                    }
                    break;
                case ChangeMessageVisibilityRequest r:
                    spanName = TrailbeamRuntime.SpanChangeVisibility;
                    queueUrl = r.QueueUrl;
                    batch = false;
                    entries.Add(new Settle { Handle = r.ReceiptHandle, VisibilityTimeout = r.VisibilityTimeout });
                    break;
                case ChangeMessageVisibilityBatchRequest r:
                    spanName = TrailbeamRuntime.SpanChangeVisibility;
                    queueUrl = r.QueueUrl;
                    batch = true;
                    foreach (var x in r.Entries ?? new List<ChangeMessageVisibilityBatchRequestEntry>())
                    {
                        entries.Add(new Settle { EntryId = x?.Id, Handle = x?.ReceiptHandle, VisibilityTimeout = x?.VisibilityTimeout });
                    }
                    if (response is ChangeMessageVisibilityBatchResponse cres)
                    {
                        foreach (var ok in cres.Successful ?? new List<ChangeMessageVisibilityBatchResultEntry>())
                        {
                            if (ok?.Id != null)
                            {
                                okIds.Add(ok.Id);
                            }
                        }
                        CollectFailed(cres.Failed, failed);
                    }
                    break;
                default:
                    return;
            }

            // If the call failed as a whole (an error response, or an exception before any response), every handle
            // in it gets a failed span (section 4.3).
            string? callError = CallError(response, error);
            foreach (Settle s in entries)
            {
                if (string.IsNullOrEmpty(s.Handle))
                {
                    continue;
                }
                string? err;
                if (callError != null)
                {
                    err = callError;
                }
                else if (!batch || (s.EntryId != null && okIds.Contains(s.EntryId)))
                {
                    err = null;
                }
                else
                {
                    err = s.EntryId != null && failed.TryGetValue(s.EntryId, out string? code) ? code : "MissingFromResponse";
                }
                var b = Attrs();
                Hash(e.Tb, b, s.Handle!);
                Put(b, "messaging.message.id", e.Tb.Handles.Get(s.Handle!));
                if (batch)
                {
                    Put(b, "trailbeam.batch_entry_id", s.EntryId);
                }
                if (spanName == TrailbeamRuntime.SpanChangeVisibility && s.VisibilityTimeout != null)
                {
                    b.Add(new KeyValuePair<string, object?>("trailbeam.visibility_timeout", (long)s.VisibilityTimeout.Value)); // 0 is a real value
                }
                b.Add(new KeyValuePair<string, object?>("trailbeam.result", err == null ? "ok" : "failed"));
                Put(b, "trailbeam.error_code", err);
                e.Span(spanName, queueUrl, b);
                if (err == null && spanName == TrailbeamRuntime.SpanDelete)
                {
                    e.Tb.Handles.Remove(s.Handle!);
                }
            }
        }

        private static void CollectFailed(List<BatchResultErrorEntry>? entries, Dictionary<string, string> output)
        {
            foreach (var f in entries ?? new List<BatchResultErrorEntry>())
            {
                if (f?.Id != null)
                {
                    output[f.Id] = string.IsNullOrEmpty(f.Code) ? "Failed" : f.Code;
                }
            }
        }

        // -- attribute helpers -----------------------------------------------------------------------------

        /// <summary>The error of a whole call, or null if SQS answered with success.</summary>
        internal static string? CallError(AmazonWebServiceResponse? response, Exception? error)
        {
            if (error == null)
            {
                return response == null ? "NoResponse" : null;
            }
            // The name reported is the service's error code, else the first exception that is not a wrapper.
            Exception? t = error;
            for (int i = 0; i < 8 && t != null; i++)
            {
                if (t is AmazonServiceException se)
                {
                    return string.IsNullOrEmpty(se.ErrorCode) ? t.GetType().Name : se.ErrorCode;
                }
                bool wrapper = t is AggregateException || t.GetType() == typeof(AmazonClientException);
                if (!wrapper || t.InnerException == null)
                {
                    return t.GetType().Name;
                }
                t = t.InnerException;
            }
            return error.GetType().Name;
        }

        /// <summary>An error code without a protocol namespace (<c>com.amazonaws.sqs#QueueDoesNotExist</c>), section 18.</summary>
        internal static string? PlainCode(string? code)
        {
            if (string.IsNullOrEmpty(code))
            {
                return null;
            }
            string plain = code!.Substring(code.LastIndexOf('#') + 1);
            return plain.Length == 0 ? null : plain;
        }

        private static List<KeyValuePair<string, object?>> Attrs() => new List<KeyValuePair<string, object?>>();

        private static void Hash(TrailbeamRuntime tb, List<KeyValuePair<string, object?>> b, string handle)
        {
            b.Add(new KeyValuePair<string, object?>("trailbeam.receipt_handle.hmac", tb.Hasher.Hash(handle)));
            b.Add(new KeyValuePair<string, object?>("trailbeam.receipt_handle.key_id", tb.Hasher.KeyId));
        }

        /// <summary>3.2 (section 15): body size, tenant, and the body itself for a queue that opted in.</summary>
        private static void Contents(TrailbeamRuntime tb, List<KeyValuePair<string, object?>> b, string? queueUrl, string? body,
            Dictionary<string, string> attributes, string? md5)
        {
            string? queue = string.IsNullOrEmpty(queueUrl) ? null : TrailbeamRuntime.QueueName(queueUrl!);
            foreach (var a in Capture.ContentAttrs(tb.Capture, queue, body, attributes, md5))
            {
                b.Add(new KeyValuePair<string, object?>(a.Key, a.Value));
            }
        }

        /// <summary>Each message attribute's <c>StringValue</c>, by name (binary attributes have none).</summary>
        private static Dictionary<string, string> StringValues(Dictionary<string, MessageAttributeValue>? attributes)
        {
            var output = new Dictionary<string, string>(StringComparer.Ordinal);
            if (attributes != null)
            {
                foreach (var a in attributes)
                {
                    if (a.Value?.StringValue != null)
                    {
                        output[a.Key] = a.Value.StringValue;
                    }
                }
            }
            return output;
        }

        private static void Fifo(List<KeyValuePair<string, object?>> b, string? groupId, string? sequenceNumber)
        {
            Put(b, "trailbeam.message_group_id", groupId);
            Put(b, "trailbeam.sequence_number", sequenceNumber);
        }

        private static string? Get(Dictionary<string, string> a, string name) => a.TryGetValue(name, out string? v) ? v : null;

        private static void Put(List<KeyValuePair<string, object?>> b, string name, string? value)
        {
            if (!string.IsNullOrEmpty(value))
            {
                b.Add(new KeyValuePair<string, object?>(name, value)); // section 3: an absent value is omitted, never ""
            }
        }

        private static void PutLong(List<KeyValuePair<string, object?>> b, string name, string? value)
        {
            if (!string.IsNullOrEmpty(value)
                && long.TryParse(value!.Trim(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long v))
            {
                b.Add(new KeyValuePair<string, object?>(name, v));
            }
        }
    }
}
