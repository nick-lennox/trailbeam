using System;
using System.Collections.Generic;
using System.Text;
using System.Text.RegularExpressions;

namespace Trailbeam.Sqs
{
    /// <summary>
    /// Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): the attributes of the pipeline
    /// handler's <c>trailbeam put_record</c> spans (K3) and of the Lambda wrapper's <c>kinesis.receive</c> and
    /// <c>kinesis.outcome</c> spans (K4, K5), and Lambda's checkpoint rule for a batch of stream records. The Python
    /// (<c>_kinesis.py</c>), Node.js (<c>kinesis.js</c>) and Java (<c>Kinesis.java</c>) packages do the same.
    ///
    /// A stream record is keyed by its stream, shard and sequence number (K2). Its data is read only to count its
    /// bytes, unless body capture is on for the stream: only then is it decoded as UTF-8 and captured as an SQS body is
    /// (K6). Its partition key is never read.
    /// </summary>
    internal static class Kinesis
    {
        internal const string SystemName = "aws.kinesis";
        internal const long SchemaVersion = 4;

        /// <summary>
        /// K4: an arrival time at or above 1e11 seconds (the year 5138) is not a time in seconds. (The .NET Lambda
        /// serializer reads a number above the last second of the year 9999 as milliseconds already, so only times
        /// from 5138 to 9999 are dropped here.)
        /// </summary>
        internal const long MaxArrivalMs = 100_000_000_000_000L;

        internal const string SpanPutRecord = "trailbeam put_record";
        internal const string KindPutRecord = "kinesis.put_record";
        internal const string KindReceive = "kinesis.receive";
        internal const string KindOutcome = "kinesis.outcome";
        internal const string NoSequence = "NoSequenceNumber"; // an entry accepted without a valid shard ID and sequence number
        internal const string StatusNotText = "not_text"; // K6: the record's data is not UTF-8 text, so it is not exported

        // trailbeam.kinesis.retry on a kinesis.outcome (K5): what Lambda does with this record next.
        internal const string RetryNone = "none";
        internal const string RetryFromHere = "from_this_record";
        internal const string RetryAfter = "after_earlier_failure";

        // Lambda's outcome values (section 4.4).
        internal const string Success = "success";
        internal const string FailedReported = "failed_reported";
        internal const string FailedInvalidResponse = "failed_invalid_response";
        internal const string FailedException = "failed_exception";

        /// <summary>K3: a PutRecords call gets spans for its first 500 entries only, the most Kinesis takes in one call.</summary>
        internal const int MaxPutEntries = 500;

        // Kinesis API patterns (API_PutRecords.html, API_PutRecordsResultEntry.html). [0-9], never \d (Unicode digits),
        // and \z, never $ (which also matches before a final \n), as in the other packages.
        private const RegexOptions Ascii = RegexOptions.CultureInvariant;
        private static readonly Regex Stream = new Regex("^[a-zA-Z0-9_.-]{1,128}\\z", Ascii);
        private static readonly Regex StreamArn =
            new Regex("^arn:aws[a-z-]*:kinesis:[a-z0-9-]{1,32}:[0-9]{12}:stream/([a-zA-Z0-9_.-]{1,128})\\z", Ascii);
        private static readonly Regex Sequence = new Regex("^(?:0|[1-9][0-9]{0,128})\\z", Ascii);
        private static readonly Regex ErrorCode = new Regex("^[A-Za-z0-9_.:#-]{1,128}\\z", Ascii);

        /// <summary>Sequence numbers compared as numbers (up to 129 digits, no leading zero): by length, then as text.</summary>
        internal static readonly IComparer<string> ByNumber = Comparer<string>.Create((a, b) =>
        {
            int c = a.Length.CompareTo(b.Length);
            return c != 0 ? c : string.CompareOrdinal(a, b);
        });

        internal static bool ValidStream(string? v) => v != null && Stream.IsMatch(v);

        internal static bool ValidShard(string? v) => v != null && Stream.IsMatch(v); // the same pattern as a stream name

        internal static bool ValidSequence(string? v) => v != null && Sequence.IsMatch(v);

        /// <summary>The stream name of a stream ARN (<c>arn:aws:kinesis:&lt;region&gt;:&lt;account&gt;:stream/&lt;name&gt;</c>), else null.</summary>
        internal static string? StreamOfArn(string? arn)
        {
            if (arn == null)
            {
                return null;
            }
            Match m = StreamArn.Match(arn);
            return m.Success ? m.Groups[1].Value : null;
        }

        /// <summary><c>messaging.message.id</c> of a stream record: <c>&lt;ShardId&gt;:&lt;SequenceNumber&gt;</c>, a Lambda record's eventID.</summary>
        internal static string RecordId(string shardId, string sequenceNumber) => shardId + ":" + sequenceNumber;

        // -- data (K6) ---------------------------------------------------------------------------------------------

        private static readonly UTF8Encoding StrictUtf8 = new UTF8Encoding(false, true);

        /// <summary>
        /// The size of one record's data, <paramref name="size"/> bytes, and with body capture on for
        /// <paramref name="stream"/>, its text, captured and redacted as a body is (section 15), in insertion order.
        /// <paramref name="read"/> copies the data out, and is called only when capture is on for the stream. The
        /// partition key is never exported (K6).
        /// </summary>
        internal static List<KeyValuePair<string, object?>> DataAttrs(Capture.Config config, string stream, long size, Func<byte[]> read)
        {
            var output = new List<KeyValuePair<string, object?>>
            {
                new KeyValuePair<string, object?>("messaging.message.body.size", size),
            };
            if (!config.BodyOn(stream))
            {
                output.Add(new KeyValuePair<string, object?>("trailbeam.body.capture_status", Capture.StatusOff));
                return output;
            }
            string text;
            try
            {
                text = StrictUtf8.GetString(read());
            }
            catch (ArgumentException)
            {
                // DecoderFallbackException: not UTF-8
                output.Add(new KeyValuePair<string, object?>("trailbeam.body.capture_status", StatusNotText));
                return output;
            }
            List<KeyValuePair<string, object>> body;
            try
            {
                body = Capture.ContentAttrs(config, stream, text, null, null);
            }
            catch (Exception)
            {
                body = new List<KeyValuePair<string, object>>
                {
                    new KeyValuePair<string, object>("trailbeam.body.capture_status", Capture.StatusRedactionFailed),
                };
            }
            foreach (var a in body)
            {
                if (a.Key != "messaging.message.body.size") // the byte count above, the same number
                {
                    output.Add(new KeyValuePair<string, object?>(a.Key, a.Value));
                }
            }
            return output;
        }

        // -- the producer (K3) ---------------------------------------------------------------------------------------

        /// <summary>
        /// K3: how many entries of a put request get spans. A request of more than <see cref="MaxPutEntries"/> entries
        /// that failed as a whole gets one, for its first entry: its other spans would all say the same, and a producer
        /// that retries it would fill the exporter's queue anyway (QV-911).
        /// </summary>
        internal static int PutSpanLimit(int requestEntries, bool callFailed) =>
            callFailed && requestEntries > MaxPutEntries ? 1 : MaxPutEntries;

        /// <summary>
        /// One entry of a PutRecord(s) request: the size of its data in bytes, and how to copy the data out (null if it
        /// has none). The data is read only when capture is on. Its partition key is never read (K6).
        /// </summary>
        internal sealed class Entry
        {
            internal Entry(long size, Func<byte[]>? data)
            {
                Size = size;
                Data = data;
            }

            internal long Size { get; }
            internal Func<byte[]>? Data { get; }
        }

        /// <summary>One entry of a PutRecord(s) response.</summary>
        internal sealed class Result
        {
            internal Result(string? shardId, string? sequenceNumber, string? errorCode)
            {
                ShardId = shardId;
                SequenceNumber = sequenceNumber;
                ErrorCode = errorCode;
            }

            internal string? ShardId { get; }
            internal string? SequenceNumber { get; }
            internal string? ErrorCode { get; }
        }

        /// <summary>The stream of a request: <c>StreamName</c>, else the name in <c>StreamARN</c>; (name, ARN or null), or null.</summary>
        internal static (string Name, string? Arn)? StreamOf(string? streamName, string? streamArn)
        {
            string? arnName = StreamOfArn(streamArn);
            if (ValidStream(streamName))
            {
                return (streamName!, streamName == arnName ? streamArn : null);
            }
            return arnName == null ? ((string, string?)?)null : (arnName, streamArn);
        }

        /// <summary>
        /// K3: the attributes of one <c>trailbeam put_record</c> per entry, in entry order (the stream's name is the
        /// span's destination, not among them). <paramref name="results"/> is null when the call failed as a whole with
        /// <paramref name="callError"/>, and every entry with it. An entry Kinesis accepted carries its shard ID and
        /// sequence number; a failed one its error code and no key. A null entry, or one with no result, gets no span.
        /// <paramref name="requestEntries"/> is the number of entries in the request: only the first
        /// <see cref="PutSpanLimit"/> get spans (so <paramref name="entries"/> need hold no more), and each of those
        /// then carries <c>trailbeam.kinesis.entries_dropped</c>.
        /// </summary>
        internal static List<List<KeyValuePair<string, object?>>> PutRecordAttrs(Capture.Config config, string operation,
            (string Name, string? Arn)? stream, IReadOnlyList<Entry?> entries, int requestEntries, IReadOnlyList<Result?>? results,
            string? callError)
        {
            var output = new List<List<KeyValuePair<string, object?>>>();
            if (stream == null)
            {
                return output;
            }
            bool batch = operation == "PutRecords";
            int limit = PutSpanLimit(requestEntries, results == null);
            long dropped = Math.Max(0, requestEntries - limit);
            int n = Math.Min(entries.Count, limit);
            for (int i = 0; i < n; i++)
            {
                Entry? entry = entries[i];
                if (entry == null)
                {
                    continue;
                }
                Result? r = null;
                if (results != null)
                {
                    r = i < results.Count ? results[i] : null;
                    if (r == null)
                    {
                        continue;
                    }
                }
                var a = new List<KeyValuePair<string, object?>>();
                void Add(string k, object? v) => a.Add(new KeyValuePair<string, object?>(k, v));
                Add("trailbeam.schema_version", SchemaVersion);
                Add("trailbeam.kind", KindPutRecord);
                Add("messaging.system.name", SystemName);
                Add("messaging.operation.type", "send");
                if (stream.Value.Arn != null)
                {
                    Add("trailbeam.kinesis.stream_arn", stream.Value.Arn);
                }
                if (batch)
                {
                    Add("trailbeam.kinesis.entry_index", (long)i);
                }
                if (dropped > 0)
                {
                    Add("trailbeam.kinesis.entries_dropped", dropped);
                }
                if (r == null)
                {
                    Add("trailbeam.result", "failed");
                    Add("trailbeam.error_code", callError);
                }
                else if (ValidShard(r.ShardId) && ValidSequence(r.SequenceNumber) && string.IsNullOrEmpty(r.ErrorCode))
                {
                    Add("trailbeam.result", "ok");
                    Add("messaging.message.id", RecordId(r.ShardId!, r.SequenceNumber!));
                    Add("trailbeam.kinesis.shard_id", r.ShardId);
                    Add("trailbeam.kinesis.sequence_number", r.SequenceNumber);
                }
                else
                {
                    Add("trailbeam.result", "failed");
                    Add("trailbeam.error_code", r.ErrorCode != null && ErrorCode.IsMatch(r.ErrorCode) ? r.ErrorCode : NoSequence);
                }
                if (entry.Data != null)
                {
                    a.AddRange(DataAttrs(config, stream.Value.Name, entry.Size, entry.Data));
                }
                output.Add(a);
            }
            return output;
        }

        // -- the Lambda event (K4, K5) -------------------------------------------------------------------------------

        /// <summary>One <c>aws:kinesis</c> record of a Lambda event that passed K4's checks.</summary>
        internal sealed class Delivery
        {
            internal Delivery(string stream, string streamArn, string shardId, string sequenceNumber, long? arrivalMs, System.IO.MemoryStream? data)
            {
                Stream = stream;
                StreamArn = streamArn;
                ShardId = shardId;
                SequenceNumber = sequenceNumber;
                ArrivalMs = arrivalMs;
                Data = data;
            }

            internal string Stream { get; }
            internal string StreamArn { get; }
            internal string ShardId { get; }
            internal string SequenceNumber { get; }
            internal long? ArrivalMs { get; }
            /// <summary>The record's data, decoded from base64 by the Lambda serializer; read only with capture on.</summary>
            internal System.IO.MemoryStream? Data { get; }

            /// <summary>The attributes both spans of the record carry (K4), over the SQS kind and system the runtime puts first.</summary>
            internal List<KeyValuePair<string, object?>> Base(string kind) => new List<KeyValuePair<string, object?>>
            {
                new KeyValuePair<string, object?>("trailbeam.schema_version", SchemaVersion),
                new KeyValuePair<string, object?>("trailbeam.kind", kind),
                new KeyValuePair<string, object?>("messaging.system.name", SystemName),
                new KeyValuePair<string, object?>("messaging.message.id", RecordId(ShardId, SequenceNumber)),
                new KeyValuePair<string, object?>("trailbeam.kinesis.stream_arn", StreamArn),
                new KeyValuePair<string, object?>("trailbeam.kinesis.shard_id", ShardId),
                new KeyValuePair<string, object?>("trailbeam.kinesis.sequence_number", SequenceNumber),
            };
        }

        /// <summary>
        /// K4: the record's fields, or null unless its <c>eventSource</c> is <c>aws:kinesis</c>, its
        /// <c>eventSourceARN</c> names a stream, its sequence number is valid and its <c>eventID</c> is
        /// <c>&lt;shard&gt;:&lt;that sequence number&gt;</c>.
        /// </summary>
        internal static Delivery? DeliveryOf(string? eventSource, string? eventSourceArn, string? eventId, string? sequenceNumber,
            long? arrivalMs, System.IO.MemoryStream? data)
        {
            if (eventSource != "aws:kinesis" || !ValidSequence(sequenceNumber) || eventId == null)
            {
                return null;
            }
            string? stream = StreamOfArn(eventSourceArn);
            int sep = eventId.LastIndexOf(':');
            if (stream == null || sep < 0)
            {
                return null;
            }
            string shard = eventId.Substring(0, sep);
            if (eventId.Substring(sep + 1) != sequenceNumber || !ValidShard(shard))
            {
                return null;
            }
            return new Delivery(stream, eventSourceArn!, shard, sequenceNumber!,
                arrivalMs != null && arrivalMs > 0 && arrivalMs < MaxArrivalMs ? arrivalMs : null, data);
        }

        /// <summary>
        /// A record's <c>approximateArrivalTimestamp</c> as the .NET Lambda serializer gives it, in epoch milliseconds,
        /// or null. The event carries seconds with three decimals; the serializer's double arithmetic leaves the time a
        /// few ticks off the millisecond (<c>1545084650.987</c> is read as <c>...50.9869999</c>), so it is rounded to
        /// the nearest millisecond, not cut.
        /// </summary>
        internal static long? ArrivalMs(DateTime? arrival)
        {
            if (arrival == null)
            {
                return null;
            }
            DateTime t = arrival.Value;
            DateTime utc = t.Kind == DateTimeKind.Local ? t.ToUniversalTime() : t;
            long ticks = utc.Ticks - UnixEpochTicks;
            if (ticks <= 0)
            {
                return null;
            }
            return (ticks + TimeSpan.TicksPerMillisecond / 2) / TimeSpan.TicksPerMillisecond;
        }

        private static readonly long UnixEpochTicks = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc).Ticks;

        /// <summary>
        /// <c>sequence number -&gt; (trailbeam.outcome, trailbeam.kinesis.retry)</c> for the records of one batch after
        /// the handler returned or threw, by Lambda's rules for stream batches (services-kinesis-batchfailurereporting.html):
        /// a throw fails the whole batch, and Lambda retries it from its first record; with ReportBatchItemFailures on,
        /// no list (<paramref name="identifiers"/> null) or an empty one is a success, else Lambda checkpoints at the
        /// lowest sequence number listed and retries every record from there; an identifier that is null, empty or not
        /// in the batch fails the whole batch (the last case is not in Lambda's documentation; K9); with it off, Lambda
        /// ignores what the handler returned.
        /// </summary>
        internal static Dictionary<string, (string Outcome, string Retry)> DecideOutcomes(IEnumerable<string> sequenceNumbers,
            IReadOnlyList<string?>? identifiers, bool reportBatchItemFailures, bool threw)
        {
            var order = new SortedSet<string>(sequenceNumbers, ByNumber);
            var output = new Dictionary<string, (string, string)>(StringComparer.Ordinal);
            if (order.Count == 0)
            {
                return output;
            }
            if (threw)
            {
                return Whole(order, FailedException);
            }
            var failed = new SortedSet<string>(ByNumber);
            if (reportBatchItemFailures && identifiers != null)
            {
                foreach (string? ident in identifiers)
                {
                    if (string.IsNullOrEmpty(ident) || !order.Contains(ident!))
                    {
                        return Whole(order, FailedInvalidResponse);
                    }
                    failed.Add(ident!);
                }
            }
            if (failed.Count == 0)
            {
                foreach (string s in order)
                {
                    output[s] = (Success, RetryNone);
                }
                return output;
            }
            string lowest = failed.Min!;
            foreach (string s in order)
            {
                string outcome = failed.Contains(s) ? FailedReported : Success;
                int c = ByNumber.Compare(s, lowest);
                output[s] = (outcome, c < 0 ? RetryNone : c == 0 ? RetryFromHere : RetryAfter);
            }
            return output;
        }

        private static Dictionary<string, (string, string)> Whole(SortedSet<string> order, string outcome)
        {
            var output = new Dictionary<string, (string, string)>(StringComparer.Ordinal);
            string first = order.Min!;
            foreach (string s in order)
            {
                output[s] = (outcome, s == first ? RetryFromHere : RetryAfter);
            }
            return output;
        }
    }
}
