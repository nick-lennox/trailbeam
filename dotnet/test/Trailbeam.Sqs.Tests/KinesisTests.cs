using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Amazon.Kinesis;
using Amazon.Kinesis.Model;
using Amazon.Lambda.Core;
using Amazon.Lambda.KinesisEvents;
using Amazon.Lambda.Serialization.SystemTextJson;
using OpenTelemetry;
using Xunit;

namespace Trailbeam.Sqs.Tests
{
    /// <summary>
    /// span-contract-kinesis.md: <c>trailbeam put_record</c> spans on a real Kinesis client over a canned HTTP layer
    /// (K3), and the Kinesis Lambda wrapper on events read by the Lambda runtime's own serializer (K4, K5), against
    /// span-contract-kinesis-vectors.json and AWS's sample event.
    /// </summary>
    public class KinesisTests
    {
        private const string StreamArn = "arn:aws:kinesis:us-east-2:123456789012:stream/lambda-stream";
        private const string Seq0 = "49590338271490256608559692538361571095921575989136588898";
        private const string Seq1 = "49590338271490256608559692540925702759324208523137515618";

        private readonly List<Activity> _spans = new List<Activity>();
        private readonly Dictionary<string, string> _env = new Dictionary<string, string>
        {
            ["AWS_LAMBDA_LOG_STREAM_NAME"] = "2026/12/05/[$LATEST]abc",
            ["AWS_LAMBDA_FUNCTION_NAME"] = "orders",
        };

        public KinesisTests()
        {
            Install(new Dictionary<string, string>());
        }

        private void Install(Dictionary<string, string> extra)
        {
            _spans.Clear();
            var env = new Dictionary<string, string> { ["TRAILBEAM_RECEIPT_HASH_KEY"] = PipelineTests.Key, ["OTEL_SERVICE_NAME"] = "orders" };
            foreach (var kv in extra)
            {
                env[kv.Key] = kv.Value;
            }
            TrailbeamRuntime.Install(k => env.TryGetValue(k, out var v) ? v : null,
                new SimpleActivityExportProcessor(new OpenTelemetry.Exporter.InMemoryExporter<Activity>(_spans)));
            TrailbeamSqs.Register();
        }

        private LambdaRecorder Recorder() => new LambdaRecorder(k => _env.TryGetValue(k, out var v) ? v : null);

        private static object? Tag(Activity a, string k) => PipelineTests.Tag(a, k);

        private static bool HasTag(Activity a, string k) => a.TagObjects.Any(t => t.Key == k);

        private static object? Value(JsonElement v)
        {
            switch (v.ValueKind)
            {
                case JsonValueKind.String: return v.GetString();
                case JsonValueKind.Number: return v.GetInt64();
                case JsonValueKind.True: return true;
                case JsonValueKind.False: return false;
                default: return null;
            }
        }

        // -- the producer (K3) -----------------------------------------------------------------------------------

        private static MemoryStream Data(JsonElement e) => new MemoryStream(e.TryGetProperty("data_b64", out var b64)
            ? Convert.FromBase64String(b64.GetString()!)
            : Encoding.UTF8.GetBytes(e.GetProperty("Data").GetString()!));

        [Fact]
        public async Task PutRecordVectors()
        {
            JsonElement put = Vectors.Kinesis("put_record");
            int played = 0;
            foreach (JsonElement c in put.GetProperty("cases").EnumerateArray())
            {
                await PutRecordCase(put, c);
                played++;
            }
            Assert.True(played >= 10, played + " played");
        }

        private async Task PutRecordCase(JsonElement put, JsonElement c)
        {
            string name = c.Str("name")!;
            bool captureOn = c.Has("capture");
            var env = new Dictionary<string, string>();
            if (captureOn)
            {
                env[Capture.EnvBodyQueues] = string.Join(",", c.GetProperty("capture").Strings("body_queues"));
            }
            Install(env);
            string op = c.Str("operation")!;
            var stub = new StubKinesis((o, body) =>
            {
                Assert.Equal(op, o);
                if (c.Has("error"))
                {
                    throw new StubKinesis.ErrorResponse(c.Str("error")!);
                }
                return c.GetProperty("response").GetRawText();
            });
            JsonElement req = c.GetProperty("request");
            using (AmazonKinesisClient client = stub.Client())
            {
                Func<Task> call;
                if (op == "PutRecord")
                {
                    var r = new PutRecordRequest { Data = Data(req), PartitionKey = req.Str("PartitionKey") };
                    r.StreamName = req.Str("StreamName");
                    r.StreamARN = req.Str("StreamARN");
                    call = () => client.PutRecordAsync(r);
                }
                else
                {
                    var entries = new List<PutRecordsRequestEntry>();
                    foreach (JsonElement e in req.GetProperty("Records").EnumerateArray())
                    {
                        entries.Add(new PutRecordsRequestEntry { Data = Data(e), PartitionKey = e.Str("PartitionKey") });
                    }
                    if (c.TryGetProperty("records_repeat", out var repeat))
                    {
                        entries = Enumerable.Repeat(entries[0], repeat.GetInt32()).ToList();
                    }
                    var r = new PutRecordsRequest { StreamName = req.Str("StreamName"), Records = entries };
                    call = () => client.PutRecordsAsync(r);
                }
                if (c.Has("error"))
                {
                    var e = await Assert.ThrowsAnyAsync<AmazonKinesisException>(call);
                    Assert.Equal(c.Str("error"), e.ErrorCode); // the SDK's own exception reaches the caller
                }
                else
                {
                    await call();
                }
            }
            // the request went out as the caller made it: the partition key is sent, never exported
            Assert.Single(stub.Requests);
            Assert.Contains("PartitionKey", stub.Requests[0].Body.ToJsonString());

            Assert.True(_spans.All(s => s.DisplayName == "trailbeam put_record"), name);
            int count = c.TryGetProperty("span_count", out var sc) ? sc.GetInt32() : c.GetProperty("spans").GetArrayLength();
            Assert.True(count == _spans.Count, name + ": " + _spans.Count + " spans");
            for (int i = 0; i < _spans.Count; i++)
            {
                Activity s = _spans[i];
                var wants = new List<JsonElement>();
                if (i < c.GetProperty("spans").GetArrayLength())
                {
                    wants.Add(c.GetProperty("spans")[i]);
                }
                if (c.TryGetProperty("every_span", out var every))
                {
                    wants.Add(every);
                }
                foreach (JsonElement want in wants)
                {
                    foreach (JsonProperty w in want.EnumerateObject())
                    {
                        Assert.True(Equals(Value(w.Value), Tag(s, w.Name)), name + ": " + w.Name + " = " + Tag(s, w.Name));
                    }
                }
                foreach (string k in put.GetProperty("present").EnumerateArray().Select(x => x.GetString()!))
                {
                    Assert.True(HasTag(s, k), name + ": " + k);
                }
                foreach (string k in put.GetProperty("absent").EnumerateArray().Select(x => x.GetString()!))
                {
                    if (captureOn && k == "trailbeam.body")
                    {
                        continue; // K6: the partition key never
                    }
                    Assert.False(HasTag(s, k), name + ": " + k);
                }
                Assert.True((long)Tag(s, "trailbeam.order.issued")! < (long)Tag(s, "trailbeam.order.returned")!);
                // one value per name: the Kinesis kind, system and schema version replace the SQS ones
                Assert.Equal(s.TagObjects.Count(), s.TagObjects.Select(t => t.Key).Distinct().Count());
            }
        }

        [Fact]
        public async Task OtherKinesisOperationsHaveNoSpan()
        {
            var stub = new StubKinesis((o, body) => "{\"StreamNames\":[],\"HasMoreStreams\":false}");
            using (AmazonKinesisClient client = stub.Client())
            {
                await client.ListStreamsAsync(new ListStreamsRequest());
            }
            Assert.Empty(_spans);
        }

        [Fact]
        public void APutRecordsCallGetsSpansForItsFirst500EntriesOnlyAndReadsNoDataWithCaptureOff()
        {
            var entries = new List<Kinesis.Entry?>();
            for (int i = 0; i < Kinesis.MaxPutEntries; i++)
            {
                entries.Add(new Kinesis.Entry(1, () => throw new InvalidOperationException("data copied with capture off")));
            }
            var ok = new List<Kinesis.Result?>();
            for (int i = 0; i < Kinesis.MaxPutEntries; i++)
            {
                ok.Add(new Kinesis.Result("shardId-000000000000", (i + 1).ToString(), null));
            }
            // an emulator that answers more than 500 entries gets 500 spans
            var got = Kinesis.PutRecordAttrs(Capture.Config.Off(), "PutRecords", ("orders", null), entries, 100000, ok, null);
            Assert.Equal(500, got.Count);
            for (int i = 0; i < got.Count; i++)
            {
                var a = got[i].ToDictionary(kv => kv.Key, kv => kv.Value);
                Assert.Equal((long)i, a["trailbeam.kinesis.entry_index"]);
                Assert.Equal(99500L, a["trailbeam.kinesis.entries_dropped"]);
                Assert.Equal(1L, a["messaging.message.body.size"]);
            }
            // a call Kinesis rejected whole gets one span, not 500 identical ones (QV-911)
            var rejected = Kinesis.PutRecordAttrs(Capture.Config.Off(), "PutRecords", ("orders", null), entries, 100000, null, "ValidationException");
            Assert.Single(rejected);
            var r0 = rejected[0].ToDictionary(kv => kv.Key, kv => kv.Value);
            Assert.Equal(0L, r0["trailbeam.kinesis.entry_index"]);
            Assert.Equal(99999L, r0["trailbeam.kinesis.entries_dropped"]);
            Assert.Equal("ValidationException", r0["trailbeam.error_code"]);
            Assert.Equal(1, Kinesis.PutSpanLimit(501, true));
            Assert.Equal(500, Kinesis.PutSpanLimit(500, true));
            Assert.Equal(500, Kinesis.PutSpanLimit(501, false));
            var exact = Kinesis.PutRecordAttrs(Capture.Config.Off(), "PutRecords", ("orders", null), entries, 500, null, "ValidationException");
            Assert.Equal(500, exact.Count);
            Assert.DoesNotContain(exact[0], kv => kv.Key == "trailbeam.kinesis.entries_dropped");
        }

        [Fact]
        public async Task AnIoErrorFailsEveryEntryWithTheExceptionType()
        {
            var stub = new StubKinesis((o, body) => throw new HttpRequestException("down"));
            using (AmazonKinesisClient client = stub.Client())
            {
                await Assert.ThrowsAnyAsync<Exception>(() => client.PutRecordsAsync(new PutRecordsRequest
                {
                    StreamName = "s",
                    Records = new List<PutRecordsRequestEntry>
                    {
                        new PutRecordsRequestEntry { Data = new MemoryStream(new byte[] { 97 }), PartitionKey = "1" },
                        new PutRecordsRequestEntry { Data = new MemoryStream(new byte[] { 98 }), PartitionKey = "2" },
                    },
                }));
            }
            Assert.Equal(2, _spans.Count);
            foreach (Activity s in _spans)
            {
                Assert.Equal("failed", Tag(s, "trailbeam.result"));
                Assert.False(string.IsNullOrEmpty((string?)Tag(s, "trailbeam.error_code")));
                Assert.Null(Tag(s, "messaging.message.id"));
            }
        }

        [Fact]
        public async Task ARequestWithAStreamArnOfAnotherStreamKeepsTheNameOnly()
        {
            var stub = new StubKinesis((o, body) => "{\"ShardId\":\"shardId-000000000000\",\"SequenceNumber\":\"7\"}");
            using (AmazonKinesisClient client = stub.Client())
            {
                await client.PutRecordAsync(new PutRecordRequest
                {
                    StreamName = "orders",
                    StreamARN = StreamArn, // names lambda-stream
                    Data = new MemoryStream(new byte[] { 1 }),
                    PartitionKey = "k",
                });
            }
            Activity s = Assert.Single(_spans);
            Assert.Equal("orders", Tag(s, "messaging.destination.name"));
            Assert.Null(Tag(s, "trailbeam.kinesis.stream_arn"));
            Assert.Equal("shardId-000000000000:7", Tag(s, "messaging.message.id"));
            Assert.Null(Tag(s, "trailbeam.kinesis.entry_index")); // PutRecord: one entry, no index
        }

        // -- the checkpoint rule (K5) ----------------------------------------------------------------------------

        /// <summary>The identifiers Lambda reads from a vector's result: null for no list, null for an unreadable entry.</summary>
        private static List<string?>? Identifiers(JsonElement c)
        {
            if (!c.TryGetProperty("result", out var result) || result.ValueKind != JsonValueKind.Object
                || !result.TryGetProperty("batchItemFailures", out var items) || items.ValueKind != JsonValueKind.Array)
            {
                return null;
            }
            return items.EnumerateArray().Select(i => i.Str("itemIdentifier")).ToList();
        }

        [Fact]
        public void OutcomeVectors()
        {
            int played = 0;
            foreach (JsonElement c in Vectors.Kinesis("outcomes").EnumerateArray())
            {
                string name = c.Str("name")!;
                bool report = !c.TryGetProperty("report_batch_item_failures", out var r) || r.GetBoolean();
                bool threw = c.TryGetProperty("thrown", out var t) && t.GetBoolean();
                var got = Kinesis.DecideOutcomes(c.Strings("batch"), threw ? null : Identifiers(c), report, threw);
                foreach (JsonProperty w in c.GetProperty("want").EnumerateObject())
                {
                    var o = got[w.Name];
                    Assert.True(w.Value[0].GetString() == o.Outcome && w.Value[1].GetString() == o.Retry,
                        name + ": " + w.Name + " = " + o);
                }
                Assert.Equal(c.GetProperty("want").EnumerateObject().Count(), got.Count);
                played++;
            }
            Assert.True(played >= 12);
        }

        [Fact]
        public void IdentifiersOfAStreamsEventResponse()
        {
            Assert.Null(LambdaRecorder.StreamFailureIdentifiers(null));
            Assert.Null(LambdaRecorder.StreamFailureIdentifiers(new StreamsEventResponse()));
            Assert.Null(LambdaRecorder.StreamFailureIdentifiers("not a response"));
            var resp = new StreamsEventResponse
            {
                BatchItemFailures = new List<StreamsEventResponse.BatchItemFailure>
                {
                    new StreamsEventResponse.BatchItemFailure { ItemIdentifier = "5" },
                    null!,
                    new StreamsEventResponse.BatchItemFailure(),
                },
            };
            Assert.Equal(new string?[] { "5", null, null }, LambdaRecorder.StreamFailureIdentifiers(resp));
        }

        // -- the Lambda wrapper (K4, K5) -------------------------------------------------------------------------

        private sealed class Context : ILambdaContext
        {
            public string AwsRequestId { get; set; } = "req-1";
            public IClientContext ClientContext => null!;
            public string FunctionName { get; set; } = "orders";
            public string FunctionVersion => "$LATEST";
            public ICognitoIdentity Identity => null!;
            public string InvokedFunctionArn => "arn:aws:lambda:us-east-2:123456789012:function:orders";
            public ILambdaLogger Logger => null!;
            public string LogGroupName => "/aws/lambda/orders";
            public string LogStreamName => "2026/12/05/[$LATEST]abc";
            public int MemoryLimitInMB => 128;
            public TimeSpan RemainingTime => TimeSpan.FromSeconds(30);
        }

        /// <summary>Reads an event the way the .NET Lambda runtime does, with its default serializer.</summary>
        private static KinesisEvent Read(string json)
        {
            using var s = new MemoryStream(Encoding.UTF8.GetBytes(json));
            return new DefaultLambdaJsonSerializer().Deserialize<KinesisEvent>(s);
        }

        /// <summary>AWS's sample Kinesis event (python/tests/fixtures/aws_docs_kinesis_event.json), as JSON.</summary>
        private static JsonObject Sample() =>
            (JsonObject)JsonNode.Parse(File.ReadAllText(Vectors.RepoFile("python", "tests", "fixtures", "aws_docs_kinesis_event.json")))!["event"]!.DeepClone();

        private static StreamsEventResponse Failures(params string[] ids) => new StreamsEventResponse
        {
            BatchItemFailures = ids.Select(i => new StreamsEventResponse.BatchItemFailure { ItemIdentifier = i }).ToList(),
        };

        [Fact]
        public async Task TheDocumentedEventGetsReceivesBeforeTheHandlerAndOutcomesAfter()
        {
            StreamsEventResponse reply = Failures(Seq1);
            StreamsEventResponse got = await Recorder().InvokeKinesisAsync(Read(Sample().ToJsonString()), new Context(), (e, c) =>
            {
                Assert.Equal(2, _spans.Count); // the receives are exported before the handler runs
                return Task.FromResult(reply);
            }, true);
            Assert.Same(reply, got); // what the handler returned is handed back unchanged
            Assert.Equal(4, _spans.Count);
            Activity r0 = _spans[0], r1 = _spans[1], o0 = _spans[2], o1 = _spans[3];

            var want = new Dictionary<string, object>
            {
                ["trailbeam.schema_version"] = 4L,
                ["trailbeam.kind"] = "kinesis.receive",
                ["trailbeam.source"] = "lambda",
                ["messaging.system.name"] = "aws.kinesis",
                ["messaging.operation.type"] = "receive",
                ["messaging.operation.name"] = "LambdaEvent",
                ["messaging.destination.name"] = "lambda-stream",
                ["messaging.message.id"] = "shardId-000000000006:" + Seq0,
                ["messaging.client.id"] = "2026/12/05/[$LATEST]abc",
                ["trailbeam.kinesis.stream_arn"] = StreamArn,
                ["trailbeam.kinesis.shard_id"] = "shardId-000000000006",
                ["trailbeam.kinesis.sequence_number"] = Seq0,
                ["trailbeam.kinesis.arrival_timestamp_ms"] = 1545084650987L,
                ["faas.name"] = "orders",
                ["faas.invocation_id"] = "req-1",
                ["trailbeam.batch.size"] = 2L,
                ["trailbeam.batch.index"] = 0L,
                ["messaging.message.body.size"] = 22L,
                ["trailbeam.body.capture_status"] = "off",
                ["trailbeam.start_observed"] = false,
            };
            Assert.Equal("trailbeam receive", r0.DisplayName);
            foreach (var kv in want)
            {
                Assert.True(Equals(kv.Value, Tag(r0, kv.Key)), kv.Key + " = " + Tag(r0, kv.Key));
            }
            Assert.Equal(1545084711166L, Tag(r1, "trailbeam.kinesis.arrival_timestamp_ms"));
            Assert.Equal(1L, Tag(r1, "trailbeam.batch.index"));
            foreach (string absent in new[] { "aws.sqs.queue.url", "trailbeam.receive_count", "trailbeam.receipt_handle.hmac", "trailbeam.order.issued",
                "trailbeam.body", "trailbeam.kinesis.partition_key", "trailbeam.tenant" })
            {
                Assert.False(HasTag(r0, absent), absent);
            }

            Assert.Equal("trailbeam outcome", o0.DisplayName);
            Assert.Equal("kinesis.outcome", Tag(o0, "trailbeam.kind"));
            Assert.Equal("process", Tag(o0, "messaging.operation.type"));
            Assert.Equal(4L, Tag(o0, "trailbeam.schema_version"));
            Assert.Equal(("success", "none"), ((string)Tag(o0, "trailbeam.outcome")!, (string)Tag(o0, "trailbeam.kinesis.retry")!));
            Assert.Equal(("failed_reported", "from_this_record"), ((string)Tag(o1, "trailbeam.outcome")!, (string)Tag(o1, "trailbeam.kinesis.retry")!));
            Assert.Equal("shardId-000000000006:" + Seq1, Tag(o1, "messaging.message.id"));
            Assert.Equal(StreamArn, Tag(o1, "trailbeam.kinesis.stream_arn"));
            foreach (string absent in new[] { "trailbeam.start_observed", "trailbeam.kinesis.arrival_timestamp_ms", "messaging.message.body.size",
                "trailbeam.body.capture_status", "trailbeam.error_type" })
            {
                Assert.False(HasTag(o0, absent), absent);
            }
            Assert.Equal(Tag(o0, "trailbeam.order.issued"), Tag(o0, "trailbeam.order.returned"));
            Assert.True((long)Tag(r0, "trailbeam.order.returned")! < (long)Tag(o0, "trailbeam.order.returned")!);
            foreach (Activity s in _spans)
            {
                Assert.Equal(TimeSpan.FromTicks(1), s.Duration); // as good as zero-length (section 2)
                Assert.Equal(s.TagObjects.Count(), s.TagObjects.Select(t => t.Key).Distinct().Count());
            }
        }

        [Fact]
        public async Task AThrownErrorFailsTheBatchFromItsFirstRecordAndIsThrownAgain()
        {
            var err = new InvalidOperationException("card 4111111111111111 declined");
            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                Recorder().InvokeKinesisAsync<StreamsEventResponse>(Read(Sample().ToJsonString()), new Context(), (e, c) => throw err, true));
            Assert.Same(err, thrown);
            Activity o0 = _spans[2], o1 = _spans[3];
            Assert.Equal("failed_exception", Tag(o0, "trailbeam.outcome"));
            Assert.Equal("from_this_record", Tag(o0, "trailbeam.kinesis.retry"));
            Assert.Equal("after_earlier_failure", Tag(o1, "trailbeam.kinesis.retry"));
            Assert.Equal("InvalidOperationException", Tag(o1, "trailbeam.error_type"));
            Assert.Null(Tag(o0, "trailbeam.error_message")); // error text is off unless the stream is listed

            Install(new Dictionary<string, string> { [Capture.EnvErrorQueues] = "lambda-stream" });
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                Recorder().InvokeKinesisAsync<StreamsEventResponse>(Read(Sample().ToJsonString()), new Context(), async (e, c) =>
                {
                    await Task.Yield();
                    throw err;
                }, true));
            string text = (string)Tag(_spans.Last(), "trailbeam.error_message")!;
            Assert.StartsWith("card ", text);
            Assert.DoesNotContain("4111111111111111", text); // redacted (section 15.3)
        }

        [Fact]
        public async Task WithReportingOffTheResponseIsIgnored()
        {
            await Recorder().InvokeKinesisAsync(Read(Sample().ToJsonString()), new Context(), (e, c) => Task.FromResult(Failures(Seq0)), false);
            Assert.Equal(new object[] { "success", "success" }, _spans.Skip(2).Select(s => Tag(s, "trailbeam.outcome")));

            _spans.Clear();
            _env[LambdaRecorder.EnvReportBatchItemFailures] = "FALSE";
            Assert.False(Recorder().ReportBatchItemFailuresFromEnv());
            _env[LambdaRecorder.EnvReportBatchItemFailures] = "true";
            Assert.True(Recorder().ReportBatchItemFailuresFromEnv());
            _env.Remove(LambdaRecorder.EnvReportBatchItemFailures);
            Assert.True(Recorder().ReportBatchItemFailuresFromEnv());
        }

        [Fact]
        public async Task DataIsCapturedOnlyWithCaptureOn()
        {
            Install(new Dictionary<string, string> { [Capture.EnvBodyQueues] = "lambda-stream" });
            JsonObject ev = Sample();
            ev["Records"]![0]!["kinesis"]!["data"] = Convert.ToBase64String(Encoding.UTF8.GetBytes("{\"order\": 1, \"password\": \"hunter2\"}"));
            ev["Records"]![1]!["kinesis"]!["data"] = "//79AA=="; // not UTF-8
            await Recorder().InvokeKinesisAsync<object?>(Read(ev.ToJsonString()), new Context(), (e, c) => Task.FromResult<object?>(null), true);
            Activity r0 = _spans[0], r1 = _spans[1];
            Assert.Equal("captured", Tag(r0, "trailbeam.body.capture_status"));
            Assert.Equal("{\"order\": 1, \"password\": \"[REDACTED]\"}", Tag(r0, "trailbeam.body"));
            Assert.Equal("json", Tag(r0, "trailbeam.body.format"));
            Assert.Equal(35L, Tag(r0, "messaging.message.body.size"));
            Assert.Equal("not_text", Tag(r1, "trailbeam.body.capture_status"));
            Assert.Equal(4L, Tag(r1, "messaging.message.body.size"));
            Assert.Null(Tag(r1, "trailbeam.body"));
            Assert.Null(Tag(_spans[2], "trailbeam.body")); // the outcome carries no data
        }

        /// <summary>
        /// The <c>lambda_records</c> vectors, each as a one-record event read by the runtime's serializer. Where that
        /// serializer differs from the other runtimes, the test says so: it reads an arrival time above the last second
        /// of the year 9999 as milliseconds (so the hand-written millisecond time of one vector is a real time here, not
        /// dropped), and fails the invocation on one too large for a <c>DateTime</c>.
        /// </summary>
        [Fact]
        public async Task LambdaRecordVectors()
        {
            int played = 0;
            foreach (JsonElement c in Vectors.Kinesis("lambda_records").EnumerateArray())
            {
                string name = c.Str("name")!;
                var ev = new JsonObject { ["Records"] = new JsonArray(JsonNode.Parse(c.GetProperty("record").GetRawText())) };
                KinesisEvent e;
                try
                {
                    e = Read(ev.ToJsonString());
                }
                catch (JsonSerializerException)
                {
                    // the runtime fails the invocation before any handler runs
                    Assert.Equal("arrival_time_too_large_for_a_float_is_dropped", name);
                    played++;
                    continue;
                }
                Install(new Dictionary<string, string>());
                await Recorder().InvokeKinesisAsync<object?>(e, new Context(), (x, y) => Task.FromResult<object?>(null), true);
                if (c.GetProperty("want").ValueKind == JsonValueKind.Null)
                {
                    Assert.True(_spans.Count == 0, name);
                    played++;
                    continue;
                }
                Assert.True(_spans.Count == 2, name);
                foreach (JsonProperty w in c.GetProperty("want").EnumerateObject())
                {
                    object? expected = Value(w.Value);
                    if (name == "arrival_time_in_milliseconds_is_dropped" && w.Name == "trailbeam.kinesis.arrival_timestamp_ms")
                    {
                        expected = 1700000000500L; // read as milliseconds by the .NET serializer: the time meant
                    }
                    Assert.True(Equals(expected, Tag(_spans[0], w.Name)), name + ": " + w.Name + " = " + Tag(_spans[0], w.Name));
                }
                played++;
            }
            Assert.True(played >= 7, played + " played");
        }

        [Fact]
        public void ArrivalTimes()
        {
            Assert.Null(Kinesis.ArrivalMs(null));
            Assert.Null(Kinesis.ArrivalMs(new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc)));
            Assert.Null(Kinesis.ArrivalMs(new DateTime(1969, 12, 31, 23, 59, 59, DateTimeKind.Utc)));
            Assert.Equal(1L, Kinesis.ArrivalMs(new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddTicks(9999)));
            // 1e11 seconds (the year 5138) and later is no time in seconds (K4)
            Assert.Null(Kinesis.DeliveryOf("aws:kinesis", StreamArn, "s:1", "1",
                Kinesis.ArrivalMs(new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddSeconds(1e11)), null)!.ArrivalMs);
        }

        [Fact]
        public async Task EventsWithoutStreamRecordsAreUntouched()
        {
            JsonObject ev = Sample();
            foreach (JsonNode? r in (JsonArray)ev["Records"]!)
            {
                r!["eventSource"] = "aws:dynamodb";
            }
            object? got = await Recorder().InvokeKinesisAsync<object?>(Read(ev.ToJsonString()), new Context(), (x, y) => Task.FromResult<object?>(7), true);
            Assert.Equal(7, got);
            await Recorder().InvokeKinesisAsync<object?>(new KinesisEvent(), new Context(), (x, y) => Task.FromResult<object?>(null), true);
            await Recorder().InvokeKinesisAsync<object?>(null!, new Context(), (x, y) => Task.FromResult<object?>(null), true);
            Assert.Empty(_spans);
        }

        [Fact]
        public async Task ARecordThatFailsTheChecksCanStillBeNamedInTheResponse()
        {
            // the second record's eventID names another sequence number: no spans for it, but Lambda knows it
            JsonObject ev = Sample();
            ev["Records"]![1]!["eventID"] = "shardId-000000000006:1";
            await Recorder().InvokeKinesisAsync(Read(ev.ToJsonString()), new Context(), (e, c) => Task.FromResult(Failures(Seq1)), true);
            Assert.Equal(2, _spans.Count);
            Assert.Equal(1L, Tag(_spans[0], "trailbeam.batch.size"));
            Assert.Equal(("success", "none"), ((string)Tag(_spans[1], "trailbeam.outcome")!, (string)Tag(_spans[1], "trailbeam.kinesis.retry")!));
        }

        [Fact]
        public async Task ParentFromTheInvocationTraceHeader()
        {
            _env["_X_AMZN_TRACE_ID"] = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
            await Recorder().InvokeKinesisAsync<object?>(Read(Sample().ToJsonString()), new Context(), (x, y) => Task.FromResult<object?>(null), true);
            Assert.Equal(4, _spans.Count);
            foreach (Activity s in _spans)
            {
                Assert.Equal("5759e988bd862e3fe1be46a994272793", s.TraceId.ToHexString());
                Assert.Equal("53995c3f42cd8ad8", s.ParentSpanId.ToHexString());
            }
        }

        // -- the public entry points -----------------------------------------------------------------------------

        private sealed class Orders : TrailbeamKinesisHandler
        {
            internal StreamsEventResponse Reply = null!;
            internal bool Report = true;

            protected override bool ReportBatchItemFailures => Report;

            protected override Task<StreamsEventResponse> HandleKinesisEventAsync(KinesisEvent kinesisEvent, ILambdaContext context)
            {
                if (kinesisEvent.Records[0].Kinesis.PartitionKey == "fail")
                {
                    throw new ArgumentException("bad order");
                }
                return Task.FromResult(Reply);
            }
        }

        [Fact]
        public async Task TheBaseClassAndTheWrapperRecordTheSameSpans()
        {
            var fn = new Orders { Reply = Failures(Seq0) };
            Assert.Same(fn.Reply, await fn.FunctionHandler(Read(Sample().ToJsonString()), new Context()));
            Assert.Equal(new object[] { "kinesis.receive", "kinesis.receive", "kinesis.outcome", "kinesis.outcome" },
                _spans.Select(s => Tag(s, "trailbeam.kind")));
            Assert.Equal(new object[] { "from_this_record", "after_earlier_failure" }, _spans.Skip(2).Select(s => Tag(s, "trailbeam.kinesis.retry")));

            _spans.Clear();
            fn.Report = false;
            await fn.FunctionHandler(Read(Sample().ToJsonString()), new Context());
            Assert.Equal(new object[] { "none", "none" }, _spans.Skip(2).Select(s => Tag(s, "trailbeam.kinesis.retry")));

            JsonObject ev = Sample();
            ev["Records"]![0]!["kinesis"]!["partitionKey"] = "fail";
            await Assert.ThrowsAsync<ArgumentException>(() => fn.FunctionHandler(Read(ev.ToJsonString()), new Context()));
            Assert.Equal("ArgumentException", Tag(_spans.Last(), "trailbeam.error_type"));

            _spans.Clear();
            StreamsEventResponse got = await TrailbeamKinesisLambdaWrapper.HandleAsync(Read(Sample().ToJsonString()), new Context(), async (e, c) =>
            {
                await Task.Yield();
                return Failures(Seq1);
            });
            Assert.Equal(Seq1, got.BatchItemFailures[0].ItemIdentifier);
            Assert.Equal("failed_reported", Tag(_spans.Last(), "trailbeam.outcome"));

            _spans.Clear();
            await TrailbeamKinesisLambdaWrapper.HandleAsync(Read(Sample().ToJsonString()), new Context(), async (e, c) => await Task.Yield());
            Assert.Equal(new object[] { "success", "success" }, _spans.Skip(2).Select(s => Tag(s, "trailbeam.outcome")));

            _spans.Clear();
            var err = new FormatException("sync");
            var thrown = Assert.Throws<FormatException>(() =>
                TrailbeamKinesisLambdaWrapper.Handle(Read(Sample().ToJsonString()), new Context(), (e, c) => throw err));
            Assert.Same(err, thrown); // not wrapped in an AggregateException
            Assert.Equal("failed_exception", Tag(_spans.Last(), "trailbeam.outcome"));
        }
    }
}
