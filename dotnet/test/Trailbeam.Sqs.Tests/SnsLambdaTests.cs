using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Amazon.Lambda.Core;
using Amazon.Lambda.Serialization.SystemTextJson;
using Amazon.Lambda.SNSEvents;
using OpenTelemetry;
using Xunit;

namespace Trailbeam.Sqs.Tests
{
    /// <summary>
    /// Contract section 29 (revision 3.8): the SNS-to-Lambda wrapper, on events read by the Lambda runtime's own
    /// serializer, against AWS's sample event and the <c>sns.subscription_arns</c>, <c>sns.receive</c> and <c>sns.timestamps</c> vectors.
    /// </summary>
    public class SnsLambdaTests
    {
        private const string TopicArn = "arn:aws:sns:us-east-1:123456789012:sns-lambda";
        private const string SubscriptionArn = TopicArn + ":21be56ed-a058-49f5-8c98-aedd2564c486";

        private readonly List<Activity> _spans = new List<Activity>();
        private readonly Dictionary<string, string> _env = new Dictionary<string, string>
        {
            ["AWS_LAMBDA_LOG_STREAM_NAME"] = "2026/12/05/[$LATEST]abc",
            ["AWS_LAMBDA_FUNCTION_NAME"] = "alerts",
        };

        public SnsLambdaTests()
        {
            Install(new Dictionary<string, string>());
        }

        private void Install(Dictionary<string, string> extra)
        {
            _spans.Clear();
            var env = new Dictionary<string, string> { ["TRAILBEAM_RECEIPT_HASH_KEY"] = PipelineTests.Key, ["OTEL_SERVICE_NAME"] = "alerts" };
            foreach (var kv in extra)
            {
                env[kv.Key] = kv.Value;
            }
            TrailbeamRuntime.Install(k => env.TryGetValue(k, out var v) ? v : null,
                new SimpleActivityExportProcessor(new OpenTelemetry.Exporter.InMemoryExporter<Activity>(_spans)));
        }

        private LambdaRecorder Recorder() => new LambdaRecorder(k => _env.TryGetValue(k, out var v) ? v : null);

        private static object? Tag(Activity a, string k) => PipelineTests.Tag(a, k);

        private sealed class Context : ILambdaContext
        {
            public string AwsRequestId { get; set; } = "req-1";
            public IClientContext ClientContext => null!;
            public string FunctionName { get; set; } = "alerts";
            public string FunctionVersion => "$LATEST";
            public ICognitoIdentity Identity => null!;
            public string InvokedFunctionArn => "arn:aws:lambda:us-east-1:123456789012:function:alerts";
            public ILambdaLogger Logger => null!;
            public string LogGroupName => "/aws/lambda/alerts";
            public string LogStreamName => "2026/12/05/[$LATEST]abc";
            public int MemoryLimitInMB => 128;
            public TimeSpan RemainingTime => TimeSpan.FromSeconds(30);
        }

        /// <summary>Reads an event the way the .NET Lambda runtime does, with its default serializer.</summary>
        private static SNSEvent Read(string json)
        {
            using var s = new MemoryStream(Encoding.UTF8.GetBytes(json));
            return new DefaultLambdaJsonSerializer().Deserialize<SNSEvent>(s);
        }

        private static string RepoFile(params string[] parts)
        {
            string? dir = AppContext.BaseDirectory;
            while (dir != null && !File.Exists(Path.Combine(dir, "contract", "span-contract-vectors.json")))
            {
                dir = Path.GetDirectoryName(dir);
            }
            return Path.Combine(new[] { dir! }.Concat(parts).ToArray());
        }

        /// <summary>AWS's sample SNS event (python/tests/fixtures/aws_docs_sns_event.json), as JSON.</summary>
        private static JsonObject Sample() =>
            (JsonObject)JsonNode.Parse(File.ReadAllText(RepoFile("python", "tests", "fixtures", "aws_docs_sns_event.json")))!["event"]!.DeepClone();

        [Fact]
        public async Task DocsSampleEvent()
        {
            SNSEvent e = Read(Sample().ToJsonString());
            object result = await Recorder().InvokeSnsAsync(e, new Context(), (ev, c) =>
            {
                Assert.Single(_spans); // the delivery is exported before the handler runs
                return Task.FromResult<object>("done");
            });
            Assert.Equal("done", result); // what the handler returned is handed back unchanged
            Assert.Equal(2, _spans.Count);
            Activity deliver = _spans[0], outcome = _spans[1];

            Assert.Equal("trailbeam receive", deliver.DisplayName);
            var want = new Dictionary<string, object>
            {
                ["trailbeam.schema_version"] = 3L,
                ["trailbeam.kind"] = "sns.deliver",
                ["trailbeam.source"] = "lambda",
                ["messaging.system.name"] = "aws.sns",
                ["messaging.operation.type"] = "receive",
                ["messaging.operation.name"] = "LambdaEvent",
                ["messaging.destination.name"] = "sns-lambda",
                ["messaging.message.id"] = "95df01b4-ee98-5cb9-9903-4c221d41eb5e",
                ["messaging.client.id"] = "2026/12/05/[$LATEST]abc",
                ["aws.sns.topic.arn"] = TopicArn,
                ["trailbeam.sns.message_id"] = "95df01b4-ee98-5cb9-9903-4c221d41eb5e",
                ["trailbeam.sns.topic_arn"] = TopicArn,
                ["trailbeam.sns.timestamp_ms"] = 1546433107000L, // 2019-01-02T12:45:07.000Z
                ["trailbeam.sns.subscription_arn"] = SubscriptionArn,
                ["faas.name"] = "alerts",
                ["faas.invocation_id"] = "req-1",
                ["trailbeam.start_observed"] = false,
            };
            foreach (var kv in want)
            {
                Assert.True(Equals(kv.Value, Tag(deliver, kv.Key)), kv.Key + " = " + Tag(deliver, kv.Key));
            }
            // none of SQS's fields, and no body: 3.8 never reads Sns.Message, Subject or the signature
            foreach (string absent in new[] { "aws.sqs.queue.url", "trailbeam.receive_count", "trailbeam.receipt_handle.hmac", "trailbeam.queue.arn",
                "trailbeam.batch.size", "trailbeam.batch.index", "trailbeam.order.issued", "trailbeam.sns.publish_id", "messaging.message.body.size",
                "trailbeam.body", "trailbeam.tenant" })
            {
                Assert.True(Tag(deliver, absent) == null, absent);
            }
            // As good as zero-length (the start is not observed): .NET's Activity.Stop() would replace a zero duration
            // with the time of the call, so the runtime starts such a span one tick before its exact end.
            Assert.Equal(TimeSpan.FromTicks(1), deliver.Duration);
            Assert.Equal(TimeSpan.FromTicks(1), outcome.Duration);
            Assert.True(deliver.StartTimeUtc + deliver.Duration <= outcome.StartTimeUtc + outcome.Duration);

            Assert.Equal("trailbeam outcome", outcome.DisplayName);
            Assert.Equal("sns.outcome", Tag(outcome, "trailbeam.kind"));
            Assert.Equal("aws.sns", Tag(outcome, "messaging.system.name"));
            Assert.Equal("process", Tag(outcome, "messaging.operation.type"));
            Assert.Equal("success", Tag(outcome, "trailbeam.outcome"));
            Assert.Equal(SubscriptionArn, Tag(outcome, "trailbeam.sns.subscription_arn"));
            Assert.Equal(TopicArn, Tag(outcome, "aws.sns.topic.arn"));
            Assert.Equal("95df01b4-ee98-5cb9-9903-4c221d41eb5e", Tag(outcome, "messaging.message.id"));
            Assert.Equal("req-1", Tag(outcome, "faas.invocation_id"));
            foreach (string absent in new[] { "trailbeam.sns.message_id", "trailbeam.sns.topic_arn", "trailbeam.sns.timestamp_ms",
                "trailbeam.sns.publish_id", "trailbeam.start_observed", "trailbeam.error_type", "aws.sqs.queue.url" })
            {
                Assert.True(Tag(outcome, absent) == null, absent);
            }
            Assert.Equal(Tag(outcome, "trailbeam.order.issued"), Tag(outcome, "trailbeam.order.returned"));
            Assert.True((long)Tag(deliver, "trailbeam.order.returned")! < (long)Tag(outcome, "trailbeam.order.returned")!);
            Assert.Equal(Tag(deliver, "trailbeam.order.scope"), Tag(outcome, "trailbeam.order.scope"));

            foreach (Activity s in _spans)
            {
                // one value per name: the SNS kind and system replace the SQS ones the runtime starts with
                Assert.Equal(s.TagObjects.Count(), s.TagObjects.Select(t => t.Key).Distinct().Count());
            }
        }

        [Fact]
        public async Task HandlerThrows()
        {
            var err = new InvalidOperationException("card 4111111111111111 declined");
            SNSEvent e = Read(Sample().ToJsonString());
            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                Recorder().InvokeSnsAsync<object?>(e, new Context(), (ev, c) => throw err));
            Assert.Same(err, thrown); // what the handler threw reaches Lambda unchanged
            Activity outcome = _spans.Last();
            Assert.Equal("failed_exception", Tag(outcome, "trailbeam.outcome"));
            Assert.Equal("InvalidOperationException", Tag(outcome, "trailbeam.error_type"));
            Assert.Null(Tag(outcome, "trailbeam.error_message")); // error text is off unless the topic is listed
        }

        [Fact]
        public async Task ErrorTextForListedTopic()
        {
            Install(new Dictionary<string, string> { ["TRAILBEAM_CAPTURE_ERROR_QUEUES"] = "sns-lambda" });
            SNSEvent e = Read(Sample().ToJsonString());
            await Assert.ThrowsAsync<InvalidOperationException>(() => Recorder().InvokeSnsAsync<object?>(e, new Context(),
                async (ev, c) =>
                {
                    await Task.Yield();
                    throw new InvalidOperationException("card 4111111111111111 declined");
                }));
            string text = (string)Tag(_spans.Last(), "trailbeam.error_message")!;
            Assert.StartsWith("card ", text);
            Assert.DoesNotContain("4111111111111111", text); // redacted (section 15.3)
        }

        [Fact]
        public async Task SubscriptionArnVectors()
        {
            JsonElement v = Vectors.Get("sns").GetProperty("subscription_arns");
            string topic = v.Str("topic_arn")!;
            int n = 0;
            foreach (JsonElement c in v.GetProperty("cases").EnumerateArray())
            {
                string name = c.Str("name")!;
                JsonNode? sub;
                JsonElement raw = c.GetProperty("subscription_arn");
                if (raw.ValueKind == JsonValueKind.Object)
                {
                    sub = raw.GetProperty("prefix").GetString() + new string(raw.GetProperty("repeat").GetString()![0], raw.GetProperty("times").GetInt32());
                }
                else
                {
                    sub = JsonNode.Parse(raw.GetRawText());
                }
                JsonObject ev = Sample();
                var record = (JsonObject)ev["Records"]![0]!;
                record["EventSubscriptionArn"] = sub;
                record["Sns"]!["TopicArn"] = topic;
                SNSEvent e;
                try
                {
                    e = Read(ev.ToJsonString());
                }
                catch (JsonSerializerException)
                {
                    // a number where the event has a string: the runtime fails the invocation before any handler runs
                    Assert.Equal(JsonValueKind.Number, raw.ValueKind);
                    continue;
                }
                Install(new Dictionary<string, string>());
                await Recorder().InvokeSnsAsync<object?>(e, new Context(), (x, y) => Task.FromResult<object?>(null));
                Assert.True(_spans.Count == 2, name); // the delivery is recorded either way
                foreach (Activity s in _spans)
                {
                    object? got = Tag(s, "trailbeam.sns.subscription_arn");
                    if (c.GetProperty("valid").GetBoolean())
                    {
                        Assert.True(Equals(sub!.GetValue<string>(), got), name);
                    }
                    else
                    {
                        Assert.True(got == null, name);
                    }
                }
                n++;
            }
            Assert.True(n >= 12);
        }

        /// <summary>
        /// The <c>sns.receive</c> vectors whose body is an envelope, played as the <c>Sns</c> object of a Lambda record
        /// (section 29.1 applies 21.3's checks to it), and those with a publish ID, as the record's message attribute.
        /// </summary>
        [Fact]
        public async Task ReceiveVectorsAsLambdaRecords()
        {
            int played = 0;
            foreach (JsonElement c in Vectors.Get("sns").GetProperty("receive").EnumerateArray())
            {
                string name = c.Str("name")!;
                JsonObject ev = Sample();
                var record = (JsonObject)ev["Records"]![0]!;
                JsonObject? envelope = null;
                try
                {
                    envelope = JsonNode.Parse(c.Str("body")!) as JsonObject;
                }
                catch (JsonException)
                {
                }
                if (envelope != null && envelope.ContainsKey("Type"))
                {
                    var sns = (JsonObject)record["Sns"]!;
                    foreach (string field in new[] { "Type", "MessageId", "TopicArn", "Timestamp" })
                    {
                        sns.Remove(field);
                        if (envelope.TryGetPropertyValue(field, out JsonNode? value))
                        {
                            sns[field] = value?.DeepClone();
                        }
                    }
                    record.Remove("EventSubscriptionArn");
                }
                else if (c.GetProperty("message_attributes").ValueKind != JsonValueKind.Object)
                {
                    continue; // not an SNS envelope and no attribute: nothing a Lambda record could carry
                }
                if (c.GetProperty("message_attributes").ValueKind == JsonValueKind.Object)
                {
                    // a raw delivery's attribute, in a Lambda record's {"Type", "Value"} form
                    var attrs = new JsonObject();
                    foreach (var a in c.GetProperty("message_attributes").EnumerateObject())
                    {
                        attrs[a.Name] = new JsonObject
                        {
                            ["Type"] = a.Value.Str("DataType"),
                            ["Value"] = a.Value.Str("StringValue") ?? a.Value.Str("BinaryValue"),
                        };
                    }
                    record["Sns"]!["MessageAttributes"] = attrs;
                }
                SNSEvent e;
                try
                {
                    e = Read(ev.ToJsonString());
                }
                catch (JsonSerializerException)
                {
                    continue; // a field the runtime's serializer refuses (a number for TopicArn, "yesterday"): no invocation
                }
                Install(new Dictionary<string, string>());
                await Recorder().InvokeSnsAsync<object?>(e, new Context(), (x, y) => Task.FromResult<object?>(null));
                var want = c.GetProperty("attributes").EnumerateObject().ToDictionary(p => p.Name, p => p.Value);
                bool envelopeCase = envelope != null && envelope.ContainsKey("Type");
                if (envelopeCase && !want.ContainsKey("trailbeam.sns.message_id"))
                {
                    Assert.True(_spans.Count == 0, name); // a record that fails the checks gets no span
                    played++;
                    continue;
                }
                Assert.True(_spans.Count == 2, name);
                Activity deliver = _spans[0];
                foreach (string attr in new[] { "trailbeam.sns.message_id", "trailbeam.sns.topic_arn", "trailbeam.sns.timestamp_ms", "trailbeam.sns.publish_id" })
                {
                    if (!envelopeCase && attr != "trailbeam.sns.publish_id")
                    {
                        continue; // the sample's own envelope fields
                    }
                    object? expected = want.TryGetValue(attr, out var w) ? (w.ValueKind == JsonValueKind.Number ? w.GetInt64() : (object?)w.GetString()) : null;
                    Assert.True(Equals(expected, Tag(deliver, attr)), name + ": " + attr + " = " + Tag(deliver, attr));
                }
                played++;
            }
            Assert.True(played >= 12, played + " played");
        }

        [Fact]
        public async Task OtherRecordsAndEventsPassThrough()
        {
            JsonObject ev = Sample();
            ev["Records"]![0]!["EventSource"] = "aws:sqs";
            SNSEvent e = Read(ev.ToJsonString());
            object? got = await Recorder().InvokeSnsAsync<object?>(e, new Context(), (x, y) => Task.FromResult<object?>(7));
            Assert.Equal(7, got);
            Assert.Empty(_spans);
            await Recorder().InvokeSnsAsync<object?>(new SNSEvent(), new Context(), (x, y) => Task.FromResult<object?>(null));
            await Recorder().InvokeSnsAsync<object?>(null!, new Context(), (x, y) => Task.FromResult<object?>(null));
            Assert.Empty(_spans);
        }

        [Fact]
        public async Task ParentFromTheInvocationTraceHeader()
        {
            _env["_X_AMZN_TRACE_ID"] = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
            await Recorder().InvokeSnsAsync<object?>(Read(Sample().ToJsonString()), new Context(), (x, y) => Task.FromResult<object?>(null));
            foreach (Activity s in _spans)
            {
                Assert.Equal("5759e988bd862e3fe1be46a994272793", s.TraceId.ToHexString());
                Assert.Equal("53995c3f42cd8ad8", s.ParentSpanId.ToHexString());
            }
        }

        [Fact]
        public async Task TwoRecordsOneInvocation()
        {
            JsonObject ev = Sample();
            var second = ev["Records"]![0]!.DeepClone();
            second["Sns"]!["MessageId"] = "second-id";
            second["Sns"]!["MessageAttributes"] = new JsonObject
            {
                [Sns.PublishIdAttribute] = new JsonObject { ["Type"] = "String", ["Value"] = "0b6a52d1-2a59-4f86-9a61-0d4bd1b8b9f4" },
            };
            ((JsonArray)ev["Records"]!).Add(second);
            await Recorder().InvokeSnsAsync<object?>(Read(ev.ToJsonString()), new Context(), (x, y) => Task.FromResult<object?>(null));
            Assert.Equal(new[] { "95df01b4-ee98-5cb9-9903-4c221d41eb5e", "second-id", "95df01b4-ee98-5cb9-9903-4c221d41eb5e", "second-id" },
                _spans.Select(s => (string)Tag(s, "messaging.message.id")!));
            Assert.Equal("0b6a52d1-2a59-4f86-9a61-0d4bd1b8b9f4", Tag(_spans[1], "trailbeam.sns.publish_id"));
            Assert.Null(Tag(_spans[0], "trailbeam.sns.publish_id"));
        }

        [Fact]
        public void Timestamps()
        {
            Assert.Null(Sns.TimestampMs(default));
            Assert.Null(Sns.TimestampMs(new DateTime(1969, 12, 31, 23, 59, 59, 999, DateTimeKind.Utc)));
            Assert.Equal(0L, Sns.TimestampMs(new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc)));
            // sub-millisecond digits are cut, not rounded
            Assert.Equal(1795466774999L, Sns.TimestampMs(new DateTime(2026, 11, 23, 20, 46, 14, DateTimeKind.Utc).AddTicks(9999999)));
            // only a time written with "Z" is read (21.3): an offset or no zone is not, whatever the time (QV-949)
            Assert.Null(Sns.TimestampMs(new DateTime(2026, 11, 23, 20, 46, 14, DateTimeKind.Unspecified)));
            Assert.Null(Sns.TimestampMs(new DateTime(2026, 11, 23, 20, 46, 14, DateTimeKind.Local)));
        }

        /// <summary>
        /// The <c>sns.timestamps</c> vectors (21.3), each as the <c>Sns.Timestamp</c> of AWS's sample event, read by the
        /// runtime's serializer and recorded by the wrapper (QV-949). A value the serializer refuses fails the
        /// invocation before any handler runs. The serializer reads <c>...14.Z</c> as the valid <c>...14Z</c>, the
        /// one difference section 29.1 lists.
        /// </summary>
        [Fact]
        public async Task TimestampVectorsAsLambdaRecords()
        {
            var unreadable = new HashSet<string> { "2026-11-23T20:46:14.Z" };
            int played = 0, refused = 0;
            foreach (JsonElement c in Vectors.Get("sns").GetProperty("timestamps").EnumerateArray())
            {
                string text = c[0].GetString()!;
                long? want = c[1].ValueKind == JsonValueKind.Null ? (long?)null : c[1].GetInt64();
                JsonObject ev = Sample();
                ev["Records"]![0]!["Sns"]!["Timestamp"] = text;
                SNSEvent e;
                try
                {
                    e = Read(ev.ToJsonString());
                }
                catch (JsonSerializerException)
                {
                    Assert.True(want == null, text); // only a value 21.3 rejects is refused by the serializer
                    refused++;
                    continue;
                }
                Install(new Dictionary<string, string>());
                await Recorder().InvokeSnsAsync<object?>(e, new Context(), (x, y) => Task.FromResult<object?>(null));
                Assert.True(_spans.Count == 2, text); // the delivery is recorded either way
                object? got = Tag(_spans[0], "trailbeam.sns.timestamp_ms");
                if (unreadable.Contains(text))
                {
                    Assert.Null(want);
                    Assert.Equal(1795466774000L, got); // read as 2026-11-23T20:46:14Z
                }
                else
                {
                    Assert.True(Equals(want, got), text + " = " + got);
                }
                played++;
            }
            Assert.True(played >= 10 && refused >= 8, played + " played, " + refused + " refused");
        }

        /// <summary>A time with an offset is read by the serializer as local time; it is not recorded in any zone.</summary>
        [Fact]
        public async Task AnOffsetIsNotReadInAnyTimeZone()
        {
            foreach (string text in new[] { "2026-11-23T20:46:14.978+00:00", "2026-11-23T20:46:14.978-05:00", "2026-11-23T20:46:14" })
            {
                JsonObject ev = Sample();
                ev["Records"]![0]!["Sns"]!["Timestamp"] = text;
                Install(new Dictionary<string, string>());
                await Recorder().InvokeSnsAsync<object?>(Read(ev.ToJsonString()), new Context(), (x, y) => Task.FromResult<object?>(null));
                Assert.True(_spans.Count == 2, text);
                Assert.True(Tag(_spans[0], "trailbeam.sns.timestamp_ms") == null, text);
            }
        }

        // -- the public entry points -------------------------------------------------------------------------

        private sealed class Alerts : TrailbeamSnsHandler
        {
            internal int Calls;

            protected override Task HandleSnsEventAsync(SNSEvent snsEvent, ILambdaContext context)
            {
                Calls++;
                if (snsEvent.Records[0].Sns.Message == "fail")
                {
                    throw new ArgumentException("bad alert");
                }
                return Task.CompletedTask;
            }
        }

        [Fact]
        public async Task BaseClassAndWrapper()
        {
            var fn = new Alerts();
            await fn.FunctionHandler(Read(Sample().ToJsonString()), new Context());
            Assert.Equal(1, fn.Calls);
            Assert.Equal(new object[] { "sns.deliver", "sns.outcome" }, _spans.Select(s => Tag(s, "trailbeam.kind")));

            JsonObject ev = Sample();
            ev["Records"]![0]!["Sns"]!["Message"] = "fail";
            await Assert.ThrowsAsync<ArgumentException>(() => fn.FunctionHandler(Read(ev.ToJsonString()), new Context()));
            Assert.Equal("ArgumentException", Tag(_spans.Last(), "trailbeam.error_type"));

            _spans.Clear();
            int got = await TrailbeamSnsLambdaWrapper.HandleAsync(Read(Sample().ToJsonString()), new Context(), async (e, c) =>
            {
                await Task.Yield();
                return 42;
            });
            Assert.Equal(42, got);
            Assert.Equal(2, _spans.Count);

            _spans.Clear();
            var err = new FormatException("sync");
            var thrown = Assert.Throws<FormatException>(() =>
                TrailbeamSnsLambdaWrapper.Handle(Read(Sample().ToJsonString()), new Context(), (e, c) => throw err));
            Assert.Same(err, thrown); // not wrapped in an AggregateException
            Assert.Equal("failed_exception", Tag(_spans.Last(), "trailbeam.outcome"));
        }
    }
}
