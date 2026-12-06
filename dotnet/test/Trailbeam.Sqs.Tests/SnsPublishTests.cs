using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using OpenTelemetry;
using Xunit;

namespace Trailbeam.Sqs.Tests
{
    /// <summary>
    /// Contract section 21 (revision 3.4): <c>trailbeam publish</c> spans and the publish ID, on a real SNS client over
    /// a canned HTTP layer, against the <c>sns.publish</c> and <c>sns.inject</c> vectors.
    /// </summary>
    public class SnsPublishTests
    {
        private const string Topic = "arn:aws:sns:us-east-2:111122223333:orders-topic";
        private static readonly Regex Uuid4 = new Regex("^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\\z");

        private readonly List<Activity> _spans = new List<Activity>();

        private void Install(bool inject)
        {
            _spans.Clear();
            var env = new Dictionary<string, string>
            {
                ["TRAILBEAM_RECEIPT_HASH_KEY"] = PipelineTests.Key,
                ["OTEL_SERVICE_NAME"] = "publisher",
            };
            if (!inject)
            {
                env[Sns.EnvInject] = "off";
            }
            TrailbeamRuntime.Install(k => env.TryGetValue(k, out var v) ? v : null,
                new SimpleActivityExportProcessor(new OpenTelemetry.Exporter.InMemoryExporter<Activity>(_spans)));
            TrailbeamSqs.Register();
        }

        private static object? Tag(Activity a, string k) => PipelineTests.Tag(a, k);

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

        /// <summary>A vector's <c>Message</c>: a string, or <c>{"repeat": c, "times": n}</c>.</summary>
        private static string? Text(JsonElement e, string name)
        {
            if (!e.TryGetProperty(name, out var v))
            {
                return null;
            }
            if (v.ValueKind == JsonValueKind.Object)
            {
                var b = new StringBuilder();
                string c = v.GetProperty("repeat").GetString()!;
                for (int i = v.GetProperty("times").GetInt32(); i > 0; i--)
                {
                    b.Append(c);
                }
                return b.ToString();
            }
            return v.GetString();
        }

        private static Dictionary<string, MessageAttributeValue>? Attrs(JsonElement e)
        {
            if (!e.TryGetProperty("MessageAttributes", out var v))
            {
                return null;
            }
            var output = new Dictionary<string, MessageAttributeValue>();
            foreach (var a in v.EnumerateObject())
            {
                output[a.Name] = new MessageAttributeValue
                {
                    DataType = a.Value.GetProperty("DataType").GetString(),
                    StringValue = a.Value.TryGetProperty("StringValue", out var s) ? s.GetString() : null,
                };
            }
            return output;
        }

        private static PublishRequest PublishOf(JsonElement e) => new PublishRequest
        {
            TopicArn = e.TryGetProperty("TopicArn", out var t) ? t.GetString() : null,
            TargetArn = e.TryGetProperty("TargetArn", out var ta) ? ta.GetString() : null,
            PhoneNumber = e.TryGetProperty("PhoneNumber", out var pn) ? pn.GetString() : null,
            Message = Text(e, "Message"),
            Subject = Text(e, "Subject"),
            MessageStructure = e.TryGetProperty("MessageStructure", out var ms) ? ms.GetString() : null,
            MessageGroupId = e.TryGetProperty("MessageGroupId", out var g) ? g.GetString() : null,
            MessageDeduplicationId = e.TryGetProperty("MessageDeduplicationId", out var d) ? d.GetString() : null,
            MessageAttributes = Attrs(e),
        };

        private static PublishBatchRequestEntry EntryOf(JsonElement e) => new PublishBatchRequestEntry
        {
            Id = e.GetProperty("Id").GetString(),
            Message = Text(e, "Message"),
            Subject = Text(e, "Subject"),
            MessageStructure = e.TryGetProperty("MessageStructure", out var ms) ? ms.GetString() : null,
            MessageAttributes = Attrs(e),
        };

        /// <summary>Answers a publish from a vector's response: its MessageId, its batch result, or its error.</summary>
        private static Func<Dictionary<string, string>, string> Answer(JsonElement response) => form =>
        {
            if (response.TryGetProperty("Error", out var err))
            {
                throw new StubSns.ErrorResponse(err.GetProperty("Code").GetString()!);
            }
            if (form["Action"] == "Publish")
            {
                return StubSns.PublishResult(response.GetProperty("MessageId").GetString()!,
                    response.TryGetProperty("SequenceNumber", out var s) ? s.GetString() : null);
            }
            return StubSns.BatchResult(
                response.GetProperty("Successful").EnumerateArray().Select(o => (o.GetProperty("Id").GetString()!, o.GetProperty("MessageId").GetString()!, (string?)null)),
                response.TryGetProperty("Failed", out var f)
                    ? f.EnumerateArray().Select(o => (o.GetProperty("Id").GetString()!, o.GetProperty("Code").GetString()!))
                    : Enumerable.Empty<(string, string)>());
        };

        [Fact]
        public async Task PublishVectors()
        {
            JsonElement v = Vectors.Get("sns").GetProperty("publish");
            var present = v.Strings("present");
            var absent = v.Strings("absent");
            int cases = 0;
            foreach (JsonElement c in v.GetProperty("cases").EnumerateArray())
            {
                Install(inject: false); // the vectors are for calls with injection off
                string name = c.Str("name")!;
                var stub = new StubSns(Answer(c.GetProperty("response")));
                using (var sns = stub.Client())
                {
                    JsonElement req = c.GetProperty("request");
                    try
                    {
                        if (c.Str("operation") == "Publish")
                        {
                            await sns.PublishAsync(PublishOf(req));
                        }
                        else
                        {
                            await sns.PublishBatchAsync(new PublishBatchRequest
                            {
                                TopicArn = req.Str("TopicArn"),
                                PublishBatchRequestEntries = req.GetProperty("PublishBatchRequestEntries").EnumerateArray().Select(EntryOf).ToList(),
                            });
                        }
                    }
                    catch (AmazonSimpleNotificationServiceException)
                    {
                        Assert.True(c.GetProperty("response").TryGetProperty("Error", out _), name);
                    }
                }
                var want = c.GetProperty("spans").EnumerateArray().ToList();
                Assert.True(want.Count == _spans.Count, name + ": " + _spans.Count + " spans");
                for (int i = 0; i < want.Count; i++)
                {
                    Activity s = _spans[i];
                    Assert.Equal("trailbeam publish", s.DisplayName);
                    foreach (var kv in want[i].EnumerateObject())
                    {
                        Assert.True(Equals(Value(kv.Value), Tag(s, kv.Name)), name + ": " + kv.Name + " = " + Tag(s, kv.Name));
                    }
                    foreach (string p in present)
                    {
                        Assert.True(Tag(s, p) != null, name + ": no " + p);
                    }
                    foreach (string a in absent)
                    {
                        Assert.True(Tag(s, a) == null, name + ": has " + a);
                    }
                    // one value per name: the SNS system and kind replace the SQS ones, never sit beside them
                    Assert.Equal(s.TagObjects.Count(), s.TagObjects.Select(t => t.Key).Distinct().Count());
                }
                cases++;
            }
            Assert.True(cases >= 7);
        }

        [Fact]
        public async Task InjectVectors()
        {
            int cases = 0;
            foreach (JsonElement c in Vectors.Get("sns").GetProperty("inject").EnumerateArray())
            {
                string name = c.Str("name")!;
                Install(c.GetProperty("inject").GetBoolean());
                var entries = c.GetProperty("entries").EnumerateArray().ToList();
                var results = c.GetProperty("results").EnumerateArray().Select(r => r.GetString()!).ToList();
                bool batch = entries[0].TryGetProperty("Id", out _);
                var stub = new StubSns(form => form["Action"] == "Publish"
                    ? StubSns.PublishResult("m-0")
                    : StubSns.BatchResult(entries.Select((e, i) => (e.GetProperty("Id").GetString()!, "m-" + i, (string?)null)),
                        Enumerable.Empty<(string, string)>()));

                // The caller's objects, and a copy of each one's attributes to compare with afterwards.
                var callerAttrs = new List<Dictionary<string, MessageAttributeValue>?>();
                var before = new List<List<(string, string?, string?)>?>();
                using (var sns = stub.Client())
                {
                    if (!batch)
                    {
                        var req = PublishOf(entries[0]);
                        req.TopicArn = Topic;
                        callerAttrs.Add(req.MessageAttributes);
                        before.Add(Snapshot(req.MessageAttributes));
                        await sns.PublishAsync(req);
                        Assert.Same(callerAttrs[0], req.MessageAttributes);
                    }
                    else
                    {
                        var req = new PublishBatchRequest { TopicArn = Topic, PublishBatchRequestEntries = entries.Select(EntryOf).ToList() };
                        foreach (var e in req.PublishBatchRequestEntries)
                        {
                            callerAttrs.Add(e.MessageAttributes);
                            before.Add(Snapshot(e.MessageAttributes));
                        }
                        await sns.PublishBatchAsync(req);
                        for (int i = 0; i < entries.Count; i++)
                        {
                            Assert.Same(callerAttrs[i], req.PublishBatchRequestEntries[i].MessageAttributes);
                        }
                    }
                }
                Assert.True(results.Count == _spans.Count, name);
                var form = stub.Requests.Single();
                for (int i = 0; i < results.Count; i++)
                {
                    Assert.Equal(before[i], Snapshot(callerAttrs[i])); // the caller's attributes are unchanged
                    var sent = StubSns.Attributes(form, batch ? "PublishBatchRequestEntries.member." + (i + 1) + "." : "");
                    Activity span = _spans.Single(s => (string?)Tag(s, "messaging.message.id") == (batch ? "m-" + i : "m-0"));
                    if (results[i] == "injected")
                    {
                        string id = (string)Tag(span, "trailbeam.sns.publish_id")!;
                        Assert.Matches(Uuid4, id);
                        Assert.Equal(("String", (string?)id), sent[Sns.PublishIdAttribute]);
                        Assert.Null(Tag(span, "trailbeam.sns.publish_id_skipped"));
                        // every attribute the caller set is still sent, besides the ID
                        int others = callerAttrs[i]?.Keys.Count(k => k != Sns.PublishIdAttribute) ?? 0;
                        Assert.Equal(others + 1, sent.Count);
                    }
                    else
                    {
                        Assert.True(results[i] == (string?)Tag(span, "trailbeam.sns.publish_id_skipped"), name + " entry " + i);
                        Assert.Null(Tag(span, "trailbeam.sns.publish_id"));
                        Assert.False(sent.ContainsKey(Sns.PublishIdAttribute) && callerAttrs[i]?.ContainsKey(Sns.PublishIdAttribute) != true, name);
                    }
                }
                cases++;
            }
            Assert.True(cases >= 14);
        }

        private static List<(string, string?, string?)>? Snapshot(Dictionary<string, MessageAttributeValue>? attributes) =>
            attributes?.Select(a => (a.Key, (string?)a.Value.DataType, (string?)a.Value.StringValue)).OrderBy(a => a.Key, StringComparer.Ordinal).ToList();

        [Fact]
        public async Task PublishWithoutTopicIsNotChanged()
        {
            Install(inject: true);
            var stub = new StubSns(form => StubSns.PublishResult("m-sms"));
            using (var sns = stub.Client())
            {
                await sns.PublishAsync(new PublishRequest { PhoneNumber = "+15555550100", Message = "hi" });
            }
            Assert.Empty(_spans);
            Assert.Empty(StubSns.Attributes(stub.Requests.Single(), ""));
        }

        /// <summary>
        /// 21.2 (QV-948): two overlapping publishes of one request object. The first one returns while the second is
        /// still in flight. The caller's request keeps its own attribute dictionary, unchanged, during and after both
        /// calls, and each call sends its own publish ID.
        /// </summary>
        [Fact]
        public async Task OverlappingPublishesOfOneRequestLeaveItAlone()
        {
            Install(inject: true);
            var gate = new Gate(2);
            var stub = new StubSns(form => StubSns.PublishResult("m-" + gate.Pass()));
            var attrs = new Dictionary<string, MessageAttributeValue>
            {
                ["a"] = new MessageAttributeValue { DataType = "String", StringValue = "1" },
            };
            var req = new PublishRequest { TopicArn = Topic, Message = "hello", MessageAttributes = attrs };
            using (var sns = stub.Client())
            {
                Task<PublishResponse> first = Task.Run(() => sns.PublishAsync(req));
                gate.Arrived(0);
                Task<PublishResponse> second = Task.Run(() => sns.PublishAsync(req));
                gate.Arrived(1);
                Assert.Same(attrs, req.MessageAttributes); // not even swapped while the calls are in flight
                gate.Release(0);
                await first;
                gate.Release(1);
                await second;
            }
            Assert.Same(attrs, req.MessageAttributes);
            Assert.Equal(new[] { "a" }, attrs.Keys);
            Assert.Equal("1", attrs["a"].StringValue);
            Assert.Equal(2, _spans.Count);
            for (int i = 0; i < 2; i++)
            {
                Activity span = _spans.Single(s => (string?)Tag(s, "messaging.message.id") == "m-" + i);
                var sent = StubSns.Attributes(stub.Requests[i], "");
                Assert.Equal(("String", (string?)"1"), sent["a"]);
                Assert.Equal(("String", (string?)Tag(span, "trailbeam.sns.publish_id")), sent[Sns.PublishIdAttribute]);
            }
            Assert.NotEqual(StubSns.Attributes(stub.Requests[0], "")[Sns.PublishIdAttribute],
                StubSns.Attributes(stub.Requests[1], "")[Sns.PublishIdAttribute]);
        }

        /// <summary>The same for a <c>PublishBatch</c>: the caller's entry list, entries and dictionaries all stay theirs.</summary>
        [Fact]
        public async Task OverlappingBatchPublishesOfOneRequestLeaveItAlone()
        {
            Install(inject: true);
            var gate = new Gate(2);
            var stub = new StubSns(form =>
            {
                int n = gate.Pass();
                return StubSns.BatchResult(new[] { ("e1", "m-" + n + "-1", (string?)null), ("e2", "m-" + n + "-2", (string?)null) },
                    Enumerable.Empty<(string, string)>());
            });
            var attrs = new Dictionary<string, MessageAttributeValue>
            {
                ["a"] = new MessageAttributeValue { DataType = "String", StringValue = "1" },
            };
            var e1 = new PublishBatchRequestEntry { Id = "e1", Message = "one", MessageAttributes = attrs };
            var e2 = new PublishBatchRequestEntry { Id = "e2", Message = "two" }; // no attributes of its own
            var entries = new List<PublishBatchRequestEntry> { e1, e2 };
            var req = new PublishBatchRequest { TopicArn = Topic, PublishBatchRequestEntries = entries };
            using (var sns = stub.Client())
            {
                Task<PublishBatchResponse> first = Task.Run(() => sns.PublishBatchAsync(req));
                gate.Arrived(0);
                Task<PublishBatchResponse> second = Task.Run(() => sns.PublishBatchAsync(req));
                gate.Arrived(1);
                Assert.Same(attrs, e1.MessageAttributes);
                gate.Release(0);
                await first;
                gate.Release(1);
                await second;
            }
            Assert.Same(entries, req.PublishBatchRequestEntries);
            Assert.Equal(new[] { e1, e2 }, entries);
            Assert.Same(attrs, e1.MessageAttributes);
            Assert.Equal(new[] { "a" }, attrs.Keys);
            Assert.True(e2.MessageAttributes == null || e2.MessageAttributes.Count == 0);
            Assert.Equal(4, _spans.Count);
            var ids = new HashSet<string>();
            for (int call = 0; call < 2; call++)
            {
                for (int i = 1; i <= 2; i++)
                {
                    Activity span = _spans.Single(s => (string?)Tag(s, "messaging.message.id") == "m-" + call + "-" + i);
                    var sent = StubSns.Attributes(stub.Requests[call], "PublishBatchRequestEntries.member." + i + ".");
                    string id = (string)Tag(span, "trailbeam.sns.publish_id")!;
                    Assert.Equal(("String", (string?)id), sent[Sns.PublishIdAttribute]);
                    Assert.True(ids.Add(id));
                }
            }
        }

        [Fact]
        public async Task PublishSpanIsChildOfTheActiveSpan()
        {
            Install(inject: true);
            using var source = new ActivitySource("app");
            using var listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == "app",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            };
            ActivitySource.AddActivityListener(listener);
            var stub = new StubSns(form => StubSns.PublishResult("m-1"));
            using (var sns = stub.Client())
            using (Activity? app = source.StartActivity("checkout"))
            {
                await sns.PublishAsync(new PublishRequest { TopicArn = Topic, Message = "hello" });
                Activity span = _spans.Single();
                Assert.Equal(app!.TraceId, span.TraceId);
                Assert.Equal(app.SpanId, span.ParentSpanId);
                Assert.True(span.StartTimeUtc <= span.StartTimeUtc + span.Duration);
                Assert.True((long)Tag(span, "trailbeam.order.issued")! < (long)Tag(span, "trailbeam.order.returned")!);
            }
        }

        [Fact]
        public void InjectSetting()
        {
            foreach (string off in new[] { "off", "false", "0", "no", " OFF " })
            {
                Assert.False(Sns.InjectFromEnv(off), off);
            }
            foreach (string on in new[] { null!, "", "on", "true", "1", "yes", "maybe" })
            {
                Assert.True(Sns.InjectFromEnv(on), on ?? "null");
            }
        }
    }
}
