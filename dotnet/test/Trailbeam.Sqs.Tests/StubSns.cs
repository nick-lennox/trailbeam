using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Security;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;

namespace Trailbeam.Sqs.Tests
{
    /// <summary>
    /// A canned SNS over the AWS SDK's own HTTP layer, as <see cref="StubSqs"/> is for SQS: a real
    /// <see cref="AmazonSimpleNotificationServiceClient"/> whose HttpClient answers from a handler. SNS speaks the
    /// Query protocol: form-encoded requests, XML responses.
    /// </summary>
    internal sealed class StubSns : HttpClientFactory
    {
        private readonly Func<Dictionary<string, string>, string> _handler;

        /// <param name="handler">Given the request's form fields, returns the XML response body, or throws
        /// <see cref="ErrorResponse"/> for an error.</param>
        internal StubSns(Func<Dictionary<string, string>, string> handler)
        {
            _handler = handler;
        }

        internal List<Dictionary<string, string>> Requests { get; } = new List<Dictionary<string, string>>();

        internal sealed class ErrorResponse : Exception
        {
            internal ErrorResponse(string code) : base(code)
            {
            }
        }

        internal AmazonSimpleNotificationServiceClient Client() => new AmazonSimpleNotificationServiceClient(new BasicAWSCredentials("x", "x"),
            new AmazonSimpleNotificationServiceConfig
            {
                ServiceURL = "http://localhost:9911",
                AuthenticationRegion = "us-east-2",
                HttpClientFactory = this,
                MaxErrorRetry = 0,
            });

        public override HttpClient CreateHttpClient(IClientConfig clientConfig) => new HttpClient(new Handler(this));

        public override bool UseSDKHttpClientCaching(IClientConfig clientConfig) => false;

        public override bool DisposeHttpClientsAfterUse(IClientConfig clientConfig) => true;

        internal static string Xml(string s) => SecurityElement.Escape(s);

        internal static string PublishResult(string messageId, string? sequenceNumber = null) =>
            "<PublishResponse xmlns=\"http://sns.amazonaws.com/doc/2010-03-31/\"><PublishResult><MessageId>" + Xml(messageId) + "</MessageId>"
            + (sequenceNumber == null ? "" : "<SequenceNumber>" + Xml(sequenceNumber) + "</SequenceNumber>")
            + "</PublishResult><ResponseMetadata><RequestId>r1</RequestId></ResponseMetadata></PublishResponse>";

        internal static string BatchResult(IEnumerable<(string Id, string MessageId, string? Sequence)> ok, IEnumerable<(string Id, string Code)> failed)
        {
            var b = new StringBuilder("<PublishBatchResponse xmlns=\"http://sns.amazonaws.com/doc/2010-03-31/\"><PublishBatchResult><Successful>");
            foreach (var o in ok)
            {
                b.Append("<member><Id>").Append(Xml(o.Id)).Append("</Id><MessageId>").Append(Xml(o.MessageId)).Append("</MessageId>");
                if (o.Sequence != null)
                {
                    b.Append("<SequenceNumber>").Append(Xml(o.Sequence)).Append("</SequenceNumber>");
                }
                b.Append("</member>");
            }
            b.Append("</Successful><Failed>");
            foreach (var f in failed)
            {
                b.Append("<member><Id>").Append(Xml(f.Id)).Append("</Id><Code>").Append(Xml(f.Code)).Append("</Code><SenderFault>false</SenderFault></member>");
            }
            b.Append("</Failed></PublishBatchResult><ResponseMetadata><RequestId>r1</RequestId></ResponseMetadata></PublishBatchResponse>");
            return b.ToString();
        }

        /// <summary>
        /// The message attributes of one message in a request's form fields: <c>prefix</c> is <c>""</c> for a
        /// <c>Publish</c>, <c>PublishBatchRequestEntries.member.N.</c> for a batch entry. Name to (type, string value).
        /// </summary>
        internal static Dictionary<string, (string Type, string? Value)> Attributes(Dictionary<string, string> form, string prefix)
        {
            var output = new Dictionary<string, (string, string?)>(StringComparer.Ordinal);
            for (int i = 1; form.TryGetValue(prefix + "MessageAttributes.entry." + i + ".Name", out string? name); i++)
            {
                string p = prefix + "MessageAttributes.entry." + i + ".Value.";
                output[name] = (form[p + "DataType"], form.TryGetValue(p + "StringValue", out string? v) ? v : null);
            }
            return output;
        }

        private sealed class Handler : HttpMessageHandler
        {
            private readonly StubSns _stub;

            internal Handler(StubSns stub)
            {
                _stub = stub;
            }

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                string body = request.Content == null ? "" : await request.Content.ReadAsStringAsync(cancellationToken);
                var form = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (string pair in body.Split('&', StringSplitOptions.RemoveEmptyEntries))
                {
                    int eq = pair.IndexOf('=');
                    string k = Uri.UnescapeDataString((eq < 0 ? pair : pair.Substring(0, eq)).Replace('+', ' '));
                    string v = eq < 0 ? "" : Uri.UnescapeDataString(pair.Substring(eq + 1).Replace('+', ' '));
                    form[k] = v;
                }
                _stub.Requests.Add(form);
                HttpStatusCode status = HttpStatusCode.OK;
                string xml;
                try
                {
                    xml = _stub._handler(form);
                }
                catch (ErrorResponse e)
                {
                    status = HttpStatusCode.NotFound;
                    xml = "<ErrorResponse xmlns=\"http://sns.amazonaws.com/doc/2010-03-31/\"><Error><Type>Sender</Type><Code>" + Xml(e.Message)
                        + "</Code><Message>stub error</Message></Error><RequestId>r1</RequestId></ErrorResponse>";
                }
                var r = new HttpResponseMessage(status)
                {
                    Content = new StringContent(xml, Encoding.UTF8, "text/xml"),
                    RequestMessage = request,
                };
                r.Headers.Add("x-amzn-RequestId", "r1");
                return r;
            }
        }
    }
}
