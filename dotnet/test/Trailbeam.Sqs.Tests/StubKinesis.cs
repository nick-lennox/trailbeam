using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Kinesis;
using Amazon.Runtime;

namespace Trailbeam.Sqs.Tests
{
    /// <summary>
    /// A canned Kinesis over the AWS SDK's own HTTP layer, as <see cref="StubSns"/> is for SNS: a real
    /// <see cref="AmazonKinesisClient"/> whose HttpClient answers from a handler. Kinesis speaks JSON 1.1 here: the
    /// operation is in <c>X-Amz-Target</c>, the request and response are JSON.
    /// </summary>
    internal sealed class StubKinesis : HttpClientFactory
    {
        private readonly Func<string, JsonObject, string> _handler;

        /// <param name="handler">Given the operation (<c>PutRecords</c>) and the request's JSON, returns the response's
        /// JSON, or throws <see cref="ErrorResponse"/> for an error.</param>
        internal StubKinesis(Func<string, JsonObject, string> handler)
        {
            _handler = handler;
        }

        internal List<(string Operation, JsonObject Body)> Requests { get; } = new List<(string, JsonObject)>();

        internal sealed class ErrorResponse : Exception
        {
            internal ErrorResponse(string code) : base(code)
            {
            }
        }

        internal AmazonKinesisClient Client() => new AmazonKinesisClient(new BasicAWSCredentials("x", "x"),
            new AmazonKinesisConfig
            {
                ServiceURL = "http://localhost:9912",
                AuthenticationRegion = "us-east-2",
                HttpClientFactory = this,
                MaxErrorRetry = 0,
            });

        public override HttpClient CreateHttpClient(IClientConfig clientConfig) => new HttpClient(new Handler(this));

        public override bool UseSDKHttpClientCaching(IClientConfig clientConfig) => false;

        public override bool DisposeHttpClientsAfterUse(IClientConfig clientConfig) => true;

        private sealed class Handler : HttpMessageHandler
        {
            private readonly StubKinesis _stub;

            internal Handler(StubKinesis stub)
            {
                _stub = stub;
            }

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                string body = request.Content == null ? "{}" : await request.Content.ReadAsStringAsync(cancellationToken);
                string target = request.Headers.TryGetValues("X-Amz-Target", out var t) ? t.First() : "";
                string op = target.Substring(target.IndexOf('.') + 1);
                var json = (JsonObject)JsonNode.Parse(body.Length == 0 ? "{}" : body)!;
                _stub.Requests.Add((op, json));
                HttpStatusCode status = HttpStatusCode.OK;
                string text;
                try
                {
                    text = _stub._handler(op, json);
                }
                catch (ErrorResponse e)
                {
                    status = HttpStatusCode.BadRequest;
                    text = new JsonObject { ["__type"] = e.Message, ["message"] = "stub error" }.ToJsonString();
                }
                var r = new HttpResponseMessage(status)
                {
                    Content = new StringContent(text, Encoding.UTF8, "application/x-amz-json-1.1"),
                    RequestMessage = request,
                };
                r.Headers.Add("x-amzn-RequestId", "r1");
                return r;
            }
        }
    }
}
