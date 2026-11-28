"""Builders for contract v3 Trailbeam spans and OTLP requests, for Trailbeam tests."""
from __future__ import annotations

import hashlib
import hmac
import itertools
import os
from dataclasses import dataclass, field

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, InstrumentationScope, KeyValue
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span

KEY = "db-test-key-0123456789"
T0 = 1_763_080_000_000_000_000  # ns
SEC = 1_000_000_000


def rh_hash(handle: str, key: str = KEY) -> str:
    return hmac.new(key.encode(), handle.encode(), hashlib.sha256).hexdigest()[:32]


def key_id(key: str = KEY) -> str:
    return hmac.new(key.encode(), b"trailbeam key id", hashlib.sha256).hexdigest()[:8]


_ids = itertools.count(1)


@dataclass
class S:
    """One Trailbeam span: end time ``t`` (ns), attributes, trace ID, and start time (default: ``t``)."""
    name: str
    t: int
    attrs: dict
    trace_id: bytes = field(default_factory=lambda: os.urandom(16))
    span_id: bytes = field(default_factory=lambda: next(_ids).to_bytes(8, "big"))
    service: str | None = None  # resource service.name; None = the request's default
    start: int | None = None
    version: str | None = None  # resource service.version; None: not set

    @property
    def start_time(self) -> int:
        return self.t if self.start is None else self.start


SNS_SUBSCRIPTION = "21be56ed-a058-49f5-8c98-aedd2564c486"  # the ID of a topic's Lambda subscription (section 29.1)


def sns_delivery_key(sns_id, subscription=SNS_SUBSCRIPTION) -> str:
    """The message key of one subscription's delivery of an SNS message (contract section 29.3, QV-844)."""
    return f"~aws.sns~{subscription}:{sns_id}"


@dataclass
class Consumer:
    """Builds the spans one process emits, with the attributes of contract section 3."""
    client_id: str = "consumer-1"
    service: str = "orders-worker"
    source: str = "client"
    key: str = KEY
    queue: str = "orders"
    version: str | None = None  # the resource's service.version; None: not set

    scope: str | None = None  # trailbeam.order.scope; None: no call-order attributes (as a v2 span)

    def _s(self, name, t, a, trace_id=None, start=None, order=None) -> S:
        """``t`` is the span's end (the response); ``start`` its start (default: ``t``). ``order`` is
        (issued, returned), the call-order counter values (contract section 2a); either may be None."""
        if order is not None:
            assert self.scope, "set Consumer(scope=...) to emit call order"
            a["trailbeam.order.scope"] = self.scope
            if order[0] is not None:
                a["trailbeam.order.issued"] = order[0]
            if order[1] is not None:
                a["trailbeam.order.returned"] = order[1]
        sp = S(name, t, a, service=self.service, start=start, version=self.version)
        if trace_id:
            sp.trace_id = trace_id
        return sp

    def base(self, kind: str, op_type: str, op: str, queue: str | None) -> dict:
        q = queue or self.queue
        return {
            "trailbeam.schema_version": 3, "trailbeam.kind": kind, "trailbeam.source": self.source,
            "messaging.system.name": "aws.sqs", "messaging.operation.type": op_type,
            "messaging.operation.name": op, "messaging.destination.name": q,
            "aws.sqs.queue.url": f"http://localhost:9324/000000000000/{q}",
            "messaging.client.id": self.client_id, "process.pid": 4242, "thread.name": "worker-1",
        }

    def send(self, t, mid, queue=None, batch_entry=None, trace_id=None, start=None, order=None):
        a = self.base("sqs.send", "send", "SendMessageBatch" if batch_entry else "SendMessage", queue)
        a["messaging.message.id"] = mid
        if batch_entry:
            a["trailbeam.batch_entry_id"] = batch_entry
        return self._s("trailbeam send", t, a, trace_id, start, order)

    def receive(self, t, mid, handle, count=1, queue=None, trace_id=None, sent_ms=None, lambda_inv=None, start=None,
                first_ms=None, order=None, dlq_source=None):
        """``dlq_source``: the queue name SQS reports in DeadLetterQueueSourceArn (contract 3.1)."""
        a = self.base("sqs.receive", "receive", "LambdaEvent" if lambda_inv else "ReceiveMessage", queue)
        a.update({"messaging.message.id": mid, "trailbeam.receive_count": count,
                  "trailbeam.receipt_handle.hmac": rh_hash(handle, self.key),
                  "trailbeam.receipt_handle.key_id": key_id(self.key)})
        if sent_ms is not None:
            a["trailbeam.sent_timestamp_ms"] = sent_ms
        if first_ms is not None:
            a["trailbeam.first_receive_timestamp_ms"] = first_ms
        if dlq_source is not None:
            a["trailbeam.dead_letter_queue_source_arn"] = f"arn:aws:sqs:us-east-1:000000000000:{dlq_source}"
        if lambda_inv:
            # The Lambda wrapper only knows an upper bound (contract section 2).
            a.update({"faas.name": "orders-fn", "faas.invocation_id": lambda_inv, "trailbeam.start_observed": False})
        return self._s("trailbeam receive", t, a, trace_id, start, order)

    def delete(self, t, handle, mid=None, ok=True, batch_entry=None, queue=None, trace_id=None,
               error="ReceiptHandleIsInvalid", start=None, order=None):
        a = self.base("sqs.settle", "settle", "DeleteMessageBatch" if batch_entry else "DeleteMessage", queue)
        a.update({"trailbeam.receipt_handle.hmac": rh_hash(handle, self.key),
                  "trailbeam.receipt_handle.key_id": key_id(self.key), "trailbeam.result": "ok" if ok else "failed"})
        if not ok:
            a["trailbeam.error_code"] = error
        if mid:
            a["messaging.message.id"] = mid
        if batch_entry:
            a["trailbeam.batch_entry_id"] = batch_entry
        return self._s("trailbeam delete", t, a, trace_id, start, order)

    def change_visibility(self, t, handle, timeout, mid=None, ok=True, queue=None, start=None, order=None):
        a = self.base("sqs.settle", "settle", "ChangeMessageVisibility", queue)
        a.update({"trailbeam.receipt_handle.hmac": rh_hash(handle, self.key),
                  "trailbeam.receipt_handle.key_id": key_id(self.key), "trailbeam.result": "ok" if ok else "failed",
                  "trailbeam.visibility_timeout": timeout})
        if not ok:
            a["trailbeam.error_code"] = "MessageNotInflight"
        if mid:
            a["messaging.message.id"] = mid
        return self._s("trailbeam change_visibility", t, a, start=start, order=order)

    def outcome(self, t, mid, outcome, invocation, queue=None, error_type=None, order=None):
        a = self.base("sqs.outcome", "process", "LambdaEvent", queue)
        a.update({"messaging.message.id": mid, "trailbeam.outcome": outcome,
                  "faas.name": "orders-fn", "faas.invocation_id": invocation})
        if error_type:
            a["trailbeam.error_type"] = error_type
        return self._s("trailbeam outcome", t, a, order=order)

    def purge(self, t, queue=None, ok=True, start=None, order=None, error="PurgeQueueInProgress"):
        """A trailbeam purge (contract section 18): one PurgeQueue call, with no message ID."""
        a = self.base("sqs.purge", "purge", "PurgeQueue", queue)
        a["trailbeam.result"] = "ok" if ok else "failed"
        if not ok:
            a["trailbeam.error_code"] = error
        return self._s("trailbeam purge", t, a, start=start, order=order)

    def publish(self, t, sns_id, topic="orders-topic", publish_id=None, skipped=None, batch_entry=None, start=None,
                order=None, account="111122223333"):
        """A trailbeam publish (contract section 21.1): one SNS message, to ``topic``."""
        arn = f"arn:aws:sns:us-east-1:{account}:{topic}"
        a = {"trailbeam.schema_version": 3, "trailbeam.kind": "sns.publish", "trailbeam.source": self.source,
             "messaging.system.name": "aws.sns", "messaging.operation.type": "send",
             "messaging.operation.name": "PublishBatch" if batch_entry else "Publish",
             "messaging.destination.name": topic, "aws.sns.topic.arn": arn, "messaging.message.id": sns_id,
             "messaging.client.id": self.client_id, "process.pid": 4242, "thread.name": "worker-1"}
        if publish_id:
            a["trailbeam.sns.publish_id"] = publish_id
        if skipped:
            a["trailbeam.sns.publish_id_skipped"] = skipped
        if batch_entry:
            a["trailbeam.batch_entry_id"] = batch_entry
        return self._s("trailbeam publish", t, a, start=start, order=order)

    def put_event(self, t, event_id=None, bus="default", index=0, error=None, source="com.example.orders",
                  detail_type="OrderPlaced", time_given=False, start=None, order=None):
        """A trailbeam put_event (contract section 25.1): one PutEvents entry, accepted (``event_id``) or failed."""
        a = {"trailbeam.schema_version": 3, "trailbeam.kind": "eventbridge.put_event", "trailbeam.source": self.source,
             "messaging.system.name": "aws.eventbridge", "messaging.operation.type": "send",
             "messaging.operation.name": "PutEvents", "messaging.destination.name": bus,
             "trailbeam.eventbridge.entry_index": index, "trailbeam.result": "failed" if error else "ok",
             "trailbeam.eventbridge.source": source, "trailbeam.eventbridge.detail_type": detail_type,
             "messaging.client.id": self.client_id, "process.pid": 4242, "thread.name": "worker-1"}
        if error:
            a["trailbeam.error_code"] = error
        else:
            a["messaging.message.id"] = event_id
        if bus != "default":
            a["trailbeam.eventbridge.event_bus"] = bus
        if time_given:
            a["trailbeam.eventbridge.time_given"] = True
        return self._s("trailbeam put_event", t, a, start=start, order=order)

    def eb_receive(self, t, mid, handle, event_id, time_ms=None, source="com.example.orders",
                   detail_type="OrderPlaced", **kw):
        """A receive whose body is an EventBridge event (contract section 23.1)."""
        attrs = {"trailbeam.eventbridge.event_id": event_id, "trailbeam.eventbridge.source": source,
                 "trailbeam.eventbridge.detail_type": detail_type, "trailbeam.eventbridge.account": "111122223333",
                 "trailbeam.eventbridge.region": "us-east-1"}
        if time_ms is not None:
            attrs["trailbeam.eventbridge.time_ms"] = time_ms
        return self.receive_with(t, mid, handle, attrs, **kw)

    def s3_upload(self, t, bucket="photos", key=None, operation="PutObject", error=None, etag='"9dd4e461268c8034f5c8564e155c67a6"',
                  version_id=None, start=None, order=None):
        """A trailbeam s3_upload (contract section 27.1): one upload call, ok or failed; ``key`` only when the
        uploading process captures the bucket's bodies."""
        a = {"trailbeam.schema_version": 3, "trailbeam.kind": "s3.upload", "trailbeam.source": self.source,
             "messaging.system.name": "aws.s3", "messaging.operation.type": "send",
             "messaging.operation.name": operation, "messaging.destination.name": bucket,
             "trailbeam.result": "failed" if error else "ok",
             "messaging.client.id": self.client_id, "process.pid": 4242, "thread.name": "worker-1"}
        if error:
            a["trailbeam.error_code"] = error
        elif etag:
            a["trailbeam.s3.etag"] = etag
        if version_id and not error:
            a["trailbeam.s3.version_id"] = version_id
        if key is not None:
            a["trailbeam.s3.object_key"] = key
        return self._s("trailbeam s3_upload", t, a, start=start, order=order)

    def s3_receive(self, t, mid, handle, bucket="photos", key=None, event_time_ms=None,
                   event_name="ObjectCreated:Put", etag=None, version_id=None, **kw):
        """A receive whose body is an S3 event notification (contract section 23.2); ``key`` as S3 writes it
        (URL-encoded), and the event's ``etag`` (no quotes) and ``version_id``, only on a queue whose body is
        captured."""
        attrs = {"trailbeam.s3.event_name": event_name, "trailbeam.s3.bucket": bucket,
                 "trailbeam.s3.region": "us-east-1"}
        if event_time_ms is not None:
            attrs["trailbeam.s3.event_time_ms"] = event_time_ms
        if key is not None:
            attrs["trailbeam.s3.object_key"] = key
        if etag is not None:
            attrs["trailbeam.s3.etag"] = etag
        if version_id is not None:
            attrs["trailbeam.s3.version_id"] = version_id
        return self.receive_with(t, mid, handle, attrs, **kw)

    def receive_with(self, t, mid, handle, attrs: dict, **kw):
        """A receive with extra attributes, such as the section 23 ones of an EventBridge or S3 body (3.5)."""
        sp = self.receive(t, mid, handle, **kw)
        sp.attrs.update(attrs)
        return sp

    def sns_receive(self, t, mid, handle, sns_id=None, topic="orders-topic", publish_id=None, sns_ts_ms=None,
                    account="111122223333", **kw):
        """A receive of a message SNS delivered (contract section 21.3): with ``sns_id``, raw delivery off (the
        envelope's MessageId, TopicArn and Timestamp); with ``publish_id``, raw delivery on."""
        sp = self.receive(t, mid, handle, **kw)
        if sns_id:
            sp.attrs["trailbeam.sns.message_id"] = sns_id
            sp.attrs["trailbeam.sns.topic_arn"] = f"arn:aws:sns:us-east-1:{account}:{topic}"
            if sns_ts_ms is not None:
                sp.attrs["trailbeam.sns.timestamp_ms"] = sns_ts_ms
        if publish_id:
            sp.attrs["trailbeam.sns.publish_id"] = publish_id
        return sp


    def _sns_lambda(self, kind, op_type, sns_id, invocation, topic, account, function, subscription) -> dict:
        arn = f"arn:aws:sns:us-east-1:{account}:{topic}"
        a = {"trailbeam.schema_version": 3, "trailbeam.kind": kind, "trailbeam.source": "lambda",
             "messaging.system.name": "aws.sns", "messaging.operation.type": op_type,
             "messaging.operation.name": "LambdaEvent", "messaging.destination.name": topic,
             "messaging.message.id": sns_id, "aws.sns.topic.arn": arn, "messaging.client.id": self.client_id,
             "process.pid": 4242, "thread.name": "MainThread", "faas.name": function,
             "faas.invocation_id": invocation}
        if subscription is not None:  # both spans carry it, as every wrapper sends it (29.1, 29.2)
            a["trailbeam.sns.subscription_arn"] = f"{arn}:{subscription}"
        return a

    def sns_deliver(self, t, sns_id, invocation, topic="orders-topic", publish_id=None, sns_ts_ms=None,
                    account="111122223333", order=None, function="orders-fn", subscription=SNS_SUBSCRIPTION):
        """An SNS delivery straight to a Lambda function (contract revision 3.8, section 29.1): a trailbeam receive of
        kind sns.deliver, with section 21.3's attributes read from the record's Sns object. ``subscription``: the ID
        at the end of the record's EventSubscriptionArn; None: no valid one, so no attribute."""
        a = self._sns_lambda("sns.deliver", "receive", sns_id, invocation, topic, account, function, subscription)
        a.update({"trailbeam.start_observed": False, "trailbeam.sns.message_id": sns_id,
                  "trailbeam.sns.topic_arn": a["aws.sns.topic.arn"]})
        if sns_ts_ms is not None:
            a["trailbeam.sns.timestamp_ms"] = sns_ts_ms
        if publish_id:
            a["trailbeam.sns.publish_id"] = publish_id
        return self._s("trailbeam receive", t, a, order=order)

    def sns_outcome(self, t, sns_id, outcome, invocation, topic="orders-topic", error_type=None,
                    account="111122223333", order=None, function="orders-fn", subscription=SNS_SUBSCRIPTION):
        """The outcome of one SNS delivery to a Lambda function (section 29.2): kind sns.outcome."""
        a = self._sns_lambda("sns.outcome", "process", sns_id, invocation, topic, account, function, subscription)
        a["trailbeam.outcome"] = outcome
        if error_type:
            a["trailbeam.error_type"] = error_type
        return self._s("trailbeam outcome", t, a, order=order)


KINESIS_STREAM = "orders-stream"
KINESIS_SHARD = "shardId-000000000000"


def kinesis_arn(stream=KINESIS_STREAM, account="111122223333"):
    return f"arn:aws:kinesis:us-east-1:{account}:stream/{stream}"


def _kinesis(c: "Consumer", kind, op_type, op, seq, shard, stream) -> dict:
    """The attributes every kinesis.* span carries (contract/span-contract-kinesis.md K2)."""
    return {"trailbeam.schema_version": 4, "trailbeam.kind": kind, "trailbeam.source": c.source,
            "messaging.system.name": "aws.kinesis", "messaging.operation.type": op_type,
            "messaging.operation.name": op, "messaging.destination.name": stream,
            "messaging.client.id": c.client_id, "process.pid": 4242, "thread.name": "MainThread",
            **({} if seq is None else {"messaging.message.id": f"{shard}:{seq}", "trailbeam.kinesis.shard_id": shard,
                                       "trailbeam.kinesis.sequence_number": seq})}


def kinesis_put(c: "Consumer", t, seq, shard=KINESIS_SHARD, stream=KINESIS_STREAM, error=None, start=None,
                order=None, index=None) -> S:
    """A trailbeam put_record (K3): ok with the shard and sequence number, or failed with ``error`` and no key."""
    a = _kinesis(c, "kinesis.put_record", "send", "PutRecord" if index is None else "PutRecords",
                 None if error else seq, shard, stream)
    a["trailbeam.result"] = "failed" if error else "ok"
    if error:
        a["trailbeam.error_code"] = error
    if index is not None:
        a["trailbeam.kinesis.entry_index"] = index
    return c._s("trailbeam put_record", t, a, start=start, order=order)


def kinesis_receive(c: "Consumer", t, seq, invocation, shard=KINESIS_SHARD, stream=KINESIS_STREAM,
                    arrival_ms=None, order=None, account="111122223333", function="orders-fn") -> S:
    """A kinesis.receive (K4) from the Lambda wrapper."""
    a = _kinesis(c, "kinesis.receive", "receive", "LambdaEvent", seq, shard, stream)
    a.update({"trailbeam.source": "lambda", "trailbeam.start_observed": False, "faas.name": function,
              "faas.invocation_id": invocation, "trailbeam.kinesis.stream_arn": kinesis_arn(stream, account)})
    if arrival_ms is not None:
        a["trailbeam.kinesis.arrival_timestamp_ms"] = arrival_ms
    return c._s("trailbeam receive", t, a, order=order)


def kinesis_outcome(c: "Consumer", t, seq, outcome, retry, invocation, shard=KINESIS_SHARD, stream=KINESIS_STREAM,
                    error_type=None, order=None, account="111122223333", function="orders-fn") -> S:
    """A kinesis.outcome (K5)."""
    a = _kinesis(c, "kinesis.outcome", "process", "LambdaEvent", seq, shard, stream)
    a.update({"trailbeam.source": "lambda", "faas.name": function, "faas.invocation_id": invocation,
              "trailbeam.kinesis.stream_arn": kinesis_arn(stream, account), "trailbeam.outcome": outcome,
              "trailbeam.kinesis.retry": retry})
    if error_type:
        a["trailbeam.error_type"] = error_type
    return c._s("trailbeam outcome", t, a, order=order)


def _value(v) -> AnyValue:
    if isinstance(v, bool):
        return AnyValue(bool_value=v)
    if isinstance(v, int):
        return AnyValue(int_value=v)
    return AnyValue(string_value=str(v))


def to_proto(spans: list[S], service: str = "orders-worker", scope: str = "trailbeam") -> ExportTraceServiceRequest:
    """One ResourceSpans per service (and service.version), as if each service exported its own spans."""
    groups: dict[tuple, list[S]] = {}
    for sp in spans:
        groups.setdefault((sp.service or service, sp.version), []).append(sp)
    return ExportTraceServiceRequest(resource_spans=[_resource_spans(g, svc, scope, ver)
                                                     for (svc, ver), g in groups.items()])


def _resource_spans(spans: list[S], service: str, scope: str, version: str | None = None) -> ResourceSpans:
    pb = [Span(name=s.name, trace_id=s.trace_id, span_id=s.span_id, kind=Span.SPAN_KIND_INTERNAL,
               start_time_unix_nano=s.start_time, end_time_unix_nano=s.t,
               attributes=[KeyValue(key=k, value=_value(v)) for k, v in s.attrs.items()]) for s in spans]
    return ResourceSpans(
        resource=Resource(attributes=[KeyValue(key="service.name", value=AnyValue(string_value=service))]
                          + ([KeyValue(key="service.version", value=AnyValue(string_value=version))] if version else [])),
        scope_spans=[ScopeSpans(scope=InstrumentationScope(name=scope, version="0.1.0"), spans=pb)])


def _json_value(v) -> dict:
    if isinstance(v, bool):
        return {"boolValue": v}
    if isinstance(v, int):
        return {"intValue": str(v)}
    return {"stringValue": str(v)}


def to_json(spans: list[S], service: str = "orders-worker", scope: str = "trailbeam") -> dict:
    """OTLP/JSON, as the OTLP spec encodes it: hex IDs, 64-bit integers as strings."""
    return {"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
        "scopeSpans": [{"scope": {"name": scope, "version": "0.1.0"}, "spans": [
            {"traceId": s.trace_id.hex(), "spanId": s.span_id.hex(), "name": s.name, "kind": 1,
             "startTimeUnixNano": str(s.start_time), "endTimeUnixNano": str(s.t),
             "attributes": [{"key": k, "value": _json_value(v)} for k, v in s.attrs.items()]}
            for s in spans]}]}]}
