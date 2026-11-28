"""The JSON API over HTTP (https://docs.trailbeam.app/reference/api)."""
import json
import urllib.error
import urllib.parse
import urllib.request

import pytest

from spans import SEC, T0, Consumer, to_proto


def get(url, path):
    try:
        with urllib.request.urlopen(url + path, timeout=5) as r:
            assert r.headers.get("Content-Type") == "application/json"
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def post(url, spans):
    req = urllib.request.Request(url + "/v1/traces", data=to_proto(spans).SerializeToString(), method="POST",
                                 headers={"Content-Type": "application/x-protobuf"})
    with urllib.request.urlopen(req, timeout=5) as r:
        assert r.status == 200


@pytest.fixture
def loaded(server):
    a, b = Consumer("consumer-a"), Consumer("consumer-b")
    mid = "5fea7756-0ea4-451a-a703-a558b933e274"
    post(server, [Consumer("producer").send(T0, mid), a.receive(T0 + SEC, mid, "rh-1"),
                  b.receive(T0 + 40 * SEC, mid, "rh-2", count=2), b.delete(T0 + 41 * SEC, "rh-2"),
                  a.send(T0, "id/with spaces?&")])
    return server, mid


def test_timeline(loaded):
    url, mid = loaded
    status, t = get(url, f"/api/messages/{mid}")
    assert status == 200 and t["message_id"] == mid and t["state"] == "deleted"
    assert [e["type"] for e in t["events"]] == ["sent", "received", "visibility_timeout_expired", "received", "deleted"]
    assert [e["inferred"] for e in t["events"]] == [False, False, True, False, False]
    assert isinstance(t["events"][0]["time_unix_nano"], str)  # 64-bit, kept exact for JavaScript


def test_message_id_is_url_decoded(loaded):
    url, _ = loaded
    status, t = get(url, "/api/messages/" + urllib.parse.quote("id/with spaces?&", safe=""))
    assert status == 200 and t["message_id"] == "id/with spaces?&"


def test_unknown_message(loaded):
    url, _ = loaded
    assert get(url, "/api/messages/nope")[0] == 404


def test_lists(loaded):
    url, mid = loaded
    status, d = get(url, "/api/duplicates")
    assert status == 200 and [m["message_id"] for m in d["messages"]] == [mid]
    assert d["messages"][0]["reasons"] == ["received_more_than_once"]
    assert get(url, "/api/duplicates?reason=succeeded_more_than_once")[1] == {"messages": [], "next_cursor": None}
    status, s = get(url, "/api/stuck?older_than_s=60")
    assert status == 200 and s["older_than_s"] == 60
    assert [m["message_id"] for m in s["messages"]] == ["id/with spaces?&"]
    assert get(url, "/api/stuck")[1]["older_than_s"] == 300
    recent = get(url, "/api/messages?limit=1")[1]["messages"]
    assert [m["message_id"] for m in recent] == [mid]
    assert get(url, "/api/messages?queue=payments")[1] == {"messages": [], "next_cursor": None}


def test_service_version_on_steps_and_list_rows_and_as_a_filter(server):
    """QV-362: the resource's service.version is kept on each span, shown on the timeline step's consumer and
    on the list rows' consumers, and filters the three lists. A span without it has none."""
    old, new = Consumer("consumer-a", version="1.4.2"), Consumer("consumer-b", version="1.4.3")
    post(server, [Consumer("producer").send(T0, "m-1"), old.receive(T0 + SEC, "m-1", "rh-1"),
                  new.receive(T0 + 40 * SEC, "m-1", "rh-2", count=2),
                  Consumer("producer").send(T0, "m-2"), new.receive(T0 + SEC, "m-2", "rh-3")])
    _, t = get(server, "/api/messages/m-1")
    assert [(e["type"], e["consumer"].get("service_version")) for e in t["events"] if not e["inferred"]] == \
        [("sent", None), ("received", "1.4.2"), ("received", "1.4.3")]
    assert "service_version" not in t["events"][0]["consumer"]  # left out when not set, as the Caller's fields
    _, d = get(server, "/api/duplicates")
    assert d["messages"][0]["consumers"] == [
        {"service_name": "orders-worker", "client_id": "consumer-a", "service_version": "1.4.2"},
        {"service_name": "orders-worker", "client_id": "consumer-b", "service_version": "1.4.3"}]
    for path, want in (("/api/messages?version=1.4.3", ["m-1", "m-2"]), ("/api/messages?version=1.4.2", ["m-1"]),
                       ("/api/messages?version=9", []), ("/api/duplicates?version=1.4.2", ["m-1"]),
                       ("/api/duplicates?version=9", []), ("/api/stuck?older_than_s=1&version=1.4.3", ["m-1", "m-2"]),
                       ("/api/stuck?older_than_s=1&version=1.4.2", ["m-1"]),
                       ("/api/messages?queue=orders&version=1.4.2", ["m-1"])):
        status, body = get(server, path)
        assert status == 200 and [m["message_id"] for m in body["messages"]] == want, path
    assert get(server, "/api/messages?version=1.4.2&body=body:x")[0] == 400


@pytest.mark.parametrize("path", [
    "/api/stuck?older_than_s=soon", "/api/stuck?older_than_s=-1", "/api/duplicates?limit=0",
    "/api/duplicates?limit=5000", "/api/duplicates?reason=x", "/api/messages/a?lambda_timeout_s=0",
])
def test_bad_parameters(server, path):
    status, body = get(server, path)
    assert status == 400 and body["error"]


@pytest.mark.parametrize("bad", ["x", "-1", "0"])
def test_stuck_ignores_to_ms(loaded, bad):
    """QV-96: the upper bound is now minus older_than_s, so to_ms, even a bad one, changes nothing."""
    url, _ = loaded
    status, d = get(url, f"/api/stuck?older_than_s=60&to_ms={bad}")
    assert status == 200 and [m["message_id"] for m in d["messages"]] == ["id/with spaces?&"]
    assert get(url, "/api/stuck?from_ms=x")[0] == 400  # from_ms is still read


@pytest.mark.parametrize("path", ["/api/messages/a/b", "/api/stuck/x", "/api/duplicates/x", "/api/health/x",
                                  "/api/stats/x", "/api/"])
def test_unknown_endpoints(server, path):
    assert get(server, path)[0] == 404


def test_health_shows_configuration(server):
    from trailbeam.server.aws_settings import boto3_installed

    assert get(server, "/api/health")[1]["config"] == {"auth": "off", "ingest_auth": "open", "stuck_after_s": 300, "lambda_timeout_s": 900,
                                                         "max_receive_counts": {}, "store_bodies": [], "retention": None,
                                                         "trace_link": None, "proxy_auth": False,
                                                         "passkeys": False,
                                                         # AWS reads off (QV-589): nothing looked up
                                                         "aws": {"on": False, "queues": 0, "boto3": boto3_installed(),
                                                                 "credentials": None, "region": None,
                                                                 "problem": None}}


def test_ready_when_the_store_answers(server):
    assert get(server, "/api/ready") == (200, {"status": "ready", "version": get(server, "/api/health")[1]["version"]})


def test_trace_messages_finds_every_message_of_a_trace(server):
    """QV-815: the top bar's search opens a trace ID's message, or lists its messages, from /api/trace-messages."""
    trace, other = bytes.fromhex("4bf92f3577b34da6a3ce929d0e0e4736"), bytes.fromhex("00f067aa0ba902b7a3ce929d0e0e4736")
    p, w = Consumer("producer"), Consumer("worker")
    post(server, [p.send(T0, "m-a", trace_id=trace), p.send(T0 + SEC, "m-b", trace_id=trace),
                  w.receive(T0 + 5 * SEC, "m-a", "rh-a", trace_id=trace), p.send(T0 + 2 * SEC, "m-c", trace_id=other)])
    window = f"&from_ms={T0 // 10 ** 6 - 1000}&to_ms={T0 // 10 ** 6 + 60_000}"
    status, d = get(server, "/api/trace-messages?trace_id=4BF92F3577B34DA6A3CE929D0E0E4736" + window)
    assert status == 200 and d["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    # newest first: m-a's receive is its newest span in the trace
    assert d["messages"] == [{"message_id": "m-a", "last_seen_ms": T0 // 10 ** 6 + 5000},
                             {"message_id": "m-b", "last_seen_ms": T0 // 10 ** 6 + 1000}]
    assert [m["message_id"] for m in get(server, "/api/trace-messages?limit=1&trace_id=" + trace.hex() + window)[1]["messages"]] == ["m-a"]
    # only spans in the window: the last day by default, long after T0
    assert get(server, "/api/trace-messages?trace_id=" + trace.hex())[1]["messages"] == []
    assert get(server, "/api/trace-messages?trace_id=" + "ab" * 16 + window)[1]["messages"] == []
    empty = get(server, "/api/trace-messages")[1]  # no trace ID: an empty list
    assert (empty["trace_id"], empty["messages"]) == (None, [])
    assert get(server, "/api/trace-messages?trace_id=m-a")[0] == 400
    assert get(server, "/api/trace-messages/x?trace_id=" + trace.hex())[0] == 404


def test_services_lists_each_service_and_the_ones_gone_quiet(server):
    """QV-816: /api/services lists the services with spans in the range, their newest span and service.version, and
    one that sent spans in the range before and none in this one as gone quiet."""
    api, worker = Consumer("a", service="api", version="2.4.0"), Consumer("w", service="worker")
    old = Consumer("b", service="billing", version="0.9.1")
    t_ms = T0 // 10 ** 6
    post(server, [old.send(T0, "m-0"), api.send(T0 + 60 * SEC, "m-a"), worker.receive(T0 + 70 * SEC, "m-a", "rh-a"),
                  api.send(T0 + 80 * SEC, "m-b")])
    # this range: [T0 + 60 s, T0 + 120 s]; the one before: [T0, T0 + 60 s)
    status, d = get(server, f"/api/services?from_ms={t_ms + 60_000}&to_ms={t_ms + 119_999}")
    assert status == 200 and (d["from_ms"], d["to_ms"], d["previous_from_ms"]) == (t_ms + 60_000, t_ms + 119_999, t_ms)
    assert d["services"] == [
        {"service": "billing", "spans": 0, "last_span_ms": t_ms, "version": "0.9.1", "gone_quiet": True},
        {"service": "api", "spans": 2, "last_span_ms": t_ms + 80_000, "version": "2.4.0", "gone_quiet": False},
        {"service": "worker", "spans": 1, "last_span_ms": t_ms + 70_000, "version": None, "gone_quiet": False}]
    # a range with billing in it: nothing gone quiet
    d = get(server, f"/api/services?from_ms={t_ms}&to_ms={t_ms + 119_999}")[1]
    assert [(x["service"], x["spans"], x["gone_quiet"]) for x in d["services"]] == [("api", 2, False), ("worker", 1, False), ("billing", 1, False)]
    # the default range is the last day, long after T0
    assert get(server, "/api/services")[1]["services"] == []
    assert get(server, "/api/services/x")[0] == 404
    assert get(server, f"/api/services?from_ms={t_ms + 1}&to_ms={t_ms}")[0] == 400
    assert (d["total"], d["capped"]) == (3, False)


def test_services_are_capped_busiest_first(server, monkeypatch):
    """QV-860: ingest takes any service.name, so the list stops at MAX_SERVICES rows, or SERVICES_BYTES of them,
    keeping the busiest (gone quiet ones by their spans in the window before), and says ``capped``."""
    from trailbeam.server import server as server_mod

    t_ms = T0 // 10 ** 6
    busy, quiet = Consumer("a", service="busy"), Consumer("q", service="was-busy")
    spans = [quiet.send(T0 + i * SEC, f"q-{i}") for i in range(3)]  # the window before: [T0, T0 + 60 s)
    spans += [busy.send(T0 + 60 * SEC + i * SEC, f"b-{i}") for i in range(4)]
    spans += [Consumer("x", service=f"req-{i}").send(T0 + 100 * SEC, f"x-{i}") for i in range(5)]  # one span each
    post(server, spans)
    url = f"/api/services?from_ms={t_ms + 60_000}&to_ms={t_ms + 119_999}"
    monkeypatch.setattr(server_mod, "MAX_SERVICES", 3)
    d = get(server, url)[1]
    # the busiest three, then shown in the list's order: gone quiet first, then the most recent span
    assert [(x["service"], x["gone_quiet"]) for x in d["services"]] == [("was-busy", True), ("req-0", False), ("busy", False)]
    assert (d["total"], d["capped"]) == (7, True)
    monkeypatch.setattr(server_mod, "MAX_SERVICES", 200)
    monkeypatch.setattr(server_mod, "SERVICES_BYTES", 150)  # a row is about 100 bytes of JSON
    d = get(server, url)[1]
    assert [x["service"] for x in d["services"]] == ["busy"] and (d["total"], d["capped"]) == (7, True)
    monkeypatch.setattr(server_mod, "SERVICES_BYTES", 1)  # the busiest row is always listed
    assert [x["service"] for x in get(server, url)[1]["services"]] == ["busy"]


def test_services_without_a_name_and_unknown_service_are_one_row(server):
    """QV-861: a span without service.name is listed as unknown_service, so it is the same service as one that sets
    that name (the OpenTelemetry SDKs' default): one row, its spans added up, the newest span's version, and not
    gone quiet while either sends spans."""
    t_ms = T0 // 10 ** 6
    named = Consumer("n", service="unknown_service", version="1.0.0")

    def post_nameless(spans):
        req = to_proto(spans)
        for rs in req.resource_spans:
            del rs.resource.attributes[:]  # no service.name: stored as NULL
        r = urllib.request.Request(server + "/v1/traces", data=req.SerializeToString(), method="POST",
                                   headers={"Content-Type": "application/x-protobuf"})
        with urllib.request.urlopen(r, timeout=5) as resp:
            assert resp.status == 200

    post(server, [named.send(T0 + 10 * SEC, "m-0"), named.send(T0 + 70 * SEC, "m-1")])
    post_nameless([Consumer("x").send(T0 + 90 * SEC, "m-2")])
    d = get(server, f"/api/services?from_ms={t_ms + 60_000}&to_ms={t_ms + 119_999}")[1]
    assert d["services"] == [{"service": "unknown_service", "spans": 2, "last_span_ms": t_ms + 90_000,
                              "version": None, "gone_quiet": False}]
    assert (d["total"], d["capped"]) == (1, False)
    # named spans only in the range before, nameless ones in this one: reporting, not also gone quiet
    d = get(server, f"/api/services?from_ms={t_ms + 80_000}&to_ms={t_ms + 139_999}")[1]
    assert [(x["service"], x["spans"], x["gone_quiet"]) for x in d["services"]] == [("unknown_service", 1, False)]
    # QV-886: the row's spans are the ones its name finds on the other pages: /api/events?service=unknown_service
    # gives both, rows and counts, and the Event explorer names the nameless one unknown_service, not ""
    w = f"from_ms={t_ms + 60_000}&to_ms={t_ms + 119_999}"
    e = get(server, f"/api/events?{w}&service=unknown_service")[1]
    assert [(x["message_id"], x["service_name"]) for x in e["events"]] == [("m-2", None), ("m-1", "unknown_service")]
    assert e["histogram"]["total"] == 2
    assert [x["message_id"] for x in get(server, f"/api/events?{w}&service=unknown_service&message_id=m-2")[1]["events"]] == ["m-2"]
    assert get(server, f"/api/events?{w}&service=x")[1]["events"] == []
    t = get(server, f"/api/timeline-events?{w}")[1]
    assert sorted((x["messageId"], x["service"]) for x in t["events"]) == [("m-1", "unknown_service"), ("m-2", "unknown_service")]


def test_window_is_at_most_400_days(server):
    """QV-860: a window from from_ms to to_ms is no longer than since_s can make one: past 400 days it is the 400
    days that end at to_ms, so from_ms=0 asks for as much as a request reads, not every span held."""
    day = 86_400_000
    to = T0 // 10 ** 6 + 119_999
    post(server, [Consumer("a", service="api").send(T0, "m-a")])
    d = get(server, f"/api/services?from_ms=0&to_ms={to}")[1]
    assert (d["from_ms"], d["to_ms"], [x["service"] for x in d["services"]]) == (to - 400 * day, to, ["api"])
    assert get(server, f"/api/services?from_ms={to - 400 * day + 5}&to_ms={to}")[1]["from_ms"] == to - 400 * day + 5
    assert get(server, "/api/services?from_ms=0&to_ms=1000000000000000")[1]["from_ms"] == 10 ** 15 - 400 * day
    assert get(server, f"/api/tenants?from_ms=0&to_ms={to}")[1]["from_ms"] == to - 400 * day
    assert get(server, f"/api/services?since_s=34560000&to_ms={to}")[1]["from_ms"] == to - 400 * day
