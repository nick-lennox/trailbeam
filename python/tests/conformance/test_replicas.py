"""Several Trailbeam replicas on one Postgres (QV-81): each replica is a PostgresStore of its own (own pools, own
caches) on the same schema, as two server processes behind a load balancer are.

Every span of a dataset is sent to a random replica, in a random order, from many threads at once, so a settle
span and its receive land on different replicas in either order, and two exports of the same message are
written at the same moment. The answers must be exactly the conformance suite's (expected.json, built from
contract/fixtures and the join spans) and the shared outputs in contract/fixtures.

Runs when TRAILBEAM_TEST_POSTGRES_URL is set (CI: Postgres 14 and 16).
"""
import concurrent.futures
import os
import random
import threading

import pytest

import cases
from test_store_conformance import TENANTS, assert_snapshot
from trailbeam.server import summary
from trailbeam.server.otlp import decode

pytestmark = pytest.mark.skipif(not os.environ.get("TRAILBEAM_TEST_POSTGRES_URL"),
                                reason="TRAILBEAM_TEST_POSTGRES_URL is not set")
REPLICAS = 3
THREADS = 16


@pytest.fixture
def replicas():
    """``make(store_bodies)`` -> REPLICAS stores on one fresh schema, all opened at once (as replicas that start
    together run the migrations at once)."""
    from pg_helpers import drop_schema, new_schema
    from trailbeam.server.postgres import PostgresStore

    made = []

    def make(store_bodies=frozenset(), n=REPLICAS, **kw):
        url = new_schema()
        with concurrent.futures.ThreadPoolExecutor(n) as pool:
            stores = list(pool.map(lambda _: PostgresStore(url, store_bodies=store_bodies, bucket_ns=10 ** 9,
                                                           ingest_connections=4, **kw), range(n)))
        made.append((url, stores))
        return stores
    yield make
    for url, stores in made:
        for s in stores:
            s.close()
        drop_schema(url)


def assert_replica_snapshot(stores, store, name, skip=()):
    """assert_snapshot on one replica; when it fails, the message also says whether the stored state or the
    replica's reads were wrong (pg_helpers.replica_report, QV-552)."""
    from pg_helpers import replica_report

    try:
        assert_snapshot(store, name, skip=skip)
    except AssertionError as e:
        raise AssertionError(f"{e}\n{replica_report(stores, store)}") from e


def scatter(stores, exports, seed):
    """Send every export to a random replica, in a random order, THREADS at a time."""
    rng = random.Random(seed)
    work = [(rng.choice(stores), records) for records in exports]
    rng.shuffle(work)
    with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
        for f in [pool.submit(s.insert, records) for s, records in work]:
            f.result()


@pytest.mark.parametrize("seed", range(4))
@pytest.mark.parametrize("name", sorted(cases.DATASETS))
def test_one_span_per_export_to_random_replicas_in_random_order(replicas, name, seed):
    """All but the kept body: contract 15.4 keeps the first send's body that arrived, so a message whose sends
    arrive in another order can show another send's body (as test_one_span_per_export_in_reverse_order)."""
    stores = replicas(cases.store_bodies(name))
    spans = [[r] for records in cases.exports(name) for r in records]
    scatter(stores, spans, seed)
    for s in stores:  # every replica gives the same answers
        assert_replica_snapshot(stores, s, name, skip=("body_view", "body_search"))


@pytest.mark.parametrize("seed", range(3))
@pytest.mark.parametrize("name", sorted(cases.DATASETS))
def test_whole_exports_to_random_replicas_in_random_order(replicas, name, seed):
    stores = replicas(cases.store_bodies(name))
    scatter(stores, cases.exports(name), seed)
    assert_replica_snapshot(stores, random.Random(seed).choice(stores), name)


def test_retries_on_another_replica_change_nothing(replicas):
    """An exporter whose request timed out sends it again, and the load balancer picks another replica."""
    name = "joins"
    stores = replicas(cases.store_bodies(name))
    exports = cases.exports(name)
    scatter(stores, exports + exports + exports, seed=11)
    assert_replica_snapshot(stores, stores[0], name)


def test_tenants_match_the_shared_expected_outputs_across_replicas(replicas):
    from trailbeam.server import queries

    stores = replicas()
    spans = [[r] for records in cases.exports("contract-3.2") for r in records]
    scatter(stores, spans, seed=5)
    s = stores[1]
    now, lt = int(TENANTS["now_ns"]), TENANTS["lambda_timeout_s"]
    for case in TENANTS["stats"]:
        got = queries.tenants(s, now, lt, case["from_ms"], case["to_ms"])
        assert {k: got[k] for k in ("total_sent", "untagged_sent")} == \
               {k: case[k] for k in ("total_sent", "untagged_sent")}, case["name"]
        assert cases.rows_match(got["rows"], case["rows"], TENANTS["p95_relative_error"]), case["name"]
    for case in TENANTS["filter"]:
        assert sorted(s.recent_messages(100, tenant=case["tenant"])) == case["message_ids"], case["tenant"]
    for case in TENANTS["search"]:
        assert queries.find_tenants(s, case["text"]) == case["tenants"], case["text"]


def _records(spans):
    return decode(cases.to_proto(spans).SerializeToString(), "application/x-protobuf").records


def test_a_joined_settle_and_its_message_s_own_span_at_the_same_moment(replicas):
    """A delete carries no message ID: its join reaches the message through the receipt hash. At the same moment
    another replica stores a redelivery of that message. Neither summary may lose the other's span."""
    a, b = replicas(n=2)
    w = cases.Consumer()
    for i in range(60):
        m, t = f"m{i}", cases.T0 + i * 10 * cases.SEC
        a.insert(_records([w.send(t, m), w.receive(t + cases.SEC, m, f"h{i}")]))
        both = threading.Barrier(2)
        delete = _records([w.delete(t + 3 * cases.SEC, f"h{i}")])
        again = _records([w.receive(t + 2 * cases.SEC, m, f"h{i}-2", count=2)])
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            for f in [pool.submit(lambda s, r: (both.wait(), s.insert(r)), s, r) for s, r in ((a, delete), (b, again))]:
                f.result()
        want = summary.summarize(a.message_rows(m))
        got = a.summaries([m])[0]
        assert {c: got[c] for c in ("last_ns", "deliveries", "final_delete")} == \
               {"last_ns": want["last_ns"], "deliveries": want["deliveries"], "final_delete": int(want["final_delete"])}, m


def test_a_joined_settle_sees_the_place_its_message_moved_to_while_it_waited(replicas):
    """QV-422. A delete carries no message ID, so its export takes the message's lock only once the join has found
    the message, after it read the list of places. Meanwhile another replica stores a newer span of the message in a
    new place and moves the message's summary there. The delete's export must look the message up in that place
    too: with the list it read before, it found no summary, wrote a second one for the message without the newer
    span, and reads then showed the message twice (counts) or without the delete."""
    a, b = replicas(n=2)
    w = cases.Consumer()
    s = lambda n: cases.T0 + n * cases.SEC  # noqa: E731 (one-second places: every span below in a place of its own)
    for spans in ([w.send(s(0), "m")], [w.receive(s(10), "m", "h1")], [w.receive(s(20), "m", "h2", count=2)]):
        b.insert(_records(spans))
    joined, go = threading.Event(), threading.Event()
    locate = a._locate_hashes

    def located_then_wait(*args, **kw):  # the delete's join has read the places and found the receive
        out = locate(*args, **kw)
        if not joined.is_set():
            joined.set()
            go.wait(30)
        return out
    a._locate_hashes = located_then_wait
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        delete = pool.submit(a.insert, _records([w.delete(s(21), "h2")]))
        assert joined.wait(30)
        b.insert(_records([w.receive(s(30), "m", "h3", count=3)]))  # a new place, newer: the summary moves there
        go.set()
        assert delete.result() == (1, 0)
    for store in (a, b):
        assert store.counts()["messages"] == 1
        want = summary.summarize(store.message_rows("m"))
        assert [(r["kind"], r["time_ns"]) for r in store.message_rows("m")] == \
               [("send", s(0)), ("receive", s(10)), ("receive", s(20)), ("delete", s(21)), ("receive", s(30))]
        got = store.summaries(["m"])[0]
        assert {c: got[c] for c in ("last_ns", "deliveries", "final_delete")} == \
               {"last_ns": want["last_ns"], "deliveries": want["deliveries"], "final_delete": int(want["final_delete"])}
        assert got["deliveries"] == 3


def test_a_summary_row_without_its_lookup_row_is_counted_but_not_listed(replicas):
    """QV-552: what the nightly showed (counts right, m-pay missing from the lists and rows) is what a summary row
    without its mid_places row gives: counts walk the summary rows, lists and rows find a message through its
    lookup rows. The report of a failed replica test names it, so the next sighting says whether the stored state
    was like this or the reads were wrong."""
    import psycopg
    from pg_helpers import replica_report

    a, b = replicas(n=2)
    w = cases.Consumer()
    for i, m in enumerate(("m1", "m2")):
        a.insert(_records([w.send(cases.T0 + i * cases.SEC, m)]))
    assert "stored state: consistent" in replica_report([a, b])
    with psycopg.connect(a.url, autocommit=True) as c:
        c.execute("DELETE FROM mid_places WHERE mid = 'm2'")
    assert b.counts()["messages"] == 2
    assert b.recent_messages(10) == ["m2", "m1"]  # the page walk lists it ...
    assert [s["mid"] for s in b.summaries(["m2", "m1"])] == ["m1"] and b.message_rows("m2") == []  # ... no more
    report = replica_report([a, b], b)
    assert "m2@0/" in report and "summary row without its mid_places row" in report
    assert "replica 1 (failed): counts 2" in report and "no rows for ['m2']" in report


def test_a_summary_whose_strays_miss_a_place_of_its_spans_is_reported(replicas):
    """QV-906: what the main run at 188b30d showed (every list and count right, m-fifo-2's own events without its
    send, a second before the rest) is what a summary whose strays don't name the place of one of its spans gives:
    a by-message read finds a message's spans in its home and its strays only. The report called that stored state
    consistent; it names it now, and each replica's short read of the message."""
    import psycopg
    from pg_helpers import replica_report

    a, b = replicas(n=2)
    w = cases.Consumer()
    a.insert(_records([w.send(cases.T0, "m")]))
    b.insert(_records([w.receive(cases.T0 + 10 * cases.SEC, "m", "h1")]))  # another place: the summary moves there
    assert "stored state: consistent" in replica_report([a, b])
    assert len(b.message_rows("m")) == 2
    with psycopg.connect(a.url, autocommit=True) as c:
        c.execute("UPDATE messages SET strays_json = '[]' WHERE mid = 'm'")
    assert [r["kind"] for r in b.message_rows("m")] == ["receive"]  # the send is stored, and not read
    report = replica_report([a, b], b)
    assert "that its strays don't name (by-message reads miss them)" in report
    assert "replica 1 (failed): counts 1" in report and "rows (read, stored) {'m': (1, 2)}" in report


@pytest.mark.parametrize("blind", ["export", "read"])
def test_a_connection_blind_to_a_new_place_is_replaced_and_nothing_is_missed(replicas, blind):
    """QV-906: Postgres can leave a running connection blind to a place another replica made (its ``places`` row
    seen, its partitions not, for as long as nothing else changes those tables' partitions; CI's log had the
    INSERT of that run fail on it). A read there finds nothing, so the export that moved m-fifo-2's summary to its
    receive's place wrote it without the send. That can't be brought about on purpose, so here the check
    (``_unseen``) says so once for the send's place, on the connection that would read it: the connection is
    closed (the pool opens another) and the export or read goes on, on one that sees it."""
    import json

    import psycopg

    a, b = replicas(n=2)
    w = cases.Consumer()
    assert b.counts()["messages"] == 0  # b's connections are open before the send's place is made
    a.insert(_records([w.send(cases.T0, "m")]))
    place = (0, cases.T0 // 10 ** 9)
    unseen, blinded = b._unseen, []

    def once_blind(conn, places):
        exporting = getattr(b._tx, "locked", None) is not None
        if place in places and not blinded and exporting == (blind == "export"):
            blinded.append(conn)
            return [place]
        return unseen(conn, places)
    b._unseen = once_blind
    if blind == "export":
        assert b.insert(_records([w.receive(cases.T0 + 10 * cases.SEC, "m", "h1")])) == (1, 0)
    assert [r["kind"] for r in b.message_rows("m")] == (["send", "receive"] if blind == "export" else ["send"])
    assert len(blinded) == 1 and blinded[0].closed
    if blind == "export":
        with psycopg.connect(a.url, autocommit=True) as c:
            assert c.execute("SELECT rclass, bucket, strays_json FROM messages WHERE mid = 'm'").fetchall() == \
                   [(0, place[1] + 10, json.dumps([list(place)]))]


# ---- retention: one replica at a time ---------------------------------------------------------------------

def _purge(store, cutoffs):
    resume, n = None, 0
    while True:
        st = store.purge_step(cutoffs, resume, 50)
        n, resume = n + st.deleted, st.resume
        if resume is None:
            return n


def test_one_replica_runs_retention_and_another_takes_over_when_it_dies(replicas):
    import psycopg

    from trailbeam.server.store import Cutoffs

    a, b = replicas(cases.store_bodies("joins"), n=2)
    for records in cases.exports("joins"):
        a.insert(records)
    everything = Cutoffs(2 ** 63 - 1)
    assert _purge(a, Cutoffs(None)) == 0 and a.retention_lease_held  # a takes the lease at its first pass
    assert _purge(b, everything) == 0 and not b.retention_lease_held  # b does nothing while a holds it
    assert b.counts()["messages"] > 0
    with psycopg.connect(a.url, autocommit=True) as c:  # a's lease connection dies (as when its replica is killed)
        # with a timeout, pg_terminate_backend waits for the backend to exit (and so release the lock); without one it
        # returns once the signal is sent, and b's try-lock can still find the lock held (Postgres 14+)
        killed = c.execute("SELECT pg_terminate_backend(pid, 10000) FROM pg_locks"
                           " WHERE locktype = 'advisory' AND objid = %s", (a._lease_key & 0xFFFFFFFF,)).fetchall()
        assert killed == [(True,)]
    stored = sum(b.counts()["spans"].values())
    assert _purge(b, everything) == stored and b.retention_lease_held  # b takes over
    assert b.counts() == {"spans": {}, "messages": 0, "unjoined_settles": 0}
    assert _purge(a, everything) == 0 and not a.retention_lease_held  # a sees it lost the lease
    b.close()  # closing gives the lease back
    assert _purge(a, everything) == 0 and a.retention_lease_held
