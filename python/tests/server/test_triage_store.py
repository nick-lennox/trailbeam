"""The triage store (triage_store.py, QV-813; SQLite schema 34, Postgres schema 28) on SQLite (a file and :memory:)
and Postgres: the shared rule cases of contract/fixtures/triage-parity.json read through the store and written once
(the same cases the hosted app's engine and @trailbeam/ui run), and the hosted app's store behaviour with the four
fixes of QV-554: split and merged causes (QV-555), NUL on Postgres and hidden characters in notes (QV-557), Undo
racing a note (QV-558). QV-556 (assign naming another account's user) is in test_triage_api.py.

The Postgres cases run when TRAILBEAM_TEST_POSTGRES_URL names a database, as in test_postgres.py."""
import copy
import json
import os
import sys
import threading
from pathlib import Path

import pytest
from trailbeam.server import triage, triage_store
from trailbeam.server.db import Database
from trailbeam.server.triage_store import Fail, TriageTables

ROOT = Path(__file__).resolve().parents[2]
F = json.loads((ROOT.parent / "contract" / "fixtures" / "triage-parity.json").read_text())
PG = os.environ.get("TRAILBEAM_TEST_POSTGRES_URL")
needs_pg = pytest.mark.skipif(not PG, reason="TRAILBEAM_TEST_POSTGRES_URL is not set")

T0 = 1_764_000_000_000
MIN = 60_000
A = "v1|orders|billing|exc:TimeoutError:aa"
B = "v1|orders|billing|exc:TimeoutError:bb"
M = "v1|orders|billing|exc:TimeoutError:*"


def cause(key=A, id_="ca", label="billing timed out", queue="orders"):
    return {"key": key, "id": id_, "label": label, "queue": queue}


def pg_store():
    sys.path.insert(0, str(ROOT / "tests" / "conformance"))
    from pg_helpers import postgres_store
    return postgres_store()


KINDS = ["sqlite", "sqlite-memory", pytest.param("postgres", marks=needs_pg)]


@pytest.fixture(params=KINDS)
def backing(request, tmp_path):
    if request.param == "sqlite":
        db = Database(str(tmp_path / "trailbeam.sqlite"))
    elif request.param == "sqlite-memory":
        db = Database(":memory:")
    else:
        db = pg_store()
    yield db
    db.close()


@pytest.fixture
def t(backing):
    return TriageTables(backing)


def put(t: TriageTables, row: dict) -> None:
    """A row as the fixture gives it, stored as is."""
    cols = {"cause_key": row["causeKey"], "note_count": row.get("noteCount", 0), "created_at": row["createdAt"],
            **dict(zip((c for _, c in triage_store._COLS), triage_store._vals(row)))}
    t._run(f"INSERT INTO cause_triage (ws, {', '.join(cols)}) VALUES (?{', ?' * len(cols)})",
           (t.ws, *cols.values()))


def events(t: TriageTables, key=A) -> list:
    return [e["kind"] for e in reversed(t.thread(key)["items"])]


# ── the shared rule cases, through the store ─────────────────────────────────────────────────────────────────────

ROW_CASES = [c for c in F["triageOf"] if c["row"]]


@pytest.mark.parametrize("c", ROW_CASES, ids=lambda c: c["name"])
def test_the_shared_cases_read_the_same_through_the_store_and_are_written_once(t, c):
    row = copy.deepcopy(c["row"])
    put(t, row)
    stored = t.row_by_key(row["causeKey"])
    assert stored == row, "a row reads back as it was stored"
    group = copy.deepcopy(c["group"])
    if group is None:
        assert triage.public(triage.triage_of(stored, None, c["now"])) == c["expected"]
        return
    g = {**group, "key": row["causeKey"], "label": row["label"], "queue": row["queue"]}
    by_id, _ = t.triage_of_groups([g], c["now"])
    assert triage.public(by_id[g["id"]]) == c["expected"]
    # what the read found is stored: read again, the state is the same, and nothing more is written
    after = t.row_by_key(row["causeKey"])
    want = c["expected"]
    assert after["status"] == want["status"]
    if want["ended"] or want["regression"]:
        assert after["updatedAt"] > row["updatedAt"]
        assert events(t, row["causeKey"]) == ["ignore_ended" if want["ended"] else "regressed"]
    else:
        assert after["updatedAt"] == row["updatedAt"], "a count is not a change: Undo still works"
        assert events(t, row["causeKey"]) == []
    again, _ = t.triage_of_groups([g], c["now"])
    for k in ("status", "regressed", "regressedAt", "regressedVersion", "regressedCount", "seen", "until", "more"):
        assert triage.public(again[g["id"]])[k] == want[k], k
    assert again[g["id"]]["ended"] is None and again[g["id"]]["regression"] is None
    assert len(t.thread(row["causeKey"])["items"]) == (1 if want["ended"] or want["regression"] else 0)


def test_two_reads_at_once_write_a_regression_once(backing):
    t = TriageTables(backing)
    t.set_status(cause(), {"status": "resolved"}, [], "1", T0)
    arrivals = [{"mid": f"m{i}", "seq": (T0 + i * MIN) * 1000 + 1, "ms": T0 + i * MIN, "version": None} for i in (1, 2)]
    g = {**cause(), "arrivals": arrivals}
    go = threading.Barrier(4)

    def read():
        go.wait()
        TriageTables(backing).triage_of_groups([g], T0 + 10 * MIN)
    threads = [threading.Thread(target=read) for _ in range(4)]
    [x.start() for x in threads]
    [x.join() for x in threads]
    assert events(t) == ["resolved", "regressed"]
    r = t.row_by_key(A)
    assert (r["status"], r["regressedCount"], r["statusBy"]) == ("open", 2, "1")


# ── changes and Undo ─────────────────────────────────────────────────────────────────────────────────────────────

def test_resolve_ignore_and_reopen_write_the_row_and_the_thread(t):
    tok = t.set_status(cause(), {"status": "resolved", "mode": "next_version"}, ["1.4.3"], "1", T0)["token"]
    r = t.row_by_key(A)
    assert (r["status"], r["resolveMode"], r["resolveVersions"], r["sinceSeq"]) == ("resolved", "next_version", ["1.4.3"], T0 * 1000)
    t.set_status(cause(), {"status": "ignored", "more": 10}, [], "2", T0 + 1)
    r = t.row_by_key(A)
    assert (r["status"], r["ignoreMore"], r["ignoreSeen"], r["resolveMode"], r["statusBy"]) == ("ignored", 10, 0, None, "2")
    t.set_status(cause(), {"status": "ignored", "forS": 3600}, [], "2", T0 + 2)
    assert t.row_by_key(A)["ignoreUntil"] == T0 + 2 + 3_600_000
    t.set_status(cause(), {"status": "open"}, [], "2", T0 + 3)
    assert events(t) == ["resolved", "ignored", "ignored", "unignored"]
    assert t.set_status(cause(), {"status": "open"}, [], "2", T0 + 4)["token"] is None, "already open: nothing"
    assert tok and t.thread(A)["items"][-1]["data"] == {"mode": "next_version", "versions": ["1.4.3"]}, "no Undo data"


@pytest.mark.parametrize("form, versions, error", [
    ({"status": "done"}, [], "Pick resolve, ignore or reopen."),
    ({"status": "resolved", "mode": "later"}, [], "Pick how to resolve it."),
    ({"status": "resolved", "mode": "next_version"}, [], "This cause's consumer doesn't report service.version, so "
                                                         "Trailbeam can't tell versions apart."),
    ({"status": "ignored", "forS": 60}, [], "Pick how long to ignore it."),
    ({"status": "ignored", "forS": True}, [], "Pick how long to ignore it."),
    ({"status": "ignored", "more": 5}, [], "Pick how long to ignore it."),
    ({"status": "ignored", "more": 10, "forS": 3600}, [], "Pick how long to ignore it."),
])
def test_a_choice_not_offered_is_refused_in_the_hosted_app_s_words(t, form, versions, error):
    with pytest.raises(Fail, match="^" + error.replace("(", r"\(").replace(".", r"\.") + "$"):
        t.set_status(cause(), form, versions, "1", T0)
    assert t.rows() == []


def test_undo_puts_the_row_back_for_its_maker_within_a_minute_while_nobody_changed_it(t):
    first = t.set_status(cause(), {"status": "resolved"}, [], "1", T0)["token"]
    second = t.assign(cause(), "2", "1", {"2"}, T0 + 1)["token"]
    with pytest.raises(Fail, match="nothing to undo"):
        t.undo(second, "2", T0 + 2)  # someone else's
    with pytest.raises(Fail, match="too late"):
        t.undo(second, "1", T0 + 1 + triage.UNDO_MS + 1)
    with pytest.raises(Fail, match="Someone changed this cause since"):
        t.undo(first, "1", T0 + 2)  # the assign came after it
    t.undo(second, "1", T0 + 2)
    r = t.row_by_key(A)
    assert (r["status"], r["assignee"]) == ("resolved", None) and events(t) == ["resolved"]
    with pytest.raises(Fail, match="Someone changed this cause since"):
        t.undo(first, "1", T0 + 3)  # the Undo of the assign changed the row too
    # the row a change made goes with its Undo
    tok = t.set_status(cause(key=B, id_="cb"), {"status": "resolved"}, [], "1", T0)["token"]
    t.undo(tok, "1", T0 + 3)
    assert t.row_by_key(B) is None and events(t, B) == []
    with pytest.raises(Fail, match="nothing to undo"):
        t.undo(tok, "1", T0 + 4)


def test_undo_racing_a_note_keeps_the_row_and_the_note_qv_558(t):
    tok = t.set_status(cause(), {"status": "resolved"}, [], "1", T0)["token"]
    t.add_note(cause(), "looking into it", None, "2", T0 + 1)
    t.undo(tok, "1", T0 + 2)
    r = t.row_by_key(A)
    assert (r["status"], r["noteCount"], r["statusBy"]) == ("open", 1, None)
    assert events(t) == ["note"]
    # a note whose count was lost still stops the delete
    tok = t.set_status(cause(key=B, id_="cb"), {"status": "resolved"}, [], "1", T0)["token"]
    t._run("INSERT INTO cause_events (id, ws, cause_key, kind, actor, body, created_at) VALUES ('n', ?, ?, 'note', '2', 'x', ?)",
           (t.ws, B, T0 + 1))
    t.undo(tok, "1", T0 + 2)
    assert t.row_by_key(B)["status"] == "open"


def test_a_change_made_in_between_is_read_again_not_overwritten(t, monkeypatch):
    t.assign(cause(), "2", "1", {"2", "3"}, T0)
    real = t._ensure_row
    calls = []

    def stale(c, at):
        r = real(c, at)
        if not calls:  # someone resolves it between this read and the write
            calls.append(1)
            TriageTables(t._t.store).set_status(c, {"status": "resolved"}, [], "3", at)
        return r
    monkeypatch.setattr(t, "_ensure_row", stale)
    t.assign(cause(), "3", "1", {"2", "3"}, T0 + 5)
    r = t.row_by_key(A)
    assert (r["status"], r["assignee"]) == ("resolved", "3"), "both changes stand"


# ── split and merged causes (QV-555) ─────────────────────────────────────────────────────────────────────────────

def test_split_causes_start_with_the_merged_cause_s_triage_and_then_keep_their_own(t):
    t.set_status(cause(key=M, id_="cm"), {"status": "resolved"}, [], "1", T0)
    rows = t.rows()
    assert triage.row_for(rows, A)["causeKey"] == M and triage.row_for(rows, B)["causeKey"] == M
    # reopening one split cause gives it its own row; the merged row and the other text stay resolved
    t.set_status(cause(), {"status": "open"}, [], "2", T0 + 1)
    rows = t.rows()
    assert triage.row_for(rows, A)["status"] == "open" and triage.row_for(rows, A)["causeKey"] == A
    assert triage.row_for(rows, B)["status"] == "resolved" and t.row_by_key(M)["status"] == "resolved"
    assert t.row_by_key(A)["causeId"] == "ca", "a row keeps only its own cause's ID"
    assert events(t, A) == ["reopened"] and events(t, M) == ["resolved"]


def test_a_merged_cause_with_no_row_of_its_own_writes_the_newest_row_of_its_texts(t):
    t.assign(cause(), "2", "1", {"2"}, T0)
    t.set_status(cause(key=B, id_="cb"), {"status": "ignored"}, [], "1", T0 + 5)
    t.add_note(cause(key=M, id_="cm"), "merged now", None, "1", T0 + 9)
    assert t.row_by_key(M) is None and t.row_by_key(B)["noteCount"] == 1 and t.row_by_key(A)["noteCount"] == 0


def test_a_split_cause_s_regression_goes_to_its_own_row(t):
    t.set_status(cause(key=M, id_="cm"), {"status": "resolved"}, [], "1", T0)
    arr = [{"mid": "m1", "seq": (T0 + MIN) * 1000 + 1, "ms": T0 + MIN, "version": "2"}]
    by_id, _ = t.triage_of_groups([{**cause(), "arrivals": arr}, {**cause(key=B, id_="cb"), "arrivals": []}], T0 + H)
    assert by_id["ca"]["regressed"] and by_id["cb"]["status"] == "resolved"
    assert t.row_by_key(A)["regressedAt"] is not None and t.row_by_key(M)["status"] == "resolved"
    assert events(t, A) == ["regressed"]


H = 3_600_000


# ── notes ────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_notes_edit_and_delete(t):
    nid = t.add_note(cause(), "see https://x.io", "m-1", "2", T0)
    assert t.row_by_key(A)["noteCount"] == 1 and t.row_by_key(A)["status"] == "open"
    with pytest.raises(Fail, match="Only the person who wrote a note can edit it.") as e:
        t.edit_note(nid, "mine now", "3", T0 + 1)
    assert e.value.status == 403
    t.edit_note(nid, "see https://y.io", "2", T0 + 1)
    with pytest.raises(Fail, match="or an owner or admin"):
        t.delete_note(nid, "3", False, T0 + 2)
    t.delete_note(nid, "3", True, T0 + 2)
    item = t.thread(A)["items"][0]
    assert (item["body"], item["deletedBy"], item["editedAt"], item["messageId"]) == (None, "3", T0 + 1, "m-1")
    assert t.row_by_key(A)["noteCount"] == 0
    with pytest.raises(Fail, match="That note has been deleted") as e:
        t.edit_note(nid, "x", "2", T0 + 3)
    assert e.value.status == 404


@pytest.mark.parametrize("body, error", [
    ("", "Write the note first."), ("  ​\n", "Write the note first."),
    ("a\x00b", "hidden characters"), ("a‮b", "hidden characters"), ("a\ud83d", "hidden characters"),
    ("x" * 2001, "up to 2,000 characters"),
])
def test_a_note_that_can_t_be_saved_is_refused_on_every_store_qv_557(t, body, error):
    with pytest.raises(Fail, match=error):
        t.add_note(cause(), body, None, "1", T0)
    assert t.rows() == []


def test_a_cause_holds_at_most_max_notes(t, monkeypatch):
    monkeypatch.setattr(triage, "MAX_NOTES", 2)
    t.add_note(cause(), "one", None, "1", T0)
    two = t.add_note(cause(), "two", None, "1", T0 + 1)
    with pytest.raises(Fail, match="This cause has 2 notes"):
        t.add_note(cause(), "three", None, "1", T0 + 2)
    t.delete_note(two, "1", False, T0 + 3)
    t.add_note(cause(), "three", None, "1", T0 + 4)


def test_the_store_holds_at_most_max_triage_rows(t, monkeypatch):
    monkeypatch.setattr(triage, "MAX_TRIAGE_ROWS", 1)
    t.set_status(cause(), {"status": "resolved"}, [], "1", T0)
    with pytest.raises(Fail, match="has triaged 1 causes"):
        t.set_status(cause(key=B, id_="cb"), {"status": "resolved"}, [], "1", T0)


# ── NUL (QV-557 on Postgres) ─────────────────────────────────────────────────────────────────────────────────────

def test_a_key_and_label_with_nul_round_trip_and_undo_puts_them_back(t):
    key = "v1|orders|billing|exc:ValueError:\x00\x01"
    c = cause(key=key, id_="cn", label="ValueError: '\x00\x01'")
    tok = t.set_status(c, {"status": "resolved"}, [], "1", T0)["token"]
    t.add_note(c, "binary input", None, "1", T0 + 1)
    r = t.row_by_key(key)
    assert (r["causeKey"], r["label"]) == (key, c["label"]) and t.row_by_id("cn")["causeKey"] == key
    t.set_status(c, {"status": "ignored"}, [], "1", T0 + 2)
    tok = t.thread(key)["items"][0]["id"]
    t.undo(tok, "1", T0 + 3)
    assert t.row_by_key(key)["status"] == "resolved" and t.row_by_key(key)["label"] == c["label"]


def test_names_user_finds_only_who_the_triage_names(t):
    t.assign(cause(), "7", "1", {"7"}, T0)
    t.assign(cause(), None, "1", {"7"}, T0 + 1)
    t._run("UPDATE cause_triage SET assigned_by = NULL")
    assert t.names_user("7") and t.names_user("1") and not t.names_user("8") and not t.names_user("%")


def test_the_tables_are_in_a_new_store_s_schema(backing):
    assert isinstance(triage_store.tables_for(backing), TriageTables)
    assert triage_store.tables_for(object()) is None
