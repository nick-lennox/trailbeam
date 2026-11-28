"""The triage JSON API (triage_api.py, QV-813) in the server, over HTTP: who may read and change triage (accounts on:
members and admins act, an admin deletes anyone's note, a role that may only read is refused every write; accounts
off: as the other write routes), the hosted app's checks and sentences, assign naming no one outside the
workspace's triage (QV-556), a note from a message page, and the assignment email."""
import json
import threading
import time

import pytest
from test_openapi import request
from trailbeam.server import access, triage_api
from trailbeam.server.db import Database
from trailbeam.server.passwords import Hasher
from trailbeam.server.server import make_server
from trailbeam.server.tokens import Tokens

QUICK = Hasher(log2_n=10, r=8, p=1)
J = {"Content-Type": "application/json"}
T0 = 1_764_000_000_000
KEY = "v1|orders|billing|exc:TimeoutError:ab12"


def group(id_="c1", key=KEY, arrivals=(), versions=()):
    return {"id": id_, "key": key, "label": "billing timed out", "queue": "orders", "count": max(1, len(arrivals)),
            "inferred": False, "arrivals": list(arrivals),
            "versions": [{"version": v, "count": 1, "firstMs": T0, "lastMs": T0} for v in versions]}


class Server:
    def __init__(self, accounts=True, mailer=None):
        self.db = Database(":memory:")
        self.httpd = make_server(self.db, "127.0.0.1", 0, ui_dir=None)
        self.app = self.httpd.app
        self.app.access.state.ttl_s = 0.0
        self.api: triage_api.TriageApi = self.app.triage
        self.now = T0
        self.api.now = lambda: self.now
        self.read = {"groups": [group()], "causeOf": {"m-1": "c1"}, "capped": False}
        self.api.causes = lambda: self.read
        self.sent = []
        self.api.mailer = (lambda to, mail: self.sent.append((to, mail))) if mailer else None
        self.api.spawn = lambda fn: fn()
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        self.admin = self.member = {}
        if accounts:
            acc = self.app.accounts
            now = time.time_ns() // 1_000_000
            self.ada = acc.create_first_admin("ada@example.com", "Ada", QUICK.hash("pw pw pw pw"), now)
            self.ben = acc.create_user("ben@example.com", "Ben", "member", QUICK.hash("pw pw pw pw"), now)
            self.cy = acc.create_user("cy@example.com", "Cy", "member", QUICK.hash("pw pw pw pw"), now)
            t = Tokens(acc)
            self.admin = {"Authorization": "Bearer " + t.create_personal(self.ada, "ada")[1]}
            self.member = {"Authorization": "Bearer " + t.create_personal(self.ben, "ben")[1]}

    def __call__(self, method, path, obj=None, headers=None):
        data = json.dumps(obj).encode() if obj is not None else None
        status, _h, body = request(self.url, method, path, data, {**(J if data is not None else {}), **(headers or {})})
        return status, json.loads(body) if body else None

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.db.close()


@pytest.fixture
def srv():
    s = Server(mailer=True)
    yield s
    s.close()


def test_people_must_sign_in_to_read_or_change_triage(srv):
    assert srv("GET", "/api/triage")[0] == 401
    assert srv("GET", "/api/triage/causes/c1")[0] == 401
    assert srv("POST", "/api/triage/causes/c1/status", {"status": "resolved"})[0] == 401
    assert srv("POST", "/api/triage/undo", {"token": "x"})[0] == 401
    assert srv.app.triage.store.rows() == []


def test_a_member_resolves_reads_and_undoes(srv):
    status, out = srv("POST", "/api/triage/causes/c1/status", {"status": "resolved"}, srv.member)
    assert status == 200 and out["token"]
    status, listed = srv("GET", "/api/triage?status=resolved", headers=srv.member)
    assert status == 200 and listed["filter"] == "resolved" and listed["listed"] == ["c1"]
    t = listed["causes"]["c1"]
    assert (t["status"], t["statusBy"], t["statusAt"]) == ("resolved", str(srv.ben), T0)
    assert listed["counts"] == {"open": 0, "mine": 0, "unassigned": 0, "resolved": 1, "ignored": 0, "all": 1}
    assert listed["people"] == {"me": str(srv.ben), "names": {str(srv.ada): "Ada", str(srv.ben): "Ben", str(srv.cy): "Cy"},
                                "members": [str(srv.ada), str(srv.ben), str(srv.cy)]}
    assert [m["name"] for m in listed["assignable"]] == ["Ada", "Ben", "Cy"]
    # the default filter is open; anything else is too
    assert srv("GET", "/api/triage?status=nope", headers=srv.member)[1]["listed"] == []
    # someone else can't undo it
    assert srv("POST", "/api/triage/undo", {"token": out["token"]}, srv.admin) == (400, {"error": "There is nothing to undo."})
    srv.now += 1
    assert srv("POST", "/api/triage/undo", {"token": out["token"]}, srv.member) == (200, {"ok": True})
    assert srv("GET", "/api/triage", headers=srv.member)[1]["listed"] == ["c1"]


def test_the_cause_answers_its_row_triage_and_thread_without_what_undo_needs(srv):
    srv.read["groups"] = [group(versions=["1.4.3"])]
    srv("POST", "/api/triage/causes/c1/status", {"status": "resolved", "mode": "next_version"}, srv.member)
    srv.now += 1
    assert srv("POST", "/api/triage/causes/c1/notes", {"body": "fixed in 1.4.4"}, srv.member)[0] == 201
    status, out = srv("GET", "/api/triage/causes/c1", headers=srv.admin)
    assert status == 200 and out["current"] and out["versions"] == ["1.4.3"] and out["undoMs"] == 60_000
    assert out["triage"]["mode"] == "next_version" and out["triage"]["notes"] == 1
    assert [i["kind"] for i in out["thread"]["items"]] == ["note", "resolved"] and out["thread"]["total"] == 2
    assert "prev" not in json.dumps(out) and "after" not in out["thread"]["items"][1]["data"]
    assert out["people"]["me"] == str(srv.ada)
    # with no unfinished messages now, it is read from its row
    srv.read["groups"] = []
    status, out = srv("GET", "/api/triage/causes/c1", headers=srv.member)
    assert status == 200 and not out["current"] and out["triage"]["gone"] and out["triage"]["status"] == "resolved"
    assert srv("GET", "/api/triage/causes/zz", headers=srv.member) == (
        404, {"error": "That cause can't be found any more. Reload the page."})


def test_choices_not_offered_and_bad_bodies_are_400_in_the_hosted_app_s_words(srv):
    m = srv.member
    assert srv("POST", "/api/triage/causes/c1/status", {"status": "resolved", "mode": "next_version"}, m) == (
        400, {"error": "This cause's consumer doesn't report service.version, so Trailbeam can't tell versions apart."})
    assert srv("POST", "/api/triage/causes/c1/status", {"status": "ignored", "forS": 5}, m) == (
        400, {"error": "Pick how long to ignore it."})
    assert srv("POST", "/api/triage/causes/c1/notes", {"body": "a‮b"}, m)[0] == 400
    assert srv("POST", "/api/triage/causes/c1/notes", {"body": 5}, m) == (400, {"error": "Write the note first."})
    assert srv("POST", "/api/triage/causes/c1/notes", {"body": "half \ud83d"}, m)[0] == 400
    assert srv("POST", "/api/triage/causes/c1/assign", {}, m) == (400, {"error": "Pick someone in this workspace."})
    assert srv("POST", "/api/triage/causes/c1/assign", {"assignee": ["x"]}, m)[0] == 400
    assert srv("POST", "/api/triage/causes/zz/status", {"status": "resolved"}, m)[0] == 404
    assert srv("POST", "/api/triage/nope", {}, m)[0] == 404
    assert srv("PATCH", "/api/triage/causes/c1", {}, m)[0] == 404
    assert srv.app.triage.store.rows() == []


def test_a_note_from_a_message_page_names_a_message_in_the_cause(srv):
    assert srv("POST", "/api/triage/causes/c1/notes", {"body": "this one", "messageId": "m-2"}, srv.member) == (
        400, {"error": "That message isn't in this cause any more. Reload the page."})
    status, out = srv("POST", "/api/triage/causes/c1/notes", {"body": "this one", "messageId": "m-1"}, srv.member)
    assert status == 201
    item = srv("GET", "/api/triage/causes/c1", headers=srv.member)[1]["thread"]["items"][0]
    assert (item["id"], item["messageId"], item["actor"], item["body"]) == (out["id"], "m-1", str(srv.ben), "this one")


def test_only_its_author_edits_a_note_and_an_admin_deletes_anyone_s(srv):
    nid = srv("POST", "/api/triage/causes/c1/notes", {"body": "admin's"}, srv.admin)[1]["id"]
    mine = srv("POST", "/api/triage/causes/c1/notes", {"body": "ben's"}, srv.member)[1]["id"]
    assert srv("PATCH", f"/api/triage/notes/{nid}", {"body": "ben was here"}, srv.member) == (
        403, {"error": "Only the person who wrote a note can edit it."})
    assert srv("DELETE", f"/api/triage/notes/{nid}", headers=srv.member) == (
        403, {"error": "Only the person who wrote a note, or an owner or admin, can delete it."})
    assert srv("PATCH", f"/api/triage/notes/{mine}", {"body": "ben's, edited"}, srv.member) == (200, {"ok": True})
    assert srv("DELETE", f"/api/triage/notes/{mine}", headers=srv.admin) == (200, {"ok": True})
    assert srv("DELETE", f"/api/triage/notes/{mine}", headers=srv.admin) == (
        404, {"error": "That note has been deleted. Reload the page."})
    assert srv("GET", "/api/triage/causes/c1", headers=srv.member)[1]["triage"]["notes"] == 1


def test_assign_emails_the_assignee_and_names_no_one_outside_the_workspace_s_triage_qv_556(srv):
    ben, cy = str(srv.ben), str(srv.cy)
    status, out = srv("POST", "/api/triage/causes/c1/assign", {"assignee": cy}, srv.member)
    assert status == 200 and out["token"]
    [(to, mail)] = srv.sent
    assert to == "cy@example.com" and mail["subject"] == "[Trailbeam] Ben assigned you a cause: billing timed out"
    assert "/stuck?cause=c1" in mail["text"] and "1 message not finished, on orders." in mail["text"]
    # assigning yourself sends nothing; an ID as a number is the same person
    assert srv("POST", "/api/triage/causes/c1/assign", {"assignee": srv.ben}, srv.member)[0] == 200
    assert len(srv.sent) == 1
    listed = srv("GET", "/api/triage?status=mine", headers=srv.member)[1]
    assert listed["listed"] == ["c1"] and listed["causes"]["c1"]["assignee"] == ben
    # Cy is named by this triage (assigned before), so once disabled their name is said; a user it never named,
    # and an ID nobody has, get the same sentence
    srv.app.accounts.set_disabled(srv.cy, True, T0)
    assert srv("POST", "/api/triage/causes/c1/assign", {"assignee": cy}, srv.member) == (
        400, {"error": "Cy isn't in this workspace any more."})
    dee = srv.app.accounts.create_user("dee@example.com", "Dee", "member", None, T0)
    srv.app.accounts.set_disabled(dee, True, T0)
    assert srv("POST", "/api/triage/causes/c1/assign", {"assignee": str(dee)}, srv.member) == (
        400, {"error": "That person isn't in this workspace."})
    assert srv("POST", "/api/triage/causes/c1/assign", {"assignee": "999"}, srv.member) == (
        400, {"error": "That person isn't in this workspace."})
    # a former member a row names reads with their name, but isn't a member
    srv("POST", "/api/triage/causes/c1/assign", {"assignee": None}, srv.member)
    people = srv("GET", "/api/triage/causes/c1", headers=srv.member)[1]["people"]
    assert people["names"][cy] == "Cy" and cy not in people["members"] and str(dee) not in people["names"]


def test_a_role_that_may_only_read_is_refused_every_write(srv):
    viewer = access.Who("session", "viewer", 99, "v@example.com", "Vi")
    assert srv.api.call("GET", "/api/triage", {}, viewer)[0] == 200
    for method, path, body in [("POST", "/api/triage/causes/c1/status", {"status": "resolved"}),
                               ("POST", "/api/triage/causes/c1/assign", {"assignee": None}),
                               ("POST", "/api/triage/causes/c1/notes", {"body": "x"}),
                               ("PATCH", "/api/triage/notes/n1", {"body": "x"}),
                               ("DELETE", "/api/triage/notes/n1", None),
                               ("POST", "/api/triage/undo", {"token": "t"})]:
        with pytest.raises(triage_api.ApiProblem) as e:
            srv.api.call(method, path, body, viewer)
        assert (e.value.status, e.value.message) == (403, "You can read triage here but not change it.")
    assert srv.api.store.rows() == []


def test_with_accounts_off_whoever_is_let_in_triages_as_on_the_other_write_routes():
    s = Server(accounts=False)
    try:
        status, out = s("POST", "/api/triage/causes/c1/status", {"status": "ignored", "more": 10})
        assert status == 200 and out["token"]
        listed = s("GET", "/api/triage?status=ignored")[1]
        assert listed["causes"]["c1"]["statusBy"] == "none" and listed["people"]["members"] == []
        # there are no people to assign to
        assert s("POST", "/api/triage/causes/c1/assign", {"assignee": "1"}) == (
            400, {"error": "That person isn't in this workspace."})
        nid = s("POST", "/api/triage/causes/c1/notes", {"body": "noted"})[1]["id"]
        assert s("DELETE", f"/api/triage/notes/{nid}") == (200, {"ok": True})
        # another site's form is refused, as on every write route
        assert s("POST", "/api/triage/causes/c1/notes", {"body": "x"}, {"Origin": "https://evil.example"})[0] == 403
    finally:
        s.close()


def test_with_the_shared_token_set_it_is_needed(monkeypatch):
    from trailbeam.server import auth
    s = Server(accounts=False)
    try:
        s.app.access.shared = auth.Auth("s3cret-token-0123456789")
        assert s("POST", "/api/triage/causes/c1/status", {"status": "resolved"})[0] == 401
        assert s("GET", "/api/triage")[0] == 401
        h = {"Authorization": "Bearer s3cret-token-0123456789"}
        assert s("POST", "/api/triage/causes/c1/status", {"status": "resolved"}, h)[0] == 200
        assert s("GET", "/api/triage?status=resolved", headers=h)[1]["causes"]["c1"]["statusBy"] == "shared_token"
    finally:
        s.close()


def test_a_regression_shows_on_the_list_and_is_written_once(srv):
    srv("POST", "/api/triage/causes/c1/status", {"status": "resolved"}, srv.member)
    srv.read["groups"] = [group(arrivals=[{"mid": "m-9", "seq": (T0 + 60_000) * 1000 + 1, "ms": T0 + 60_000,
                                           "version": "1.4.5"}])]
    srv.now = T0 + 120_000
    for _ in range(2):
        t = srv("GET", "/api/triage", headers=srv.member)[1]["causes"]["c1"]
        assert (t["status"], t["regressed"], t["regressedVersion"], t["regressedCount"]) == ("open", True, "1.4.5", 1)
    kinds = [i["kind"] for i in srv("GET", "/api/triage/causes/c1", headers=srv.member)[1]["thread"]["items"]]
    assert kinds == ["regressed", "resolved"]
