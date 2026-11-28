"""The triage JSON API (QV-813, stage 3 of QV-593): the hosted app's lib/app/triage-actions.ts and triage-server.ts
in Python, on the server's own store (triage_store.py), with the same checks and the same error texts, for the
shared Issues views to read (stage 4).

Routes (``ROUTES``), all under ``/api/triage``, JSON in and out, with the hosted app's field names:

- ``GET    /api/triage``                    ?status=open|mine|unassigned|resolved|ignored|all (default open): the
                                            triage of every cause Stuck shows now (``causes``, by cause ID), the IDs
                                            in the filter (``listed``), how many each filter holds, and who is who
- ``GET    /api/triage/causes/{id}``        one cause's row, triage and thread (newest first)
- ``POST   /api/triage/causes/{id}/status`` {status: open|resolved|ignored, mode?: now|next_version, forS?: 3600|
                                            86400|604800, more?: 10|100}: an Undo ``token``
- ``POST   /api/triage/causes/{id}/assign`` {assignee: a user ID or null}: an Undo ``token``
- ``POST   /api/triage/causes/{id}/notes``  {body, messageId?}: the note's ``id``
- ``PATCH  /api/triage/notes/{id}``         {body}: only its author
- ``DELETE /api/triage/notes/{id}``         its author, or an admin
- ``POST   /api/triage/undo``               {token}: the change put back, by the person who made it, within a minute

A cause is named by its ID only. Its key, label and queue are read here, from the causes Stuck groups now
(causes.read_unfinished) or from its triage row when it has no unfinished messages now, never from the request.

**Who may do what** (as the hosted app, where anyone in the workspace triages, since on-call engineers are often
members and every change is in the thread with who made it): with accounts on, an admin or a member reads and acts,
and only an admin deletes someone else's note; a role that may only read (none yet in this version) is refused
every write with 403. With accounts off, whoever the server lets in (the shared token, or anyone without one) reads
and acts as on the other write routes, and as the operator may delete any note; there are no people to assign to.

**Refusals** are ``{"error": sentence}``: 404 when the cause or note can't be found, 403 when it isn't this person's
to do, 400 for everything else (a note that is blank, too long or holds hidden characters, a choice not offered).

Assigning someone else emails them, through the operator's mail server when there is one (``app.mailer``), after
the answer and never failing the assign.
"""
from __future__ import annotations

import logging
import re
import threading
from typing import Any, Callable, Optional

from . import alert_messages, triage
from .alerts_api import ApiProblem, _by, check_text
from .triage_store import GONE, Fail, TriageTables, people_in

log = logging.getLogger("trailbeam.server.triage")

NOT_ALLOWED = "You can read triage here but not change it."
PICK_SOMEONE = "Pick someone in this workspace."
NOT_A_MEMBER = "That person isn't in this workspace."
MESSAGE_GONE = "That message isn't in this cause any more. Reload the page."

#: (method, path template, handler, who may: "read", "act")
ROUTES: tuple[tuple[str, str, str, str], ...] = (
    ("GET", "/api/triage", "list", "read"),
    ("GET", "/api/triage/causes/{id}", "cause", "read"),
    ("POST", "/api/triage/causes/{id}/status", "set_status", "act"),
    ("POST", "/api/triage/causes/{id}/assign", "assign", "act"),
    ("POST", "/api/triage/causes/{id}/notes", "add_note", "act"),
    ("PATCH", "/api/triage/notes/{id}", "edit_note", "act"),
    ("DELETE", "/api/triage/notes/{id}", "delete_note", "act"),
    ("POST", "/api/triage/undo", "undo", "act"),
)
_ID = "([A-Za-z0-9][A-Za-z0-9_-]{0,63})"
_RX = tuple((m, re.compile("^" + re.escape(t).replace(re.escape("{id}"), _ID) + "$"), h, w) for m, t, h, w in ROUTES)


def route(method: str, path: str) -> Optional[tuple[str, Optional[str], str]]:
    """The triage route of a request: (handler, the ``{id}`` or None, "read" or "act"), or None."""
    for m, rx, h, w in _RX:
        if m == method:
            hit = rx.match(path)
            if hit:
                return h, (hit.group(1) if rx.groups else None), w
    return None


def assignment_email(by: str, cause: dict, count: Optional[int], href: str) -> dict:
    """The one email triage sends (the hosted app's triage-email.ts): someone assigned you a cause. Note text is
    never in it. {subject, text, html}, as mail.py's."""
    name = alert_messages.cause_name(cause)
    n = ("No unfinished messages have it now" if count is None
         else f"{count:,} {'message' if count == 1 else 'messages'} not finished")
    queue = cause.get("queue") or ""
    footer = f"You get this because {by} assigned you a cause in Trailbeam."
    text = "\n".join([f"{by} assigned you a cause: {name}.", f"{n}{', on ' + queue if queue else ''}.", href, "", footer])

    def esc(t: str) -> str:
        return t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")
    html = ('<div style="font-family:system-ui,sans-serif;font-size:14px;line-height:1.5">'
            f"<p>{esc(by)} assigned you a cause: <strong>{esc(name)}</strong>.</p>"
            f"<p>{esc(n)}{', on <code>' + esc(queue) + '</code>' if queue else ''}.</p>"
            f'<p><a href="{esc(href)}">Open the cause in Trailbeam</a></p>'
            f'<p style="color:#666">{esc(footer)}</p></div>')
    return {"subject": f"[Trailbeam] {by} assigned you a cause: {name}", "text": text, "html": html}


class TriageApi:
    """The handlers over one store, for one workspace.

    ``causes``: the causes Stuck groups now, ``{"groups": [...], "causeOf": {message ID: cause ID}}``, each group
    with its ``arrivals`` and ``versions`` (causes.in_range, not causes.public). ``people``: ``(members, users)``,
    the user IDs (strings) who may be assigned now and every user's {id, name, email} by ID. ``can_act`` and
    ``is_moderator``: whether a request's Who may change triage, and delete anyone's note. ``mailer``: sends the
    assignment email (to, mail), or None. ``spawn``: runs it after the answer (a thread; tests run it inline)."""

    def __init__(self, store: TriageTables, causes: Callable[[], dict],
                 people: Callable[[], tuple[set, dict]] = lambda: (set(), {}),
                 can_act: Callable[[Any], bool] = lambda who: True,
                 is_moderator: Callable[[Any], bool] = lambda who: True,
                 now: Callable[[], int] = lambda: 0, mailer: Optional[Callable[[str, dict], None]] = None,
                 base: str = "http://localhost", spawn: Optional[Callable[[Callable[[], None]], None]] = None):
        self.store, self.causes, self.people = store, causes, people
        self.can_act, self.is_moderator, self.now = can_act, is_moderator, now
        self.mailer, self.base = mailer, base
        self.spawn = spawn or (lambda fn: threading.Thread(target=fn, name="triage-email", daemon=True).start())

    def call(self, method: str, path: str, body: Optional[dict], who, base: Optional[str] = None) -> tuple[int, dict]:
        """(status, JSON body) for a triage route. For a GET, ``body`` is the query. Raises ApiProblem."""
        r = route(method, path)
        if r is None:
            raise ApiProblem(404, f"no such endpoint: {method} {path}")
        handler, rid, needs = r
        if method != "GET":
            check_text(body)
            if body is not None and not isinstance(body, dict):
                raise ApiProblem(400, "send a JSON object")
        if needs == "act" and not self.can_act(who):
            raise ApiProblem(403, NOT_ALLOWED)
        try:
            return getattr(self, handler)(rid, body or {}, who, base or self.base)
        except Fail as e:
            raise ApiProblem(e.status, e.error) from None

    # ---- who is who -------------------------------------------------------------------------------------------

    def _people(self, who, rows: list, items: Optional[list] = None) -> tuple[dict, list, set]:
        """{me, names, members} as @trailbeam/ui's People, the members as [{id, name}], and their IDs."""
        members, users = self.people()
        names = {i: (users[i].get("name") or users[i].get("email") or "Someone") for i in members if i in users}
        for i in people_in(rows, items):
            if i not in names and i in users:
                names[i] = users[i].get("name") or "Someone"
        listed = sorted(({"id": i, "name": names.get(i, "Someone")} for i in members), key=lambda m: (m["name"], m["id"]))
        return {"me": _by(who), "names": names, "members": [m["id"] for m in listed]}, listed, members

    # ---- the cause a request names ----------------------------------------------------------------------------

    def _cause(self, cause_id: str, read: Optional[dict] = None) -> tuple[dict, Optional[dict], dict]:
        """The cause with this ID: (ref {key, id, label, queue}, its group now or None, the read). From the causes
        Stuck shows now, or, when it has no unfinished messages, as its triage row kept it. Fail(gone) otherwise."""
        u = read if read is not None else self.causes()
        g = next((x for x in u["groups"] if x.get("id") == cause_id), None)
        if g is not None:
            return {"key": g["key"], "id": g["id"], "label": g.get("label") or "", "queue": g.get("queue") or ""}, g, u
        row = self.store.row_by_id(cause_id)
        if row is None:
            raise Fail(GONE, gone=True)
        return {"key": row["causeKey"], "id": row["causeId"], "label": row["label"], "queue": row["queue"]}, None, u

    # ---- reads ------------------------------------------------------------------------------------------------

    def list(self, rid, q: dict, who, base) -> tuple[int, dict]:
        f = triage.filter_of(q.get("status") if isinstance(q.get("status"), str) else None)
        u = self.causes()
        by_id, rows = self.store.triage_of_groups(u["groups"], self.now())
        people, listed, members = self._people(who, rows)
        me = people["me"]
        counts = {k: sum(1 for t in by_id.values() if triage.in_filter(t, k, me, members)) for k in triage.FILTERS}
        return 200, {"filter": f, "filters": list(triage.FILTERS),
                     "causes": {i: triage.public(t) for i, t in by_id.items()},
                     "listed": [g["id"] for g in u["groups"] if triage.in_filter(by_id[g["id"]], f, me, members)],
                     "counts": counts, "people": people, "assignable": listed, "capped": bool(u.get("capped"))}

    def cause(self, rid, q: dict, who, base) -> tuple[int, dict]:
        ref, g, _ = self._cause(rid)
        row = triage.row_for(self.store.rows(), g["key"]) if g is not None else self.store.row_by_id(rid)
        t = triage.triage_of(row, g, self.now())
        if row is not None and self.store.settle(row, t, g):
            row = triage.row_for(self.store.rows(), ref["key"]) if g is not None else self.store.row_by_id(rid)
        th = self.store.thread(row["causeKey"]) if row is not None else {"items": [], "total": 0}
        people, listed, _ = self._people(who, [row], th["items"])
        return 200, {"id": ref["id"], "label": ref["label"], "queue": ref["queue"], "current": g is not None,
                     "versions": [v["version"] for v in (g or {}).get("versions", []) if v.get("version")],
                     "triage": triage.public(t), "thread": th, "people": people, "assignable": listed,
                     "undoMs": triage.UNDO_MS}

    # ---- changes ----------------------------------------------------------------------------------------------

    def set_status(self, rid, body: dict, who, base) -> tuple[int, dict]:
        ref, g, _ = self._cause(rid)
        versions = [v["version"] for v in (g or {}).get("versions", []) if v.get("version")]
        form = {"status": body.get("status"), "mode": body.get("mode"), "forS": body.get("forS"), "more": body.get("more")}
        r = self.store.set_status(ref, form, versions, _by(who), self.now())
        return 200, {"token": r["token"]}

    def assign(self, rid, body: dict, who, base) -> tuple[int, dict]:
        if "assignee" not in body:
            raise Fail(PICK_SOMEONE)
        a = body["assignee"]
        if isinstance(a, int) and not isinstance(a, bool):
            a = str(a)
        if a is not None and (not isinstance(a, str) or not a):
            raise Fail(PICK_SOMEONE)
        ref, g, _ = self._cause(rid)
        members, users = self.people()
        if a is not None and a not in members:
            # a former member's name only if this workspace's triage names them (QV-556): anyone else, even a real
            # user of this server, gets the same sentence, so an ID can't be turned into a name
            u = users.get(a)
            name = u.get("name") if u and self.store.names_user(a) else None
            raise Fail(f"{name} isn't in this workspace any more." if name else NOT_A_MEMBER)
        me = _by(who)
        r = self.store.assign(ref, a, me, members, self.now())
        to = users.get(a) if a and a != me and r["token"] else None
        if to and to.get("email") and self.mailer is not None:
            mine = users.get(me) or {}
            by = mine.get("name") or mine.get("email") or getattr(who, "email", None) or "Someone"
            mail = assignment_email(by, {**ref, "inferred": bool((g or {}).get("inferred"))},
                                    g.get("count") if g is not None else None, alert_messages.cause_url(base, ref["id"]))
            mailer, addr = self.mailer, to["email"]

            def go():
                try:
                    mailer(addr, mail)
                except Exception as e:  # noqa: BLE001 — the assignment stands whether or not the email goes
                    log.warning("triage: the assignment email was not sent: %s", e)
            self.spawn(go)
        return 200, {"token": r["token"]}

    def add_note(self, rid, body: dict, who, base) -> tuple[int, dict]:
        text = body.get("body")
        if not isinstance(text, str):
            raise Fail("Write the note first.")
        ref, g, u = self._cause(rid)
        mid = body.get("messageId")
        if mid is not None and (not isinstance(mid, str) or u.get("causeOf", {}).get(mid) != ref["id"]):
            raise Fail(MESSAGE_GONE)
        note = self.store.add_note(ref, text, mid, _by(who), self.now())
        return 201, {"id": note}

    def edit_note(self, rid, body: dict, who, base) -> tuple[int, dict]:
        text = body.get("body")
        if not isinstance(text, str):
            raise Fail("Write the note first.")
        self.store.edit_note(rid, text, _by(who), self.now())
        return 200, {"ok": True}

    def delete_note(self, rid, body: dict, who, base) -> tuple[int, dict]:
        self.store.delete_note(rid, _by(who), self.is_moderator(who), self.now())
        return 200, {"ok": True}

    def undo(self, rid, body: dict, who, base) -> tuple[int, dict]:
        token = body.get("token")
        if not isinstance(token, str) or not token:
            raise Fail("There is nothing to undo.")
        self.store.undo(token, _by(who), self.now())
        return 200, {"ok": True}


# ── in the server ────────────────────────────────────────────────────────────────────────────────────────────────

def for_app(app) -> Optional[TriageApi]:
    """The API for server.App, on the store's triage tables, or None (the routes are 404) on a store without them
    (a test double)."""
    from . import causes as causes_mod, triage_store

    tables = triage_store.tables_for(app.db)
    if tables is None:
        return None

    def causes() -> dict:
        read = causes_mod.read_unfinished(app.db, app.now(), app.lambda_timeout_s, app.max_receive_counts,
                                          app.stuck_after_s)
        assign: dict = {}
        groups = causes_mod.in_range(read["classified"], read["first_seen"], None, None, assign)
        return {"groups": groups, "causeOf": assign, "capped": read["capped"]}

    def accounts_on() -> bool:
        return app.access.mode() == "accounts"

    def people() -> tuple[set, dict]:
        acc = getattr(app, "accounts", None)
        if acc is None or not accounts_on():
            return set(), {}
        users = {str(u["id"]): u for u in acc.users()}
        return {i for i, u in users.items() if u.get("disabled_at_ms") is None}, users

    def can_act(who) -> bool:
        return not accounts_on() or getattr(who, "role", None) in ("admin", "member")

    def is_moderator(who) -> bool:
        return not accounts_on() or getattr(who, "role", None) == "admin"

    mailer = getattr(app, "mailer", None)
    return TriageApi(tables, causes, people, can_act, is_moderator, now=lambda: app.now() // 1_000_000,
                     mailer=mailer, base=app.public_url or "http://localhost")
