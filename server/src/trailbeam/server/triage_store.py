"""The triage store (QV-813, stage 3 of QV-593): SQLite schema 34, Postgres schema 28. The hosted app's
lib/app/triage.ts (QV-393 design section 8) on the server's own store, with the same rules and the same error texts.

- ``cause_triage``: one row per cause anyone has triaged, keyed by the cause's key (causes.py): its status (open,
  resolved, ignored), how it was resolved or ignored, its regression, its assignee, and how many notes it has.
- ``cause_events``: the cause's thread: notes, and one line per status or assignee change, which also holds what
  Undo puts back (``data.prev``, ``data.after``; never answered, see ``thread``).

A cause is worked out at read time and never stored, so its triage is kept apart from it and joined when a page is
read (``triage_of_groups``). The rules are triage.py's, the same as @trailbeam/ui's triage.ts.

**Keys change in one case.** While more than causes.MAX_FINGERPRINTS error texts of one (queue, consumer,
exception class) are unfinished they merge into one cause, ``...|exc:<class>:*``, and when messages finish it splits
back. Which row a cause shows is triage.row_for; which row a write changes is ``_own_row``:

- a cause with a row under its own key shows that row, except that a split cause whose class's merged row was
  changed later shows the merged row (resolving the merged cause resolved every text in it);
- a split cause with no row of its own shows its class's merged row, and the first write for it (an action, a note,
  a regression, the end of an ignore) gives it its own row, copied from the merged one, so split causes start with
  the merged cause's triage and then each keeps its own: reopening one doesn't reopen the others (QV-555);
- a merged cause with no row of its own shows the most recently changed row of its texts, and writes change that row.

**Two writers at once.** Every change is conditional on the row's ``updated_at`` as it was read, so a change made
by someone else in between is read again (up to three times) instead of overwritten. What a read finds (the end of
an ignore, a regression, a count that grew) is written once, by whichever read comes first (``settle``).

**Undo.** It works for the person who made the change, within triage.UNDO_MS, and only while nobody has changed the
row since. It writes the old row back and deletes the change's line, so the thread doesn't fill with "resolved,
reopened". A row the change itself made is deleted, but only while it has no notes: ``add_note`` raises
``note_count`` before it writes the note, so an Undo racing a note keeps the row (QV-558).

**NUL.** Postgres text refuses NUL (0x00), and a cause's key and label can hold one (its first error text). As in
alerts_store.py, every string that goes in has NUL stored as U+FFFF and every string that comes out has it turned
back. A note can't hold one at all: triage.note_problem refuses control characters (QV-557).

Times are milliseconds on the server's clock. ``ws`` is the workspace (self-hosted Trailbeam has one, ``local``);
it is kept so the rows read the same as the hosted app's. Nothing here holds spans: retention never touches them.
"""
from __future__ import annotations

import json
import uuid
from typing import Any, Callable, Optional

from . import triage
from .alerts_store import AlertTables

TABLES = ("cause_triage", "cause_events")

SQLITE_CREATE = """
CREATE TABLE IF NOT EXISTS cause_triage (
    ws TEXT NOT NULL,
    cause_key TEXT NOT NULL,             -- v1|queue|consumer|signature (causes.py)
    cause_id TEXT NOT NULL,              -- the cause's ID as last seen under its own key
    label TEXT NOT NULL,
    queue TEXT NOT NULL,
    status TEXT NOT NULL,                -- open | resolved | ignored
    resolve_mode TEXT,                   -- now | next_version
    resolve_versions TEXT,               -- JSON [version, ...]: "resolved in a new version" excuses these
    since_seq INTEGER,                   -- the resolve's or ignore's arrival watermark (store.next_seq units)
    ignore_until INTEGER,
    ignore_more INTEGER,
    ignore_seen INTEGER,
    regressed_at INTEGER,
    regressed_version TEXT,
    regressed_count INTEGER,
    assignee TEXT,                       -- a user ID
    assigned_by TEXT,
    assigned_at INTEGER,
    status_by TEXT,
    status_at INTEGER,
    note_count INTEGER NOT NULL DEFAULT 0,
    held_rule INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (ws, cause_key)
);
CREATE INDEX IF NOT EXISTS cause_triage_status ON cause_triage (ws, status);
CREATE INDEX IF NOT EXISTS cause_triage_id ON cause_triage (ws, cause_id);
CREATE TABLE IF NOT EXISTS cause_events (
    id TEXT PRIMARY KEY,
    ws TEXT NOT NULL,
    cause_key TEXT NOT NULL,
    kind TEXT NOT NULL,                  -- note | assigned | unassigned | resolved | reopened | ignored | ...
    actor TEXT,                          -- a user ID, or how the request was let in; NULL: Trailbeam
    body TEXT,                           -- a note's text; NULL once deleted
    message_id TEXT,
    data TEXT,                           -- JSON
    created_at INTEGER NOT NULL,
    edited_at INTEGER,
    deleted_at INTEGER,
    deleted_by TEXT
);
CREATE INDEX IF NOT EXISTS cause_events_cause ON cause_events (ws, cause_key, created_at);
"""

PG_CREATE = SQLITE_CREATE.replace(" INTEGER", " BIGINT")

GONE = "That cause can't be found any more. Reload the page."
CHANGED = "Someone changed this cause since, so Undo can't put it back. Reload the page."
AT_ONCE = "Someone else changed this cause at the same moment. Try again."
NOTE_GONE = "That note has been deleted. Reload the page."
NOTHING_TO_UNDO = "There is nothing to undo."


def full_text() -> str:
    return f"This workspace has triaged {triage.MAX_TRIAGE_ROWS:,} causes, the most it can keep."


# the row's fields (triage.py's names) and their columns, in the order a change writes them
_COLS = (("causeId", "cause_id"), ("label", "label"), ("queue", "queue"), ("status", "status"),
         ("resolveMode", "resolve_mode"), ("resolveVersions", "resolve_versions"), ("sinceSeq", "since_seq"),
         ("ignoreUntil", "ignore_until"), ("ignoreMore", "ignore_more"), ("ignoreSeen", "ignore_seen"),
         ("regressedAt", "regressed_at"), ("regressedVersion", "regressed_version"),
         ("regressedCount", "regressed_count"), ("assignee", "assignee"), ("assignedBy", "assigned_by"),
         ("assignedAt", "assigned_at"), ("statusBy", "status_by"), ("statusAt", "status_at"),
         ("heldRule", "held_rule"), ("updatedAt", "updated_at"))
_SET = ", ".join(f"{c} = ?" for _, c in _COLS)
_BIG = {"since_seq", "ignore_until", "ignore_more", "ignore_seen", "regressed_at", "regressed_count", "assigned_at",
        "status_at", "held_rule", "updated_at", "created_at"}
#: how many of a cause's notes aren't deleted; its two placeholders are the workspace and the cause key
_LIVE_NOTES = ("(SELECT COUNT(*) FROM cause_events WHERE ws = ? AND cause_key = ? AND kind = 'note' "
               "AND deleted_at IS NULL)")
LABEL_MAX = 300


class Fail(Exception):
    """A refusal, with the sentence the person sees, and its HTTP status: ``gone``, the cause or note isn't there
    (404); ``forbidden``, it isn't this person's to do (403); else 400."""

    def __init__(self, error: str, gone: bool = False, forbidden: bool = False):
        super().__init__(error)
        self.error = error
        self.status = 404 if gone else 403 if forbidden else 400


def _num(v):
    return None if v is None else int(v)


def _row(r: dict) -> dict:
    """A stored row with triage.py's names."""
    out = {f: r[c] for f, c in _COLS}
    for f, c in _COLS:
        if c in _BIG:
            out[f] = _num(out[f])
    out["resolveVersions"] = json.loads(r["resolve_versions"]) if r["resolve_versions"] else []
    out["causeKey"] = r["cause_key"]
    out["noteCount"] = int(r["note_count"] or 0)
    out["heldRule"] = int(r["held_rule"] or 0)
    out["createdAt"] = int(r["created_at"])
    return out


def _vals(r: dict) -> tuple:
    v = []
    for f, c in _COLS:
        x = r.get(f)
        if c == "label":
            x = str(x or "")[:LABEL_MAX]
        elif c == "resolve_versions":
            x = json.dumps(list(x), separators=(",", ":")) if x else None
        v.append(x)
    return tuple(v)


def _dumps(d: Optional[dict]) -> Optional[str]:
    # as JSON.stringify writes it, so the assignee check in former_name reads the same on both engines
    return None if d is None else json.dumps(d, separators=(",", ":"))


def _blank(r: dict) -> bool:
    """The row has the status and assignee of a cause with no triage: it can go."""
    return r["status"] == "open" and not r.get("assignee") and r.get("noteCount", 0) == 0 and r.get("regressedAt") is None


class TriageTables:
    """The triage store on a SqliteStore (db.Database) or a PostgresStore: reads on a read connection, each write
    one short transaction on the writer, as alerts_store.AlertTables (whose connections and NUL handling it uses).
    Thread-safe. ``ids``: how event IDs are made (tests pin them)."""

    def __init__(self, store, ws: str = "local", ids: Callable[[], str] = lambda: str(uuid.uuid4())):
        self._t = AlertTables(store)
        self.ws, self.ids = ws, ids

    # ---- reads and writes ---------------------------------------------------------------------------------------

    def _read(self, q: str, args: tuple = ()) -> list[dict]:
        return self._t._read(q, args)

    def _run(self, q: str, args: tuple = ()) -> int:
        return self._t._run(q, args)

    # ---- rows ---------------------------------------------------------------------------------------------------

    def rows(self) -> list[dict]:
        """Every triage row (at most triage.MAX_TRIAGE_ROWS)."""
        return [_row(r) for r in self._read("SELECT * FROM cause_triage WHERE ws = ?", (self.ws,))]

    def row_by_key(self, key: str) -> Optional[dict]:
        rs = self._read("SELECT * FROM cause_triage WHERE ws = ? AND cause_key = ?", (self.ws, key))
        return _row(rs[0]) if rs else None

    def row_by_id(self, cause_id: str) -> Optional[dict]:
        """The row last seen with this cause ID, for a cause that has no unfinished messages now."""
        rs = self._read("SELECT * FROM cause_triage WHERE ws = ? AND cause_id = ? ORDER BY updated_at DESC, cause_key "
                        "LIMIT 1", (self.ws, cause_id))
        return _row(rs[0]) if rs else None

    def _write_row(self, row: dict, key: str, was: int) -> int:
        return self._run(f"UPDATE cause_triage SET {_SET} WHERE ws = ? AND cause_key = ? AND updated_at = ?",
                         _vals(row) + (self.ws, key, was))

    def _event(self, key: str, kind: str, actor: Optional[str], data: Optional[dict], at: int,
               body: Optional[str] = None, message_id: Optional[str] = None) -> str:
        eid = self.ids()
        self._run("INSERT INTO cause_events (id, ws, cause_key, kind, actor, body, message_id, data, created_at) "
                  "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", (eid, self.ws, key, kind, actor, body, message_id, _dumps(data), at))
        return eid

    def _full(self) -> bool:
        n = self._read("SELECT COUNT(*) AS n FROM cause_triage WHERE ws = ?", (self.ws,))[0]["n"]
        return int(n) >= triage.MAX_TRIAGE_ROWS

    def _insert(self, key: str, cols: dict) -> dict:
        """Inserts a new row, unless the workspace has MAX_TRIAGE_ROWS rows already or the cause has one. The limit
        is checked in the statement that writes, so causes triaged at once can't pass it between a count and an
        insert. note_count starts at the cause's live notes: a cause can have notes from before its row was removed.
        The row now there; Fail when the store is full."""
        names = list(cols)
        # Postgres types a bare parameter in a SELECT list as text: the number columns say what they are
        ph = ", ".join("CAST(? AS BIGINT)" if c in _BIG else "?" for c in names)
        self._run(f"INSERT INTO cause_triage (ws, cause_key, note_count, {', '.join(names)}) "
                  f"SELECT ?, ?, {_LIVE_NOTES}, {ph} WHERE (SELECT COUNT(*) FROM cause_triage WHERE ws = ?) < ? "
                  "ON CONFLICT (ws, cause_key) DO NOTHING",
                  (self.ws, key, self.ws, key, *cols.values(), self.ws, triage.MAX_TRIAGE_ROWS))
        r = self.row_by_key(key)
        if r is not None:
            return r
        raise Fail(full_text()) if self._full() else Fail(GONE, gone=True)

    def _own_row(self, shown: dict, cause: dict, at: int) -> dict:
        """The row a write for ``cause`` changes, given the row it shows: that row, unless the cause is a split cause
        showing its class's merged row. Then the cause gets its own row with the merged row's status and assignee,
        keeping its updated_at (so the conditional writes after it still hold, and row_for shows the copy)."""
        if shown["causeKey"] == cause["key"] or triage.is_merged(cause["key"]):
            return shown
        copy = {**shown, "causeKey": cause["key"], "causeId": cause["id"], "label": cause["label"],
                "queue": cause["queue"]}
        had = self.row_by_key(cause["key"])
        if had is None:
            return self._insert(cause["key"], {"created_at": at, **dict(zip((c for _, c in _COLS), _vals(copy)))})
        self._write_row(copy, cause["key"], had["updatedAt"])
        r = self.row_by_key(cause["key"])
        if r is None:
            raise Fail(GONE, gone=True)
        return r

    def _ensure_row(self, cause: dict, at: int) -> dict:
        """The row a write for the cause changes (_own_row), made when it has none (open, nobody assigned)."""
        shown = triage.row_for(self.rows(), cause["key"])
        if shown is not None:
            return self._own_row(shown, cause, at)
        return self._insert(cause["key"], {"cause_id": cause["id"], "label": str(cause["label"])[:LABEL_MAX],
                                           "queue": cause["queue"], "status": "open", "created_at": at, "updated_at": at})

    # ---- what a read found --------------------------------------------------------------------------------------

    def triage_of_groups(self, groups: list, now_ms: int) -> tuple[dict, list]:
        """The triage of each cause on a page, by cause ID, written up to date (``settle``), and the rows read."""
        rows = self.rows()
        out = {}
        for g in groups:
            row = triage.row_for(rows, g["key"])
            t = triage.triage_of(row, g, now_ms)
            out[g["id"]] = t
            if row is not None:
                self.settle(row, t, g)
        return out, rows

    def settle(self, shown: dict, t: dict, g: Optional[dict]) -> bool:
        """Writes what a read found, each once, whoever reads first: the end of an ignore (its time is up or its
        count reached), a regression, and the counts that grow until the next status change (ignore_seen,
        regressed_count). Every write is conditional on the row still being as the read saw it, so a change made in
        between wins. ``shown`` is what row_for gave the cause ``g``: a transition for a split cause showing the
        merged row is written to the cause's own row; the counts only to a cause's own row, as they are counted on
        its own messages. Whether it wrote a transition."""
        moved = False
        same = "ws = ? AND cause_key = ? AND updated_at = ?"
        own = g is None or shown["causeKey"] == g["key"]
        row = shown
        if not own and (t["ended"] or t["regression"]):
            at = t["ended"]["at"] if t["ended"] else t["regression"]["at"]
            try:
                r = self._own_row(shown, g, at)
            except Fail:
                return False
            # copied as the read saw it, or someone changed it in between and the next read works it out again
            if r["updatedAt"] != shown["updatedAt"] or r["status"] != shown["status"]:
                return False
            row = r
        if t["ended"]:
            e = t["ended"]
            n = self._run("UPDATE cause_triage SET status = 'open', ignore_until = NULL, ignore_more = NULL, "
                          "ignore_seen = NULL, since_seq = NULL, held_rule = 0, status_by = NULL, status_at = ?, "
                          f"updated_at = ? WHERE {same} AND status = 'ignored'",
                          (e["at"], max(row["updatedAt"] + 1, e["at"]), self.ws, row["causeKey"], row["updatedAt"]))
            if n > 0:
                moved = True
                data = ({"why": "time", "until": e["at"], "by": row.get("statusBy")} if e["why"] == "time"
                        else {"why": "count", "more": e["more"], "by": row.get("statusBy")})
                self._event(row["causeKey"], "ignore_ended", None, data, e["at"])
        elif t["regression"]:
            # the resolve's who and when stay, for "after Ana resolved it"; since_seq stays too, so the count grows
            r = t["regression"]
            n = self._run("UPDATE cause_triage SET status = 'open', regressed_at = ?, regressed_version = ?, "
                          f"regressed_count = ?, updated_at = ? WHERE {same} AND status = 'resolved' "
                          "AND regressed_at IS NULL",
                          (r["at"], r["version"], r["count"], max(row["updatedAt"] + 1, r["at"]), self.ws,
                           row["causeKey"], row["updatedAt"]))
            if n > 0:
                moved = True
                self._event(row["causeKey"], "regressed", None, {"count": r["count"], "version": r["version"],
                                                                 "by": row.get("statusBy"), "mode": row.get("resolveMode")}, r["at"])
        elif not own:
            pass  # counted on this cause's messages: not written to a row it shares
        elif row["status"] == "ignored" and t["seen"] is not None and t["seen"] > (row.get("ignoreSeen") or 0):
            # a count, not a change of state: updated_at stays, so an Undo of the ignore still works
            self._run(f"UPDATE cause_triage SET ignore_seen = ? WHERE {same} AND status = 'ignored' "
                      "AND (ignore_seen IS NULL OR ignore_seen < ?)",
                      (t["seen"], self.ws, row["causeKey"], row["updatedAt"], t["seen"]))
        elif t["regressed"] and t["regressedCount"] is not None and t["regressedCount"] > (row.get("regressedCount") or 0):
            self._run(f"UPDATE cause_triage SET regressed_count = ? WHERE {same} AND regressed_at IS NOT NULL "
                      "AND (regressed_count IS NULL OR regressed_count < ?)",
                      (t["regressedCount"], self.ws, row["causeKey"], row["updatedAt"], t["regressedCount"]))
        if g is not None and row["causeKey"] == g["key"] and (
                row["causeId"] != g["id"] or row["label"] != str(g["label"])[:LABEL_MAX] or row["queue"] != g["queue"]):
            self._run("UPDATE cause_triage SET cause_id = ?, label = ?, queue = ? WHERE ws = ? AND cause_key = ?",
                      (g["id"], str(g["label"])[:LABEL_MAX], g["queue"], self.ws, row["causeKey"]))
        return moved

    # ---- what the alert check reads (QV-837) --------------------------------------------------------------------

    def rules_triage(self, keys: list, groups: list, at: int,
                     names: Optional[Callable[[list], dict]] = None) -> dict:
        """The triage of each "Alert me" rule's cause now, by the rule's cause key, as the hosted app's rulesTriage
        (lib/alerts/run.ts) works it out for alerts_run.Deps.triage: the cause's row (row_for) worked out against
        the messages the check read (triage_of), with what it found written once (``settle``), as a page read does.

        ``groups``: the causes the check read, each with its ``arrivals``. A rule's cause is the group with its key,
        or else the one its messages are in now (merged or split), the one with the most messages. ``names``: user
        IDs -> {ID: name}, for who resolved it, who has it and who ignored it ("someone" for an ID it doesn't name).
        {cause key: {"triage", "info", "ignoredHow"}}; a rule whose cause has no row is left out (open, nobody's).
        A workspace that has never triaged anything costs one read."""
        out: dict = {}
        if not keys:
            return out
        rows = self.rows()
        if not rows:
            return out
        pending = []
        for key in dict.fromkeys(keys):
            gs = [g for g in groups if triage.same_cause(key, g["key"])]
            main = next((g for g in gs if g["key"] == key), None)
            if main is None and gs:
                main = sorted(gs, key=lambda g: (-int(g.get("count") or 0), triage._js_key(g["key"])))[0]
            row = triage.row_for(rows, main["key"] if main else key)
            if row is None:
                continue
            t = triage.triage_of(row, {"id": main["id"], "arrivals": main.get("arrivals") or []} if main else None, at)
            ref = ({"key": main["key"], "id": main["id"], "label": main.get("label") or "",
                    "queue": main.get("queue") or ""} if main else None)
            self.settle(row, t, ref)
            pending.append((key, row, t))
        ignores = {row["causeKey"]: self._latest_ignore(row["causeKey"]) for _, row, _ in pending}
        ids = [x for _, row, _ in pending for x in (row.get("assignee"), row.get("statusBy")) if x]
        ids += [e["actor"] for e in ignores.values() if e and e["actor"]]
        ids = list(dict.fromkeys(ids))
        known: dict = {}
        if ids and names is not None:
            try:
                known = names(ids) or {}
            except Exception:  # noqa: BLE001 - as the hosted app: a name that can't be read is "someone"
                known = {}

        def name(i):
            return (known.get(i) or "someone") if i else None

        for key, row, t in pending:
            e = ignores[row["causeKey"]]
            how = None
            if e is not None:
                # how it was ignored, for "Back from ignored": the latest ignore in its thread
                d = json.loads(e["data"]) if e["data"] else {}
                by = name(e["actor"]) if e["actor"] else "Trailbeam"
                more, for_s = d.get("more"), d.get("forS")
                how = f"ignored by {by} " + (
                    f"until {more} more messages" if _is_number(more) else
                    f"for {ignore_text(for_s)}" if _is_number(for_s) else "until someone took it off")
            out[key] = {"triage": t, "ignoredHow": how,
                        "info": {"status": t["status"], "regressed": bool(t["regressed"]) and t["status"] == "open",
                                 "assignee": name(t["assignee"]), "notes": t["notes"],
                                 "resolvedBy": name(row.get("statusBy"))}}
        return out

    def _latest_ignore(self, cause_key: str) -> Optional[dict]:
        es = self._read("SELECT actor, data FROM cause_events WHERE ws = ? AND cause_key = ? AND kind = 'ignored' "
                        "ORDER BY created_at DESC, id DESC LIMIT 1", (self.ws, cause_key))
        return es[0] if es else None

    # ---- changes ------------------------------------------------------------------------------------------------

    def _change(self, cause: dict, by: str, at: int, step: Callable[[dict, int], Optional[tuple]]) -> dict:
        """One status or assignee change: reads the row (making it if needed), lets ``step`` work out the new row,
        its event's kind and data (or None: nothing changes), and writes both. {token, row}; token is the event's
        ID, for Undo, or None when nothing changed."""
        if not str(cause.get("key") or "").startswith("v1|") or not cause.get("id"):
            raise Fail(GONE, gone=True)
        for _ in range(3):
            before = self._ensure_row(cause, at)
            now = max(at, before["updatedAt"] + 1)
            n = step({**before, "causeId": cause["id"], "label": cause["label"], "queue": cause["queue"]}, now)
            if n is None:
                return {"token": None, "row": before}
            new, kind, data = n
            row = {**new, "updatedAt": now}
            if not self._write_row(row, before["causeKey"], before["updatedAt"]):
                continue
            # a row this change made has no "before": undo removes it
            prev = None if before["createdAt"] == at and before["updatedAt"] == at and _blank(before) else before
            token = self._event(before["causeKey"], kind, by, {**data, "prev": prev, "after": now}, at)
            return {"token": token, "row": row}
        raise Fail(AT_ONCE)

    def assign(self, cause: dict, assignee: Optional[str], by: str, members: set, at: int) -> dict:
        """Assigns the cause to a member (a user ID in ``members``), or to nobody (None)."""
        if assignee is not None and assignee not in members:
            raise Fail("That person isn't in this workspace any more.")

        def step(r, now):
            if r.get("assignee") == assignee:
                return None
            row = {**r, "assignee": assignee, "assignedBy": by if assignee else None,
                   "assignedAt": at if assignee else None}
            return (row, "assigned", {"assignee": assignee}) if assignee else (row, "unassigned", {"assignee": r.get("assignee")})
        return self._change(cause, by, at, step)

    def set_status(self, cause: dict, form: dict, versions: list, by: str, at: int) -> dict:
        """Resolves (now, or in the next version), ignores (for ``forS`` seconds, until ``more`` more messages, or
        until someone takes it off) or reopens. Resolving an ignored cause, or ignoring a resolved one, replaces the
        status; any status change clears a Regressed tag. ``versions``: the consumer versions the cause has been seen
        on now, which "resolved in a new version" excuses."""
        status, mode = form.get("status"), form.get("mode")
        if status not in triage.STATUSES:
            raise Fail("Pick resolve, ignore or reopen.")
        if status == "resolved" and mode is not None and mode not in ("now", "next_version"):
            raise Fail("Pick how to resolve it.")
        if status == "resolved" and mode == "next_version" and not versions:
            raise Fail("This cause's consumer doesn't report service.version, so Trailbeam can't tell versions apart.")
        for_s = form.get("forS")
        if status == "ignored" and for_s is not None and not _is_one_of(for_s, triage.IGNORE_FOR_S):
            raise Fail("Pick how long to ignore it.")
        more = form.get("more") if status == "ignored" else None
        if more is not None and (for_s is not None or not _is_one_of(more, triage.IGNORE_MORE)):
            raise Fail("Pick how long to ignore it.")
        for_s = int(for_s) if status == "ignored" and for_s is not None else None
        more = int(more) if more is not None else None

        def step(r, now):
            if status == "open" and r["status"] == "open" and not r.get("regressedAt"):
                return None
            m = ("next_version" if mode == "next_version" else "now") if status == "resolved" else None
            row = {**r, "status": status, "resolveMode": m, "resolveVersions": list(versions) if m == "next_version" else [],
                   "sinceSeq": None if status == "open" else at * 1000,
                   "ignoreUntil": at + for_s * 1000 if status == "ignored" and for_s is not None else None,
                   "ignoreMore": more, "ignoreSeen": 0 if more is not None else None,
                   "regressedAt": None, "regressedVersion": None, "regressedCount": None, "heldRule": 0,
                   "statusBy": by, "statusAt": at}
            if status == "resolved":
                return row, "resolved", {"mode": m, "versions": row["resolveVersions"]}
            if status == "ignored":
                data = {"forS": for_s, "until": row["ignoreUntil"]} if for_s is not None else {"more": more} if more is not None else {}
                return row, "ignored", data
            return row, ("unignored" if r["status"] == "ignored" else "reopened"), {}
        return self._change(cause, by, at, step)

    def undo(self, token: str, by: str, at: int) -> None:
        """Puts back the row as it was before the change with this token, and deletes the change's line."""
        es = self._read("SELECT * FROM cause_events WHERE ws = ? AND id = ?", (self.ws, token))
        e = es[0] if es else None
        if e is None or e["kind"] == "note" or e["actor"] != by or not e["data"]:
            raise Fail(NOTHING_TO_UNDO)
        if int(e["created_at"]) < at - triage.UNDO_MS:
            raise Fail("It's too late to undo that. Change it from the menu instead.")
        data = json.loads(e["data"])
        if "prev" not in data or "after" not in data:
            raise Fail(NOTHING_TO_UNDO)
        key = e["cause_key"]
        cur = self.row_by_key(key)
        if cur is None or cur["updatedAt"] != data["after"]:
            raise Fail(CHANGED)
        now = max(at, cur["updatedAt"] + 1)
        n = 0
        if data["prev"] is None and cur["noteCount"] == 0:
            # only while the row has no notes (QV-558): add_note raises note_count before it writes the note, so a
            # note posted since the read stops the delete, and a live note the count missed stops it too. Then the
            # row stays, emptied, below.
            n = self._run(f"DELETE FROM cause_triage WHERE ws = ? AND cause_key = ? AND updated_at = ? "
                          f"AND note_count = 0 AND {_LIVE_NOTES} = 0", (self.ws, key, cur["updatedAt"], self.ws, key))
        if not n:
            # the notes stay as they are now: undo is of the status or assignee only
            prev = data["prev"] or {**cur, "status": "open", "resolveMode": None, "resolveVersions": [], "sinceSeq": None,
                                    "ignoreUntil": None, "ignoreMore": None, "ignoreSeen": None, "regressedAt": None,
                                    "regressedVersion": None, "regressedCount": None, "assignee": None,
                                    "assignedBy": None, "assignedAt": None, "statusBy": None, "statusAt": None,
                                    "heldRule": 0}
            row = {**prev, "causeId": cur["causeId"], "label": cur["label"], "queue": cur["queue"], "updatedAt": now}
            n = self._write_row(row, key, cur["updatedAt"])
        if not n:
            raise Fail(CHANGED)
        self._run("DELETE FROM cause_events WHERE ws = ? AND id = ?", (self.ws, token))

    # ---- notes --------------------------------------------------------------------------------------------------

    def add_note(self, cause: dict, body: str, message_id: Optional[str], by: str, at: int) -> str:
        """Posts a note on the cause's thread; from a message page, with the message's ID. The note's ID."""
        if not str(cause.get("key") or "").startswith("v1|") or not cause.get("id"):
            raise Fail(GONE, gone=True)
        problem = triage.note_problem(body)
        if problem:
            raise Fail(problem)
        for _ in range(3):
            key = self._ensure_row(cause, at)["causeKey"]
            # The count goes up before the note is written (QV-558), in one statement that checks the limit: an Undo
            # that would remove the row sees the note coming and keeps it; an Undo that removed the row first leaves
            # nothing to count on, so the row is made again; notes posted at once can't pass MAX_NOTES. The larger of
            # note_count and the notes counted, so a count that drifted low can't let the thread past the limit.
            has = f"CASE WHEN note_count > {_LIVE_NOTES} THEN note_count ELSE {_LIVE_NOTES} END"
            n = self._run(f"UPDATE cause_triage SET note_count = {has} + 1 WHERE ws = ? AND cause_key = ? AND {has} < ?",
                          (self.ws, key, self.ws, key, self.ws, key, self.ws, key, self.ws, key, triage.MAX_NOTES))
            if not n:
                if self.row_by_key(key) is not None:
                    raise Fail(f"This cause has {triage.MAX_NOTES} notes, the most it can hold. Delete old ones to add more.")
                continue
            try:
                return self._event(key, "note", by, None, at, body=body,
                                   message_id=message_id[:200] if message_id else None)
            except BaseException:
                self._run("UPDATE cause_triage SET note_count = note_count - 1 WHERE ws = ? AND cause_key = ? "
                          "AND note_count > 0", (self.ws, key))
                raise
        raise Fail(AT_ONCE)

    def _note(self, note_id: str) -> Optional[dict]:
        es = self._read("SELECT * FROM cause_events WHERE ws = ? AND id = ? AND kind = 'note'", (self.ws, note_id))
        return es[0] if es and es[0]["deleted_at"] is None else None

    def edit_note(self, note_id: str, body: str, by: str, at: int) -> None:
        """Edits a note: only its author can."""
        e = self._note(note_id)
        if e is None:
            raise Fail(NOTE_GONE, gone=True)
        if e["actor"] != by:
            raise Fail("Only the person who wrote a note can edit it.", forbidden=True)
        problem = triage.note_problem(body)
        if problem:
            raise Fail(problem)
        if body == e["body"]:
            return
        self._run("UPDATE cause_events SET body = ?, edited_at = ? WHERE ws = ? AND id = ? AND deleted_at IS NULL",
                  (body, at, self.ws, note_id))

    def delete_note(self, note_id: str, by: str, moderator: bool, at: int) -> None:
        """Deletes a note: its author, or an admin (``moderator``), say for a pasted secret. The line stays in the
        thread, "Note deleted by Ana", with the text gone."""
        e = self._note(note_id)
        if e is None:
            raise Fail(NOTE_GONE, gone=True)
        if e["actor"] != by and not moderator:
            raise Fail("Only the person who wrote a note, or an owner or admin, can delete it.", forbidden=True)
        n = self._run("UPDATE cause_events SET body = NULL, deleted_at = ?, deleted_by = ? WHERE ws = ? AND id = ? "
                      "AND deleted_at IS NULL", (at, by, self.ws, note_id))
        if n:
            self._run("UPDATE cause_triage SET note_count = CASE WHEN note_count > 0 THEN note_count - 1 ELSE 0 END "
                      "WHERE ws = ? AND cause_key = ?", (self.ws, e["cause_key"]))

    # ---- the thread ---------------------------------------------------------------------------------------------

    def thread(self, cause_key: str, limit: int = 200) -> dict:
        """The cause's thread, newest first, up to ``limit`` lines, and how many it has in all. What Undo needs is
        left out."""
        es = self._read("SELECT * FROM cause_events WHERE ws = ? AND cause_key = ? ORDER BY created_at DESC, id DESC "
                        "LIMIT ?", (self.ws, cause_key, limit))
        total = int(self._read("SELECT COUNT(*) AS n FROM cause_events WHERE ws = ? AND cause_key = ?",
                               (self.ws, cause_key))[0]["n"])
        items = []
        for e in es:
            data = json.loads(e["data"]) if e["data"] else {}
            data.pop("prev", None)
            data.pop("after", None)
            items.append({"id": e["id"], "kind": e["kind"], "actor": e["actor"], "createdAt": int(e["created_at"]),
                          "body": e["body"], "messageId": e["message_id"], "data": data,
                          "editedAt": _num(e["edited_at"]), "deletedAt": _num(e["deleted_at"]),
                          "deletedBy": e["deleted_by"]})
        return {"items": items, "total": total}

    def names_user(self, user_id: str) -> bool:
        """Whether this workspace's triage names the user: a row's assignee or who changed it, or a thread line's
        actor, deleter or assignee (QV-556: only then may a former member's name be shown)."""
        return bool(self._read(
            "SELECT 1 AS x FROM cause_triage WHERE ws = ? AND (assignee = ? OR assigned_by = ? OR status_by = ?) "
            "UNION ALL SELECT 1 AS x FROM cause_events WHERE ws = ? AND (actor = ? OR deleted_by = ? "
            "OR data LIKE ? ESCAPE '!')",
            (self.ws, user_id, user_id, user_id, self.ws, user_id, user_id,
             "%" + _literal('"assignee":' + json.dumps(user_id)) + "%")))


def _literal(s: str) -> str:
    """Text a LIKE pattern matches only as itself (escape character ``!``)."""
    return s.replace("!", "!!").replace("%", "!%").replace("_", "!_")


def ignore_text(s) -> str:
    """How long an ignore lasts, as @trailbeam/ui's ignoreText says it: "1 h", "24 h", "7 days"."""
    if s == 3600:
        return "1 h"
    if s == 86_400:
        return "24 h"
    d = s / 86_400
    return f"{int(d) if float(d).is_integer() else d} days"


def _is_number(v: Any) -> bool:
    return not isinstance(v, bool) and isinstance(v, (int, float))


def _is_one_of(v: Any, allowed) -> bool:
    return not isinstance(v, bool) and isinstance(v, (int, float)) and v in allowed


def people_in(rows: list, items: Optional[list] = None) -> list:
    """The user IDs rows and thread lines name, for looking their names up."""
    out: list = []
    for r in rows:
        if r:
            out += [r.get("assignee"), r.get("statusBy"), r.get("assignedBy")]
    for e in items or []:
        a = e.get("data", {}).get("assignee")
        out += [e.get("actor"), e.get("deletedBy"), a if isinstance(a, str) else None]
    seen: list = []
    for x in out:
        if x and x not in seen:
            seen.append(x)
    return seen


def tables_for(store, ws: str = "local") -> Optional[TriageTables]:
    """The triage tables of a SqliteStore or PostgresStore, or None for a store without them (a test double)."""
    if hasattr(store, "reader") or (hasattr(store, "reads") and hasattr(store, "ingest")):
        return TriageTables(store, ws)
    return None
