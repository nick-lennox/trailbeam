/*
  Triage on this server (QV-833, stage 4 of QV-593): the shared triage views (@trailbeam/ui/design TriageProvider,
  TriageControl, CausePanel, StatusFilters) on the server's /api/triage (server/src/trailbeam/server/triage_api.py,
  QV-813). The Issues list reads GET /api/triage?status=all and filters its rows by ?status= itself, as the hosted
  page does, so the rows and the counts are of the same causes; an issue's page reads GET /api/triage/causes/<id>.
  Each change is sent to its route and the page reads both again, so it shows what the server holds.

  Who may do what is the server's (triage_api.py): with accounts on, an admin or a member changes triage and only an
  admin deletes someone else's note; a role that may only read sees the state and the thread and no control. With
  accounts off, whoever the server lets in acts, as on the other write routes, and there is nobody to assign to.
*/
import { useEffect, useState } from "react";
import type { People, Triage, ThreadItem } from "../src/model/index.ts";
import type { TriageMember as Member, StatusForm, TriageActions, TriageDone, TriageResult } from "../src/design/index.ts";
import { ApiError, getJSON, sendJSON, type Me } from "./chrome.tsx";

/** GET /api/triage: each cause's triage now, by cause ID, and who is who. */
export type TriageList = { causes: Record<string, Triage>; people: People; assignable: Member[] };
/** GET /api/triage/causes/<id>: one cause's triage and thread. `current`: it has unfinished messages now. */
export type TriageCause = {
  id: string; label: string; queue: string; current: boolean; versions: string[];
  triage: Triage; thread: { items: ThreadItem[]; total: number }; people: People; assignable: Member[];
};

const cause = (id: string) => `/api/triage/causes/${encodeURIComponent(id)}`;
const message = (e: unknown) => (e instanceof Error ? e.message : String(e));
const withToken = async (send: () => Promise<{ token?: string | null }>): Promise<TriageResult> => {
  try { const r = await send(); return { ok: true, token: r.token ?? null }; } catch (e) { return { ok: false, error: message(e) }; }
};
const done = async (send: () => Promise<unknown>): Promise<TriageDone> => {
  try { await send(); return { ok: true }; } catch (e) { return { ok: false, error: message(e) }; }
};

/** The changes the triage views send, each to its /api/triage route. `send` is sendJSON; tests pass their own. */
export function shellTriageActions(send: typeof sendJSON = sendJSON): TriageActions {
  return {
    setStatus: (id, form: StatusForm) => withToken(() => send("POST", `${cause(id)}/status`, form)),
    assign: (id, assignee) => withToken(() => send("POST", `${cause(id)}/assign`, { assignee })),
    addNote: (id, body, messageId) => done(() => send("POST", `${cause(id)}/notes`, messageId ? { body, messageId } : { body })),
    editNote: (id, body) => done(() => send("PATCH", `/api/triage/notes/${encodeURIComponent(id)}`, { body })),
    deleteNote: (id) => done(() => send("DELETE", `/api/triage/notes/${encodeURIComponent(id)}`)),
    undo: (token) => done(() => send("POST", "/api/triage/undo", { token })),
  };
}
export const SHELL_TRIAGE = shellTriageActions();

/** What this person may do with triage, from /api/me, as the server decides it (triage_api.for_app). */
export function triageAccess(me: Me | null): { canAct: boolean; canAssign: boolean; moderator: boolean } {
  const accounts = me?.auth === "accounts";
  const role = me?.user?.role;
  return {
    canAct: !accounts || role === "admin" || role === "member",
    canAssign: accounts && !!me?.user,
    moderator: !accounts || role === "admin",
  };
}

/**
  A read: the data; null while it is read; "off" when the server answers 404 (a store without the triage tables,
  or, for one cause, no triage and no unfinished messages); or the sentence of any other failure.
*/
export type Read<T> = T | null | "off" | { error: string };

/** GET `path` again whenever `again` changes; the last answer stays while the next is read, so a change doesn't flash the page. */
export function useTriageRead<T>(path: string | null, again: number): Read<T> {
  const [got, setGot] = useState<{ path: string; data: Exclude<Read<T>, null> } | null>(null);
  useEffect(() => {
    if (!path) return;
    let live = true;
    getJSON<T>(path).then(
      (data) => { if (live) setGot({ path, data: data as Exclude<Read<T>, null> }); },
      (e: unknown) => { if (live) setGot({ path, data: e instanceof ApiError && e.status === 404 ? "off" : { error: message(e) } }); },
    );
    return () => { live = false; };
  }, [path, again]);
  return got && got.path === path ? got.data : null;
}

/** The data of a read, or null for every other case. */
export const dataOf = <T,>(r: Read<T>): T | null => (r && r !== "off" && !("error" in (r as object)) ? (r as T) : null);
