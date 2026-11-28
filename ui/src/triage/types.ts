/*
  What the triage views (QV-833) ask of their host: the changes they send. The hosted app binds its server actions
  (lib/app/triage-actions.ts) to its workspace; self-hosted Trailbeam sends each to /api/triage (the server's
  triage_api.py, QV-813). Both answer a refusal as the server's own sentence, which the views show as it is.
*/
import type { ResolveMode, TriageStatus } from "../model/triage.ts";

/** A status change or an assign: an Undo token when something changed, null when nothing did. */
export type TriageResult = { ok: true; token: string | null } | { ok: false; error: string };
/** A note added, edited or deleted, or an Undo. */
export type TriageDone = { ok: true } | { ok: false; error: string };

/** Resolve (now, or in a new version), ignore (for forS seconds, until `more` more messages, or with neither until someone takes it off), or reopen. */
export type StatusForm = { status: TriageStatus; mode?: ResolveMode; forS?: number | null; more?: number };

export type TriageActions = {
  setStatus: (causeId: string, form: StatusForm) => Promise<TriageResult>;
  /** null unassigns */
  assign: (causeId: string, assignee: string | null) => Promise<TriageResult>;
  /** messageId: the note is about that message, and links to it */
  addNote: (causeId: string, body: string, messageId: string | null) => Promise<TriageDone>;
  editNote: (noteId: string, body: string) => Promise<TriageDone>;
  deleteNote: (noteId: string) => Promise<TriageDone>;
  undo: (token: string) => Promise<TriageDone>;
};

/** A cause as the menu needs it: its ID and name, the versions its consumer reported (for "Resolve in a new version"), and its page. */
export type CauseLite = { id: string; label: string; versions: string[]; href: string };
/** Someone the menu can assign a cause to. */
export type Member = { id: string; name: string };
