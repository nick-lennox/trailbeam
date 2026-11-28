"use client";

import { useEffect, useId, useRef, useState, useTransition, type FormEvent, type ReactNode } from "react";
import { Button } from "../design/Button.tsx";
import { Confirm } from "../design/Settings.tsx";
import { Tooltip } from "../design/Tooltip.tsx";
import { UiLink } from "../design/nav.tsx";
import {
  NOTE_COUNT_FROM, NOTE_MAX, activityText, noteBlank, noteParts, noteProblem, personName, shortId, statusLine, whenAgo,
  type People, type ThreadItem, type Triage,
} from "../model/triage.ts";
import { TriageButtons } from "./TriageMenu.tsx";
import { TriageTag, useLocalTime } from "./TriageTag.tsx";
import { useTriage } from "./TriageProvider.tsx";
import type { CauseLite } from "./types.ts";

/*
  The cause panel (QV-393 design §4.3), moved from the hosted app (QV-833): the status in one sentence, the triage
  buttons, the host's alert control at the right, and the thread of notes and activity, newest first, with the note
  box under it. It always shows the cause, whatever its status: links from alerts, copied links and the message page
  land here. Someone who may only read sees the status and the thread, and no buttons and no note box.
*/
const SHOWN = 10;
const SAMPLE = "Sample data. Triage works on your own messages.";
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const p2 = (n: number) => String(n).padStart(2, "0");
/** A time's tooltip in full, in UTC and saying so, like every other page (QV-820): "28 Nov 2026, 12:00 UTC" */
export const fullTime = (ms: number) => {
  const d = new Date(ms);
  return `${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}, ${p2(d.getUTCHours())}:${p2(d.getUTCMinutes())} UTC`;
};

export type CausePanelProps = {
  cause: CauseLite; t: Triage; thread: ThreadItem[]; total: number;
  /** the host's alert control (AlertMe), or nothing */
  alert?: ReactNode;
  /** whether this person may delete anyone's note */
  moderator: boolean;
  /** the cause has no unfinished messages now */
  gone: boolean;
  messageHref: (id: string) => string;
  sample?: boolean;
};

export function CausePanel({ cause, t, thread, total, alert, moderator, gone, messageHref, sample = false }: CausePanelProps) {
  const ctx = useTriage();
  useLocalTime();
  const [all, setAll] = useState(false);
  const people = ctx?.people ?? { me: "", names: {}, members: [] };
  const now = ctx?.now ?? 0;
  const shown = all ? thread : thread.slice(0, SHOWN);
  const reads = !!ctx && !ctx.canAct && !sample;
  return (
    <section id="notes" aria-labelledby="cause-panel-h" className="scroll-mt-20 rounded-card border border-line bg-surface px-5 py-4">
      <h2 id="cause-panel-h" className="text-base font-semibold text-ink">{cause.label}</h2>
      <p className="mt-1 flex flex-wrap items-center gap-2 text-sm text-ink-2">
        <TriageTag t={t} now={now} />
        <span suppressHydrationWarning>{statusLine(t, people, now)}</span>
      </p>
      {gone && <p className="mt-1 text-sm text-ink-3">No unfinished messages have this cause now.</p>}
      {reads && <p className="mt-1 text-sm text-ink-3">You can read triage here but not change it.</p>}
      <div className="mt-3 flex flex-wrap items-start gap-3">
        <TriageButtons cause={cause} t={t} sample={sample} />
        {alert && <div className="ml-auto flex items-center gap-2 text-xs text-ink-3"><span>Alert:</span>{alert}</div>}
      </div>

      <h3 className="mt-5 border-t border-line pt-4 text-sm font-semibold text-ink">Notes and activity</h3>
      {shown.length ? (
        <ol className="mt-2 grid gap-2.5">
          {shown.map((e) => <Line key={e.id} e={e} people={people} now={now} moderator={moderator} messageHref={messageHref} />)}
        </ol>
      ) : <p className="mt-2 text-sm text-ink-3">Nothing yet. A note here is for whoever picks this cause up next.</p>}
      {!all && thread.length > SHOWN && (
        <button type="button" onClick={() => setAll(true)} className="mt-2 text-xs font-medium text-brand hover:underline">Show {thread.length - SHOWN} older</button>
      )}
      {all && total > thread.length && <p className="mt-2 text-xs text-ink-3">The {thread.length} newest of {total} are shown.</p>}
      {!reads && <div className="mt-4"><NoteBox causeId={cause.id} sample={sample || !ctx} /></div>}
    </section>
  );
}

/* one line of the thread: an activity line (○, ink-3) or a note (◐, ink) */
function Line({ e, people, now, moderator, messageHref }: { e: ThreadItem; people: People; now: number; moderator: boolean; messageHref: (id: string) => string }) {
  const [editing, setEditing] = useState(false);
  const [asking, setAsking] = useState(false);
  const [busy, start] = useTransition();
  const [error, setError] = useState<string | null>(null);
  const ctx = useTriage();
  const note = e.kind === "note" && e.deletedAt === null;
  const mine = e.actor === people.me;
  const when = <Tooltip content={fullTime(e.createdAt)} className="shrink-0"><time dateTime={new Date(e.createdAt).toISOString()} className="font-mono text-xs text-ink-3" suppressHydrationWarning>{whenAgo(e.createdAt, now)}</time></Tooltip>;
  const del = () => start(async () => {
    setAsking(false);
    const r = await ctx!.actions.deleteNote(e.id);
    if (!r.ok) return setError(r.error);
    ctx!.changed();
  });
  if (!note) return (
    <li className="flex items-baseline gap-3 text-sm text-ink-3">
      <span aria-hidden>○</span>
      <span className="min-w-0 flex-1">{activityText(e, people)}</span>
      {when}
    </li>
  );
  const whose = mine ? "this note" : `${personName(e.actor, people)}'s note`;
  return (
    <li className="flex items-baseline gap-3 text-sm">
      <span aria-hidden className="text-ink">◐</span>
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-baseline gap-x-2">
          <span className="font-medium text-ink">{personName(e.actor, people)}</span>
          {e.editedAt !== null && <Tooltip content={`Edited ${fullTime(e.editedAt)}`} className="text-xs text-ink-3" suppressHydrationWarning>edited</Tooltip>}
          {ctx?.canAct && (mine || moderator) && !editing && !asking && (
            <span className="ml-auto flex gap-3 text-xs">
              {mine && <button type="button" onClick={() => setEditing(true)} className="text-ink-3 hover:text-ink" aria-label="Edit this note">Edit</button>}
              <button type="button" onClick={() => setAsking(true)} disabled={busy} className="text-ink-3 hover:text-critical-text" aria-label={`Delete ${whose}`}>Delete</button>
            </span>
          )}
        </div>
        {asking && (
          <Confirm label={`Delete ${whose}`} action="Delete" disabled={busy} className="my-1 justify-start" onCancel={() => setAsking(false)} onConfirm={del}>
            Delete {whose}? The thread keeps a line saying you deleted it.
          </Confirm>
        )}
        {editing
          ? <NoteBox causeId="" edit={{ id: e.id, body: e.body ?? "" }} done={() => setEditing(false)} />
          : <p className="whitespace-pre-wrap text-ink [overflow-wrap:anywhere]"><NoteText body={e.body ?? ""} messageHref={messageHref} /></p>}
        {e.messageId && <UiLink href={messageHref(e.messageId)} className="text-xs font-medium text-brand hover:underline">About message <span className="font-mono">{shortId(e.messageId)}</span></UiLink>}
        {error && <p role="alert" className="text-sm text-critical-text">{error}</p>}
      </div>
      {when}
    </li>
  );
}

/** A note's text: plain, with URLs and full message IDs as links (design §5). */
export function NoteText({ body, messageHref }: { body: string; messageHref: (id: string) => string }) {
  return <>{noteParts(body).map((p, i) =>
    "url" in p ? <a key={i} href={p.url} target="_blank" rel="noopener noreferrer" className="text-brand underline">{p.url}</a>
    : "mid" in p ? <UiLink key={i} href={messageHref(p.mid)} className="font-mono text-brand underline">{p.mid}</UiLink>
    : <span key={i}>{p.text}</span>)}</>;
}

/**
  The note box (design §5): plain text up to 2,000 characters, the count from 1,800, Post note disabled while
  empty. Also the box for editing a note, and the message page's box (messageId: the note links back to it).
*/
export function NoteBox({ causeId, messageId, edit, done, sample = false, autoFocus = false, onPosted }: {
  causeId: string; messageId?: string; edit?: { id: string; body: string }; done?: () => void; sample?: boolean; autoFocus?: boolean; onPosted?: () => void;
}) {
  const ctx = useTriage();
  const id = useId();
  const box = useRef<HTMLTextAreaElement>(null);
  const [body, setBody] = useState(edit?.body ?? "");
  const [error, setError] = useState<string | null>(null);
  const [busy, start] = useTransition();
  const left = NOTE_MAX - body.length;

  // "Add a note…" in a row's menu lands here with #notes: the box takes focus
  useEffect(() => {
    if (autoFocus || edit || (typeof window !== "undefined" && window.location.hash === "#notes")) box.current?.focus();
  }, [autoFocus, edit]);

  const post = (e: FormEvent) => {
    e.preventDefault();
    const problem = noteProblem(body);
    if (problem) return setError(problem);
    start(async () => {
      setError(null);
      const r = edit ? await ctx!.actions.editNote(edit.id, body) : await ctx!.actions.addNote(causeId, body, messageId ?? null);
      if (!r.ok) return setError(r.error);
      setBody("");
      done?.();
      onPosted?.();
      ctx!.changed();
    });
  };
  const off = sample || !ctx || !ctx.canAct;
  const why = sample || !ctx ? SAMPLE : undefined;
  return (
    <form onSubmit={post} className="grid gap-2">
      <label htmlFor={id} className="sr-only">{edit ? "Edit the note" : "Note"}</label>
      <Tooltip content={why} tabIndex={why ? 0 : undefined} className="block">
        <textarea id={id} ref={box} value={body} onChange={(e) => setBody(e.target.value)} rows={edit ? 3 : 2} disabled={off}
          placeholder="Add a note for whoever picks this up next" aria-describedby={`${id}-count`}
          className="block w-full resize-y rounded-control border border-line bg-canvas px-3 py-2 text-sm text-ink outline-none placeholder:text-ink-3 focus:border-brand disabled:cursor-not-allowed disabled:opacity-55" />
      </Tooltip>
      <div className="flex flex-wrap items-center gap-3">
        <span id={`${id}-count`} aria-live="polite" className={`text-xs ${left < 0 ? "text-critical-text" : "text-ink-3"}`}>
          {left < 0 ? "Notes can be up to 2,000 characters." : body.length >= NOTE_COUNT_FROM ? `${left} left` : ""}
        </span>
        {error && <p role="alert" className="text-sm text-critical-text">{error}</p>}
        <span className="ml-auto" />
        {edit && <Button type="button" size="sm" variant="ghost" onClick={done}>Cancel</Button>}
        <Tooltip content={why} tabIndex={why ? 0 : undefined}>
          <Button type="submit" size="sm" variant="primary" disabled={off || busy || noteBlank(body) || left < 0}
            className="disabled:cursor-not-allowed disabled:opacity-55">{edit ? "Save" : "Post note"}</Button>
        </Tooltip>
      </div>
    </form>
  );
}
