"use client";

import { useEffect, useId, useRef, useState, useTransition, type KeyboardEvent, type ReactNode } from "react";
import { ChevronDown, ChevronRight, CircleCheck, EyeOff, RotateCcw, UserRound, UserRoundCheck } from "lucide-react";
import { Button } from "../design/Button.tsx";
import { Tooltip } from "../design/Tooltip.tsx";
import { useNav } from "../design/nav.tsx";
import { IGNORE_FOR_S, IGNORE_MORE, controlAria, controlWord, ignoreText, inFilter, personName, type Triage } from "../model/triage.ts";
import { useTriage } from "./TriageProvider.tsx";
import type { CauseLite, TriageActions, TriageResult } from "./types.ts";

/*
  The triage menu (QV-393 design §4.2), moved from the hosted app (QV-833): one menu, opened from a cause row's
  control or from the cause panel's buttons. A menu of menuitems: arrow keys move, Enter picks, Escape closes and
  gives focus back. Below sm it is a bottom sheet, as AlertMe's popover is. Each pick applies at once, with no
  confirm, and shows a toast with Undo. "Ignore until 10 / 100 more messages" counts messages whose failure reached
  Trailbeam after the ignore (QV-431).
*/
export type MenuPick = { key: string; label: string; hint?: string; disabled?: string; run: () => Promise<TriageResult>; toast: string; next: Partial<Triage> };
export type MenuItemOf = MenuPick | { key: string; label: string; sub: "assign" } | { key: string; label: string; go: string } | { key: string; sep: true };
export type MenuPart = "all" | "assign" | "resolve" | "ignore";

const SAMPLE = "Sample data. Triage works on your own messages.";

/**
  The menu's items for one part of it, or all of it. `canAssign`: whether there are people to assign to (none on a
  self-hosted server without accounts), so the assign items are left out.
*/
export function menuItems(part: MenuPart, t: Triage, cause: CauseLite, actions: TriageActions, me: string, canAssign = true): MenuItemOf[] {
  const out: MenuItemOf[] = [];
  const set = (status: "open" | "resolved" | "ignored", extra: { mode?: "next_version"; forS?: number | null; more?: number } = {}) => () => actions.setStatus(cause.id, { status, ...extra });
  const sep = (key: string) => { if (part === "all" && out.length) out.push({ key, sep: true }); };
  if ((part === "all" || part === "assign") && canAssign) {
    if (t.assignee !== me) out.push({ key: "me", label: "Assign to me", run: () => actions.assign(cause.id, me), toast: "Assigned to you.", next: { assignee: me } });
    out.push({ key: "to", label: "Assign to…", sub: "assign" });
    if (t.assignee) out.push({ key: "un", label: "Unassign", run: () => actions.assign(cause.id, null), toast: "Unassigned.", next: { assignee: null } });
  }
  if (part === "all" || part === "resolve") {
    sep("s1");
    if (t.status === "resolved") out.push({ key: "reopen", label: "Reopen", run: set("open"), toast: "Reopened.", next: { status: "open" } });
    else {
      out.push({ key: "resolve", label: "Resolve", run: set("resolved"), toast: "Resolved.", next: { status: "resolved" } });
      out.push({
        key: "next", label: "Resolve in a new version", run: set("resolved", { mode: "next_version" }), toast: "Resolved in a new version.", next: { status: "resolved" },
        ...(cause.versions.length
          ? { hint: `Failures on ${cause.versions.join(", ")} won't count against it.` }
          : { disabled: "This cause's consumer doesn't report service.version, so Trailbeam can't tell versions apart." }),
      });
    }
  }
  if (part === "all" || part === "ignore") {
    sep("s2");
    if (t.status === "ignored") out.push({ key: "unignore", label: "Stop ignoring", run: set("open"), toast: "No longer ignored.", next: { status: "open" } });
    else {
      for (const s of IGNORE_FOR_S) out.push({ key: `i${s}`, label: `Ignore for ${ignoreText(s)}`, run: set("ignored", { forS: s }), toast: `Ignored for ${ignoreText(s)}.`, next: { status: "ignored" } });
      for (const n of IGNORE_MORE) out.push({ key: `m${n}`, label: `Ignore until ${n} more messages`, run: set("ignored", { more: n }), toast: `Ignored until ${n} more messages.`, next: { status: "ignored" } });
      out.push({ key: "iforever", label: "Ignore until someone takes it off", run: set("ignored", { forS: null }), toast: "Ignored until someone takes it off.", next: { status: "ignored" } });
    }
  }
  if (part === "all") out.push({ key: "s3", sep: true }, { key: "note", label: "Add a note…", go: `${cause.href}#notes` });
  return out;
}

/* a row leaving the list: a short height collapse, none with reduced motion (design §4.2) */
function collapse(el: HTMLElement | null) {
  if (!el || window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  el.style.height = `${el.offsetHeight}px`;
  el.style.overflow = "hidden";
  void el.offsetHeight;
  el.style.transition = "height 150ms cubic-bezier(0.25, 1, 0.5, 1)";
  el.style.height = "0px";
}

type Trigger = { label: ReactNode; aria: string; variant: "ghost" | "secondary"; className?: string; row?: boolean };

/** One menu button and its menu. */
function Menu({ cause, t, part, trigger }: { cause: CauseLite; t: Triage; part: MenuPart; trigger: Trigger }) {
  const ctx = useTriage()!;
  const nav = useNav();
  const id = useId();
  const [open, setOpen] = useState(false);
  const [view, setView] = useState<"main" | "assign">("main");
  const [query, setQuery] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, start] = useTransition();
  const button = useRef<HTMLButtonElement>(null);
  const box = useRef<HTMLDivElement>(null);
  const items = menuItems(part, t, cause, ctx.actions, ctx.people.me, ctx.canAssign);

  const close = (refocus = true) => { setOpen(false); setView("main"); setQuery(""); if (refocus) button.current?.focus(); };
  const enabled = () => [...(box.current?.querySelectorAll<HTMLElement>('[role="menuitem"]:not([aria-disabled="true"]), input') ?? [])];

  useEffect(() => {
    if (!open) return;
    const click = (e: MouseEvent) => { if (!box.current?.contains(e.target as Node) && !button.current?.contains(e.target as Node)) close(false); };
    document.addEventListener("mousedown", click);
    enabled()[0]?.focus();
    return () => document.removeEventListener("mousedown", click);
  }, [open, view]);

  const onKey = (e: KeyboardEvent) => {
    const list = enabled();
    const i = list.indexOf(document.activeElement as HTMLElement);
    if (e.key === "Escape") { e.preventDefault(); if (view === "assign") setView("main"); else close(); }
    else if (e.key === "ArrowDown") { e.preventDefault(); list[(i + 1) % list.length]?.focus(); }
    else if (e.key === "ArrowUp") { e.preventDefault(); list[(i - 1 + list.length) % list.length]?.focus(); }
    else if (e.key === "Home") { e.preventDefault(); list[0]?.focus(); }
    else if (e.key === "End") { e.preventDefault(); list[list.length - 1]?.focus(); }
    else if (e.key === "Tab") close(false);
  };

  const pick = (p: MenuPick) => start(async () => {
    setError(null);
    const r = await p.run();
    if (!r.ok) { setError(r.error); return; }
    const next = { ...t, ...p.next };
    const leaves = trigger.row && !inFilter(next, ctx.filter, ctx.people.me, new Set(ctx.people.members));
    close(!trigger.row);
    if (trigger.row) {
      const controls = [...document.querySelectorAll<HTMLElement>("[data-triage-control]")];
      ctx.focusAfter(Math.max(0, controls.indexOf(button.current!)));
      if (leaves) collapse(button.current?.closest("li") ?? null);
    }
    if (r.token !== null || leaves) ctx.toast(leaves ? `${p.toast} It leaves this list.` : p.toast, r.token);
    ctx.changed();
  });

  const members = [...ctx.members].sort((a, b) => (a.id === ctx.people.me ? -1 : b.id === ctx.people.me ? 1 : a.name.localeCompare(b.name)))
    .filter((m) => !query || m.name.toLowerCase().includes(query.toLowerCase()));
  const itemCls = "flex w-full items-center gap-2 px-3 py-1.5 text-left text-sm text-ink hover:bg-sunken focus:bg-sunken focus:outline-none aria-disabled:cursor-not-allowed aria-disabled:text-ink-3";

  return (
    <div className="relative shrink-0">
      <Button ref={button} size="sm" variant={trigger.variant} aria-label={trigger.aria} aria-haspopup="menu" aria-expanded={open} aria-controls={open ? id : undefined}
        data-triage-control={trigger.row ? "" : undefined} disabled={busy} onClick={() => (open ? close() : setOpen(true))} className={trigger.className}>
        {trigger.label}
      </Button>
      {open && (
        <div ref={box} id={id} role="menu" aria-label={view === "assign" ? "Assign to" : `Triage ${cause.label}`} onKeyDown={onKey}
          className="fixed inset-x-0 bottom-0 z-40 max-h-[80vh] overflow-y-auto rounded-t-card border border-line bg-surface py-1 shadow-card sm:absolute sm:inset-x-auto sm:bottom-auto sm:right-0 sm:top-full sm:mt-1 sm:w-72 sm:rounded-card">
          {view === "main" ? items.map((it) => {
            if ("sep" in it) return <div key={it.key} role="separator" className="my-1 border-t border-line" />;
            if ("sub" in it) return (
              <button key={it.key} type="button" role="menuitem" aria-haspopup="menu" className={itemCls} onClick={() => setView("assign")}>
                {it.label}<ChevronRight size={14} aria-hidden className="ml-auto text-ink-3" />
              </button>
            );
            if ("go" in it) return <button key={it.key} type="button" role="menuitem" className={itemCls} onClick={() => { close(false); nav.push(it.go); }}>{it.label}</button>;
            return (
              <button key={it.key} type="button" role="menuitem" aria-disabled={it.disabled ? true : undefined} className={itemCls}
                onClick={() => { if (!it.disabled) pick(it); }}>
                <span className="grid">
                  <span>{it.label}</span>
                  {(it.disabled ?? it.hint) && <span className="text-xs text-ink-3">{it.disabled ?? it.hint}</span>}
                </span>
              </button>
            );
          }) : (
            <div className="grid">
              <div className="px-3 py-1.5">
                <input type="search" value={query} onChange={(e) => setQuery(e.target.value)} placeholder="Search people…" aria-label="Search people"
                  className="h-8 w-full rounded-control border border-line bg-canvas px-2 text-sm text-ink outline-none focus:border-brand" />
              </div>
              <div className="max-h-[17rem] overflow-y-auto">
                {members.map((m) => {
                  const mine = m.id === t.assignee;
                  const label = m.id === ctx.people.me ? "You" : m.name;
                  return (
                    <button key={m.id} type="button" role="menuitem" aria-disabled={mine ? true : undefined} className={itemCls}
                      onClick={() => { if (!mine) pick({ key: m.id, label, run: () => ctx.actions.assign(cause.id, m.id), toast: m.id === ctx.people.me ? "Assigned to you." : `Assigned to ${m.name}.`, next: { assignee: m.id } }); }}>
                      {label}{mine && <span className="ml-auto text-xs text-ink-3">assigned</span>}
                    </button>
                  );
                })}
                {!members.length && <p className="px-3 py-2 text-sm text-ink-3">Nobody here is called that.</p>}
              </div>
            </div>
          )}
          {error && <p role="alert" className="border-t border-line px-3 py-2 text-sm text-critical-text">{error}</p>}
        </div>
      )}
    </div>
  );
}

/**
  The control on a cause row (design §4.1): a ghost pill that reads the assignee, You, or Assign, and opens the
  whole menu. Below md only the icon shows, and in the Issues list below 1536 px too (QV-873); the full label is
  always in aria-label. For someone who may only read, the assignee's name, and no control. With nobody to assign to, it reads Triage.
*/
export function TriageControl({ cause, t, sample = false }: { cause: CauseLite; t: Triage; sample?: boolean }) {
  const ctx = useTriage();
  if (sample || !ctx) return (
    <Tooltip content={SAMPLE} tabIndex={0} className="shrink-0">
      <Button size="sm" variant="ghost" disabled aria-label={`${cause.label}: triage. ${SAMPLE}`} className="text-ink-3 disabled:cursor-not-allowed">
        <UserRound size={14} aria-hidden /><span data-row-label className="hidden md:inline">Assign</span>
      </Button>
    </Tooltip>
  );
  if (!ctx.canAct) return t.assignee
    ? <span data-row-label className="hidden max-w-[8rem] shrink-0 truncate px-2 text-small text-ink-2 md:inline">{personName(t.assignee, ctx.people)}</span>
    : null;
  const Icon = t.assignee ? UserRoundCheck : UserRound;
  const word = !t.assignee && !ctx.canAssign ? "Triage" : controlWord(t, ctx.people);
  return (
    <Menu cause={cause} t={t} part="all" trigger={{
      row: true, variant: "ghost", aria: controlAria(cause.label, t, ctx.people, ctx.now), className: t.assignee ? "text-ink" : "text-ink-3 hover:text-ink",
      label: <><Icon size={14} aria-hidden /><span data-row-label className="hidden max-w-[8rem] truncate md:inline">{word}</span><ChevronDown data-row-label size={12} aria-hidden className="hidden md:inline" /></>,
    }} />
  );
}

/**
  The cause panel's buttons (design §4.3): Assign to me (or Assigned to Sam, with a menu), Resolve (or Reopen),
  Ignore (or Stop ignoring). Secondary buttons: Post note is the panel's one primary action. None for someone who
  may only read.
*/
export function TriageButtons({ cause, t, sample = false }: { cause: CauseLite; t: Triage; sample?: boolean }) {
  const ctx = useTriage();
  const [busy, start] = useTransition();
  const [error, setError] = useState<string | null>(null);
  if (sample || !ctx) return (
    <div className="flex flex-wrap gap-2">
      {["Assign to me", "Resolve", "Ignore"].map((l) => (
        <Tooltip key={l} content={SAMPLE} tabIndex={0}>
          <Button size="sm" variant="secondary" disabled className="disabled:cursor-not-allowed disabled:opacity-55">{l}</Button>
        </Tooltip>
      ))}
    </div>
  );
  if (!ctx.canAct) return null;
  const direct = (run: () => Promise<TriageResult>, toast: string) => start(async () => {
    setError(null);
    const r = await run();
    if (!r.ok) return setError(r.error);
    if (r.token) ctx.toast(toast, r.token);
    ctx.changed();
  });
  const me = ctx.people.me;
  const a = ctx.actions;
  return (
    <div className="grid gap-2">
      <div className="flex flex-wrap items-center gap-2">
        {!ctx.canAssign ? null : t.assignee
          ? <Menu cause={cause} t={t} part="assign" trigger={{ variant: "secondary", aria: `Assigned to ${personName(t.assignee, ctx.people)}. Change who has it.`,
              label: <><UserRoundCheck size={14} aria-hidden />{t.assignee === me ? "Assigned to you" : `Assigned to ${personName(t.assignee, ctx.people)}`}<ChevronDown size={12} aria-hidden /></> }} />
          : <Button size="sm" variant="secondary" disabled={busy} onClick={() => direct(() => a.assign(cause.id, me), "Assigned to you.")}><UserRound size={14} aria-hidden />Assign to me</Button>}
        {t.status === "resolved"
          ? <Button size="sm" variant="secondary" disabled={busy} onClick={() => direct(() => a.setStatus(cause.id, { status: "open" }), "Reopened.")}><RotateCcw size={14} aria-hidden />Reopen</Button>
          : <Menu cause={cause} t={t} part="resolve" trigger={{ variant: "secondary", aria: "Resolve this cause", label: <><CircleCheck size={14} aria-hidden />Resolve<ChevronDown size={12} aria-hidden /></> }} />}
        {t.status === "ignored"
          ? <Button size="sm" variant="secondary" disabled={busy} onClick={() => direct(() => a.setStatus(cause.id, { status: "open" }), "No longer ignored.")}><EyeOff size={14} aria-hidden />Stop ignoring</Button>
          : <Menu cause={cause} t={t} part="ignore" trigger={{ variant: "secondary", aria: "Ignore this cause", label: <><EyeOff size={14} aria-hidden />Ignore<ChevronDown size={12} aria-hidden /></> }} />}
      </div>
      {error && <p role="alert" className="text-sm text-critical-text">{error}</p>}
    </div>
  );
}
