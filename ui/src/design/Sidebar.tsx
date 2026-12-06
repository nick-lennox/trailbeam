"use client";

import { useEffect, useState, type ElementType, type MouseEvent, type ReactNode } from "react";
import { Menu, Moon, Sun, X } from "lucide-react";
import { KindIcon } from "../now/places.tsx";
import type { PlaceKind } from "../queue/model.ts";
import { Logo } from "./Logo.tsx";
import { Tooltip } from "./Tooltip.tsx";
import { useAppTheme } from "./theme.tsx";
import { useNav } from "./nav.tsx";

/*
  The app's sidebar frame, shared by both products: the wordmark, the host's page links in groups, the
  queues, and the foot with the theme toggle. What is in it comes from the host. Each host builds its own
  items (the hosted app's live under /app/<workspace>, the open-source shell's at the root), and its own
  extras go in slots: `top` under the wordmark (the hosted workspace switcher), an item's `action` and
  `below` (the hosted Dashboards list), `foot` above the last row (Docs), and `account` in the last row
  beside the theme toggle (the signed-in person and Sign out).

  Below 768 px (Tailwind's md) the sidebar is a drawer (QV-797): a bar across the top of the page holds the
  menu button and the wordmark, and the button slides the sidebar in over the page. Choosing a page, the
  close button, the shade beside it or Escape closes it again. The frame turns from a row into a column
  there by itself (tokens.css, [data-app-sidebar]), so a host's frame needs no classes of its own for it.
*/
export type SidebarItem = {
  href: string;
  label: string;
  icon: ElementType;
  /** A count on the item (the open issues); none when absent or 0. */
  badge?: number | null;
  /** Whether this is the page shown. Without it, the item is on when the path is its href or under it. */
  on?: boolean;
  /** A control at the item's right end, drawn over it. */
  action?: ReactNode;
  /** What opens under the item. */
  below?: ReactNode;
};
/**
 * A queue, topic or stream in the sidebar (QV-922 §4), linking to its page. `why` is its reason line's text, said on
 * the dot's hover. `dlqOf`: the source queue's name, when this is its dead-letter queue: it is listed under it.
 */
export type SidebarPlace = { name: string; href: string; health?: string | null; why?: string | null; kind?: PlaceKind; dlqOf?: string | null };
/** The sidebar's entries before topics and streams: a SidebarPlace without a kind is a queue. */
export type SidebarQueue = SidebarPlace;

const GROUPS: { kind: PlaceKind; title: string }[] = [{ kind: "queue", title: "Queues" }, { kind: "topic", title: "Topics" }, { kind: "stream", title: "Streams" }];
/** A group shows the flagged entries and the first ones up to this many, then "Show ‹n› more". */
export const SIDEBAR_GROUP_MAX = 12;
const flagged = (p: SidebarPlace) => p.health === "warning" || p.health === "critical";

/**
 * The sidebar's groups (QV-922 §4): Queues, Topics and Streams in that order, each only when it has entries; within one,
 * flagged first, then by name, with each dead-letter queue under its source. `shown` is what shows before "Show more":
 * every flagged entry and the first ones up to SIDEBAR_GROUP_MAX, a source's dead-letter queues with it.
 */
export function sidebarGroups(places: SidebarPlace[]): { kind: PlaceKind; title: string; rows: { place: SidebarPlace; sub: boolean }[]; shown: number }[] {
  return GROUPS.flatMap(({ kind, title }) => {
    const mine = places.filter((p) => (p.kind ?? "queue") === kind);
    if (!mine.length) return [];
    const names = new Set(mine.map((p) => p.name));
    const isSub = (p: SidebarPlace) => !!p.dlqOf && p.dlqOf !== p.name && names.has(p.dlqOf) && !mine.find((x) => x.name === p.dlqOf)?.dlqOf;
    const byName = (a: SidebarPlace, b: SidebarPlace) => a.name.localeCompare(b.name);
    // a source whose dead-letter queue is flagged sorts with the flagged, so the dead-letter queue is never behind "Show more"
    const subsOf = (t: SidebarPlace) => mine.filter((p) => isSub(p) && p.dlqOf === t.name);
    const hot = (t: SidebarPlace) => flagged(t) || subsOf(t).some(flagged);
    const tops = mine.filter((p) => !isSub(p)).sort((a, b) => Number(hot(b)) - Number(hot(a)) || byName(a, b));
    const rows: { place: SidebarPlace; sub: boolean }[] = [];
    let shown = 0;
    for (const t of tops) {
      const subs = subsOf(t).sort(byName);
      const fits = hot(t) || rows.length < SIDEBAR_GROUP_MAX;
      rows.push({ place: t, sub: false }, ...subs.map((p) => ({ place: p, sub: true })));
      if (fits && shown === rows.length - 1 - subs.length) shown = rows.length;
    }
    return [{ kind, title, rows, shown }];
  });
}

export function Sidebar({
  home = "/", groups, queues, places, top, foot, account,
}: {
  /** Where the wordmark goes. */
  home?: string;
  /** The page links, in groups with a rule between them. */
  groups: SidebarItem[][];
  /** The queues, each linking to its page; leave it out for no Queues section. */
  queues?: SidebarQueue[];
  /** The queues, topics and streams, in groups by kind (QV-922 §4); it takes the place of `queues`. */
  places?: SidebarPlace[];
  top?: ReactNode;
  foot?: ReactNode;
  account?: ReactNode;
}) {
  const { theme, setTheme } = useAppTheme();
  const { Link, path } = useNav();
  const isOn = (item: SidebarItem) => item.on ?? (path === item.href || (item.href !== "/" && path.startsWith(`${item.href}/`)));
  const toggle = theme === "night" ? "Switch to the light theme" : "Switch to the dark theme";
  const [open, setOpen] = useState(false);
  // a new page closes the drawer
  useEffect(() => setOpen(false), [path]);
  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => { if (e.key === "Escape") setOpen(false); };
    // the page under the drawer stays put while it is open
    const was = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    // a window grown past phone width shows the sidebar in place, so the drawer is closed
    const wide = window.matchMedia("(min-width: 48rem)");
    const onWide = () => { if (wide.matches) setOpen(false); };
    window.addEventListener("keydown", onKey);
    wide.addEventListener("change", onWide);
    return () => {
      window.removeEventListener("keydown", onKey);
      wide.removeEventListener("change", onWide);
      document.body.style.overflow = was;
    };
  }, [open]);
  // a link to the page already shown changes no path, so a click on any link closes it too
  const onNavClick = (e: MouseEvent) => { if ((e.target as Element).closest?.("a")) setOpen(false); };
  const list = places ?? queues;
  const logo = <Link href={home}><Logo tone={theme === "night" ? "sky" : "day"} /></Link>;
  return (
    <>
      <div data-app-sidebar="" className="flex h-12 shrink-0 items-center gap-2 border-b border-line bg-sunken/60 px-2 md:hidden">
        <button
          type="button"
          onClick={() => setOpen(true)}
          aria-label="Open the menu"
          aria-expanded={open}
          aria-controls="app-sidebar"
          className="grid size-9 place-items-center rounded-md text-ink-2 hover:bg-surface/70 hover:text-ink"
        >
          <Menu size={18} />
        </button>
        {logo}
      </div>
      {open && <div aria-hidden className="fixed inset-0 z-40 bg-black/50 md:hidden" onClick={() => setOpen(false)} />}
      <aside
        id="app-sidebar"
        data-app-sidebar=""
        data-open={open || undefined}
        onClick={onNavClick}
        className={`fixed inset-y-0 left-0 z-50 flex h-dvh w-72 max-w-[85vw] shrink-0 flex-col border-r border-line bg-sunken transition-[transform,visibility] duration-200 md:sticky md:top-0 md:z-auto md:h-screen md:w-60 md:translate-x-0 md:bg-sunken/60 md:visible ${
          open ? "translate-x-0 shadow-xl" : "invisible -translate-x-full"
        }`}
      >
        <div className="flex h-14 items-center px-4">
          {logo}
          <button
            type="button"
            onClick={() => setOpen(false)}
            aria-label="Close the menu"
            className="ml-auto grid size-9 place-items-center rounded-md text-ink-3 hover:bg-surface/70 hover:text-ink md:hidden"
          >
            <X size={18} />
          </button>
        </div>
        {top}
        <nav className="mt-4 grid gap-0.5 px-2 text-sm">
          {groups.map((group, i) => [
            i > 0 && <div key={`rule-${i}`} className="mx-2.5 my-2 h-px bg-line" />,
            ...group.map((item) => (
              item.action || item.below ? (
                <div key={item.href} className="relative grid gap-0.5">
                  <SidebarLink item={item} on={isOn(item)} />
                  {item.action}
                  {item.below}
                </div>
              ) : <SidebarLink key={item.href} item={item} on={isOn(item)} />
            )),
          ])}
        </nav>
        {list && (list.length === 0 ? (
          <>
            <div className="mt-6 px-5 text-xs font-medium text-ink-3">Queues</div>
            <p className="mt-2 px-5 text-xs leading-relaxed text-ink-3">None yet. A queue appears when a service reports a call on it.</p>
          </>
        ) : (
          <div className="mt-2 grid min-h-0 content-start gap-0.5 overflow-y-auto pb-2">
            {sidebarGroups(list).map((g) => <SidebarGroup key={g.kind} group={g} />)}
          </div>
        ))}
        <div className="mt-auto grid gap-2 p-3">
          {foot}
          <div className="flex items-center gap-2 rounded-lg px-2.5 py-1.5">
            {account}
            <Tooltip content={toggle} className={`${account ? "" : "ml-auto "}inline-flex`}>
              <button
                type="button"
                onClick={() => setTheme(theme === "night" ? "day" : "night")}
                aria-label={toggle}
                className="rounded-md p-1.5 text-ink-3 hover:bg-surface/70 hover:text-ink"
              >
                {theme === "night" ? <Sun size={15} /> : <Moon size={15} />}
              </button>
            </Tooltip>
          </div>
        </div>
      </aside>
    </>
  );
}

function SidebarLink({ item: { href, label, icon: Icon, badge }, on }: { item: SidebarItem; on: boolean }) {
  const { Link } = useNav();
  return (
    <Link
      href={href}
      aria-current={on ? "page" : undefined}
      className={`flex items-center gap-2.5 rounded-md px-2.5 py-1.5 ${
        on ? "bg-surface font-medium text-ink shadow-sm ring-1 ring-line" : "text-ink-2 hover:bg-surface/70 hover:text-ink"
      }`}
    >
      <Icon size={16} strokeWidth={on ? 2.25 : 1.9} className={on ? "text-accent" : ""} />
      {label}
      {!!badge && <span className="ml-auto rounded-full bg-serious-soft px-1.5 font-mono text-micro font-medium text-serious-text">{badge}</span>}
    </Link>
  );
}

function SidebarGroup({ group }: { group: ReturnType<typeof sidebarGroups>[number] }) {
  const { Link } = useNav();
  const [all, setAll] = useState(false);
  const rows = all ? group.rows : group.rows.slice(0, group.shown);
  const more = group.rows.length - group.shown;
  return (
    <section aria-label={group.title}>
      <div className="mt-4 px-5 text-xs font-medium text-ink-3">{group.title}</div>
      <div className="mt-2 grid gap-0.5 px-2 text-caption">
        {rows.map(({ place: p, sub }) => (
          <Link key={`${p.kind ?? "queue"}:${p.name}`} href={p.href} className={`flex items-center gap-2 rounded-md py-1 pr-2.5 text-ink-2 hover:bg-surface/70 hover:text-ink max-md:min-h-11 ${sub ? "pl-7" : "pl-2.5"}`}>
            {!sub && <KindIcon kind={p.kind ?? "queue"} size={13} />}
            {sub ? <Tooltip content={`Dead-letter queue of ${p.dlqOf}`} className="truncate">{p.name}</Tooltip> : <span className="truncate">{p.name}</span>}
            {p.health && (
              <Tooltip content={p.why || undefined} className="ml-auto inline-flex shrink-0">
                <span
                  className={`size-1.5 rounded-full ${p.health === "good" ? "bg-good" : p.health === "warning" ? "bg-warning" : "bg-critical"}`}
                  aria-label={p.why ? `${p.health}: ${p.why}` : p.health}
                />
              </Tooltip>
            )}
          </Link>
        ))}
        {more > 0 && (
          <button type="button" onClick={() => setAll((v) => !v)} aria-expanded={all} className="rounded-md px-2.5 py-1 text-left text-ink-3 hover:bg-surface/70 hover:text-ink max-md:min-h-11">
            {all ? "Show fewer" : `Show ${more} more`}
          </button>
        )}
      </div>
    </section>
  );
}
