"use client";

import { UiLink } from "../design/nav.tsx";
import { FILTERS, FILTER_LABEL, notesText, regressionText, withStatus, type Filter, type People, type Triage } from "../model/triage.ts";
import { TriageTag } from "./TriageTag.tsx";

/*
  The Issues list's triage parts besides the menu (QV-393 design §4.1, §4.4), moved from the hosted app's Issues
  page (QV-833): the status filters, toggle links kept in the link as ?status=, and what a row says of its triage
  beside its title (the tag, the regression line, how many notes).
*/
export function StatusFilters({ href, filter, count }: { href: string; filter: Filter; count: (f: Filter) => number }) {
  return (
    <nav aria-label="Which issues" className="flex flex-wrap items-center rounded-lg border border-line-strong bg-surface p-1 text-[13px] md:inline-flex md:h-10 md:flex-nowrap">
      {FILTERS.map((f) => (
        <UiLink key={f} href={withStatus(href, f)} aria-current={f === filter ? "page" : undefined}
          className={`rounded-md px-2.5 py-1 whitespace-nowrap ${f === filter ? "bg-sunken font-medium text-ink" : "text-ink-2 hover:text-ink"}`}>
          {FILTER_LABEL[f]} <span className="font-mono text-caption tabular-nums text-ink-3">{count(f)}</span>
        </UiLink>
      ))}
    </nav>
  );
}

/** A row's triage beside its title: "Regressed", then "Regressed 14:02: 4 new failures, seen in 1.4.4. 2 notes." */
export function TriageRowTag({ t, people, now }: { t: Triage; people: People; now: number }) {
  const note = [regressionText(t, people, now), t.notes > 0 ? `${notesText(t.notes)}.` : ""].filter(Boolean).join(" ");
  return <span className="contents"><TriageTag t={t} now={now} />{note && <span className="shrink-0 whitespace-nowrap">{note}</span>}</span>;
}

/** What an empty list says, under each status filter. */
export const TRIAGE_EMPTY: Record<Filter, { title: string; body: string }> = {
  open: { title: "No open issues", body: "Every message your services reported was deleted, or is too recent to call. Resolved and ignored issues are under their own filters." },
  mine: { title: "No open issue is assigned to you", body: "Issues someone assigns to you are listed here." },
  unassigned: { title: "Every open issue has someone on it", body: "Open issues nobody is assigned to are listed here." },
  resolved: { title: "No resolved issues", body: "An issue you resolve is listed here until one of its messages fails again." },
  ignored: { title: "No ignored issues", body: "An issue you ignore is listed here until its ignore ends." },
  all: { title: "No issues", body: "Every message your services reported was deleted, or is too recent to call." },
};
