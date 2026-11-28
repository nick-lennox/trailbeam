"use client";

/*
  The Services list (QV-816), shared by the open-source Services page (shell/services.tsx) and the hosted
  Connections page: each service, the line about it and its service.version, its state, its last span and its
  spans. A warning above the list names a service gone quiet. The rows' shape and words are in model.ts.
*/
import type { ReactNode } from "react";
import { Card } from "../design/Card.tsx";
import { Caution, StateMark } from "../design/Settings.tsx";
import { SERVICE_STATE, agoText, goneQuietWarning, type ServiceRow } from "./model.ts";

export type ServicesListProps = {
  rows: ServiceRow[];
  now: number;
  /** what the spans figure counts: "spans" ever (the hosted app), or "spans in this range" */
  spansWord?: string;
  /** shown in the card when there are no rows */
  empty?: ReactNode;
};

export function ServicesList({ rows, now, spansWord = "spans", empty }: ServicesListProps) {
  const warning = goneQuietWarning(rows);
  return (
    <div className="grid gap-3">
      {/* the name is its own isolated, breakable span: a long one wraps instead of widening the page, and a
          right-to-left override in it stays inside it (QV-862) */}
      {warning && (
        <Caution>
          {warning.name === null ? warning.who : <bdi className="break-all font-medium">{warning.name}</bdi>}{warning.rest}
        </Caution>
      )}
      <Card>
        {rows.length === 0 ? (
          <div className="px-5 py-4 text-sm text-ink-2">{empty ?? "No service has sent a span in this range."}</div>
        ) : (
          <ul className="divide-y divide-line">
            {rows.map((s) => {
              const st = SERVICE_STATE[s.state];
              return (
                <li key={s.name} className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-x-6 gap-y-1 px-5 py-3.5 md:grid-cols-[minmax(0,1fr)_9rem_11rem_11rem]">
                  <div className="min-w-0">
                    <div className="truncate font-medium text-ink">{s.name}</div>
                    {s.about && <div className="mt-0.5 truncate text-xs text-ink-3">{s.about}</div>}
                    {s.version !== undefined && (
                      <div className="mt-0.5 truncate text-xs text-ink-3">
                        {s.version === null ? "No service.version" : <>Version <span className="font-mono text-ink-2">{s.version}</span></>}
                      </div>
                    )}
                    {/* below md the last span and spans columns are hidden, so they are one more line here (QV-853) */}
                    <div className="mt-0.5 text-xs text-ink-3 md:hidden">
                      Last span <span className="text-ink-2">{agoText(s.lastSpanMs, now)}</span>,{" "}
                      {s.state === "gone_quiet" ? <>no {spansWord}</> : <><span className="font-mono text-ink-2">{s.spans.toLocaleString("en-US")}</span> {spansWord}</>}
                    </div>
                  </div>
                  <StateMark tone={st.tone} note={st.note}>{st.word}</StateMark>
                  <div className="hidden text-xs text-ink-3 md:block">Last span <span className="text-ink-2">{agoText(s.lastSpanMs, now)}</span></div>
                  <div className="hidden text-right text-xs text-ink-3 md:block">
                    {s.state === "gone_quiet" ? <>No {spansWord}</> : <><span className="font-mono text-sm text-ink">{s.spans.toLocaleString("en-US")}</span> {spansWord}</>}
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </Card>
    </div>
  );
}
