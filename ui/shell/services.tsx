/*
  The Services page at /services (QV-816), in the shell's frame (frame.tsx): the shared ServicesList from
  GET /api/services, for the page's one time range. A service that sent spans in the range before and none in this
  one is listed as gone quiet, with a warning above the list: after a deploy that drops the Trailbeam package or its
  settings, the spans stop and nothing else says so. The URL is the page's state, as on every page with a range:
    range=1h|4h|1d|...   a range that ends now (a day when the URL names none)
    from, to             a fixed range (ISO 8601 in UTC, or Unix milliseconds)
*/
import { useEffect, useState } from "react";
import { cappedText, servicesOf, type ServicesAnswer } from "../src/index.ts";
import { PageHeader, Problem, ServicesList } from "../src/design/index.ts";
import { TimePicker } from "../src/explorer/index.ts";
import { rangeFromParams, withRange, type TimeRange } from "../src/model/index.ts";
import { getJSON } from "./chrome.tsx";
import { ShellFrame, ShellSearch } from "./frame.tsx";

/** The range the page opens on when its URL names none: a day, so a service that stopped yesterday shows. */
export const DEFAULT_SERVICES_RANGE = "1d";

export const servicesTime = (search: string, now: number): TimeRange => {
  const p = new URLSearchParams(search);
  return rangeFromParams((k) => p.get(k), now, DEFAULT_SERVICES_RANGE);
};

/** GET /api/services' query for [from, to): its window includes both ends. */
export const servicesQuery = (t: Pick<TimeRange, "from" | "to">) => `from_ms=${Math.floor(t.from)}&to_ms=${Math.ceil(t.to) - 1}`;

export const servicesHref = (t: TimeRange) => withRange("/services", t, true);

type State = { kind: "loading" } | { kind: "error"; message: string } | { kind: "ok"; answer: ServicesAnswer; at: number };

const A = "text-brand hover:underline";

export function ServicesPage() {
  const [time, setTime] = useState<TimeRange>(() => servicesTime(location.search, Date.now()));
  const [state, setState] = useState<State>({ kind: "loading" });
  const link = servicesHref(time);
  useEffect(() => {
    if (`${location.pathname}${location.search}` !== link) history.replaceState(history.state, "", link);
  }, [link]);
  useEffect(() => {
    document.title = "Services, Trailbeam";
    let live = true;
    setState({ kind: "loading" });
    getJSON<ServicesAnswer>(`/api/services?${servicesQuery(time)}`).then(
      (answer) => { if (live) setState({ kind: "ok", answer, at: Date.now() }); },
      (e: Error) => { if (live) setState({ kind: "error", message: e.message }); },
    );
    return () => { live = false; };
  }, [time.from, time.to]);
  const json = `/api/services?${servicesQuery(time)}`;
  return (
    <ShellFrame path="/services">
      <PageHeader title="Services" subtitle="The services that send this server spans, and when each last did." search={<ShellSearch />}
        actions={<TimePicker time={time} setTime={setTime} now={Date.now()} />} />
      <div className="grid max-w-5xl gap-4 px-8 pb-16 max-md:px-4">
        {state.kind === "loading" && <p className="text-sm text-ink-3">Loading the services</p>}
        {state.kind === "error" && <Problem>Couldn&rsquo;t read the services: {state.message}</Problem>}
        {state.kind === "ok" && (
          <>
            <ServicesList rows={servicesOf(state.answer, state.at)} now={state.at} spansWord="spans in this range"
              empty={<>No service has sent a span in this range or the one before it. A service appears here when its first span arrives, under the name in <span className="font-mono text-caption">OTEL_SERVICE_NAME</span>.</>} />
            {cappedText(state.answer) && <p className="text-xs text-ink-3">{cappedText(state.answer)}</p>}
            <p className="text-xs text-ink-3">The same data as JSON: <a className={`font-mono ${A}`} href={json}>/api/services</a></p>
          </>
        )}
      </div>
    </ShellFrame>
  );
}
