/*
  A topic's page at /topic?name=<topic> and a stream's at /stream?name=<stream> (QV-922 design §6–§9), drawn with the
  shared PlacePage (@trailbeam/ui/design) in the shell's frame, as the queue page is (queue.tsx). The URL state is the
  queue page's: range=<preset> or from=<ms>&to=<ms>, sel=<from>-<to>, split=version, and at=<account>:<region>.

  They read GET /api/topics/{topic}/series or GET /api/streams/{stream}/series (QV-924), /api/flows for the place's
  flow, and /api/causes for why deliveries or records didn't finish. A server from before QV-924 has no series for a
  topic or stream: the page is then drawn from the flow alone, and says it has no charts in the range.
*/
import { useEffect, useState } from "react";
import {
  atOfKey, fromStreamSeries, fromTopicSeries, placeKeyOf, queueQuery, queueWindow, readQueueUrl, redirectOf, utc,
  type Flow, type OtherPlace, type FlowsResponse, type PlaceCause, type PlaceKind, type PlacePageData, type QueueUrl, type StreamSeriesResponse, type TopicSeriesResponse,
} from "../src/index.ts";
import { PlacePage, TopBar, type PlaceHrefs } from "../src/design/index.ts";
import { TimePicker } from "../src/explorer/index.ts";
import { flowKind, type TimeRange } from "../src/model/index.ts";
import type { CausePage } from "../src/causes/types.ts";
import { ApiError, getHealth, getJSON, messageHref } from "./chrome.tsx";
import { eventsHref } from "./events.tsx";
import { ShellFrame, ShellSearch, shellOtherHref, shellQueueHref } from "./frame.tsx";
import { issuesHref } from "./issues.tsx";
import { daysText, queueRangeOfTime, queueTime, retentionMs } from "./queue.tsx";

type Kind = "topic" | "stream";
const PATH: Record<Kind, string> = { topic: "/topic", stream: "/stream" };
const API: Record<Kind, string> = { topic: "topics", stream: "streams" };

/** A topic's or stream's page on this server, at the URL state given (QV-922 §6). */
export const placeHref = (kind: Kind, u: Partial<QueueUrl> & { name: string }) => `${PATH[kind]}?${queueQuery(u)}`;

type Loaded =
  | { kind: "loading" }
  | { kind: "ok"; data: PlacePageData }
  /* nothing of this kind has the name; `others`: the places of other kinds that have it, when not exactly one (that one is gone to) */
  | { kind: "unknown"; others: OtherPlace[] }
  /* more than one of this kind has the name, in different accounts or regions: which one? */
  | { kind: "ambiguous"; flows: Flow[] }
  | { kind: "error"; message: string };

const atOf = (f: Pick<Flow, "account" | "region">) => (f.account ? `${f.account}:${f.region ?? ""}` : null);

/** The flow for a place: by key, else by name and kind when one flow has them. */
function flowOf(flows: Flow[], kind: Kind, name: string, key?: string): Flow | null {
  const byKey = key ? flows.find((f) => f.key === key) : undefined;
  if (byKey) return byKey;
  const named = flows.filter((f) => f.name === name && flowKind(f) === kind);
  return named.length === 1 ? named[0] : null;
}

/** /api/causes's groups for this topic or stream, as the page's cause rows (QV-919: a delivery's source is its topic, a record's its stream). */
const causesOf = (page: CausePage | null, name: string): PlaceCause[] | null => (page
  ? page.groups.filter((g) => g.queue === name).map((g) => ({ id: g.id, label: g.label, why: g.why, n: g.count, lastMs: g.lastMs, inferred: g.inferred, href: issuesHref({ age: null, range: null }, name, g.id) }))
  : null);

function Picker({ kind, u }: { kind: Kind; u: QueueUrl }) {
  const go = (t: TimeRange) => location.assign(placeHref(kind, { name: u.name, at: u.at, split: u.split, range: queueRangeOfTime(t) }));
  return <TimePicker time={queueTime(u.range, Date.now())} setTime={go} now={Date.now()} />;
}

function PlaceShellPage({ kind }: { kind: Kind }) {
  const params = new URLSearchParams(location.search);
  const u0 = readQueueUrl((k) => params.get(k));
  const [sel, setSel] = useState(u0.sel);
  const [split, setSplit] = useState(u0.split);
  const [state, setState] = useState<Loaded>({ kind: "loading" });
  const [keptMs, setKeptMs] = useState<number | null | undefined>(undefined);
  const [tick, setTick] = useState(0);
  const u: QueueUrl = { ...u0, sel, split };
  const write = (next: Partial<QueueUrl>) => history.replaceState(history.state, "", placeHref(kind, { ...u, ...next }));

  useEffect(() => {
    document.title = `${u0.name || (kind === "topic" ? "Topic" : "Stream")}, Trailbeam`;
    getHealth(5000).then((h) => setKeptMs(retentionMs(h.config?.retention?.default)), () => setKeptMs(null));
  }, []);

  useEffect(() => {
    if (!u0.name || keptMs === undefined) return;
    let live = true;
    const now = Date.now();
    const w = queueWindow(u0.range, now);
    const kept = keptMs !== null ? now - keptMs : null;
    const fromMs = kept !== null && w.fromMs < kept ? kept : w.fromMs;
    const win = `from_ms=${fromMs}&to_ms=${w.toMs}`;
    const causes = getJSON<CausePage>(`/api/causes?${new URLSearchParams({ queue: u0.name, limit: "1" })}`).catch(() => null);
    (async () => {
      const flows = (await getJSON<FlowsResponse>(`/api/flows?${win}`).catch(() => null))?.flows ?? [];
      const named = flows.filter((f) => f.name === u0.name && flowKind(f) === kind);
      // asked by key (QV-922 §6): a topic whose subscribers are all queues has no events under its name, so the server
      // finds it by its key only; `at` in the URL, or the one flow of this kind with the name, gives the key
      const known = placeKeyOf(kind, u0.name, u0.at);
      if (!known && named.length > 1) return live && setState({ kind: "ambiguous", flows: named });
      const asked = known ?? named[0]?.key ?? u0.name;
      // a server before QV-924 answers 404 for the series: the flow alone draws the page
      const s = await getJSON<TopicSeriesResponse | StreamSeriesResponse>(`/api/${API[kind]}/${encodeURIComponent(asked)}/series?${win}&split=version`)
        .catch((e: Error) => { if (e instanceof ApiError && (e.status === 404 || e.status === 501)) return null; throw e; });
      if (!live) return;
      const key = s ? (kind === "topic" ? (s as TopicSeriesResponse).topic.key : (s as StreamSeriesResponse).stream.key) : asked;
      const flow = flowOf(flows, kind, u0.name, key);
      // an old link to a name only another kind has: go there (replace, not push), by the rule agreed with QV-924
      const go = s && !flow ? redirectOf(s) : null;
      if (go) return location.replace(shellOtherHref(go));
      if (!flow && (!s || s.found === false)) return setState({ kind: "unknown", others: s?.others ?? [] });
      const window = { fromMs, toMs: w.toMs, stepS: w.stepS, endsNow: w.endsNow };
      const rows = causesOf(await causes, u0.name);
      if (!live) return;
      const data: PlacePageData = kind === "topic"
        ? fromTopicSeries({ series: s as TopicSeriesResponse | null, flow, name: u0.name, window, causes: rows })
        : fromStreamSeries({ series: s as StreamSeriesResponse | null, flow, name: u0.name, window, causes: rows });
      setState({ kind: "ok", data });
    })().catch(async (e: Error) => {
      if (!live) return;
      // more than one of this kind has the name (two accounts): list them, as the queue page does
      if (e instanceof ApiError && e.status === 400 && /more than one/.test(e.message)) {
        const ever = await getJSON<FlowsResponse>(`/api/flows?since_s=${400 * 86_400}`).catch(() => null);
        return live && setState({ kind: "ambiguous", flows: (ever?.flows ?? []).filter((f) => f.name === u0.name && flowKind(f) === kind) });
      }
      setState({ kind: "error", message: e.message });
    });
    return () => { live = false; };
  }, [tick, keptMs]);

  if (!u0.name) {
    return (
      <ShellFrame path={PATH[kind]}>
        <TopBar search={<ShellSearch />} />
        <p className="px-8 pt-6 text-sm text-ink-2">Choose a {kind} from the <a className="text-brand hover:underline" href="/overview">Overview</a>.</p>
      </ShellFrame>
    );
  }
  if (state.kind === "unknown") {
    return (
      <ShellFrame path={PATH[kind]}>
        <TopBar search={<ShellSearch />} />
        <div className="px-8 pt-5 pb-12">
          <nav aria-label="Breadcrumb" className="text-sm text-ink-3"><a href="/overview" className="hover:text-ink">Overview</a></nav>
          <h1 className="mt-3 break-all font-serif text-title-sm text-ink">{u0.name}</h1>
          <p className="mt-2 max-w-[78ch] text-sm leading-relaxed text-ink-2">
            No service has reported a {kind === "topic" ? "publish to or delivery from" : "put to or attempt on"} a {kind} called <span className="font-mono text-caption text-ink">{u0.name}</span>.
            {" "}<a className="text-brand hover:underline" href="/overview">See every queue, topic and stream on the Overview</a>
          </p>
          {state.others.length > 0 && (
            <ul className="mt-3 space-y-1 text-sm text-ink-2">
              {state.others.map((o) => (
                <li key={o.key}>There is a {o.kind} called <a className="text-brand hover:underline" href={shellOtherHref(o)}>{o.name}</a>{o.kind !== "stream" && atOfKey(o.kind, o.key) ? <>, in <span className="font-mono text-caption">{atOfKey(o.kind, o.key)!.replace(":", " ")}</span></> : null}.</li>
              ))}
            </ul>
          )}
        </div>
      </ShellFrame>
    );
  }

  if (state.kind === "ambiguous") {
    return (
      <ShellFrame path={PATH[kind]}>
        <TopBar search={<ShellSearch />} />
        <div className="px-8 pt-5 pb-12">
          <nav aria-label="Breadcrumb" className="text-sm text-ink-3"><a href="/overview" className="hover:text-ink">Overview</a></nav>
          <h1 className="mt-3 break-all font-serif text-title-sm text-ink">{u0.name}</h1>
          <p className="mt-2 text-sm text-ink-2">More than one {kind} is called <span className="font-mono text-caption text-ink">{u0.name}</span>. Which one?</p>
          <ul className="mt-4 overflow-hidden rounded-card border border-line bg-surface shadow-card">
            {state.flows.map((f) => (
              <li key={f.key} className="border-b border-line last:border-b-0">
                <a className="flex flex-wrap items-baseline gap-x-4 gap-y-1 px-4 py-2.5 text-sm hover:bg-sunken" href={placeHref(kind, { name: f.name, at: atOf(f), range: u0.range })}>
                  <span className="text-ink-3">Account <span className="font-mono text-caption text-brand">{f.account ?? "none"}</span></span>
                  <span className="text-ink-3">Region <span className="font-mono text-caption text-brand">{f.region ?? "none"}</span></span>
                  <span className="ml-auto text-xs text-ink-3">Last seen <span className="font-mono text-caption">{utc(f.lastSeen, { date: true })}</span> UTC</span>
                </a>
              </li>
            ))}
          </ul>
        </div>
      </ShellFrame>
    );
  }

  const now = Date.now();
  const clipped = keptMs != null && queueWindow(u0.range, now).fromMs < now - keptMs;
  const rangeNote = keptMs == null ? null : clipped ? `Spans before ${utc(now - keptMs, { date: true })} UTC aren't kept on this server.` : `Kept for ${daysText(keptMs)} on this server`;
  // the JSON by the place's key, as the page asked for it
  const d = state.kind === "ok" ? state.data : null;
  const shownKey = d && "topic" in d ? d.topic.key : d && "stream" in d ? d.stream.key : null;
  const json = `/api/${API[kind]}/${encodeURIComponent(shownKey ?? u0.name)}/series`;
  const href: PlaceHrefs = {
    overview: "/overview",
    queue: (name) => shellQueueHref(name),
    events: (query) => eventsHref(query, queueTime(u.range, Date.now())),
    issues: (place) => issuesHref({ age: null, range: null }, place),
    message: messageHref,
    // this server's message lists take a queue and a window, and no sort or state: only "Published" and "Put" work (QV-360 §6)
    messages: ({ place, fromMs, toMs, view }) => (view === "published" || view === "put" ? `/?queue=${encodeURIComponent(place)}&from_ms=${fromMs}&to_ms=${toMs - 1}` : null),
    range: (preset) => placeHref(kind, { name: u.name, at: u.at, split: u.split, range: { kind: "preset", preset } }),
  };
  return (
    <ShellFrame path={PATH[kind]}>
      <PlacePage
        kind={kind as PlaceKind}
        name={u0.name}
        data={state.kind === "ok" ? state.data : null}
        error={state.kind === "error" ? state.message : null}
        onRetry={() => { setState({ kind: "loading" }); setTick((t) => t + 1); }}
        placeHref={href}
        picker={<Picker kind={kind} u={u} />}
        rangeNote={rangeNote}
        sel={sel}
        onSelect={(s) => { setSel(s); write({ sel: s }); }}
        split={split}
        onSplit={(on) => { setSplit(on); write({ split: on }); }}
        search={<ShellSearch />}
        footer={<>Times are in UTC. The same data as JSON: <a className="font-mono text-caption text-brand hover:underline" href={json}>{json}</a></>}
      />
    </ShellFrame>
  );
}

export const TopicShellPage = () => <PlaceShellPage kind="topic" />;
export const StreamShellPage = () => <PlaceShellPage kind="stream" />;
