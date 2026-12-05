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
  fromStreamSeries, fromTopicSeries, queueQuery, queueWindow, readQueueUrl, utc,
  type Flow, type FlowsResponse, type PlaceCause, type PlaceKind, type PlacePageData, type QueueUrl, type StreamSeriesResponse, type TopicSeriesResponse,
} from "../src/index.ts";
import { PlacePage, TopBar, type PlaceHrefs } from "../src/design/index.ts";
import { TimePicker } from "../src/explorer/index.ts";
import { flowKind, type TimeRange } from "../src/model/index.ts";
import type { CausePage } from "../src/causes/types.ts";
import { ApiError, getHealth, getJSON, messageHref } from "./chrome.tsx";
import { eventsHref } from "./events.tsx";
import { ShellFrame, ShellSearch, shellQueueHref } from "./frame.tsx";
import { issuesHref } from "./issues.tsx";
import { daysText, queueRangeOfTime, queueTime, retentionMs } from "./queue.tsx";

type Kind = "topic" | "stream";
const PATH: Record<Kind, string> = { topic: "/topic", stream: "/stream" };
const API: Record<Kind, string> = { topic: "topics", stream: "streams" };

/** A topic's or stream's page on this server, at the URL state given (QV-922 §6). */
export const placeHref = (kind: Kind, u: Partial<QueueUrl> & { name: string }) => `${PATH[kind]}?${queueQuery(u)}`;

type Loaded = { kind: "loading" } | { kind: "ok"; data: PlacePageData } | { kind: "unknown" } | { kind: "error"; message: string };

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
    const asked = u0.at && kind === "topic" ? `sns://topic/${u0.at.split(":")[0]}/${u0.at.split(":")[1] ?? ""}/${u0.name}` : u0.name;
    const win = `from_ms=${fromMs}&to_ms=${w.toMs}`;
    // a server before QV-924 answers 404 for the series: the flow alone draws the page
    const series = getJSON<TopicSeriesResponse | StreamSeriesResponse>(`/api/${API[kind]}/${encodeURIComponent(asked)}/series?${win}&split=version`)
      .catch((e: Error) => { if (e instanceof ApiError && (e.status === 404 || e.status === 501)) return null; throw e; });
    Promise.all([
      series,
      getJSON<FlowsResponse>(`/api/flows?${win}`).catch(() => null),
      getJSON<CausePage>(`/api/causes?${new URLSearchParams({ queue: u0.name, limit: "1" })}`).catch(() => null),
    ]).then(([s, flows, causes]) => {
      if (!live) return;
      if (s && s.found === false) {
        // an old link to a name only another kind has: go there (replace, not push), as the queue page does (§6)
        const other = s.others?.[0];
        if (other) return location.replace(other.kind === "queue" ? shellQueueHref(other.name) : placeHref(other.kind, { name: other.name }));
        return setState({ kind: "unknown" });
      }
      const flow = flowOf(flows?.flows ?? [], kind, u0.name, s ? (kind === "topic" ? (s as TopicSeriesResponse).topic.key : (s as StreamSeriesResponse).stream.key) : undefined);
      if (!s && !flow) return setState({ kind: "unknown" });
      const window = { fromMs, toMs: w.toMs, stepS: w.stepS, endsNow: w.endsNow };
      const rows = causesOf(causes, u0.name);
      const data: PlacePageData = kind === "topic"
        ? fromTopicSeries({ series: s as TopicSeriesResponse | null, flow, name: u0.name, window, causes: rows })
        : fromStreamSeries({ series: s as StreamSeriesResponse | null, flow, name: u0.name, window, causes: rows });
      setState({ kind: "ok", data });
    }).catch((e: Error) => { if (live) setState({ kind: "error", message: e.message }); });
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
        </div>
      </ShellFrame>
    );
  }

  const now = Date.now();
  const clipped = keptMs != null && queueWindow(u0.range, now).fromMs < now - keptMs;
  const rangeNote = keptMs == null ? null : clipped ? `Spans before ${utc(now - keptMs, { date: true })} UTC aren't kept on this server.` : `Kept for ${daysText(keptMs)} on this server`;
  const json = `/api/${API[kind]}/${encodeURIComponent(u0.name)}/series`;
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
