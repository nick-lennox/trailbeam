"use client";

/*
  The place page (QV-922 design §6–§9): one page for a queue, a topic or a stream, whose sections change with its
  kind. A queue is the queue page (QueuePage, QV-360) as it was. A topic (SNS) and a stream (Kinesis) get their own
  sections in their own words: what was published or put, what reached each subscription or function, what failed,
  and what Trailbeam can't see there. None of the queue's words (visibility timeout, maxReceiveCount, "Standard queue",
  the SQS console) are on a topic's or stream's page.

  The same frame as the queue page: the design system's top bar with the host's search, a breadcrumb, a serif heading
  with the verdict, figures in one grid, the charts on one time grid with a shared crosshair, each part in a panel.
  Hover notes are the Tooltip, never `title`. A client module, reached through @trailbeam/ui/design.
*/
import { useState, type ComponentType, type ReactNode } from "react";
import { UiLink, type LinkProps } from "../design/nav.tsx";
import { Tooltip } from "../design/Tooltip.tsx";
import { PlatformIcon } from "../design/icons.tsx";
import { KindIcon, KindTag } from "../now/places.tsx";
import { Chart, ChartSkeleton, Key, Tag, type ChartLine, type ChartMark, type LegendItem } from "./Chart.tsx";
import { Figures, Frame, GroupTitle, HealthMark, NUM, Panel, QueuePage, ROW, TD, TH, Words, fromTo, type Cell, type QueuePageProps } from "./QueuePage.tsx";
import { NOW_MS, collapseMarkers, fmtMs, fmtNum, fmtRate, fmtS, grid, perMin, unfinishedDeliveries, utc, type PlaceKind, type QueuePreset, type Verdict } from "./model.ts";
import {
  kinesisConsoleUrl, snsConsoleUrl, type PlaceByVersion, type PlaceCause, type PlacePageData, type PlaceRange, type PlaceVersion, type StreamPageData,
  type StreamShard, type TopicPageData, type TopicSubscriptionRow,
} from "./place.ts";
import type { QueuePageData } from "./types.ts";

export type { PlacePageData };

/** The views behind "Messages from ‹window›" on a topic or stream (QV-922 §7, §8). */
export type PlaceMessagesView = "published" | "slowest_delivery" | "failed" | "probably_dropped" | "put" | "slowest_on_stream" | "retried" | "blocking";

/** Where a topic's or stream's page links to: the host's pages. Each link that returns null is left out. */
export type PlaceHrefs = {
  /** the Overview */
  overview: string;
  /** a subscribed queue's page */
  queue: (name: string) => string;
  /** the Event explorer with a query typed in: a function on this topic, a stream's failed puts */
  events?: (query: string) => string | null;
  /** Issues filtered to this topic or stream */
  issues?: (place: string) => string | null;
  /** one message's page: the record blocking a shard */
  message?: (id: string) => string;
  /** messages Trailbeam recorded on the place in [fromMs, toMs), for one of the selected minutes' links; null drops that link */
  messages?: (o: { kind: "topic" | "stream"; place: string; fromMs: number; toMs: number; view: PlaceMessagesView }) => string | null;
  /** this page at another preset (the empty state's "past 24 hours", "past 7 days") */
  range: (preset: QueuePreset) => string;
};

export type PlacePageProps = Omit<QueuePageProps, "data" | "href"> & {
  /** which page: known before the data is (the route says it) */
  kind: PlaceKind;
  data: PlacePageData | null;
  /** the queue page's links (kind "queue") */
  href?: QueuePageProps["href"];
  /** a topic's or stream's links */
  placeHref?: PlaceHrefs;
  /** the hosted app: the blind-spot block's first sentence says Trailbeam doesn't read SNS or Kinesis for your account yet (§9) */
  hosted?: boolean;
};

const SEND = "var(--color-flow-send)";
const WAIT = "var(--color-flow-wait)";
const HANDLER = "var(--color-flow-handler)";
const LOST = "var(--color-flow-lost)";
const link = "text-brand hover:underline";
const mono = "font-mono tabular-nums";
const BAND = "text-sm leading-relaxed text-ink-2 [&>*]:max-w-[78ch]";
const prose = "max-w-[78ch] text-sm leading-relaxed text-ink-2";

const plural = (n: number, one: string, many = `${one}s`) => `${fmtNum(n)} ${n === 1 ? one : many}`;
const sum = <T,>(xs: T[], f: (x: T) => number) => xs.reduce((n, x) => n + f(x), 0);
const none = <span className="font-sans text-ink-3">none</span>;
const when = (ms: number | null) => (ms ? <span className={`${mono} text-caption text-ink-2`}>{utc(ms, { seconds: true })}</span> : none);
const vers = (vs: string[]) => (vs.length ? <span className="font-mono text-caption text-ink-2">{vs.slice(-3).join(" ")}{vs.length > 3 ? " …" : ""}</span> : none);
const fmtSec = (n: number) => (n === 0 ? "0" : fmtS(n));

/* ── shared parts ─────────────────────────────────────────────────────── */

/** The verdict's basis on hover (as the queue page's SPAN_HEALTH_NOTE): what spans alone can't see on this kind. */
const BASIS_NOTE = {
  topic: "From your services' spans only. Trailbeam can't see the topic's subscriptions, what a filter policy kept out, what SNS refused, or deliveries to subscribers without Trailbeam.",
  stream: "From your services' spans only. Trailbeam can't see the stream's shards, how far behind each consumer is (iterator age), or records from services without Trailbeam.",
};

type Base = { kind: "topic" | "stream"; name: string; arn: string | null; account: string | null; region: string | null };

function Header({ p, d, base, meta, console: consoleHref, consoleName }: { p: PlacePageProps; d: TopicPageData | StreamPageData | null; base: Base; meta: ReactNode; console: string | null; consoleName: string }) {
  const Link = p.Link ?? UiLink;
  const h: Verdict | null = d?.health ?? null;
  return (
    <header>
      <nav aria-label="Breadcrumb" className="flex flex-wrap items-center gap-1 text-sm text-ink-3">
        <Link href={p.placeHref?.overview ?? "/"} className="hover:text-ink">Overview</Link>
        <span aria-hidden>/</span>
        <span className="font-mono text-caption text-ink-2 [overflow-wrap:anywhere]">{base.name}</span>
        <KindTag>{base.kind}</KindTag>
      </nav>
      <div className="mt-3 flex flex-wrap items-start gap-4">
        <div className="min-w-0">
          <h1 className="flex items-center gap-2.5 break-all font-serif text-title-sm text-ink"><KindIcon kind={base.kind} size={20} />{base.name}</h1>
          <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1.5 text-sm text-ink-3">
            {d && (h ? (
              <>
                <HealthMark tone={h.tone} why={h.why} tip={h.figure ? `${h.why}: ${h.figure}` : undefined} />
                <Tooltip content={BASIS_NOTE[base.kind]} tabIndex={0} className="text-xs">from your services&rsquo; spans only</Tooltip>
                {h.inferred && <Tag inferred>inferred</Tag>}
              </>
            ) : <span className="text-xs">No verdict: no span reported on this {base.kind} in the range</span>)}
            {meta}
            {base.account && <span>Account <span className={`${mono} text-caption text-ink-2`}>{base.account}</span></span>}
            {base.region && <span>Region <span className={`${mono} text-caption text-ink-2`}>{base.region}</span></span>}
            {consoleHref && <a className={link} href={consoleHref} target="_blank" rel="noreferrer">Open in the {consoleName} console</a>}
          </div>
        </div>
        {(p.picker || p.rangeNote) && (
          <div className="ml-auto flex flex-col items-end gap-1">
            {p.picker}
            {p.rangeNote && <span className="text-xs text-ink-3">{p.rangeNote}</span>}
          </div>
        )}
      </div>
    </header>
  );
}

/** The figures of the last 5 minutes: complete buckets only, as the queue page's Now row. */
function recentOf<T extends { t: number }>(series: T[], range: PlaceRange): { rows: T[]; spanS: number } {
  const stepS = range.stepS;
  const done = (b: T) => b.t + stepS * 1000 <= range.toMs;
  const rows = stepS >= 300
    ? series.filter((b) => done(b) && b.t + 2 * stepS * 1000 > range.toMs)
    : series.filter((b) => done(b) && b.t + stepS * 1000 > range.toMs - NOW_MS);
  return { rows, spanS: stepS >= 300 ? stepS : 300 };
}
const worstOf = <T,>(series: T[], f: (b: T) => number | null) => {
  const vs = series.map(f).filter((v): v is number => v !== null);
  return vs.length ? fmtMs(Math.max(...vs)) : <Words>No data</Words>;
};

/** By-version lines for one measure: newest full strength, older fainter, labelled at the right (as the queue page's). */
function versionLines(at: ({ byVersion?: PlaceByVersion[] } | undefined)[], measure: "processed" | "p95HandlerMs", color: string, toValue: (v: number) => number): ChartLine[] {
  const first = new Map<string, number>();
  at.forEach((b, i) => b?.byVersion?.forEach((v) => { const k = v.version ?? ""; if (!first.has(k)) first.set(k, i); }));
  const order = [...first.keys()].sort((a, b) => first.get(a)! - first.get(b)!);
  const newest = order[order.length - 1];
  return order.map((k) => {
    const v = (b: { byVersion?: PlaceByVersion[] } | undefined) => b?.byVersion?.find((x) => (x.version ?? "") === k);
    return {
      key: `v:${k}`, label: k || "no version", color, endLabel: k || "no version", opacity: k === newest ? 1 : 0.45,
      values: at.map((b) => { const x = v(b)?.[measure]; return x === undefined || x === null ? null : toValue(x); }),
      dots: measure === "processed" ? undefined : at.map((b) => { const x = v(b); return !!x && x.handlerSamples < 20; }),
    };
  });
}

function common(range: PlaceRange, versions: PlaceVersion[], p: PlacePageProps, hover: number | null, setHover: (i: number | null) => void) {
  const times = grid(range.fromMs, range.toMs, range.stepS);
  const markers = collapseMarkers(versions, range.fromMs, range.toMs).map((g) => ({
    t: g.t,
    label: g.items.length === 1 ? `${g.items[0].service} ${g.items[0].version}` : `${g.items.length} deploys`,
    title: g.items.map((m) => `${m.service} ${m.version} at ${utc(m.firstMs)} UTC`).join("\n"),
  }));
  const markerLegend: LegendItem[] = markers.length ? [{ label: "new version", color: "var(--color-ink-3)", shape: "marker" }] : [];
  return {
    times, markerLegend,
    props: { times, stepS: range.stepS, hover, onHover: setHover, sel: p.sel, onSelect: p.onSelect, inProgress: range.endsNow, markers, summary: `${fromTo(range.fromMs, range.toMs)} UTC` },
  };
}

/** The charts' group: its title, the By version switch, and the loading, failed and empty states. */
function SpanGroup({ p, d, titles, children, word }: { p: PlacePageProps; d: TopicPageData | StreamPageData | null; titles: string[]; children: ReactNode; word: string }) {
  const Link = p.Link ?? UiLink;
  const hasVersions = !!d?.series.some((b) => b.byVersion?.some((v) => v.version !== null));
  return (
    <section className="grid gap-3" aria-label="From your services' spans">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <GroupTitle>From your services&rsquo; spans</GroupTitle>
        {hasVersions && (
          <label className="inline-flex items-center gap-2 text-sm text-ink-2">
            <input type="checkbox" className="accent-brand" checked={p.split} onChange={(e) => p.onSplit(e.target.checked)} /> By version
          </label>
        )}
      </div>
      {p.error ? (
        <p className={prose} role="alert">Couldn&rsquo;t load this {p.kind}&rsquo;s spans: {p.error}{p.onRetry && <> <button type="button" onClick={p.onRetry} className={link}>Try again</button></>}</p>
      ) : !d ? (
        <div className="grid gap-3 lg:grid-cols-2">{titles.map((t) => <ChartSkeleton key={t} title={t} />)}</div>
      ) : d.seriesMissing ? (
        <p className={`rounded-card border border-line bg-surface px-4 py-3 shadow-card ${BAND}`}>
          This server has no charts for {p.kind}s yet. The figures below are the Overview&rsquo;s, for the same range.
        </p>
      ) : d.series.length === 0 ? (
        <p className={`rounded-card border border-line bg-surface px-4 py-3 shadow-card ${BAND}`}>
          No {word} on <span className={`${mono} text-caption text-ink`}>{p.name}</span> from {utc(d.range.fromMs, { date: true })} to {utc(d.range.toMs, { date: true })} UTC.
          {p.placeHref && <>{" "}Try the <Link href={p.placeHref.range("1d")} className={link}>past 24 hours</Link> or the <Link href={p.placeHref.range("7d")} className={link}>past 7 days</Link>.</>}
        </p>
      ) : children}
    </section>
  );
}

/** "Messages from ‹window›": the links behind the selected minutes. */
function Spike({ p, kind, name, items }: { p: PlacePageProps; kind: "topic" | "stream"; name: string; items: [PlaceMessagesView, string, number | null][] }) {
  const Link = p.Link ?? UiLink;
  if (!p.sel) return null;
  const [fromMs, toMs] = p.sel;
  const links = items.map(([view, label, n]) => ({ label, n, href: p.placeHref?.messages?.({ kind, place: name, fromMs, toMs, view }) ?? null })).filter((x) => x.href);
  return (
    <Panel label="Messages behind the selected minutes"
      title={<>Messages from <span className={`${mono} font-normal`}>{fromTo(fromMs, toMs)}</span> UTC</>}
      right={<button type="button" onClick={() => p.onSelect(null)} className="rounded-md px-1.5 text-sm text-ink-3 hover:bg-sunken hover:text-ink">Clear the selection</button>}>
      <div className="border-t border-line px-4 py-3">
        {links.length ? (
          <ul className="flex flex-wrap gap-2 text-sm">
            {links.map((x) => (
              <li key={x.label}>
                <Link href={x.href!} className="inline-flex items-center gap-1.5 rounded-control border border-line bg-surface px-3 py-1 text-ink shadow-card hover:border-line-strong">
                  {x.label}{x.n !== null && <span className={`${mono} text-caption text-ink-2`}>{fmtNum(x.n)}</span>}
                </Link>
              </li>
            ))}
          </ul>
        ) : <p className="text-sm text-ink-3">{items.filter(([, , n]) => n !== null).map(([, l, n]) => `${l} ${fmtNum(n!)}`).join(", ") || "Nothing recorded"} in these minutes.</p>}
        <p className="mt-2 text-xs text-ink-3">Messages Trailbeam recorded in this window.</p>
      </div>
    </Panel>
  );
}

/** "Why deliveries (records) here didn't finish": the cause rows for this place (QV-919). */
function Causes({ p, title, rows, empty, name }: { p: PlacePageProps; title: string; rows: PlaceCause[] | null; empty: string; name: string }) {
  const Link = p.Link ?? UiLink;
  if (rows === null) return null;
  const all = p.placeHref?.issues?.(name);
  return (
    <Panel title={title} right={all && <Link href={all} className={`text-sm ${link}`}>All in Issues</Link>}>
      {rows.length === 0 ? <p className="border-t border-line px-4 py-3 text-sm text-ink-3">{empty}</p> : (
        <ul>
          {rows.map((r) => (
            <li key={r.id} className="border-t border-line">
              <Link href={r.href} className="grid grid-cols-[auto_minmax(0,1fr)] items-baseline gap-x-3 gap-y-0.5 px-4 py-2.5 text-sm hover:bg-sunken sm:grid-cols-[auto_minmax(0,1fr)_auto]">
                <Key item={{ label: "", color: LOST, shape: r.inferred ? "diamond-dashed" : "diamond" }} />
                <span className="min-w-0 text-ink [overflow-wrap:anywhere]">{r.label}{r.why && <span className="block text-xs text-ink-3">{r.why}</span>}</span>
                <span className="col-start-2 whitespace-nowrap text-xs text-ink-3 sm:col-start-auto"><span className={`${mono} text-caption text-ink-2`}>{fmtNum(r.n)}</span>, last at <span className={`${mono} text-caption text-ink-2`}>{utc(r.lastMs)}</span> UTC</span>
              </Link>
            </li>
          ))}
        </ul>
      )}
    </Panel>
  );
}

/* ── blind spots (§9): the wording is the design's, word for word ───── */

const TOPIC_BLIND = [
  "which subscriptions the topic has. Subscriptions appear here only when a subscriber with Trailbeam reports a delivery, so email, SMS, HTTP, Firehose and subscribers without Trailbeam are missing;",
  "messages a subscription’s filter policy kept out. A queue that got fewer messages than were published may be filtered, not failing;",
  "publishes SNS refused. Trailbeam’s span is made only for a message SNS accepted. Your SDK’s own error span may show it in the Event explorer;",
  "whether a delivery marked ‘probably dropped’ went to the function’s on-failure destination or dead-letter queue. Trailbeam assumes Lambda’s default of 2 retries and doesn’t read the setting;",
  <>SNS&rsquo;s own delivery failures to queues (<code className="font-mono text-caption">NumberOfNotificationsFailed</code> in CloudWatch).</>,
];
const STREAM_BLIND = [
  <>how far behind each consumer is (iterator age, <code className="font-mono text-caption">GetRecords.IteratorAgeMilliseconds</code> and Lambda&rsquo;s <code className="font-mono text-caption">IteratorAge</code> in CloudWatch). &lsquo;Time on the stream&rsquo; above covers only the records your functions reported, and says nothing about records not read yet;</>,
  "the stream’s shards, splits and merges. Shards appear here only when a record put to them is reported;",
  "the trigger’s settings: batch size, ParallelizationFactor, bisect on error, maximum retries and record age, and its on-failure destination. So Trailbeam can’t say when a blocked record will be given up;",
  "records that expired before any function read them (the stream’s retention);",
  "records put or read by services without Trailbeam.",
];

/** "What Trailbeam can't see on this topic (stream)": every item at every width; at 390 px folded to its first sentence until opened. */
export function BlindSpots({ kind, hosted = false, console: consoleHref }: { kind: "topic" | "stream"; hosted?: boolean; console: string | null }) {
  const [open, setOpen] = useState(false);
  const items = kind === "topic" ? TOPIC_BLIND : STREAM_BLIND;
  const first = hosted
    ? `Trailbeam doesn’t read SNS or Kinesis for your account yet. It records what your services report, so on this ${kind} it can’t see:`
    : `Trailbeam makes no AWS calls. It records what your services report, so on this ${kind} it can’t see:`;
  const last = kind === "topic"
    ? "The SNS console’s topic page lists its subscriptions, and CloudWatch has its delivery metrics."
    : "The Kinesis console’s Monitoring tab shows iterator age and throttling per shard.";
  return (
    <Panel title={`What Trailbeam can’t see on this ${kind}`} id="blind-spots">
      <div className={`border-t border-line px-4 py-3 ${BAND}`}>
        <p>{first}</p>
        <button type="button" aria-expanded={open} onClick={() => setOpen(true)} className={`mt-1 text-sm ${link} sm:hidden ${open ? "hidden" : ""}`}>Show what&rsquo;s missing ({items.length})</button>
        <div data-blind-list="" className={open ? "" : "hidden sm:block"}>
          <ul className="mt-1 list-disc pl-5">{items.map((x, i) => <li key={i}>{x}</li>)}</ul>
          <p className="mt-2">{last}{consoleHref && <> <a className={link} href={consoleHref} target="_blank" rel="noreferrer">Open in the {kind === "topic" ? "SNS" : "Kinesis"} console</a></>}</p>
        </div>
      </div>
    </Panel>
  );
}

const More = ({ n, on, set, at = 8 }: { n: number; on: boolean; set: (b: boolean) => void; at?: number }) => (n > at && !on
  ? <div className="border-t border-line px-4 py-2"><button type="button" onClick={() => set(true)} className="text-sm text-brand hover:underline">Show {n - at} more</button></div>
  : null);

/* ── topic page (§7) ───────────────────────────────────────────────────── */

const TOPIC_TITLES = ["Published and delivered per minute", "Deliveries to functions per minute", "p95 publish to delivery (s)", "p95 time in handler (s)"];

/** How a subscription row ranks: trouble first (dropped, failed), then deliveries. */
const subRank = (s: TopicSubscriptionRow) => (s.probablyDropped > 0 ? 0 : s.failed > 0 ? 1 : s.verdict && s.verdict.tone !== "good" ? 2 : 3);

function TopicPage(p: PlacePageProps & { data: TopicPageData | null }) {
  const Link = p.Link ?? UiLink;
  const d = p.data;
  const [hover, setHover] = useState<number | null>(null);
  const [moreSubs, setMoreSubs] = useState(false);
  const base: Base = { kind: "topic", name: d?.topic.name ?? p.name, arn: d?.topic.arn ?? null, account: d?.topic.account ?? null, region: d?.topic.region ?? null };
  const consoleHref = snsConsoleUrl(base);
  const mins = d ? Math.max(1, (d.range.toMs - d.range.fromMs) / 60_000) : 1;
  const fns = d?.subscriptions.filter((s) => s.kind === "function") ?? [];
  const failed = sum(fns, (s) => s.failed);
  const dropped = sum(fns, (s) => s.probablyDropped);
  // deliveries that didn't finish, per delivery (failed counts attempts: one delivery dropped after 3 attempts is 3 failed)
  const unfinished = sum(fns, unfinishedDeliveries);
  const issues = p.placeHref?.issues?.(base.name) ?? null;

  const now = (() => {
    if (!d) return null;
    const { rows, spanS } = recentOf(d.series, d.range);
    const has = d.series.length > 0;
    const rate = (f: (b: TopicPageData["series"][number]) => number) => (has ? fmtRate(perMin(sum(rows, f), spanS)) : <Words>No data</Words>);
    const cells: Cell[] = [
      { label: "Published per minute", value: rate((b) => b.published), note: "last 5 minutes" },
      { label: "Delivered per minute", value: rate((b) => b.arrivedQueues + b.firstAttempts), note: "last 5 minutes", tip: "Arrivals on subscribed queues and first attempts on functions. Each publish is delivered once to every subscription." },
      { label: "Failed attempts", value: fmtNum(failed), note: "on functions, in the range", href: failed ? issues : null },
      { label: "Probably dropped", value: fmtNum(dropped), note: <Tag inferred>inferred</Tag>, href: dropped ? issues : null, tip: "Deliveries whose 3rd attempt, the latest, failed. Lambda probably discarded them: 3 attempts is its default, and the real setting isn't read." },
      { label: "p95 publish to delivery", value: worstOf(d.series, (b) => b.p95DeliverMs), note: "highest minute in the range" },
      { label: "p95 in handler", value: worstOf(d.series, (b) => b.p95HandlerMs), note: "functions, highest minute" },
    ];
    return <Panel title="Now" right="from your services' spans"><Figures cells={cells} Link={Link} /></Panel>;
  })();

  const charts = d && d.series.length > 0 && (() => {
    const c = common(d.range, d.versions, p, hover, setHover);
    const by = new Map(d.series.map((b) => [b.t, b]));
    const at = c.times.map((t) => by.get(t));
    const rate = (f: (b: TopicPageData["series"][number]) => number) => at.map((b) => (b ? perMin(f(b), d.range.stepS) : null));
    const secs = (f: (b: TopicPageData["series"][number]) => number | null) => at.map((b) => { const v = b && f(b); return v === null || v === undefined ? null : v / 1000; });
    const split = p.split && d.series.some((b) => b.byVersion?.some((v) => v.version !== null));
    const toQueues = d.subscriptions.some((s) => s.kind === "queue");
    const raw = (i: number, ks: [string, (b: TopicPageData["series"][number]) => number][]) => {
      const b = at[i];
      return b ? [`In this ${d.range.stepS >= 3600 ? `${d.range.stepS / 3600} h` : `${d.range.stepS / 60} min`}: ${ks.map(([l, f]) => `${fmtNum(f(b))} ${l}`).join(", ")}`] : [];
    };
    const fanLines: ChartLine[] = [
      { key: "published", label: "published", color: SEND, values: rate((b) => b.published) },
      ...(toQueues ? [{ key: "queues", label: "to queues", color: WAIT, values: rate((b) => b.arrivedQueues) }] : []),
      ...(fns.length ? [{ key: "functions", label: "to functions", color: HANDLER, values: rate((b) => b.firstAttempts) }] : []),
    ];
    const processed: ChartLine = { key: "processed", label: "processed", color: HANDLER, values: rate((b) => b.processed) };
    const fnLines: ChartLine[] = split
      ? [{ key: "attempts", label: "attempts", color: WAIT, values: rate((b) => b.attempts) }, { ...processed, opacity: 0, quiet: true }, ...versionLines(at, "processed", HANDLER, (v) => perMin(v, d.range.stepS))]
      : [{ key: "attempts", label: "attempts", color: WAIT, values: rate((b) => b.attempts) }, processed];
    const marks: ChartMark[] = at.flatMap((b, i) => [
      ...(b && b.failed > 0 ? [{ i, kind: "seen" as const, n: b.failed }] : []),
      ...(b && b.probablyDropped > 0 ? [{ i, kind: "inferred" as const, n: b.probablyDropped }] : []),
    ]);
    const handlerLines: ChartLine[] = split ? versionLines(at, "p95HandlerMs", HANDLER, (v) => v / 1000) : [{ key: "p95h", label: "p95 in handler", color: HANDLER, values: secs((b) => b.p95HandlerMs) }];
    const noPublish = sum(d.series, (b) => b.noPublishDeliveries);
    return (
      <div className="grid gap-3 lg:grid-cols-2">
        <Chart {...c.props} title={TOPIC_TITLES[0]} source="spans" fmt={fmtRate} lines={fanLines}
          legend={[...fanLines.map((l) => ({ label: l.label, color: l.color })), ...c.markerLegend]}
          caption="Each publish is delivered once to every subscription. Lines above Published mean fan-out, not extra messages."
          tip={(i) => [...raw(i, [["published", (b) => b.published], ["to queues", (b) => b.arrivedQueues], ["to functions", (b) => b.firstAttempts]])]} />
        {fns.length > 0 && (
          <Chart {...c.props} title={TOPIC_TITLES[1]} source="spans" fmt={fmtRate} lines={fnLines} marks={marks}
            legend={[{ label: "attempts", color: WAIT }, { label: split ? "processed, one line per version (older fainter)" : "processed", color: HANDLER }, { label: "failed attempt (seen)", color: LOST, shape: "diamond" }, { label: "probably dropped (inferred)", color: LOST, shape: "diamond-dashed" }, ...c.markerLegend]}
            caption="A failed attempt is retried by Lambda. After its 3rd failed attempt a delivery is probably dropped."
            tip={(i) => { const b = at[i]; return b ? [...raw(i, [["attempts", (x) => x.attempts], ["processed", (x) => x.processed]]), ...(b.failed ? [`Failed attempts: ${fmtNum(b.failed)}`] : []), ...(b.probablyDropped ? [`Probably dropped (inferred): ${fmtNum(b.probablyDropped)}`] : [])] : []; }} />
        )}
        <Chart {...c.props} title={TOPIC_TITLES[2]} source="spans" fmt={fmtSec} lines={[{ key: "p95d", label: "p95 publish to delivery", color: WAIT, values: secs((b) => b.p95DeliverMs) }]}
          legend={[{ label: "p95 publish to delivery", color: WAIT }, ...c.markerLegend]}
          caption={<>From the publish to the first arrival or first attempt, every subscription pooled.{noPublish > 0 && <> {fmtNum(noPublish)} {noPublish === 1 ? "delivery had no recorded publish and isn’t" : "deliveries had no recorded publish and aren’t"} counted.</>}</>} />
        {fns.length > 0 && (
          <Chart {...c.props} title={TOPIC_TITLES[3]} source="spans" fmt={fmtSec} lines={handlerLines}
            legend={[...(split ? [{ label: "p95 in handler, one line per version (older fainter)", color: HANDLER }] : [{ label: "p95 in handler", color: HANDLER }]), ...c.markerLegend]}
            caption="From a function's attempt to its outcome." />
        )}
      </div>
    );
  })();

  const subs = d ? [...d.subscriptions].sort((a, b) => subRank(a) - subRank(b) || b.delivered - a.delivered || a.name.localeCompare(b.name)) : [];
  const fnLink = (s: TopicSubscriptionRow) => p.placeHref?.events?.(`consumer:${s.name} queue:${base.name}`) ?? null;
  const tables = d && (
    <div className="@container"><div className="grid items-start gap-3 @[80rem]:grid-cols-[minmax(0,1fr)_minmax(0,2fr)]">
      <Panel title="Publishers" id="publishers">
        <div className="overflow-x-auto border-t border-line">
          <table className="w-full text-sm">
            <thead><tr><th scope="col" className={`${TH} pl-4`}>Service</th><th scope="col" className={`${TH} text-right`}>Published per minute</th><th scope="col" className={TH}>Versions</th><th scope="col" className={`${TH} pr-4 text-right`}>Last publish</th></tr></thead>
            <tbody>
              {d.publishers.length === 0 && <tr><td colSpan={4} className={`${TD} border-b-0 pl-4 text-ink-3`}>No service reported a publish to this topic in the range.</td></tr>}
              {[...d.publishers].sort((a, b) => b.published - a.published).map((x) => (
                <tr key={x.service} className={ROW}>
                  <td className={`${TD} pl-4 text-ink`}>{x.service}</td><td className={NUM}>{fmtRate(x.published / mins)}</td><td className={TD}>{vers(x.versions)}</td><td className={`${TD} pr-4 text-right`}>{when(x.lastMs)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </Panel>
      <Panel title="Subscriptions seen" id="subscriptions">
        <div className="overflow-x-auto border-t border-line">
          <table className="w-full min-w-[720px] text-sm">
            <thead><tr>
              <th scope="col" className={`${TH} pl-4`}>Subscriber</th><th scope="col" className={`${TH} text-right`}>Delivered</th><th scope="col" className={`${TH} text-right`}>Processed</th>
              <th scope="col" className={`${TH} text-right`}>Failed attempts</th><th scope="col" className={`${TH} text-right`}>Probably dropped</th><th scope="col" className={`${TH} text-right`}>p95 in handler</th>
              <th scope="col" className={TH}>Versions</th><th scope="col" className={`${TH} pr-4 text-right`}>Last delivery</th>
            </tr></thead>
            <tbody>
              {subs.length === 0 && <tr><td colSpan={8} className={`${TD} border-b-0 pl-4 text-ink-3`}>No subscriber reported a delivery from this topic in the range.</td></tr>}
              {(moreSubs ? subs : subs.slice(0, 8)).map((s) => (
                <tr key={s.id} className={ROW} data-subscription={s.kind}>
                  <td className={`${TD} pl-4`}>
                    <span className="inline-flex items-center gap-2">
                      {s.kind === "queue" ? <KindIcon kind="queue" /> : <PlatformIcon platform="Lambda" size={14} />}
                      {s.kind === "queue"
                        ? <Link href={p.placeHref?.queue(s.name) ?? "#"} className="text-ink hover:text-brand hover:underline">{s.name}</Link>
                        : fnLink(s) ? <Link href={fnLink(s)!} className="text-ink hover:text-brand hover:underline">{s.name}</Link> : <span className="text-ink">{s.name}</span>}
                      <span className="text-xs text-ink-3">{s.kind}</span>
                    </span>
                  </td>
                  <td className={NUM}>{fmtNum(s.delivered)}{s.kind === "function" && s.attempts > s.delivered && <span className="font-sans text-ink-3"> ({fmtNum(s.attempts)} attempts)</span>}</td>
                  {s.kind === "queue" ? (
                    <td colSpan={6} className={`${TD} pr-4 text-sm text-ink-2`}>
                      {s.verdict && s.verdict.tone !== "good" ? <HealthMark tone={s.verdict.tone} why={s.verdict.why} /> : s.verdict ? <HealthMark tone="good" why={s.verdict.why} /> : null}
                      {" "}<Link href={p.placeHref?.queue(s.name) ?? "#"} className={`text-sm ${link}`}>Its handling is on the queue&rsquo;s page</Link>
                    </td>
                  ) : (
                    <>
                      <td className={NUM}>{fmtNum(s.processed)}</td>
                      <td className={`${NUM} ${s.failed ? "text-critical-text" : ""}`}>{fmtNum(s.failed)}</td>
                      <td className={`${NUM} ${s.probablyDropped ? "text-critical-text" : ""}`}>{fmtNum(s.probablyDropped)}</td>
                      <td className={NUM}>{s.p95HandlerMs === null ? none : fmtMs(s.p95HandlerMs)}</td>
                      <td className={TD}>{vers(s.versions)}</td>
                      <td className={`${TD} pr-4 text-right`}>{when(s.lastMs)}</td>
                    </>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <More n={subs.length} on={moreSubs} set={setMoreSubs} />
        <p className="border-t border-line px-4 py-2 text-xs text-ink-3">
          <Tooltip content={TOPIC_BLIND[0] as string} tabIndex={0}>Subscriptions Trailbeam sees only when a subscriber reports a delivery.</Tooltip>
        </p>
      </Panel>
    </div></div>
  );

  return (
    <Frame p={p}>
      <Header p={p} d={d} base={base} meta={d && <span>{d.topic.fifo ? "FIFO topic" : "Standard topic"}</span>} console={consoleHref} consoleName="SNS" />
      {now}
      <SpanGroup p={p} d={d} titles={TOPIC_TITLES} word="publish or delivery">{charts}</SpanGroup>
      {d && <Spike p={p} kind="topic" name={base.name} items={(() => {
        const [a, b] = p.sel ?? [0, 0];
        const inSel = d.series.filter((x) => x.t >= a && x.t < b);
        return [["published", "Published", sum(inSel, (x) => x.published)], ["slowest_delivery", "Slowest to deliver", null], ["failed", "Failed or retried", sum(inSel, (x) => x.failed)], ["probably_dropped", "Probably dropped", sum(inSel, (x) => x.probablyDropped)]];
      })()} />}
      {tables}
      {d && <Causes p={p} name={base.name} rows={d.causes} title="Why deliveries here didn’t finish" empty={unfinished > 0 ? `${plural(unfinished, "delivery", "deliveries")} on this topic that didn’t finish ${unfinished === 1 ? "isn’t" : "aren’t"} grouped into a cause yet.` : "Every delivery Trailbeam saw finished."} />}
      {d && <BlindSpots kind="topic" hosted={p.hosted} console={consoleHref} />}
    </Frame>
  );
}

/* ── stream page (§8) ──────────────────────────────────────────────────── */

const STREAM_TITLES = ["Put and processed per minute", "Attempts and retries per minute", "p95 time on the stream (s)", "p95 time in handler (s)"];
const SHARD_RANK: Record<StreamShard["state"], number> = { blocked: 0, retrying: 1, not_read: 2, ok: 3 };
const SHARD_STATE: Record<StreamShard["state"], string> = { blocked: "blocked", retrying: "retrying", not_read: "no attempt seen", ok: "ok" };

/** A sequence number's last 4 digits, the full number on hover. */
const Seq = ({ n }: { n: string | null }) => (n
  ? <Tooltip content={n} tabIndex={0} className={`${mono} text-caption text-ink`}>{n.length > 4 ? `…${n.slice(-4)}` : n}</Tooltip>
  : <Words>no sequence number</Words>);

function StreamPage(p: PlacePageProps & { data: StreamPageData | null }) {
  const Link = p.Link ?? UiLink;
  const d = p.data;
  const [hover, setHover] = useState<number | null>(null);
  const [moreShards, setMoreShards] = useState(false);
  const [filter, setFilter] = useState("");
  const base: Base = { kind: "stream", name: d?.stream.name ?? p.name, arn: d?.stream.arn ?? null, account: d?.stream.account ?? null, region: d?.stream.region ?? null };
  const consoleHref = kinesisConsoleUrl(base);
  const mins = d ? Math.max(1, (d.range.toMs - d.range.fromMs) / 60_000) : 1;
  const issues = p.placeHref?.issues?.(base.name) ?? null;

  const now = (() => {
    if (!d) return null;
    const { rows, spanS } = recentOf(d.series, d.range);
    const has = d.series.length > 0;
    const rate = (f: (b: StreamPageData["series"][number]) => number) => (has ? fmtRate(perMin(sum(rows, f), spanS)) : <Words>No data</Words>);
    const putFailed = d.series.length ? sum(d.series, (b) => b.putFailed) : sum(d.putErrors, (e) => e.n);
    const cells: Cell[] = [
      { label: "Put per minute", value: rate((b) => b.put), note: "last 5 minutes" },
      { label: "Put failed", value: fmtNum(putFailed), note: "in the range", tip: "Puts that Kinesis throttled or refused. They belong to no record, so they are counted here and in Failed puts below." },
      { label: "Processed per minute", value: rate((b) => b.processed), note: "last 5 minutes" },
      { label: "Will be retried", value: d.willBeRetried === null ? <Words>Not known</Words> : fmtNum(d.willBeRetried), href: d.willBeRetried ? issues : null },
      { label: "Blocking a shard", value: fmtNum(d.blocked.length), href: d.blocked.length ? "#blocked" : null },
      { label: "p95 on the stream", value: worstOf(d.series, (b) => b.p95StreamMs), note: "highest minute in the range" },
      { label: "p95 in handler", value: worstOf(d.series, (b) => b.p95HandlerMs), note: "highest minute in the range" },
    ];
    return <Panel title="Now" right="from your services' spans"><Figures cells={cells} Link={Link} /></Panel>;
  })();

  const charts = d && d.series.length > 0 && (() => {
    const c = common(d.range, d.versions, p, hover, setHover);
    const by = new Map(d.series.map((b) => [b.t, b]));
    const at = c.times.map((t) => by.get(t));
    const rate = (f: (b: StreamPageData["series"][number]) => number) => at.map((b) => (b ? perMin(f(b), d.range.stepS) : null));
    const secs = (f: (b: StreamPageData["series"][number]) => number | null) => at.map((b) => { const v = b && f(b); return v === null || v === undefined ? null : v / 1000; });
    const split = p.split && d.series.some((b) => b.byVersion?.some((v) => v.version !== null));
    const top = [...d.putErrors].sort((a, b) => b.n - a.n)[0];
    const raw = (i: number, ks: [string, (b: StreamPageData["series"][number]) => number][]) => {
      const b = at[i];
      return b ? [`In this ${d.range.stepS >= 3600 ? `${d.range.stepS / 3600} h` : `${d.range.stepS / 60} min`}: ${ks.map(([l, f]) => `${fmtNum(f(b))} ${l}`).join(", ")}`] : [];
    };
    const processed: ChartLine = { key: "processed", label: "processed", color: HANDLER, values: rate((b) => b.processed) };
    const putLines: ChartLine[] = split
      ? [{ key: "put", label: "put", color: SEND, values: rate((b) => b.put) }, { ...processed, opacity: 0, quiet: true }, ...versionLines(at, "processed", HANDLER, (v) => perMin(v, d.range.stepS))]
      : [{ key: "put", label: "put", color: SEND, values: rate((b) => b.put) }, processed];
    const putMarks: ChartMark[] = at.flatMap((b, i) => (b && b.putFailed > 0 ? [{ i, kind: "seen" as const, n: b.putFailed, shape: "cross" as const }] : []));
    const blockMarks: ChartMark[] = at.flatMap((b, i) => (b && b.newlyBlocked > 0 ? [{ i, kind: "seen" as const, n: b.newlyBlocked, shape: "square" as const }] : []));
    const handlerLines: ChartLine[] = split ? versionLines(at, "p95HandlerMs", HANDLER, (v) => v / 1000) : [{ key: "p95h", label: "p95 in handler", color: HANDLER, values: secs((b) => b.p95HandlerMs) }];
    return (
      <div className="grid gap-3 lg:grid-cols-2">
        <Chart {...c.props} title={STREAM_TITLES[0]} source="spans" fmt={fmtRate} lines={putLines} marks={putMarks}
          band={{ upper: "put", lower: "processed", color: SEND }}
          legend={[{ label: "put", color: SEND }, { label: split ? "processed, one line per version (older fainter)" : "processed", color: HANDLER }, { label: "failed put (seen)", color: LOST, shape: "cross" }, ...c.markerLegend]}
          caption="Put above processed means records are arriving faster than your functions finish them."
          tip={(i) => { const b = at[i]; return b ? [...raw(i, [["put", (x) => x.put], ["processed", (x) => x.processed]]), ...(b.putFailed ? [`${plural(b.putFailed, "put")} failed${top ? `: ${top.code}` : ""}`] : [])] : []; }} />
        <Chart {...c.props} title={STREAM_TITLES[1]} source="spans" fmt={fmtRate} marks={blockMarks}
          lines={[{ key: "attempts", label: "attempts", color: WAIT, values: rate((b) => b.attempts) }, processed]}
          legend={[{ label: "attempts", color: WAIT }, { label: "processed", color: HANDLER }, { label: "began blocking its shard", color: LOST, shape: "square" }, ...c.markerLegend]}
          caption="The gap between the lines is attempts that Lambda will make again."
          tip={(i) => { const b = at[i]; return b ? [...raw(i, [["attempts", (x) => x.attempts], ["processed", (x) => x.processed]]), `Of which retries: ${fmtNum(b.retries)}`, ...(b.newlyBlocked ? [`Began blocking a shard: ${fmtNum(b.newlyBlocked)}`] : [])] : []; }} />
        <Chart {...c.props} title={STREAM_TITLES[2]} source="spans" fmt={fmtSec} lines={[{ key: "p95s", label: "p95 on the stream", color: WAIT, values: secs((b) => b.p95StreamMs) }]}
          legend={[{ label: "p95 on the stream", color: WAIT }, ...c.markerLegend]}
          caption="From Kinesis's arrival time to your function's first attempt. It is close to Lambda's iterator age for the records your functions processed, but it isn't that metric (see below)." />
        <Chart {...c.props} title={STREAM_TITLES[3]} source="spans" fmt={fmtSec} lines={handlerLines}
          legend={[...(split ? [{ label: "p95 in handler, one line per version (older fainter)", color: HANDLER }] : [{ label: "p95 in handler", color: HANDLER }]), ...c.markerLegend]}
          caption="From attempt to outcome." />
      </div>
    );
  })();

  const blocked = d && d.blocked.length > 0 && (
    <Panel title="Blocked shards" id="blocked">
      <ul>
        {d.blocked.map((b) => (
          <li key={`${b.shard}:${b.function}:${b.messageId}`} className="border-t border-line px-4 py-3 text-sm" data-blocked="">
            <p className="flex flex-wrap items-baseline gap-x-2 gap-y-1">
              <Key item={{ label: "", color: LOST }} />
              <span className={`${mono} text-caption text-ink [overflow-wrap:anywhere]`}>{b.shard ?? "shard not known"}</span>
              <span className="text-ink-2">{b.function ?? "a function"}</span>
              <span className="text-ink-3">failed {b.failedInARow !== null ? <span className={`${mono} text-caption text-ink-2`}>{fmtNum(b.failedInARow)}</span> : "repeatedly"} in a row since <span className={`${mono} text-caption text-ink-2`}>{utc(b.sinceMs)}</span> UTC</span>
            </p>
            <p className="mt-1 pl-5 text-ink-2">
              At record <Seq n={b.sequenceNumber} />{b.errorType && <> (<span className="font-mono text-caption">{b.errorType}</span>)</>}
              {p.placeHref?.message && <>, <Link href={p.placeHref.message(b.messageId)} className={link}>open the record</Link></>}.
              {b.laterNotProcessed !== null && <> {plural(b.laterNotProcessed, "later record")} not processed <Tag>recorded puts only</Tag></>}
            </p>
            <p className="mt-1 pl-5 text-xs text-ink-3">
              <Tooltip content="With a ParallelizationFactor above 1, only the records with its partition key wait behind it." tabIndex={0}>
                Lambda retries this record until it succeeds, its retries run out or it expires. Records after it in this shard wait for it. Trailbeam doesn&rsquo;t read the trigger&rsquo;s retry settings, so it can&rsquo;t say which comes first.
              </Tooltip>
            </p>
          </li>
        ))}
      </ul>
    </Panel>
  );

  const putErrors = d && (d.putErrors.length > 0 || d.entriesDropped) ? (
    <Panel title="Failed puts" right={<><span className={`${mono} text-caption text-ink-2`}>{fmtNum(sum(d.putErrors, (e) => e.n))}</span> in the range</>}>
      <div className="overflow-x-auto border-t border-line">
        <table className="w-full text-sm">
          <thead><tr><th scope="col" className={`${TH} pl-4`}>Error code</th><th scope="col" className={`${TH} text-right`}>Puts</th><th scope="col" className={TH}>Seen by</th><th scope="col" className={`${TH} text-right`}>Last</th><th scope="col" className={`${TH} pr-4`}><span className="sr-only">Events</span></th></tr></thead>
          <tbody>
            {[...d.putErrors].sort((a, b) => b.n - a.n).map((e) => {
              const ev = p.placeHref?.events?.(`kind:kinesis.put_record result:failed stream:${base.name}`) ?? null;
              return (
                <tr key={e.code} className={ROW}>
                  <td className={`${TD} pl-4 font-mono text-caption text-ink`}>{e.code}</td><td className={NUM}>{fmtNum(e.n)}</td>
                  <td className={`${TD} text-ink-2`}>{e.services.join(", ") || none}</td><td className={`${TD} text-right`}>{when(e.lastMs)}</td>
                  <td className={`${TD} pr-4 text-right`}>{ev && <Link href={ev} className={`text-sm ${link}`}>In the Event explorer</Link>}</td>
                </tr>
              );
            })}
            {!!d.entriesDropped && (
              <tr className={ROW}><td colSpan={5} className={`${TD} pl-4 text-ink-2`}>{plural(d.entriesDropped, "entry", "entries")} past the 500th in one PutRecords call got no span <Tag>not recorded</Tag></td></tr>
            )}
          </tbody>
        </table>
      </div>
    </Panel>
  ) : null;

  const shards = d ? [...d.shards].sort((a, b) => SHARD_RANK[a.state] - SHARD_RANK[b.state] || b.put - a.put || a.shard.localeCompare(b.shard)) : [];
  const distinct = new Set(shards.map((s) => s.shard)).size;
  const shown = filter ? shards.filter((s) => s.shard.includes(filter)) : shards;
  const tables = d && (
    <>
      <Panel title="Shards" id="shards" right={distinct > 64 && (
        <input type="search" value={filter} onChange={(e) => setFilter(e.target.value)} placeholder="Filter by shard ID" aria-label="Filter by shard ID"
          className="h-7 w-48 rounded-control border border-line bg-surface px-2 font-mono text-caption text-ink" />
      )}>
        <div className="overflow-x-auto border-t border-line">
          <table className="w-full min-w-[640px] text-sm">
            <thead><tr>
              <th scope="col" className={`${TH} pl-4`}>Shard</th><th scope="col" className={TH}>Function</th><th scope="col" className={`${TH} text-right`}>Put</th>
              <th scope="col" className={`${TH} text-right`}>Processed</th><th scope="col" className={`${TH} text-right`}>Retries</th><th scope="col" className={TH}>State</th>
              <th scope="col" className={`${TH} pr-4 text-right`}>Last</th>
            </tr></thead>
            <tbody>
              {shards.length === 0 && <tr><td colSpan={7} className={`${TD} border-b-0 pl-4 text-ink-3`}>No record put to this stream or read from it was reported with its shard in the range.</td></tr>}
              {shards.length > 0 && shards.every((s) => s.state === "not_read") && <tr><td colSpan={7} className={`${TD} pl-4 text-ink-3`}>No function reported an attempt on this stream in the range.</td></tr>}
              {(moreShards || filter ? shown : shown.slice(0, 8)).map((s) => (
                <tr key={`${s.shard}:${s.function}`} className={ROW} data-shard={s.state}>
                  <td className={`${TD} pl-4 font-mono text-caption text-ink [overflow-wrap:anywhere]`}>{s.shard}</td>
                  <td className={`${TD} text-ink-2`}>{s.function ?? none}</td>
                  <td className={NUM}>{fmtNum(s.put)}</td><td className={NUM}>{fmtNum(s.processed)}</td><td className={NUM}>{fmtNum(s.retries)}</td>
                  <td className={TD}>{s.state === "not_read" ? <Tag inferred>{SHARD_STATE[s.state]}</Tag> : <span className={s.state === "blocked" ? "text-critical-text" : s.state === "retrying" ? "text-serious-text" : "text-ink-2"}>{SHARD_STATE[s.state]}</span>}</td>
                  <td className={`${TD} pr-4 text-right`}>{when(s.lastMs)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {!filter && <More n={shown.length} on={moreShards} set={setMoreShards} />}
      </Panel>
      <div className="@container"><div className="grid items-start gap-3 @[80rem]:grid-cols-[minmax(0,1fr)_minmax(0,1.6fr)]">
        <Panel title="Putters" id="putters">
          <div className="overflow-x-auto border-t border-line">
            <table className="w-full text-sm">
              <thead><tr><th scope="col" className={`${TH} pl-4`}>Service</th><th scope="col" className={`${TH} text-right`}>Put per minute</th><th scope="col" className={`${TH} text-right`}>Failed</th><th scope="col" className={TH}>Versions</th><th scope="col" className={`${TH} pr-4 text-right`}>Last put</th></tr></thead>
              <tbody>
                {d.putters.length === 0 && <tr><td colSpan={5} className={`${TD} border-b-0 pl-4 text-ink-3`}>No service reported a put to this stream in the range.</td></tr>}
                {[...d.putters].sort((a, b) => b.put - a.put).map((x) => (
                  <tr key={x.service} className={ROW}>
                    <td className={`${TD} pl-4 text-ink`}>{x.service}</td><td className={NUM}>{fmtRate(x.put / mins)}</td>
                    <td className={`${NUM} ${x.failed ? "text-critical-text" : ""}`}>{fmtNum(x.failed)}</td><td className={TD}>{vers(x.versions)}</td><td className={`${TD} pr-4 text-right`}>{when(x.lastMs)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Panel>
        <Panel title="Consumers" id="consumers">
          <div className="overflow-x-auto border-t border-line">
            <table className="w-full min-w-[620px] text-sm">
              <thead><tr>
                <th scope="col" className={`${TH} pl-4`}>Function</th><th scope="col" className={`${TH} text-right`}>Attempts</th><th scope="col" className={`${TH} text-right`}>Processed</th>
                <th scope="col" className={`${TH} text-right`}>Retries</th><th scope="col" className={`${TH} text-right`}>p95 in handler</th><th scope="col" className={TH}>Versions</th>
                <th scope="col" className={`${TH} pr-4 text-right`}>Last attempt</th>
              </tr></thead>
              <tbody>
                {d.consumers.length === 0 && <tr><td colSpan={7} className={`${TD} border-b-0 pl-4 text-ink-3`}>No function reported an attempt on this stream in the range.</td></tr>}
                {[...d.consumers].sort((a, b) => b.attempts - a.attempts).map((x) => (
                  <tr key={x.function} className={ROW}>
                    <td className={`${TD} pl-4`}><span className="inline-flex items-center gap-2"><PlatformIcon platform="Lambda" size={14} /><span className="text-ink">{x.function}</span></span></td>
                    <td className={NUM}>{fmtNum(x.attempts)}</td><td className={NUM}>{fmtNum(x.processed)}</td><td className={NUM}>{fmtNum(x.retries)}</td>
                    <td className={NUM}>{x.p95HandlerMs === null ? none : fmtMs(x.p95HandlerMs)}</td><td className={TD}>{vers(x.versions)}</td><td className={`${TD} pr-4 text-right`}>{when(x.lastMs)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Panel>
      </div></div>
    </>
  );

  return (
    <Frame p={p}>
      <Header p={p} d={d} base={base} meta={null} console={consoleHref} consoleName="Kinesis" />
      {now}
      <SpanGroup p={p} d={d} titles={STREAM_TITLES} word="put or attempt">{charts}</SpanGroup>
      {d && <Spike p={p} kind="stream" name={base.name} items={(() => {
        const [a, b] = p.sel ?? [0, 0];
        const inSel = d.series.filter((x) => x.t >= a && x.t < b);
        return [["put", "Put", sum(inSel, (x) => x.put)], ["slowest_on_stream", "Slowest on the stream", null], ["retried", "Retried", sum(inSel, (x) => x.retries)], ["blocking", "Blocking a shard", sum(inSel, (x) => x.newlyBlocked)]];
      })()} />}
      {blocked}
      {putErrors}
      {tables}
      {d && <Causes p={p} name={base.name} rows={d.causes} title="Why records here didn’t finish" empty={d.blocked.length + (d.willBeRetried ?? 0) > 0 ? "The records still to be retried on this stream aren’t grouped into a cause yet." : "Every record Trailbeam saw was processed."} />}
      {d && <BlindSpots kind="stream" hosted={p.hosted} console={consoleHref} />}
    </Frame>
  );
}

/* ── the switch ────────────────────────────────────────────────────────── */

/** The place page: a queue's (QueuePage, unchanged), a topic's or a stream's, by `kind`. */
export function PlacePage(p: PlacePageProps) {
  const d = p.data;
  if (p.kind === "topic") return <TopicPage {...p} data={d && d.kind === "topic" ? d : null} />;
  if (p.kind === "stream") return <StreamPage {...p} data={d && d.kind === "stream" ? d : null} />;
  if (!p.href) throw new Error("PlacePage: a queue's page needs href");
  return <QueuePage {...p} href={p.href} data={d && d.kind !== "topic" && d.kind !== "stream" ? (d as QueuePageData) : null} />;
}
