/*
  Queues, topics and streams on the Overview and in the sidebar (QV-922 §2–§4): each kind's icon and micro tag, the one
  rule that says whether a row needs attention and why (attentionOf, §3.3), and the list's order with each dead-letter
  queue under its source (§3.1). The heading, the reason lines and the sidebar's dots all read attentionOf, so the
  count in "N of M need attention" is the number of rows that say why.
*/
import { Layers, RadioTower, Waves, type LucideIcon } from "lucide-react";
import type { PlaceKind } from "../queue/model.ts";

export type { PlaceKind };

/** Each kind's icon (lucide): a queue's stack, a topic's tower, a stream's waves. */
export const KIND_ICON: Record<PlaceKind, LucideIcon> = { queue: Layers, topic: RadioTower, stream: Waves };
/** Each kind's noun, one and many. */
export const KIND_NOUN: Record<PlaceKind, [string, string]> = { queue: ["queue", "queues"], topic: ["topic", "topics"], stream: ["stream", "streams"] };
export const KINDS: PlaceKind[] = ["queue", "topic", "stream"];

export function KindIcon({ kind, size = 14, className = "" }: { kind: PlaceKind; size?: number; className?: string }) {
  const Icon = KIND_ICON[kind];
  return <Icon size={size} className={`shrink-0 text-ink-3 ${className}`} aria-hidden />;
}

/** The kind's micro tag: `topic`, `stream`, or `DLQ` for a dead-letter queue. A queue has none: it is the default, so the list stays quiet. */
export function KindTag({ children, dashed = false }: { children: string; dashed?: boolean }) {
  return (
    <span className={`inline-flex h-4 shrink-0 items-center rounded border px-1 font-mono text-micro leading-none text-ink-3 ${dashed ? "border-dashed border-ink-3" : "border-line"}`}>
      {children}
    </span>
  );
}

/** Why a row needs attention: the verdict's word and the figure behind it (QV-922 §3.3). */
export type Attention = { tone: "warning" | "critical"; why: string; figure: string; inferred?: boolean };

/**
 * Whether a place needs attention, and why. One rule for the heading's count, the row's reason line and the sidebar's
 * dot: a verdict that is not "good". A verdict with no figure says its word alone.
 */
export function attentionOf(h: { health: "good" | "warning" | "critical" | null; why?: string | null; figure?: string | null; inferred?: boolean } | null | undefined): Attention | null {
  if (!h || h.health === null || h.health === "good") return null;
  return { tone: h.health, why: h.why || (h.health === "critical" ? "Critical" : "Needs attention"), figure: h.figure ?? "", ...(h.inferred ? { inferred: true } : {}) };
}

/** A reason line as plain text, for a hover note: "Failed deliveries: 4 to notify-fn-go, may be retried". */
export const attentionText = (a: Attention) => (a.figure ? `${a.why}: ${a.figure}` : a.why);

const RANK = { critical: 0, warning: 1 } as const;

/**
 * The list's order (QV-922 §3.1): flagged first (critical, then warning), then by what comes in per minute, then by
 * name. A dead-letter queue whose source is listed follows its source instead of standing on its own.
 */
export function orderPlaces<R extends { name: string; inPerMin: number; dlqOf?: string; attention: Attention | null }>(rows: R[]): { row: R; dlqs: R[] }[] {
  const names = new Set(rows.map((r) => r.name));
  const isSub = (r: R) => !!r.dlqOf && r.dlqOf !== r.name && names.has(r.dlqOf) && !rows.find((x) => x.name === r.dlqOf)?.dlqOf;
  const cmp = (a: R, b: R) =>
    (a.attention ? RANK[a.attention.tone] : 2) - (b.attention ? RANK[b.attention.tone] : 2) || b.inPerMin - a.inPerMin || a.name.localeCompare(b.name);
  return rows.filter((r) => !isSub(r)).sort(cmp).map((row) => ({ row, dlqs: rows.filter((r) => isSub(r) && r.dlqOf === row.name).sort((a, b) => a.name.localeCompare(b.name)) }));
}

/**
 * The list's heading (QV-922 §3.1), in counts that agree with their nouns. `kinds` counts the rows of each kind and
 * the flagged ones; with every row a queue, it reads as before ("2 of 4 queues need attention"). With more than one
 * kind the noun goes, and the flagged rows are split by kind when more than one kind is flagged.
 */
export function placesHeading(rows: number, judged: number, troubled: number, kinds?: { all: Partial<Record<PlaceKind, number>>; troubled: Partial<Record<PlaceKind, number>> }): string {
  const n = (x: number) => x.toLocaleString("en-US");
  const present = KINDS.filter((k) => (kinds?.all[k] ?? 0) > 0);
  const only: PlaceKind | null = !kinds ? "queue" : present.length === 1 ? present[0] : null;
  const unjudged = rows - judged;
  if (only) {
    const [one, many] = KIND_NOUN[only];
    if (troubled) {
      const head = rows === 1 ? `The ${one} needs attention` : `${n(troubled)} of ${n(rows)} ${many} ${troubled === 1 ? "needs" : "need"} attention`;
      return unjudged ? `${head}; ${n(unjudged)} ${unjudged === 1 ? "has" : "have"} no health data` : head;
    }
    if (judged === rows) return rows === 1 ? `The ${one} is healthy` : rows === 2 ? `Both ${many} are healthy` : `All ${n(rows)} ${many} are healthy`;
    return judged === 1 ? `1 of ${n(rows)} ${many} has health data, and it is healthy` : `${n(judged)} of ${n(rows)} ${many} have health data, and they are healthy`;
  }
  if (troubled) {
    const split = KINDS.filter((k) => (kinds!.troubled[k] ?? 0) > 0);
    const by = split.length > 1 ? `: ${split.map((k) => `${n(kinds!.troubled[k]!)} ${KIND_NOUN[k][kinds!.troubled[k] === 1 ? 0 : 1]}`).join(", ")}` : "";
    const head = `${n(troubled)} of ${n(rows)} ${troubled === 1 ? "needs" : "need"} attention${by}`;
    return unjudged ? `${head}; ${n(unjudged)} ${unjudged === 1 ? "has" : "have"} no health data` : head;
  }
  if (judged === rows) return rows === 2 ? "Both are healthy" : `All ${n(rows)} are healthy`;
  return judged === 1 ? `1 of ${n(rows)} has health data, and it is healthy` : `${n(judged)} of ${n(rows)} have health data, and they are healthy`;
}
