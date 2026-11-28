/*
  The Services list (QV-816): each service that sends spans, its last span, its version and whether it is still
  reporting. Open source reads GET /api/services for the page's range; the hosted app passes the services its
  workspace has seen. Both draw ServicesList (ServicesList.tsx) from rows of this shape.
*/

/** reporting: a span in the last 15 minutes. quiet: spans, but none lately. gone_quiet: spans in the range before
    this one and none in this one, as after a deploy that dropped the Trailbeam package or its settings. */
export type ServiceState = "reporting" | "quiet" | "gone_quiet";

export type ServiceRow = {
  name: string;
  /** a line under the name, in words (the hosted app: the language and the package's version) */
  about?: string | null;
  /** the service.version of its newest span, as stored; null when it had none */
  version?: string | null;
  lastSpanMs: number;
  /** spans in the range (open source) or ever (the hosted app); 0 for a service gone quiet */
  spans: number;
  state: ServiceState;
};

/** GET /api/services (contract/openapi.yaml, Services). */
export type ServicesAnswer = {
  from_ms: number;
  to_ms: number;
  previous_from_ms: number;
  services: { service: string; spans: number; last_span_ms: number; version: string | null; gone_quiet: boolean }[];
  /** every service, including any left out of `services`: past 200 rows (or 1 MiB of them) the busiest are kept */
  total: number;
  capped: boolean;
};

/** What the page says under a list the server cut short (QV-860); null when it lists them all. */
export const cappedText = (a: Pick<ServicesAnswer, "services" | "total" | "capped">): string | null =>
  a.capped ? `Showing the ${a.services.length.toLocaleString("en-US")} busiest of ${a.total.toLocaleString("en-US")} services. ` +
    "A service.name that holds a pod name or request ID makes a service of each." : null;

/** A service counts as reporting while its last span is under 15 minutes old, as on the hosted Connections page. */
export const REPORTING_MS = 15 * 60 * 1000;

export const serviceState = (lastSpanMs: number, now: number, goneQuiet = false): ServiceState =>
  goneQuiet ? "gone_quiet" : now - lastSpanMs < REPORTING_MS ? "reporting" : "quiet";

/** The rows of GET /api/services' answer at `now`, in its order (gone quiet first). */
export const servicesOf = (a: ServicesAnswer, now: number): ServiceRow[] =>
  a.services.map((s) => ({ name: s.service, version: s.version, lastSpanMs: s.last_span_ms, spans: s.spans,
    state: serviceState(s.last_span_ms, now, s.gone_quiet) }));

export const SERVICE_STATE: Record<ServiceState, { word: string; tone: "good" | "idle" | "warning"; note: string }> = {
  reporting: { word: "Reporting", tone: "good", note: "Its last span ended under 15 minutes ago." },
  quiet: { word: "Quiet", tone: "idle", note: "No span in the last 15 minutes." },
  gone_quiet: {
    word: "Gone quiet", tone: "warning",
    note: "It sent spans in the range before this one and none in this one. A deploy that drops the Trailbeam package or its settings stops a service's spans without an error anywhere.",
  },
};

/** The most of a service's name the warning above the list shows (QV-862): ingest stores a name of any length. */
export const WARNING_NAME_MAX = 80;

/** `name` cut to WARNING_NAME_MAX characters (code points, so an emoji is never split) with "…" after it. */
export function shortName(name: string): string {
  const cps = Array.from(name.slice(0, WARNING_NAME_MAX * 2 + 2));
  return cps.length > WARNING_NAME_MAX ? `${cps.slice(0, WARNING_NAME_MAX - 1).join("")}…` : name;
}

/** The warning above the list in parts, when a service has gone quiet; null when none has. `name` is the one
    service's shortened name (null when several have gone quiet), drawn in its own <bdi> so a right-to-left override
    in it can't reorder the sentence (QV-862); `who` is the sentence's subject in words, `rest` follows it. */
export function goneQuietWarning(rows: ServiceRow[]): { name: string | null; who: string; rest: string } | null {
  const gone = rows.filter((r) => r.state === "gone_quiet").map((r) => r.name);
  if (gone.length === 0) return null;
  const name = gone.length === 1 ? shortName(gone[0]) : null;
  return { name, who: name ?? `${gone.length} services`,
    rest: " sent spans in the range before this one and none in this one. If a deploy went out in between, check that it still installs the Trailbeam package and sets its settings." };
}

/** The warning above the list as plain text, the name shortened and between Unicode isolates (U+2068, U+2069,
    the plain-text <bdi>); null when no service has gone quiet. */
export function goneQuietText(rows: ServiceRow[]): string | null {
  const w = goneQuietWarning(rows);
  return w && `${w.name === null ? w.who : `\u2068${w.name}\u2069`}${w.rest}`;
}

/** "just now", "12s ago", "3 min ago", "5h ago", "2 days ago", as the hosted app writes it. */
export function agoText(ms: number, now: number): string {
  const s = Math.max(0, Math.round((now - ms) / 1000));
  if (s < 10) return "just now";
  if (s < 60) return `${s}s ago`;
  const m = Math.round(s / 60);
  if (m < 60) return `${m} min ago`;
  const h = Math.round(m / 60);
  if (h < 48) return `${h}h ago`;
  return `${Math.round(h / 24)} days ago`;
}
