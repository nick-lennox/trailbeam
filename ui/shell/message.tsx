/*
  The message page at /message?id=<message ID> (and &tab=body for the Body tab), drawn with the shared MessagePage
  (@trailbeam/ui/design) in the shell's frame (frame.tsx), with ShellSearch in its top bar. It reads
  /api/messages/{id} and, on the Body tab, /api/messages/{id}/body on the same origin. Anyone who can reach the
  page can read the body (bodyAccess says who that is on this server), so the Body tab is always there.
  A message in a dead-letter queue gets the shared "Redrive whole DLQ" in the actions slot while redrive is on
  (redrive.tsx, QV-590: AWS on and the queue named), and the "redriven" notice once a redrive of its queue started.
  The cause slot stays empty until its feature issue makes it a shared view.
  An ID with no message that is a trace ID (traceIdOf) opens the trace's message, or lists its messages when it has
  several: /api/trace-messages over the last TRACE_DAYS days (QV-815). The top bar's search sends a trace ID here.
*/
import { useEffect, useState } from "react";
import {
  BodyPanel, EmptyState, lookupEmpty, redrivenNotice, shownId, storeIsEmpty, traceIdOf,
  type EmptyStateProps, type MessageBody, type MessageHrefs, type MessageTab, type RedriveGateAnswer, type Timeline,
} from "../src/index.ts";
import { RABBITMQ } from "../src/systems.ts";
import { stillInDlq } from "../src/model/dlq.ts";
import { utc } from "../src/queue/model.ts";
import { MessageFrame, MessagePage, Redrive, UiLink } from "../src/design/index.ts";
import { ApiError, bodyAccess, getHealth, getJSON, messageHref, tenantHref, useMe } from "./chrome.tsx";
import { ShellFrame, ShellSearch, shellPlaceHref } from "./frame.tsx";
import { SHELL_REDRIVE, redriveGates, useRedrive } from "./redrive.tsx";

type State = { kind: "loading" } | { kind: "missing" } | { kind: "error"; message: string } | { kind: "not-found"; empty: EmptyStateProps }
  | { kind: "trace"; trace: string; found: TraceMessages } | { kind: "ok"; t: Timeline };

/** /api/trace-messages: the messages with a span in a trace, most recently active first. */
export type TraceMessages = { trace_id: string | null; from_ms: number; to_ms: number; messages: { message_id: string; last_seen_ms: number }[] };

/** How far back a trace ID is looked for. */
export const TRACE_DAYS = 7;
export const TRACE_LIMIT = 20;
export const traceMessagesPath = (trace: string) =>
  `/api/trace-messages?trace_id=${encodeURIComponent(trace)}&since_s=${TRACE_DAYS * 86_400}&limit=${TRACE_LIMIT}`;

/** What a trace's messages open: the one message, the list of several, or nothing (the not-found copy). */
export function traceOutcome(found: TraceMessages): { open: string } | "list" | null {
  if (found.messages.length === 1) return { open: found.messages[0].message_id };
  return found.messages.length > 1 ? "list" : null;
}
type BodyState = { kind: "loading" } | { kind: "error"; message: string } | { kind: "ok"; v: MessageBody };

const HINTS = {
  not_opted_in: <>To keep this queue&rsquo;s bodies from now on, add it to <code className="font-mono text-caption">TRAILBEAM_STORE_BODIES</code> on the server.</>,
};

/** The shell's links for the message page: the Messages list is /, a queue's messages are /?queue=<name>. */
export function shellMessageHrefs(id: string): MessageHrefs {
  const here = messageHref(id);
  return {
    messages: "/",
    queue: (name) => `/?queue=${encodeURIComponent(name)}`,
    place: (kind, name) => shellPlaceHref(kind, name),
    tenant: tenantHref,
    message: messageHref,
    tab: (k: MessageTab) => (k === "body" ? `${here}&tab=body` : here),
  };
}

/** The key a RabbitMQ message of this ID would have, for an ID that is no system's key yet; null otherwise. */
export const rabbitKeyOf = (id: string): string | null => (id && !id.startsWith("~") ? `~${RABBITMQ}~${id}` : null);

const jsonLink = (path: string) => <a className="font-mono text-caption text-brand hover:underline" href={path}>{path}</a>;

export function MessageShellPage() {
  const params = new URLSearchParams(location.search);
  const id = params.get("id")?.trim() ?? "";
  const tab: MessageTab = params.get("tab") === "body" ? "body" : "timeline";
  const [state, setState] = useState<State>(id ? { kind: "loading" } : { kind: "missing" });
  const [body, setBody] = useState<BodyState>({ kind: "loading" });
  const me = useMe();
  const redrive = useRedrive();
  const [gate, setGate] = useState<RedriveGateAnswer | null>(null);

  useEffect(() => {
    if (!id) return;
    document.title = `Message ${id}, Trailbeam`;
    getJSON<Timeline>(`/api/messages/${encodeURIComponent(id)}`)
      .then((t) => setState({ kind: "ok", t }))
      .catch(async (e: Error) => {
        if (!(e instanceof ApiError && e.status === 404)) return setState({ kind: "error", message: e.message });
        // a trace ID (QV-815): its one message opens, several are listed
        const trace = traceIdOf(id);
        if (trace) {
          const found = await getJSON<TraceMessages>(traceMessagesPath(trace)).catch(() => null);
          const go = found && traceOutcome(found);
          if (go === "list") return setState({ kind: "trace", trace, found: found! });
          if (go) {
            const u = new URL(location.href);
            u.searchParams.set("id", go.open);
            u.searchParams.delete("tab");
            return location.replace(u.toString());
          }
        }
        // an ID as a RabbitMQ publisher set it: the message's key is ~rabbitmq~<ID> (QV-308), so open it under its key
        const rabbit = rabbitKeyOf(id);
        if (rabbit && await getJSON<Timeline>(`/api/messages/${encodeURIComponent(rabbit)}`).then(() => true, () => false)) {
          const u = new URL(location.href);
          u.searchParams.set("id", rabbit);
          return location.replace(u.toString());
        }
        const empty = await getHealth(5000).then(storeIsEmpty, () => false);
        setState({ kind: "not-found", empty: lookupEmpty(id, empty, traceIdOf(id) ? TRACE_DAYS : undefined) });
      });
  }, [id]);

  useEffect(() => {
    if (!id || tab !== "body") return;
    fetch(`/api/messages/${encodeURIComponent(id)}/body`)
      .then(async (r) => (r.ok ? setBody({ kind: "ok", v: (await r.json()) as MessageBody }) : setBody({ kind: "error", message: `Trailbeam answered ${r.status}.` })))
      .catch(() => setBody({ kind: "error", message: "Couldn't reach Trailbeam's API." }));
  }, [id, tab]);

  // its dead-letter queue's gate, with the account and region from its spans, while redrive is on; none once it was
  // deleted or purged from the DLQ, as there is nothing of it left to redrive (QV-795)
  const inDlq = state.kind === "ok" && stillInDlq(state.t) ? state.t.current_queue : null;
  useEffect(() => {
    if (!inDlq || !redrive.view?.on) return setGate(null);
    let live = true;
    redriveGates([{ name: inDlq, messageId: id }]).then((g) => live && setGate(g[0] ?? null), () => live && setGate(null));
    return () => { live = false; };
  }, [inDlq, id, redrive.view?.on]);

  const href = shellMessageHrefs(id);

  if (state.kind !== "ok") {
    return (
      <ShellFrame path="/message">
        <MessageFrame href={href} id={(state.kind !== "trace" && id) || undefined} search={<ShellSearch />}>
          {state.kind === "loading" && <p className="text-sm text-ink-3">Loading the timeline</p>}
          {state.kind === "missing" && <p className="text-sm text-ink-2">Enter a message ID to see its timeline.</p>}
          {state.kind === "error" && <p className="text-sm text-ink-2" role="alert">{state.message}</p>}
          {state.kind === "not-found" && <EmptyState {...state.empty} />}
          {state.kind === "trace" && <TraceList trace={state.trace} found={state.found} />}
        </MessageFrame>
      </ShellFrame>
    );
  }

  const api = `/api/messages/${encodeURIComponent(id)}`;
  const t = state.t;
  const dlq = gate?.dlq ?? (t.in_dead_letter_queue ? { name: t.current_queue, account: null, region: null } : null);
  // after a redrive of its dead-letter queue, the message is back on its source queue under a new message ID
  const redriven = dlq && redrive.view?.log.length ? redrivenNotice(redrive.view.log, { messageId: t.message_id, dlq, lastSeen: Date.parse(t.last_seen) }) : null;
  const changed = () => redrive.reload();
  const bodyView = (
    <>
      {body.kind === "loading" && <p className="px-5 py-5 text-sm text-ink-3 md:px-7">Loading the body</p>}
      {body.kind === "error" && <p className="px-5 py-5 text-sm text-ink-2 md:px-7" role="alert">{body.message}</p>}
      {body.kind === "ok" && <BodyPanel view={body.v} access={bodyAccess(me)} hints={HINTS} />}
    </>
  );
  return (
    <ShellFrame path="/message">
      <MessagePage
        t={state.t}
        href={href}
        tab={tab}
        body={bodyView}
        tenant={body.kind === "ok" && body.v.kind === "body" ? body.v.tenant : null}
        search={<ShellSearch />}
        notices={redriven ? [redriven] : undefined}
        actions={dlq && gate && redrive.view?.on ? (
          <Redrive label="Redrive whole DLQ" className="justify-items-end text-right" actions={SHELL_REDRIVE} onChanged={changed}
            logHint="The redrive log on Stuck says when the queue is empty."
            targets={[{ dlq, messageIds: [t.message_id], newest: Date.parse(t.last_seen), gate: gate.ok ? { ok: true } : { ok: false, reason: gate.reason } }]} />
        ) : undefined}
        footer={tab === "body"
          ? <>The same data as JSON: {jsonLink(`${api}/body`)}</>
          : <>Times are in UTC. Steps are in an order only where something observed proves it. Dashed steps are inferred. The same data as JSON: {jsonLink(api)}</>}
      />
    </ShellFrame>
  );
}

/** A trace's messages, when it has several (QV-815): each opens its timeline. */
export function TraceList({ trace, found }: { trace: string; found: TraceMessages }) {
  const n = found.messages.length;
  return (
    <section aria-labelledby="trace-messages">
      <h1 id="trace-messages" className="font-serif text-title-sm text-ink">Messages in this trace</h1>
      <p className="mt-1 text-sm text-ink-2">
        {n === TRACE_LIMIT ? `The ${n} most recently active messages` : `${n} messages`} with a span in the trace{" "}
        <code className="font-mono text-caption">{trace}</code> in the last {TRACE_DAYS} days, most recently active first.
      </p>
      <ul className="mt-4 max-w-3xl divide-y divide-line rounded-lg border border-line bg-surface">
        {found.messages.map((m) => (
          <li key={m.message_id} className="flex flex-wrap items-baseline gap-x-4 gap-y-1 px-4 py-2.5 text-sm">
            <UiLink href={messageHref(m.message_id)} className="min-w-0 break-all font-mono text-caption text-brand hover:underline">{shownId(m.message_id)}</UiLink>
            <span className="ml-auto text-ink-3">Last seen <span className="font-mono text-caption">{utc(m.last_seen_ms, { date: true, seconds: true })}</span> UTC</span>
          </li>
        ))}
      </ul>
    </section>
  );
}
