/*
  QV-833: triage on the open-source Issues pages. The shared views (src/triage: the row control and its menu, the
  cause panel, the status filters) and the shell's wiring to /api/triage (shell/triage.tsx): which route each change
  goes to, with what body; who sees controls; and what the list and the panel draw. Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { createElement as h, type ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import type { CausePage } from "../src/causes/types.ts";
import { OPEN, type People, type ThreadItem, type Triage } from "../src/model/triage.ts";
import type { CauseLite, TriageActions } from "../src/triage/types.ts";

const NOW = Date.UTC(2026, 10, 28, 12, 0);

function withLocation<T>(pathname: string, search: string, run: () => Promise<T>): Promise<T> {
  const g = globalThis as { location?: unknown; window?: unknown };
  const before = [g.location, g.window];
  g.location = { search, pathname, origin: "http://localhost", hash: "" };
  g.window = { location: g.location };
  return run().finally(() => { [g.location, g.window] = before; });
}

/* every call the views make, and what each answers */
function recorder(answer: (method: string, path: string, body: unknown) => unknown = () => ({ token: "tok" })) {
  const calls: { method: string; path: string; body: unknown }[] = [];
  const send = (async (method: string, path: string, body?: unknown) => {
    calls.push({ method, path, body });
    const a = answer(method, path, body);
    if (a instanceof Error) throw a;
    return a;
  }) as never;
  return { calls, send };
}

test("each change goes to its /api/triage route, with the hosted app's field names", async () => {
  const { shellTriageActions } = await import("../shell/triage.tsx");
  const { calls, send } = recorder();
  const a = shellTriageActions(send);
  assert.deepEqual(await a.setStatus("abc123", { status: "resolved", mode: "next_version" }), { ok: true, token: "tok" });
  await a.setStatus("abc123", { status: "ignored", more: 10 });
  await a.setStatus("abc123", { status: "ignored", forS: null });
  assert.deepEqual(await a.assign("abc123", "7"), { ok: true, token: "tok" });
  await a.assign("abc123", null);
  assert.deepEqual(await a.addNote("abc123", "Looking at it", null), { ok: true });
  await a.addNote("abc123", "This one", "m-1");
  await a.editNote("n1", "Fixed");
  await a.deleteNote("n1");
  await a.undo("tok");
  assert.deepEqual(calls, [
    { method: "POST", path: "/api/triage/causes/abc123/status", body: { status: "resolved", mode: "next_version" } },
    { method: "POST", path: "/api/triage/causes/abc123/status", body: { status: "ignored", more: 10 } },
    { method: "POST", path: "/api/triage/causes/abc123/status", body: { status: "ignored", forS: null } },
    { method: "POST", path: "/api/triage/causes/abc123/assign", body: { assignee: "7" } },
    { method: "POST", path: "/api/triage/causes/abc123/assign", body: { assignee: null } },
    { method: "POST", path: "/api/triage/causes/abc123/notes", body: { body: "Looking at it" } },
    { method: "POST", path: "/api/triage/causes/abc123/notes", body: { body: "This one", messageId: "m-1" } },
    { method: "PATCH", path: "/api/triage/notes/n1", body: { body: "Fixed" } },
    { method: "DELETE", path: "/api/triage/notes/n1", body: undefined },
    { method: "POST", path: "/api/triage/undo", body: { token: "tok" } },
  ]);
});

test("a change with nothing to undo answers no token; a refusal is the server's sentence", async () => {
  const { shellTriageActions } = await import("../shell/triage.tsx");
  const quiet = shellTriageActions(recorder(() => ({ token: null })).send);
  assert.deepEqual(await quiet.setStatus("a", { status: "open" }), { ok: true, token: null });
  const no = shellTriageActions(recorder(() => new Error("You can read triage here but not change it.")).send);
  assert.deepEqual(await no.assign("a", "1"), { ok: false, error: "You can read triage here but not change it." });
  assert.deepEqual(await no.addNote("a", "x", null), { ok: false, error: "You can read triage here but not change it." });
});

test("who may change triage, as the server decides it", async () => {
  const { triageAccess } = await import("../shell/triage.tsx");
  const user = (role: string) => ({ auth: "accounts", via: "session", user: { id: 1, email: "a@example.com", name: "Ana", role } }) as never;
  assert.deepEqual(triageAccess({ auth: "off", via: "none", user: null }), { canAct: true, canAssign: false, moderator: true }, "accounts off: anyone in acts, nobody to assign to");
  assert.deepEqual(triageAccess({ auth: "token", via: "shared_token", user: null }), { canAct: true, canAssign: false, moderator: true }, "the shared token, as the other write routes");
  assert.deepEqual(triageAccess(user("member")), { canAct: true, canAssign: true, moderator: false });
  assert.deepEqual(triageAccess(user("admin")), { canAct: true, canAssign: true, moderator: true });
  assert.deepEqual(triageAccess(user("viewer")), { canAct: false, canAssign: true, moderator: false }, "a role that may only read sees no control");
});

const CAUSE: CauseLite = { id: "abc123", label: "billing-fn raised TypeError", versions: [], href: "/issues/abc123" };
const stub = (): TriageActions & { log: string[] } => {
  const log: string[] = [];
  const ok = (s: string) => async () => { log.push(s); return { ok: true as const, token: "t" }; };
  return {
    log,
    setStatus: async (id, f) => { log.push(`status ${id} ${JSON.stringify(f)}`); return { ok: true, token: "t" }; },
    assign: async (id, who) => { log.push(`assign ${id} ${who}`); return { ok: true, token: "t" }; },
    addNote: ok("note"), editNote: ok("edit"), deleteNote: ok("delete"), undo: ok("undo"),
  };
};

test("the menu: every pick for an open cause, and what each sends", async () => {
  const { menuItems } = await import("../src/triage/TriageMenu.tsx");
  const a = stub();
  const items = menuItems("all", OPEN, CAUSE, a, "7");
  const labels = items.map((i) => ("sep" in i ? "-" : i.label));
  assert.deepEqual(labels, ["Assign to me", "Assign to…", "-", "Resolve", "Resolve in a new version", "-", "Ignore for 1 hour", "Ignore for 24 hours", "Ignore for 7 days",
    "Ignore until 10 more messages", "Ignore until 100 more messages", "Ignore until someone takes it off", "-", "Add a note…"]);
  const pick = (k: string) => items.find((i) => i.key === k) as { run: () => Promise<unknown>; disabled?: string; hint?: string; go?: string; toast?: string };
  assert.deepEqual(["i3600", "i86400", "i604800"].map((k) => pick(k).toast), ["Ignored for 1 hour.", "Ignored for 24 hours.", "Ignored for 7 days."]);
  assert.match(pick("next").disabled ?? "", /doesn't report service\.version/, "no versions: resolving in a new version is off, and says why");
  for (const k of ["me", "resolve", "i3600", "m100", "iforever"]) await pick(k).run();
  assert.deepEqual(a.log, [
    "assign abc123 7", 'status abc123 {"status":"resolved"}', 'status abc123 {"status":"ignored","forS":3600}',
    'status abc123 {"status":"ignored","more":100}', 'status abc123 {"status":"ignored","forS":null}',
  ]);
  assert.equal((items.at(-1) as { go: string }).go, "/issues/abc123#notes", "Add a note goes to the issue's note box");
  const v = menuItems("resolve", OPEN, { ...CAUSE, versions: ["1.4.3"] }, a, "7");
  assert.equal((v[1] as { hint?: string }).hint, "Failures on 1.4.3 won't count against it.");
});

test("the menu: a resolved cause reopens, an ignored one stops, an assigned one unassigns; no people, no assign", async () => {
  const { menuItems } = await import("../src/triage/TriageMenu.tsx");
  const a = stub();
  const keys = (t: Triage, can = true) => menuItems("all", t, CAUSE, a, "7", can).map((i) => i.key);
  assert.deepEqual(keys({ ...OPEN, status: "resolved", assignee: "7" }).slice(0, 4), ["to", "un", "s1", "reopen"], "assigned to me: no Assign to me");
  assert.ok(keys({ ...OPEN, status: "ignored" }).includes("unignore"));
  assert.ok(!keys({ ...OPEN, status: "ignored" }).includes("i3600"));
  assert.deepEqual(keys(OPEN, false).slice(0, 2), ["resolve", "next"], "accounts off: the menu starts at Resolve");
  const un = menuItems("assign", { ...OPEN, assignee: "9" }, CAUSE, a, "7").find((i) => i.key === "un") as { run: () => Promise<unknown> };
  await un.run();
  assert.deepEqual(a.log, ["assign abc123 null"]);
});

/* the parity fixture's causes, as /api/causes answers them */
function causePage(): { page: CausePage; at: number; ids: string[] } {
  const f = JSON.parse(readFileSync(new URL("./fixtures/viewmodel-parity.json", import.meta.url), "utf8"));
  const a = f.answers.python;
  const page = {
    older_than_s: 300, from_ms: null, to_ms: null, capped: false, read_limit: 5000, total: a.cause_messages.length, in_dead_letter_queue: 0,
    groups: a.causes, dead_letter_queues: [], cause: null, listed: a.cause_messages.length, messages: a.cause_messages,
  } as CausePage;
  return { page, at: f.nowMs, ids: a.causes.map((g: { id: string }) => g.id) };
}
const PEOPLE: People = { me: "7", names: { "7": "Ana", "9": "Sam" }, members: ["7", "9"] };
const me = (role: "admin" | "member" | "viewer") => ({ auth: "accounts", via: "session", user: { id: 7, email: "ana@example.com", name: "Ana", role } }) as never;
const NO_ALERTS = { state: { kind: "off" }, rules: {}, load: async () => {} } as never;

async function list(search: string, causes: Record<string, Triage>, who = me("member")) {
  const { page, at } = causePage();
  return withLocation("/issues", search, async () => {
    const { IssuesBody, readIssuesUrl } = await import("../shell/issues.tsx");
    return renderToStaticMarkup(h(IssuesBody, {
      u: readIssuesUrl(search, at), got: { page, at, asked: "/api/causes?limit=1000", storeEmpty: false },
      triage: { causes, people: PEOPLE, assignable: [{ id: "7", name: "Ana" }, { id: "9", name: "Sam" }] }, me: who,
      alerts: NO_ALERTS, redrive: { view: null, reload: () => {} }, changed: () => {},
    }));
  });
}

test("the list: the status filters with their counts, Open by default, a resolved issue under Resolved only", async () => {
  const { ids: [a, b] } = causePage();
  const causes = { [a]: { ...OPEN, assignee: "9", notes: 2 }, [b]: { ...OPEN, status: "resolved" as const, statusBy: "7", statusAt: NOW } };
  const open = await list("", causes);
  assert.match(open, /<nav aria-label="Which issues"/);
  for (const [word, n, href] of [["Open", 1, "/issues"], ["Assigned to me", 0, "/issues?status=mine"], ["Unassigned", 0, "/issues?status=unassigned"], ["Resolved", 1, "/issues?status=resolved"], ["All", 2, "/issues?status=all"]] as const) {
    assert.match(open, new RegExp(`href="${href.replace(/[?]/g, "\\?")}"[^>]*>${word} <span[^>]*>${n}</span>`), word);
  }
  assert.match(open, new RegExp(`href="/issues/${a}"`));
  assert.doesNotMatch(open, new RegExp(`href="/issues/${b}"`), "the resolved issue leaves Open");
  assert.match(open, /1 resolved cause isn&#x27;t shown\./);
  assert.match(open, /2 notes\./, "the row says how many notes");
  assert.match(open, /aria-label="[^"]*: assigned to Sam, 2 notes\. Triage\."[^>]*data-triage-control=""/, "the row's triage control");
  assert.match(open, />Sam</, "the control reads the assignee");

  const resolved = await list("?status=resolved", causes);
  assert.match(resolved, new RegExp(`href="/issues/${b}\\?status=resolved"`), "an issue's link keeps the filter");
  assert.doesNotMatch(resolved, new RegExp(`href="/issues/${a}[?"]`));
  assert.match(resolved, />Resolved</, "the status tag");
  assert.doesNotMatch(open + resolved, /\stitle="/, "hover notes are the design system's Tooltip");
});

test("the list: a regressed issue says so; someone who may only read sees the state and no control", async () => {
  const { ids: [a] } = causePage();
  const causes = { [a]: { ...OPEN, regressed: true, regressedAt: NOW, regressedCount: 4, regressedVersion: "1.4.4", statusBy: "9", assignee: "9" } };
  const html = await list("", causes, me("viewer"));
  assert.match(html, />Regressed</);
  assert.match(html, /Regressed (\w+ \d+, )?\d\d:\d\d: 4 new failures, seen in 1\.4\.4\./);
  assert.doesNotMatch(html, /data-triage-control/, "no control for a reader");
  assert.match(html, />Sam</, "but who has it");
  assert.match(await list("", causes, me("admin")), /data-triage-control/);
});

test("the list: accounts off, the control reads Triage, as there is nobody to assign to", async () => {
  const html = await list("", {}, { auth: "off", via: "none", user: null } as never);
  assert.match(html, /data-triage-control=""[^>]*>.*?Triage<\/span>/s);
  assert.doesNotMatch(html, />Assign</);
});

test("the list without triage (a server that answers 404) is the list as before: every issue open, no filters", async () => {
  const { page, at, ids } = causePage();
  const html = await withLocation("/issues", "", async () => {
    const { IssuesBody, readIssuesUrl } = await import("../shell/issues.tsx");
    return renderToStaticMarkup(h(IssuesBody, { u: readIssuesUrl("?status=resolved", at), got: { page, at, asked: "x", storeEmpty: false }, alerts: NO_ALERTS, redrive: { view: null, reload: () => {} }, changed: () => {} }));
  });
  for (const id of ids) assert.match(html, new RegExp(`href="/issues/${id}`));
  assert.doesNotMatch(html, /Which issues|data-triage-control/);
});

const THREAD: ThreadItem[] = [
  { id: "n2", kind: "note", actor: "9", createdAt: NOW - 60_000, body: "Stripe was down, see https://status.stripe.com", messageId: "m-1", data: {}, editedAt: null, deletedAt: null, deletedBy: null },
  { id: "e1", kind: "resolved", actor: "7", createdAt: NOW - 120_000, body: null, messageId: null, data: { mode: "now" }, editedAt: null, deletedAt: null, deletedBy: null },
  { id: "n1", kind: "note", actor: "7", createdAt: NOW - 180_000, body: "Mine", messageId: null, data: {}, editedAt: NOW - 100_000, deletedAt: null, deletedBy: null },
];

async function panel(canAct: boolean, moderator = false, t: Triage = { ...OPEN, status: "resolved", statusBy: "7", statusAt: NOW - 120_000, assignee: "9" }) {
  const { TriageProvider } = await import("../src/triage/TriageProvider.tsx");
  const { CausePanel } = await import("../src/triage/CausePanel.tsx");
  return withLocation("/issues/abc123", "", async () => renderToStaticMarkup(h(TriageProvider, {
    actions: stub(), filter: "all", people: PEOPLE, members: [], now: NOW, canAct, children: h(CausePanel, {
      cause: CAUSE, t, thread: THREAD, total: 3, moderator, gone: false, messageHref: (id: string) => `/messages/${id}`,
    }) as ReactNode,
  })));
}

test("the cause panel: the status in a sentence, the buttons, the thread with links, and the note box", async () => {
  const html = await panel(true);
  assert.match(html, /Resolved by you 2 min ago\. Assigned to Sam\./);
  assert.match(html, />Assigned to Sam<.*>Reopen<.*>Ignore</s, "Assigned to Sam, Reopen and Ignore");
  assert.match(html, /You resolved this\./, "the activity line");
  assert.match(html, /href="https:\/\/status\.stripe\.com"/, "a link in a note");
  assert.match(html, /href="\/messages\/m-1"[^>]*>About message/, "the message the note is about");
  assert.match(html, /aria-label="Edit this note"/, "my note: Edit");
  assert.doesNotMatch(html, /Delete Sam&#x27;s note/, "a member can't delete someone else's note");
  assert.match(html, />Post note</);
  assert.match(html, /class="ui-tooltip|<time/, "times have a tooltip trigger");
  assert.doesNotMatch(html, /\stitle="/);
  assert.match(await panel(true, true), /aria-label="Delete Sam&#x27;s note"/, "an admin can");
});

test("the cause panel for someone who may only read: the status and the thread, no buttons, no note box, and why", async () => {
  const html = await panel(false);
  assert.match(html, /Resolved by you 2 min ago/);
  assert.match(html, /You resolved this\./);
  assert.match(html, /You can read triage here but not change it\./);
  assert.doesNotMatch(html, />Reopen<|>Post note<|aria-label="Edit this note"|<textarea/);
});

test("the triage views keep to the copy rules: no em dashes, arrows, dot-joined fragments or title attributes", () => {
  const dir = new URL("../src/triage/", import.meta.url);
  const shell = ["../shell/triage.tsx"].map((p) => new URL(p, import.meta.url));
  for (const f of [...readdirSync(dir).map((n) => new URL(n, dir)), ...shell]) {
    const src = readFileSync(f, "utf8");
    const strings = src.split("\n").filter((l) => !/^\s*(\/\/|\*|\/\*)/.test(l)).join("\n");
    assert.doesNotMatch(strings, /—/, `${f.pathname}: an em dash`);
    assert.doesNotMatch(strings, /[→←⇒]|->/, `${f.pathname}: an arrow`);
    assert.doesNotMatch(strings, / · /, `${f.pathname}: a dot-joined fragment`);
    assert.doesNotMatch(strings, /\stitle=/, `${f.pathname}: a title attribute`);
    assert.doesNotMatch(strings, /uppercase|tracking-/, `${f.pathname}: tracked capitals`);
  }
});
