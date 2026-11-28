/*
  The Services list (QV-816): each service's last span, version and state, a warning when one has gone quiet, and
  the open-source Services page's range and query. The hosted Connections page draws the same ServicesList.
  Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { ServicesList } from "../src/design/index.ts";
import { REPORTING_MS, WARNING_NAME_MAX, cappedText, goneQuietText, goneQuietWarning, serviceState, shortName, servicesOf, type ServicesAnswer } from "../src/index.ts";
import { DEFAULT_SERVICES_RANGE, servicesHref, servicesQuery, servicesTime } from "../shell/services.tsx";
import { shellItems } from "../shell/frame.tsx";

const NOW = Date.UTC(2026, 10, 28, 12, 0, 0);
const MIN = 60_000;
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/\s+/g, " ").trim();
const answer: ServicesAnswer = {
  from_ms: NOW - 1440 * MIN, to_ms: NOW, previous_from_ms: NOW - 2880 * MIN,
  services: [
    { service: "billing-worker", spans: 0, last_span_ms: NOW - 1500 * MIN, version: "1.8.0", gone_quiet: true },
    { service: "orders-api", spans: 1204, last_span_ms: NOW - 2 * MIN, version: "2.4.0", gone_quiet: false },
    { service: "audit", spans: 3, last_span_ms: NOW - 90 * MIN, version: null, gone_quiet: false },
  ],
  total: 3, capped: false,
};

test("a list the server cut short says how many services there are (QV-860)", () => {
  assert.equal(cappedText(answer), null);
  assert.equal(cappedText({ ...answer, total: 100_000, capped: true }),
    "Showing the 3 busiest of 100,000 services. A service.name that holds a pod name or request ID makes a service of each.");
});

test("a service is reporting while its last span is under 15 minutes old, and gone quiet when the server says so", () => {
  assert.equal(serviceState(NOW - REPORTING_MS + 1, NOW), "reporting");
  assert.equal(serviceState(NOW - REPORTING_MS, NOW), "quiet");
  assert.equal(serviceState(NOW, NOW, true), "gone_quiet");
  assert.deepEqual(servicesOf(answer, NOW).map((r) => [r.name, r.state, r.version]),
    [["billing-worker", "gone_quiet", "1.8.0"], ["orders-api", "reporting", "2.4.0"], ["audit", "quiet", null]]);
});

test("the list shows each service's version, state, last span and spans, and warns about one gone quiet", () => {
  const html = renderToStaticMarkup(h(ServicesList, { rows: servicesOf(answer, NOW), now: NOW, spansWord: "spans in this range" }));
  const t = text(html);
  assert.match(t, /^billing-worker sent spans in the range before this one and none in this one\./);
  // the phone line under the version (QV-853), then the md columns
  assert.match(t, /billing-worker Version 1\.8\.0 Last span 25h ago , no spans in this range Gone quiet Last span 25h ago No spans in this range/);
  assert.match(t, /orders-api Version 2\.4\.0 Last span 2 min ago , 1,204 spans in this range Reporting Last span 2 min ago 1,204 spans in this range/);
  assert.match(t, /audit No service\.version Last span 2h ago , 3 spans in this range Quiet Last span 2h ago 3 spans in this range/);
  assert.equal(html.match(/md:hidden/g)?.length, 3, "every row has the phone line");
  assert.match(html, /role="note"/, "the warning is the design system's Caution");
  assert.doesNotMatch(html, /\stitle="/, "hover notes are the Tooltip, never title");
  assert.doesNotMatch(t, /[—→·]/);
  // values are mono, labels are not
  assert.match(html, /Version <span class="font-mono[^"]*">2\.4\.0<\/span>/);
});

test("no warning when nothing has gone quiet; a hosted row shows its line about the service", () => {
  assert.equal(goneQuietText([]), null);
  const html = renderToStaticMarkup(h(ServicesList, { now: NOW,
    rows: [{ name: "orders-api", about: "Python, package 0.4.2", lastSpanMs: NOW - 5000, spans: 12, state: "reporting" }] }));
  assert.doesNotMatch(html, /role="note"/);
  assert.match(text(html), /orders-api Python, package 0\.4\.2 Last span just now , 12 spans Reporting Last span just now 12 spans/);
  assert.doesNotMatch(text(html), /service\.version/, "no version line where the host gives none");
  assert.equal(goneQuietText([{ name: "a", lastSpanMs: 0, spans: 0, state: "gone_quiet" }, { name: "b", lastSpanMs: 0, spans: 0, state: "gone_quiet" }])?.split(" in ")[0],
    "2 services sent spans");
});

test("the Services page opens on a day, names its range in the URL and asks for both ends of it", () => {
  assert.equal(DEFAULT_SERVICES_RANGE, "1d");
  const t = servicesTime("", NOW);
  assert.equal(t.preset, "1d");
  assert.equal(servicesHref(t), "/services?range=1d");
  assert.equal(servicesQuery({ from: 1000, to: 5000 }), "from_ms=1000&to_ms=4999");
  assert.equal(servicesTime("?range=7d", NOW).preset, "7d");
});

test("Services is in the sidebar for anyone, and the page has one time range", () => {
  const items = shellItems(null, "/services").flat();
  assert.ok(items.some((i) => i.href === "/services" && i.label === "Services"));
  const src = readFileSync(new URL("../shell/services.tsx", import.meta.url), "utf8");
  assert.equal(src.match(/<TimePicker/g)?.length, 1);
});

test("the warning shortens a long service name, lets it wrap and keeps a right-to-left override inside it (QV-862)", () => {
  const long = "x".repeat(5000);
  const row = (name: string) => [{ name, lastSpanMs: NOW - 1500 * MIN, spans: 0, state: "gone_quiet" as const }];
  const html = renderToStaticMarkup(h(ServicesList, { now: NOW, rows: row(long) }));
  const bdi = html.match(/<bdi class="([^"]*)">([^<]*)<\/bdi>/);
  assert.ok(bdi, "the name is its own <bdi>");
  assert.match(bdi[1], /\bbreak-all\b/, "an unbroken name wraps instead of widening the page");
  assert.equal(bdi[2], `${"x".repeat(WARNING_NAME_MAX - 1)}…`);
  assert.match(text(html), /x… sent spans in the range before this one/);
  // the plain-text warning: the same shortened name, between isolates
  assert.equal(goneQuietText(row(long))?.split(" sent")[0], `⁨${"x".repeat(WARNING_NAME_MAX - 1)}…⁩`);
  // a right-to-left override stays inside the <bdi>; a short name is shown whole; an emoji is never split
  const rlo = renderToStaticMarkup(h(ServicesList, { now: NOW, rows: row("pay‮ments") }));
  assert.match(rlo, /<bdi class="[^"]*">pay‮ments<\/bdi> sent spans/);
  assert.equal(shortName("orders-api"), "orders-api");
  assert.equal(shortName("🚀".repeat(WARNING_NAME_MAX)), "🚀".repeat(WARNING_NAME_MAX));
  assert.equal(shortName("🚀".repeat(WARNING_NAME_MAX + 1)), `${"🚀".repeat(WARNING_NAME_MAX - 1)}…`);
  // several gone quiet: counted, no name
  assert.equal(goneQuietWarning([...row("a"), ...row("b")])?.name, null);
});
