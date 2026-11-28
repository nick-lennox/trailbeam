/*
  Search by trace ID on the open-source server (QV-815): the top bar sends a trace ID to the message page, which
  opens the trace's one message or lists its messages, from /api/trace-messages.
  Run: npm test
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { lookupEmpty } from "../src/messages/empty.tsx";
import { shellSearchHref } from "../shell/frame.tsx";
import { TRACE_DAYS, TraceList, traceMessagesPath, traceOutcome, type TraceMessages } from "../shell/message.tsx";

const TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";
const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/\s+/g, " ").trim();
const found = (...ids: string[]): TraceMessages =>
  ({ trace_id: TRACE, from_ms: 0, to_ms: 1, messages: ids.map((id, i) => ({ message_id: id, last_seen_ms: Date.UTC(2026, 10, 28, 9, 30, 15) - i * 1000 })) });

test("the top bar sends a trace ID to the message page, as its 32 hex digits", () => {
  assert.equal(shellSearchHref(TRACE), `/message?id=${TRACE}`);
  assert.equal(shellSearchHref(TRACE.toUpperCase()), `/message?id=${TRACE.toUpperCase()}`, "as typed: it could be a message ID");
  assert.equal(shellSearchHref(`trace:${TRACE.toUpperCase()}`), `/message?id=${TRACE}`);
  assert.equal(shellSearchHref(`00-${TRACE}-00f067aa0ba902b7-01`), `/message?id=${TRACE}`, "a traceparent header");
  assert.equal(shellSearchHref("5fea7756-0ea4-451a-a703-a558b933e274"), "/message?id=5fea7756-0ea4-451a-a703-a558b933e274");
});

test("the message page asks the server for the trace's messages over the last 7 days", () => {
  assert.equal(TRACE_DAYS, 7);
  assert.equal(traceMessagesPath(TRACE), `/api/trace-messages?trace_id=${TRACE}&since_s=604800&limit=20`);
});

test("one message opens, several are listed, none is the not-found copy", () => {
  assert.deepEqual(traceOutcome(found("m-a")), { open: "m-a" });
  assert.equal(traceOutcome(found("m-a", "m-b")), "list");
  assert.equal(traceOutcome(found()), null);
  const none = lookupEmpty(TRACE, false, TRACE_DAYS);
  assert.match(text(renderToStaticMarkup(h("div", null, none.title, none.detail))),
    /No message with the ID 4bf9\S+ , or with a span in that trace, has reached Trailbeam\.\s?A trace ID finds the messages with a span in that trace in the last 7 days\./);
});

test("the list links each message to its timeline, newest first", () => {
  const html = renderToStaticMarkup(h(TraceList, { trace: TRACE, found: found("m-a", "~rabbitmq~order-7") }));
  assert.match(text(html), new RegExp(`^Messages in this trace 2 messages with a span in the trace ${TRACE} in the last 7 days, most recently active first\\. m-a Last seen 2026-11-28 09:30:15 UTC order-7 Last seen 2026-11-28 09:30:14 UTC$`));
  assert.match(html, /href="\/message\?id=m-a"/);
  assert.match(html, /href="\/message\?id=~rabbitmq~order-7"/);
  // values in mono, never the words around them
  assert.doesNotMatch(html, /font-mono[^>]*>Last seen/);
  assert.doesNotMatch(html, /title=/);
});
