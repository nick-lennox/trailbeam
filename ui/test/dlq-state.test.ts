/*
  QV-795: a message received and deleted from its dead-letter queue is not "In the DLQ". in_dead_letter_queue says its
  queue is a DLQ and stays true after the delete; stillInDlq is whether it is still there.
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { leftDlq, stillInDlq } from "../src/model/dlq.ts";
import { issueOf } from "../src/model/issues.ts";

test("still in the DLQ until deleted or purged from it", () => {
  for (const state of ["not_deleted", "processing"]) assert.equal(stillInDlq({ state, in_dead_letter_queue: true }), true, state);
  for (const state of ["deleted", "deleted_inferred", "purged"]) {
    assert.equal(stillInDlq({ state, in_dead_letter_queue: true }), false, state);
    assert.equal(leftDlq({ state, in_dead_letter_queue: true }), true, state);
  }
  assert.equal(stillInDlq({ state: "not_deleted", in_dead_letter_queue: false }), false);
  assert.equal(leftDlq({ state: "deleted", in_dead_letter_queue: false }), false);
});

test("an issue's State now and lifespans count only messages still in the DLQ", () => {
  const g = {
    id: "g1", kind: "dead_lettered", label: "Moved to the DLQ", queue: "orders", inferred: false, tenants: [], versions: [], consumer: null,
    count: 2, counts: { dead_lettered: 2, stuck: 0 }, firstMs: 0, lastMs: 2000, times: [],
  } as unknown as Parameters<typeof issueOf>[0];
  const at = (s: number) => new Date(s * 1000).toISOString();
  const items = [
    { message_id: "a", cause: "g1", state: "not_deleted", in_dead_letter_queue: true, current_queue: "orders-dlq", deliveries: 3, first_seen: at(0), last_seen: at(1) },
    { message_id: "b", cause: "g1", state: "deleted", in_dead_letter_queue: true, current_queue: "orders-dlq", deliveries: 4, first_seen: at(0), last_seen: at(2) },
  ];
  const issue = issueOf(g, items, 10_000);
  const now = issue.breakdowns.find((b) => b.label === "State now")!;
  assert.deepEqual(now.rows.map((r) => [r.value, r.n]), [["Deleted from the DLQ", 1], ["In the DLQ", 1]]);
  assert.deepEqual(issue.lifespans.map((l) => l.state).sort(), ["dlq", "done"]);
  assert.equal(issue.dlq, "orders-dlq");
});
