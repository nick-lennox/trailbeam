/*
  A rule's warn and crit limits (QV-661). A limit counts only when it is a finite number: null (a field cleared in the
  JSON editor), NaN, ±Infinity, a string or true sets none, as the server's alerts.is_limit has it. A definition from
  the JSON editor or the API isn't checked field by field, so a rule can carry any of these. toneOf runs the shared
  cases in contract/fixtures/alerts-parity.json too, which the server's tone_of runs (python/tests/server/test_alerts.py).
*/
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { hasLimit, isLimit, toneOf, type Rule } from "../src/dashboards/index.ts";

const r = (o: Record<string, unknown>) => o as unknown as Rule;

test("toneOf: the shared alerts-parity cases", () => {
  const f = JSON.parse(readFileSync(new URL("../../contract/fixtures/alerts-parity.json", import.meta.url), "utf8")) as { toneOf: { name: string; value: number; rule: Rule | null; expected: string | null }[] };
  assert.ok(f.toneOf.length > 0);
  for (const c of f.toneOf) assert.equal(toneOf(c.value, c.rule ?? undefined), c.expected, c.name);
});

test("toneOf: a limit that isn't a finite number sets none", () => {
  for (const [v, rule, want] of [
    [5, { warn: null, crit: 10 }, "good"], [11, { warn: null, crit: 10 }, "critical"], [5, { warn: null }, null],
    [-1, { crit: null, below: true }, null], [7, { warn: "5", crit: 10 }, "good"], [5, { crit: true }, null],
    [5, { warn: NaN, crit: 10 }, "good"], [5, { crit: NaN }, null], [5, { warn: Infinity }, null],
    [-1, { crit: -Infinity, below: true }, null], [NaN, { warn: 5 }, "good"], [0.001, { crit: 0 }, "critical"],
  ] as [number, Record<string, unknown>, string | null][]) assert.equal(toneOf(v, r(rule)), want, `${v} ${JSON.stringify(rule)}`);
});

test("isLimit and hasLimit", () => {
  assert.deepEqual([0, -2.5, null, NaN, Infinity, "5", true, undefined].map(isLimit), [true, true, false, false, false, false, false, false]);
  assert.deepEqual([undefined, null, {}, { warn: null }, { crit: NaN, warn: "1" }, { below: true }, { crit: 0 }, { warn: null, crit: 3 }].map((x) => hasLimit(x as Rule)),
    [false, false, false, false, false, false, true, true]);
});
