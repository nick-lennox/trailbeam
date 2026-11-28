"use client";
/*
  One message drawn across lanes (QV-773), above the step list on the message page in both products. Each lane is a
  party that can hold the message; time runs left to right; the message is one line that moves between lanes. One
  step is open at a time and its events show underneath. Moved here from the hosted app's sample page
  (components/app/MessageLanes.tsx), so real messages show it too; its model is lanes.ts.

  The drawing is laid out in real pixels at the width it is given, never scaled, so its text and strokes are the same
  size as the rest of the page however wide the window is. Before it knows its width (on the server, and in the first
  render) it draws nothing but its height, so the page does not jump.
*/
import { useState } from "react";
import { useSize } from "../charts/TimeSeries.tsx";
import { fmtMs } from "../model/format.ts";
import { SourceTag } from "../timeline/Timeline.tsx";
import type { LaneStep, MessageLanesModel } from "./lanes.ts";

const MIN_W = 720;
const LABEL_W = 190;
const PAD_R = 28;
const ROW = 44;
const TOP = 28;
const MIN = 64;

const C = {
  producer: "var(--color-series-2)",
  queue: "var(--color-series-1)",
  consumer: "var(--color-series-3)",
  bad: "var(--color-critical)",
  good: "var(--color-good)",
};

/* Time to x. Proportional, except that no span is drawn narrower than MIN, so a 64 ms wait is still visible next to a
   30 s visibility timeout. */
export function laneScale(times: number[], width: number) {
  const ts = [...new Set(times)].sort((a, b) => a - b);
  const gaps = ts.slice(1).map((t, i) => t - ts[i]);
  const total = gaps.reduce((a, b) => a + b, 0) || 1;
  // with many steps, the floor shrinks so the drawing still fits its width
  const min = Math.min(MIN, width / Math.max(gaps.length, 1));
  let w = gaps.map((g) => (g / total) * width);
  const short = w.map((x) => x < min);
  const widened = short.some(Boolean);
  if (widened) {
    const fixed = short.filter(Boolean).length * min;
    const rest = w.reduce((a, x, i) => (short[i] ? a : a + x), 0) || 1;
    const k = Math.max(0, width - fixed) / rest;
    w = w.map((x, i) => (short[i] ? min : x * k));
  }
  const xs = [0];
  w.forEach((x) => xs.push(xs[xs.length - 1] + x));
  const x = (t: number) => {
    const i = ts.findIndex((v) => v >= t);
    if (i < 0) return LABEL_W + xs[xs.length - 1];
    if (i === 0) return LABEL_W + xs[0];
    const a = ts[i - 1], b = ts[i];
    return LABEL_W + xs[i - 1] + ((t - a) / (b - a || 1)) * (xs[i] - xs[i - 1]);
  };
  return { x, widened };
}

/** About how wide a step's name is at 12px, so a name that would run into the next step's is left to its aria-label. */
const labelW = (s: string) => s.length * 6.8 + 12;
const cut = (s: string) => (s.length > 27 ? `${s.slice(0, 26)}…` : s);

export function MessageLanes({ model }: { model: MessageLanesModel }) {
  const { steps, lanes, total } = model;
  const [sel, setSel] = useState(Math.min(model.selected, steps.length - 1));
  const [box, { w: boxW }] = useSize<HTMLDivElement>();
  const W = Math.max(MIN_W, Math.floor(boxW));
  const H = TOP + ROW * lanes.length + 26;
  if (!steps.length) return null;

  const y = (i: number) => TOP + ROW * i + ROW / 2;
  const [yP, yQ, yC, yD] = [y(0), y(1), y(2), y(3)];
  const times = [0, total, ...steps.flatMap((s) => [s.start, s.end, ...(s.handlerEnd !== undefined ? [s.handlerEnd] : [])])];
  const { x, widened } = laneScale(times, W - LABEL_W - PAD_R);
  const cur: LaneStep = steps[sel];
  const note = [model.lifetime ?? "", widened ? "Short spans are widened so they stay visible" : ""].filter(Boolean).join(". ");

  return (
    <div data-lanes="">
      <div ref={box} className="overflow-x-auto" style={{ minHeight: H }}>
        {boxW > 0 && <svg width={W} height={H} className="block" role="group" aria-label="Where the message was over time">
          {lanes.map((l, i) => (
            <g key={l.role}>
              <line x1={0} x2={W} y1={TOP + ROW * (i + 1)} y2={TOP + ROW * (i + 1)} stroke="var(--color-line)" />
              <text x={0} y={y(i) - 3} className="fill-ink-2 font-sans text-[12px]">{l.role}</text>
              <text x={0} y={y(i) + 13} className={`fill-ink-3 text-[11px] ${l.words ? "font-sans" : "font-mono"}`}>{cut(l.name)}</text>
            </g>
          ))}

          {steps.map((s, i) => {
            const xs = x(s.start);
            const xe = x(s.end);
            const on = i === sel;
            const lastStep = i === steps.length - 1;
            const labelEnd = lastStep && s.kind !== "receive" && s.kind !== "sent";
            const hx = s.kind === "sent" ? xs - 14 : labelEnd ? xs - 22 : xs;
            const hw = s.kind === "sent" ? Math.max(xe - xs + 12, 28) : labelEnd ? 44 : Math.max(xe - xs - 2, 28);
            const yFrom = s.fromDlq && lanes.length > 3 ? yD : yQ;
            const room = labelEnd ? hw : (steps[i + 1] ? x(steps[i + 1].start) : W - PAD_R) - hx;
            const label = on || room >= labelW(s.name) ? s.name : room >= labelW(s.short) ? s.short : null;
            return (
              <g
                key={i}
                role="button"
                tabIndex={0}
                aria-pressed={on}
                aria-label={`${s.name}${s.clock ? `, ${s.clock}` : ""}`}
                onClick={() => setSel(i)}
                onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); setSel(i); } }}
                className="group cursor-pointer outline-none"
              >
                <rect
                  x={hx} y={4} width={hw} height={TOP + ROW * lanes.length - 6} rx={6}
                  className={`fill-sunken transition-opacity group-focus-visible:stroke-brand group-focus-visible:stroke-2 ${on ? "opacity-100" : "opacity-0 group-hover:opacity-60"}`}
                />
                {label && (
                  <text
                    x={labelEnd ? hx + hw - 8 : hx + 8} y={20} textAnchor={labelEnd ? "end" : "start"}
                    className={`font-sans text-[12px] font-medium ${on ? "fill-ink" : "fill-ink-3"}`}
                  >
                    {label}
                  </text>
                )}

                {s.kind === "sent" && (
                  <>
                    <path d={`M${xs} ${yP} V${yQ} H${xe}`} fill="none" stroke={C.queue} strokeWidth={3} strokeLinecap="round" strokeLinejoin="round" />
                    <path d={`M${xs} ${yP} V${yQ - 6}`} fill="none" stroke={C.producer} strokeWidth={3} strokeLinecap="round" />
                    <circle cx={xs} cy={yP} r={5} fill={C.producer} />
                  </>
                )}

                {s.kind === "receive" && (() => {
                  const xh = x(s.handlerEnd ?? s.end);
                  const back = s.result === "failed" || s.result === "returned";
                  return (
                    <>
                      {back && xe - xh > 6 && (
                        <>
                          <path d={`M${xh} ${yC - 10} V${yFrom} H${xh + 4}`} fill="none" stroke={C.queue} strokeWidth={1.5} strokeDasharray="4 3" />
                          <rect x={xh + 4} y={yFrom - 5} width={xe - xh - 6} height={10} rx={5} fill="var(--color-surface)" stroke={C.queue} strokeWidth={1.5} strokeDasharray="4 3" />
                        </>
                      )}
                      <path
                        d={`M${xs} ${yFrom} V${yC} H${s.result === "failed" ? Math.max(xs, xh - 3) : xh}`}
                        fill="none" stroke={C.consumer} strokeWidth={3} strokeLinecap="round" strokeLinejoin="round"
                      />
                      {s.result === "open" && (
                        <path d={`M${x(s.events[s.events.length - 1].at)} ${yC} H${xh}`} stroke="var(--color-surface)" strokeWidth={2} strokeDasharray="3 6" fill="none" />
                      )}
                      {s.result === "failed" && <path d={`M${xh - 5} ${yC - 6} l10 12 M${xh + 5} ${yC - 6} l-10 12`} stroke={C.bad} strokeWidth={2.5} strokeLinecap="round" fill="none" />}
                      {s.result === "deleted" && (
                        <>
                          <circle cx={xh} cy={yC} r={7} fill={C.good} />
                          <path d={`M${xh - 3.5} ${yC} l2.5 2.5 l4.5 -5`} stroke="var(--color-night-ink)" strokeWidth={2} strokeLinecap="round" strokeLinejoin="round" fill="none" />
                        </>
                      )}
                    </>
                  );
                })()}

                {s.kind === "dlq" && lanes.length > 3 && (
                  <>
                    <path d={`M${xs} ${yQ} V${yD - 9}`} fill="none" stroke={C.bad} strokeWidth={2.5} strokeDasharray="5 4" strokeLinecap="round" />
                    <circle cx={xs} cy={yD} r={7} fill="var(--color-surface)" stroke={C.bad} strokeWidth={2.5} />
                    <circle cx={xs} cy={yD} r={2.5} fill={C.bad} />
                  </>
                )}

                {s.kind === "filtered" && (
                  <>
                    <path d={`M${xs} ${yQ} V${(yQ + yC) / 2}`} fill="none" stroke={C.queue} strokeWidth={3} strokeLinecap="round" />
                    <path d={`M${xs - 9} ${(yQ + yC) / 2 + 1} H${xs + 9}`} stroke={C.bad} strokeWidth={3} strokeLinecap="round" />
                  </>
                )}
              </g>
            );
          })}

          {model.from && <text x={LABEL_W} y={H - 8} className="fill-ink-3 font-mono text-[11px]">{model.from}</text>}
          <text x={W - PAD_R + 8} y={H - 8} textAnchor="end" className={`fill-ink-3 text-[11px] ${model.toIsWords ? "font-sans" : "font-mono"}`}>{model.to}</text>
        </svg>}
      </div>
      {note && <p className="mt-1 text-xs text-ink-3">{note}.</p>}

      <div className="mt-3 border-t border-line pt-3" aria-live="polite">
        <h2 className="flex flex-wrap items-baseline gap-x-3 text-[13px] font-semibold text-ink">
          {cur.name}
          {cur.clock && <span className="font-mono text-caption font-normal text-ink-3">{cur.clock}</span>}
        </h2>
        <ul className="mt-2 grid gap-1.5">
          {cur.events.map((e) => (
            <li key={e.id} className="grid grid-cols-[92px_minmax(0,1fr)_auto] items-baseline gap-x-4 text-[13px]">
              <span className="font-mono text-caption text-ink-3">+{fmtMs(Math.round(Math.max(0, e.at - cur.start)))}</span>
              <span className="min-w-0">
                <span className="text-ink">{e.title}</span>
                {e.who && <span className="text-ink-2">. <span className="font-mono text-caption">{e.who}</span></span>}
              </span>
              <SourceTag kind={e.inferred ? "inferred" : "recorded"}>{e.inferred ? "inferred" : "recorded"}</SourceTag>
            </li>
          ))}
        </ul>
      </div>
    </div>
  );
}
