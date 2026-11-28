"use client";

import { useEffect, useState } from "react";
import { statusTag, type Triage } from "../model/triage.ts";

/*
  A cause's status tag (QV-393 design §4.1, §10): the basis tag's shape, the tone in the text and border colour,
  and the word always there. A client component so "Ignored until 18:00" is in the viewer's time zone.
*/
const TONE = { ok: "border-good-ring text-good-text", muted: "border-line text-ink-3", critical: "border-critical-ring text-critical-text" } as const;

/**
  Renders once more after hydration, so times are worked out in the viewer's time zone: a server's render is in its
  own (UTC), and suppressHydrationWarning alone keeps the server's text.
*/
export function useLocalTime() {
  const [, set] = useState(false);
  useEffect(() => set(true), []);
}

export function TriageTag({ t, now }: { t: Triage; now?: number }) {
  useLocalTime();
  const tag = statusTag(t, now ?? Date.now());
  if (!tag) return null;
  return <span className={`shrink-0 rounded border px-1 text-micro ${TONE[tag.tone]}`} suppressHydrationWarning>{tag.word}</span>;
}
