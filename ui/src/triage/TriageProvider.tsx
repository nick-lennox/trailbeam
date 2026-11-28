"use client";

import { createContext, useCallback, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import { useNav } from "../design/nav.tsx";
import { TOAST_MS, type Filter, type People } from "../model/triage.ts";
import type { Member, TriageActions } from "./types.ts";

/*
  What the triage controls on one page share (QV-393 design §4.2), moved from the hosted app for both products
  (QV-833): the changes the host sends (`actions`), who is who, the Undo toast, which must outlive the row that made
  it (a resolved row leaves the list), and where focus goes once the list has been read again: the triage control
  that is now where the changed one was, which is the next row's, or the previous one when it was last.

  `canAct`: whether this person may change triage. Without it the views show the state and the thread, and no
  control. `canAssign`: whether there are people to assign to (self-hosted without accounts there are none).
  `changed`: reads the page's data again after a change; without it, the Nav's refresh.
*/
type Toast = { id: number; text: string; token: string | null };
export type TriageCtxValue = {
  actions: TriageActions; filter: Filter; people: People; members: Member[]; now: number;
  canAct: boolean; canAssign: boolean;
  changed: () => void;
  toast: (text: string, token: string | null) => void;
  /** after the next render, focus the row control at this index */
  focusAfter: (index: number) => void;
};
const TriageCtx = createContext<TriageCtxValue | null>(null);
export const useTriage = () => useContext(TriageCtx);

export type TriageProviderProps = {
  actions: TriageActions; filter: Filter; people: People; members: Member[]; now: number;
  canAct?: boolean; canAssign?: boolean; changed?: () => void; children: ReactNode;
};

export function TriageProvider({ actions, filter, people, members, now, canAct = true, canAssign = true, changed, children }: TriageProviderProps) {
  const nav = useNav();
  const [toast, setToast] = useState<Toast | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const focusAt = useRef<number | null>(null);
  const n = useRef(0);
  const reread = changed ?? nav.refresh;

  const show = useCallback((text: string, token: string | null) => { setError(null); setToast({ id: ++n.current, text, token }); }, []);
  const focusAfter = useCallback((i: number) => { focusAt.current = i; }, []);

  useEffect(() => {
    if (!toast) return;
    const t = setTimeout(() => setToast((x) => (x?.id === toast.id ? null : x)), TOAST_MS);
    return () => clearTimeout(t);
  }, [toast]);

  // every render after a change: the list may have lost the row, so focus whatever control is in its place now
  useEffect(() => {
    if (focusAt.current === null) return;
    const controls = [...document.querySelectorAll<HTMLElement>("[data-triage-control]")];
    if (!controls.length) return;
    controls[Math.min(focusAt.current, controls.length - 1)]?.focus();
    focusAt.current = null;
  });

  const undo = async () => {
    if (!toast?.token) return;
    setBusy(true);
    const r = await actions.undo(toast.token);
    setBusy(false);
    if (!r.ok) { setToast(null); setError(r.error); return; }
    setToast({ id: ++n.current, text: "Undone.", token: null });
    reread();
  };

  return (
    <TriageCtx.Provider value={{ actions, filter, people, members, now, canAct, canAssign, changed: reread, toast: show, focusAfter }}>
      {children}
      <div role="status" aria-live="polite" className="pointer-events-none fixed inset-x-0 bottom-4 z-50 flex justify-center px-4">
        {(toast || error) && (
          <div className="pointer-events-auto flex items-center gap-4 rounded-card border border-line bg-surface px-4 py-2.5 text-sm text-ink shadow-card">
            <span className={error ? "text-critical-text" : undefined}>{error ?? toast!.text}</span>
            {!error && toast!.token && (
              <button type="button" onClick={undo} disabled={busy} className="font-medium text-brand hover:underline disabled:opacity-55">Undo</button>
            )}
            <button type="button" onClick={() => { setToast(null); setError(null); }} aria-label="Dismiss" className="text-ink-3 hover:text-ink">×</button>
          </div>
        )}
      </div>
    </TriageCtx.Provider>
  );
}
