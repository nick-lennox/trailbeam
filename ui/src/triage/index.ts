/*
  Triage's views (QV-833): the row control and its menu, the cause panel with its thread and note box, the status
  tag, the list's status filters, and the provider they share (the Undo toast, who is who, the host's actions).
  Reached through @trailbeam/ui/design, never the main entry: the provider is a client context
  (test/server-import.test.ts). The rules and words are @trailbeam/ui/model's (model/triage.ts).
*/
export { TriageProvider, useTriage, type TriageCtxValue, type TriageProviderProps } from "./TriageProvider.tsx";
export { TriageButtons, TriageControl, menuItems, type MenuItemOf, type MenuPart, type MenuPick } from "./TriageMenu.tsx";
export { CausePanel, NoteBox, NoteText, fullTime, type CausePanelProps } from "./CausePanel.tsx";
export { TriageTag, useLocalTime } from "./TriageTag.tsx";
export { StatusFilters, TRIAGE_EMPTY, TriageRowTag } from "./StatusFilters.tsx";
export type { CauseLite, Member, StatusForm, TriageActions, TriageDone, TriageResult } from "./types.ts";
