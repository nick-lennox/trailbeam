/*
  @trailbeam/ui/design: the hosted app's design system, shared by the hosted app and the open-source shell.
  The components here use the tokens in design.css (import "@trailbeam/ui/design.css"). Links, the page's path
  and search parameters, and moving to another page go through the host's Nav (NavProvider); the theme is
  AppThemeProvider's, night by default.
*/
export {
  HistoryNav, NavProvider, UiLink, isPlainClick, plainNav, useLink, useNav, usePath, useSearch,
  type LinkComponent, type LinkProps, type Nav, type NavOptions,
} from "./nav.tsx";
export { Sidebar, sidebarGroups, SIDEBAR_GROUP_MAX, type SidebarItem, type SidebarPlace, type SidebarQueue } from "./Sidebar.tsx";
export { KindIcon, KindTag, KIND_ICON, KIND_NOUN, attentionOf, attentionText, orderPlaces, placesHeading, type Attention } from "../now/places.tsx";
export { AppThemeProvider, useAppTheme, type AppTheme } from "./theme.tsx";
export { Tooltip } from "./Tooltip.tsx";
export { Badge, type BadgeTone } from "./Badge.tsx";
export { SystemBadge } from "./SystemBadge.tsx";
export { Button, type ButtonProps, type ButtonVariant } from "./Button.tsx";
export { Card, IconTile } from "./Card.tsx";
export { Container, Eyebrow, Section, SectionHeader } from "./Layout.tsx";
export { NightWindow, WindowDots } from "./NightWindow.tsx";
export { StatCard } from "./Stat.tsx";
export { Sparkline } from "./Sparkline.tsx";
export { Logo, Mark, DOME, DOT, NAME, W, H, LOCKUP_W } from "./Logo.tsx";
export { PageHeader, TopBar, type Fresh } from "./TopBar.tsx";
export { Since, sinceText } from "./Since.tsx";
export { MiddleTruncate } from "./MiddleTruncate.tsx";
export { MessageSearch, tenantText, type MessageSearchProps } from "./MessageSearch.tsx";
export {
  TenantsCard, TenantsFoot, TenantsPage, TenantsTable,
  type TenantsPageProps, type TenantsTableProps,
} from "../tenants/TenantsPage.tsx";
export { QueuePage, type QueuePageProps } from "../queue/QueuePage.tsx";
// the place page (QV-922 §6–§9): a queue, topic or stream page by kind
export { BlindSpots, PlacePage, type PlaceHrefs, type PlaceMessagesView, type PlacePageProps } from "../queue/PlacePage.tsx";
export {
  Node, NoticeText, Notices, Reached, TimelineView, SourceTag as StepSourceTag, stepTitles, type TimelineViewProps,
} from "../timeline/Timeline.tsx";
export { MessageFrame, MessagePage, type MessageHrefs, type MessagePageProps, type MessageTab } from "../message/MessagePage.tsx";
// a message's lanes and its Details rows (QV-773), drawn on MessagePage; the hosted Issues page draws an issue's example message with them
export { MessageLanes, laneScale } from "../message/MessageLanes.tsx";
export {
  messageDetails, messageLanes, type DetailRow, type Lane, type LaneEvent, type LaneResult, type LaneStep, type LaneStepKind, type MessageLanesModel,
} from "../message/lanes.ts";
export { CopyText } from "./CopyText.tsx";
export { CodeText, codeParts } from "./CodeText.tsx";
export {
  Caution, Confirm, Field, FormError, INPUT, OneTimeBox, Problem, SELECT, SelectField, SettingsSection, StateMark, type StateTone,
} from "./Settings.tsx";
export {
  AddPerson, OneTimeLink, PeopleTable, type AddPersonProps, type OneTimeLinkProps, type PeopleTableProps,
} from "../people/PeopleViews.tsx";
export {
  CreateToken, OneTimeToken, TokensTable, type CreateTokenProps, type OneTimeTokenProps, type TokensTableProps,
} from "../tokens/TokensViews.tsx";
export {
  AlertChannels, AlertMe, AlertRules, RuleFormView, type AlertChannelsProps, type AlertMeProps, type AlertRulesProps,
} from "../alerts/AlertViews.tsx";
export { CodeWindow, FirstRun, highlight, type FirstRunProps } from "../firstrun/FirstRun.tsx";
export { AccountCard, type AccountCardProps, type AccountPasskeys } from "../account/AccountCard.tsx";
export {
  HealthPill, OutcomePill, SourceTag, StatePill, SOURCE, POSSIBLY_PURGED_TITLE, purgeClock, purgeText, stateLook,
  type Outcome, type PurgeOf, type StateOf, type StepSource,
} from "./pills.tsx";
export { Menu, MenuItem } from "./Menu.tsx";
export { AWS_FAMILY, PlatformIcon, ServiceIcon } from "./icons.tsx";
// the Overview's views (QV-579): the flows page, "In ‹queue› now", the queue lane, a message's sequence, the messages behind a part of the flow map, and "nothing yet"
export { NothingReporting, Watching } from "../now/Watching.tsx";
export { QueueLane, type LaneMessage } from "../now/QueueLane.tsx";
export {
  MessageSequence, Rows as SequenceRows, barsOf, sequenceOf, hash as sequenceHash, recorded as recordedBy, ORD as RECEIVE_ORDINALS, PLATFORM_ICON, SQS_ICON,
  S as SequenceWord, type Fact, type MessageSequenceProps, type Participant, type QueueFacts, type Sequence, type SequenceBar, type SequencePart,
  type SequenceStep, type SequenceTrigger,
} from "../now/MessageSequence.tsx";
export { PartMessages, type PartMessage, type PartMessagesProps } from "../now/PartMessages.tsx";
export { QueueNowLive, type QueueNowHrefs, type QueueNowLiveProps } from "../now/QueueNowLive.tsx";
export {
  OverviewFlows, type OverviewCopy, type OverviewFlowsData, type OverviewFlowsHrefs, type OverviewFlowsProps, type OverviewFlowsSlots,
  type OverviewSample, type OverviewTrigger, type PartMessagesAt,
} from "../now/OverviewFlows.tsx";
export { AwsSettingsView, type AwsSettingsViewProps } from "../aws/AwsSettingsView.tsx";
// redrive (QV-590): "Redrive whole DLQ", the dead-letter queues to pick from, Cancel, and the redrive log
export {
  CancelRedrive, DlqWhere, Redrive, RedriveLog, RedriveSelect, cancellable as redriveCancellable, entryState as redriveEntryState,
  type RedriveGroup, type RedriveLogProps, type RedriveProps, type RedriveSelectProps,
} from "../redrive/Redrive.tsx";
// the Services list (QV-816): the open-source Services page and the hosted Connections page
export { ServicesList, type ServicesListProps } from "../services/ServicesList.tsx";
// triage (QV-833): the row control and menu, the cause panel and its notes, the status tag and filters, for both products
export {
  CausePanel, NoteBox, NoteText, StatusFilters, TRIAGE_EMPTY, TriageButtons, TriageControl, TriageProvider, TriageRowTag, TriageTag,
  fullTime as triageFullTime, menuItems as triageMenuItems, useLocalTime, useTriage,
  type CauseLite, type CausePanelProps, type Member as TriageMember, type MenuItemOf as TriageMenuItem, type StatusForm, type TriageActions,
  type TriageCtxValue, type TriageDone, type TriageProviderProps, type TriageResult,
} from "../triage/index.ts";
