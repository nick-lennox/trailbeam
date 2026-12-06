/*
  @trailbeam/ui: Trailbeam's views (the timeline, tenants, message lists, Needs attention, the first-run screen, the queue page, the Event explorer, people, tokens, alerts), shared by self-hosted Trailbeam (built into the shell in ../shell)
  and the hosted app. A view takes the API's data as props and knows nothing about where it runs.
  Plan: the hosted app's docs/plans/shared-ui.md.
*/
// the timeline view and the message page are in @trailbeam/ui/design (their hover notes are the design system's Tooltip); their words are here
export { ORDER_SOURCE, BLIND_SPOTS, NOTICE_LINKS, STATE_WORDS, clock, traceUrl, purgeNote } from "./timeline/words.ts";
export { answerFor, consumersOf } from "./summary.ts";
// which messaging system a message is on, from its key (QV-308)
export { KINESIS, RABBITMQ, SNS, SQS, SYSTEM_NAME, SYSTEM_NOTE, isKinesisRecord, isRabbitMq, isSnsDelivery, shownId, splitKey, systemOf, type MessagingSystem } from "./systems.ts";
export { ErrorCauses } from "./timeline/ErrorCauses.tsx";
export type { MessageHrefs, MessageTab } from "./message/types.ts";
export { errorCauses, type ErrorCause } from "./errors.ts";
export type * from "./timeline/types.ts";
export { TenantSearch, TENANTS_TITLE, TENANTS_SUBTITLE, p95Note, tenantsFootnote, noTenantsText, P95_NOTE, fmtWait, fmtShare, TENANT_ENV, TENANT_IS, TENANTS_README } from "./tenants/Tenants.tsx";
export { DEFAULT_TENANTS_RANGE, tenantsTime, tenantsUpgrade, tenantsHref } from "./tenants/range.ts";
export type * from "./tenants/types.ts";
export {
  LAST_ADMIN, ROLES, ROLE_TEXT, STATUS_HINT, STATUS_TEXT, emailedSentence, fmtWhen, isLastAdmin, linkButton, linkKind,
  linkSentence, notSentSentence, removeSentence, unsentSentence, removeSsoNote, signInAdmins,
} from "./people/People.tsx";
export type * from "./people/types.ts";
export { ACCOUNT_ABOUT, PASSKEYS_ABOUT, PASSKEY_NOT_SAVED, WAY_OFF, accountWays, deviceName, withoutPerson } from "./account/text.ts";
export type * from "./account/types.ts";
export {
  DEFAULT_EXPIRY, EXPIRY, INGEST_TEXT, OPEN_INGEST, OPEN_INGEST_CONFIRM, PERSONAL_TEXT,
  STATUS_TEXT as TOKEN_STATUS_TEXT, revokeSentence, secretSentence, sharedSentence, shownPrefix,
  type AnyToken, type NewTokenRequest, type TokenKind,
} from "./tokens/Tokens.tsx";
export type * from "./tokens/types.ts";
export {
  AWS_ABOUT, AWS_ACTIONS, changeOf as awsChangeOf, changed as awsChanged, credentialsText as awsCredentialsText, formOf as awsFormOf,
  queueList as awsQueueList, statusLine as awsStatusLine,
  type AwsForm, type AwsReadSettings, type AwsReadsStatus, type AwsSettingsAnswer, type AwsStatusLine,
} from "./aws/settings.ts";
export {
  FOREVER as ALERT_FOREVER, HINT as CHANNEL_HINT, KIND as CHANNEL_KIND, PLACEHOLDER as CHANNEL_PLACEHOLDER, SNOOZES_S, channelRowsOf, checkEvery,
  checkStatus, dashboardToneText, deliveredWhen, heldText, heldWord, quietText, ruleRank, ruleState, rulesViewOf, sortRules, toneText, whenText,
  type ApiChannel, type ApiRule, type ApiRules, type ApiState, type CheckStatus, type RuleState,
} from "./alerts/Alerts.ts";
export type * from "./alerts/types.ts";
export { useCopy, type CopyState } from "./copy.ts";
export { BodyPanel, type BodyPanelProps } from "./body/BodyPanel.tsx";
export { bodyView, NO_BODY_TEXT, noBodyNotes, type BodySpan } from "./body/rules.ts";
export {
  badBodyTerm, bodyHit, bodyMatches, bodyPath, bodyValues, isBodyField, numHit, parseBodyQuery, parsedBody, textHit, NUM, RANGE, type BodyTerm,
} from "./body/search.ts";
export type * from "./body/types.ts";
export { environment, EXAMPLE, INSTALL, RUNTIMES, RUNTIME_KEY, type Runtime } from "./firstrun/text.ts";
export {
  announcement, isDefaultEndpoint, retainedFor, storeHasSpans, storeIsEmpty, waitingStatus, NO_SPANS_AFTER_MS,
  type FirstMessage, type FirstRunStatus, type Health,
} from "./firstrun/status.ts";
export {
  EmptyState, SET_UP, STATE_LABELS, RECEIVES_TITLE, HANDLED_TITLE, DUPLICATE_REASONS, duplicateWhy, duplicateWhyText, fmtAge, fmtThreshold, fmtTime, shortId,
  stateText, POSSIBLY_PURGED_TITLE,
  type EmptyStateProps, type MessageSummary,
} from "./messages/Messages.tsx";
export {
  RANGE_PARAMS, RANGE_PRESETS, REFRESH_S, apiQuery, formQuery, fromInputUtc, pinnedQuery, rangeText, rangeWindow, readRange, refreshOn, toInputUtc,
  type RangePreset, type TimeRange,
} from "./messages/range.ts";
export { CauseList, CauseMessagesTable, DeadLetterQueues, OutcomeTag, TrendBars,
  type CauseListProps, type CauseMessagesTableProps, type DeadLetterQueuesProps } from "./causes/NeedsAttention.tsx";
export { causesNote, dlqSplit, tenantsText, trendOf, versionsText, whenFirst, whenLast, OUTCOME_LABELS, TREND_BARS, TREND_MS } from "./causes/text.ts";
export type * from "./causes/types.ts";
export { duplicatesEmpty, lookupEmpty, messagesEmpty, stuckEmpty, tenantsEmpty, without } from "./messages/empty.tsx";
// the Messages list's query (pure); the list itself, MessagesView, is a client module in @trailbeam/ui/explorer
export {
  LIST_REASONS, LIST_STATES, listQuery, messageQueryLanguage, queryOfParams, traceIdOf, type ListField, type ListQuery, type MessageQueryLanguage,
} from "./messages/listQuery.ts";
// the queue page itself is a client module, in @trailbeam/ui/design (QueuePage); its data and link types are here
export { Chart, Legend, Tag, type ChartProps, type ChartLine, type LegendItem } from "./queue/Chart.tsx";
export {
  QUEUE_PRESETS, DEFAULT_QUEUE_RANGE, STEPS_S, FAILING_NOW, SPAN_HEALTH_NOTE, NO_VERDICT, chartSummary, collapseMarkers, consoleUrl, coverageText, fmtMs, fmtRate,
  grid, onGrid, pageStep, perMin, presetLabel, presetMs, queueQuery, queueWindow, readQueueUrl, spanFiguresOf, spanHealth, totalsIn, utc, windowText,
  type QueuePreset, type QueueRange, type QueueUrl, type SpanFigures,
  NOW_MS, STREAM_NOT_READ_MS, kindOfKey, streamHealth, topicHealth, type PlaceKind, type StreamFigures, type TopicFigures, type TopicSubscription, type Verdict,
} from "./queue/model.ts";
export { bucketOf, flowFor, fromSelfHosted, type ApiBucket, type Flow, type FlowsResponse, type SeriesResponse } from "./queue/selfhosted.ts";
export type * from "./queue/types.ts";
export {
  atOfKey, fromStreamSeries, fromTopicSeries, kinesisConsoleUrl, placeKeyOf, redirectOf, snsConsoleUrl,
  type OtherPlace, type PlaceCause, type PlacePageData, type PlaceWindow, type StreamBucket, type StreamPageData, type StreamSeriesResponse, type StreamShard, type StreamBlocked,
  type ShardState, type TopicBucket, type TopicPageData, type TopicSeriesResponse, type TopicSubscriptionRow,
} from "./queue/place.ts";
export { fmtBytes, lambdaDeletes, LAMBDA_DELETES_HINT } from "./overview/derive.ts";
export {
  flowOfGroup, flowsHref, flowsWindow, overviewRangeOf, pinnedFlowsHref, queueRangeOf, readFlowsUrl, selfHostedFlowsData, spanOnlyLive, timeKey, overviewNowPath, overviewNowPaths, NOW_BATCH, anyAwsRead, type FlowsUrl, type QueueNowResponse, type QueuesNowResponse, type QueueNowAnswer, type SelfHostedFlowsInput,
} from "./overview/flows-data.ts";
// redrive (QV-590): the words, the shapes, and the views on the message page and Stuck (Issues in the hosted app)
export {
  CHECK_WITHIN_MS as REDRIVE_CHECK_WITHIN_MS, SETTLE_MS as REDRIVE_SETTLE_MS, counted as redriveCounted, failureWords as redriveFailureWords,
  freshWarning as redriveFreshWarning, isFinal as redriveIsFinal, moveWords, nextCheck as redriveNextCheck, redrivenNotice,
  type DlqPlace, type LoggedRedrive, type MoveRow, type MoveState,
} from "./redrive/words.ts";
export type * from "./redrive/types.ts";
// the views are in the design entry (@trailbeam/ui/design): they use its Nav
// the Services list (QV-816): its rows and words; the list itself, ServicesList, is in @trailbeam/ui/design
export {
  REPORTING_MS, SERVICE_STATE, agoText, cappedText, goneQuietText, goneQuietWarning, shortName, WARNING_NAME_MAX, serviceState, servicesOf, type ServiceRow, type ServiceState, type ServicesAnswer,
} from "./services/model.ts";
