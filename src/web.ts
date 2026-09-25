import { randomBytes, timingSafeEqual } from "node:crypto";
import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import type { AddressInfo } from "node:net";
import { TextDecoder } from "node:util";
import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import {
  parseDefinitionApplyPayload,
  type DefinitionApplyDocument,
} from "./definition.js";
import type {
  DefinitionApplyResult,
  DefinitionArchiveResult,
  DefinitionDisableResult,
  DefinitionEnableResult,
  DefinitionRestoreResult,
  ScheduleApplyResult,
  ScheduleArchiveResult,
  ScheduleDisableResult,
  ScheduleEnableResult,
  ScheduleRestoreResult,
} from "./definition-store.js";
import {
  openQueueEventWatch,
  requestQueueEventCatchUp,
  requestQueueExecutionHoldRelease,
  requestQueueDefinitionApply,
  requestQueueDefinitionArchive,
  requestQueueDefinitionDisable,
  requestQueueDefinitionEnable,
  requestQueueDefinitionExport,
  requestQueueDefinitionInspect,
  requestQueueDefinitionList,
  requestQueueDefinitionReadiness,
  requestQueueDefinitionRevisions,
  requestQueueDefinitionRestore,
  requestQueueDefinitionScheduleReferences,
  requestQueueJobCancel,
  requestQueueJobInspect,
  requestQueueJobList,
  requestQueueJobRetry,
  requestQueueScheduleApply,
  requestQueueScheduleArchive,
  requestQueueScheduleDisable,
  requestQueueScheduleEnable,
  requestQueueScheduleInspect,
  requestQueueScheduleRestore,
  requestQueueScheduleList,
  requestQueueStatus,
  requestQueueTrigger,
  PROTOCOL_FRAME_BYTES,
  type JobListResponse,
  type QueueEventWatchConnection,
  type QueueStatus,
} from "./protocol.js";
import {
  followJobOutput,
  OutputFollowIncompleteError,
  type OutputFollowWritable,
} from "./output-follow.js";
import {
  parseTriggerInputDocument,
  type DurableJob,
  type JobInspection,
  type JobState,
} from "./trigger.js";
import {
  parseWebScheduleApplyIntent,
  WebScheduleInteractions,
} from "./web-schedule-editor.js";
import {
  parseQuickRunIntent,
  QuickRunInteractions,
  submitQuickRunSubmission,
  type QuickRunIntent,
} from "./quick-run.js";
import {
  observeStartupStatus,
  removeInstalledQueue,
  restartInstalledQueue,
  startInstalledQueue,
  stopInstalledQueue,
  type StartupRemoveResult,
  type StartupStartResult,
  type StartupStopResult,
  type StartupStatusResult,
} from "./startup.js";

const LOOPBACK_HOST = "127.0.0.1";
const SESSION_COOKIE = "omqueue_session";
const CAPABILITY_BYTES = 32;
const CONSOLE_ID_BYTES = 16;
const WATCH_RECONNECT_MS = 500;
const DEFAULT_WEB_JOB_LIMIT = 25;
const MAX_WEB_JOB_LIMIT = 100;
const DEFAULT_WEB_DEFINITION_LIMIT = 25;
const MAX_WEB_DEFINITION_LIMIT = 100;
const DEFAULT_WEB_SCHEDULE_LIMIT = 25;
const MAX_WEB_SCHEDULE_LIMIT = 100;
const MAX_CANCELLATION_INTENT_BYTES = 4 * 1024;
const MAX_CANCELLATION_INTERACTIONS = 1_024;
const MAX_RECOVERY_INTENT_BYTES = 4 * 1024;
const MAX_RECOVERY_INTERACTIONS = 1_024;
const MAX_DEFINITION_APPLY_INTERACTIONS = 1_024;
const MAX_DEFINITION_LIFECYCLE_INTERACTIONS = 1_024;
const MAX_TRIGGER_INTERACTIONS = 1_024;
const MAX_SCHEDULE_APPLY_INTERACTIONS = 1_024;
const MAX_SCHEDULE_LIFECYCLE_INTERACTIONS = 1_024;
const MAX_STARTUP_INTERACTIONS = 1_024;
const MAX_STARTUP_INTENT_BYTES = 4 * 1024;
const STARTUP_ACTIONS = new Set([
  "start",
  "restart",
  "stop",
  "remove",
] as const);
const STARTUP_REMOVAL_DIAGNOSTIC_LIMIT = 25;
const TRIGGER_DIAGNOSTIC_LIMIT = 25;
const DEFINITION_APPLY_DIAGNOSTIC_LIMIT = 25;
const DEFINITION_LIFECYCLE_DIAGNOSTIC_LIMIT = 25;
const INTERACTION_ID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u;
const FATAL_UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
const PUBLIC_JOB_STATES = new Set<JobState>([
  "queued",
  "running",
  "retry_wait",
  "succeeded",
  "failed",
  "cancel_requested",
  "cancelled",
  "unknown",
]);

const CONTENT_SECURITY_POLICY = [
  "default-src 'none'",
  "base-uri 'none'",
  "connect-src 'self'",
  "font-src 'none'",
  "form-action 'none'",
  "frame-ancestors 'none'",
  "img-src 'none'",
  "media-src 'none'",
  "object-src 'none'",
  "script-src 'self'",
  "style-src 'self'",
].join("; ");

const STYLESHEET = `:root {
  color-scheme: dark;
  font-family: Inter, ui-sans-serif, system-ui, -apple-system, sans-serif;
  line-height: 1.5;
  background: #0b1020;
  color: #e8edf7;
}
* { box-sizing: border-box; }
body { margin: 0; min-width: 0; overflow-wrap: anywhere; background: #0b1020; }
a { color: inherit; }
.shell-header { border-bottom: 1px solid #2b3750; background: #10182a; }
.shell-header__inner,
.page { width: min(72rem, calc(100% - 2rem)); margin-inline: auto; }
.shell-header__inner {
  display: flex;
  align-items: center;
  justify-content: space-between;
  min-height: 4.5rem;
  gap: 2rem;
}
.brand { margin: 0; font-size: 1.125rem; font-weight: 750; letter-spacing: 0.01em; }
.brand span { color: #aab7cc; font-weight: 500; }
.primary-nav { display: flex; align-items: center; gap: 0.25rem; }
.advanced-nav { display: flex; align-items: center; gap: 0.25rem; margin-left: 0.45rem; padding-left: 0.7rem; border-left: 1px solid #3f4d67; }
.advanced-nav > span { color: #aab7cc; font-size: 0.72rem; font-weight: 800; letter-spacing: 0.08em; text-transform: uppercase; }
.primary-nav a {
  display: inline-block;
  padding: 0.55rem 0.8rem;
  border-radius: 0.45rem;
  color: #dce6f7;
  font-weight: 650;
  text-decoration: none;
}
.primary-nav a[aria-current="page"] { background: #24324b; }
.page { padding-block: 2.5rem 4rem; }
.page-heading { margin-bottom: 1.5rem; }
.eyebrow {
  margin: 0 0 0.35rem;
  color: #aab7cc;
  font-size: 0.78rem;
  font-weight: 750;
  letter-spacing: 0.11em;
  text-transform: uppercase;
}
h1, h2, h3 { line-height: 1.2; }
h1 { margin: 0; font-size: clamp(1.8rem, 5vw, 2.6rem); }
h2 { margin: 0 0 1rem; font-size: 1.15rem; }
h3 { margin: 0 0 0.8rem; font-size: 1rem; }
p { max-width: 68ch; }
.status-panel,
.panel,
.evidence {
  border: 1px solid #33415d;
  border-radius: 0.8rem;
  background: #151f34;
}
.status-panel {
  padding: clamp(1.25rem, 4vw, 2rem);
  border-left-width: 0.45rem;
}
.status-panel[data-state="current"] { border-left-color: #47c990; }
.status-panel[data-state="recovering"],
.status-panel[data-state="degraded"],
.status-panel[data-state="stale"],
.status-panel[data-state="loading"] { border-left-color: #f4bd50; }
.status-panel[data-state="partial"],
.status-panel[data-state="unavailable"] { border-left-color: #ff7b72; }
.status-label {
  display: inline-flex;
  align-items: center;
  gap: 0.45rem;
  margin: 0 0 0.8rem;
  font-size: 0.82rem;
  font-weight: 800;
  letter-spacing: 0.06em;
  text-transform: uppercase;
}
.status-label::before { content: "✓"; }
.status-panel[data-state="recovering"] .status-label::before,
.status-panel[data-state="loading"] .status-label::before { content: "↻"; }
.status-panel[data-state="degraded"] .status-label::before,
.status-panel[data-state="stale"] .status-label::before { content: "!"; }
.status-panel[data-state="partial"] .status-label::before,
.status-panel[data-state="unavailable"] .status-label::before { content: "×"; }
.status-panel h2 { margin-bottom: 0.6rem; font-size: clamp(1.35rem, 4vw, 1.75rem); }
.summary { margin-block: 0.5rem; color: #d4deed; }
.freshness { margin-block: 0.75rem 0; color: #aab7cc; font-size: 0.9rem; }
.next-action { margin: 1.2rem 0 0; padding-top: 1rem; border-top: 1px solid #33415d; font-weight: 650; }
.section-heading { margin: 2rem 0 0.8rem; }
.section-heading p { margin: 0.35rem 0 0; color: #aab7cc; }
.grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 1rem;
  margin-top: 1rem;
}
.panel { min-width: 0; padding: 1.25rem; border-top-width: 0.3rem; }
.panel[data-tone="success"] { border-top-color: #47c990; }
.panel[data-tone="warning"] { border-top-color: #f4bd50; }
.panel[data-tone="danger"] { border-top-color: #ff7b72; }
.metric { margin: 0; font-size: 1.35rem; font-weight: 750; }
.metric-detail { margin: 0.35rem 0 0; color: #c5d0e1; }
.dimension-action { margin: 0.8rem 0 0; font-size: 0.9rem; font-weight: 650; }
.dimension-freshness { margin: 0.65rem 0 0; color: #aab7cc; font-size: 0.82rem; }
.state-word { font-weight: 750; }
.state-word::before { content: "● "; }
.state-word[data-tone="success"] { color: #72dda9; }
.state-word[data-tone="warning"] { color: #ffd479; }
.state-word[data-tone="danger"] { color: #ffaaa4; }
.empty-state,
.loading-state,
.notice { border: 1px dashed #53627d; border-radius: 0.6rem; padding: 0.8rem; }
.loading-state[aria-busy="true"]::before { content: "… "; }
.notice[data-tone="success"]::before { content: "✓ "; }
.notice[data-tone="warning"]::before { content: "! "; }
.notice[data-tone="danger"]::before { content: "× "; }
.evidence { margin-top: 1.5rem; overflow: hidden; }
.evidence summary { padding: 1rem 1.25rem; cursor: pointer; font-weight: 750; }
.evidence[open] summary { border-bottom: 1px solid #33415d; }
.evidence__body { padding: 0 1.25rem 1.25rem; }
.technical-evidence {
  max-width: 100%;
  margin: 1rem 0 0;
  padding: 1rem;
  overflow-x: auto;
  border: 1px solid #2b3750;
  border-radius: 0.5rem;
  background: #090e1a;
  color: #dce6f7;
  font: 0.82rem/1.55 ui-monospace, SFMono-Regular, Consolas, monospace;
}
.jobs-toolbar,
.schedules-toolbar {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 0.85rem;
  align-items: end;
  margin-block: 1rem;
  padding: 1rem;
}
.field { display: grid; gap: 0.35rem; min-width: 0; }
.field label, .filter-legend { font-size: 0.85rem; font-weight: 750; color: #dce6f7; }
.field input,
.field textarea,
.argv-row textarea,
.field select {
  width: 100%; min-height: 2.65rem; padding: 0.55rem 0.65rem;
  border: 1px solid #53627d; border-radius: 0.45rem; background: #090e1a; color: #f4f7fc;
  font: inherit;
}
.field textarea { min-height: 7rem; resize: vertical; font-family: ui-monospace, SFMono-Regular, Consolas, monospace; }
.field .actions > input { flex: 1 1 10rem; width: auto; }
.field .actions > select { flex: 0 1 9rem; }
.field-help { margin: 0; color: #aab7cc; font-size: 0.82rem; }
.field [aria-invalid="true"] { border-color: #ff7b72; box-shadow: 0 0 0 1px #ff7b72; }
.definition-editor { margin-block: 1.5rem; padding: clamp(1rem, 3vw, 1.5rem); border-left: 0.3rem solid #8cc8ff; }
.run-lane { margin-block: 1.5rem; padding: clamp(1rem, 3vw, 1.5rem); border-left: 0.3rem solid #8cc8ff; }
.run-form { display: grid; gap: 1rem; margin-top: 1rem; }
.quick-run-lane { border-left-color: #47c990; }
.argv-fields { display: grid; gap: 0.55rem; }
.argv-row { display: flex; gap: 0.55rem; align-items: center; }
.argv-row input { flex: 1 1 auto; }
.argv-row textarea { flex: 1 1 auto; min-width: 0; min-height: 3.5rem; resize: vertical; }
.argv-row .button { flex: 0 0 auto; }
.advanced-run-lane { margin-top: 2rem; }
.advanced-run-lane > summary { cursor: pointer; font-weight: 800; }
.run-form select {
  width: 100%; min-height: 2.65rem; padding: 0.55rem 0.65rem;
  border: 1px solid #53627d; border-radius: 0.45rem; background: #090e1a; color: #f4f7fc; font: inherit;
}
.trigger-findings { margin-top: 1rem; }
.editor-section { margin: 1rem 0 0; padding: 1rem; border: 1px solid #33415d; border-radius: 0.6rem; }
.editor-section legend { padding-inline: 0.45rem; font-weight: 800; }
.editor-fields { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.9rem; }
.editor-fields .field--wide { grid-column: 1 / -1; }
.editor-diagnostics { margin-top: 1rem; }
.state-filters { grid-column: 1 / -1; margin: 0; padding: 0; border: 0; }
.state-filter-options { display: flex; flex-wrap: wrap; gap: 0.45rem 0.9rem; margin-top: 0.4rem; }
.state-filter-options label { white-space: nowrap; color: #c5d0e1; }
.actions { display: flex; flex-wrap: wrap; gap: 0.65rem; }
.button {
  min-height: 2.65rem; padding: 0.55rem 0.9rem; border: 1px solid #60718f;
  border-radius: 0.45rem; background: #24324b; color: #f4f7fc; font: inherit; font-weight: 750; cursor: pointer;
}
.button:hover { background: #30415f; }
.button--quiet { background: transparent; }
.button--danger { border-color: #ff7b72; background: #7f2d35; }
.button--danger:hover { background: #993942; }
.button:disabled { cursor: not-allowed; opacity: 0.55; }
.cancel-action,
.recovery-action,
.definition-lifecycle,
.schedule-lifecycle,
.startup-controls { margin-block: 1rem; padding: 1rem; border: 1px solid #53627d; border-radius: 0.6rem; background: #10182a; }
.cancel-action p, .recovery-action p, .definition-lifecycle p, .schedule-lifecycle p, .startup-controls p { margin: 0.35rem 0; }
.startup-controls { border-left: 0.3rem solid #47c990; }
.danger-zone { margin-block: 2rem 1rem; padding: clamp(1rem, 3vw, 1.5rem); border: 2px solid #ff7b72; border-radius: 0.8rem; background: #27151c; }
.danger-zone .eyebrow { color: #ffaaa4; }
.danger-zone__boundary { padding: 0.8rem; border-left: 0.3rem solid #ff7b72; background: #351b23; }
.startup-control { display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 1rem; align-items: center; padding-block: 0.8rem; }
.startup-control + .startup-control { border-top: 1px solid #33415d; }
.startup-control h3 { margin-bottom: 0.25rem; }
.startup-control .button { min-width: 8rem; }
.startup-progress { border-style: solid; border-left: 0.3rem solid #f4bd50; }
.startup-progress[aria-busy="true"]::before { content: "↻ "; }
.startup-result { scroll-margin-top: 1rem; }
.recovery-action { border-left: 0.3rem solid #f4bd50; }
.definition-lifecycle, .schedule-lifecycle { border-left: 0.3rem solid #8cc8ff; }
.definition-lifecycle__actions, .schedule-lifecycle__actions { margin-top: 1rem; }
.recovery-choices { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.8rem; margin-top: 1rem; }
.recovery-choice { min-width: 0; padding: 1rem; border: 1px solid #53627d; border-radius: 0.6rem; background: #151f34; }
.recovery-choice h4 { margin: 0 0 0.4rem; font-size: 1rem; }
.recovery-choice p { color: #c5d0e1; }
.cancel-dialog,
.recovery-dialog,
.definition-lifecycle-dialog,
.schedule-lifecycle-dialog,
.startup-dialog { width: min(36rem, calc(100% - 2rem)); padding: 0; border: 1px solid #ff7b72; border-radius: 0.8rem; background: #151f34; color: #e8edf7; }
.cancel-dialog::backdrop, .recovery-dialog::backdrop, .definition-lifecycle-dialog::backdrop, .schedule-lifecycle-dialog::backdrop, .startup-dialog::backdrop { background: rgb(3 7 18 / 78%); }
.cancel-dialog__body, .recovery-dialog__body, .definition-lifecycle-dialog__body, .schedule-lifecycle-dialog__body, .startup-dialog__body { padding: 1.25rem; }
.cancel-dialog__body h2, .recovery-dialog__body h2, .definition-lifecycle-dialog__body h2, .schedule-lifecycle-dialog__body h2, .startup-dialog__body h2 { margin-top: 0; }
.cancel-warning, .recovery-warning, .definition-lifecycle-warning, .schedule-lifecycle-warning, .startup-warning { padding: 0.8rem; border-left: 0.3rem solid #f4bd50; background: #241f19; }
.acknowledgement { display: flex; align-items: flex-start; gap: 0.65rem; margin-top: 1rem; font-weight: 650; }
.acknowledgement input { flex: 0 0 auto; width: 1.15rem; height: 1.15rem; margin-top: 0.2rem; }
.cancel-dialog .actions, .recovery-dialog .actions, .definition-lifecycle-dialog .actions, .schedule-lifecycle-dialog .actions { margin-top: 1.25rem; justify-content: flex-end; }
.jobs-list, .schedules-list, .definitions-list, .revision-list, .finding-list { display: grid; gap: 0.65rem; margin: 0; padding: 0; list-style: none; }
.schedule-row {
  width: 100%; display: grid; grid-template-columns: minmax(12rem, 1.4fr) minmax(12rem, 1fr) minmax(8rem, 0.7fr) minmax(10rem, 1fr);
  gap: 0.8rem; align-items: center; padding: 0.95rem 1rem; text-align: left;
  border: 1px solid #33415d; border-radius: 0.65rem; background: #151f34; color: inherit; font: inherit;
}
button.schedule-row { cursor: pointer; }
button.schedule-row:hover, button.schedule-row[aria-current="true"] { border-color: #8cc8ff; background: #1b2942; }
.schedule-label { min-width: 0; font-weight: 800; }
.schedule-label small, .schedule-cell small { display: block; margin-top: 0.2rem; color: #aab7cc; font-weight: 500; }
.schedule-status { font-weight: 750; text-transform: capitalize; }
.schedule-status::before { content: "● "; color: #8cc8ff; }
.schedule-status[data-status="completed"]::before { color: #72dda9; }
.schedule-status[data-status="disabled"], .schedule-status[data-status="archived"] { color: #c5d0e1; }
.schedule-detail { margin-top: 1.5rem; padding: clamp(1rem, 3vw, 1.5rem); scroll-margin-top: 1rem; }
.schedule-timing { font-weight: 700; }
.schedule-completion-links { display: flex; flex-wrap: wrap; gap: 0.4rem 1rem; margin: 0.45rem 0 0.9rem; padding-inline: 1rem; font-size: 0.85rem; }
.definition-row {
  width: 100%; display: grid; grid-template-columns: minmax(0, 1fr) auto auto;
  gap: 0.8rem; align-items: center; padding: 1rem; text-align: left;
  border: 1px solid #33415d; border-radius: 0.65rem; background: #151f34; color: inherit; font: inherit; cursor: pointer;
}
.definition-row:hover, .definition-row[aria-current="true"] { border-color: #8cc8ff; background: #1b2942; }
.definition-purpose { min-width: 0; font-weight: 800; }
.definition-purpose small, .definition-action { display: block; margin-top: 0.25rem; color: #aab7cc; font-size: 0.82rem; font-weight: 500; }
.definition-status { padding: 0.18rem 0.55rem; border: 1px solid #53627d; border-radius: 999px; font-size: 0.82rem; font-weight: 750; text-transform: capitalize; }
.definition-summary { display: flex; flex-wrap: wrap; gap: 0.5rem 1.25rem; color: #c5d0e1; }
.definition-summary p { margin: 0; }
.definition-detail { margin-top: 1.5rem; padding: clamp(1rem, 3vw, 1.5rem); scroll-margin-top: 1rem; }
.definition-contract { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 0.8rem; margin-block: 1rem; }
.definition-contract .detail-card:first-child { grid-column: span 2; }
.revision-button { width: 100%; display: flex; justify-content: space-between; gap: 1rem; padding: 0.7rem; border: 1px solid #53627d; border-radius: 0.45rem; background: #10182a; color: inherit; font: inherit; cursor: pointer; }
.finding { padding: 0.85rem; border-left: 0.3rem solid #ff7b72; background: #10182a; }
.finding p { margin: 0.35rem 0; }
.job-row {
  width: 100%; display: grid; grid-template-columns: minmax(0, 1.6fr) repeat(3, minmax(7rem, 0.7fr));
  gap: 0.8rem; align-items: center; padding: 0.95rem 1rem; text-align: left;
  border: 1px solid #33415d; border-radius: 0.65rem; background: #151f34; color: inherit; font: inherit;
}
button.job-row { cursor: pointer; }
button.job-row:hover, button.job-row[aria-current="true"] { border-color: #8cc8ff; background: #1b2942; }
.job-label { min-width: 0; font-weight: 800; }
.job-label small, .job-cell small { display: block; margin-top: 0.2rem; color: #aab7cc; font-weight: 500; }
.job-state { font-weight: 750; text-transform: capitalize; }
.job-state::before { content: "● "; color: #8cc8ff; }
.job-state[data-state="succeeded"]::before { color: #72dda9; }
.job-state[data-state="failed"], .job-state[data-state="unknown"] { color: #ffaaa4; }
.job-state[data-state="failed"]::before, .job-state[data-state="unknown"]::before { color: #ff7b72; }
.pagination { display: flex; align-items: center; justify-content: space-between; gap: 1rem; margin-top: 1rem; }
.pagination p { margin: 0; color: #aab7cc; }
.job-detail { margin-top: 1.5rem; padding: clamp(1rem, 3vw, 1.5rem); scroll-margin-top: 1rem; }
.detail-heading { display: flex; justify-content: space-between; gap: 1rem; align-items: start; }
.detail-heading p { margin: 0.3rem 0 0; color: #aab7cc; }
.detail-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.8rem; }
.detail-card { min-width: 0; padding: 1rem; border: 1px solid #33415d; border-radius: 0.6rem; background: #10182a; }
.detail-card p { margin: 0.35rem 0; }
.copyable { display: block; max-width: 100%; overflow-wrap: anywhere; user-select: all; color: #dce6f7; font-family: ui-monospace, SFMono-Regular, Consolas, monospace; }
.attempt-list { display: grid; gap: 0.8rem; }
.output-preview { max-width: 100%; max-height: 12rem; overflow: auto; white-space: pre-wrap; overflow-wrap: anywhere; }
.output-observer { margin-top: 1.5rem; padding: clamp(1rem, 3vw, 1.5rem); border-left: 0.3rem solid #8cc8ff; }
.output-observer[data-state="following"] { border-left-color: #f4bd50; }
.output-observer[data-state="complete"] { border-left-color: #47c990; }
.output-observer[data-state="incomplete"],
.output-observer[data-state="daemon_lost"],
.output-observer[data-state="disconnected"] { border-left-color: #ff7b72; }
.output-context { display: flex; flex-wrap: wrap; gap: 0.5rem 1rem; color: #c5d0e1; }
.output-context p { margin: 0; }
.output-panes { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.8rem; margin-top: 1rem; }
.output-pane { min-width: 0; }
.output-pane__content {
  height: min(24rem, 45vh); margin: 0; padding: 1rem; overflow: auto;
  border: 1px solid #33415d; border-radius: 0.5rem; background: #090e1a;
  color: #e8edf7; white-space: pre-wrap; overflow-wrap: anywhere;
  font: 0.82rem/1.55 ui-monospace, SFMono-Regular, Consolas, monospace;
}
.route-view[aria-busy="true"] { cursor: progress; }
[hidden] { display: none !important; }
:focus-visible { outline: 3px solid #8cc8ff; outline-offset: 3px; }
@media (max-width: 42rem) {
  .shell-header__inner { align-items: flex-start; flex-direction: column; gap: 0.75rem; padding-block: 1rem; }
  .primary-nav { width: 100%; align-items: stretch; flex-direction: column; }
  .primary-nav a { width: 100%; text-align: left; }
  .advanced-nav { align-items: stretch; flex-direction: column; margin: 0.35rem 0 0; padding: 0.65rem 0 0; border-left: 0; border-top: 1px solid #3f4d67; }
  .page { padding-block: 1.5rem 3rem; }
  .grid, .detail-grid, .output-panes, .recovery-choices, .definition-contract, .editor-fields { grid-template-columns: 1fr; }
  .definition-contract .detail-card:first-child, .editor-fields .field--wide { grid-column: auto; }
  .definition-row { grid-template-columns: 1fr; }
  .jobs-toolbar, .schedules-toolbar { grid-template-columns: 1fr; }
  .state-filters { grid-column: auto; }
  .job-row, .schedule-row { grid-template-columns: 1fr 1fr; }
  .argv-row { align-items: stretch; flex-direction: column; }
  .schedule-label { grid-column: 1 / -1; }
  .job-label { grid-column: 1 / -1; }
  .job-action { grid-column: 1 / -1; }
  .pagination, .detail-heading { align-items: stretch; flex-direction: column; }
  .startup-control { grid-template-columns: 1fr; }
  .startup-control .button { width: 100%; }
}
@media (max-width: 28rem) {
  .job-row, .schedule-row { grid-template-columns: 1fr; }
  .job-label, .job-action, .schedule-label { grid-column: auto; }
}
@media (prefers-reduced-motion: reduce) {
  *, *::before, *::after { scroll-behavior: auto !important; transition-duration: 0.01ms !important; }
}
`;

const BROWSER_SCRIPT = `(() => {
  "use strict";
  const byId = (id) => document.getElementById(id);
  const statusPanel = byId("queue-status");
  const cards = byId("health-dimensions");
  const empty = byId("empty-state");
  const evidence = byId("technical-evidence");
  const dashboardView = byId("dashboard-view");
  const jobsView = byId("jobs-view");
  const schedulesView = byId("schedules-view");
  const definitionsView = byId("definitions-view");
  const runView = byId("run-view");
  const systemView = byId("system-view");
  const currentRoute = location.pathname.endsWith("/jobs")
    ? "jobs"
    : location.pathname.endsWith("/schedules")
      ? "schedules"
      : location.pathname.endsWith("/run")
        ? "run"
        : location.pathname.endsWith("/system")
          ? "system"
          : location.pathname.endsWith("/definitions") ? "definitions" : "dashboard";
  let systemProjection = null;
  let pendingStartupIntent = null;

  function setText(id, value) { byId(id).textContent = value; }
  function timeText(value) { return value || "No observation available"; }
  function setTime(id, value) {
    const element = byId(id);
    element.textContent = timeText(value);
    if (value) element.setAttribute("datetime", value);
    else element.removeAttribute("datetime");
  }
  function tone(health) {
    if (health === "healthy") return "success";
    if (health === "recovering" || health === "degraded") return "warning";
    return "danger";
  }
  function diagnosticAction(dimension, fallback) {
    return dimension && dimension.diagnostic ? dimension.diagnostic.nextAction : fallback;
  }
  function totalDepth(byState) {
    const values = Object.values(byState);
    return values.every((value) => value !== null)
      ? values.reduce((sum, value) => sum + value, 0)
      : null;
  }
  function card(heading, value, detail, dimension, fallback) {
    const section = document.createElement("section");
    section.className = "panel";
    section.dataset.tone = tone(dimension.health);
    const title = document.createElement("h3");
    title.textContent = heading;
    const metric = document.createElement("p");
    metric.className = "metric state-word";
    metric.dataset.tone = tone(dimension.health);
    metric.textContent = value;
    const description = document.createElement("p");
    description.className = "metric-detail";
    description.textContent = detail;
    const action = document.createElement("p");
    action.className = "dimension-action";
    action.textContent = "Next: " + diagnosticAction(dimension, fallback);
    const freshness = document.createElement("p");
    freshness.className = "dimension-freshness";
    freshness.append("Observed ");
    const time = document.createElement("time");
    time.dateTime = dimension.observedAt;
    time.textContent = dimension.observedAt;
    freshness.append(time);
    section.append(title, metric, description, action, freshness);
    return section;
  }
  function mainCopy(projection) {
    if (projection.phase === "loading") return {
      state: "loading", label: "Loading", heading: "Synchronizing Queue status",
      summary: "The console is reading supported Queue state and establishing acknowledged event progress.",
      next: "Wait for initial synchronization to complete."
    };
    if (projection.phase === "stale") return {
      state: "stale", label: "Stale", heading: "Refreshing Queue evidence",
      summary: "Previously observed dimensions remain visible, but the console will not present them as current until complete resynchronization finishes.",
      next: projection.synchronization.diagnostic
        ? projection.synchronization.diagnostic.nextAction
        : "Keep this console open while it reconnects and resynchronizes."
    };
    if (projection.phase === "unavailable") return {
      state: "unavailable", label: "Unavailable", heading: "Queue is unavailable",
      summary: "This console is running, but the local Queue protocol did not respond.",
      next: projection.synchronization.diagnostic
        ? projection.synchronization.diagnostic.nextAction
        : "Retry, then inspect 'omqueue status' if this persists."
    };
    const status = projection.status;
    const copies = {
      healthy: ["current", "Current", "Queue is ready", "OMQueue is reachable and every reported health dimension is current."],
      recovering: ["recovering", "Recovering", "Queue is recovering", "OMQueue is reachable while Startup recovery reconciles prior Attempts."],
      degraded: ["degraded", "Needs attention", "Queue needs attention", "OMQueue is reachable, but one or more reported dimensions need attention."],
      partial: ["partial", "Partial status", "Some Queue evidence is unavailable", "Known dimensions remain visible; unavailable dimensions are identified independently."]
    };
    const selected = copies[status.overall.health];
    const dimensions = [status.recovery, status.scheduler, status.storage, status.migration,
      status.hostConfiguration.disk, status.durableRecords, status.queueDepth,
      status.deadLetters, status.capacity];
    const problem = dimensions.find((dimension) => dimension.diagnostic);
    return {
      state: selected[0], label: selected[1], heading: selected[2], summary: selected[3],
      next: problem ? problem.diagnostic.nextAction : "No action is needed. Keep this Dashboard open for live updates."
    };
  }
  function render(projection) {
    const copy = mainCopy(projection);
    statusPanel.dataset.state = copy.state;
    setText("status-label", copy.label);
    setText("status-heading", copy.heading);
    setText("status-summary", copy.summary);
    setText("status-next", copy.next);
    setTime("status-observed-at", projection.status
      ? projection.status.overall.observedAt
      : projection.synchronization.observedAt);
    cards.replaceChildren();
    const status = projection.status;
    if (status) {
      const recoveryValue = status.recovery.health === "unavailable"
        ? "Unavailable" : status.recovery.phase === "complete" ? "Complete" : "Reconciling Attempts";
      const recoveryDetail = status.recovery.health === "unavailable"
        ? "Recovery evidence could not be observed."
        : status.recovery.retryAfterMs === null
          ? "No recovery wait is active."
          : "Retry after " + status.recovery.retryAfterMs + " ms.";
      cards.append(card("Recovery", recoveryValue, recoveryDetail,
        status.recovery, "No recovery action is needed."));
      const depth = totalDepth(status.queueDepth.byState);
      const activeValues = [status.queueDepth.byState.queued, status.queueDepth.byState.running,
        status.queueDepth.byState.retry_wait, status.queueDepth.byState.cancel_requested];
      const activeDepth = activeValues.every((value) => value !== null)
        ? activeValues.reduce((sum, value) => sum + value, 0)
        : null;
      cards.append(card("Work waiting or running", activeDepth === null ? "Unavailable" : activeDepth + " active or waiting",
        status.queueDepth.health === "unavailable" ? "Queue depth could not be observed." :
          status.queueDepth.byState.queued + " queued · " + status.queueDepth.byState.running + " running · " + status.queueDepth.byState.retry_wait + " waiting to Retry",
        status.queueDepth, activeDepth === 0 ? "No active work needs review." : "Inspect current Job state with 'omqueue job list'."));
      const deadLetterDetail = status.deadLetters.count === null
        ? "Dead Letter evidence could not be observed."
        : status.deadLetters.count === 0
          ? "No failed Jobs require an explicit recovery decision."
          : "Failed Jobs have no automatic progress remaining.";
      const deadLetterAction = status.deadLetters.count === null
        ? "Inspect the technical evidence for the exact recovery action."
        : status.deadLetters.count === 0
          ? "No recovery decision is needed."
          : "Run 'omqueue job list --state failed' to choose a recovery decision.";
      cards.append(card("Dead Letters", status.deadLetters.count === null ? "Unavailable" : String(status.deadLetters.count),
        deadLetterDetail, status.deadLetters, deadLetterAction));
      const capacity = status.capacity.used === null || status.capacity.available === null
        ? "Unavailable" : status.capacity.used + " used · " + status.capacity.available + " available";
      cards.append(card("Execution capacity", capacity,
        status.capacity.configured + " execution slots configured; active Attempts and Execution holds consume them.",
        status.capacity, "No capacity action is needed."));
      const depthValues = Object.values(status.queueDepth.byState);
      empty.hidden = !(depthValues.every((value) => value !== null) && totalDepth(status.queueDepth.byState) === 0);
    } else {
      empty.hidden = true;
      const notice = document.createElement("p");
      notice.className = projection.phase === "loading" ? "loading-state" : "notice";
      notice.dataset.tone = projection.phase === "loading" ? "warning" : "danger";
      if (projection.phase === "loading") notice.setAttribute("aria-busy", "true");
      notice.textContent = projection.phase === "loading"
        ? "Waiting for the first complete supported-state synchronization."
        : "No current Queue dimensions are available. Exact diagnostics remain below.";
      cards.append(notice);
    }
    evidence.textContent = JSON.stringify(projection, null, 2);
    void loadRecentJobs();
    void loadRecentSchedules();
  }

  function relativeAge(value) {
    const milliseconds = Date.now() - Date.parse(value);
    if (!Number.isFinite(milliseconds)) return "exact time available";
    const future = milliseconds < 0;
    const absolute = Math.abs(milliseconds);
    const units = absolute < 60_000 ? [Math.max(1, Math.round(absolute / 1000)), "second"]
      : absolute < 3_600_000 ? [Math.round(absolute / 60_000), "minute"]
      : absolute < 86_400_000 ? [Math.round(absolute / 3_600_000), "hour"]
      : [Math.round(absolute / 86_400_000), "day"];
    return future ? "in " + units[0] + " " + units[1] + (units[0] === 1 ? "" : "s")
      : units[0] + " " + units[1] + (units[0] === 1 ? "" : "s") + " ago";
  }
  function jobAction(job, inspection) {
    if (job.state === "queued") return "Waiting for execution capacity; no operator action is needed.";
    if (job.state === "running") return "An Attempt is running; inspect its current bounded evidence.";
    if (job.state === "retry_wait") return "Automatic Retry is scheduled; inspect its eligibility time.";
    if (job.state === "cancel_requested") return "Cancellation is pending confirmation; inspect the active Attempt.";
    if (job.state === "succeeded") return "No recovery is needed; Trigger a new Job for another execution.";
    if (job.state === "cancelled") return "Trigger a new Job if another execution is intended.";
    if (job.state === "failed") return "Choose an explicit recovery: Manual Retry this immutable snapshot or Trigger a new Job from the current Definition.";
    return inspection && inspection.executionHold
      ? "Reconcile execution evidence, or acknowledge possible duplicate effects before recovery."
      : "Inspect the unknown Attempt evidence before choosing recovery.";
  }
  function outcome(job) {
    return job.latestAttempt && job.latestAttempt.outcomeCode
      ? job.latestAttempt.outcomeCode
      : job.latestAttempt ? "Attempt " + job.latestAttempt.state : "No Attempt yet";
  }
  function appendTime(parent, value) {
    const time = document.createElement("time");
    time.dateTime = value;
    time.title = value;
    time.textContent = relativeAge(value);
    parent.append(time);
  }
  function makeJobRow(job, select) {
    const item = document.createElement("li");
    const row = document.createElement(select ? "button" : "article");
    if (select) row.type = "button";
    row.className = "job-row";
    row.dataset.jobId = job.jobId;
    if (select) row.setAttribute("aria-label", "Inspect " + (job.label === undefined ? "unnamed Job" : job.label));
    const label = document.createElement("span");
    label.className = "job-label";
    label.textContent = job.label === undefined ? "(unnamed)" : job.label;
    const identity = document.createElement("small");
    identity.textContent = "Job " + job.jobId;
    label.append(identity);
    const state = document.createElement("span");
    state.className = "job-state";
    state.dataset.state = job.state;
    state.textContent = job.state.replace("_", " ");
    const age = document.createElement("span");
    age.className = "job-cell";
    appendTime(age, job.createdAt);
    const exact = document.createElement("small");
    exact.textContent = job.createdAt;
    age.append(exact);
    const result = document.createElement("span");
    result.className = "job-cell";
    result.textContent = outcome(job);
    const action = document.createElement("span");
    action.className = "job-cell job-action";
    action.textContent = jobAction(job);
    row.append(label, state, age, result, action);
    if (select) row.addEventListener("click", () => void loadJob(job.jobId, row));
    item.append(row);
    return item;
  }
  async function fetchJson(path) {
    const response = await fetch(path, { headers: { "Accept": "application/json" } });
    const body = await response.json();
    if (!response.ok || body.ok !== true) throw body;
    return body;
  }
  let recentLoading = false;
  let recentRefreshPending = false;
  async function loadRecentJobs() {
    const list = byId("recent-jobs-list");
    if (!list) return;
    if (recentLoading) {
      recentRefreshPending = true;
      return;
    }
    recentLoading = true;
    try {
      const body = await fetchJson("jobs-data?limit=6");
      list.replaceChildren(...body.page.jobs.map((job) => makeJobRow(job, false)));
      byId("recent-jobs-empty").hidden = body.page.jobs.length !== 0;
      setTime("recent-jobs-observed-at", body.observedAt);
      byId("recent-jobs-error").hidden = true;
      byId("recent-jobs-evidence").textContent = JSON.stringify(body, null, 2);
    } catch (error) {
      list.replaceChildren();
      byId("recent-jobs-empty").hidden = true;
      setTime("recent-jobs-observed-at", "");
      byId("recent-jobs-error").hidden = false;
      byId("recent-jobs-error").textContent = "Recent Jobs are unavailable. " + (error.diagnostic ? error.diagnostic.nextAction : "Reload this page.");
      byId("recent-jobs-evidence").textContent = JSON.stringify(error, null, 2);
    } finally {
      recentLoading = false;
      if (recentRefreshPending) {
        recentRefreshPending = false;
        void loadRecentJobs();
      }
    }
  }
  function scheduleTiming(schedule) {
    return schedule.at ? "Once at " + schedule.at : "Cron " + schedule.cron;
  }
  function scheduleAction(schedule) {
    if (schedule.status === "enabled") return "Future Occurrences remain enabled; inspect timing and input.";
    if (schedule.status === "disabled") return "No future Occurrence will be accepted until separately enabled.";
    if (schedule.status === "completed") return "Open the completed Occurrence evidence or accepted Job.";
    return "Archived from normal discovery; inspect this stable identity directly.";
  }
  function completionLinks(schedule) {
    const completion = schedule.completion;
    if (!completion) return;
    const links = document.createElement("p");
    links.className = "schedule-completion-links";
    const occurrence = document.createElement("a");
    occurrence.href = "schedules?scheduleId=" + encodeURIComponent(schedule.scheduleId);
    occurrence.textContent = "Inspect completed Occurrence " + completion.occurrence.occurrenceId;
    links.append(occurrence);
    if (completion.occurrence.jobId) {
      const job = document.createElement("a");
      job.href = "jobs?jobId=" + encodeURIComponent(completion.occurrence.jobId);
      job.textContent = "Inspect accepted Job " + completion.occurrence.jobId;
      links.append(job);
    }
    return links;
  }
  function makeScheduleRow(schedule, select) {
    const item = document.createElement("li");
    const row = document.createElement(select ? "button" : "article");
    if (select) row.type = "button";
    row.className = "schedule-row";
    row.dataset.scheduleId = schedule.scheduleId;
    if (select) row.setAttribute("aria-label", "Inspect " + (schedule.label === undefined ? "unnamed Schedule" : schedule.label) + ", identity " + schedule.scheduleId);
    const label = document.createElement("span");
    label.className = "schedule-label";
    label.textContent = schedule.label === undefined ? "(unnamed)" : schedule.label;
    const identity = document.createElement("small");
    identity.textContent = "Schedule " + schedule.scheduleId;
    label.append(identity);
    const timing = document.createElement("span");
    timing.className = "schedule-cell schedule-timing";
    timing.textContent = scheduleTiming(schedule);
    const zone = document.createElement("small");
    zone.textContent = schedule.timeZone + " · Late policy " + schedule.latePolicy;
    timing.append(zone);
    const status = document.createElement("span");
    status.className = "schedule-status";
    status.dataset.status = schedule.status;
    status.textContent = schedule.status;
    const action = document.createElement("span");
    action.className = "schedule-cell";
    action.textContent = scheduleAction(schedule);
    const definition = document.createElement("small");
    definition.textContent = "Definition " + schedule.definitionId;
    action.append(definition);
    row.append(label, timing, status, action);
    if (select) row.addEventListener("click", () => void loadSchedule(schedule.scheduleId, row));
    item.append(row);
    const links = completionLinks(schedule);
    if (links) item.append(links);
    return item;
  }
  let recentSchedulesLoading = false;
  let recentSchedulesRefreshPending = false;
  async function loadRecentSchedules() {
    const list = byId("recent-schedules-list");
    if (!list) return;
    if (recentSchedulesLoading) {
      recentSchedulesRefreshPending = true;
      return;
    }
    recentSchedulesLoading = true;
    try {
      const body = await fetchJson("schedules-data?limit=6");
      list.replaceChildren(...body.page.schedules.map((schedule) => makeScheduleRow(schedule, false)));
      byId("recent-schedules-empty").hidden = body.page.schedules.length !== 0;
      byId("recent-schedules-error").hidden = true;
      byId("recent-schedules-evidence").textContent = JSON.stringify(body, null, 2);
      setTime("recent-schedules-observed-at", body.observedAt);
    } catch (error) {
      list.replaceChildren();
      byId("recent-schedules-empty").hidden = true;
      byId("recent-schedules-error").hidden = false;
      byId("recent-schedules-error").textContent = "Schedules are unavailable. " + (error.diagnostic ? error.diagnostic.nextAction : "Reload this page.");
      byId("recent-schedules-evidence").textContent = JSON.stringify(error, null, 2);
      setTime("recent-schedules-observed-at", "");
    } finally {
      recentSchedulesLoading = false;
      if (recentSchedulesRefreshPending) {
        recentSchedulesRefreshPending = false;
        void loadRecentSchedules();
      }
    }
  }

  const MAX_OUTPUT_PANE_CHARACTERS = 262144;
  let outputSource;
  let selectedOutputJobId;
  const outputEvidence = { jobId: undefined, state: "idle", streams: { stdout: {}, stderr: {} } };
  function previewText(payload) {
    return payload.encoding === "utf8" ? payload.text : "Base64: " + payload.base64;
  }
  function safeOutputText(text) {
    return text.replace(/[\\u0000-\\u0008\\u000b\\u000c\\u000e-\\u001f\\u007f-\\u009f\\u2028-\\u202e\\u2066-\\u2069]/gu,
      (character) => "\\\\u" + character.charCodeAt(0).toString(16).padStart(4, "0"));
  }
  function setOutputState(state, heading, summary, next) {
    const observer = byId("output-observer");
    observer.dataset.state = state;
    byId("output-state").textContent = heading;
    byId("output-summary").textContent = summary;
    byId("output-next").textContent = next;
    outputEvidence.state = state;
    byId("output-follow-evidence").textContent = JSON.stringify(outputEvidence, null, 2);
  }
  function resetOutput(jobId) {
    outputSource?.close();
    outputSource = undefined;
    selectedOutputJobId = jobId;
    outputEvidence.jobId = jobId;
    outputEvidence.state = "idle";
    outputEvidence.streams = { stdout: {}, stderr: {} };
    delete outputEvidence.terminal;
    delete outputEvidence.completion;
    for (const stream of ["stdout", "stderr"]) {
      byId("output-" + stream).textContent = "No bytes observed yet.";
      byId("output-" + stream + "-cursor").textContent = "0 bytes observed";
    }
    byId("output-attempt-context").textContent = "No Attempt selected by an observation.";
    byId("output-start").disabled = false;
    byId("output-stop").disabled = true;
    setOutputState("idle", "Ready to follow Output", "Start one observation at the latest Attempt visible now. Older Attempts will be skipped.", "Start observation when you are ready. Queue work is never changed by this view.");
  }
  function appendOutputChunk(chunk) {
    const stream = chunk.stream;
    const pane = byId("output-" + stream);
    const previous = outputEvidence.streams[stream];
    const attemptChanged = previous.attemptId !== chunk.attemptId;
    const tagged = chunk.payload.encoding === "utf8"
      ? safeOutputText(chunk.payload.text)
      : "[Base64 bytes; not decoded as text]\\n" + chunk.payload.base64;
    let content = pane.textContent === "No bytes observed yet." ? "" : pane.textContent;
    if (attemptChanged) content += (content === "" ? "" : "\\n") + "— Attempt " + chunk.attemptNumber + " —\\n";
    content += tagged;
    if (content.length > MAX_OUTPUT_PANE_CHARACTERS) {
      content = "[Earlier rendered content removed to keep this pane bounded.]\\n" + content.slice(-MAX_OUTPUT_PANE_CHARACTERS);
    }
    pane.textContent = content;
    pane.scrollTop = pane.scrollHeight;
    outputEvidence.streams[stream] = {
      attemptId: chunk.attemptId, attemptNumber: chunk.attemptNumber,
      artifactId: chunk.artifactId, cursor: chunk.endByte,
      lastRange: { startByte: chunk.startByte, endByte: chunk.endByte },
      observedEndpoint: chunk.endpoint, encoding: chunk.payload.encoding
    };
    byId("output-" + stream + "-cursor").textContent = chunk.endByte + " bytes observed · " + chunk.payload.encoding;
    byId("output-attempt-context").textContent = "Following Attempt " + chunk.attemptNumber + ". Attempts are observed in order; stdout and stderr timing is independent.";
    byId("output-follow-evidence").textContent = JSON.stringify(outputEvidence, null, 2);
  }
  function refreshObservedLifecycle(completion, observedAt) {
    if (!completion || completion.inspection.job.jobId !== selectedOutputJobId ||
      completion.inspection.job.jobId !== selectedInspection?.job.jobId) return;
    renderInspection({ observedAt, inspection: completion.inspection });
    outputEvidence.completion = completion.attempts;
  }
  function finishOutput(source, event) {
    if (source !== outputSource) return;
    source.close();
    outputSource = undefined;
    byId("output-start").disabled = false;
    byId("output-start").textContent = "Start new observation";
    byId("output-stop").disabled = true;
    outputEvidence.terminal = {
      state: event.state, jobId: event.jobId, observedAt: event.observedAt,
      ...(event.diagnostic ? { diagnostic: event.diagnostic } : {})
    };
    refreshObservedLifecycle(event.completion, event.observedAt);
    if (event.state === "complete") {
      setOutputState("complete", "Output observation complete", "All proven terminal totals for the observed Attempts were drained.", "A later Manual Retry requires a new observation.");
    } else if (event.state === "incomplete") {
      setOutputState("incomplete", "Output is incomplete", "The Job became unknown without enough terminal evidence to prove complete Output.", event.diagnostic.nextAction);
    } else if (event.state === "daemon_lost") {
      setOutputState("daemon_lost", "Queue connection was lost", "This observation stopped and will not reconnect automatically.", "Restore the Queue, inspect the Job, then start a new observation.");
    } else {
      setOutputState("disconnected", "Output observation stopped", "The observation ended before completeness could be proven.", event.diagnostic ? event.diagnostic.nextAction : "Inspect the Job, then start a new observation.");
    }
  }
  function startOutput() {
    if (!selectedOutputJobId || outputSource) return;
    resetOutput(selectedOutputJobId);
    byId("output-start").disabled = true;
    byId("output-stop").disabled = false;
    setOutputState("following", "Following live Output", "Waiting for a current Attempt or bounded Output bytes.", "Keep this observation open until completion, or stop it without changing Queue work.");
    const source = new EventSource("output-events?jobId=" + encodeURIComponent(selectedOutputJobId));
    outputSource = source;
    source.addEventListener("output-chunk", (event) => {
      if (outputSource !== source) return;
      try { appendOutputChunk(JSON.parse(event.data).output); }
      catch { finishOutput(source, { state: "disconnected" }); }
    });
    source.addEventListener("output-end", (event) => {
      if (outputSource !== source) return;
      try { finishOutput(source, JSON.parse(event.data)); }
      catch { finishOutput(source, { state: "disconnected" }); }
    });
    source.onerror = () => {
      if (outputSource !== source) return;
      finishOutput(source, { state: "disconnected" });
    };
  }
  function stopOutput() {
    outputSource?.close();
    outputSource = undefined;
    byId("output-start").disabled = false;
    byId("output-start").textContent = "Start new observation";
    byId("output-stop").disabled = true;
    setOutputState("disconnected", "Observation stopped here", "The browser disconnected before completeness was proven. Queue work continues unchanged.", "Inspect current Job evidence or start a new observation.");
  }
  function copyable(label, value) {
    const p = document.createElement("p");
    const strong = document.createElement("strong");
    strong.textContent = label + ": ";
    const code = document.createElement("code");
    code.className = "copyable";
    code.textContent = String(value);
    p.append(strong, code);
    return p;
  }
  function attemptCard(attempt) {
    const card = document.createElement("section");
    card.className = "detail-card";
    const heading = document.createElement("h3");
    heading.textContent = "Attempt " + attempt.attemptNumber + " · " + attempt.state;
    card.append(heading, copyable("Attempt identity", attempt.attemptId), copyable("Claimed", attempt.claimedAt));
    if (attempt.finishedAt) card.append(copyable("Finished", attempt.finishedAt));
    if (attempt.outcome) {
      card.append(copyable("Outcome", attempt.outcome.code));
      const diagnostic = document.createElement("p");
      diagnostic.textContent = attempt.outcome.diagnostic;
      card.append(diagnostic, copyable("Exit code", attempt.outcome.exitCode === null ? "none" : attempt.outcome.exitCode), copyable("Exit signal", attempt.outcome.exitSignal || "none"));
    }
    for (const stream of ["stdout", "stderr"]) {
      const output = attempt.output[stream];
      const details = document.createElement("details");
      const summary = document.createElement("summary");
      summary.textContent = stream + " preview · " + output.totalBytes + " bytes · " + output.availability;
      const first = document.createElement("pre");
      first.className = "technical-evidence output-preview";
      first.textContent = previewText(output.first);
      const tail = document.createElement("pre");
      tail.className = "technical-evidence output-preview";
      tail.textContent = previewText(output.tail);
      details.append(summary, copyable("Artifact identity", output.artifactId), copyable("SHA-256", output.sha256 || "pending"), first);
      if (output.omittedBytes > 0) details.append(document.createTextNode(output.omittedBytes + " bytes omitted between previews."));
      if (output.availability === "available" && output.totalBytes > 2048) details.append(tail);
      card.append(details);
    }
    if (attempt.result) card.append(copyable("Result artifact", attempt.result.artifactId), copyable("Result availability", attempt.result.availability), copyable("Result SHA-256", attempt.result.sha256));
    else { const none = document.createElement("p"); none.textContent = "No Result artifact."; card.append(none); }
    return card;
  }
  let inspectionRequestSequence = 0;
  let selectedInspection;
  let pendingCancellationIntent;
  let cancellationEvidence;
  let pendingRecoveryIntent;
  let recoveryEvidence;
  function cancellationEligible(state) {
    return state === "queued" || state === "retry_wait" || state === "running";
  }
  function manualRetryEligible(state) {
    return state === "failed" || state === "unknown";
  }
  function activeExecutionHold(inspection) {
    return inspection.executionHold && inspection.executionHold.status === "active";
  }
  function renderRecoveryChoices(inspection) {
    const job = inspection.job;
    const retryEligible = manualRetryEligible(job.state);
    const releaseEligible = job.state === "unknown" && activeExecutionHold(inspection);
    byId("recovery-action").hidden = !retryEligible && !releaseEligible;
    byId("recovery-retry-choice").hidden = !retryEligible;
    byId("recovery-release-choice").hidden = !releaseEligible;
    byId("recovery-retry-open").textContent = pendingRecoveryIntent &&
      pendingRecoveryIntent.jobId === job.jobId && pendingRecoveryIntent.action === "retry"
      ? "Retry this recovery request" : "Retry this execution";
    byId("recovery-release-open").textContent = pendingRecoveryIntent &&
      pendingRecoveryIntent.jobId === job.jobId && pendingRecoveryIntent.action === "release_hold"
      ? "Retry this hold release" : "Release the hold";
    byId("recovery-introduction").textContent = job.state === "unknown"
      ? "The previous execution is uncertain. Choose whether to run the same immutable execution again or only free the capacity and overlap fence while preserving the unknown outcome."
      : "This Job has no automatic progress remaining. You can retry the same immutable execution without changing its automatic Retry budget.";
  }
  function renderInspection(body) {
    const inspection = body.inspection;
    const job = inspection.job;
    selectedInspection = inspection;
    byId("job-detail-title").textContent = job.label === undefined ? "(unnamed)" : job.label;
    byId("job-detail-summary").textContent = job.state.replace("_", " ") + " · " + relativeAge(job.createdAt);
    byId("job-detail-action").textContent = jobAction(job, inspection);
    const snapshot = byId("job-snapshot");
    const definitionSnapshot = document.createElement("pre");
    definitionSnapshot.className = "technical-evidence";
    definitionSnapshot.textContent = JSON.stringify(inspection.snapshot.definition, null, 2);
    const triggerInput = document.createElement("pre");
    triggerInput.className = "technical-evidence";
    triggerInput.textContent = JSON.stringify(inspection.snapshot.triggerInput, null, 2);
    snapshot.replaceChildren(copyable("Job identity", job.jobId), copyable("Definition identity", job.definitionId), copyable("Definition revision", job.definitionRevision), copyable("Definition snapshot SHA-256", job.definitionSnapshotSha256), copyable("Trigger input bytes", job.triggerInputBytes), copyable("Trigger input SHA-256", job.triggerInputSha256), copyable("Created", job.createdAt), copyable("Queued", job.queuedAt), copyable("Captured Definition", "Escaped JSON follows"), definitionSnapshot, copyable("Canonical Trigger input", "Escaped JSON follows"), triggerInput);
    const attempts = byId("attempt-history");
    attempts.replaceChildren(...inspection.attempts.map(attemptCard));
    byId("no-attempts").hidden = inspection.attempts.length !== 0;
    byId("job-detail-evidence").textContent = JSON.stringify(body, null, 2);
    setTime("job-detail-observed-at", body.observedAt);
    const selectedRow = [...document.querySelectorAll(".job-row[data-job-id]")].find((row) => row.dataset.jobId === job.jobId);
    if (selectedRow) {
      const state = selectedRow.querySelector(".job-state");
      if (state) {
        state.dataset.state = job.state;
        state.textContent = job.state.replace("_", " ");
      }
      const cells = selectedRow.querySelectorAll(".job-cell");
      const latestAttempt = inspection.attempts.at(-1);
      if (cells[1]) cells[1].textContent = latestAttempt && latestAttempt.outcome
        ? latestAttempt.outcome.code
        : latestAttempt ? "Attempt " + latestAttempt.state : "No Attempt yet";
      if (cells[2]) cells[2].textContent = jobAction(job, inspection);
    }
    const eligible = cancellationEligible(job.state);
    byId("cancel-action").hidden = !eligible;
    byId("cancel-open").hidden = !eligible;
    if (!eligible) byId("cancel-dialog").close();
    if (!manualRetryEligible(job.state)) byId("recovery-dialog").close();
    byId("cancel-open").textContent = pendingCancellationIntent && pendingCancellationIntent.jobId === job.jobId
      ? "Retry Cancellation"
      : "Cancel Job";
    renderRecoveryChoices(inspection);
  }
  function clearJobSelection() {
    selectedInspection = undefined;
    outputSource?.close();
    outputSource = undefined;
    selectedOutputJobId = undefined;
    byId("output-start").disabled = true;
    byId("output-stop").disabled = true;
    byId("cancel-action").hidden = true;
    byId("cancel-open").hidden = true;
    byId("recovery-action").hidden = true;
    byId("cancel-dialog").close();
    byId("recovery-dialog").close();
  }
  async function loadJob(jobId, button) {
    const preserveCancellationEvidence = selectedInspection?.job.jobId === jobId &&
      (cancellationEvidence !== undefined || pendingCancellationIntent?.jobId === jobId);
    const preserveRecoveryEvidence = selectedInspection?.job.jobId === jobId &&
      (recoveryEvidence !== undefined || pendingRecoveryIntent?.jobId === jobId);
    const requestSequence = ++inspectionRequestSequence;
    clearJobSelection();
    byId("cancel-result").hidden = true;
    byId("recovery-result").hidden = true;
    const detail = byId("job-detail");
    detail.hidden = false;
    detail.setAttribute("aria-busy", "true");
    byId("job-detail-title").textContent = "Loading selected Job…";
    byId("job-detail-summary").textContent = "Waiting for supported Queue inspection evidence.";
    byId("job-detail-action").textContent = "Wait for the selected Job inspection to complete.";
    byId("job-snapshot").replaceChildren();
    byId("attempt-history").replaceChildren();
    byId("no-attempts").hidden = true;
    byId("job-detail-evidence").textContent = "Loading selected Job evidence.";
    setTime("job-detail-observed-at", "");
    document.querySelectorAll(".job-row[aria-current]").forEach((row) => row.removeAttribute("aria-current"));
    if (button) button.setAttribute("aria-current", "true");
    try {
      const body = await fetchJson("job-data?jobId=" + encodeURIComponent(jobId));
      if (requestSequence !== inspectionRequestSequence) return;
      renderInspection(body);
      resetOutput(body.inspection.job.jobId);
      byId("cancel-result").hidden = !preserveCancellationEvidence;
      byId("recovery-result").hidden = !preserveRecoveryEvidence;
      if (!preserveCancellationEvidence) {
        cancellationEvidence = undefined;
        byId("cancel-result").hidden = true;
        byId("cancel-evidence").textContent = "No Cancellation requested from this selected Job view.";
      }
      if (!preserveRecoveryEvidence) {
        recoveryEvidence = undefined;
        byId("recovery-result").hidden = true;
        byId("recovery-evidence").textContent = "No recovery requested from this selected Job view.";
      }
      detail.removeAttribute("aria-busy");
      detail.focus();
    } catch (error) {
      if (requestSequence !== inspectionRequestSequence) return;
      byId("job-detail-title").textContent = "Selected Job is unavailable";
      byId("job-detail-summary").textContent = error.diagnostic ? error.diagnostic.message : "The Job could not be loaded.";
      byId("job-detail-action").textContent = error.diagnostic ? error.diagnostic.nextAction : "Reload the Jobs page.";
      byId("job-detail-evidence").textContent = JSON.stringify(error, null, 2);
      detail.removeAttribute("aria-busy");
    }
  }
  function openCancellation() {
    if (!selectedInspection || !cancellationEligible(selectedInspection.job.state)) return;
    const job = selectedInspection.job;
    if (!pendingCancellationIntent || pendingCancellationIntent.jobId !== job.jobId) {
      pendingCancellationIntent = { interactionId: crypto.randomUUID(), jobId: job.jobId };
    }
    byId("cancel-confirm").disabled = false;
    byId("cancel-confirm").textContent = "Request Cancellation";
    byId("cancel-job-identity").textContent = job.jobId;
    byId("cancel-behavior").textContent = job.state === "running"
      ? "This Job is active. OMQueue records the request, asks the Attempt supervisor to terminate its controlled process tree gracefully, forces termination after the configured grace period when needed, and reports Cancellation only after termination is confirmed."
      : "This Job is waiting. OMQueue cancels it immediately and prevents a new Attempt from starting.";
    byId("cancel-dialog").showModal();
  }
  async function refreshCancellation(jobId) {
    const requestSequence = inspectionRequestSequence;
    const current = () => requestSequence === inspectionRequestSequence && selectedInspection?.job.jobId === jobId && selectedInspection.job.state === "cancel_requested";
    while (current()) {
      await new Promise((resolve) => setTimeout(resolve, 250));
      if (!current()) return;
      try {
        const body = await fetchJson("job-data?jobId=" + encodeURIComponent(jobId));
        if (!current()) return;
        renderInspection(body);
        if (body.inspection.job.state !== "cancel_requested") {
          byId("cancel-result").dataset.tone = body.inspection.job.state === "cancelled" ? "success" : "warning";
          byId("cancel-result").textContent = body.inspection.job.state === "cancelled"
            ? "Cancellation was confirmed. Exact terminal evidence is refreshed below."
            : "The Cancellation race resolved as " + body.inspection.job.state.replace("_", " ") + ". Exact Queue evidence is refreshed below.";
          cancellationEvidence = {
            ...cancellationEvidence,
            terminalRefresh: { observedAt: body.observedAt, inspection: body.inspection }
          };
          byId("cancel-evidence").textContent = JSON.stringify(cancellationEvidence, null, 2);
          pendingCancellationIntent = undefined;
          return;
        }
      } catch (error) {
        if (!current()) return;
        byId("cancel-result").dataset.tone = "danger";
        byId("cancel-result").textContent = "Cancellation was accepted, but terminal evidence could not be refreshed. " + (error.diagnostic ? error.diagnostic.nextAction : "Inspect the selected Job again.");
        cancellationEvidence = { ...cancellationEvidence, terminalRefreshError: error };
        byId("cancel-evidence").textContent = JSON.stringify(cancellationEvidence, null, 2);
        return;
      }
    }
  }
  async function submitCancellation() {
    if (!pendingCancellationIntent || selectedInspection?.job.jobId !== pendingCancellationIntent.jobId || !cancellationEligible(selectedInspection.job.state)) return;
    const intent = pendingCancellationIntent;
    const requestSequence = inspectionRequestSequence;
    const observedInspection = selectedInspection;
    byId("cancel-confirm").disabled = true;
    byId("cancel-confirm").textContent = "Requesting Cancellation…";
    try {
      const response = await fetch("job-cancel", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify(intent)
      });
      const body = await response.json();
      if (requestSequence !== inspectionRequestSequence) return;
      byId("cancel-dialog").close();
      byId("cancel-result").hidden = false;
      byId("cancel-result").dataset.tone = body.ok ? "success" : "danger";
      byId("cancel-result").textContent = body.ok
        ? body.cancellation.changed
          ? "Cancellation was accepted. Refreshed durable Job evidence is shown below."
          : "The same Cancellation was already accepted. Refreshed durable Job evidence is shown below."
        : body.diagnostic.message + " " + body.diagnostic.nextAction;
      cancellationEvidence = body;
      byId("cancel-evidence").textContent = JSON.stringify(cancellationEvidence, null, 2);
      if (body.inspection && selectedInspection === observedInspection) renderInspection({ observedAt: body.observedAt, inspection: body.inspection });
      if (body.ok && selectedInspection.job.state === "cancel_requested") {
        void refreshCancellation(intent.jobId);
      } else if (body.ok || !cancellationEligible(selectedInspection.job.state)) {
        pendingCancellationIntent = undefined;
      } else {
        byId("cancel-open").textContent = "Retry Cancellation";
      }
      byId("cancel-result").focus();
    } catch (error) {
      if (requestSequence !== inspectionRequestSequence) return;
      byId("cancel-dialog").close();
      byId("cancel-result").hidden = false;
      byId("cancel-result").dataset.tone = "danger";
      byId("cancel-result").textContent = "The Cancellation response was lost. No rollback is assumed. Inspect current evidence, then retry this same Cancellation intent.";
      cancellationEvidence = { state: "transport_lost", interactionId: intent.interactionId, jobId: intent.jobId };
      byId("cancel-evidence").textContent = JSON.stringify(cancellationEvidence, null, 2);
      byId("cancel-open").textContent = "Retry Cancellation";
      byId("cancel-result").focus();
    } finally {
      if (requestSequence === inspectionRequestSequence) {
        byId("cancel-confirm").disabled = false;
        byId("cancel-confirm").textContent = "Request Cancellation";
      }
    }
  }
  function openRecovery(action) {
    if (!selectedInspection) return;
    const job = selectedInspection.job;
    const eligible = action === "retry"
      ? manualRetryEligible(job.state)
      : job.state === "unknown" && activeExecutionHold(selectedInspection);
    if (!eligible) return;
    if (!pendingRecoveryIntent || pendingRecoveryIntent.jobId !== job.jobId || pendingRecoveryIntent.action !== action) {
      pendingRecoveryIntent = { interactionId: crypto.randomUUID(), jobId: job.jobId, action };
    }
    const acknowledgementRequired = job.state === "unknown" || action === "release_hold";
    byId("recovery-dialog-title").textContent = action === "retry"
      ? job.state === "unknown" ? "Retry this uncertain execution?" : "Retry this failed execution?"
      : "Release uncertainty without retrying?";
    byId("recovery-dialog-summary").textContent = action === "retry"
      ? "OMQueue will add one Manual Retry Attempt from this Job's immutable snapshot. It will not reset the automatic Retry budget or use the current Definition."
      : "OMQueue will release the Execution hold without starting an Attempt. The Job and prior Attempt remain permanently unknown.";
    byId("recovery-warning").textContent = action === "retry"
      ? "Running this execution again can repeat filesystem, network, remote, or other external effects from the prior Attempt."
      : "Releasing the hold allows later execution to overlap effects that may still be active outside OMQueue's evidence.";
    byId("recovery-job-identity").textContent = job.jobId;
    byId("recovery-acknowledgement").hidden = !acknowledgementRequired;
    byId("recovery-ack").checked = false;
    byId("recovery-confirm").disabled = acknowledgementRequired;
    byId("recovery-confirm").textContent = action === "retry" ? "Request Manual Retry" : "Release Execution hold";
    byId("recovery-dialog").showModal();
  }
  async function submitRecovery() {
    if (!pendingRecoveryIntent || selectedInspection?.job.jobId !== pendingRecoveryIntent.jobId) return;
    const intent = pendingRecoveryIntent;
    if (intent.action === "retry" ? !manualRetryEligible(selectedInspection.job.state) : selectedInspection.job.state !== "unknown" || !activeExecutionHold(selectedInspection)) return;
    const requestSequence = inspectionRequestSequence;
    const observedInspection = selectedInspection;
    const acknowledgementRequired = selectedInspection.job.state === "unknown" || intent.action === "release_hold";
    const body = {
      ...intent,
      ...(acknowledgementRequired ? { acknowledgeDuplicateEffects: byId("recovery-ack").checked } : {})
    };
    if (outputSource) stopOutput();
    byId("recovery-confirm").disabled = true;
    byId("recovery-confirm").textContent = "Submitting recovery…";
    try {
      const response = await fetch("job-recovery", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify(body)
      });
      const result = await response.json();
      if (requestSequence !== inspectionRequestSequence) return;
      byId("recovery-dialog").close();
      byId("recovery-result").hidden = false;
      byId("recovery-result").dataset.tone = result.ok ? "success" : "danger";
      byId("recovery-result").textContent = result.ok
        ? intent.action === "retry"
          ? result.recovery.changed
            ? "Manual Retry was accepted. Refreshed Attempt and recovery evidence is shown below."
            : "This same Manual Retry was already accepted. Refreshed evidence is shown below."
          : result.recovery.changed
            ? "The Execution hold was released. The unknown outcome is unchanged."
            : "The Execution hold was already released. The unknown outcome is unchanged."
        : result.diagnostic.message + " " + result.diagnostic.nextAction;
      recoveryEvidence = result;
      byId("recovery-evidence").textContent = JSON.stringify(recoveryEvidence, null, 2);
      if (result.ok || result.diagnostic?.code === "RECOVERY_IDEMPOTENCY_CONFLICT") {
        pendingRecoveryIntent = undefined;
      }
      if (result.inspection && selectedInspection === observedInspection) renderInspection({ observedAt: result.observedAt, inspection: result.inspection });
      else if (selectedInspection) renderRecoveryChoices(selectedInspection);
      byId("recovery-result").focus();
    } catch {
      if (requestSequence !== inspectionRequestSequence) return;
      byId("recovery-dialog").close();
      byId("recovery-result").hidden = false;
      byId("recovery-result").dataset.tone = "danger";
      byId("recovery-result").textContent = "The recovery response was lost. No rollback is assumed. Retry this same recovery request to preserve its Recovery identity.";
      recoveryEvidence = { state: "transport_lost", ...intent };
      byId("recovery-evidence").textContent = JSON.stringify(recoveryEvidence, null, 2);
      renderRecoveryChoices(selectedInspection);
      byId("recovery-result").focus();
    } finally {
      if (requestSequence === inspectionRequestSequence) {
        const required = selectedInspection?.job.state === "unknown" || intent.action === "release_hold";
        byId("recovery-confirm").disabled = required && !byId("recovery-ack").checked;
        byId("recovery-confirm").textContent = intent.action === "retry" ? "Request Manual Retry" : "Release Execution hold";
      }
    }
  }
  let listCursor;
  let appliedJobFilters;
  let listRequestSequence = 0;
  async function loadJobs(cursor) {
    const requestSequence = ++listRequestSequence;
    inspectionRequestSequence += 1;
    clearJobSelection();
    const view = jobsView;
    view.setAttribute("aria-busy", "true");
    byId("jobs-loading").hidden = false;
    byId("jobs-error").hidden = true;
    byId("jobs-empty").hidden = true;
    byId("jobs-list").replaceChildren();
    byId("jobs-next").disabled = true;
    byId("jobs-page-status").textContent = "Loading a bounded Job page";
    byId("job-detail").hidden = true;
    if (!cursor || !appliedJobFilters) {
      appliedJobFilters = new URLSearchParams({ limit: "25" });
      const states = [...document.querySelectorAll('input[name="state"]:checked')].map((input) => input.value);
      if (states.length) appliedJobFilters.set("state", states.join(","));
      const label = byId("label-filter").value;
      const concurrencyKey = byId("concurrency-filter").value;
      if (label !== "") appliedJobFilters.set("label", label);
      if (concurrencyKey !== "") appliedJobFilters.set("concurrencyKey", concurrencyKey);
    }
    const parameters = new URLSearchParams(appliedJobFilters);
    if (cursor) parameters.set("cursor", cursor);
    try {
      const body = await fetchJson("jobs-data?" + parameters.toString());
      if (requestSequence !== listRequestSequence) return;
      listCursor = body.page.nextCursor;
      byId("jobs-list").replaceChildren(...body.page.jobs.map((job) => makeJobRow(job, true)));
      byId("jobs-empty").hidden = body.page.jobs.length !== 0;
      byId("jobs-next").disabled = !body.page.hasMore;
      byId("jobs-page-evidence").textContent = JSON.stringify(body, null, 2);
      setTime("jobs-observed-at", body.observedAt);
      byId("jobs-page-status").textContent = body.page.jobs.length + " Jobs on this bounded page";
    } catch (error) {
      if (requestSequence !== listRequestSequence) return;
      byId("jobs-error").hidden = false;
      byId("jobs-error").textContent = (error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Jobs are unavailable. Reload this page.");
      byId("jobs-page-status").textContent = "No current Job page";
      byId("jobs-page-evidence").textContent = JSON.stringify(error, null, 2);
    } finally {
      if (requestSequence === listRequestSequence) {
        byId("jobs-loading").hidden = true;
        view.removeAttribute("aria-busy");
      }
    }
  }

  let scheduleListCursor;
  let appliedScheduleFilters;
  let scheduleListRequestSequence = 0;
  let scheduleInspectionRequestSequence = 0;
  function renderScheduleDetail(body) {
    const schedule = body.inspection;
    selectedScheduleInspection = schedule;
    selectedScheduleDefinition = body.definition;
    byId("schedule-detail-title").textContent = schedule.label === undefined ? "(unnamed)" : schedule.label;
    byId("schedule-detail-summary").textContent = schedule.status + " · " + scheduleTiming(schedule) + " · " + schedule.timeZone;
    byId("schedule-detail-action").textContent = scheduleAction(schedule);
    setTime("schedule-detail-observed-at", body.observedAt);
    const overview = byId("schedule-overview");
    overview.replaceChildren(
      copyable("Schedule identity", schedule.scheduleId),
      copyable("Selected immutable revision", schedule.revision),
      copyable("Current revision", schedule.currentRevision),
      copyable("Status", schedule.status),
      copyable("Definition identity", schedule.definitionId),
      copyable("Timing", scheduleTiming(schedule)),
      copyable("Time zone", schedule.timeZone),
      copyable("Late policy", schedule.latePolicy),
      copyable("Created", schedule.createdAt)
    );
    byId("schedule-trigger-input").textContent = JSON.stringify(schedule.triggerInput, null, 2);
    byId("schedule-definition-command").textContent = body.definition
      ? JSON.stringify(body.definition.command, null, 2)
      : "Related Definition evidence is unavailable. Trigger input remains opaque exact JSON. " + (body.definitionDiagnostic?.nextAction || "Reload selected evidence.");
    byId("schedule-definition-revision").textContent = body.definition
      ? "Definition revision " + body.definition.revision + " was loaded for this selected Schedule view." +
        (supportedScheduleCommandDefinition(schedule, body.definition) && scheduleCommandInput(JSON.stringify(schedule.triggerInput))
          ? " This is the shared managed launcher, not the target command. Choose Edit schedule to edit this Schedule's command input." : "")
      : "No related Definition revision is claimed.";
    byId("schedule-occurrence-empty").hidden = schedule.completion !== null;
    byId("schedule-occurrence-evidence").textContent = JSON.stringify(schedule.completion, null, 2);
    byId("schedule-detail-evidence").textContent = JSON.stringify(body, null, 2);
    byId("schedule-edit-current").hidden =
      schedule.status === "completed" || schedule.status === "archived";
    renderScheduleLifecycle(schedule);
  }
  function renderScheduleLifecycle(schedule) {
    const status = schedule.status;
    byId("schedule-lifecycle").hidden = false;
    byId("schedule-enable").hidden = status !== "disabled";
    byId("schedule-disable").hidden = status !== "enabled";
    byId("schedule-archive").hidden = status !== "enabled" && status !== "disabled";
    byId("schedule-restore").hidden = status !== "archived";
    byId("schedule-lifecycle-summary").textContent = status === "enabled"
      ? "Future Occurrences are enabled. Disable or archive to stop only future Occurrences; accepted Jobs and Execution holds remain unchanged."
      : status === "disabled"
        ? "No future Occurrence can be accepted. Enable checks the current Definition status and every known Trigger-input blocker before effects."
        : status === "archived"
          ? "This Schedule is outside normal discovery. Restore preserves its identity and history and always returns it disabled."
          : "This one-time Schedule is completed. Its Occurrence and any accepted Job remain available for inspection; no lifecycle action is valid.";
  }
  function scheduleLifecycleCopy(action) {
    if (action === "enable") return {
      title: "Allow future Occurrences?",
      summary: "OMQueue will check that the current Definition is enabled and the stored Trigger input remains compatible before allowing future Occurrences.",
      warning: "This does not create a Job immediately or change an existing Job. A later accepted Job may produce external effects.",
      confirm: "Enable future Occurrences"
    };
    if (action === "disable") return {
      title: "Stop future Occurrences?",
      summary: "OMQueue will prevent this Schedule from accepting future Occurrences.",
      warning: "Accepted Jobs and Execution holds continue unchanged. Use separate Job Cancellation for an accepted Job; Cancellation does not roll back completed or external effects.",
      confirm: "Disable future Occurrences"
    };
    if (action === "archive") return {
      title: "Archive this Schedule?",
      summary: "OMQueue will stop future Occurrences and remove this identity from normal discovery while preserving revisions, Occurrences, Jobs, and direct inspection.",
      warning: "Accepted Jobs and Execution holds continue unchanged. Use separate Job Cancellation when intended; archiving never rolls back Schedule-produced effects.",
      confirm: "Archive Schedule"
    };
    return {
      title: "Restore this Schedule?",
      summary: "OMQueue will return this identity to normal discovery as disabled while preserving revisions, Occurrences, and Jobs.",
      warning: "Restore never enables future Occurrences. Review current Definition compatibility, then enable separately when ready.",
      confirm: "Restore as disabled"
    };
  }
  function openScheduleLifecycle(action) {
    if (!selectedScheduleInspection) return;
    const scheduleId = selectedScheduleInspection.scheduleId;
    const status = selectedScheduleInspection.status;
    const valid = (action === "enable" && status === "disabled") ||
      (action === "disable" && status === "enabled") ||
      (action === "archive" && (status === "enabled" || status === "disabled")) ||
      (action === "restore" && status === "archived");
    if (!valid) return;
    if (!pendingScheduleLifecycle || pendingScheduleLifecycle.scheduleId !== scheduleId || pendingScheduleLifecycle.action !== action) {
      pendingScheduleLifecycle = { interactionId: crypto.randomUUID(), scheduleId, action };
    }
    const copy = scheduleLifecycleCopy(action);
    byId("schedule-lifecycle-dialog-title").textContent = copy.title;
    byId("schedule-lifecycle-dialog-summary").textContent = copy.summary;
    byId("schedule-lifecycle-warning").textContent = copy.warning;
    byId("schedule-lifecycle-identity").textContent = scheduleId;
    byId("schedule-lifecycle-confirm").textContent = copy.confirm;
    byId("schedule-lifecycle-confirm").className = action === "archive" ? "button button--danger" : "button";
    byId("schedule-lifecycle-dialog").showModal();
  }
  function clearScheduleLifecycleOutcome(message) {
    const notice = byId("schedule-lifecycle-result");
    notice.hidden = true;
    notice.textContent = "";
    byId("schedule-lifecycle-findings").replaceChildren();
    byId("schedule-lifecycle-evidence").textContent = message;
  }
  function renderScheduleLifecycleResult(result) {
    if (!result.schedule) {
      clearScheduleDetailEvidence("No authoritative selected Schedule evidence is available.");
      const diagnostic = result.refreshDiagnostic || result.diagnostic;
      byId("schedule-detail-title").textContent = "Selected Schedule evidence is unavailable";
      byId("schedule-detail-summary").textContent = diagnostic.message;
      byId("schedule-detail-action").textContent = diagnostic.nextAction;
    }
    const findings = result.diagnostic?.validation?.findings || [];
    byId("schedule-lifecycle-findings").replaceChildren(...findings.map(findingRow));
    byId("schedule-lifecycle-evidence").textContent = JSON.stringify(result, null, 2);
    const notice = byId("schedule-lifecycle-result");
    notice.hidden = false;
    notice.dataset.tone = result.ok ? (result.refreshDiagnostic ? "warning" : "success") : result.diagnostic?.code === "QUEUE_DAEMON_UNAVAILABLE" ? "warning" : "danger";
    if (result.ok) {
      notice.textContent = result.refreshDiagnostic
        ? "The Schedule lifecycle result was accepted, but authoritative refreshed evidence is unavailable. " + result.refreshDiagnostic.nextAction
        : result.statusChangedAfterLifecycle
          ? "This interaction returned " + result.lifecycle.status + ", but current refreshed status is " + result.statusChangedAfterLifecycle.refreshedStatus + ". Use the refreshed controls below."
          : result.lifecycle.changed
            ? "Schedule status is now " + result.lifecycle.status + ". Future Occurrence controls and exact Queue evidence are refreshed below."
            : "Schedule was already " + result.lifecycle.status + ". No duplicate lifecycle event was created; authoritative evidence is refreshed below.";
    } else {
      notice.textContent = result.diagnostic.code + ": " + result.diagnostic.message + " " + result.diagnostic.nextAction;
    }
    if (result.schedule) renderScheduleDetail(result.schedule);
    if (result.ok || (result.diagnostic?.code !== "QUEUE_DAEMON_UNAVAILABLE" && result.diagnostic?.code !== "WEB_SCHEDULE_LIFECYCLE_RESPONSE_LOST")) pendingScheduleLifecycle = undefined;
    notice.focus();
  }
  async function submitScheduleLifecycle() {
    if (!pendingScheduleLifecycle) return;
    const intent = pendingScheduleLifecycle;
    const confirm = byId("schedule-lifecycle-confirm");
    confirm.disabled = true;
    confirm.textContent = "Updating status…";
    try {
      const response = await fetch("schedule-lifecycle", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify(intent)
      });
      const result = await response.json();
      byId("schedule-lifecycle-dialog").close();
      renderScheduleLifecycleResult(result);
      if (result.ok) void loadSchedules(undefined, true);
    } catch {
      byId("schedule-lifecycle-dialog").close();
      renderScheduleLifecycleResult({
        ok: false,
        interactionId: intent.interactionId,
        diagnostic: {
          code: "WEB_SCHEDULE_LIFECYCLE_RESPONSE_LOST",
          message: "The Schedule lifecycle response was lost; no rollback is assumed.",
          evidence: { action: intent.action, scheduleId: intent.scheduleId },
          nextAction: "Retry this same lifecycle request to preserve its interaction identity."
        }
      });
    } finally {
      confirm.disabled = false;
      confirm.textContent = scheduleLifecycleCopy(intent.action).confirm;
    }
  }
  function clearScheduleDetailEvidence(message) {
    selectedScheduleInspection = undefined;
    selectedScheduleDefinition = undefined;
    byId("schedule-edit-current").hidden = true;
    byId("schedule-lifecycle").hidden = true;
    for (const id of ["schedule-enable", "schedule-disable", "schedule-archive", "schedule-restore"]) byId(id).hidden = true;
    setTime("schedule-detail-observed-at", "");
    byId("schedule-overview").replaceChildren();
    byId("schedule-trigger-input").textContent = message;
    byId("schedule-definition-revision").textContent = "";
    byId("schedule-definition-command").textContent = message;
    byId("schedule-occurrence-empty").hidden = true;
    byId("schedule-occurrence-evidence").textContent = message;
    byId("schedule-detail-evidence").textContent = message;
    clearScheduleLifecycleOutcome(message);
  }
  async function loadSchedule(scheduleId, button, focusDetail = true) {
    const requestSequence = ++scheduleInspectionRequestSequence;
    const detail = byId("schedule-detail");
    detail.hidden = false;
    detail.setAttribute("aria-busy", "true");
    byId("schedule-detail-title").textContent = "Loading selected Schedule…";
    byId("schedule-detail-summary").textContent = "Waiting for immutable Schedule and Definition evidence.";
    byId("schedule-detail-action").textContent = "Wait for this selected inspection to complete.";
    clearScheduleDetailEvidence("Loading current selected evidence.");
    byId("schedule-detail-error").hidden = true;
    document.querySelectorAll(".schedule-row[aria-current]").forEach((row) => row.removeAttribute("aria-current"));
    if (button) button.setAttribute("aria-current", "true");
    try {
      const body = await fetchJson("schedule-data?scheduleId=" + encodeURIComponent(scheduleId));
      if (requestSequence !== scheduleInspectionRequestSequence) return;
      renderScheduleDetail(body);
      detail.removeAttribute("aria-busy");
      if (focusDetail) detail.focus();
    } catch (error) {
      if (requestSequence !== scheduleInspectionRequestSequence) return;
      byId("schedule-detail-title").textContent = "Selected Schedule is unavailable";
      byId("schedule-detail-summary").textContent = error.diagnostic ? error.diagnostic.message : "The Schedule could not be loaded.";
      byId("schedule-detail-action").textContent = error.diagnostic ? error.diagnostic.nextAction : "Reload Schedules.";
      byId("schedule-detail-error").hidden = false;
      byId("schedule-detail-error").textContent = byId("schedule-detail-summary").textContent;
      clearScheduleDetailEvidence("No current selected Schedule evidence is available.");
      byId("schedule-detail-evidence").textContent = JSON.stringify(error, null, 2);
      detail.removeAttribute("aria-busy");
    }
  }
  async function loadSchedules(cursor, preserveSelectedDetail = false) {
    const requestSequence = ++scheduleListRequestSequence;
    if (!preserveSelectedDetail) scheduleInspectionRequestSequence += 1;
    schedulesView.setAttribute("aria-busy", "true");
    byId("schedules-loading").hidden = false;
    byId("schedules-error").hidden = true;
    byId("schedules-empty").hidden = true;
    byId("schedules-list").replaceChildren();
    byId("schedules-next").disabled = true;
    byId("schedules-page-status").textContent = "Loading a bounded Schedule page";
    byId("schedules-page-evidence").textContent = "Loading current bounded Schedule evidence.";
    setTime("schedules-observed-at", "");
    if (!preserveSelectedDetail) byId("schedule-detail").hidden = true;
    if ((!cursor && !preserveSelectedDetail) || !appliedScheduleFilters) {
      appliedScheduleFilters = new URLSearchParams({ limit: "25" });
      const statuses = [...document.querySelectorAll('input[name="schedule-status"]:checked')].map((input) => input.value);
      const label = byId("schedule-label-filter").value;
      if (statuses.length) appliedScheduleFilters.set("status", statuses.join(","));
      if (label !== "") appliedScheduleFilters.set("label", label);
    }
    const parameters = new URLSearchParams(appliedScheduleFilters);
    if (cursor) parameters.set("cursor", cursor);
    try {
      const body = await fetchJson("schedules-data?" + parameters.toString());
      if (requestSequence !== scheduleListRequestSequence) return;
      scheduleListCursor = body.page.nextCursor;
      byId("schedules-list").replaceChildren(...body.page.schedules.map((schedule) => makeScheduleRow(schedule, true)));
      byId("schedules-empty").hidden = body.page.schedules.length !== 0;
      byId("schedules-next").disabled = !body.page.hasMore;
      byId("schedules-page-status").textContent = body.page.schedules.length + " Schedules on this bounded page";
      byId("schedules-page-evidence").textContent = JSON.stringify(body, null, 2);
      setTime("schedules-observed-at", body.observedAt);
    } catch (error) {
      if (requestSequence !== scheduleListRequestSequence) return;
      byId("schedules-error").hidden = false;
      byId("schedules-error").textContent = error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Schedules are unavailable.";
      byId("schedules-page-status").textContent = "No current Schedule page";
      byId("schedules-page-evidence").textContent = JSON.stringify(error, null, 2);
      setTime("schedules-observed-at", "");
    } finally {
      if (requestSequence === scheduleListRequestSequence) {
        byId("schedules-loading").hidden = true;
        schedulesView.removeAttribute("aria-busy");
      }
    }
  }

  let pendingScheduleApply;
  let pendingScheduleLifecycle;
  let selectedScheduleInspection;
  let selectedScheduleDefinition;
  let scheduleEditorLabel;
  let scheduleCommandDefinitionId;
  let scheduleCommandGuided = false;
  function supportedScheduleCommandDefinition(schedule, definition) {
    return schedule && definition?.definitionId === schedule.definitionId &&
      Array.isArray(definition.command?.arguments) && definition.command.arguments.length === 2 &&
      definition.command.arguments[1] === "omqueue:managed-quick-run:v1";
  }
  // Presentation recognition only: the v1 launcher's closed input shape, never arbitrary wrapper decoding.
  function scheduleCommandInput(document) {
    try {
      const input = JSON.parse(document);
      if (!input || typeof input !== "object" || Array.isArray(input) ||
        Object.keys(input).some((key) => !["executable", "argv", "cwd", "stdin"].includes(key)) ||
        typeof input.executable !== "string" || !input.executable || input.executable.includes("\\0") ||
        !Array.isArray(input.argv) || input.argv.some((arg) => typeof arg !== "string" || arg.includes("\\0")) ||
        typeof input.cwd !== "string" || !input.cwd.startsWith("/") || input.cwd.includes("\\0") ||
        (Object.hasOwn(input, "stdin") && typeof input.stdin !== "string")) return;
      return input;
    } catch {}
  }
  function addScheduleCommandArgument(value = "") {
    const row = document.createElement("div");
    row.className = "argv-row";
    const input = document.createElement("textarea");
    input.value = value;
    input.rows = 2;
    input.spellcheck = false;
    input.setAttribute("aria-label", "Literal argument");
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "button button--quiet";
    remove.textContent = "Remove argument";
    remove.addEventListener("click", () => { row.remove(); syncScheduleCommand(); });
    row.append(input, remove);
    byId("schedule-command-argv").append(row);
  }
  function syncScheduleCommand() {
    if (!scheduleCommandGuided) return;
    const hasStdin = byId("schedule-command-stdin-present").checked;
    byId("schedule-command-stdin").disabled = !hasStdin;
    byId("schedule-editor-input").value = JSON.stringify({
      executable: byId("schedule-command-executable").value,
      argv: [...byId("schedule-command-argv").children].map((row) => row.children[0].value),
      cwd: byId("schedule-command-cwd").value,
      ...(hasStdin ? { stdin: byId("schedule-command-stdin").value } : {})
    }, null, 2);
  }
  function setScheduleInputMode(guided) {
    if (!guided) syncScheduleCommand();
    scheduleCommandGuided = false;
    const raw = byId("schedule-editor-input");
    raw.readOnly = false;
    byId("schedule-command-fields").hidden = true;
    byId("schedule-command-raw").hidden = true;
    const supportedDefinition = scheduleCommandDefinitionId && scheduleCommandDefinitionId === byId("schedule-editor-definition").value;
    byId("schedule-command-guided").hidden = !supportedDefinition;
    const note = byId("schedule-command-mode");
    note.textContent = "Exact JSON mode. No supported managed Quick Run command is identified for this Definition and input; opaque fields are preserved in Advanced.";
    if (!guided) {
      byId("schedule-editor-advanced").open = true;
      note.textContent = "Exact JSON mode. Your command draft is preserved in Advanced; only that JSON is submitted. Use command fields explicitly to return when supported.";
      return;
    }
    if (!supportedDefinition) return;
    const input = scheduleCommandInput(raw.value);
    if (!input) return;
    // Text inputs strip CR/LF and textareas normalize CR. Never round-trip those originals through controls.
    if (/[\\r\\n]/u.test(input.executable + input.cwd) || input.argv.some((arg) => arg.includes("\\r")) || input.stdin?.includes("\\r")) {
      note.textContent = "Exact JSON mode preserves line endings that browser command fields would normalize. Edit escaped values in Advanced; timing/name-only saves leave them unchanged.";
      return;
    }
    byId("schedule-command-executable").value = input.executable;
    byId("schedule-command-cwd").value = input.cwd;
    byId("schedule-command-argv").replaceChildren();
    input.argv.forEach(addScheduleCommandArgument);
    byId("schedule-command-stdin-present").checked = Object.hasOwn(input, "stdin");
    byId("schedule-command-stdin").value = input.stdin ?? "";
    byId("schedule-command-stdin").disabled = !Object.hasOwn(input, "stdin");
    scheduleCommandGuided = true;
    raw.readOnly = true;
    byId("schedule-command-fields").hidden = false;
    byId("schedule-command-raw").hidden = false;
    byId("schedule-command-guided").hidden = true;
    note.textContent = "Command fields edit only this Schedule's input, not its shared managed Definition. Exact JSON below is a read-only view of the same draft.";
  }
  function changeScheduleCommandDefinition() {
    setScheduleInputMode(false);
    byId("schedule-command-mode").textContent = "Definition selection changed. Your exact JSON draft is preserved; review it against the selected Definition before saving. Guided editing requires supported selected Definition evidence.";
  }
  function scheduleEditorValues() {
    const mode = byId("schedule-editor-mode").value;
    const displayedLabel = byId("schedule-editor-label").value;
    const label = scheduleEditorLabel && displayedLabel === scheduleEditorLabel.displayed
      ? scheduleEditorLabel.original : displayedLabel;
    const schedule = {
      ...(byId("schedule-editor-id").value === "" ? {} : { scheduleId: byId("schedule-editor-id").value }),
      ...(byId("schedule-editor-base").value === "" ? {} : { baseRevision: Number(byId("schedule-editor-base").value) }),
      ...(label === undefined || label === "" ? {} : { label }),
      definitionId: byId("schedule-editor-definition").value,
      inputDocument: byId("schedule-editor-input").value,
      timeZone: byId("schedule-editor-zone").value,
      latePolicy: byId("schedule-editor-late-policy").value,
      timing: mode === "at"
        ? { mode, at: byId("schedule-editor-at").value }
        : mode === "relative"
          ? { mode, delay: byId("schedule-editor-delay").value, unit: byId("schedule-editor-delay-unit").value }
          : { mode, cron: byId("schedule-editor-cron").value }
    };
    return { enable: byId("schedule-editor-enable").checked, schedule };
  }
  function clearScheduleEditorErrors() {
    byId("schedule-command-error").hidden = true;
    for (const id of ["schedule-editor-id", "schedule-editor-base", "schedule-editor-label", "schedule-editor-definition", "schedule-editor-input", "schedule-editor-zone", "schedule-editor-at", "schedule-editor-delay", "schedule-editor-cron"]) {
      byId(id).removeAttribute("aria-invalid");
      byId(id).removeAttribute("aria-errormessage");
    }
    document.querySelectorAll("[data-schedule-editor-error]").forEach((element) => { element.hidden = true; element.textContent = ""; });
  }
  function scheduleEditorErrorField(path) {
    if (path.includes("label")) return "label";
    if (path.includes("definitionId")) return "definition";
    if (path.includes("triggerInput") || path.includes("inputDocument")) return "input";
    if (path.includes("timeZone")) return "zone";
    if (path.includes("baseRevision")) return "base";
    if (path.includes("scheduleId")) return "id";
    if (path.includes("cron")) return "cron";
    if (path.includes("delay")) return "delay";
    if (path.includes("at")) return "at";
    return "input";
  }
  function showScheduleEditorDiagnostic(body) {
    clearScheduleEditorErrors();
    const diagnostic = body.diagnostic || body.enableDiagnostic;
    if (!diagnostic) return;
    const findings = diagnostic.validation?.findings || [];
    const paths = findings.length
      ? findings.map((finding) => String(finding.evidence?.path || "/triggerInput"))
      : [diagnostic.code === "SCHEDULE_UPDATE_REJECTED" || diagnostic.evidence?.baseRevision !== undefined
          ? "/schedule/baseRevision"
          : String(diagnostic.evidence?.path || "/")];
    for (const path of paths) {
      const field = scheduleEditorErrorField(path);
      byId("schedule-editor-" + field).setAttribute("aria-invalid", "true");
      byId("schedule-editor-" + field).setAttribute("aria-errormessage", "schedule-editor-" + field + "-error");
      const error = byId("schedule-editor-" + field + "-error");
      error.hidden = false;
      error.textContent = path + ": " + diagnostic.message + " " + diagnostic.nextAction;
    }
    byId("schedule-editor-findings").replaceChildren(...findings.map(findingRow));
  }
  function updateScheduleTimingFields() {
    const mode = byId("schedule-editor-mode").value;
    byId("schedule-editor-at-fields").hidden = mode !== "at";
    byId("schedule-editor-relative-fields").hidden = mode !== "relative";
    byId("schedule-editor-cron-fields").hidden = mode !== "cron";
  }
  let scheduleDefinitionCursor;
  let scheduleDefinitionRequestSequence = 0;
  async function loadScheduleEditorDefinitions(preferredDefinitionId, cursor) {
    const requestSequence = ++scheduleDefinitionRequestSequence;
    const select = byId("schedule-editor-definition");
    const current = preferredDefinitionId || select.value;
    const preserveCurrentSelection = () => {
      if (current && ![...select.children].some((option) => option.value === current)) {
        const option = document.createElement("option");
        option.value = current;
        option.textContent = "Current Definition · " + current;
        select.append(option);
      }
      if (current) select.value = current;
    };
    select.disabled = true;
    if (!cursor) {
      select.replaceChildren();
      preserveCurrentSelection();
      byId("schedule-editor-definition-empty").hidden = false;
      byId("schedule-editor-definition-empty").textContent = "Loading enabled Definitions.";
      byId("schedule-editor-definitions-next").hidden = true;
    }
    try {
      const parameters = new URLSearchParams({ limit: "100" });
      if (cursor) parameters.set("cursor", cursor);
      const body = await fetchJson("run-definitions-data?" + parameters.toString());
      if (requestSequence !== scheduleDefinitionRequestSequence) return;
      if (!cursor) select.replaceChildren();
      for (const definition of body.page.definitions) {
        const option = document.createElement("option");
        option.value = definition.definitionId;
        option.textContent = definition.commandExecutable + " · revision " + definition.currentRevision + " · " + definition.definitionId;
        select.append(option);
      }
      preserveCurrentSelection();
      select.disabled = select.children.length === 0;
      scheduleDefinitionCursor = body.page.nextCursor;
      byId("schedule-editor-definitions-next").hidden = !body.page.hasMore;
      byId("schedule-editor-definition-empty").hidden = select.children.length !== 0;
    } catch (error) {
      if (requestSequence !== scheduleDefinitionRequestSequence) return;
      preserveCurrentSelection();
      select.disabled = true;
      scheduleDefinitionCursor = undefined;
      byId("schedule-editor-definitions-next").hidden = true;
      byId("schedule-editor-definition-empty").hidden = false;
      byId("schedule-editor-definition-empty").textContent = "Enabled Definitions are unavailable. " + (error.diagnostic ? error.diagnostic.nextAction : "Retry this page.");
    }
  }
  function openScheduleEditor(schedule, definition) {
    const editor = byId("schedule-editor");
    editor.hidden = false;
    byId("schedule-editor-heading").textContent = schedule ? "Edit schedule" : "Create a Schedule";
    byId("schedule-editor-submit").textContent = schedule ? "Save changes" : "Create Schedule";
    byId("schedule-editor-enable-choice").hidden = Boolean(schedule);
    byId("schedule-editor-advanced").open = !schedule;
    byId("schedule-editor-id").value = schedule?.scheduleId || "";
    byId("schedule-editor-base").value = schedule ? String(schedule.currentRevision) : "";
    byId("schedule-editor-label").value = schedule?.label || "";
    scheduleEditorLabel = { original: schedule?.label, displayed: byId("schedule-editor-label").value };
    byId("schedule-editor-label-note").hidden = !schedule?.label || schedule.label === scheduleEditorLabel.displayed;
    byId("schedule-editor-definition").value = schedule?.definitionId || "";
    byId("schedule-editor-input").value = schedule ? JSON.stringify(schedule.triggerInput, null, 2) : "{}";
    byId("schedule-editor-zone").value = schedule?.timeZone || "UTC";
    byId("schedule-editor-late-policy").value = schedule?.latePolicy || "skip";
    byId("schedule-editor-mode").value = schedule?.cron ? "cron" : "at";
    byId("schedule-editor-at").value = schedule?.at || "";
    byId("schedule-editor-delay").value = "";
    byId("schedule-editor-cron").value = schedule?.cron || "0 9 * * 1-5";
    byId("schedule-editor-enable").checked = false;
    pendingScheduleApply = undefined;
    clearScheduleEditorErrors();
    byId("schedule-editor-findings").replaceChildren();
    byId("schedule-editor-result").hidden = true;
    byId("schedule-editor-evidence").textContent = "No Schedule apply submitted yet.";
    updateScheduleTimingFields();
    void loadScheduleEditorDefinitions(schedule?.definitionId);
    scheduleCommandGuided = false;
    scheduleCommandDefinitionId = supportedScheduleCommandDefinition(schedule, definition) ? schedule.definitionId : undefined;
    setScheduleInputMode(true);
    editor.scrollIntoView({ behavior: "smooth", block: "start" });
    byId("schedule-editor-heading").focus?.();
  }
  async function applyScheduleFromEditor() {
    clearScheduleEditorErrors();
    const values = scheduleEditorValues();
    if (scheduleCommandGuided && (!pendingScheduleApply || pendingScheduleApply.settled) && !scheduleCommandInput(values.schedule.inputDocument)) {
      const error = byId("schedule-command-error");
      error.hidden = false;
      error.textContent = "Correct the command before saving: a non-empty executable, literal arguments without null bytes, and an absolute working directory are required. Your draft is preserved; no save was submitted.";
      error.focus();
      return;
    }
    const fingerprint = JSON.stringify(values);
    if (!pendingScheduleApply || (pendingScheduleApply.settled && pendingScheduleApply.fingerprint !== fingerprint)) {
      pendingScheduleApply = { intent: { interactionId: crypto.randomUUID(), ...values }, fingerprint, settled: false };
    }
    const submission = pendingScheduleApply;
    const intent = submission.intent;
    const submit = byId("schedule-editor-submit");
    submit.disabled = true;
    submit.textContent = "Applying…";
    try {
      const response = await fetch("schedule-apply", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Accept": "application/json" },
        body: JSON.stringify(intent)
      });
      const body = await response.json();
      if (pendingScheduleApply !== submission) return;
      byId("schedule-editor-evidence").textContent = JSON.stringify(body, null, 2);
      submission.settled = body.ok === true || [
        "WEB_SCHEDULE_APPLY_INTENT_INVALID", "TRIGGER_INPUT_MALFORMED",
        "SCHEDULE_APPLY_INVALID", "SCHEDULE_UPDATE_REJECTED", "SCHEDULE_COMPLETED",
        "SCHEDULE_DEFINITION_NOT_FOUND", "SCHEDULE_DEFINITION_NOT_ENABLED",
        "SCHEDULE_TRIGGER_INPUT_INVALID", "SCHEDULE_TRIGGER_INPUT_TOO_LARGE",
        "SCHEDULE_STATE_MUTATION_FAILED", "QUEUE_RECOVERING", "PROTOCOL_FRAME_TOO_LARGE"
      ].includes(body.diagnostic?.code);
      if (response.ok && body.ok === true) {
        // Advance bookkeeping without replacing draft text or the frozen replay.
        const { scheduleId: previousId, baseRevision: previousBase, ...fields } = intent.schedule;
        const timing = body.relativeConversion ? { mode: "at", at: body.relativeConversion.convertedAt } : fields.timing;
        const schedule = { scheduleId: body.apply.scheduleId, baseRevision: body.apply.revision, ...fields, timing };
        // Later name-only edits retain the saved instant, not a fresh relative delay.
        if (body.relativeConversion && JSON.stringify(scheduleEditorValues().schedule.timing) === JSON.stringify(fields.timing)) {
          byId("schedule-editor-mode").value = "at";
          byId("schedule-editor-at").value = timing.at;
          updateScheduleTimingFields();
        }
        byId("schedule-editor-id").value = schedule.scheduleId;
        byId("schedule-editor-base").value = String(schedule.baseRevision);
        byId("schedule-editor-enable").checked = false;
        byId("schedule-editor-enable-choice").hidden = true;
        byId("schedule-editor-heading").textContent = "Edit schedule";
        submission.fingerprint = JSON.stringify({ enable: false, schedule });
      }
      if (!response.ok || body.ok !== true) {
        showScheduleEditorDiagnostic(body);
        byId("schedule-editor-result").dataset.tone = "danger";
        byId("schedule-editor-result").textContent = body.diagnostic?.code === "SCHEDULE_UPDATE_REJECTED"
          ? "This schedule changed after you opened it. Reload its current details before editing again; your unsaved input is preserved."
          : body.diagnostic ? body.diagnostic.message + " " + body.diagnostic.nextAction : "Schedule apply was rejected; your input is preserved.";
      } else if (body.outcome === "partial_success") {
        showScheduleEditorDiagnostic(body);
        byId("schedule-editor-result").dataset.tone = "warning";
        byId("schedule-editor-result").textContent = "Schedule was durably applied but could not be enabled. It remains " + body.durableSchedule.status + " as " + body.durableSchedule.scheduleId + " at revision " + body.durableSchedule.revision + ". " + body.enableDiagnostic.nextAction;
        void loadSchedules();
        void loadSchedule(body.apply.scheduleId, undefined, false);
      } else {
        byId("schedule-editor-result").dataset.tone = "success";
        const conversion = body.relativeConversion ? " Relative delay rounded upward to " + body.relativeConversion.convertedAt + "." : "";
        byId("schedule-editor-result").textContent = body.outcome === "applied_and_enabled"
          ? "Schedule applied and separately enabled for future Occurrences." + conversion
          : "Schedule applied durably and is " + body.apply.status + "." + (body.apply.status === "disabled" ? " Enable future Occurrences separately when ready." : "") + conversion;
        void loadSchedules();
        void loadSchedule(body.apply.scheduleId, undefined, false);
      }
      byId("schedule-editor-result").hidden = false;
      byId("schedule-editor-result").focus();
    } catch {
      if (pendingScheduleApply !== submission) return;
      submission.settled = false;
      byId("schedule-editor-result").hidden = false;
      byId("schedule-editor-result").dataset.tone = "warning";
      byId("schedule-editor-result").textContent = "The save outcome is not confirmed. Retry unchanged to resend the original request, not later draft changes. Your draft is preserved; save those changes only after the original outcome is known.";
    } finally {
      submit.disabled = false;
      submit.textContent = pendingScheduleApply && !pendingScheduleApply.settled ? "Retry unchanged save" : byId("schedule-editor-id").value ? "Save changes" : "Create Schedule";
    }
  }

  let pendingQuickRunIntent;
  let quickRunBusy = false;
  let quickRunUnconfirmed = false;
  let quickRunAccepted = false;
  function addQuickRunArgument(value = "") {
    const row = document.createElement("div");
    row.className = "argv-row";
    const input = document.createElement("input");
    input.className = "quick-run-argument";
    input.value = value;
    input.autocomplete = "off";
    input.setAttribute("aria-label", "Literal argument " + (byId("quick-run-argv").children.length + 1));
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "button button--quiet";
    remove.textContent = "Remove";
    remove.addEventListener("click", () => {
      row.remove();
      byId("quick-run-argv-empty").hidden = byId("quick-run-argv").children.length !== 0;
    });
    row.append(input, remove);
    byId("quick-run-argv").append(row);
    byId("quick-run-argv-empty").hidden = true;
    input.focus();
  }
  function updateQuickRunTiming() {
    const mode = byId("quick-run-timing").value;
    byId("quick-run-at-field").hidden = mode !== "at";
    byId("quick-run-relative-field").hidden = mode !== "relative";
    byId("quick-run-cron-field").hidden = mode !== "cron";
    byId("quick-run-schedule-options").hidden = mode === "now";
    if (mode !== "relative") byId("quick-run-preview").hidden = true;
    byId("quick-run-submit").textContent = mode === "now" ? "Run command" : "Schedule command";
  }
  function quickRunFormIntent() {
    const label = byId("quick-run-label").value;
    const stdin = byId("quick-run-stdin").value;
    const concurrencyKey = byId("quick-run-concurrency").value;
    const mode = byId("quick-run-timing").value;
    const timing = mode === "at"
      ? { mode: "at", at: byId("quick-run-at").value }
      : mode === "relative"
        ? { mode: "relative", delay: byId("quick-run-delay").value, unit: byId("quick-run-delay-unit").value }
        : mode === "cron"
          ? { mode: "cron", cron: byId("quick-run-cron").value }
          : undefined;
    return {
      interactionId: crypto.randomUUID(),
      executable: byId("quick-run-executable").value,
      argv: [...document.querySelectorAll(".quick-run-argument")].map((input) => input.value),
      cwd: byId("quick-run-cwd").value,
      ...(stdin === "" ? {} : { stdin }),
      ...(label === "" ? {} : { label }),
      ...(concurrencyKey === "" ? {} : { concurrencyKey }),
      ...(timing === undefined ? {} : {
        timing,
        timeZone: byId("quick-run-zone").value,
        latePolicy: byId("quick-run-late-policy").value,
        enable: byId("quick-run-enable").checked
      })
    };
  }
  function clearQuickRunErrors() {
    for (const id of ["executable", "cwd", "stdin", "label", "concurrency", "at", "delay", "cron", "zone", "late-policy"]) {
      byId("quick-run-" + id).removeAttribute("aria-invalid");
    }
    for (const input of document.querySelectorAll(".quick-run-argument")) input.removeAttribute("aria-invalid");
    byId("quick-run-error").hidden = true;
  }
  function startNewQuickRun() {
    if (quickRunBusy) return;
    if (quickRunUnconfirmed && !confirm("The previous request may already have affected Queue state. A new request does not undo it and can duplicate work. Start a new request instead of retrying unchanged?")) return;
    pendingQuickRunIntent = undefined;
    quickRunUnconfirmed = false;
    quickRunAccepted = false;
    byId("quick-run-submit").hidden = false;
    byId("quick-run-destination").hidden = true;
    byId("quick-run-fields").disabled = false;
    byId("quick-run-bound").hidden = true;
    clearQuickRunErrors();
    byId("quick-run-result").hidden = true;
    byId("quick-run-new").hidden = true;
    byId("quick-run-preview").hidden = true;
    byId("quick-run-submit").textContent = byId("quick-run-timing").value === "now" ? "Run command" : "Schedule command";
    byId("quick-run-evidence").textContent = "No Quick Run interaction yet.";
    byId("quick-run-executable").focus();
  }
  async function submitQuickRunIntent() {
    if (quickRunBusy || quickRunAccepted) return;
    pendingQuickRunIntent ||= quickRunFormIntent();
    const intent = pendingQuickRunIntent;
    const submit = byId("quick-run-submit");
    quickRunBusy = true;
    byId("quick-run-fields").disabled = true;
    byId("quick-run-new").disabled = true;
    byId("quick-run-new").hidden = false;
    byId("quick-run-new").textContent = "Edit as new request";
    byId("quick-run-bound").hidden = false;
    byId("quick-run-bound").textContent = "These fields are locked to this request. Retries submit exactly these values. Use Edit as new request to change them.";
    clearQuickRunErrors();
    if (intent.timing?.mode === "relative" && !intent.previewed) {
      submit.disabled = true;
      submit.textContent = "Converting delay…";
      try {
        const response = await fetch("quick-run-preview", {
          method: "POST",
          headers: { "Accept": "application/json", "Content-Type": "application/json" },
          body: JSON.stringify(intent, (key, value) => key === "previewed" ? undefined : value)
        });
        const preview = await response.json();
        if (!response.ok || preview.ok !== true) throw preview;
        intent.previewed = true;
        byId("quick-run-preview").hidden = false;
        byId("quick-run-preview-time").textContent = preview.relativeConversion.convertedAt;
        byId("quick-run-preview-time").dateTime = preview.relativeConversion.convertedAt;
        submit.textContent = "Confirm Schedule";
        submit.focus();
        return;
      } catch (error) {
        const diagnostic = error.diagnostic || { code: "WEB_QUICK_RUN_TRANSPORT_INTERRUPTED", message: "Timing preview was interrupted.", evidence: {}, nextAction: "Retry this unchanged preview." };
        const notice = byId("quick-run-error");
        notice.hidden = false;
        notice.dataset.tone = "danger";
        notice.textContent = diagnostic.code + ": " + diagnostic.message + " " + diagnostic.nextAction + " Your command fields are locked. Use Edit as new request before previewing corrected timing.";
        byId("quick-run-new").hidden = false;
        submit.textContent = "Retry same timing preview";
        return;
      } finally {
        quickRunBusy = false;
        byId("quick-run-new").disabled = false;
        submit.disabled = false;
      }
    }
    quickRunUnconfirmed = true;
    byId("quick-run-form").setAttribute("aria-busy", "true");
    submit.disabled = true;
    submit.textContent = intent.timing ? "Applying Schedule…" : "Accepting without waiting…";
    try {
      const response = await fetch("quick-run", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify(intent, (key, value) => key === "previewed" ? undefined : value)
      });
      const body = await response.json();
      if (!response.ok || body.ok !== true) throw body;
      quickRunUnconfirmed = false;
      const result = body.result;
      const outcome = result.outcome || (result.job ? "job_accepted" : undefined);
      const notice = byId("quick-run-result");
      notice.hidden = false;
      notice.dataset.tone = outcome === "partial_success" ? "warning" : "success";
      notice.textContent = outcome === "job_accepted"
        ? "Accepted as Job " + result.job.jobId + " in initial state " + result.job.state + ". OMQueue did not wait for execution."
        : outcome === "partial_success"
          ? "Schedule " + result.schedule.scheduleId + " revision " + result.schedule.revision + " was durably applied but remains disabled. " + result.enableDiagnostic.code + ": " + result.enableDiagnostic.message + " " + result.enableDiagnostic.nextAction
          : "Scheduled durably as Schedule " + result.schedule.scheduleId + " revision " + result.schedule.revision + (outcome === "schedule_applied_and_enabled" ? " and enabled for future Occurrences." : " and left disabled as requested.");
      byId("quick-run-evidence").textContent = JSON.stringify(body, null, 2);
      quickRunAccepted = true;
      submit.hidden = true;
      const destination = byId("quick-run-destination");
      destination.hidden = false;
      destination.textContent = outcome === "job_accepted" ? "Open Job and logs" : "Open Schedule";
      destination.href = outcome === "job_accepted"
        ? "jobs?jobId=" + encodeURIComponent(result.job.jobId)
        : "schedules?scheduleId=" + encodeURIComponent(result.schedule.scheduleId);
      byId("quick-run-bound").textContent = "This request is complete. Open its saved evidence below. Start another Quick Run only for deliberate new work.";
      byId("quick-run-new").textContent = "Start another Quick Run";
      byId("quick-run-new").hidden = false;
      notice.focus();
    } catch (error) {
      const diagnostic = error.diagnostic || { code: "WEB_QUICK_RUN_TRANSPORT_INTERRUPTED", message: "Browser transport was interrupted.", evidence: {}, nextAction: "Retry this unchanged Quick Run." };
      if (diagnostic.code === "WEB_QUICK_RUN_INTENT_INVALID") quickRunUnconfirmed = false;
      const path = String(diagnostic.evidence?.path || "");
      const argumentIndex = path.match(/^\\/argv\\/(\\d+)$/)?.[1];
      const field = path.includes("executable") ? "executable" : path.includes("cwd") ? "cwd" : path.includes("stdin") ? "stdin" : path.includes("label") ? "label" : path.includes("concurrency") ? "concurrency" : path.includes("timeZone") ? "zone" : path.includes("latePolicy") ? "late-policy" : path.includes("delay") ? "delay" : path.includes("cron") ? "cron" : path.includes("at") || path.includes("timing") ? "at" : undefined;
      if (field) byId("quick-run-" + field).setAttribute("aria-invalid", "true");
      if (argumentIndex !== undefined) document.querySelectorAll(".quick-run-argument")[Number(argumentIndex)]?.setAttribute("aria-invalid", "true");
      const notice = byId("quick-run-error");
      notice.hidden = false;
      notice.dataset.tone = diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" || diagnostic.code === "QUEUE_RECOVERING" ? "warning" : "danger";
      notice.textContent = diagnostic.code + ": " + diagnostic.message + " " + diagnostic.nextAction + " Your command fields are locked. Retry unchanged to preserve this request identity, or explicitly Edit as new request; a new request does not undo earlier effects.";
      byId("quick-run-evidence").textContent = JSON.stringify(error, null, 2);
      byId("quick-run-submit").textContent = "Retry same Quick Run";
      byId("quick-run-new").hidden = false;
      notice.focus();
    } finally {
      quickRunBusy = false;
      byId("quick-run-new").disabled = false;
      byId("quick-run-form").removeAttribute("aria-busy");
      submit.disabled = false;
    }
  }

  let runDefinitionCursor;
  let runDefinitionRequestSequence = 0;
  let pendingTriggerIntent;
  function triggerFindingRow(finding) {
    const item = findingRow(finding);
    const schemaPath = finding.evidence?.schemaPath;
    if (schemaPath) {
      const code = document.createElement("code");
      code.className = "copyable";
      code.textContent = "Schema path: " + schemaPath;
      item.append(code);
    }
    return item;
  }
  function clearTriggerDiagnostic() {
    for (const id of ["trigger-input", "trigger-label"]) {
      byId(id).removeAttribute("aria-invalid");
      byId(id).removeAttribute("aria-errormessage");
    }
    byId("trigger-input-error").hidden = true;
    byId("trigger-input-error").textContent = "";
    byId("trigger-label-error").hidden = true;
    byId("trigger-label-error").textContent = "";
  }
  function renderTriggerDiagnostic(result, requestedCursor) {
    clearTriggerDiagnostic();
    if (pendingTriggerIntent && result.diagnostic?.validation) {
      pendingTriggerIntent.pages.set(requestedCursor || "first", result);
    }
    const pages = pendingTriggerIntent ? [...pendingTriggerIntent.pages.values()] : [];
    const findings = pages.flatMap((page) => page.diagnostic?.validation?.findings || []);
    const diagnostic = result.diagnostic || {
      code: "WEB_TRIGGER_RESPONSE_INVALID",
      message: "Trigger response is unavailable.",
      evidence: {},
      nextAction: "Retry the same preserved Trigger interaction."
    };
    const currentFindings = diagnostic.validation?.findings || [];
    const labelFailure = diagnostic.evidence?.path === "/label";
    const inputFailure = !labelFailure;
    if (inputFailure) {
      byId("trigger-input").setAttribute("aria-invalid", "true");
      byId("trigger-input").setAttribute("aria-errormessage", "trigger-input-error");
      byId("trigger-input-error").hidden = false;
      const paths = currentFindings.map((finding) => String(finding.evidence?.path || "/"));
      byId("trigger-input-error").textContent = paths.length
        ? "Rejected paths: " + paths.join(", ")
        : String(diagnostic.evidence?.path || "/") + ": " + diagnostic.message;
    } else {
      byId("trigger-label").setAttribute("aria-invalid", "true");
      byId("trigger-label").setAttribute("aria-errormessage", "trigger-label-error");
      byId("trigger-label-error").hidden = false;
      byId("trigger-label-error").textContent = "/label: " + diagnostic.message + " " + diagnostic.nextAction;
    }
    byId("trigger-findings").replaceChildren(...findings.map(triggerFindingRow));
    byId("trigger-evidence").textContent = JSON.stringify({ current: result, validationPages: pages }, null, 2);
    const cursor = diagnostic.validation?.nextCursor;
    byId("trigger-next").hidden = !cursor;
    byId("trigger-next").disabled = !cursor;
    if (pendingTriggerIntent) pendingTriggerIntent.cursor = cursor;
    const notice = byId("trigger-result");
    notice.hidden = false;
    notice.dataset.tone = diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" || diagnostic.code === "QUEUE_RECOVERING" ? "warning" : "danger";
    notice.textContent = diagnostic.code + ": " + diagnostic.message + " " + diagnostic.nextAction + " Your exact input is unchanged.";
    byId("trigger-submit").textContent = "Retry same Trigger";
    byId("trigger-new").hidden = false;
    notice.focus();
  }
  function renderTriggerSuccess(body) {
    clearTriggerDiagnostic();
    byId("trigger-findings").replaceChildren();
    byId("trigger-next").hidden = true;
    byId("trigger-evidence").textContent = JSON.stringify(body, null, 2);
    const notice = byId("trigger-result");
    notice.hidden = false;
    notice.dataset.tone = "success";
    notice.textContent = "Accepted asynchronously as Job " + body.job.jobId + " in initial state " + body.job.state + ". OMQueue did not wait for execution.";
    byId("trigger-submit").textContent = "Replay accepted Trigger";
    byId("trigger-new").hidden = false;
    notice.focus();
  }
  async function submitTrigger(cursor) {
    const definitionId = byId("trigger-definition").value;
    const inputDocument = byId("trigger-input").value;
    const label = byId("trigger-label").value;
    if (!pendingTriggerIntent) {
      pendingTriggerIntent = {
        interactionId: crypto.randomUUID(), definitionId, inputDocument,
        ...(label === "" ? {} : { label }), pages: new Map(), cursor: undefined
      };
    }
    const intent = pendingTriggerIntent;
    const submit = byId("trigger-submit");
    byId("trigger-form").setAttribute("aria-busy", "true");
    submit.disabled = true;
    submit.textContent = "Submitting without waiting…";
    try {
      const response = await fetch("trigger-definition", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify({
          interactionId: intent.interactionId,
          definitionId,
          inputDocument,
          ...(label === "" ? {} : { label }),
          ...(cursor ? { cursor } : {})
        })
      });
      const body = await response.json();
      if (!response.ok || body.ok !== true) throw body;
      renderTriggerSuccess(body);
    } catch (error) {
      renderTriggerDiagnostic(error, cursor);
    } finally {
      byId("trigger-form").removeAttribute("aria-busy");
      submit.disabled = false;
    }
  }
  function startNewTrigger() {
    pendingTriggerIntent = undefined;
    clearTriggerDiagnostic();
    byId("trigger-result").hidden = true;
    byId("trigger-findings").replaceChildren();
    byId("trigger-next").hidden = true;
    byId("trigger-new").hidden = true;
    byId("trigger-submit").textContent = "Trigger Job";
    byId("trigger-evidence").textContent = "No Trigger interaction yet.";
    byId("trigger-input").focus();
  }
  async function loadRunDefinitions(cursor) {
    const requestSequence = ++runDefinitionRequestSequence;
    byId("trigger-definition-loading").hidden = false;
    byId("trigger-definition-error").hidden = true;
    const parameters = new URLSearchParams({ limit: "25" });
    if (cursor) parameters.set("cursor", cursor);
    try {
      const body = await fetchJson("run-definitions-data?" + parameters.toString());
      if (requestSequence !== runDefinitionRequestSequence) return;
      runDefinitionCursor = body.page.nextCursor;
      const select = byId("trigger-definition");
      const prior = select.value;
      const options = body.page.definitions.map((definition) => {
        const option = document.createElement("option");
        option.value = definition.definitionId;
        option.textContent = definition.commandExecutable + " · revision " + definition.currentRevision + " · " + definition.definitionId;
        return option;
      });
      select.replaceChildren(...options);
      if (options.some((option) => option.value === prior)) select.value = prior;
      byId("trigger-definition-empty").hidden = options.length !== 0;
      select.disabled = options.length === 0;
      byId("trigger-submit").disabled = options.length === 0;
      byId("trigger-definitions-next").disabled = !body.page.hasMore;
      byId("trigger-definition-evidence").textContent = JSON.stringify(body, null, 2);
      setTime("run-definitions-observed-at", body.observedAt);
    } catch (error) {
      if (requestSequence !== runDefinitionRequestSequence) return;
      byId("trigger-definition").replaceChildren();
      byId("trigger-definition").disabled = true;
      byId("trigger-submit").disabled = true;
      byId("trigger-definitions-next").disabled = true;
      byId("trigger-definition-error").hidden = false;
      byId("trigger-definition-error").textContent = error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Enabled Definitions are unavailable.";
      byId("trigger-definition-evidence").textContent = JSON.stringify(error, null, 2);
    } finally {
      if (requestSequence === runDefinitionRequestSequence) byId("trigger-definition-loading").hidden = true;
    }
  }

  let definitionListCursor;
  let definitionListRequestSequence = 0;
  let definitionRequestSequence = 0;
  let selectedDefinitionId;
  let selectedDefinitionRevision;
  let readinessCursor;
  let revisionCursor;
  let referenceCursor;
  let selectedDefinitionInspection;
  let pendingDefinitionApply;
  let pendingDefinitionLifecycle;
  const definitionFieldPaths = new Map([
    ["/definitionId", { fieldId: "definition-editor-id", errorId: "definition-editor-id-error" }],
    ["/baseRevision", { fieldId: "definition-editor-base", errorId: "definition-editor-base-error" }],
    ["/command/executable", { fieldId: "definition-editor-executable", errorId: "definition-editor-executable-error" }],
    ["/command/arguments", { fieldId: "definition-editor-arguments", errorId: "definition-editor-arguments-error" }],
    ["/command/workingDirectory", { fieldId: "definition-editor-working-directory", errorId: "definition-editor-working-directory-error" }],
    ["/triggerInputSchema", { fieldId: "definition-editor-schema", errorId: "definition-editor-schema-error" }],
    ["/resourceLimits/triggerInputBytes", { fieldId: "definition-editor-trigger-limit", errorId: "definition-editor-trigger-limit-error" }],
    ["/resourceLimits/attemptOutputBytes", { fieldId: "definition-editor-output-limit", errorId: "definition-editor-output-limit-error" }],
    ["/resourceLimits/resultArtifactBytes", { fieldId: "definition-editor-result-limit", errorId: "definition-editor-result-limit-error" }],
    ["/retryPolicy/maxAttempts", { fieldId: "definition-editor-max-attempts", errorId: "definition-editor-max-attempts-error" }],
    ["/executionTimeoutMs", { fieldId: "definition-editor-timeout", errorId: "definition-editor-timeout-error" }],
    ["/concurrencyKey", { fieldId: "definition-editor-concurrency", errorId: "definition-editor-concurrency-error" }]
  ]);
  function definitionRow(definition) {
    const item = document.createElement("li");
    const button = document.createElement("button");
    button.type = "button";
    button.className = "definition-row";
    button.dataset.definitionId = definition.definitionId;
    button.setAttribute("aria-label", "Inspect Job Definition " + definition.definitionId);
    const purpose = document.createElement("span");
    purpose.className = "definition-purpose";
    const executableName = definition.commandExecutable.split("/").filter(Boolean).at(-1) || definition.commandExecutable;
    purpose.textContent = "Runs " + executableName;
    const identity = document.createElement("code");
    identity.className = "copyable";
    identity.textContent = definition.definitionId;
    const freshness = document.createElement("time");
    freshness.dateTime = definition.updatedAt;
    freshness.title = definition.updatedAt;
    freshness.textContent = "Updated " + relativeAge(definition.updatedAt);
    const action = document.createElement("span");
    action.className = "definition-action";
    action.textContent = definition.readiness.ready
      ? "Next: inspect the fixed contract and immutable history."
      : "Next: inspect " + definition.readiness.findingCount + " readiness finding" + (definition.readiness.findingCount === 1 ? "." : "s.");
    purpose.append(identity, freshness, action);
    const status = document.createElement("span");
    status.className = "definition-status";
    status.textContent = definition.status + " · " + (definition.readiness.ready ? "ready" : "needs repair");
    const revision = document.createElement("span");
    revision.textContent = "Current revision " + definition.currentRevision;
    button.append(purpose, status, revision);
    button.addEventListener("click", () => void loadDefinition(definition.definitionId));
    item.append(button);
    return item;
  }
  function findingRow(finding) {
    const item = document.createElement("li");
    item.className = "finding";
    const heading = document.createElement("strong");
    heading.textContent = finding.code;
    const message = document.createElement("p");
    message.textContent = finding.message;
    const path = document.createElement("code");
    path.className = "copyable";
    path.textContent = String(finding.evidence.path || "Exact path unavailable");
    const action = document.createElement("p");
    action.textContent = "Next: " + finding.nextAction;
    item.append(heading, message, path, action);
    return item;
  }
  function renderReadiness(readiness, append = false) {
    byId("definition-readiness-error").hidden = true;
    byId("definition-readiness-error").textContent = "";
    byId("definition-readiness-state").textContent = readiness.ready ? "Ready on this host" : "Needs host repair";
    byId("definition-readiness-summary").textContent = readiness.ready
      ? "The selected immutable revision is ready under the current loaded Host configuration and observed host paths."
      : readiness.findings.length + " readiness finding" + (readiness.findings.length === 1 ? "" : "s") + " on this bounded page.";
    const findings = byId("definition-findings");
    const rows = readiness.findings.map(findingRow);
    if (append) findings.append(...rows); else findings.replaceChildren(...rows);
    byId("definition-findings-empty").hidden = !readiness.ready;
    readinessCursor = readiness.nextCursor;
    byId("definition-readiness-next").disabled = !readiness.hasMore;
    byId("definition-readiness-evidence").textContent = JSON.stringify(readiness, null, 2);
  }
  function renderRevisionPage(page, append = false) {
    byId("definition-revisions-error").hidden = true;
    byId("definition-revisions-error").textContent = "";
    const list = byId("definition-revisions");
    const rows = page.revisions.map((revision) => {
      const item = document.createElement("li");
      const button = document.createElement("button");
      button.type = "button";
      button.className = "revision-button";
      button.setAttribute("aria-label", "Inspect immutable revision " + revision.revision);
      const label = document.createElement("strong");
      label.textContent = "Revision " + revision.revision + (revision.revision === selectedDefinitionRevision ? " · selected" : "");
      const created = document.createElement("time");
      created.dateTime = revision.createdAt;
      created.textContent = revision.createdAt;
      button.append(label, created);
      button.addEventListener("click", () => void loadDefinition(selectedDefinitionId, revision.revision));
      item.append(button);
      return item;
    });
    if (append) list.append(...rows); else list.replaceChildren(...rows);
    revisionCursor = page.nextCursor;
    byId("definition-revisions-next").disabled = !page.hasMore;
    byId("definition-revisions-evidence").textContent = JSON.stringify(page, null, 2);
  }
  function renderReferences(page, append = false) {
    byId("definition-references-error").hidden = true;
    byId("definition-references-error").textContent = "";
    const list = byId("definition-references");
    const rows = page.references.map((reference) => {
      const item = document.createElement("li");
      item.className = "finding";
      const heading = document.createElement("strong");
      heading.textContent = "Schedule " + reference.scheduleId;
      const state = document.createElement("p");
      state.textContent = reference.scheduleStatus + " · revision " + reference.scheduleRevision + " · " + (reference.compatible ? "compatible" : "not compatible");
      const protection = document.createElement("p");
      protection.textContent = reference.protectionActive ? "Compatibility protection is active for this enabled reference." : "This reference is not enabled; enablement will recheck compatibility.";
      const finding = reference.finding;
      const diagnostic = document.createElement("p");
      diagnostic.textContent = finding
        ? finding.code + ": " + finding.message
        : "No compatibility finding for this current Schedule revision.";
      const path = document.createElement("code");
      path.className = "copyable";
      path.textContent = finding ? String(finding.evidence.path || "Exact path unavailable") : "No compatibility finding path";
      const action = document.createElement("p");
      action.textContent = "Next: " + reference.nextAction;
      item.append(heading, state, protection, diagnostic, path, action);
      return item;
    });
    if (append) list.append(...rows); else list.replaceChildren(...rows);
    byId("definition-references-empty").hidden = page.references.length !== 0;
    referenceCursor = page.nextCursor;
    byId("definition-references-next").disabled = !page.hasMore;
    byId("definition-references-evidence").textContent = JSON.stringify(page, null, 2);
  }
  function clearDefinitionErrors() {
    for (const id of [
      "definition-detail-error",
      "definition-readiness-error",
      "definition-references-error",
      "definition-revisions-error",
    ]) {
      byId(id).hidden = true;
      byId(id).textContent = "";
    }
  }
  function renderDefinitionLifecycle(definition) {
    const status = definition.status;
    byId("definition-lifecycle").hidden = false;
    byId("definition-enable").hidden = status !== "disabled";
    byId("definition-disable").hidden = status !== "enabled";
    byId("definition-archive").hidden = status !== "enabled" && status !== "disabled";
    byId("definition-restore").hidden = status !== "archived";
    byId("definition-lifecycle-summary").textContent = status === "enabled"
      ? "This Definition can accept future manual or Schedule-produced Triggers. Disabling or archiving affects only future Triggers; every accepted Job remains unchanged."
      : status === "disabled"
        ? "This Definition cannot accept future Triggers. Enabling performs a fresh current-revision host readiness check; accepted Jobs remain unchanged."
        : "This Definition is outside normal discovery. Restoring preserves its identity, revisions, history, and accepted Jobs, and returns it as disabled.";
  }
  function lifecycleCopy(action) {
    if (action === "enable") return {
      title: "Allow future Triggers?",
      summary: "OMQueue will freshly check the current revision on this host, then allow future manual and Schedule-produced Triggers only if every readiness requirement passes.",
      warning: "This does not run a Job now. Jobs already accepted are unchanged.",
      confirm: "Enable Definition"
    };
    if (action === "disable") return {
      title: "Prevent future Triggers?",
      summary: "OMQueue will prevent future manual and Schedule-produced Triggers for this Definition.",
      warning: "Already accepted Jobs keep their immutable snapshots and continue normally. This is not Job Cancellation.",
      confirm: "Disable Definition"
    };
    if (action === "archive") return {
      title: "Archive this Definition?",
      summary: "OMQueue will remove this Definition from normal discovery while preserving its identity, revisions, history, direct inspection, and accepted Jobs.",
      warning: "Future Triggers stop, but accepted Jobs are not Cancelled. Every enabled Schedule reference must be disabled or archived first.",
      confirm: "Archive Definition"
    };
    return {
      title: "Restore this Definition?",
      summary: "OMQueue will return this archived Definition to normal discovery as disabled while preserving its identity, revisions, history, and accepted Jobs.",
      warning: "Restore performs no readiness check and does not allow future Triggers. Enable separately when ready.",
      confirm: "Restore as disabled"
    };
  }
  function openDefinitionLifecycle(action) {
    if (!selectedDefinitionInspection) return;
    const definitionId = selectedDefinitionInspection.definitionId;
    const valid = (action === "enable" && selectedDefinitionInspection.status === "disabled") ||
      (action === "disable" && selectedDefinitionInspection.status === "enabled") ||
      (action === "archive" && (selectedDefinitionInspection.status === "enabled" || selectedDefinitionInspection.status === "disabled")) ||
      (action === "restore" && selectedDefinitionInspection.status === "archived");
    if (!valid) return;
    if (!pendingDefinitionLifecycle || pendingDefinitionLifecycle.definitionId !== definitionId || pendingDefinitionLifecycle.action !== action) {
      pendingDefinitionLifecycle = { interactionId: crypto.randomUUID(), definitionId, action, cursor: undefined, pages: new Map() };
    }
    const copy = lifecycleCopy(action);
    byId("definition-lifecycle-dialog-title").textContent = copy.title;
    byId("definition-lifecycle-dialog-summary").textContent = copy.summary;
    byId("definition-lifecycle-warning").textContent = copy.warning;
    byId("definition-lifecycle-identity").textContent = definitionId;
    byId("definition-lifecycle-confirm").textContent = copy.confirm;
    byId("definition-lifecycle-confirm").className = action === "archive" ? "button button--danger" : "button";
    byId("definition-lifecycle-dialog").showModal();
  }
  function lifecycleFindings(diagnostic) {
    return [...(diagnostic.readiness?.findings || []), ...(diagnostic.protection?.findings || [])];
  }
  function renderDefinitionLifecycleResult(result, requestedCursor) {
    if (pendingDefinitionLifecycle) pendingDefinitionLifecycle.pages.set(requestedCursor || "first", result);
    const pages = pendingDefinitionLifecycle ? [...pendingDefinitionLifecycle.pages.values()] : [result];
    const findings = pages.flatMap((page) => lifecycleFindings(page.diagnostic || {}));
    byId("definition-lifecycle-findings").replaceChildren(...findings.map(findingRow));
    byId("definition-lifecycle-evidence").textContent = JSON.stringify({ current: result, pages }, null, 2);
    const notice = byId("definition-lifecycle-result");
    notice.hidden = false;
    notice.dataset.tone = result.ok ? "success" : result.diagnostic?.code === "QUEUE_DAEMON_UNAVAILABLE" ? "warning" : "danger";
    if (result.ok) {
      notice.textContent = result.refreshDiagnostic
        ? "The Definition lifecycle result was accepted, but refreshed evidence is unavailable. " + result.refreshDiagnostic.nextAction
        : result.statusChangedAfterLifecycle
          ? "This interaction returned " + result.lifecycle.status + ", but the current refreshed status is " + result.statusChangedAfterLifecycle.refreshedStatus + " after another lifecycle transition. Use the refreshed controls below."
          : result.lifecycle.changed
            ? "Definition status is now " + result.lifecycle.status + ". Authoritative Queue evidence is refreshed below."
            : "Definition was already " + result.lifecycle.status + ". No duplicate lifecycle event was created; authoritative evidence is refreshed below.";
    } else {
      notice.textContent = result.diagnostic.code + ": " + result.diagnostic.message + " " + result.diagnostic.nextAction;
    }
    const cursor = result.diagnostic?.protection?.nextCursor;
    byId("definition-lifecycle-next").hidden = !cursor;
    byId("definition-lifecycle-next").disabled = !cursor;
    if (pendingDefinitionLifecycle) pendingDefinitionLifecycle.cursor = cursor;
    if (result.definition) renderDefinition(result.definition);
    if (result.ok || (!cursor && result.diagnostic?.code !== "QUEUE_DAEMON_UNAVAILABLE" && result.diagnostic?.code !== "WEB_DEFINITION_LIFECYCLE_RESPONSE_LOST")) pendingDefinitionLifecycle = undefined;
    notice.focus();
  }
  async function submitDefinitionLifecycle(cursor) {
    if (!pendingDefinitionLifecycle) return;
    const intent = pendingDefinitionLifecycle;
    const confirm = byId("definition-lifecycle-confirm");
    confirm.disabled = true;
    confirm.textContent = "Updating status…";
    try {
      const response = await fetch("definition-lifecycle", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify({ interactionId: intent.interactionId, definitionId: intent.definitionId, action: intent.action, ...(intent.action === "archive" ? { limit: 25, ...(cursor ? { cursor } : {}) } : {}) })
      });
      const result = await response.json();
      byId("definition-lifecycle-dialog").close();
      renderDefinitionLifecycleResult(result, cursor);
      if (result.ok) void loadDefinitions();
    } catch {
      byId("definition-lifecycle-dialog").close();
      renderDefinitionLifecycleResult({
        ok: false,
        interactionId: intent.interactionId,
        diagnostic: {
          code: "WEB_DEFINITION_LIFECYCLE_RESPONSE_LOST",
          message: "The Definition lifecycle response was lost; no rollback is assumed.",
          evidence: { action: intent.action, definitionId: intent.definitionId },
          nextAction: "Retry this same lifecycle request to preserve its interaction identity."
        }
      }, cursor);
    } finally {
      confirm.disabled = false;
      confirm.textContent = lifecycleCopy(intent.action).confirm;
    }
  }
  function renderDefinition(body) {
    clearDefinitionErrors();
    const definition = body.inspection;
    selectedDefinitionInspection = definition;
    selectedDefinitionId = definition.definitionId;
    selectedDefinitionRevision = definition.revision;
    const executableName = definition.command.executable.split("/").filter(Boolean).at(-1) || definition.command.executable;
    byId("definition-detail-title").textContent = executableName + " execution contract";
    byId("definition-detail-status").textContent = definition.status + " · " + (definition.revision === definition.currentRevision ? "current revision" : "historical revision");
    byId("definition-detail-action").textContent = body.readiness.ready
      ? definition.status === "enabled" ? "This execution contract is ready for eligible Triggers." : "Review readiness and use the CLI for any deliberate lifecycle administration."
      : body.readiness.findings[0]?.nextAction || "Continue the bounded readiness findings.";
    setTime("definition-detail-observed-at", body.observedAt);
    byId("definition-command-purpose").textContent = "Runs " + definition.command.executable + " with " + definition.command.arguments.length + " fixed argument" + (definition.command.arguments.length === 1 ? "" : "s") + ".";
    byId("definition-command-evidence").textContent = JSON.stringify(definition.command, null, 2);
    byId("definition-schema").textContent = JSON.stringify(definition.triggerInputSchema, null, 2);
    byId("definition-limits").textContent = JSON.stringify(definition.resourceLimits, null, 2);
    byId("definition-retry").textContent = JSON.stringify(definition.retryPolicy, null, 2);
    byId("definition-timeout").textContent = definition.executionTimeoutMs === null ? "No execution timeout" : definition.executionTimeoutMs + " ms";
    byId("definition-concurrency").textContent = definition.concurrencyKey === null ? "No Concurrency key" : definition.concurrencyKey;
    byId("definition-identity").textContent = definition.definitionId;
    byId("definition-revision-identity").textContent = String(definition.revision);
    byId("definition-export-link").href = "definition-export?definitionId=" + encodeURIComponent(definition.definitionId) + "&revision=" + definition.revision;
    byId("definition-export-document").textContent = JSON.stringify(body.export.definition, null, 2);
    byId("definition-detail-evidence").textContent = JSON.stringify(body, null, 2);
    const editButton = byId("definition-edit-current");
    editButton.hidden = definition.revision !== definition.currentRevision || definition.status === "archived";
    renderDefinitionLifecycle(definition);
    renderReadiness(body.readiness);
    renderRevisionPage(body.revisions);
    renderReferences(body.references);
    document.querySelectorAll(".definition-row").forEach((row) => {
      if (row.dataset.definitionId === definition.definitionId) row.setAttribute("aria-current", "true");
      else row.removeAttribute("aria-current");
    });
  }
  async function loadDefinition(definitionId, revision) {
    const requestSequence = ++definitionRequestSequence;
    const detail = byId("definition-detail");
    selectedDefinitionId = undefined;
    selectedDefinitionRevision = undefined;
    selectedDefinitionInspection = undefined;
    readinessCursor = undefined;
    revisionCursor = undefined;
    referenceCursor = undefined;
    detail.hidden = false;
    detail.setAttribute("aria-busy", "true");
    byId("definition-lifecycle").hidden = true;
    for (const id of ["definition-enable", "definition-disable", "definition-archive", "definition-restore"]) byId(id).hidden = true;
    byId("definition-detail-content").hidden = true;
    byId("definition-detail-title").textContent = "Loading execution contract…";
    byId("definition-detail-status").textContent = "Waiting for one revision-pinned Queue observation.";
    clearDefinitionErrors();
    const parameters = new URLSearchParams({ definitionId });
    if (revision) parameters.set("revision", String(revision));
    try {
      const body = await fetchJson("definition-data?" + parameters.toString());
      if (requestSequence !== definitionRequestSequence) return;
      renderDefinition(body);
      byId("definition-detail-content").hidden = false;
      detail.removeAttribute("aria-busy");
      detail.focus();
    } catch (error) {
      if (requestSequence !== definitionRequestSequence) return;
      byId("definition-detail-error").hidden = false;
      byId("definition-detail-error").textContent = error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Definition inspection is unavailable.";
      byId("definition-detail-evidence").textContent = JSON.stringify(error, null, 2);
      detail.removeAttribute("aria-busy");
      detail.focus();
    }
  }
  function clearDefinitionFieldDiagnostics() {
    for (const mapping of definitionFieldPaths.values()) {
      const field = byId(mapping.fieldId);
      field.removeAttribute("aria-invalid");
      field.removeAttribute("aria-errormessage");
      const message = byId(mapping.errorId);
      message.hidden = true;
      message.textContent = "";
    }
  }
  function localDefinitionError(path, message) {
    return {
      diagnostic: {
        code: "WEB_DEFINITION_APPLY_INTENT_INVALID",
        message,
        evidence: { path },
        nextAction: "Correct the highlighted field and apply the Definition again."
      }
    };
  }
  function definitionDocumentFromForm() {
    let argumentsValue;
    let schemaValue;
    try { argumentsValue = JSON.parse(byId("definition-editor-arguments").value); }
    catch { throw localDefinitionError("/command/arguments", "Literal arguments must be one valid JSON array of strings."); }
    try { schemaValue = JSON.parse(byId("definition-editor-schema").value); }
    catch { throw localDefinitionError("/triggerInputSchema", "Trigger input schema must be valid JSON."); }
    const identity = byId("definition-editor-id").value;
    const base = byId("definition-editor-base").value;
    const timeout = byId("definition-editor-timeout").value;
    const concurrency = byId("definition-editor-concurrency").value;
    return {
      ...(identity === "" ? {} : { definitionId: identity }),
      ...(base === "" ? {} : { baseRevision: Number(base) }),
      command: {
        executable: byId("definition-editor-executable").value,
        arguments: argumentsValue,
        workingDirectory: byId("definition-editor-working-directory").value
      },
      triggerInputSchema: schemaValue,
      resourceLimits: {
        triggerInputBytes: Number(byId("definition-editor-trigger-limit").value),
        attemptOutputBytes: Number(byId("definition-editor-output-limit").value),
        resultArtifactBytes: Number(byId("definition-editor-result-limit").value)
      },
      retryPolicy: { maxAttempts: Number(byId("definition-editor-max-attempts").value) },
      ...(timeout === "" ? {} : { executionTimeoutMs: Number(timeout) }),
      ...(concurrency === "" ? {} : { concurrencyKey: concurrency })
    };
  }
  function diagnosticPaths(diagnostic) {
    const findings = [
      ...(diagnostic.readiness?.findings || []),
      ...(diagnostic.protection?.findings || [])
    ];
    if (diagnostic.evidence?.path) findings.unshift(diagnostic);
    return findings;
  }
  function renderDefinitionApplyDiagnostic(error, requestedCursor) {
    clearDefinitionFieldDiagnostics();
    const diagnostic = error.diagnostic || localDefinitionError("/", "Definition apply is unavailable.").diagnostic;
    if (pendingDefinitionApply) {
      pendingDefinitionApply.diagnosticPages.set(requestedCursor || "first", error);
    }
    const diagnosticPages = pendingDefinitionApply
      ? [...pendingDefinitionApply.diagnosticPages.values()]
      : [error];
    const findingEntries = diagnosticPages.flatMap((page) => {
      const sourceDiagnostic = page.diagnostic || localDefinitionError("/", "Definition apply is unavailable.").diagnostic;
      return diagnosticPaths(sourceDiagnostic).map((finding) => ({ finding, sourceDiagnostic }));
    });
    const findings = findingEntries.map(({ finding }) => finding);
    const fieldMessages = new Map();
    for (const { finding, sourceDiagnostic } of findingEntries) {
      const path = String(finding.evidence?.path || "");
      const mappingEntry = [...definitionFieldPaths.entries()].find(([prefix]) => path === prefix || path.startsWith(prefix + "/")) ??
        (sourceDiagnostic.protection?.findings.includes(finding)
          ? ["/triggerInputSchema", definitionFieldPaths.get("/triggerInputSchema")]
          : sourceDiagnostic.code === "DEFINITION_UPDATE_REJECTED"
            ? ["/baseRevision", definitionFieldPaths.get("/baseRevision")]
            : undefined);
      const mapping = mappingEntry?.[1];
      if (mapping) {
        const field = byId(mapping.fieldId);
        field.setAttribute("aria-invalid", "true");
        field.setAttribute("aria-errormessage", mapping.errorId);
        const messages = fieldMessages.get(mapping.errorId) || [];
        messages.push((path || mappingEntry[0]) + ": " + finding.message + " " + finding.nextAction);
        fieldMessages.set(mapping.errorId, messages);
      }
    }
    for (const [errorId, messages] of fieldMessages) {
      const message = byId(errorId);
      message.hidden = false;
      message.textContent = messages.join(" ");
    }
    byId("definition-apply-error").hidden = false;
    byId("definition-apply-error").textContent = diagnostic.code + ": " + diagnostic.message + " " + diagnostic.nextAction;
    byId("definition-apply-findings").replaceChildren(...findings.map(findingRow));
    byId("definition-apply-evidence").textContent = JSON.stringify({ current: error, pages: diagnosticPages }, null, 2);
    const cursor = diagnostic.protection?.nextCursor;
    byId("definition-apply-next").hidden = !cursor;
    byId("definition-apply-next").disabled = !cursor;
    if (pendingDefinitionApply) pendingDefinitionApply.cursor = cursor;
    const result = byId("definition-apply-result");
    result.hidden = false;
    result.dataset.tone = diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ? "warning" : "danger";
    result.textContent = diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE"
      ? "Queue unavailable. Your complete input and interaction identity are preserved; retry when the daemon is reachable."
      : "Definition was not changed. Correct the exact paths below or retry this preserved interaction.";
    byId("definition-apply-submit").textContent = "Retry apply";
  }
  async function applyDefinition(cursor) {
    const form = byId("definition-editor");
    const submit = byId("definition-apply-submit");
    let definition;
    try { definition = definitionDocumentFromForm(); }
    catch (error) { renderDefinitionApplyDiagnostic(error); return; }
    const serialized = JSON.stringify(definition);
    if (!pendingDefinitionApply || pendingDefinitionApply.serialized !== serialized) {
      pendingDefinitionApply = { serialized, interactionId: crypto.randomUUID(), cursor: undefined, diagnosticPages: new Map() };
    }
    form.setAttribute("aria-busy", "true");
    submit.disabled = true;
    submit.textContent = "Applying…";
    byId("definition-apply-result").hidden = true;
    byId("definition-apply-error").hidden = true;
    byId("definition-apply-next").hidden = true;
    try {
      const response = await fetch("definition-apply", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify({ interactionId: pendingDefinitionApply.interactionId, definition, ...(cursor ? { cursor } : {}) })
      });
      const body = await response.json();
      if (!response.ok || body.ok !== true) throw body;
      clearDefinitionFieldDiagnostics();
      byId("definition-apply-findings").replaceChildren();
      byId("definition-apply-evidence").textContent = JSON.stringify(body, null, 2);
      byId("definition-editor-id").value = body.apply.definitionId;
      byId("definition-editor-base").value = String(body.apply.revision);
      const result = byId("definition-apply-result");
      result.hidden = false;
      result.dataset.tone = "success";
      result.textContent = body.apply.created
        ? "Created disabled Job Definition " + body.apply.definitionId + " at immutable revision " + body.apply.revision + "."
        : body.apply.changed
          ? "Created immutable revision " + body.apply.revision + " for " + body.apply.definitionId + "."
          : "Already current at revision " + body.apply.revision + "; no duplicate revision was created.";
      pendingDefinitionApply = undefined;
      submit.textContent = "Apply Definition";
      await loadDefinitions();
      await loadDefinition(body.apply.definitionId, body.apply.revision);
    } catch (error) {
      renderDefinitionApplyDiagnostic(error, cursor);
    } finally {
      form.removeAttribute("aria-busy");
      submit.disabled = false;
    }
  }
  function fillDefinitionEditor(definition) {
    byId("definition-editor").hidden = false;
    byId("definition-editor-id").value = definition.definitionId;
    byId("definition-editor-base").value = String(definition.currentRevision);
    byId("definition-editor-executable").value = definition.command.executable;
    byId("definition-editor-arguments").value = JSON.stringify(definition.command.arguments, null, 2);
    byId("definition-editor-working-directory").value = definition.command.workingDirectory;
    byId("definition-editor-schema").value = JSON.stringify(definition.triggerInputSchema, null, 2);
    byId("definition-editor-trigger-limit").value = String(definition.resourceLimits.triggerInputBytes);
    byId("definition-editor-output-limit").value = String(definition.resourceLimits.attemptOutputBytes);
    byId("definition-editor-result-limit").value = String(definition.resourceLimits.resultArtifactBytes);
    byId("definition-editor-max-attempts").value = String(definition.retryPolicy.maxAttempts);
    byId("definition-editor-timeout").value = definition.executionTimeoutMs === null ? "" : String(definition.executionTimeoutMs);
    byId("definition-editor-concurrency").value = definition.concurrencyKey === null ? "" : definition.concurrencyKey;
    pendingDefinitionApply = undefined;
    clearDefinitionFieldDiagnostics();
    byId("definition-apply-result").hidden = true;
    byId("definition-apply-error").hidden = true;
    byId("definition-apply-findings").replaceChildren();
    byId("definition-editor").scrollIntoView({ block: "start" });
    byId("definition-editor-executable").focus();
  }
  function startDefinitionCreation() {
    byId("definition-editor").hidden = false;
    byId("definition-editor").reset();
    byId("definition-editor-arguments").value = "[]";
    byId("definition-editor-schema").value = "true";
    pendingDefinitionApply = undefined;
    clearDefinitionFieldDiagnostics();
    byId("definition-apply-result").hidden = true;
    byId("definition-apply-error").hidden = true;
    byId("definition-apply-findings").replaceChildren();
    byId("definition-editor").scrollIntoView({ block: "start" });
    byId("definition-editor-executable").focus();
  }
  async function loadDefinitions(cursor) {
    const requestSequence = ++definitionListRequestSequence;
    const view = definitionsView;
    view.setAttribute("aria-busy", "true");
    byId("definitions-loading").hidden = false;
    byId("definitions-error").hidden = true;
    const parameters = new URLSearchParams({ limit: "25" });
    if (cursor) parameters.set("cursor", cursor);
    try {
      const body = await fetchJson("definitions-data?" + parameters.toString());
      if (requestSequence !== definitionListRequestSequence) return;
      definitionListCursor = body.page.nextCursor;
      byId("definitions-list").replaceChildren(...body.page.definitions.map(definitionRow));
      byId("definitions-empty").hidden = body.page.definitions.length !== 0;
      byId("definitions-next").disabled = !body.page.hasMore;
      byId("definitions-page-status").textContent = body.page.definitions.length + " Job Definitions on this bounded page";
      byId("definitions-page-evidence").textContent = JSON.stringify(body, null, 2);
      setTime("definitions-observed-at", body.observedAt);
    } catch (error) {
      if (requestSequence !== definitionListRequestSequence) return;
      byId("definitions-list").replaceChildren();
      byId("definitions-next").disabled = true;
      byId("definitions-error").hidden = false;
      byId("definitions-error").textContent = error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Job Definitions are unavailable.";
      byId("definitions-page-evidence").textContent = JSON.stringify(error, null, 2);
    } finally {
      if (requestSequence === definitionListRequestSequence) {
        byId("definitions-loading").hidden = true;
        view.removeAttribute("aria-busy");
      }
    }
  }

  function selectedDefinitionMatches(requestSequence, definitionId, revision) {
    return requestSequence === definitionRequestSequence &&
      definitionId === selectedDefinitionId &&
      revision === selectedDefinitionRevision;
  }
  async function loadMoreDefinitionReadiness() {
    if (!selectedDefinitionId || !selectedDefinitionRevision || !readinessCursor) return;
    const requestSequence = definitionRequestSequence;
    const definitionId = selectedDefinitionId;
    const revision = selectedDefinitionRevision;
    const cursor = readinessCursor;
    byId("definition-readiness-next").disabled = true;
    try {
      const parameters = new URLSearchParams({ definitionId, revision: String(revision), limit: "25", cursor });
      const body = await fetchJson("definition-readiness-data?" + parameters.toString());
      if (!selectedDefinitionMatches(requestSequence, definitionId, revision)) return;
      renderReadiness(body.readiness, true);
    } catch (error) {
      if (!selectedDefinitionMatches(requestSequence, definitionId, revision)) return;
      byId("definition-readiness-error").hidden = false;
      byId("definition-readiness-error").textContent = error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Readiness continuation is unavailable.";
      byId("definition-readiness-evidence").textContent = JSON.stringify(error, null, 2);
    }
  }
  async function loadMoreDefinitionReferences() {
    if (!selectedDefinitionId || !selectedDefinitionRevision || !referenceCursor) return;
    const requestSequence = definitionRequestSequence;
    const definitionId = selectedDefinitionId;
    const revision = selectedDefinitionRevision;
    const cursor = referenceCursor;
    byId("definition-references-next").disabled = true;
    try {
      const parameters = new URLSearchParams({ definitionId, revision: String(revision), limit: "25", cursor });
      const body = await fetchJson("definition-references-data?" + parameters.toString());
      if (!selectedDefinitionMatches(requestSequence, definitionId, revision)) return;
      renderReferences(body.references, true);
    } catch (error) {
      if (!selectedDefinitionMatches(requestSequence, definitionId, revision)) return;
      byId("definition-references-error").hidden = false;
      byId("definition-references-error").textContent = error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Schedule reference continuation is unavailable.";
      byId("definition-references-evidence").textContent = JSON.stringify(error, null, 2);
    }
  }
  async function loadMoreDefinitionRevisions() {
    if (!selectedDefinitionId || !selectedDefinitionRevision || !revisionCursor) return;
    const requestSequence = definitionRequestSequence;
    const definitionId = selectedDefinitionId;
    const revision = selectedDefinitionRevision;
    const cursor = revisionCursor;
    byId("definition-revisions-next").disabled = true;
    try {
      const parameters = new URLSearchParams({ definitionId, limit: "25", cursor });
      const body = await fetchJson("definition-revisions-data?" + parameters.toString());
      if (!selectedDefinitionMatches(requestSequence, definitionId, revision)) return;
      renderRevisionPage(body.revisions, true);
    } catch (error) {
      if (!selectedDefinitionMatches(requestSequence, definitionId, revision)) return;
      byId("definition-revisions-error").hidden = false;
      byId("definition-revisions-error").textContent = error.diagnostic ? error.diagnostic.message + " " + error.diagnostic.nextAction : "Revision continuation is unavailable.";
    }
  }

  function systemCard(heading, state, detail, toneValue, nextAction, observedAt) {
    const section = document.createElement("section");
    section.className = "panel";
    section.dataset.tone = toneValue;
    const title = document.createElement("h3");
    title.textContent = heading;
    const value = document.createElement("p");
    value.className = "metric state-word";
    value.dataset.tone = toneValue;
    value.textContent = state;
    const description = document.createElement("p");
    description.className = "metric-detail";
    description.textContent = detail;
    const action = document.createElement("p");
    action.className = "dimension-action";
    action.textContent = "Next: " + nextAction;
    const freshness = document.createElement("p");
    freshness.className = "dimension-freshness";
    freshness.textContent = "Observed " + observedAt;
    section.append(title, value, description, action, freshness);
    return section;
  }
  function queueDimensionCard(projection, name, dimension, detail) {
    if (!dimension) return systemCard(name, "Unavailable", "A responding Queue is required for this dimension.", "danger",
      projection.queueDiagnostic ? projection.queueDiagnostic.nextAction : "Start the Queue, then reload this System view.", projection.observedAt);
    return systemCard(name, dimension.health, detail(dimension), tone(dimension.health),
      diagnosticAction(dimension, "No action is needed for this dimension."), dimension.observedAt);
  }
  function renderSystem(projection) {
    systemProjection = projection;
    const dimensions = byId("system-dimensions");
    setTime("system-observed-at", projection.observedAt);
    dimensions.replaceChildren();
    const queue = projection.queueStatus;
    dimensions.append(systemCard("Queue availability", queue ? "Responding" : "Unavailable",
      queue ? "The production owner-private Queue protocol responded as " + queue.queue.state + "." : "The console remains available without a Queue response.",
      queue ? (queue.queue.state === "ready" ? "success" : "warning") : "danger",
      queue ? (queue.queue.state === "ready" ? "No Queue availability action is needed." : "Wait for Startup recovery to complete.") : projection.queueDiagnostic.nextAction,
      projection.observedAt));
    dimensions.append(queueDimensionCard(projection, "Host configuration", queue && queue.hostConfiguration.disk,
      (dimension) => dimension.matchesLoaded === true ? "Disk and loaded Host configuration match." : dimension.matchesLoaded === false ? "Disk content differs from the configuration loaded at daemon start." : "Disk-versus-loaded comparison is unavailable."));
    dimensions.append(queueDimensionCard(projection, "Storage", queue && queue.storage,
      (dimension) => dimension.databaseSizeBytes === null ? "Database size evidence is unavailable." : "Queue database size is " + dimension.databaseSizeBytes + " bytes."));
    dimensions.append(queueDimensionCard(projection, "Database migration", queue && queue.migration,
      (dimension) => "Schema " + (dimension.schemaVersion === null ? "unavailable" : dimension.schemaVersion) + "; supported schema " + dimension.supportedSchemaVersion + "."));
    const startup = projection.startup;
    if (startup) {
      const installationTone = startup.installation.state === "installed" ? "success" : startup.installation.state === "not_installed" ? "warning" : "danger";
      dimensions.append(systemCard("Startup integration", startup.installation.state.replaceAll("_", " "),
        startup.installation.state === "not_installed" ? "No OMQueue-owned Startup manifest is installed." : startup.installation.state === "manifest_drift" ? "The owner-private manifest differs from expected OMQueue content." : startup.installation.state === "observation_failed" ? "The owner-private manifest could not be validated safely." : "The owner-private manifest matches expected OMQueue content.",
        installationTone, startup.installation.nextAction, startup.observedAt));
      const platformTone = startup.platformService.state === "running" ? "success" : startup.platformService.state === "observation_failed" ? "danger" : "warning";
      dimensions.append(systemCard("Platform service", startup.platformService.state.replaceAll("_", " "),
        startup.platformService.evidence ? "Bounded " + startup.adapter.platform + " state: " + startup.platformService.evidence.state + (startup.platformService.evidence.pid ? "; PID " + startup.platformService.evidence.pid : "; no service PID") + "." : "No current platform service evidence is available.",
        platformTone, startup.platformService.nextAction, startup.observedAt));
      const ownershipTone = startup.ownership.state === "service" ? "success" : startup.ownership.state === "unavailable" ? "warning" : "danger";
      dimensions.append(systemCard("Queue ownership", startup.ownership.state,
        startup.ownership.state === "service" ? "The responding Queue PID matches the platform service PID." : startup.ownership.state === "foreground" ? "A foreground daemon owns this Queue installation. Stop it in its terminal and rerun 'omqueue daemon run' when a foreground restart is intended." : startup.ownership.state === "mismatch" ? "Queue and platform service PIDs disagree; this is not presented as healthy." : "Current Queue ownership cannot be correlated.",
        ownershipTone, startup.ownership.nextAction, startup.observedAt));
    } else {
      const next = projection.startupDiagnostic.nextAction;
      dimensions.append(systemCard("Startup integration", "Observation failed", "Manifest evidence could not be observed safely.", "danger", next, projection.observedAt));
      dimensions.append(systemCard("Platform service", "Observation failed", "No platform state is claimed from the failed observation.", "danger", next, projection.observedAt));
      dimensions.append(systemCard("Queue ownership", "Unavailable", "Queue and service ownership cannot be correlated without platform evidence.", "warning", next, projection.observedAt));
    }
    const actions = projection.startupActions;
    const startAvailable = actions && actions.start.available;
    const restartAvailable = actions && actions.restart.available;
    const stopAvailable = actions && actions.stop.available;
    const removeAvailable = actions && actions.remove.available;
    byId("startup-controls").hidden = !startAvailable && !restartAvailable && !stopAvailable;
    byId("startup-start-control").hidden = !startAvailable;
    byId("startup-restart-control").hidden = !restartAvailable;
    byId("startup-stop-control").hidden = !stopAvailable;
    byId("startup-remove-open").disabled = !removeAvailable;
    setText("startup-remove-availability", removeAvailable
      ? "Available for the matching installed integration shown above. Active Attempts are checked before any effect."
      : actions && actions.remove.unavailableReason ? actions.remove.unavailableReason : "Wait for a complete safe Startup observation.");
    const hasUnavailable = !queue || !startup || startup.platformService.state === "observation_failed" || startup.ownership.state === "unavailable";
    const hasAttention = hasUnavailable || (startup && (startup.installation.state !== "installed" || startup.ownership.state !== "service")) ||
      (queue && [queue.hostConfiguration.disk, queue.storage, queue.migration].some((dimension) => dimension.health !== "healthy"));
    byId("system-summary").dataset.state = hasUnavailable ? "partial" : hasAttention ? "degraded" : "current";
    setText("system-summary-label", hasUnavailable ? "Partial observation" : hasAttention ? "Needs attention" : "Observation complete");
    setText("system-summary-heading", startAvailable ? "Background operation can be started safely" : restartAvailable ? "The installed Queue daemon can be restarted safely" : "Independent System evidence is available");
    setText("system-summary-copy", hasUnavailable ? "Known dimensions remain current while unavailable observations stay explicit." : "Review each dimension independently; no combined red or green verdict replaces its evidence.");
    setText("system-summary-next", startAvailable || restartAvailable ? "Review the available Startup action and its verified outcome before confirming." : "Review any dimension that needs attention, then expand the complete copyable evidence.");
    byId("system-evidence").textContent = JSON.stringify(projection, null, 2);
  }
  async function loadSystem() {
    try {
      renderSystem(await fetchJson("system-data"));
    } catch (error) {
      systemProjection = null;
      byId("startup-controls").hidden = true;
      byId("startup-remove-open").disabled = true;
      setText("startup-remove-availability", "Remove integration is unavailable until a complete safe observation succeeds.");
      byId("system-summary").dataset.state = "unavailable";
      setText("system-summary-label", "Observation failed");
      setText("system-summary-heading", "System evidence could not be loaded");
      setText("system-summary-copy", "The System page remains available, but this request did not produce trustworthy current evidence.");
      setText("system-summary-next", error.diagnostic ? error.diagnostic.nextAction : "Reload this System view.");
      byId("system-dimensions").replaceChildren(systemCard("System observation", "Unavailable", "No stale values are presented as current.", "danger", error.diagnostic ? error.diagnostic.nextAction : "Reload this System view.", new Date().toISOString()));
      byId("system-evidence").textContent = JSON.stringify(error, null, 2);
    }
  }
  function openStartup(action) {
    if (!systemProjection || !systemProjection.startupActions || !systemProjection.startupActions[action].available) return;
    pendingStartupIntent = {
      action,
      interactionId: crypto.randomUUID(),
      observationFingerprint: systemProjection.startupActions.observationFingerprint
    };
    byId("startup-blockers-next").hidden = true;
    byId("startup-blockers").replaceChildren();
    const start = action === "start";
    const stop = action === "stop";
    const remove = action === "remove";
    setText("startup-dialog-title", start ? "Confirm Start" : stop ? "Confirm Stop background operation" : remove ? "Confirm Remove integration" : "Confirm Restart");
    setText("startup-dialog-summary", start
      ? "Start installs or converges the owner-private manifest and delegates to the platform service. Success means the service PID and a ready Queue owner were verified to agree."
      : stop
        ? "Stop disables and stops this installed service while retaining its owner-private manifest. Host configuration, database, Jobs, Schedules, artifacts, and history remain for an explicit later Start."
        : remove
          ? "Remove integration deletes only the OMQueue-owned " + systemProjection.startup.adapter.platform + " integration at " + systemProjection.startup.adapter.manifestPath + ". Host configuration, Jobs, Schedules, artifacts, and history remain."
          : "Restart requires this matching adapter-owned daemon. Active Attempt supervisors continue independently while the replacement daemon recovers; success means its service PID and ready Queue owner were verified to agree.");
    setText("startup-dialog-warning", start
      ? "This does not edit Host configuration or durable Queue state. Verification may take up to 60 seconds, and no ready state is claimed before it completes."
      : stop
        ? "This is reversible and is not Remove integration or Job Cancellation. Every active Attempt or unresolved Execution hold blocks Stop; OMQueue never Cancels work or signals a foreground daemon. Use Start later to resume this same installation."
        : remove
          ? "This is not Stop, Job Cancellation, or durable Queue deletion. The Queue must respond, every active Attempt blocks removal, and OMQueue never Cancels work implicitly."
          : "The console stays attached while the Queue restarts. This does not Cancel Attempts, edit Host configuration, or mutate durable Queue state. Verification may take up to 60 seconds.");
    setText("startup-dialog-target", systemProjection.startup.adapter.platform + " · " + systemProjection.startup.adapter.target + " · " + systemProjection.startup.adapter.manifestPath);
    setText("startup-confirm", start ? "Confirm Start" : stop ? "Stop background operation" : remove ? "Remove integration" : "Confirm Restart");
    byId("startup-confirm").classList.toggle("button--danger", remove);
    byId("startup-dialog").showModal();
  }
  async function submitStartup() {
    if (!pendingStartupIntent) return;
    const intent = pendingStartupIntent;
    byId("startup-dialog").close();
    byId("startup-confirm").disabled = true;
    byId("startup-start-open").disabled = true;
    byId("startup-restart-open").disabled = true;
    byId("startup-stop-open").disabled = true;
    byId("startup-remove-open").disabled = true;
    byId("startup-blockers-next").disabled = true;
    byId("startup-progress").hidden = false;
    byId("startup-progress").setAttribute("aria-busy", "true");
    setText("startup-progress", intent.action === "start" ? "Starting through the platform service and waiting for verified ready ownership (bounded to 60 seconds)." : intent.action === "restart" ? "Restarting the adapter-owned daemon and waiting for replacement ready ownership (bounded to 60 seconds). The console remains available." : intent.action === "stop" ? (intent.cursor ? "Loading the next bounded active Attempt or Execution-hold blocker page. No integration or Queue state is changed." : "Checking every active Attempt and Execution hold, pausing new admission only if blocker-free, then disabling and stopping the installed service.") : intent.cursor ? "Loading the next bounded active Attempt blocker page. No integration or Queue state is changed." : "Checking active Attempts, pausing new admission only if blocker-free, then removing the owned platform integration.");
    try {
      const response = await fetch("startup-control", {
        method: "POST",
        headers: { "Accept": "application/json", "Content-Type": "application/json" },
        body: JSON.stringify(intent)
      });
      const body = await response.json();
      if (body.projection) renderSystem(body.projection);
      const result = byId("startup-result");
      result.hidden = false;
      result.dataset.tone = body.ok ? "success" : "danger";
      result.textContent = body.ok
        ? (intent.action === "start" ? "Start verified: the platform service PID owns a ready Queue." : intent.action === "restart" ? "Restart verified: the replacement service PID owns a ready Queue; Attempt supervisors were not Cancelled." : intent.action === "stop" ? "Background operation stopped and remains installed. The manifest and durable Queue state were retained; use explicit Start later to resume this same installation." : "Integration removed: only the owned platform integration was deleted. Host configuration, Jobs, Schedules, artifacts, and history remain.")
        : body.platformOutcome === "partial"
          ? (intent.action === "stop" ? "Stop changed or may have changed platform state, but persistent stopped state is not verified. " : "Removal changed or may have changed platform state, but completion is not verified. ") + "No rollback is claimed. " + body.diagnostic.code + ": " + body.diagnostic.message + " Next: " + body.diagnostic.nextAction
          : (body.diagnostic ? body.diagnostic.code + ": " + body.diagnostic.message + " Next: " + body.diagnostic.nextAction : "Startup action failed without verified readiness.");
      byId("startup-retry").hidden = true;
      byId("startup-blockers-next").hidden = !body.continuation;
      if (body.continuation) pendingStartupIntent = { ...intent, cursor: body.continuation.cursor };
      const blockers = byId("startup-blockers");
      blockers.replaceChildren();
      if (body.diagnostic && (body.diagnostic.code === "STARTUP_ACTIVE_ATTEMPTS" || body.diagnostic.code === "STARTUP_STOP_BLOCKED")) {
        let blockingWork = [];
        try { blockingWork = JSON.parse(body.diagnostic.evidence.blockers || body.diagnostic.evidence.activeAttempts); } catch {}
        blockingWork.forEach((blocker) => {
          const item = document.createElement("li");
          item.className = "finding";
          item.textContent = blocker.kind === "execution_hold"
            ? "Execution hold from Attempt " + blocker.attemptId + " blocks Stop for Job " + blocker.jobId + ". Resolve the hold explicitly; Stop never releases uncertainty."
            : "Active Attempt " + blocker.attemptId + " blocks " + (intent.action === "stop" ? "Stop" : "removal") + " for Job " + blocker.jobId + ". Wait for terminal completion" + (intent.action === "stop" ? "; Stop never Cancels work." : " or Cancel that Job explicitly and confirm termination before a fresh removal attempt.");
          blockers.append(item);
        });
      }

      byId("startup-result-details").hidden = false;
      byId("startup-result-evidence").textContent = JSON.stringify(body, null, 2);
      result.focus();
    } catch (error) {
      const result = byId("startup-result");
      result.hidden = false;
      result.dataset.tone = "danger";
      result.textContent = "The browser transport outcome is ambiguous. Retry this unchanged interaction only; OMQueue will not invoke the Startup action twice.";
      byId("startup-retry").hidden = false;
      byId("startup-result-details").hidden = false;
      byId("startup-result-evidence").textContent = JSON.stringify({ intent, browserTransport: "ambiguous" }, null, 2);
      result.focus();
    } finally {
      byId("startup-progress").hidden = true;
      byId("startup-progress").setAttribute("aria-busy", "false");
      byId("startup-confirm").disabled = false;
      byId("startup-start-open").disabled = false;
      byId("startup-restart-open").disabled = false;
      byId("startup-stop-open").disabled = !(systemProjection && systemProjection.startupActions && systemProjection.startupActions.stop.available);
      byId("startup-remove-open").disabled = !(systemProjection && systemProjection.startupActions && systemProjection.startupActions.remove.available);
      byId("startup-blockers-next").disabled = false;
    }
  }

  dashboardView.hidden = currentRoute !== "dashboard";
  runView.hidden = currentRoute !== "run";
  jobsView.hidden = currentRoute !== "jobs";
  schedulesView.hidden = currentRoute !== "schedules";
  systemView.hidden = currentRoute !== "system";
  definitionsView.hidden = currentRoute !== "definitions";
  document.querySelectorAll(".primary-nav a").forEach((link) => link.removeAttribute("aria-current"));
  byId(currentRoute + "-nav").setAttribute("aria-current", "page");
  if (currentRoute === "dashboard") {
    const events = new EventSource("events");
    events.addEventListener("dashboard", (event) => {
      try { render(JSON.parse(event.data)); }
      catch { setText("status-next", "Reload this Dashboard; live evidence could not be decoded."); }
    });
    events.onerror = () => {
      statusPanel.dataset.state = "stale";
      setText("status-label", "Stale");
      setText("status-heading", "Live connection interrupted");
      setText("status-summary", "Displayed dimensions are no longer presented as current while the browser reconnects.");
      setText("status-next", "Keep this page open for bounded automatic reconnection, or reload if it persists.");
      try {
        const previous = JSON.parse(evidence.textContent);
        previous.phase = "stale";
        previous.browserTransport = { state: "reconnecting", observedAt: new Date().toISOString(), nextAction: "Keep this page open for bounded automatic reconnection, or reload if it persists." };
        evidence.textContent = JSON.stringify(previous, null, 2);
      } catch {}
    };
    void loadRecentJobs();
    void loadRecentSchedules();
  } else if (currentRoute === "system") {
    byId("startup-start-open").addEventListener("click", () => openStartup("start"));
    byId("startup-restart-open").addEventListener("click", () => openStartup("restart"));
    byId("startup-stop-open").addEventListener("click", () => openStartup("stop"));
    byId("startup-remove-open").addEventListener("click", () => openStartup("remove"));
    byId("startup-confirm").addEventListener("click", () => void submitStartup());
    byId("startup-retry").addEventListener("click", () => void submitStartup());
    byId("startup-blockers-next").addEventListener("click", () => void submitStartup());
    void loadSystem();
  } else if (currentRoute === "jobs") {
    byId("job-filters").addEventListener("submit", (event) => { event.preventDefault(); void loadJobs(); });
    byId("jobs-next").addEventListener("click", () => void loadJobs(listCursor));
    byId("jobs-restart").addEventListener("click", () => void loadJobs());
    byId("output-start").addEventListener("click", startOutput);
    byId("output-stop").addEventListener("click", stopOutput);
    byId("cancel-open").addEventListener("click", openCancellation);
    byId("cancel-confirm").addEventListener("click", () => void submitCancellation());
    byId("recovery-retry-open").addEventListener("click", () => openRecovery("retry"));
    byId("recovery-release-open").addEventListener("click", () => openRecovery("release_hold"));
    byId("recovery-ack").addEventListener("change", () => {
      byId("recovery-confirm").disabled = !byId("recovery-ack").checked;
    });
    byId("recovery-confirm").addEventListener("click", () => void submitRecovery());
    void loadJobs();
    const directJobId = new URLSearchParams(location.search).get("jobId");
    if (directJobId) void loadJob(directJobId);
  } else if (currentRoute === "schedules") {
    byId("schedule-create").addEventListener("click", () => openScheduleEditor());
    byId("schedule-edit-current").addEventListener("click", () => {
      if (selectedScheduleInspection) openScheduleEditor(selectedScheduleInspection, selectedScheduleDefinition);
    });
    byId("schedule-editor-mode").addEventListener("change", updateScheduleTimingFields);
    byId("schedule-editor-label").addEventListener("input", () => { scheduleEditorLabel = undefined; byId("schedule-editor-label-note").hidden = true; });
    byId("schedule-command-fields").addEventListener("input", syncScheduleCommand);
    byId("schedule-command-add").addEventListener("click", () => { addScheduleCommandArgument(); syncScheduleCommand(); });
    byId("schedule-command-raw").addEventListener("click", () => setScheduleInputMode(false));
    byId("schedule-command-guided").addEventListener("click", () => setScheduleInputMode(true));
    byId("schedule-editor-definition").addEventListener("change", changeScheduleCommandDefinition);
    byId("schedule-editor-definitions-next").addEventListener("click", () => {
      if (scheduleDefinitionCursor) void loadScheduleEditorDefinitions(undefined, scheduleDefinitionCursor);
    });
    byId("schedule-editor").addEventListener("submit", (event) => {
      event.preventDefault();
      void applyScheduleFromEditor();
    });
    byId("schedule-enable").addEventListener("click", () => openScheduleLifecycle("enable"));
    byId("schedule-disable").addEventListener("click", () => openScheduleLifecycle("disable"));
    byId("schedule-archive").addEventListener("click", () => openScheduleLifecycle("archive"));
    byId("schedule-restore").addEventListener("click", () => openScheduleLifecycle("restore"));
    byId("schedule-lifecycle-confirm").addEventListener("click", () => void submitScheduleLifecycle());
    byId("schedule-filters").addEventListener("submit", (event) => { event.preventDefault(); void loadSchedules(); });
    byId("schedules-next").addEventListener("click", () => void loadSchedules(scheduleListCursor));
    byId("schedules-restart").addEventListener("click", () => void loadSchedules());
    byId("schedule-direct").addEventListener("submit", (event) => {
      event.preventDefault();
      const scheduleId = byId("schedule-direct-id").value;
      if (scheduleId !== "") void loadSchedule(scheduleId);
    });
    void loadSchedules();
    const directScheduleId = new URLSearchParams(location.search).get("scheduleId");
    if (directScheduleId) void loadSchedule(directScheduleId);
  } else if (currentRoute === "run") {
    byId("quick-run-add-argument").addEventListener("click", () => addQuickRunArgument());
    byId("quick-run-timing").addEventListener("change", updateQuickRunTiming);
    updateQuickRunTiming();
    byId("quick-run-form").addEventListener("submit", (event) => {
      event.preventDefault();
      void submitQuickRunIntent();
    });
    byId("quick-run-new").addEventListener("click", startNewQuickRun);
    byId("trigger-form").addEventListener("submit", (event) => {
      event.preventDefault();
      void submitTrigger();
    });
    byId("trigger-next").addEventListener("click", () => {
      if (pendingTriggerIntent?.cursor) void submitTrigger(pendingTriggerIntent.cursor);
    });
    byId("trigger-new").addEventListener("click", startNewTrigger);
    byId("trigger-definitions-next").addEventListener("click", () => void loadRunDefinitions(runDefinitionCursor));
    byId("trigger-definitions-restart").addEventListener("click", () => void loadRunDefinitions());
    void loadRunDefinitions();
  } else {
    byId("definition-direct").addEventListener("submit", (event) => {
      event.preventDefault();
      const definitionId = byId("definition-direct-id").value;
      if (definitionId !== "") void loadDefinition(definitionId);
    });
    byId("definitions-next").addEventListener("click", () => void loadDefinitions(definitionListCursor));
    byId("definitions-restart").addEventListener("click", () => void loadDefinitions());
    byId("definition-readiness-next").addEventListener("click", () => void loadMoreDefinitionReadiness());
    byId("definition-references-next").addEventListener("click", () => void loadMoreDefinitionReferences());
    byId("definition-revisions-next").addEventListener("click", () => void loadMoreDefinitionRevisions());
    byId("definition-create").addEventListener("click", startDefinitionCreation);
    byId("definition-edit-current").addEventListener("click", () => {
      if (selectedDefinitionInspection) fillDefinitionEditor(selectedDefinitionInspection);
    });
    byId("definition-editor").addEventListener("submit", (event) => {
      event.preventDefault();
      void applyDefinition();
    });
    byId("definition-apply-next").addEventListener("click", () => {
      if (pendingDefinitionApply?.cursor) void applyDefinition(pendingDefinitionApply.cursor);
    });
    byId("definition-enable").addEventListener("click", () => openDefinitionLifecycle("enable"));
    byId("definition-disable").addEventListener("click", () => openDefinitionLifecycle("disable"));
    byId("definition-archive").addEventListener("click", () => openDefinitionLifecycle("archive"));
    byId("definition-restore").addEventListener("click", () => openDefinitionLifecycle("restore"));
    byId("definition-lifecycle-confirm").addEventListener("click", () => void submitDefinitionLifecycle());
    byId("definition-lifecycle-next").addEventListener("click", () => {
      if (pendingDefinitionLifecycle?.cursor) void submitDefinitionLifecycle(pendingDefinitionLifecycle.cursor);
    });
    void loadDefinitions();
  }
})();
`;

interface WebAuthority {
  bootstrap: string | undefined;
  session: string | undefined;
}

class CancellationInteractions {
  readonly #jobs = new Map<string, string>();

  bind(interactionId: string, jobId: string): void {
    const existingJobId = this.#jobs.get(interactionId);
    if (existingJobId !== undefined) {
      if (existingJobId !== jobId) {
        throw new QueueDiagnosticError({
          code: "WEB_CANCELLATION_INTENT_CONFLICT",
          message:
            "Cancellation interaction identity is already bound to another Job.",
          evidence: { interactionId, jobId, boundJobId: existingJobId },
          nextAction:
            "Retry the original Job with this interaction identity, or start a new confirmed Cancellation with a new interaction identity.",
        });
      }
      return;
    }
    if (this.#jobs.size >= MAX_CANCELLATION_INTERACTIONS) {
      throw new QueueDiagnosticError({
        code: "WEB_CANCELLATION_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Cancellation interaction.",
        evidence: { maximum: MAX_CANCELLATION_INTERACTIONS },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another Cancellation.",
      });
    }
    this.#jobs.set(interactionId, jobId);
  }
}

type RecoveryAction = "retry" | "release_hold";

interface RecoveryIntent {
  readonly action: RecoveryAction;
  readonly interactionId: string;
  readonly jobId: string;
  readonly acknowledgeDuplicateEffects: boolean;
}

class RecoveryInteractions {
  readonly #intents = new Map<string, RecoveryIntent>();

  bind(intent: RecoveryIntent): void {
    const existing = this.#intents.get(intent.interactionId);
    if (existing !== undefined) {
      if (
        existing.jobId !== intent.jobId ||
        existing.action !== intent.action
      ) {
        throw new QueueDiagnosticError({
          code: "WEB_RECOVERY_INTENT_CONFLICT",
          message:
            "Recovery interaction identity is already bound to another recovery intent.",
          evidence: {
            interactionId: intent.interactionId,
            jobId: intent.jobId,
            action: intent.action,
            boundJobId: existing.jobId,
            boundAction: existing.action,
          },
          nextAction:
            "Retry the original recovery with this interaction identity, or deliberately start a new recovery with a new identity.",
        });
      }
      return;
    }
    if (this.#intents.size >= MAX_RECOVERY_INTERACTIONS) {
      throw new QueueDiagnosticError({
        code: "WEB_RECOVERY_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another recovery interaction.",
        evidence: { maximum: MAX_RECOVERY_INTERACTIONS },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another recovery.",
      });
    }
    this.#intents.set(intent.interactionId, intent);
  }
}

interface TriggerIntent {
  readonly interactionId: string;
  readonly definitionId: string;
  readonly inputDocument: string;
  readonly label?: string;
  readonly cursor?: string;
}

interface TriggerInteraction {
  readonly definitionId: string;
  readonly requestHash: string;
  readonly inputDocumentSha256: string;
  readonly labelSha256: string;
  job?: DurableJob;
}

class TriggerInteractions {
  readonly #interactions = new Map<string, TriggerInteraction>();

  bind(intent: TriggerIntent): TriggerInteraction {
    const inputDocumentSha256 = hashUtf8(intent.inputDocument);
    const labelSha256 =
      intent.label === undefined ? "absent" : hashUtf8(intent.label);
    const requestHash = hashUtf8(
      canonicalJson({
        definitionId: intent.definitionId,
        inputDocumentSha256,
        labelSha256,
      }),
    );
    const existing = this.#interactions.get(intent.interactionId);
    if (existing !== undefined) {
      if (
        existing.definitionId !== intent.definitionId ||
        existing.requestHash !== requestHash
      ) {
        throw new QueueDiagnosticError({
          code: "IDEMPOTENCY_CONFLICT",
          message:
            "Trigger Idempotency identity is already bound to a different browser request.",
          evidence: {
            requestedDefinitionId: intent.definitionId,
            originalDefinitionId: existing.definitionId,
            requestedInputDocumentSha256: inputDocumentSha256,
            originalInputDocumentSha256: existing.inputDocumentSha256,
            requestedLabelSha256: labelSha256,
            originalLabelSha256: existing.labelSha256,
            ...(existing.job === undefined
              ? {}
              : { originalJobId: existing.job.jobId }),
          },
          nextAction:
            "Retry the original Definition, Trigger input, and Label, or explicitly start a new Trigger interaction for changed work.",
        });
      }
      return existing;
    }
    if (this.#interactions.size >= MAX_TRIGGER_INTERACTIONS) {
      throw new QueueDiagnosticError({
        code: "WEB_TRIGGER_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Trigger interaction.",
        evidence: { maximum: MAX_TRIGGER_INTERACTIONS },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another Trigger.",
      });
    }
    const interaction = {
      definitionId: intent.definitionId,
      requestHash,
      inputDocumentSha256,
      labelSha256,
    };
    this.#interactions.set(intent.interactionId, interaction);
    return interaction;
  }
}

type ScheduleLifecycleAction = "enable" | "disable" | "archive" | "restore";

interface ScheduleLifecycleIntent {
  readonly interactionId: string;
  readonly scheduleId: string;
  readonly action: ScheduleLifecycleAction;
}

type ScheduleLifecycleResult =
  | ScheduleEnableResult
  | ScheduleDisableResult
  | ScheduleArchiveResult
  | ScheduleRestoreResult;

interface ScheduleLifecycleInteraction {
  readonly scheduleId: string;
  readonly action: ScheduleLifecycleAction;
  result?: ScheduleLifecycleResult;
  pending?: Promise<ScheduleLifecycleResult>;
}

class ScheduleLifecycleInteractions {
  readonly #intents = new Map<string, ScheduleLifecycleInteraction>();

  bind(intent: ScheduleLifecycleIntent): ScheduleLifecycleInteraction {
    const existing = this.#intents.get(intent.interactionId);
    if (existing !== undefined) {
      if (
        existing.scheduleId !== intent.scheduleId ||
        existing.action !== intent.action
      ) {
        throw new QueueDiagnosticError({
          code: "WEB_SCHEDULE_LIFECYCLE_INTENT_CONFLICT",
          message:
            "Schedule lifecycle interaction identity is already bound to another action or identity.",
          evidence: {
            interactionId: intent.interactionId,
            scheduleId: intent.scheduleId,
            action: intent.action,
            boundScheduleId: existing.scheduleId,
            boundAction: existing.action,
          },
          nextAction:
            "Retry the original unchanged Schedule lifecycle request, or deliberately confirm a new action with a new interaction identity.",
        });
      }
      return existing;
    }
    if (this.#intents.size >= MAX_SCHEDULE_LIFECYCLE_INTERACTIONS) {
      throw new QueueDiagnosticError({
        code: "WEB_SCHEDULE_LIFECYCLE_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Schedule lifecycle interaction.",
        evidence: { maximum: MAX_SCHEDULE_LIFECYCLE_INTERACTIONS },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another Schedule lifecycle action.",
      });
    }
    const interaction = {
      scheduleId: intent.scheduleId,
      action: intent.action,
    };
    this.#intents.set(intent.interactionId, interaction);
    return interaction;
  }
}

interface DefinitionApplyInteraction {
  readonly documentHash: string;
  result?: DefinitionApplyResult;
  pending?: Promise<DefinitionApplyResult>;
}

type DefinitionLifecycleAction = "enable" | "disable" | "archive" | "restore";

interface DefinitionLifecycleIntent {
  readonly interactionId: string;
  readonly definitionId: string;
  readonly action: DefinitionLifecycleAction;
  readonly limit?: number;
  readonly cursor?: string;
}

type DefinitionLifecycleResult =
  | DefinitionEnableResult
  | DefinitionDisableResult
  | DefinitionArchiveResult
  | DefinitionRestoreResult;

interface DefinitionLifecycleInteraction {
  readonly definitionId: string;
  readonly action: DefinitionLifecycleAction;
  readonly limit?: number;
  result?: DefinitionLifecycleResult;
  pending?: Promise<DefinitionLifecycleResult>;
  pendingCursor?: string;
}

class DefinitionLifecycleInteractions {
  readonly #intents = new Map<string, DefinitionLifecycleInteraction>();

  bind(intent: DefinitionLifecycleIntent): DefinitionLifecycleInteraction {
    const existing = this.#intents.get(intent.interactionId);
    if (existing !== undefined) {
      if (
        existing.definitionId !== intent.definitionId ||
        existing.action !== intent.action ||
        existing.limit !== intent.limit
      ) {
        throw new QueueDiagnosticError({
          code: "WEB_DEFINITION_LIFECYCLE_INTENT_CONFLICT",
          message:
            "Definition lifecycle interaction identity is already bound to another action, identity, or archive limit.",
          evidence: {
            interactionId: intent.interactionId,
            definitionId: intent.definitionId,
            action: intent.action,
            boundDefinitionId: existing.definitionId,
            boundAction: existing.action,
          },
          nextAction:
            "Retry the original unchanged Definition lifecycle request, or deliberately confirm a new action with a new interaction identity.",
        });
      }
      return existing;
    }
    if (this.#intents.size >= MAX_DEFINITION_LIFECYCLE_INTERACTIONS) {
      throw new QueueDiagnosticError({
        code: "WEB_DEFINITION_LIFECYCLE_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Definition lifecycle interaction.",
        evidence: { maximum: MAX_DEFINITION_LIFECYCLE_INTERACTIONS },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another Definition lifecycle action.",
      });
    }
    const interaction = {
      definitionId: intent.definitionId,
      action: intent.action,
      ...(intent.limit === undefined ? {} : { limit: intent.limit }),
    };
    this.#intents.set(intent.interactionId, interaction);
    return interaction;
  }
}

class DefinitionApplyInteractions {
  readonly #interactions = new Map<string, DefinitionApplyInteraction>();

  bind(
    interactionId: string,
    document: DefinitionApplyDocument,
  ): DefinitionApplyInteraction {
    const documentHash = canonicalJson(document);
    const existing = this.#interactions.get(interactionId);
    if (existing !== undefined) {
      if (existing.documentHash !== documentHash) {
        throw new QueueDiagnosticError({
          code: "WEB_DEFINITION_APPLY_INTENT_CONFLICT",
          message:
            "Definition apply interaction identity is already bound to different content.",
          evidence: { interactionId },
          nextAction:
            "Retry the original unchanged Definition apply, or deliberately submit changed content with a new browser interaction identity.",
        });
      }
      return existing;
    }
    if (this.#interactions.size >= MAX_DEFINITION_APPLY_INTERACTIONS) {
      throw new QueueDiagnosticError({
        code: "WEB_DEFINITION_APPLY_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Definition apply interaction.",
        evidence: { maximum: MAX_DEFINITION_APPLY_INTERACTIONS },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another Definition apply.",
      });
    }
    const interaction = { documentHash };
    this.#interactions.set(interactionId, interaction);
    return interaction;
  }
}

export interface LocalWebConsoleReady {
  readonly url: string;
}

export interface LocalWebConsoleOptions {
  readonly env: NodeJS.ProcessEnv;
  readonly onReady?: (ready: LocalWebConsoleReady) => void;
  readonly stopSignal?: AbortSignal;
  readonly startStartup?: (
    env: NodeJS.ProcessEnv,
  ) => Promise<StartupStartResult>;
  readonly restartStartup?: (
    env: NodeJS.ProcessEnv,
  ) => Promise<StartupStartResult>;
  readonly stopStartup?: (
    env: NodeJS.ProcessEnv,
    limit: number,
    cursor?: string,
  ) => Promise<StartupStopResult>;
  readonly removeStartup?: (
    env: NodeJS.ProcessEnv,
    limit: number,
    cursor?: string,
  ) => Promise<StartupRemoveResult>;
  readonly observeStartup?: (
    env: NodeJS.ProcessEnv,
    queueStatus: QueueStatus | null,
    queueDiagnostic: QueueDiagnostic | null,
  ) => Promise<StartupStatusResult>;
  readonly readQueueStatus?: (env: NodeJS.ProcessEnv) => Promise<QueueStatus>;
}

type ProjectionPhase = "loading" | "current" | "stale" | "unavailable";
type SynchronizationReason =
  | "initial"
  | "event"
  | "status_refresh"
  | "disconnect"
  | "cursor_expired"
  | "cursor_discontinuity"
  | "source_changed";

interface DashboardProjection {
  readonly phase: ProjectionPhase;
  readonly status: QueueStatus | null;
  readonly synchronization: {
    readonly reason: SynchronizationReason;
    readonly observedAt: string;
    readonly startedAt: string;
    readonly completedAt?: string;
    readonly confirmedCursor?: string;
    readonly pendingCursor?: string;
    readonly sourceOwnerId?: string;
    readonly replayedThroughSequence?: number;
    readonly catchUpLimit?: number;
    readonly catchUpPages?: number;
    readonly availableFromSequence?: number;
    readonly availableThroughSequence?: number;
    readonly resynchronizedFor?: SynchronizationReason;
    readonly resynchronizationStartedAt?: string;
    readonly resynchronizationCompletedAt?: string;
    readonly previousSourceOwnerId?: string;
    readonly diagnostic?: QueueDiagnostic;
    readonly discontinuity?: QueueDiagnostic;
  };
}

type ProjectionSubscriber = (projection: DashboardProjection) => Promise<void>;

function capability(): string {
  return randomBytes(CAPABILITY_BYTES).toString("base64url");
}

function sameSecret(actual: string, expected: string): boolean {
  const actualBytes = Buffer.from(actual, "utf8");
  const expectedBytes = Buffer.from(expected, "utf8");
  return (
    actualBytes.length === expectedBytes.length &&
    timingSafeEqual(actualBytes, expectedBytes)
  );
}

function hasSessionCookie(
  header: string | undefined,
  expected: string,
): boolean {
  if (header === undefined) return false;
  const values = header
    .split(";")
    .map((entry) => entry.trim())
    .filter((entry) => entry.startsWith(`${SESSION_COOKIE}=`))
    .map((entry) => entry.slice(SESSION_COOKIE.length + 1));
  return values.length === 1 && sameSecret(values[0] as string, expected);
}

function securityHeaders(): Readonly<Record<string, string>> {
  return {
    "Cache-Control": "no-store",
    "Content-Security-Policy": CONTENT_SECURITY_POLICY,
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Permissions-Policy":
      "camera=(), display-capture=(), geolocation=(), microphone=(), payment=(), usb=()",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
  };
}

function send(
  request: IncomingMessage,
  response: ServerResponse,
  statusCode: number,
  body: string,
  contentType: string,
  headers: Readonly<Record<string, string>> = {},
): void {
  const bytes = Buffer.from(body, "utf8");
  response.writeHead(statusCode, {
    ...securityHeaders(),
    ...headers,
    "Content-Length": String(bytes.length),
    "Content-Type": contentType,
  });
  response.end(request.method === "HEAD" ? undefined : bytes);
}

function sendEmpty(
  response: ServerResponse,
  statusCode: number,
  headers: Readonly<Record<string, string>> = {},
): void {
  response.writeHead(statusCode, {
    ...securityHeaders(),
    ...headers,
    "Content-Length": "0",
  });
  response.end();
}

function genericUnavailableDiagnostic(): QueueDiagnostic {
  return {
    code: "OMQUEUE_INTERNAL_ERROR",
    message: "OMQueue status is unavailable.",
    evidence: {},
    nextAction:
      "Retry this page, then inspect 'omqueue status' if it persists.",
  };
}

function asDiagnostic(error: unknown): QueueDiagnostic {
  return isQueueDiagnosticError(error)
    ? error.diagnostic
    : genericUnavailableDiagnostic();
}

function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const aborted = (): void => {
      clearTimeout(timer);
      resolve();
    };
    const elapsed = (): void => {
      signal.removeEventListener("abort", aborted);
      resolve();
    };
    const timer = setTimeout(elapsed, milliseconds);
    timer.unref();
    signal.addEventListener("abort", aborted, { once: true });
  });
}

class DashboardObserver {
  readonly #env: NodeJS.ProcessEnv;
  readonly #abortController = new AbortController();
  readonly #subscribers = new Set<ProjectionSubscriber>();
  #resumeForSubscriber: (() => void) | undefined;
  #watch: QueueEventWatchConnection | undefined;
  #running: Promise<void> | undefined;
  #projection: DashboardProjection;

  constructor(env: NodeJS.ProcessEnv) {
    this.#env = env;
    const observedAt = new Date().toISOString();
    this.#projection = {
      phase: "loading",
      status: null,
      synchronization: {
        reason: "initial",
        observedAt,
        startedAt: observedAt,
      },
    };
  }

  subscribe(subscriber: ProjectionSubscriber): () => void {
    let delivery = Promise.resolve();
    const serializedSubscriber: ProjectionSubscriber = (projection) => {
      delivery = delivery.then(() => subscriber(projection));
      return delivery;
    };
    this.#subscribers.add(serializedSubscriber);
    this.#resumeForSubscriber?.();
    this.#resumeForSubscriber = undefined;
    void serializedSubscriber(this.#projection).catch(() => {
      this.#subscribers.delete(serializedSubscriber);
    });
    this.#running ??= this.#run();
    return () => this.#subscribers.delete(serializedSubscriber);
  }

  async stop(): Promise<void> {
    this.#abortController.abort();
    this.#resumeForSubscriber?.();
    this.#resumeForSubscriber = undefined;
    await this.#watch?.close().catch(() => undefined);
    await this.#running?.catch(() => undefined);
  }

  async #waitForSubscriber(): Promise<boolean> {
    if (this.#subscribers.size > 0) return true;
    if (this.#abortController.signal.aborted) return false;
    await new Promise<void>((resolve) => {
      this.#resumeForSubscriber = resolve;
      if (this.#subscribers.size > 0 || this.#abortController.signal.aborted) {
        this.#resumeForSubscriber = undefined;
        resolve();
      }
    });
    return !this.#abortController.signal.aborted;
  }

  async #publish(projection: DashboardProjection): Promise<void> {
    while (await this.#waitForSubscriber()) {
      this.#projection = projection;
      const subscribers = [...this.#subscribers];
      const results = await Promise.allSettled(
        subscribers.map((subscriber) => subscriber(projection)),
      );
      let accepted = false;
      results.forEach((result, index) => {
        if (result.status === "rejected") {
          this.#subscribers.delete(subscribers[index] as ProjectionSubscriber);
        } else {
          accepted = true;
        }
      });
      if (accepted) return;
    }
  }

  async #run(): Promise<void> {
    const signal = this.#abortController.signal;
    let cursor: string | undefined;
    let cursorKind: "catch_up" | "watch" | undefined;
    let status: QueueStatus | null = null;
    let sourceOwnerId: string | undefined;
    let reason: SynchronizationReason = "initial";
    let startedAt = this.#projection.synchronization.startedAt;
    let replayedThroughSequence: number | undefined;
    let discontinuity: QueueDiagnostic | undefined;
    let catchUpPages = 0;
    let availableFromSequence: number | undefined;
    let availableThroughSequence: number | undefined;
    let resynchronizedFor: SynchronizationReason | undefined;
    let resynchronizationStartedAt: string | undefined;
    let resynchronizationCompletedAt: string | undefined;
    let previousSourceOwnerId: string | undefined;

    const synchronizationBounds = (): Readonly<Record<string, unknown>> => ({
      catchUpLimit: 200,
      catchUpPages,
      ...(availableFromSequence === undefined ? {} : { availableFromSequence }),
      ...(availableThroughSequence === undefined
        ? {}
        : { availableThroughSequence }),
      ...(resynchronizedFor === undefined ? {} : { resynchronizedFor }),
      ...(resynchronizationStartedAt === undefined
        ? {}
        : { resynchronizationStartedAt }),
      ...(resynchronizationCompletedAt === undefined
        ? {}
        : { resynchronizationCompletedAt }),
      ...(previousSourceOwnerId === undefined ? {} : { previousSourceOwnerId }),
      ...(discontinuity === undefined ? {} : { discontinuity }),
    });

    while (!signal.aborted) {
      try {
        if (cursorKind !== "watch") {
          let hasMore: boolean;
          catchUpPages = 0;
          do {
            const page = await requestQueueEventCatchUp(this.#env, 200, cursor);
            catchUpPages += 1;
            availableFromSequence = page.availableFromSequence;
            availableThroughSequence = page.availableThroughSequence;
            cursor = page.nextCursor;
            cursorKind = "catch_up";
            hasMore = page.hasMore;
            const lastEvent = page.events.at(-1);
            if (lastEvent !== undefined) {
              replayedThroughSequence = lastEvent.sequence;
            }
          } while (hasMore && !signal.aborted);
          if (signal.aborted) break;
          this.#watch = await openQueueEventWatch(this.#env, cursor);
        } else {
          this.#watch = await openQueueEventWatch(this.#env, cursor);
          for (;;) {
            const replayFrame = await this.#watch.nextFrame();
            if (replayFrame.type === "heartbeat") {
              cursor = replayFrame.confirmedCursor;
              cursorKind = "watch";
              break;
            }
            replayedThroughSequence = replayFrame.event.sequence;
            await this.#publish({
              phase: "stale",
              status,
              synchronization: {
                reason,
                observedAt: new Date().toISOString(),
                startedAt,
                ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
                pendingCursor: replayFrame.cursor,
                ...(sourceOwnerId === undefined ? {} : { sourceOwnerId }),
                replayedThroughSequence,
                ...synchronizationBounds(),
              },
            });
            const replayStatus = await requestQueueStatus(this.#env);
            await this.#publish({
              phase: "stale",
              status: replayStatus,
              synchronization: {
                reason,
                observedAt: new Date().toISOString(),
                startedAt,
                ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
                pendingCursor: replayFrame.cursor,
                sourceOwnerId: replayStatus.daemon.ownerId,
                replayedThroughSequence,
                ...synchronizationBounds(),
              },
            });
            await this.#watch.acknowledge(replayFrame.cursor);
            cursor = replayFrame.cursor;
            cursorKind = "watch";
            status = replayStatus;
          }
        }

        const refreshed = await requestQueueStatus(this.#env);
        if (
          sourceOwnerId !== undefined &&
          refreshed.daemon.ownerId !== sourceOwnerId
        ) {
          reason = "source_changed";
          previousSourceOwnerId = sourceOwnerId;
          startedAt = new Date().toISOString();
        }
        status = refreshed;
        sourceOwnerId = refreshed.daemon.ownerId;
        const synchronizedAt = new Date().toISOString();
        resynchronizedFor = reason;
        resynchronizationStartedAt = startedAt;
        resynchronizationCompletedAt = synchronizedAt;
        await this.#publish({
          phase: "current",
          status,
          synchronization: {
            reason,
            observedAt: synchronizedAt,
            startedAt,
            completedAt: synchronizedAt,
            confirmedCursor: cursor,
            sourceOwnerId,
            ...(replayedThroughSequence === undefined
              ? {}
              : { replayedThroughSequence }),
            ...synchronizationBounds(),
          },
        });
        reason = "event";
        startedAt = synchronizedAt;

        while (!signal.aborted) {
          const frame = await this.#watch.nextFrame();
          if (frame.type === "heartbeat") {
            cursor = frame.confirmedCursor;
            cursorKind = "watch";
            const refreshStartedAt = new Date().toISOString();
            status = await requestQueueStatus(this.#env);
            sourceOwnerId = status.daemon.ownerId;
            const refreshCompletedAt = new Date().toISOString();
            await this.#publish({
              phase: "current",
              status,
              synchronization: {
                reason: "status_refresh",
                observedAt: refreshCompletedAt,
                startedAt: refreshStartedAt,
                completedAt: refreshCompletedAt,
                confirmedCursor: cursor,
                sourceOwnerId,
                ...(replayedThroughSequence === undefined
                  ? {}
                  : { replayedThroughSequence }),
                ...synchronizationBounds(),
              },
            });
            continue;
          }

          const eventStartedAt = new Date().toISOString();
          await this.#publish({
            phase: "stale",
            status,
            synchronization: {
              reason: "event",
              observedAt: eventStartedAt,
              startedAt: eventStartedAt,
              ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
              sourceOwnerId,
              replayedThroughSequence: frame.event.sequence,
              ...synchronizationBounds(),
            },
          });
          const eventStatus = await requestQueueStatus(this.#env);
          await this.#publish({
            phase: "stale",
            status: eventStatus,
            synchronization: {
              reason: "event",
              observedAt: new Date().toISOString(),
              startedAt: eventStartedAt,
              ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
              pendingCursor: frame.cursor,
              sourceOwnerId: eventStatus.daemon.ownerId,
              replayedThroughSequence: frame.event.sequence,
              ...synchronizationBounds(),
            },
          });
          await this.#watch.acknowledge(frame.cursor);
          cursor = frame.cursor;
          cursorKind = "watch";
          status = eventStatus;
          sourceOwnerId = eventStatus.daemon.ownerId;
          const completedAt = new Date().toISOString();
          await this.#publish({
            phase: "current",
            status,
            synchronization: {
              reason: "event",
              observedAt: completedAt,
              startedAt: eventStartedAt,
              completedAt,
              confirmedCursor: cursor,
              sourceOwnerId,
              replayedThroughSequence: frame.event.sequence,
              ...synchronizationBounds(),
            },
          });
        }
      } catch (error) {
        if (signal.aborted) break;
        const diagnostic = asDiagnostic(error);
        const observedAt = new Date().toISOString();
        if (
          diagnostic.code === "EVENT_CURSOR_EXPIRED" ||
          diagnostic.code === "PROTOCOL_CURSOR_STALE" ||
          diagnostic.code === "PROTOCOL_CURSOR_INVALID"
        ) {
          cursor = undefined;
          cursorKind = undefined;
          reason =
            diagnostic.code === "EVENT_CURSOR_EXPIRED"
              ? "cursor_expired"
              : "cursor_discontinuity";
          discontinuity = diagnostic;
        } else {
          reason = "disconnect";
        }
        startedAt = observedAt;
        await this.#publish({
          phase: status === null ? "unavailable" : "stale",
          status,
          synchronization: {
            reason,
            observedAt,
            startedAt,
            ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
            ...(sourceOwnerId === undefined ? {} : { sourceOwnerId }),
            ...(replayedThroughSequence === undefined
              ? {}
              : { replayedThroughSequence }),
            diagnostic,
            ...synchronizationBounds(),
          },
        });
      } finally {
        await this.#watch?.close().catch(() => undefined);
        this.#watch = undefined;
      }
      await delay(WATCH_RECONNECT_MS, signal);
    }
  }
}

function pageDocument(
  basePath: string,
  route: "dashboard" | "run" | "jobs" | "schedules" | "system" | "definitions",
): string {
  const dashboard = route === "dashboard";
  const run = route === "run";
  const schedules = route === "schedules";
  const system = route === "system";
  const definitions = route === "definitions";
  return `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>${dashboard ? "Dashboard" : run ? "Run · Quick Run" : schedules ? "Schedules" : system ? "System" : definitions ? "Advanced Job Definitions" : "Jobs"} — OMQueue</title>
    <link rel="stylesheet" href="${basePath}/style.css">
    <script src="${basePath}/app.js" defer></script>
  </head>
  <body>
    <header class="shell-header">
      <div class="shell-header__inner">
        <p class="brand">OMQueue <span>Operator console</span></p>
        <nav class="primary-nav" aria-label="Primary navigation">
          <a id="dashboard-nav" href="${basePath}/"${dashboard ? ' aria-current="page"' : ""}>Dashboard</a>
          <a id="run-nav" href="${basePath}/run"${run ? ' aria-current="page"' : ""}>Run</a>
          <a id="jobs-nav" href="${basePath}/jobs"${route === "jobs" ? ' aria-current="page"' : ""}>Jobs</a>
          <a id="schedules-nav" href="${basePath}/schedules"${schedules ? ' aria-current="page"' : ""}>Schedules</a>
          <a id="system-nav" href="${basePath}/system"${system ? ' aria-current="page"' : ""}>System</a>
          <span class="advanced-nav"><span>Advanced</span><a id="definitions-nav" href="${basePath}/definitions"${definitions ? ' aria-current="page"' : ""}>Job Definitions</a></span>
        </nav>
      </div>
    </header>
    <main class="page" id="main-content">
      <section id="dashboard-view" class="route-view"${dashboard ? "" : " hidden"}>
      <header class="page-heading">
        <p class="eyebrow">Dashboard</p>
        <h1>Queue overview</h1>
      </header>
      <section id="queue-status" class="status-panel" data-state="loading" aria-labelledby="status-heading" aria-live="polite">
        <p id="status-label" class="status-label">Loading</p>
        <h2 id="status-heading">Synchronizing Queue status</h2>
        <p id="status-summary" class="summary">The console is reading supported Queue state and establishing acknowledged event progress.</p>
        <p class="freshness">Observed <time id="status-observed-at">No observation available</time></p>
        <p class="next-action"><strong>Next:</strong> <span id="status-next">Wait for initial synchronization to complete.</span></p>
      </section>
      <header class="section-heading">
        <h2>What needs attention</h2>
        <p>Recovery, work depth, Dead Letters, and execution capacity stay independent when one observation fails.</p>
      </header>
      <div id="health-dimensions" class="grid" aria-label="Current Queue health dimensions">
        <p class="loading-state" aria-busy="true">Waiting for the first complete supported-state synchronization.</p>
      </div>
      <p id="empty-state" class="empty-state" hidden><strong>No Jobs recorded yet.</strong> Queue status is current; there is nothing to review.</p>
      <header class="section-heading">
        <h2>Recent Jobs</h2>
        <p>Compact Queue summaries only; select the Jobs page to filter, page, and inspect one Job.</p>
        <p class="dimension-freshness">Observed <time id="recent-jobs-observed-at">No observation available</time></p>
      </header>
      <p id="recent-jobs-error" class="notice" data-tone="danger" hidden></p>
      <p id="recent-jobs-empty" class="empty-state" hidden>No recent Jobs match this bounded view.</p>
      <ul id="recent-jobs-list" class="jobs-list" aria-label="Recent Jobs"></ul>
      <p><a class="button" href="${basePath}/jobs">Browse and filter Jobs</a></p>
      <details class="evidence">
        <summary>Recent Job pagination evidence</summary>
        <div class="evidence__body"><pre id="recent-jobs-evidence" class="technical-evidence" tabindex="0">Waiting for recent Jobs.</pre></div>
      </details>
      <header class="section-heading">
        <h2>Schedules</h2>
        <p>Bounded canonical timing and lifecycle evidence; no per-row inspection or browser next-fire prediction.</p>
        <p class="dimension-freshness">Observed <time id="recent-schedules-observed-at">No observation available</time></p>
      </header>
      <p id="recent-schedules-error" class="notice" data-tone="danger" hidden></p>
      <p id="recent-schedules-empty" class="empty-state" hidden><strong>No discoverable Schedules.</strong> Archived identities remain available by direct inspection.</p>
      <ul id="recent-schedules-list" class="schedules-list" aria-label="Dashboard Schedules"></ul>
      <p><a class="button" href="${basePath}/schedules">Browse and inspect Schedules</a></p>
      <details class="evidence"><summary>Schedule pagination evidence</summary><div class="evidence__body"><pre id="recent-schedules-evidence" class="technical-evidence" tabindex="0">Waiting for bounded Schedule evidence.</pre></div></details>
      <details class="evidence">
        <summary>Technical evidence, freshness, and resynchronization</summary>
        <div class="evidence__body">
          <p>Complete Queue identities, exact timestamps, diagnostic codes, event cursor evidence, and next actions are preserved below for inspection and copying.</p>
          <pre id="technical-evidence" class="technical-evidence" tabindex="0" aria-label="Complete Queue Dashboard evidence"><code>{
  "phase": "loading",
  "status": null
}</code></pre>
        </div>
      </details>
      </section>

      <section id="run-view" class="route-view"${run ? "" : " hidden"} aria-labelledby="run-heading">
        <header class="page-heading">
          <p class="eyebrow">Run</p>
          <h1 id="run-heading">Run a command</h1>
          <p>Run one structured, non-interactive command now without waiting for execution, or schedule it durably for later.</p>
        </header>
        <section class="status-panel" data-state="current" aria-labelledby="quick-run-purpose">
          <p class="status-label">Quick Run</p>
          <h2 id="quick-run-purpose">Choose the command and when it runs</h2>
          <p class="summary">Choose the executable and literal arguments separately. OMQueue never evaluates shell text or applies an executable-name denylist.</p>
          <p class="next-action"><strong>Next:</strong> Enter the command task. Managed Definition provisioning stays inspectable after acceptance or failure.</p>
        </section>
        <section class="panel run-lane quick-run-lane" aria-labelledby="quick-run-form-heading">
          <h2 id="quick-run-form-heading">Command task</h2>
          <form id="quick-run-form" class="run-form" novalidate>
            <fieldset id="quick-run-fields" class="editor-section"><legend>Command and timing</legend>
            <div class="field"><label for="quick-run-executable">Target executable</label><input id="quick-run-executable" required autocomplete="off" placeholder="/usr/bin/printf"><p class="field-help">One opaque executable value. No shell expression is synthesized.</p></div>
            <fieldset class="editor-section"><legend>Literal arguments</legend><div id="quick-run-argv" class="argv-fields"></div><p id="quick-run-argv-empty" class="empty-state">No arguments. Add fields only for arguments the executable should receive.</p><button id="quick-run-add-argument" class="button button--quiet" type="button">Add literal argument</button></fieldset>
            <div class="field"><label for="quick-run-cwd">Absolute working directory</label><input id="quick-run-cwd" required autocomplete="off" placeholder="/Users/me/project"></div>
            <div class="field"><label for="quick-run-stdin">Standard input <span aria-hidden="true">(optional)</span></label><textarea id="quick-run-stdin" spellcheck="false" aria-describedby="quick-run-stdin-help"></textarea><p id="quick-run-stdin-help" class="field-help"><strong>Standard input becomes durable Queue data. Do not enter Secrets.</strong> Quick Run accepts UTF-8 text only, not binary or interactive input.</p></div>
            <div class="field"><label for="quick-run-label">Label <span aria-hidden="true">(optional)</span></label><input id="quick-run-label" autocomplete="off"><p class="field-help">Labels the immediate Job or durable Schedule for presentation only; it never selects or changes execution.</p></div>
            <div class="field"><label for="quick-run-concurrency">Fixed Concurrency key <span aria-hidden="true">(optional)</span></label><input id="quick-run-concurrency" autocomplete="off"><p class="field-help">Jobs with the same exact fixed key do not run overlapping Attempts.</p></div>
            <fieldset class="editor-section"><legend>When should it run?</legend>
              <div class="field"><label for="quick-run-timing">Timing</label><select id="quick-run-timing"><option value="now">Now</option><option value="at">Once at an exact instant</option><option value="relative">Once after a relative delay</option><option value="cron">Repeatedly by cron</option></select></div>
              <div id="quick-run-at-field" class="field" hidden><label for="quick-run-at">Exact ISO instant</label><input id="quick-run-at" autocomplete="off" placeholder="2030-01-15T14:30:00Z"><p class="field-help">Minute resolution with an explicit offset.</p></div>
              <div id="quick-run-relative-field" class="field" hidden><label for="quick-run-delay">Positive delay</label><div class="argv-row"><input id="quick-run-delay" inputmode="decimal" autocomplete="off" placeholder="15"><select id="quick-run-delay-unit" aria-label="Relative delay unit"><option value="minutes">minutes</option><option value="hours">hours</option><option value="days">days</option></select></div><p class="field-help">Strict decimal delay; OMQueue rounds upward once and asks you to confirm the visible future whole-minute UTC instant.</p></div>
              <p id="quick-run-preview" class="notice" data-tone="current" role="status" hidden>Canonical submission instant: <time id="quick-run-preview-time"></time> UTC. Confirm to create the Schedule; it will not run early.</p>
              <div id="quick-run-cron-field" class="field" hidden><label for="quick-run-cron">Numeric five-field cron</label><input id="quick-run-cron" autocomplete="off" placeholder="0 9 * * 1-5"><p class="field-help">No seconds, names, aliases, natural language, or browser next-fire prediction.</p></div>
              <div id="quick-run-schedule-options" hidden><div class="field"><label for="quick-run-zone">IANA time zone</label><input id="quick-run-zone" value="UTC" autocomplete="off" placeholder="America/Sao_Paulo"></div><div class="field"><label for="quick-run-late-policy">Late policy</label><select id="quick-run-late-policy"><option value="skip">Skip missed Occurrences</option><option value="fire_once">Fire once for the newest missed Occurrence</option></select></div><label class="checkbox-row"><input id="quick-run-enable" type="checkbox" checked> Enable after durable apply</label><p class="field-help">Apply happens first. If enablement fails, the disabled Schedule identity, revision, exact diagnostic, and repair action remain visible. Finite repeated one-time batches are unavailable.</p></div>
            </fieldset>
            </fieldset>
            <p id="quick-run-bound" class="field-help" role="status" hidden></p>
            <div class="actions"><button id="quick-run-submit" class="button" type="submit">Run command</button><button id="quick-run-new" class="button button--quiet" type="button" hidden>Start another Quick Run</button></div>
          </form>
          <p id="quick-run-error" class="notice" data-tone="danger" role="alert" tabindex="-1" hidden></p>
          <p id="quick-run-result" class="notice" role="status" tabindex="-1" hidden></p>
          <a id="quick-run-destination" class="button" hidden></a>
          <details class="evidence"><summary>Managed Definition, Schedule or Job, and interaction evidence</summary><div class="evidence__body"><p>Complete Definition, Schedule, and Job identities; immutable and current revisions; status; readiness; fixed limits; Retry; no-timeout; Concurrency key; timing conversion; diagnostics; and interaction identity remain inspectable and copyable.</p><pre id="quick-run-evidence" class="technical-evidence" tabindex="0">No Quick Run interaction yet.</pre></div></details>
        </section>
        <details class="evidence advanced-run-lane">
          <summary>Advanced: Trigger an existing Job Definition</summary>
          <div class="evidence__body">
        <p class="freshness">Enabled Definitions observed <time id="run-definitions-observed-at">No observation available</time></p>
        <section class="status-panel" data-state="current" aria-labelledby="trigger-purpose">
          <p class="status-label">Trigger Definition</p>
          <h2 id="trigger-purpose">Run validated reusable work</h2>
          <p class="summary">OMQueue validates your JSON against the selected current immutable revision. It never changes the fixed executable, evaluates shell text, or rewrites your input.</p>
          <p class="next-action"><strong>Next:</strong> Choose one enabled Definition and enter the JSON value it expects.</p>
        </section>
        <section class="panel run-lane" aria-labelledby="trigger-form-heading">
          <h2 id="trigger-form-heading">Submit one asynchronous Job</h2>
          <p>A successful submission returns the durable Job identity and initial state immediately. Execution continues independently.</p>
          <p id="trigger-definition-loading" class="loading-state" aria-busy="true">Loading enabled Job Definitions.</p>
          <p id="trigger-definition-error" class="notice" data-tone="danger" role="alert" hidden></p>
          <p id="trigger-definition-empty" class="empty-state" hidden><strong>No enabled Definitions on this bounded page.</strong> Enable a ready Definition in Advanced, or continue canonical discovery when another page is available.</p>
          <form id="trigger-form" class="run-form" novalidate>
            <div class="field"><label for="trigger-definition">Enabled Job Definition</label><select id="trigger-definition" required aria-describedby="trigger-definition-help" disabled></select><p id="trigger-definition-help" class="field-help">The complete stable identity selects the effect; presentation text never does.</p></div>
            <div class="field"><label for="trigger-input">Trigger input (JSON)</label><textarea id="trigger-input" required spellcheck="false" aria-describedby="trigger-input-help">{}</textarea><p id="trigger-input-help" class="field-help">Enter exactly one JSON value. Validation never coerces types, inserts defaults, removes fields, or rewrites this editor.</p><p id="trigger-input-error" class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <div class="field"><label for="trigger-label">Job Label <span aria-hidden="true">(optional)</span></label><input id="trigger-label" autocomplete="off" aria-describedby="trigger-label-help"><p id="trigger-label-help" class="field-help">Up to 256 UTF-8 bytes of nonblank text, preserved exactly. A Label does not select or alter execution.</p><p id="trigger-label-error" class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <p><strong>This lane submits only validated Trigger input.</strong> It cannot edit the Definition command or forward arbitrary Queue operations.</p>
            <div class="actions"><button id="trigger-submit" class="button" type="submit" disabled>Trigger Job</button><button id="trigger-next" class="button button--quiet" type="button" hidden>Next validation findings</button><button id="trigger-new" class="button button--quiet" type="button" hidden>Start a new Trigger</button></div>
          </form>
          <p id="trigger-result" class="notice" role="status" tabindex="-1" hidden></p>
          <ul id="trigger-findings" class="finding-list trigger-findings" aria-label="Trigger input validation findings"></ul>
          <div class="pagination"><p>Enabled selection follows bounded canonical Definition discovery.</p><div class="actions"><button id="trigger-definitions-restart" class="button button--quiet" type="button">Restart enabled discovery</button><button id="trigger-definitions-next" class="button" type="button" disabled>Next Definition page</button></div></div>
          <details class="evidence"><summary>Enabled Definition selection and continuation evidence</summary><div class="evidence__body"><p>Stable identities, current revisions, status, freshness, opaque continuation, and exact next action remain copyable.</p><pre id="trigger-definition-evidence" class="technical-evidence" tabindex="0">Waiting for enabled Definition discovery.</pre></div></details>
          <details class="evidence"><summary>Trigger Idempotency, revision, validation, and Job evidence</summary><div class="evidence__body"><p>The interaction-stable Idempotency identity, captured Definition revision, exact diagnostic paths, codes, evidence, cursor, next actions, and durable Job result remain inspectable and copyable.</p><pre id="trigger-evidence" class="technical-evidence" tabindex="0">No Trigger interaction yet.</pre></div></details>
        </section>
          </div>
        </details>
      </section>

      <section id="jobs-view" class="route-view"${route === "jobs" ? "" : " hidden"} aria-labelledby="jobs-heading">
        <header class="page-heading">
          <p class="eyebrow">Jobs</p>
          <h1 id="jobs-heading">Browse Jobs</h1>
          <p>Scan recent work, preserve exact Queue filters and continuation, then inspect one immutable Job.</p>
          <p class="freshness">Observed <time id="jobs-observed-at">No observation available</time></p>
        </header>
        <form id="job-filters" class="panel jobs-toolbar">
          <div class="field"><label for="label-filter">Exact Label</label><input id="label-filter" name="label" autocomplete="off" placeholder="Morning report"></div>
          <div class="field"><label for="concurrency-filter">Exact Concurrency key</label><input id="concurrency-filter" name="concurrencyKey" autocomplete="off" placeholder="reports"></div>
          <div class="actions"><button class="button" type="submit">Apply filters</button><button id="jobs-restart" class="button button--quiet" type="button">Restart from newest</button></div>
          <fieldset class="state-filters"><legend class="filter-legend">Public state (any selected state matches)</legend><div class="state-filter-options">
            <label><input type="checkbox" name="state" value="queued"> queued</label>
            <label><input type="checkbox" name="state" value="running"> running</label>
            <label><input type="checkbox" name="state" value="retry_wait"> retry wait</label>
            <label><input type="checkbox" name="state" value="succeeded"> succeeded</label>
            <label><input type="checkbox" name="state" value="failed"> failed</label>
            <label><input type="checkbox" name="state" value="cancel_requested"> cancel requested</label>
            <label><input type="checkbox" name="state" value="cancelled"> cancelled</label>
            <label><input type="checkbox" name="state" value="unknown"> unknown</label>
          </div></fieldset>
        </form>
        <p id="jobs-loading" class="loading-state" aria-busy="true">Loading a bounded Job page.</p>
        <p id="jobs-error" class="notice" data-tone="danger" role="alert" hidden></p>
        <p id="jobs-empty" class="empty-state" hidden><strong>No matching Jobs.</strong> Change an exact filter or restart from the newest page.</p>
        <ul id="jobs-list" class="jobs-list" aria-label="Filtered Jobs"></ul>
        <div class="pagination"><p id="jobs-page-status">No page loaded</p><button id="jobs-next" class="button" type="button" disabled>Next older page</button></div>
        <details class="evidence">
          <summary>Exact filters and pagination evidence</summary>
          <div class="evidence__body"><p>The server-issued continuation and exact next action remain copyable here.</p><pre id="jobs-page-evidence" class="technical-evidence" tabindex="0">Waiting for a bounded Job page.</pre></div>
        </details>
        <article id="job-detail" class="panel job-detail" tabindex="-1" hidden aria-labelledby="job-detail-title">
          <header class="detail-heading"><div><p class="eyebrow">Selected Job</p><h2 id="job-detail-title">Select a Job</h2><p id="job-detail-summary"></p></div><p class="freshness">Observed <time id="job-detail-observed-at">No observation available</time></p></header>
          <p class="next-action"><strong>Next:</strong> <span id="job-detail-action">Select one stable Job identity.</span></p>
          <section id="cancel-action" class="cancel-action" hidden aria-labelledby="cancel-action-heading">
            <h3 id="cancel-action-heading">Stop this Job</h3>
            <p>Cancellation is available only while this Job is waiting or active. Waiting work stops immediately; active work requires confirmed process-tree termination.</p>
            <p><strong>Cancellation does not roll back completed, filesystem, network, remote, escaped, or other external effects.</strong></p>
            <button id="cancel-open" class="button button--danger" type="button" hidden>Cancel Job</button>
          </section>
          <p id="cancel-result" class="notice" role="status" tabindex="-1" hidden></p>
          <details class="evidence"><summary>Cancellation intent, diagnostic, and refreshed evidence</summary><div class="evidence__body"><p>Complete interaction and stable Job identities, exact Queue diagnostics, timestamps, and refreshed inspection remain copyable here.</p><pre id="cancel-evidence" class="technical-evidence" tabindex="0">No Cancellation requested from this selected Job view.</pre></div></details>
          <dialog id="cancel-dialog" class="cancel-dialog" aria-labelledby="cancel-dialog-title">
            <div class="cancel-dialog__body">
              <p class="eyebrow">Guarded Job action</p>
              <h2 id="cancel-dialog-title">Cancel this Job?</h2>
              <p id="cancel-behavior"></p>
              <p class="cancel-warning"><strong>This does not roll back completed or external effects.</strong> Filesystem, network, remote, escaped, and other effects may remain.</p>
              <p>Complete Job identity: <code id="cancel-job-identity" class="copyable"></code></p>
              <div class="actions"><form method="dialog"><button class="button button--quiet" type="submit">Keep Job</button></form><button id="cancel-confirm" class="button button--danger" type="button">Request Cancellation</button></div>
            </div>
          </dialog>
          <section id="recovery-action" class="recovery-action" hidden aria-labelledby="recovery-action-heading">
            <p class="eyebrow">Recovery choices</p>
            <h3 id="recovery-action-heading">Choose what should happen next</h3>
            <p id="recovery-introduction"></p>
            <div class="recovery-choices">
              <section id="recovery-retry-choice" class="recovery-choice">
                <h4>Retry the same execution</h4>
                <p>Add one Attempt from this Job's immutable snapshot. This does not reset automatic Retry or use the current Definition.</p>
                <p><strong>This can repeat external effects from the previous Attempt.</strong></p>
                <button id="recovery-retry-open" class="button" type="button">Retry this execution</button>
              </section>
              <section id="recovery-release-choice" class="recovery-choice">
                <h4>Release uncertainty without retrying</h4>
                <p>Free the Execution hold without starting an Attempt. The Job and prior Attempt stay unknown.</p>
                <p><strong>This can allow work to overlap effects that may still exist.</strong></p>
                <button id="recovery-release-open" class="button button--quiet" type="button">Release the hold</button>
              </section>
            </div>
          </section>
          <p id="recovery-result" class="notice" role="status" tabindex="-1" hidden></p>
          <details class="evidence"><summary>Recovery identity, diagnostic, and refreshed evidence</summary><div class="evidence__body"><p>Complete Recovery, Job, Attempt, and Execution-hold identities, exact Queue diagnostics, timestamps, and refreshed inspection remain copyable here.</p><pre id="recovery-evidence" class="technical-evidence" tabindex="0">No recovery requested from this selected Job view.</pre></div></details>
          <dialog id="recovery-dialog" class="recovery-dialog" aria-labelledby="recovery-dialog-title">
            <div class="recovery-dialog__body">
              <p class="eyebrow">Guarded recovery action</p>
              <h2 id="recovery-dialog-title">Confirm recovery</h2>
              <p id="recovery-dialog-summary"></p>
              <p id="recovery-warning" class="recovery-warning"></p>
              <label id="recovery-acknowledgement" class="acknowledgement"><input id="recovery-ack" type="checkbox"> <span>I acknowledge that external effects may be duplicated.</span></label>
              <p>Complete Job identity: <code id="recovery-job-identity" class="copyable"></code></p>
              <div class="actions"><form method="dialog"><button class="button button--quiet" type="submit">Keep current evidence</button></form><button id="recovery-confirm" class="button" type="button">Confirm recovery</button></div>
            </div>
          </dialog>
          <h3>Immutable snapshot</h3><div id="job-snapshot" class="detail-grid"></div>
          <h3 class="section-heading">Attempt history</h3><p id="no-attempts" class="empty-state" hidden>No Attempts have been persisted for this Job.</p><div id="attempt-history" class="attempt-list"></div>
          <section id="output-observer" class="detail-card output-observer" data-state="idle" aria-labelledby="output-state">
            <p class="eyebrow">Live evidence</p><h3 id="output-state">Ready to follow Output</h3>
            <p id="output-summary">Start one observation at the latest Attempt visible now. Older Attempts will be skipped.</p>
            <div class="actions"><button id="output-start" class="button" type="button">Start observation</button><button id="output-stop" class="button button--quiet" type="button" disabled>Stop observation</button></div>
            <p class="next-action"><strong>Next:</strong> <span id="output-next">Start observation when you are ready. Queue work is never changed by this view.</span></p>
            <div class="output-context"><p id="output-attempt-context">No Attempt selected by an observation.</p><p>stdout and stderr are independent; their display position does not claim cross-stream ordering.</p></div>
            <div class="output-panes">
              <section class="output-pane" aria-labelledby="stdout-heading"><h3 id="stdout-heading">Standard output (stdout)</h3><p id="output-stdout-cursor" class="dimension-freshness">0 bytes observed</p><pre id="output-stdout" class="output-pane__content" tabindex="0" aria-label="Followed standard output bytes">No bytes observed yet.</pre></section>
              <section class="output-pane" aria-labelledby="stderr-heading"><h3 id="stderr-heading">Standard error (stderr)</h3><p id="output-stderr-cursor" class="dimension-freshness">0 bytes observed</p><pre id="output-stderr" class="output-pane__content" tabindex="0" aria-label="Followed standard error bytes">No bytes observed yet.</pre></section>
            </div>
            <details class="evidence"><summary>Output byte, artifact, range, encoding, and terminal evidence</summary><div class="evidence__body"><p>Each pane keeps its own byte cursor. Payloads remain explicitly tagged UTF-8 or Base64 and are inserted only as text.</p><pre id="output-follow-evidence" class="technical-evidence" tabindex="0">No observation started.</pre></div></details>
          </section>
          <details class="evidence"><summary>Complete Job, recovery, revision, and artifact evidence</summary><div class="evidence__body"><p>The complete supported <code>job inspect</code> response remains escaped, inspectable, and copyable.</p><pre id="job-detail-evidence" class="technical-evidence" tabindex="0">Select a Job to load inspection evidence.</pre></div></details>
        </article>
      </section>

      <section id="schedules-view" class="route-view"${schedules ? "" : " hidden"} aria-labelledby="schedules-heading">
        <header class="page-heading">
          <p class="eyebrow">Schedules</p>
          <h1 id="schedules-heading">See what runs later</h1>
          <p>Select existing work to edit its time, name, or supported Quick Run command. Past executions keep what actually ran.</p>
          <p><button id="schedule-create" class="button" type="button">Create a Schedule</button></p>
          <p class="freshness">Observed <time id="schedules-observed-at">No observation available</time></p>
        </header>
        <form id="schedule-editor" class="panel definition-editor" aria-labelledby="schedule-editor-heading" novalidate hidden>
          <header class="detail-heading"><div><h2 id="schedule-editor-heading" tabindex="-1">Create a Schedule</h2><p>Changes affect future scheduled work. Already accepted Jobs and past executions are unchanged.</p></div></header>
          <div class="field"><label for="schedule-editor-label">Name (Label, optional)</label><input id="schedule-editor-label" autocomplete="off"><p class="field-help">Leave empty for no name. Names are presentation text, not identities.</p><p id="schedule-editor-label-note" class="field-help" hidden>Line breaks in the original Label are not shown by this field. They stay unchanged unless you edit the name.</p><p id="schedule-editor-label-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
          <fieldset class="editor-section"><legend>When it should run</legend><div class="editor-fields">
            <div class="field"><label for="schedule-editor-mode">Timing mode</label><select id="schedule-editor-mode"><option value="at">Exact one-time instant</option><option value="relative">Relative delay</option><option value="cron">Recurring numeric cron</option></select><p class="field-help">Relative convenience is converted once and visibly rounded upward; the Queue receives only an exact instant.</p></div>
            <div class="field"><label for="schedule-editor-zone">IANA time zone</label><input id="schedule-editor-zone" value="UTC" autocomplete="off" spellcheck="false" placeholder="America/Sao_Paulo"><p class="field-help">Required explicitly. Cron daylight-saving behavior remains Queue-owned.</p><p id="schedule-editor-zone-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <div id="schedule-editor-at-fields" class="field field--wide"><label for="schedule-editor-at">Exact one-time instant</label><input id="schedule-editor-at" autocomplete="off" spellcheck="false" placeholder="2030-06-15T09:30:00-03:00"><p class="field-help">ISO 8601 with <code>Z</code> or a numeric offset, aligned to a whole minute.</p><p id="schedule-editor-at-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <div id="schedule-editor-relative-fields" class="field field--wide" hidden><label for="schedule-editor-delay">Positive relative delay</label><div class="actions"><input id="schedule-editor-delay" inputmode="decimal" autocomplete="off" placeholder="90"><select id="schedule-editor-delay-unit" aria-label="Relative delay unit"><option value="minutes">minutes</option><option value="hours">hours</option><option value="days">days</option></select></div><p class="field-help">Strict positive decimal plus unit. Natural-language dates are rejected; conversion rounds upward so it never runs early.</p><p id="schedule-editor-delay-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <div id="schedule-editor-cron-fields" class="field field--wide" hidden><label for="schedule-editor-cron">Five-field numeric cron</label><input id="schedule-editor-cron" value="0 9 * * 1-5" autocomplete="off" spellcheck="false"><p class="field-help">Minute, hour, day of month, month, day of week. Numeric wildcards, lists, ranges, and steps only; no seconds or names.</p><p id="schedule-editor-cron-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
          </div></fieldset>
          <section class="editor-section" aria-labelledby="schedule-command-heading">
            <h3 id="schedule-command-heading">Scheduled command</h3>
            <p id="schedule-command-mode" class="field-help" role="status"></p>
            <div id="schedule-command-fields" hidden>
              <div class="field"><label for="schedule-command-executable">Target executable</label><input id="schedule-command-executable" autocomplete="off" spellcheck="false"></div>
              <fieldset class="editor-section"><legend>Literal arguments</legend><p class="field-help">Each field is one argument, including an empty field. No shell, tilde or variable expansion. Line feeds are literal.</p><div id="schedule-command-argv" class="argv-fields"></div><button id="schedule-command-add" class="button button--quiet" type="button">Add literal argument</button></fieldset>
              <div class="field"><label for="schedule-command-cwd">Absolute working directory</label><input id="schedule-command-cwd" autocomplete="off" spellcheck="false"></div>
              <label class="checkbox-row"><input id="schedule-command-stdin-present" type="checkbox"> Supply standard input (including empty text)</label>
              <div class="field"><label for="schedule-command-stdin">UTF-8 standard input</label><textarea id="schedule-command-stdin" spellcheck="false"></textarea><p class="field-help">Unchecked means absent; checked with no text means an explicit empty string. Input becomes durable Queue data: do not enter Secrets. No binary or interactive input, environment map or application forwarding.</p></div>
            </div>
            <p id="schedule-command-error" class="field-help" data-tone="danger" role="alert" tabindex="-1" hidden></p>
            <div class="actions"><button id="schedule-command-raw" class="button button--quiet" type="button" hidden>Edit exact JSON</button><button id="schedule-command-guided" class="button button--quiet" type="button" hidden>Use command fields</button></div>
          </section>
          <details id="schedule-editor-advanced" class="evidence"><summary>Advanced: execution and missed times</summary><div class="evidence__body editor-fields">
            <div class="field field--wide"><label for="schedule-editor-definition">Enabled Job Definition</label><select id="schedule-editor-definition" required disabled></select><p class="field-help">The current Definition is preserved unless you select another. Its fixed command is not editable here.</p><p id="schedule-editor-definition-empty" class="empty-state">Loading enabled Definitions.</p><p><button id="schedule-editor-definitions-next" class="button button--quiet" type="button" hidden>Load more enabled Definitions</button></p><p id="schedule-editor-definition-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <div class="field field--wide"><label for="schedule-editor-input">Trigger input (exact JSON)</label><textarea id="schedule-editor-input" required spellcheck="false">{}</textarea><p class="field-help">Preserved unless you edit it. OMQueue does not interpret application-specific fields.</p><p id="schedule-editor-input-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <div class="field"><label for="schedule-editor-late-policy">Late policy</label><select id="schedule-editor-late-policy"><option value="skip">Skip missed times</option><option value="fire_once">Fire once for newest missed time</option></select><p class="field-help">What happens after downtime; unchanged unless you edit it.</p></div>
          </div></details>
          <details class="evidence"><summary>Technical details</summary><div class="evidence__body editor-fields">
            <div class="field"><label for="schedule-editor-id">Schedule identity</label><input id="schedule-editor-id" readonly autocomplete="off"><p class="field-help">Filled automatically when this Schedule is created or selected.</p><p id="schedule-editor-id-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
            <div class="field"><label for="schedule-editor-base">Base revision</label><input id="schedule-editor-base" readonly><p class="field-help">Managed automatically to protect against overwriting another edit. History remains inspectable.</p><p id="schedule-editor-base-error" data-schedule-editor-error class="field-help" data-tone="danger" role="alert" hidden></p></div>
          </div></details>
          <section id="schedule-editor-enable-choice" class="notice" data-tone="warning"><label class="acknowledgement"><input id="schedule-editor-enable" type="checkbox"> <span><strong>After apply succeeds, separately enable future Occurrences.</strong> Enablement freshly checks the Definition and Trigger input. Failure leaves the applied Schedule durably disabled; it is never rolled back.</span></label></section>
          <div class="actions"><button id="schedule-editor-submit" class="button" type="submit">Create Schedule</button></div>
          <p id="schedule-editor-result" class="notice" role="status" tabindex="-1" hidden></p>
          <ul id="schedule-editor-findings" class="finding-list editor-diagnostics" aria-label="Schedule editor diagnostics"></ul>
          <details class="evidence"><summary>Interaction, conversion, revision, diagnostics, and partial outcome evidence</summary><div class="evidence__body"><p>Complete stable identities, revisions, exact converted instant, diagnostic codes, paths, timestamps, and repair actions remain escaped and copyable.</p><pre id="schedule-editor-evidence" class="technical-evidence" tabindex="0">No Schedule apply submitted yet.</pre></div></details>
        </form>
        <form id="schedule-filters" class="panel schedules-toolbar">
          <div class="field"><label for="schedule-label-filter">Exact Label</label><input id="schedule-label-filter" autocomplete="off" placeholder="Morning report"><p class="field-help">Exact and case-sensitive; duplicate Labels keep distinct identities.</p></div>
          <fieldset class="state-filters"><legend class="filter-legend">Status (any selected status matches)</legend><div class="state-filter-options">
            <label><input type="checkbox" name="schedule-status" value="enabled"> enabled</label>
            <label><input type="checkbox" name="schedule-status" value="disabled"> disabled</label>
            <label><input type="checkbox" name="schedule-status" value="completed"> completed</label>
          </div></fieldset>
          <div class="actions"><button class="button" type="submit">Apply filters</button><button id="schedules-restart" class="button button--quiet" type="button">Restart discovery</button></div>
        </form>
        <details class="evidence"><summary>Advanced: find by identity</summary><div class="evidence__body">
          <form id="schedule-direct" class="schedules-toolbar">
            <div class="field"><label for="schedule-direct-id">Inspect a stable identity directly</label><input id="schedule-direct-id" autocomplete="off" placeholder="Complete Schedule identity"><p class="field-help">Includes archived Schedules excluded from normal discovery.</p></div>
            <div class="actions"><button class="button" type="submit">Inspect identity</button></div>
          </form>
        </div></details>
        <p id="schedules-loading" class="loading-state" aria-busy="true">Loading a bounded Schedule page.</p>
        <p id="schedules-error" class="notice" data-tone="danger" role="alert" hidden></p>
        <p id="schedules-empty" class="empty-state" hidden><strong>No matching Schedules.</strong> Change an exact filter or inspect a known archived identity.</p>
        <ul id="schedules-list" class="schedules-list" aria-label="Filtered Schedules"></ul>
        <div class="pagination"><p id="schedules-page-status">No page loaded</p><button id="schedules-next" class="button" type="button" disabled>Next Schedule page</button></div>
        <details class="evidence"><summary>Exact filters and opaque continuation evidence</summary><div class="evidence__body"><p>The server-issued cursor and exact continuation action remain copyable; the browser does not construct or interpret them.</p><pre id="schedules-page-evidence" class="technical-evidence" tabindex="0">Waiting for bounded Schedule discovery.</pre></div></details>
        <article id="schedule-detail" class="panel schedule-detail" tabindex="-1" hidden aria-labelledby="schedule-detail-title">
          <header class="detail-heading"><div><p class="eyebrow">Selected Schedule</p><h2 id="schedule-detail-title">Select a Schedule</h2><p id="schedule-detail-summary"></p></div><p class="freshness">Observed <time id="schedule-detail-observed-at">No observation available</time></p></header>
          <p><button id="schedule-edit-current" class="button" type="button" hidden>Edit schedule</button></p>
          <p class="next-action"><strong>Next:</strong> <span id="schedule-detail-action">Select one stable Schedule identity.</span></p>
          <section id="schedule-lifecycle" class="schedule-lifecycle" aria-labelledby="schedule-lifecycle-heading" hidden>
            <p class="eyebrow">Future Occurrence administration</p>
            <h3 id="schedule-lifecycle-heading">Choose what may happen later</h3>
            <p id="schedule-lifecycle-summary"></p>
            <p><strong>Schedule status never Cancels or rewrites an accepted Job or Execution hold.</strong> Use separate Job Cancellation when intended; neither action rolls back completed or external effects.</p>
            <div class="actions schedule-lifecycle__actions">
              <button id="schedule-enable" class="button" type="button" hidden>Enable future Occurrences</button>
              <button id="schedule-disable" class="button" type="button" hidden>Disable future Occurrences</button>
              <button id="schedule-archive" class="button button--danger" type="button" hidden>Archive Schedule</button>
              <button id="schedule-restore" class="button" type="button" hidden>Restore as disabled</button>
            </div>
          </section>
          <p id="schedule-lifecycle-result" class="notice" role="status" tabindex="-1" hidden></p>
          <ul id="schedule-lifecycle-findings" class="finding-list" aria-label="Schedule lifecycle blockers"></ul>
          <details class="evidence"><summary>Lifecycle interaction, blocker, and refreshed evidence</summary><div class="evidence__body"><p>The complete Schedule and browser interaction identities, exact lifecycle or no-op result, current revision, diagnostics, findings, timestamps, repair actions, and authoritative refreshed Queue evidence remain copyable.</p><pre id="schedule-lifecycle-evidence" class="technical-evidence" tabindex="0">No Schedule lifecycle action requested.</pre></div></details>
          <dialog id="schedule-lifecycle-dialog" class="schedule-lifecycle-dialog" aria-labelledby="schedule-lifecycle-dialog-title">
            <div class="schedule-lifecycle-dialog__body">
              <p class="eyebrow">Future Occurrence action</p>
              <h2 id="schedule-lifecycle-dialog-title">Confirm Schedule status</h2>
              <p id="schedule-lifecycle-dialog-summary"></p>
              <p id="schedule-lifecycle-warning" class="schedule-lifecycle-warning"></p>
              <p>Complete Schedule identity: <code id="schedule-lifecycle-identity" class="copyable"></code></p>
              <div class="actions"><form method="dialog"><button class="button button--quiet" type="submit">Keep current status</button></form><button id="schedule-lifecycle-confirm" class="button" type="button">Confirm status change</button></div>
            </div>
          </dialog>
          <p id="schedule-detail-error" class="notice" data-tone="danger" role="alert" hidden></p>
          <div id="schedule-overview" class="detail-grid"></div>
          <div class="detail-grid">
            <section class="detail-card"><h3>Exact Trigger input</h3><p>Captured unchanged in this immutable Schedule revision.</p><pre id="schedule-trigger-input" class="technical-evidence" tabindex="0"></pre></section>
            <section class="detail-card"><h3>Fixed Definition command</h3><p id="schedule-definition-revision"></p><pre id="schedule-definition-command" class="technical-evidence" tabindex="0"></pre></section>
          </div>
          <section class="detail-card"><h3>Occurrence evidence</h3><p id="schedule-occurrence-empty" class="empty-state">No completed one-time Occurrence is linked by this Schedule inspection. Recurring next-fire timing is not predicted here.</p><pre id="schedule-occurrence-evidence" class="technical-evidence" tabindex="0">No selected Occurrence evidence.</pre></section>
          <details class="evidence"><summary>Complete Schedule, revision, Definition, Trigger, and Occurrence evidence</summary><div class="evidence__body"><p>Complete identities, exact timestamps, immutable revision, Trigger input, command, completion links, diagnostics, and raw selected evidence remain escaped and copyable.</p><pre id="schedule-detail-evidence" class="technical-evidence" tabindex="0">Select one Schedule to load detail.</pre></div></details>
        </article>
      </section>

      <section id="system-view" class="route-view"${system ? "" : " hidden"} aria-labelledby="system-heading">
        <header class="page-heading">
          <p class="eyebrow">System</p>
          <h1 id="system-heading">Keep background operation available</h1>
          <p>See what is running, why it needs attention, and use only the Startup action that is safe for the current verified ownership. Queue response, Host configuration, storage, migration, Startup integration, platform service, and ownership remain independent; durable Queue state is never edited here.</p>
          <p class="freshness">Observed <time id="system-observed-at">No observation available</time></p>
        </header>
        <section id="system-summary" class="status-panel" data-state="loading" aria-labelledby="system-summary-heading" aria-live="polite">
          <p id="system-summary-label" class="status-label">Loading</p>
          <h2 id="system-summary-heading">Observing independent System dimensions</h2>
          <p id="system-summary-copy" class="summary">The console is reading the production Queue protocol and daemon-independent Startup adapter evidence.</p>
          <p class="next-action"><strong>Next:</strong> <span id="system-summary-next">Wait for the bounded observation to complete.</span></p>
        </section>
        <section id="startup-controls" class="startup-controls" aria-labelledby="startup-controls-heading" hidden>
          <p class="eyebrow">Background operation</p>
          <h2 id="startup-controls-heading">Choose one verified Startup action</h2>
          <p>Actions appear only when the latest complete observation admits them. Start, Restart, and reversible Stop are distinct and always confirmed separately.</p>
          <div id="startup-start-control" class="startup-control" hidden><div><h3>Start background operation</h3><p>Install or converge the owner-private Startup manifest, ask the platform service to run, then verify that its PID owns a ready Queue.</p></div><button id="startup-start-open" class="button" type="button">Review Start</button></div>
          <div id="startup-restart-control" class="startup-control" hidden><div><h3>Restart the installed Queue daemon</h3><p>Restart only the matching adapter-owned daemon, preserve active Attempt supervisors, then verify the replacement service PID owns a ready Queue.</p></div><button id="startup-restart-open" class="button" type="button">Review Restart</button></div>
          <div id="startup-stop-control" class="startup-control" hidden><div><h3>Stop background operation</h3><p>Keep the installed manifest and every durable Queue record while disabling and stopping the service until an explicit later Start.</p></div><button id="startup-stop-open" class="button" type="button">Review Stop</button></div>
        </section>
        <section id="startup-danger-zone" class="danger-zone" aria-labelledby="startup-danger-heading">
          <p class="eyebrow">Dangerous administration</p>
          <h2 id="startup-danger-heading">Remove Startup integration</h2>
          <p class="danger-zone__boundary"><strong>This is not Stop, Restart, Job Cancellation, or durable Queue deletion.</strong> It removes only the owned platform integration. Host configuration, Jobs, Schedules, artifacts, and history remain.</p>
          <p id="startup-remove-availability">Waiting for a complete safe Startup observation.</p>
          <p><button id="startup-remove-open" class="button button--danger" type="button" disabled>Review Remove integration</button></p>
        </section>
        <p id="startup-progress" class="notice startup-progress" aria-live="polite" aria-busy="false" hidden></p>
        <p id="startup-result" class="notice startup-result" role="status" tabindex="-1" hidden></p>
        <ul id="startup-blockers" class="finding-list" aria-label="Active Attempt removal blockers"></ul>
        <div class="actions"><button id="startup-blockers-next" class="button button--quiet" type="button" hidden>Next active Attempt blockers</button><button id="startup-retry" class="button" type="button" hidden>Retry unchanged Startup interaction</button></div>
        <details id="startup-result-details" class="evidence" hidden><summary>Startup interaction, verification, and diagnostic evidence</summary><div class="evidence__body"><p>The complete browser interaction, observed ownership fence, adapter identity, exact service and Queue PIDs, readiness evidence, diagnostic code, timestamp, and next action remain copyable.</p><pre id="startup-result-evidence" class="technical-evidence" tabindex="0">No Startup action requested.</pre></div></details>
        <dialog id="startup-dialog" class="startup-dialog" aria-labelledby="startup-dialog-title">
          <div class="startup-dialog__body"><p class="eyebrow">Confirmed System action</p><h2 id="startup-dialog-title">Confirm Startup action</h2><p id="startup-dialog-summary"></p><p id="startup-dialog-warning" class="startup-warning"></p><p>Observed adapter: <code id="startup-dialog-target" class="copyable"></code></p><div class="actions"><form method="dialog"><button class="button button--quiet" type="submit">Keep current service</button></form><button id="startup-confirm" class="button" type="button">Confirm action</button></div></div>
        </dialog>
        <header class="section-heading"><h2>What is known and what needs attention</h2><p>No combined red or green verdict hides another dimension. Each item keeps its own evidence and next safe diagnostic step.</p></header>
        <div id="system-dimensions" class="grid" aria-label="Independent System dimensions">
          <p class="loading-state" aria-busy="true">Reading Queue and Startup observations.</p>
        </div>
        <details class="evidence"><summary>Complete System identities, diagnostics, and manager evidence</summary><div class="evidence__body"><p>Exact Queue owner and service PIDs, manifest digests, bounded structured manager state, Host-configuration and migration evidence, diagnostics, timestamps, and next actions remain copyable. Raw manager output is never included.</p><pre id="system-evidence" class="technical-evidence" tabindex="0" aria-label="Complete System evidence">Waiting for System observation.</pre></div></details>
      </section>

      <section id="definitions-view" class="route-view"${definitions ? "" : " hidden"} aria-labelledby="definitions-heading">
        <header class="page-heading">
          <p class="eyebrow">Advanced</p>
          <h1 id="definitions-heading">Job Definitions</h1>
          <p>Create or revise a reusable fixed execution contract, assess immutable Queue evidence, and administer future Trigger admission separately.</p>
          <p class="freshness">Observed <time id="definitions-observed-at">No observation available</time></p>
        </header>
        <section class="status-panel" data-state="current" aria-labelledby="definition-library-purpose">
          <p class="status-label">Advanced workbench</p>
          <h2 id="definition-library-purpose">Define exactly what may run</h2>
          <p class="summary">Compose one structured executable contract. Applying stores configuration only: creation is disabled, identical content converges, and accepted changes become immutable revisions.</p>
          <p class="next-action"><strong>Next:</strong> Start a new Definition, or select a current Definition and load it into the editor.</p>
          <p><button id="definition-create" class="button" type="button">Create a Job Definition</button></p>
        </section>
        <form id="definition-editor" class="panel definition-editor" aria-labelledby="definition-editor-heading" novalidate hidden>
          <header class="detail-heading"><div><p class="eyebrow">Definition editor</p><h2 id="definition-editor-heading">Fixed execution contract</h2><p>Every supported apply field is explicit. This form never evaluates shell text, adds environment variables, or fetches external schemas.</p></div></header>
          <fieldset class="editor-section"><legend>Immutable revision target</legend><div class="editor-fields">
            <div class="field"><label for="definition-editor-id">Stable Definition identity <span aria-hidden="true">(optional for creation)</span></label><input id="definition-editor-id" autocomplete="off" aria-describedby="definition-editor-id-help"><p id="definition-editor-id-help" class="field-help">Leave both identity fields empty to create one disabled identity. Existing Definitions require the complete identity.</p><p id="definition-editor-id-error" class="field-help" data-tone="danger" hidden></p></div>
            <div class="field"><label for="definition-editor-base">Base revision <span aria-hidden="true">(required for revision)</span></label><input id="definition-editor-base" type="number" min="1" step="1" inputmode="numeric" aria-describedby="definition-editor-base-help"><p id="definition-editor-base-help" class="field-help">Use the current immutable revision. A stale different update is rejected without automatic rebase.</p><p id="definition-editor-base-error" class="field-help" data-tone="danger" hidden></p></div>
          </div></fieldset>
          <fieldset class="editor-section"><legend>Executable purpose</legend><div class="editor-fields">
            <div class="field field--wide"><label for="definition-editor-executable">Executable</label><input id="definition-editor-executable" autocomplete="off" spellcheck="false" placeholder="/usr/bin/example or @tools/bin/example" aria-describedby="definition-editor-executable-help"><p id="definition-editor-executable-help" class="field-help">One executable path or Path-root reference—not shell command text.</p><p id="definition-editor-executable-error" class="field-help" data-tone="danger" hidden></p></div>
            <div class="field field--wide"><label for="definition-editor-arguments">Literal argument vector</label><textarea id="definition-editor-arguments" spellcheck="false" aria-describedby="definition-editor-arguments-help">[]</textarea><p id="definition-editor-arguments-help" class="field-help">JSON array syntax, for example <code>["--mode", "batch"]</code>. Each item is passed literally.</p><p id="definition-editor-arguments-error" class="field-help" data-tone="danger" hidden></p></div>
            <div class="field field--wide"><label for="definition-editor-working-directory">Working directory</label><input id="definition-editor-working-directory" autocomplete="off" spellcheck="false" placeholder="/srv/example or @work/example" aria-describedby="definition-editor-working-directory-help"><p id="definition-editor-working-directory-help" class="field-help">A direct path or Path-root reference. It is a portability alias, not containment.</p><p id="definition-editor-working-directory-error" class="field-help" data-tone="danger" hidden></p></div>
          </div></fieldset>
          <fieldset class="editor-section"><legend>Trigger input contract</legend><div class="editor-fields">
            <div class="field field--wide"><label for="definition-editor-schema">Self-contained Trigger input schema</label><textarea id="definition-editor-schema" spellcheck="false" aria-describedby="definition-editor-schema-help">true</textarea><p id="definition-editor-schema-help" class="field-help">JSON Schema Draft 2020-12. Only internal references beginning with <code>#</code> are supported; input is never coerced or defaulted.</p><p id="definition-editor-schema-error" class="field-help" data-tone="danger" hidden></p></div>
          </div></fieldset>
          <fieldset class="editor-section"><legend>Resource limits</legend><div class="editor-fields">
            <div class="field"><label for="definition-editor-trigger-limit">Trigger input bytes</label><input id="definition-editor-trigger-limit" type="number" min="1" step="1" inputmode="numeric"><p class="field-help">Must not exceed the loaded Host ceiling.</p><p id="definition-editor-trigger-limit-error" class="field-help" data-tone="danger" hidden></p></div>
            <div class="field"><label for="definition-editor-output-limit">Combined Attempt Output bytes</label><input id="definition-editor-output-limit" type="number" min="1" step="1" inputmode="numeric"><p class="field-help">Combined stdout and stderr ceiling per Attempt.</p><p id="definition-editor-output-limit-error" class="field-help" data-tone="danger" hidden></p></div>
            <div class="field"><label for="definition-editor-result-limit">Result artifact bytes</label><input id="definition-editor-result-limit" type="number" min="1" step="1" inputmode="numeric"><p class="field-help">Maximum optional opaque Result artifact size.</p><p id="definition-editor-result-limit-error" class="field-help" data-tone="danger" hidden></p></div>
          </div></fieldset>
          <fieldset class="editor-section"><legend>Retry and execution controls</legend><div class="editor-fields">
            <div class="field"><label for="definition-editor-max-attempts">Maximum automatic Attempts</label><input id="definition-editor-max-attempts" type="number" min="1" step="1" inputmode="numeric"><p class="field-help">Use <code>1</code> to disable automatic Retry.</p><p id="definition-editor-max-attempts-error" class="field-help" data-tone="danger" hidden></p></div>
            <div class="field"><label for="definition-editor-timeout">Execution timeout milliseconds <span aria-hidden="true">(optional)</span></label><input id="definition-editor-timeout" type="number" min="1" step="1" inputmode="numeric"><p class="field-help">Leave empty for no Execution timeout.</p><p id="definition-editor-timeout-error" class="field-help" data-tone="danger" hidden></p></div>
            <div class="field field--wide"><label for="definition-editor-concurrency">Literal Concurrency key <span aria-hidden="true">(optional)</span></label><input id="definition-editor-concurrency" autocomplete="off" aria-describedby="definition-editor-concurrency-help"><p id="definition-editor-concurrency-help" class="field-help">One fixed resource identity. Leave empty for no Concurrency key.</p><p id="definition-editor-concurrency-error" class="field-help" data-tone="danger" hidden></p></div>
          </div></fieldset>
          <p><strong>Apply never executes work or changes Definition lifecycle.</strong> A host-unready new or disabled revision may be staged, except above-ceiling limits. Enabled updates must remain ready and compatible with every enabled Schedule before mutation.</p>
          <div class="actions"><button id="definition-apply-submit" class="button" type="submit">Apply Definition</button><button id="definition-apply-next" class="button button--quiet" type="button" hidden>Next compatibility blockers</button></div>
          <p id="definition-apply-result" class="notice" role="status" tabindex="-1" hidden></p>
          <p id="definition-apply-error" class="notice" data-tone="danger" role="alert" hidden></p>
          <ul id="definition-apply-findings" class="finding-list editor-diagnostics" aria-label="Definition apply diagnostics"></ul>
          <details class="evidence"><summary>Interaction, immutable revision, and exact diagnostic evidence</summary><div class="evidence__body"><p>The complete browser interaction identity, stable Definition identity, revision, timestamps, diagnostic codes, bounded findings, exact paths, and continuation remain escaped and copyable.</p><pre id="definition-apply-evidence" class="technical-evidence" tabindex="0">No Definition apply interaction yet.</pre></div></details>
        </form>
        <form id="definition-direct" class="panel jobs-toolbar">
          <div class="field"><label for="definition-direct-id">Inspect a stable identity directly</label><input id="definition-direct-id" autocomplete="off" placeholder="Complete Definition identity" aria-describedby="definition-direct-help"></div>
          <p id="definition-direct-help" class="metric-detail">Direct inspection includes archived Job Definitions omitted from normal discovery.</p>
          <div class="actions"><button class="button" type="submit">Inspect identity</button><button id="definitions-restart" class="button button--quiet" type="button">Restart discovery</button></div>
        </form>
        <p id="definitions-loading" class="loading-state" aria-busy="true">Loading a bounded Job Definition page.</p>
        <p id="definitions-error" class="notice" data-tone="danger" role="alert" hidden></p>
        <p id="definitions-empty" class="empty-state" hidden><strong>No active library entries.</strong> No enabled or disabled Job Definitions are currently discoverable. Archived identities remain available through direct inspection.</p>
        <ul id="definitions-list" class="definitions-list" aria-label="Discoverable Job Definitions"></ul>
        <div class="pagination"><p id="definitions-page-status">No page loaded</p><button id="definitions-next" class="button" type="button" disabled>Next Definition page</button></div>
        <details class="evidence"><summary>Exact discovery and continuation evidence</summary><div class="evidence__body"><p>Complete stable identities, statuses, current revisions, timestamps, the opaque continuation, and exact next action remain copyable.</p><pre id="definitions-page-evidence" class="technical-evidence" tabindex="0">Waiting for bounded Definition discovery.</pre></div></details>

        <article id="definition-detail" class="panel definition-detail" tabindex="-1" hidden aria-labelledby="definition-detail-title">
          <header class="detail-heading"><div><p class="eyebrow">Selected execution contract</p><h2 id="definition-detail-title">Select a Job Definition</h2><p id="definition-detail-status"></p></div><p class="freshness">Observed <time id="definition-detail-observed-at">No observation available</time></p></header>
          <p class="next-action"><strong>Next:</strong> <span id="definition-detail-action">Select one stable identity.</span></p>
          <section id="definition-lifecycle" class="definition-lifecycle" aria-labelledby="definition-lifecycle-heading" hidden>
            <p class="eyebrow">Future admission</p>
            <h3 id="definition-lifecycle-heading">Choose what may happen next</h3>
            <p id="definition-lifecycle-summary"></p>
            <p><strong>Definition status never Cancels or rewrites an accepted Job.</strong></p>
            <div class="actions definition-lifecycle__actions">
              <button id="definition-enable" class="button" type="button" hidden>Allow future Triggers</button>
              <button id="definition-disable" class="button" type="button" hidden>Prevent future Triggers</button>
              <button id="definition-archive" class="button button--danger" type="button" hidden>Archive from discovery</button>
              <button id="definition-restore" class="button" type="button" hidden>Restore as disabled</button>
            </div>
          </section>
          <p id="definition-lifecycle-result" class="notice" role="status" tabindex="-1" hidden></p>
          <ul id="definition-lifecycle-findings" class="finding-list" aria-label="Definition lifecycle blockers"></ul>
          <p><button id="definition-lifecycle-next" class="button button--quiet" type="button" hidden>Next archive blockers</button></p>
          <details class="evidence"><summary>Lifecycle interaction, diagnostic, and refreshed evidence</summary><div class="evidence__body"><p>The complete Definition and browser interaction identities, exact lifecycle result, readiness or Schedule blockers, timestamps, and authoritative refreshed Queue evidence remain copyable.</p><pre id="definition-lifecycle-evidence" class="technical-evidence" tabindex="0">No Definition lifecycle action requested.</pre></div></details>
          <dialog id="definition-lifecycle-dialog" class="definition-lifecycle-dialog" aria-labelledby="definition-lifecycle-dialog-title">
            <div class="definition-lifecycle-dialog__body">
              <p class="eyebrow">Definition admission action</p>
              <h2 id="definition-lifecycle-dialog-title">Confirm Definition status</h2>
              <p id="definition-lifecycle-dialog-summary"></p>
              <p id="definition-lifecycle-warning" class="definition-lifecycle-warning"></p>
              <p>Complete Definition identity: <code id="definition-lifecycle-identity" class="copyable"></code></p>
              <div class="actions"><form method="dialog"><button class="button button--quiet" type="submit">Keep current status</button></form><button id="definition-lifecycle-confirm" class="button" type="button">Confirm status change</button></div>
            </div>
          </dialog>
          <p><button id="definition-edit-current" class="button" type="button" hidden>Revise this current contract</button></p>
          <p id="definition-detail-error" class="notice" data-tone="danger" role="alert" hidden></p>
          <div id="definition-detail-content" hidden>
          <div class="definition-summary"><p>Definition identity <code id="definition-identity" class="copyable"></code></p><p>Exact selected revision <code id="definition-revision-identity" class="copyable"></code></p></div>
          <div class="definition-contract">
            <section class="detail-card"><h3>Executable purpose</h3><p id="definition-command-purpose"></p><details><summary>Fixed executable, literal arguments, and working directory</summary><pre id="definition-command-evidence" class="technical-evidence" tabindex="0"></pre></details></section>
            <section class="detail-card"><h3>Execution controls</h3><p id="definition-timeout"></p><p id="definition-concurrency" class="copyable"></p></section>
            <section class="detail-card"><h3>Resource limits</h3><pre id="definition-limits" class="technical-evidence" tabindex="0"></pre></section>
            <section class="detail-card"><h3>Retry policy</h3><pre id="definition-retry" class="technical-evidence" tabindex="0"></pre></section>
          </div>
          <details class="evidence"><summary>Trigger input schema</summary><div class="evidence__body"><p>The complete self-contained Draft 2020-12 document is rendered as untrusted text.</p><pre id="definition-schema" class="technical-evidence" tabindex="0"></pre></div></details>
          <header class="section-heading"><h3 id="definition-readiness-state">Readiness</h3><p id="definition-readiness-summary">Waiting for current host evidence.</p></header>
          <p id="definition-readiness-error" class="notice" data-tone="danger" role="alert" hidden></p>
          <p id="definition-findings-empty" class="empty-state" hidden>No readiness findings. This selected revision is ready under the observed host state.</p>
          <ul id="definition-findings" class="finding-list" aria-label="Bounded readiness findings"></ul>
          <div class="pagination"><p>Findings preserve exact paths and repair actions.</p><button id="definition-readiness-next" class="button" type="button" disabled>Next readiness findings</button></div>
          <details class="evidence"><summary>Readiness source and continuation evidence</summary><div class="evidence__body"><p>A changed Definition or host source makes this Queue-issued cursor stale instead of mixing evaluations.</p><pre id="definition-readiness-evidence" class="technical-evidence" tabindex="0"></pre></div></details>
          <header class="section-heading"><h3>Schedule reference safety</h3><p>Current Schedule references are evaluated against this selected Definition revision through one bounded canonical Queue read.</p></header>
          <p id="definition-references-error" class="notice" data-tone="danger" role="alert" hidden></p>
          <p id="definition-references-empty" class="empty-state" hidden>No current Schedule revision references this Definition identity.</p>
          <ul id="definition-references" class="finding-list" aria-label="Bounded Schedule compatibility references"></ul>
          <div class="pagination"><p>Enabled references carry active transition protection; disabled or archived references are rechecked on enablement.</p><button id="definition-references-next" class="button" type="button" disabled>Next Schedule references</button></div>
          <details class="evidence"><summary>Schedule compatibility and continuation evidence</summary><div class="evidence__body"><p>Complete Schedule identities, current revisions, status, compatibility result, first exact finding path, repair action, and opaque continuation remain copyable.</p><pre id="definition-references-evidence" class="technical-evidence" tabindex="0"></pre></div></details>
          <header class="section-heading"><h3>Immutable revision history</h3><p>Select a historical revision to assess the exact contract retained by the Queue.</p></header>
          <p id="definition-revisions-error" class="notice" data-tone="danger" role="alert" hidden></p>
          <ul id="definition-revisions" class="revision-list" aria-label="Immutable Definition revisions"></ul>
          <div class="pagination"><p>Revision identities and creation instants remain exact.</p><button id="definition-revisions-next" class="button" type="button" disabled>Next revision page</button></div>
          <details class="evidence"><summary>Revision continuation evidence</summary><div class="evidence__body"><pre id="definition-revisions-evidence" class="technical-evidence" tabindex="0"></pre></div></details>
          <section class="detail-card section-heading"><h3>Portable export</h3><p>Download the selected immutable revision as one portable apply document. It contains no local installation identity, private files, or live source authority.</p><p><a id="definition-export-link" class="button" href="#" download>Download portable JSON</a></p><details><summary>Preview raw portable document</summary><pre id="definition-export-document" class="technical-evidence" tabindex="0"></pre></details></section>
          <details class="evidence"><summary>Complete selected Definition evidence</summary><div class="evidence__body"><p>Exact status, identity, revision, timestamps, readiness, continuation, and export evidence remain escaped and copyable.</p><pre id="definition-detail-evidence" class="technical-evidence" tabindex="0"></pre></div></details>
          </div>
        </article>
      </section>
    </main>
  </body>
</html>
`;
}

function requestTarget(
  request: IncomingMessage,
  origin: string,
): URL | undefined {
  const target = request.url;
  if (
    target === undefined ||
    !target.startsWith("/") ||
    target.startsWith("//")
  ) {
    return undefined;
  }
  try {
    const parsed = new URL(target, origin);
    return parsed.origin === origin ? parsed : undefined;
  } catch {
    return undefined;
  }
}

function requestBoundaryAccepted(
  request: IncomingMessage,
  expectedHost: string,
  origin: string,
): boolean {
  if (request.headers.host !== expectedHost) return false;
  const requestOrigin = request.headers.origin;
  if (requestOrigin !== undefined && requestOrigin !== origin) return false;
  const fetchSite = request.headers["sec-fetch-site"];
  return (
    fetchSite === undefined ||
    fetchSite === "none" ||
    fetchSite === "same-origin"
  );
}

function writeWithBackpressure(
  response: ServerResponse,
  content: string,
): Promise<void> {
  if (response.write(content)) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    const cleanup = (): void => {
      response.off("drain", drained);
      response.off("close", closed);
      response.off("error", failed);
    };
    const drained = (): void => {
      cleanup();
      resolve();
    };
    const closed = (): void => {
      cleanup();
      reject(new Error("Dashboard event stream closed during backpressure."));
    };
    const failed = (error: Error): void => {
      cleanup();
      reject(error);
    };
    response.once("drain", drained);
    response.once("close", closed);
    response.once("error", failed);
  });
}

function singleQueryValue(target: URL, name: string): string | undefined {
  const values = target.searchParams.getAll(name);
  if (values.length > 1) {
    throw new QueueDiagnosticError({
      code: "WEB_JOB_QUERY_INVALID",
      message: "Jobs browser query contains a repeated field.",
      evidence: { field: name },
      nextAction: "Submit each supported Jobs filter exactly once.",
    });
  }
  return values[0];
}

function parseJobListQuery(target: URL): {
  readonly limit: number;
  readonly cursor?: string;
  readonly state?: string;
  readonly concurrencyKey?: string;
  readonly label?: string;
} {
  const supported = new Set([
    "limit",
    "cursor",
    "state",
    "concurrencyKey",
    "label",
  ]);
  for (const name of target.searchParams.keys()) {
    if (!supported.has(name)) {
      throw new QueueDiagnosticError({
        code: "WEB_JOB_QUERY_INVALID",
        message: "Jobs browser query contains an unknown field.",
        evidence: { field: name },
        nextAction:
          "Use only the delivered state, Label, Concurrency-key, limit, and continuation fields.",
      });
    }
  }
  const rawLimit = singleQueryValue(target, "limit");
  const limit =
    rawLimit === undefined ? DEFAULT_WEB_JOB_LIMIT : Number(rawLimit);
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_WEB_JOB_LIMIT) {
    throw new QueueDiagnosticError({
      code: "WEB_JOB_QUERY_INVALID",
      message: "Jobs browser page limit is outside its bounded range.",
      evidence: { limit: rawLimit ?? "omitted", maximum: MAX_WEB_JOB_LIMIT },
      nextAction: `Use a whole-number limit from 1 through ${MAX_WEB_JOB_LIMIT}.`,
    });
  }
  const state = singleQueryValue(target, "state");
  if (state !== undefined) {
    const states = state.split(",");
    if (
      states.length === 0 ||
      states.some((entry) => !PUBLIC_JOB_STATES.has(entry as JobState))
    ) {
      throw new QueueDiagnosticError({
        code: "WEB_JOB_QUERY_INVALID",
        message:
          "Jobs browser state filter contains an unsupported public state.",
        evidence: { state },
        nextAction:
          "Select only delivered public Job states and retry the bounded query.",
      });
    }
  }
  const cursor = singleQueryValue(target, "cursor");
  const concurrencyKey = singleQueryValue(target, "concurrencyKey");
  const label = singleQueryValue(target, "label");
  return {
    limit,
    ...(cursor === undefined ? {} : { cursor }),
    ...(state === undefined ? {} : { state }),
    ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
    ...(label === undefined ? {} : { label }),
  };
}

function scheduleQueryValue(target: URL, name: string): string | undefined {
  const values = target.searchParams.getAll(name);
  if (values.length > 1) {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_QUERY_INVALID",
      message: "Schedules browser query contains a repeated field.",
      evidence: { field: name },
      nextAction: "Submit each supported Schedule filter exactly once.",
    });
  }
  return values[0];
}

function parseScheduleListQuery(target: URL): {
  readonly limit: number;
  readonly cursor?: string;
  readonly status?: string;
  readonly label?: string;
} {
  const supported = new Set(["limit", "cursor", "status", "label"]);
  for (const name of target.searchParams.keys()) {
    if (!supported.has(name)) {
      throw new QueueDiagnosticError({
        code: "WEB_SCHEDULE_QUERY_INVALID",
        message: "Schedules browser query contains an unknown field.",
        evidence: { field: name },
        nextAction:
          "Use only the delivered status, exact Label, bounded limit, and continuation fields.",
      });
    }
  }
  const rawLimit = scheduleQueryValue(target, "limit");
  const limit =
    rawLimit === undefined ? DEFAULT_WEB_SCHEDULE_LIMIT : Number(rawLimit);
  if (
    !Number.isSafeInteger(limit) ||
    limit < 1 ||
    limit > MAX_WEB_SCHEDULE_LIMIT
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_QUERY_INVALID",
      message: "Schedules browser page limit is outside its bounded range.",
      evidence: {
        limit: rawLimit ?? "omitted",
        maximum: MAX_WEB_SCHEDULE_LIMIT,
      },
      nextAction: `Use a whole-number limit from 1 through ${MAX_WEB_SCHEDULE_LIMIT}.`,
    });
  }
  const status = scheduleQueryValue(target, "status");
  if (status !== undefined) {
    const accepted = new Set(["enabled", "disabled", "completed"]);
    const statuses = status.split(",");
    if (statuses.some((entry) => !accepted.has(entry))) {
      throw new QueueDiagnosticError({
        code: "WEB_SCHEDULE_QUERY_INVALID",
        message:
          "Schedules browser status filter contains an unsupported status.",
        evidence: { status },
        nextAction: "Select only enabled, disabled, or completed and retry.",
      });
    }
  }
  const cursor = scheduleQueryValue(target, "cursor");
  const label = scheduleQueryValue(target, "label");
  return {
    limit,
    ...(cursor === undefined ? {} : { cursor }),
    ...(status === undefined ? {} : { status }),
    ...(label === undefined ? {} : { label }),
  };
}

function parseDefinitionQuery(
  target: URL,
  options: {
    readonly identity: boolean;
    readonly revision: boolean;
    readonly cursor: boolean;
  },
): {
  readonly definitionId?: string;
  readonly revision?: number;
  readonly limit: number;
  readonly cursor?: string;
} {
  const supported = new Set(["limit"]);
  if (options.identity) supported.add("definitionId");
  if (options.revision) supported.add("revision");
  if (options.cursor) supported.add("cursor");
  for (const name of new Set(target.searchParams.keys())) {
    if (!supported.has(name)) {
      throw new QueueDiagnosticError({
        code: "WEB_DEFINITION_QUERY_INVALID",
        message: "Job Definition browser query contains an unknown field.",
        evidence: { field: name },
        nextAction:
          "Use only the delivered stable identity, revision, bounded limit, and continuation fields.",
      });
    }
    if (target.searchParams.getAll(name).length > 1) {
      throw new QueueDiagnosticError({
        code: "WEB_DEFINITION_QUERY_INVALID",
        message: "Job Definition browser query contains a repeated field.",
        evidence: { field: name },
        nextAction: "Submit each supported Job Definition field exactly once.",
      });
    }
  }
  const rawLimit = singleQueryValue(target, "limit");
  const limit =
    rawLimit === undefined ? DEFAULT_WEB_DEFINITION_LIMIT : Number(rawLimit);
  if (
    !Number.isSafeInteger(limit) ||
    limit < 1 ||
    limit > MAX_WEB_DEFINITION_LIMIT
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_QUERY_INVALID",
      message:
        "Job Definition browser page limit is outside its bounded range.",
      evidence: {
        limit: rawLimit ?? "omitted",
        maximum: MAX_WEB_DEFINITION_LIMIT,
      },
      nextAction: `Use a whole-number limit from 1 through ${MAX_WEB_DEFINITION_LIMIT}.`,
    });
  }
  const definitionId = singleQueryValue(target, "definitionId");
  if (
    options.identity &&
    (definitionId === undefined || definitionId.length === 0)
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_QUERY_INVALID",
      message: "Job Definition inspection is missing its stable identity.",
      evidence: {},
      nextAction:
        "Select a discoverable Job Definition or enter one complete archived identity.",
    });
  }
  const rawRevision = singleQueryValue(target, "revision");
  const revision = rawRevision === undefined ? undefined : Number(rawRevision);
  if (
    revision !== undefined &&
    (!Number.isSafeInteger(revision) || revision < 1)
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_QUERY_INVALID",
      message: "Job Definition revision must be a positive whole number.",
      evidence: { revision: rawRevision ?? "omitted" },
      nextAction: "Select one immutable revision returned by the Queue.",
    });
  }
  const cursor = singleQueryValue(target, "cursor");
  return {
    limit,
    ...(definitionId === undefined ? {} : { definitionId }),
    ...(revision === undefined ? {} : { revision }),
    ...(cursor === undefined ? {} : { cursor }),
  };
}

async function definitionListProjection(env: NodeJS.ProcessEnv, target: URL) {
  const query = parseDefinitionQuery(target, {
    identity: false,
    revision: false,
    cursor: true,
  });
  const page = await requestQueueDefinitionList(env, query.limit, query.cursor);
  return { observedAt: new Date().toISOString(), page };
}

async function runDefinitionListProjection(
  env: NodeJS.ProcessEnv,
  target: URL,
) {
  const projection = await definitionListProjection(env, target);
  return {
    observedAt: projection.observedAt,
    page: {
      ...projection.page,
      definitions: projection.page.definitions.filter(
        (definition) => definition.status === "enabled",
      ),
      nextAction: projection.page.hasMore
        ? projection.page.nextAction
        : "No further canonical Definition page is available; every enabled Definition on this discovery journey has been considered.",
    },
  };
}

async function definitionProjectionForIdentity(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  revision?: number,
  limit = DEFAULT_WEB_DEFINITION_LIMIT,
) {
  const inspection = await requestQueueDefinitionInspect(
    env,
    definitionId,
    revision,
  );
  const selectedRevision = inspection.revision;
  const [readiness, revisions, references, exported] = await Promise.all([
    requestQueueDefinitionReadiness(env, definitionId, selectedRevision, limit),
    requestQueueDefinitionRevisions(env, definitionId, limit),
    requestQueueDefinitionScheduleReferences(
      env,
      definitionId,
      selectedRevision,
      limit,
    ),
    requestQueueDefinitionExport(env, definitionId, selectedRevision),
  ]);
  return {
    observedAt: new Date().toISOString(),
    inspection,
    readiness,
    revisions,
    references,
    export: exported,
  };
}

async function definitionProjection(env: NodeJS.ProcessEnv, target: URL) {
  const query = parseDefinitionQuery(target, {
    identity: true,
    revision: true,
    cursor: false,
  });
  return await definitionProjectionForIdentity(
    env,
    query.definitionId as string,
    query.revision,
    query.limit,
  );
}

async function definitionReadinessProjection(
  env: NodeJS.ProcessEnv,
  target: URL,
) {
  const query = parseDefinitionQuery(target, {
    identity: true,
    revision: true,
    cursor: true,
  });
  const readiness = await requestQueueDefinitionReadiness(
    env,
    query.definitionId as string,
    query.revision,
    query.limit,
    query.cursor,
  );
  return { observedAt: new Date().toISOString(), readiness };
}

async function definitionReferencesProjection(
  env: NodeJS.ProcessEnv,
  target: URL,
) {
  const query = parseDefinitionQuery(target, {
    identity: true,
    revision: true,
    cursor: true,
  });
  const references = await requestQueueDefinitionScheduleReferences(
    env,
    query.definitionId as string,
    query.revision,
    query.limit,
    query.cursor,
  );
  return { observedAt: new Date().toISOString(), references };
}

async function definitionRevisionsProjection(
  env: NodeJS.ProcessEnv,
  target: URL,
) {
  const query = parseDefinitionQuery(target, {
    identity: true,
    revision: false,
    cursor: true,
  });
  const revisions = await requestQueueDefinitionRevisions(
    env,
    query.definitionId as string,
    query.limit,
    query.cursor,
  );
  return { observedAt: new Date().toISOString(), revisions };
}

async function scheduleListProjection(env: NodeJS.ProcessEnv, target: URL) {
  const query = parseScheduleListQuery(target);
  const page = await requestQueueScheduleList(
    env,
    query.limit,
    query.cursor,
    query.status,
    query.label,
  );
  return { observedAt: new Date().toISOString(), page };
}

async function scheduleProjectionForIdentity(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
) {
  const inspection = await requestQueueScheduleInspect(env, scheduleId);
  try {
    const definition = await requestQueueDefinitionInspect(
      env,
      inspection.definitionId,
    );
    return { observedAt: new Date().toISOString(), inspection, definition };
  } catch (error) {
    return {
      observedAt: new Date().toISOString(),
      inspection,
      definition: null,
      definitionDiagnostic: asDiagnostic(error),
    };
  }
}

async function scheduleInspectionProjection(
  env: NodeJS.ProcessEnv,
  target: URL,
) {
  const names = [...target.searchParams.keys()];
  if (names.length !== 1 || names[0] !== "scheduleId") {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_QUERY_INVALID",
      message: "Schedule inspection requires exactly one stable identity.",
      evidence: { fields: names.join(",") },
      nextAction:
        "Select one Schedule from the bounded page or enter one complete archived identity.",
    });
  }
  const scheduleId = scheduleQueryValue(target, "scheduleId");
  if (scheduleId === undefined || scheduleId.length === 0) {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_QUERY_INVALID",
      message: "Schedule inspection is missing its stable identity.",
      evidence: {},
      nextAction:
        "Select one Schedule from the bounded page or enter one complete archived identity.",
    });
  }
  return await scheduleProjectionForIdentity(env, scheduleId);
}

async function jobListProjection(
  env: NodeJS.ProcessEnv,
  target: URL,
): Promise<{ readonly observedAt: string; readonly page: JobListResponse }> {
  const query = parseJobListQuery(target);
  const page = await requestQueueJobList(
    env,
    query.limit,
    query.cursor,
    query.state,
    query.concurrencyKey,
    query.label,
  );
  return { observedAt: new Date().toISOString(), page };
}

function outputObservationJobId(target: URL): string {
  const names = [...target.searchParams.keys()];
  if (names.length !== 1 || names[0] !== "jobId") {
    throw new QueueDiagnosticError({
      code: "WEB_OUTPUT_QUERY_INVALID",
      message: "Output observation requires exactly one Job identity.",
      evidence: { fields: names.join(",") },
      nextAction: "Select one Job and start a new Output observation.",
    });
  }
  const jobId = singleQueryValue(target, "jobId");
  if (jobId === undefined || jobId.length === 0) {
    throw new QueueDiagnosticError({
      code: "WEB_OUTPUT_QUERY_INVALID",
      message: "Output observation is missing its stable Job identity.",
      evidence: {},
      nextAction: "Select one Job and start a new Output observation.",
    });
  }
  return jobId;
}

function outputEventWritable(response: ServerResponse): OutputFollowWritable {
  return {
    write(chunk: string | Uint8Array): boolean {
      const line =
        typeof chunk === "string"
          ? chunk.trimEnd()
          : Buffer.from(chunk).toString("utf8").trimEnd();
      return response.write(`event: output-chunk\ndata: ${line}\n\n`);
    },
    once(
      event: "drain" | "close" | "error",
      listener: (() => void) | ((error: Error) => void),
    ): unknown {
      return response.once(event, listener);
    },
    off(
      event: "drain" | "close" | "error",
      listener: (() => void) | ((error: Error) => void),
    ): unknown {
      return response.off(event, listener);
    },
  } as OutputFollowWritable;
}

async function writeOutputEnd(
  response: ServerResponse,
  body: Readonly<Record<string, unknown>>,
): Promise<void> {
  await writeWithBackpressure(
    response,
    `event: output-end\ndata: ${JSON.stringify(body)}\n\n`,
  );
}

async function observeJobOutput(
  response: ServerResponse,
  env: NodeJS.ProcessEnv,
  jobId: string,
): Promise<void> {
  const sink = outputEventWritable(response);
  try {
    const completion = await followJobOutput(
      env,
      { stdout: sink, stderr: sink },
      jobId,
      "json",
      { observeProcessSignals: false },
    );
    if (!response.destroyed && completion !== undefined) {
      await writeOutputEnd(response, {
        state: "complete",
        jobId,
        observedAt: new Date().toISOString(),
        completion,
      });
    }
  } catch (error) {
    if (!response.destroyed) {
      const diagnostic = asDiagnostic(error);
      const state =
        diagnostic.code === "OUTPUT_FOLLOW_INCOMPLETE"
          ? "incomplete"
          : diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ||
              diagnostic.code === "QUEUE_WATCH_CLOSED"
            ? "daemon_lost"
            : "error";
      await writeOutputEnd(response, {
        state,
        jobId,
        observedAt: new Date().toISOString(),
        diagnostic,
        ...(error instanceof OutputFollowIncompleteError
          ? { completion: error.completion }
          : {}),
      });
    }
  } finally {
    if (!response.destroyed) response.end();
  }
}

async function jobInspectionProjection(
  env: NodeJS.ProcessEnv,
  target: URL,
): Promise<{
  readonly observedAt: string;
  readonly inspection: JobInspection;
}> {
  const names = [...target.searchParams.keys()];
  if (names.length !== 1 || names[0] !== "jobId") {
    throw new QueueDiagnosticError({
      code: "WEB_JOB_QUERY_INVALID",
      message: "Job inspection requires exactly one Job identity.",
      evidence: { fields: names.join(",") },
      nextAction:
        "Select one Job from the current bounded page and retry inspection.",
    });
  }
  const jobId = singleQueryValue(target, "jobId");
  if (jobId === undefined || jobId.length === 0) {
    throw new QueueDiagnosticError({
      code: "WEB_JOB_QUERY_INVALID",
      message: "Job inspection is missing its stable Job identity.",
      evidence: {},
      nextAction:
        "Select one Job from the current bounded page and retry inspection.",
    });
  }
  const inspection = await requestQueueJobInspect(env, jobId);
  return { observedAt: new Date().toISOString(), inspection };
}

function sendJobDiagnostic(
  request: IncomingMessage,
  response: ServerResponse,
  error: unknown,
): void {
  const diagnostic = asDiagnostic(error);
  const statusCode =
    diagnostic.code === "JOB_NOT_FOUND" ||
    diagnostic.code === "SCHEDULE_NOT_FOUND" ||
    diagnostic.code === "DEFINITION_NOT_FOUND"
      ? 404
      : diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ||
          diagnostic.code === "QUEUE_RECOVERING"
        ? 503
        : diagnostic.code === "IDEMPOTENCY_CONFLICT" ||
            diagnostic.code === "WEB_SCHEDULE_APPLY_INTENT_CONFLICT" ||
            diagnostic.code === "WEB_SCHEDULE_LIFECYCLE_INTENT_CONFLICT" ||
            diagnostic.code === "WEB_STARTUP_INTENT_CONFLICT"
          ? 409
          : 400;
  send(
    request,
    response,
    statusCode,
    JSON.stringify({
      ok: false,
      observedAt: new Date().toISOString(),
      diagnostic,
    }),
    "application/json; charset=utf-8",
  );
}

async function readBoundedJson(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > MAX_CANCELLATION_INTENT_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_CANCELLATION_INTENT_INVALID",
        message: "Cancellation intent exceeds the browser request limit.",
        evidence: { maximumBytes: MAX_CANCELLATION_INTENT_BYTES },
        nextAction:
          "Select the Job again and submit one ordinary confirmed Cancellation.",
      });
    }
    chunks.push(bytes);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_CANCELLATION_INTENT_INVALID",
      message: "Cancellation intent is not valid JSON.",
      evidence: {},
      nextAction:
        "Select the Job again and submit one ordinary confirmed Cancellation.",
    });
  }
}

function parseCancellationIntent(value: unknown): {
  readonly interactionId: string;
  readonly jobId: string;
} {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new QueueDiagnosticError({
      code: "WEB_CANCELLATION_INTENT_INVALID",
      message: "Cancellation intent must be one structured object.",
      evidence: {},
      nextAction:
        "Select the Job again and submit one ordinary confirmed Cancellation.",
    });
  }
  const record = value as Readonly<Record<string, unknown>>;
  const fields = Object.keys(record).sort();
  if (
    fields.length !== 2 ||
    fields[0] !== "interactionId" ||
    fields[1] !== "jobId" ||
    typeof record.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(record.interactionId) ||
    typeof record.jobId !== "string" ||
    record.jobId.length === 0
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_CANCELLATION_INTENT_INVALID",
      message: "Cancellation intent has an invalid or unknown field.",
      evidence: { fields: fields.join(",") },
      nextAction:
        "Select the Job again and submit one ordinary confirmed Cancellation.",
    });
  }
  return { interactionId: record.interactionId, jobId: record.jobId };
}

async function handleCancellationIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: CancellationInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }

  let intent: { readonly interactionId: string; readonly jobId: string };
  try {
    intent = parseCancellationIntent(await readBoundedJson(request));
    interactions.bind(intent.interactionId, intent.jobId);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }

  try {
    const cancellation = await requestQueueJobCancel(env, intent.jobId);
    const inspection = await requestQueueJobInspect(env, intent.jobId);
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        cancellation,
        inspection,
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    let inspection: JobInspection | undefined;
    if (diagnostic.code !== "QUEUE_DAEMON_UNAVAILABLE") {
      inspection = await requestQueueJobInspect(env, intent.jobId).catch(
        () => undefined,
      );
    }
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE"
        ? 503
        : diagnostic.code === "JOB_NOT_FOUND"
          ? 404
          : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        diagnostic,
        ...(inspection === undefined ? {} : { inspection }),
      }),
      "application/json; charset=utf-8",
    );
  }
}

async function readBoundedRecoveryJson(
  request: IncomingMessage,
): Promise<unknown> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > MAX_RECOVERY_INTENT_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_RECOVERY_INTENT_INVALID",
        message: "Recovery intent exceeds the browser request limit.",
        evidence: { maximumBytes: MAX_RECOVERY_INTENT_BYTES },
        nextAction:
          "Select the Job again and submit one ordinary confirmed recovery.",
      });
    }
    chunks.push(bytes);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_RECOVERY_INTENT_INVALID",
      message: "Recovery intent is not valid JSON.",
      evidence: {},
      nextAction:
        "Select the Job again and submit one ordinary confirmed recovery.",
    });
  }
}

function parseRecoveryIntent(value: unknown): RecoveryIntent {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new QueueDiagnosticError({
      code: "WEB_RECOVERY_INTENT_INVALID",
      message: "Recovery intent must be one structured object.",
      evidence: {},
      nextAction:
        "Select the Job again and submit one ordinary confirmed recovery.",
    });
  }
  const record = value as Readonly<Record<string, unknown>>;
  const fields = Object.keys(record).sort();
  const permitted = new Set([
    "acknowledgeDuplicateEffects",
    "action",
    "interactionId",
    "jobId",
  ]);
  if (
    fields.some((field) => !permitted.has(field)) ||
    typeof record.action !== "string" ||
    (record.action !== "retry" && record.action !== "release_hold") ||
    typeof record.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(record.interactionId) ||
    typeof record.jobId !== "string" ||
    record.jobId.length === 0 ||
    (record.acknowledgeDuplicateEffects !== undefined &&
      typeof record.acknowledgeDuplicateEffects !== "boolean")
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_RECOVERY_INTENT_INVALID",
      message: "Recovery intent has an invalid or unknown field.",
      evidence: { fields: fields.join(",") },
      nextAction:
        "Select the Job again and submit one ordinary confirmed recovery.",
    });
  }
  return {
    action: record.action,
    interactionId: record.interactionId,
    jobId: record.jobId,
    acknowledgeDuplicateEffects: record.acknowledgeDuplicateEffects === true,
  };
}

async function handleRecoveryIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: RecoveryInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }

  let intent: RecoveryIntent;
  try {
    intent = parseRecoveryIntent(await readBoundedRecoveryJson(request));
    interactions.bind(intent);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }

  try {
    const recovery =
      intent.action === "retry"
        ? await requestQueueJobRetry(
            env,
            intent.jobId,
            intent.interactionId,
            intent.acknowledgeDuplicateEffects,
          )
        : await requestQueueExecutionHoldRelease(
            env,
            intent.jobId,
            intent.acknowledgeDuplicateEffects,
          );
    const inspection = await requestQueueJobInspect(env, intent.jobId);
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        observedAt: new Date().toISOString(),
        action: intent.action,
        interactionId: intent.interactionId,
        recovery,
        inspection,
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    let inspection: JobInspection | undefined;
    if (diagnostic.code !== "QUEUE_DAEMON_UNAVAILABLE") {
      inspection = await requestQueueJobInspect(env, intent.jobId).catch(
        () => undefined,
      );
    }
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE"
        ? 503
        : diagnostic.code === "JOB_NOT_FOUND"
          ? 404
          : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        action: intent.action,
        interactionId: intent.interactionId,
        diagnostic,
        ...(inspection === undefined ? {} : { inspection }),
      }),
      "application/json; charset=utf-8",
    );
  }
}

async function readQuickRunIntent(
  request: IncomingMessage,
): Promise<QuickRunIntent> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > PROTOCOL_FRAME_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_QUICK_RUN_INTENT_INVALID",
        message: "Quick Run intent exceeds the bounded browser request limit.",
        evidence: { maximumBytes: PROTOCOL_FRAME_BYTES },
        nextAction:
          "Shorten durable standard input or command fields and retry.",
      });
    }
    chunks.push(bytes);
  }
  let value: unknown;
  try {
    value = JSON.parse(
      FATAL_UTF8_DECODER.decode(Buffer.concat(chunks)),
    ) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_QUICK_RUN_INTENT_INVALID",
      message: "Quick Run intent is not valid UTF-8 JSON.",
      evidence: { path: "/" },
      nextAction: "Submit the Quick Run form again.",
    });
  }
  return parseQuickRunIntent(value);
}

async function handleQuickRunPreview(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  interactions: QuickRunInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }
  try {
    const intent = await readQuickRunIntent(request);
    const interaction = interactions.bind(intent);
    if (
      intent.timing?.mode !== "relative" ||
      interaction.resolvedTiming?.relativeConversion === undefined
    ) {
      throw new QueueDiagnosticError({
        code: "WEB_QUICK_RUN_INTENT_INVALID",
        message: "Quick Run timing preview requires a relative delay.",
        evidence: { path: "/timing" },
        nextAction: "Choose a positive relative delay and retry.",
      });
    }
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        interactionId: intent.interactionId,
        relativeConversion: interaction.resolvedTiming.relativeConversion,
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    sendJobDiagnostic(request, response, error);
  }
}

async function handleQuickRunIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: QuickRunInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }
  let intent: QuickRunIntent;
  let interaction: ReturnType<QuickRunInteractions["bind"]>;
  try {
    intent = await readQuickRunIntent(request);
    interaction = interactions.bind(intent);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }
  try {
    interaction.pending ??= submitQuickRunSubmission(
      env,
      intent,
      undefined,
      {},
      interaction,
    );
    try {
      interaction.result ??= await interaction.pending;
    } finally {
      delete interaction.pending;
    }
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        observedAt: new Date().toISOString(),
        result: interaction.result,
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ||
      diagnostic.code === "QUEUE_RECOVERING"
        ? 503
        : diagnostic.code === "WEB_QUICK_RUN_INTENT_INVALID" ||
            diagnostic.code === "TRIGGER_LABEL_INVALID"
          ? 400
          : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        diagnostic,
      }),
      "application/json; charset=utf-8",
    );
  }
}

async function readTriggerIntent(
  request: IncomingMessage,
): Promise<TriggerIntent> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > PROTOCOL_FRAME_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_TRIGGER_INTENT_INVALID",
        message: "Trigger intent exceeds the bounded browser request limit.",
        evidence: { maximumBytes: PROTOCOL_FRAME_BYTES },
        nextAction:
          "Shorten the Trigger input to fit one bounded browser request.",
      });
    }
    chunks.push(bytes);
  }
  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_TRIGGER_INTENT_INVALID",
      message: "Trigger intent is not valid JSON.",
      evidence: { path: "/" },
      nextAction: "Submit one ordinary Trigger Definition interaction.",
    });
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new QueueDiagnosticError({
      code: "WEB_TRIGGER_INTENT_INVALID",
      message: "Trigger intent must be one structured object.",
      evidence: { path: "/" },
      nextAction: "Submit one ordinary Trigger Definition interaction.",
    });
  }
  const record = value as Readonly<Record<string, unknown>>;
  const fields = Object.keys(record).sort();
  const permitted = new Set([
    "cursor",
    "definitionId",
    "inputDocument",
    "interactionId",
    "label",
  ]);
  if (
    fields.some((field) => !permitted.has(field)) ||
    typeof record.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(record.interactionId) ||
    typeof record.definitionId !== "string" ||
    record.definitionId.length === 0 ||
    typeof record.inputDocument !== "string" ||
    (record.label !== undefined && typeof record.label !== "string") ||
    (record.cursor !== undefined &&
      (typeof record.cursor !== "string" || record.cursor.length === 0))
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_TRIGGER_INTENT_INVALID",
      message: "Trigger intent has an invalid or unknown field.",
      evidence: { path: "/", fields: fields.join(",") },
      nextAction:
        "Submit only one interaction identity, stable enabled Definition identity, exact JSON input document, optional Label, and optional Queue-issued validation cursor.",
    });
  }
  return {
    interactionId: record.interactionId,
    definitionId: record.definitionId,
    inputDocument: record.inputDocument,
    ...(record.label === undefined ? {} : { label: record.label as string }),
    ...(record.cursor === undefined ? {} : { cursor: record.cursor as string }),
  };
}

async function handleTriggerIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: TriggerInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }

  let intent: TriggerIntent;
  let interaction: TriggerInteraction;
  try {
    intent = await readTriggerIntent(request);
    interaction = interactions.bind(intent);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }

  try {
    const input = parseTriggerInputDocument(intent.inputDocument);
    const job = await requestQueueTrigger(
      env,
      intent.definitionId,
      intent.interactionId,
      input,
      TRIGGER_DIAGNOSTIC_LIMIT,
      intent.cursor,
      intent.label,
    );
    interaction.job = job;
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        job,
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ||
      diagnostic.code === "QUEUE_RECOVERING"
        ? 503
        : diagnostic.code === "DEFINITION_NOT_FOUND"
          ? 404
          : diagnostic.code === "TRIGGER_INPUT_MALFORMED" ||
              diagnostic.code === "TRIGGER_LABEL_INVALID"
            ? 400
            : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        diagnostic,
      }),
      "application/json; charset=utf-8",
    );
  }
}

async function readScheduleLifecycleIntent(
  request: IncomingMessage,
): Promise<ScheduleLifecycleIntent> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > MAX_CANCELLATION_INTENT_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_SCHEDULE_LIFECYCLE_INTENT_INVALID",
        message: "Schedule lifecycle intent exceeds the browser request limit.",
        evidence: { maximumBytes: MAX_CANCELLATION_INTENT_BYTES },
        nextAction:
          "Select the Schedule again and confirm one lifecycle action.",
      });
    }
    chunks.push(bytes);
  }
  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_LIFECYCLE_INTENT_INVALID",
      message: "Schedule lifecycle intent is not valid JSON.",
      evidence: {},
      nextAction: "Select the Schedule again and confirm one lifecycle action.",
    });
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_LIFECYCLE_INTENT_INVALID",
      message: "Schedule lifecycle intent must be one structured object.",
      evidence: {},
      nextAction: "Select the Schedule again and confirm one lifecycle action.",
    });
  }
  const record = value as Readonly<Record<string, unknown>>;
  const fields = Object.keys(record).sort();
  const actions = new Set<ScheduleLifecycleAction>([
    "enable",
    "disable",
    "archive",
    "restore",
  ]);
  if (
    fields.length !== 3 ||
    fields[0] !== "action" ||
    fields[1] !== "interactionId" ||
    fields[2] !== "scheduleId" ||
    typeof record.action !== "string" ||
    !actions.has(record.action as ScheduleLifecycleAction) ||
    typeof record.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(record.interactionId) ||
    typeof record.scheduleId !== "string" ||
    record.scheduleId.length === 0
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_LIFECYCLE_INTENT_INVALID",
      message: "Schedule lifecycle intent has an invalid or unknown field.",
      evidence: { fields: fields.join(",") },
      nextAction:
        "Submit one complete Schedule identity, interaction identity, and valid lifecycle action.",
    });
  }
  return {
    interactionId: record.interactionId,
    scheduleId: record.scheduleId,
    action: record.action as ScheduleLifecycleAction,
  };
}

async function handleScheduleLifecycleIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: ScheduleLifecycleInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }

  let intent: ScheduleLifecycleIntent;
  let interaction: ScheduleLifecycleInteraction;
  try {
    intent = await readScheduleLifecycleIntent(request);
    interaction = interactions.bind(intent);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }

  try {
    let lifecycle: ScheduleLifecycleResult;
    if (interaction.result !== undefined) {
      lifecycle = interaction.result;
    } else if (interaction.pending !== undefined) {
      lifecycle = await interaction.pending;
    } else {
      interaction.pending =
        intent.action === "enable"
          ? requestQueueScheduleEnable(env, intent.scheduleId)
          : intent.action === "disable"
            ? requestQueueScheduleDisable(env, intent.scheduleId)
            : intent.action === "archive"
              ? requestQueueScheduleArchive(env, intent.scheduleId)
              : requestQueueScheduleRestore(env, intent.scheduleId);
      try {
        lifecycle = await interaction.pending;
        interaction.result = lifecycle;
      } finally {
        delete interaction.pending;
      }
    }
    let schedule;
    let refreshDiagnostic: QueueDiagnostic | undefined;
    try {
      schedule = await scheduleProjectionForIdentity(env, intent.scheduleId);
    } catch (error) {
      refreshDiagnostic = asDiagnostic(error);
    }
    const statusChangedAfterLifecycle =
      schedule !== undefined && schedule.inspection.status !== lifecycle.status
        ? {
            lifecycleStatus: lifecycle.status,
            refreshedStatus: schedule.inspection.status,
          }
        : undefined;
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        lifecycle,
        ...(schedule === undefined ? {} : { schedule }),
        ...(statusChangedAfterLifecycle === undefined
          ? {}
          : { statusChangedAfterLifecycle }),
        ...(refreshDiagnostic === undefined ? {} : { refreshDiagnostic }),
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    const schedule =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ||
      diagnostic.code === "SCHEDULE_NOT_FOUND"
        ? undefined
        : await scheduleProjectionForIdentity(env, intent.scheduleId).catch(
            () => undefined,
          );
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE"
        ? 503
        : diagnostic.code === "SCHEDULE_NOT_FOUND"
          ? 404
          : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        diagnostic,
        ...(schedule === undefined ? {} : { schedule }),
      }),
      "application/json; charset=utf-8",
    );
  }
}

async function readDefinitionLifecycleIntent(
  request: IncomingMessage,
): Promise<DefinitionLifecycleIntent> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > MAX_CANCELLATION_INTENT_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_DEFINITION_LIFECYCLE_INTENT_INVALID",
        message:
          "Definition lifecycle intent exceeds the browser request limit.",
        evidence: { maximumBytes: MAX_CANCELLATION_INTENT_BYTES },
        nextAction:
          "Select the Definition again and confirm one lifecycle action.",
      });
    }
    chunks.push(bytes);
  }
  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_LIFECYCLE_INTENT_INVALID",
      message: "Definition lifecycle intent is not valid JSON.",
      evidence: {},
      nextAction:
        "Select the Definition again and confirm one lifecycle action.",
    });
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_LIFECYCLE_INTENT_INVALID",
      message: "Definition lifecycle intent must be one structured object.",
      evidence: {},
      nextAction:
        "Select the Definition again and confirm one lifecycle action.",
    });
  }
  const record = value as Readonly<Record<string, unknown>>;
  const fields = Object.keys(record).sort();
  const actions = new Set<DefinitionLifecycleAction>([
    "enable",
    "disable",
    "archive",
    "restore",
  ]);
  const permitted = new Set([
    "action",
    "cursor",
    "definitionId",
    "interactionId",
    "limit",
  ]);
  const action = record.action as DefinitionLifecycleAction;
  const archiveFieldsValid =
    action === "archive"
      ? typeof record.limit === "number" &&
        Number.isSafeInteger(record.limit) &&
        record.limit === DEFINITION_LIFECYCLE_DIAGNOSTIC_LIMIT &&
        (record.cursor === undefined ||
          (typeof record.cursor === "string" && record.cursor.length > 0))
      : record.limit === undefined && record.cursor === undefined;
  if (
    fields.some((field) => !permitted.has(field)) ||
    typeof record.action !== "string" ||
    !actions.has(action) ||
    typeof record.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(record.interactionId) ||
    typeof record.definitionId !== "string" ||
    record.definitionId.length === 0 ||
    !archiveFieldsValid
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_LIFECYCLE_INTENT_INVALID",
      message: "Definition lifecycle intent has an invalid or unknown field.",
      evidence: { fields: fields.join(",") },
      nextAction:
        "Submit one complete Definition identity, interaction identity, valid action, and only the fixed archive continuation fields when archiving.",
    });
  }
  return {
    interactionId: record.interactionId,
    definitionId: record.definitionId,
    action,
    ...(action === "archive"
      ? {
          limit: record.limit as number,
          ...(record.cursor === undefined
            ? {}
            : { cursor: record.cursor as string }),
        }
      : {}),
  };
}

async function handleDefinitionLifecycleIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: DefinitionLifecycleInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }

  let intent: DefinitionLifecycleIntent;
  let interaction: DefinitionLifecycleInteraction;
  try {
    intent = await readDefinitionLifecycleIntent(request);
    interaction = interactions.bind(intent);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }

  try {
    let lifecycle: DefinitionLifecycleResult;
    if (interaction.result !== undefined) {
      lifecycle = interaction.result;
    } else if (interaction.pending !== undefined) {
      if (interaction.pendingCursor !== intent.cursor) {
        throw new QueueDiagnosticError({
          code: "WEB_DEFINITION_LIFECYCLE_INTENT_IN_PROGRESS",
          message:
            "This Definition lifecycle interaction is still processing another archive page.",
          evidence: {
            interactionId: intent.interactionId,
            definitionId: intent.definitionId,
          },
          nextAction:
            "Wait for the current response, then retry the same Queue-issued archive continuation if it is still required.",
        });
      }
      lifecycle = await interaction.pending;
    } else {
      if (intent.cursor === undefined) delete interaction.pendingCursor;
      else interaction.pendingCursor = intent.cursor;
      interaction.pending =
        intent.action === "enable"
          ? requestQueueDefinitionEnable(env, intent.definitionId)
          : intent.action === "disable"
            ? requestQueueDefinitionDisable(env, intent.definitionId)
            : intent.action === "archive"
              ? requestQueueDefinitionArchive(
                  env,
                  intent.definitionId,
                  intent.limit,
                  intent.cursor,
                )
              : requestQueueDefinitionRestore(env, intent.definitionId);
      try {
        lifecycle = await interaction.pending;
        interaction.result = lifecycle;
      } finally {
        delete interaction.pending;
        delete interaction.pendingCursor;
      }
    }
    let definition;
    let refreshDiagnostic: QueueDiagnostic | undefined;
    try {
      definition = await definitionProjectionForIdentity(
        env,
        intent.definitionId,
      );
    } catch (error) {
      refreshDiagnostic = asDiagnostic(error);
    }
    const statusChangedAfterLifecycle =
      definition !== undefined &&
      definition.inspection.status !== lifecycle.status
        ? {
            lifecycleStatus: lifecycle.status,
            refreshedStatus: definition.inspection.status,
          }
        : undefined;
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        lifecycle,
        ...(definition === undefined ? {} : { definition }),
        ...(statusChangedAfterLifecycle === undefined
          ? {}
          : { statusChangedAfterLifecycle }),
        ...(refreshDiagnostic === undefined ? {} : { refreshDiagnostic }),
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    const definition =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ||
      diagnostic.code === "DEFINITION_NOT_FOUND"
        ? undefined
        : await definitionProjectionForIdentity(env, intent.definitionId).catch(
            () => undefined,
          );
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE"
        ? 503
        : diagnostic.code === "DEFINITION_NOT_FOUND"
          ? 404
          : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        diagnostic,
        ...(definition === undefined ? {} : { definition }),
      }),
      "application/json; charset=utf-8",
    );
  }
}

interface DefinitionApplyIntent {
  readonly interactionId: string;
  readonly definition: DefinitionApplyDocument;
  readonly cursor?: string;
}

async function readDefinitionApplyIntent(
  request: IncomingMessage,
): Promise<DefinitionApplyIntent> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > PROTOCOL_FRAME_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_DEFINITION_APPLY_INTENT_INVALID",
        message: "Definition apply intent exceeds the browser request limit.",
        evidence: { maximumBytes: PROTOCOL_FRAME_BYTES },
        nextAction:
          "Shorten the self-contained Definition apply fields to fit one bounded request.",
      });
    }
    chunks.push(bytes);
  }

  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_APPLY_INTENT_INVALID",
      message: "Definition apply intent is not valid JSON.",
      evidence: { path: "/" },
      nextAction: "Submit one ordinary Definition editor interaction.",
    });
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_APPLY_INTENT_INVALID",
      message: "Definition apply intent must be one structured object.",
      evidence: { path: "/" },
      nextAction: "Submit one ordinary Definition editor interaction.",
    });
  }
  const record = value as Readonly<Record<string, unknown>>;
  const fields = Object.keys(record).sort();
  const permitted = new Set(["cursor", "definition", "interactionId"]);
  if (
    fields.some((field) => !permitted.has(field)) ||
    typeof record.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(record.interactionId) ||
    !Object.hasOwn(record, "definition") ||
    (record.cursor !== undefined &&
      (typeof record.cursor !== "string" || record.cursor.length === 0))
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_DEFINITION_APPLY_INTENT_INVALID",
      message: "Definition apply intent has an invalid or unknown field.",
      evidence: { path: "/", fields: fields.join(",") },
      nextAction:
        "Submit only one interaction identity, the complete Definition fields, and an optional Queue-issued continuation.",
    });
  }
  const definition = parseDefinitionApplyPayload(record.definition);
  return {
    interactionId: record.interactionId,
    definition,
    ...(record.cursor === undefined ? {} : { cursor: record.cursor as string }),
  };
}

async function handleDefinitionApplyIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: DefinitionApplyInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }

  let intent: DefinitionApplyIntent;
  let interaction: DefinitionApplyInteraction;
  try {
    intent = await readDefinitionApplyIntent(request);
    interaction = interactions.bind(intent.interactionId, intent.definition);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }

  try {
    let apply: DefinitionApplyResult;
    if (intent.definition.definitionId === undefined) {
      if (interaction.result !== undefined) {
        apply = interaction.result;
      } else {
        interaction.pending ??= requestQueueDefinitionApply(
          env,
          intent.definition,
          DEFINITION_APPLY_DIAGNOSTIC_LIMIT,
          intent.cursor,
        );
        try {
          apply = await interaction.pending;
          interaction.result = apply;
        } finally {
          delete interaction.pending;
        }
      }
    } else {
      apply = await requestQueueDefinitionApply(
        env,
        intent.definition,
        DEFINITION_APPLY_DIAGNOSTIC_LIMIT,
        intent.cursor,
      );
    }
    send(
      request,
      response,
      200,
      JSON.stringify({
        ok: true,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        apply,
      }),
      "application/json; charset=utf-8",
    );
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE"
        ? 503
        : diagnostic.code === "DEFINITION_NOT_FOUND"
          ? 404
          : diagnostic.code === "DEFINITION_APPLY_INVALID"
            ? 400
            : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        diagnostic,
      }),
      "application/json; charset=utf-8",
    );
  }
}

async function readScheduleApplyIntent(
  request: IncomingMessage,
): Promise<ReturnType<typeof parseWebScheduleApplyIntent>> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > PROTOCOL_FRAME_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_SCHEDULE_APPLY_INTENT_INVALID",
        message: "Schedule editor intent exceeds the browser request limit.",
        evidence: { maximumBytes: PROTOCOL_FRAME_BYTES },
        nextAction:
          "Shorten the exact Trigger JSON or Label to fit one bounded request.",
      });
    }
    chunks.push(bytes);
  }
  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_SCHEDULE_APPLY_INTENT_INVALID",
      message: "Schedule editor intent is not valid JSON.",
      evidence: { path: "/" },
      nextAction: "Submit the guided Schedule editor fields again.",
    });
  }
  return parseWebScheduleApplyIntent(value);
}

async function handleScheduleApplyIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: WebScheduleInteractions,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }

  let intent: ReturnType<typeof parseWebScheduleApplyIntent>;
  let interaction: ReturnType<WebScheduleInteractions["bind"]>;
  try {
    intent = await readScheduleApplyIntent(request);
    interaction = interactions.bind(intent);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }

  try {
    let apply: ScheduleApplyResult;
    if (interaction.document.scheduleId === undefined) {
      if (interaction.apply === undefined) {
        interaction.applyPending ??= requestQueueScheduleApply(
          env,
          interaction.document,
        );
        try {
          interaction.apply = await interaction.applyPending;
        } finally {
          delete interaction.applyPending;
        }
      }
      apply = interaction.apply;
    } else {
      interaction.applyPending ??= requestQueueScheduleApply(
        env,
        interaction.document,
      );
      try {
        apply = await interaction.applyPending;
      } finally {
        delete interaction.applyPending;
      }
    }
    if (!interaction.enable) {
      send(
        request,
        response,
        200,
        JSON.stringify({
          ok: true,
          outcome: apply.status === "disabled" ? "applied_disabled" : "applied",
          observedAt: new Date().toISOString(),
          interactionId: intent.interactionId,
          apply,
          ...(interaction.relativeConversion === undefined
            ? {}
            : { relativeConversion: interaction.relativeConversion }),
        }),
        "application/json; charset=utf-8",
      );
      return;
    }

    try {
      if (interaction.enableResult === undefined) {
        interaction.enablePending ??= requestQueueScheduleEnable(
          env,
          apply.scheduleId,
        );
        try {
          interaction.enableResult = await interaction.enablePending;
        } finally {
          delete interaction.enablePending;
        }
      }
      send(
        request,
        response,
        200,
        JSON.stringify({
          ok: true,
          outcome: "applied_and_enabled",
          observedAt: new Date().toISOString(),
          interactionId: intent.interactionId,
          apply,
          enable: interaction.enableResult,
          ...(interaction.relativeConversion === undefined
            ? {}
            : { relativeConversion: interaction.relativeConversion }),
        }),
        "application/json; charset=utf-8",
      );
    } catch (error) {
      const enableDiagnostic = asDiagnostic(error);
      send(
        request,
        response,
        200,
        JSON.stringify({
          ok: true,
          outcome: "partial_success",
          observedAt: new Date().toISOString(),
          interactionId: intent.interactionId,
          apply,
          durableSchedule: {
            scheduleId: apply.scheduleId,
            revision: apply.revision,
            status: apply.status,
          },
          enableDiagnostic,
          ...(interaction.relativeConversion === undefined
            ? {}
            : { relativeConversion: interaction.relativeConversion }),
        }),
        "application/json; charset=utf-8",
      );
    }
  } catch (error) {
    const diagnostic = asDiagnostic(error);
    const statusCode =
      diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE" ||
      diagnostic.code === "QUEUE_RECOVERING"
        ? 503
        : diagnostic.code === "SCHEDULE_APPLY_INVALID" ||
            diagnostic.code === "TRIGGER_INPUT_MALFORMED" ||
            diagnostic.code === "WEB_SCHEDULE_APPLY_INTENT_INVALID"
          ? 400
          : diagnostic.code === "SCHEDULE_DEFINITION_NOT_FOUND"
            ? 404
            : 409;
    send(
      request,
      response,
      statusCode,
      JSON.stringify({
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        diagnostic,
      }),
      "application/json; charset=utf-8",
    );
  }
}

type StartupAction = "start" | "restart" | "stop" | "remove";

interface StartupActionAvailability {
  readonly available: boolean;
  readonly expectedOutcome: string;
  readonly unavailableReason: string | null;
}

interface SystemProjection {
  readonly observedAt: string;
  readonly queueStatus: QueueStatus | null;
  readonly queueDiagnostic: QueueDiagnostic | null;
  readonly startup: StartupStatusResult | null;
  readonly startupDiagnostic: QueueDiagnostic | null;
  readonly startupActions: {
    readonly observationFingerprint: string;
    readonly start: StartupActionAvailability;
    readonly restart: StartupActionAvailability;
    readonly stop: StartupActionAvailability;
    readonly remove: StartupActionAvailability;
  };
}

function sanitizeStartupBrowserEvidence<T>(
  value: T,
  retryAction?: StartupAction,
): T {
  const sanitize = (candidate: unknown): unknown => {
    if (Array.isArray(candidate)) return candidate.map(sanitize);
    if (typeof candidate === "object" && candidate !== null) {
      return Object.fromEntries(
        Object.entries(candidate)
          .filter(([key]) => !["output", "stdout", "stderr"].includes(key))
          .map(([key, nested]) => [key, sanitize(nested)]),
      );
    }
    if (
      typeof candidate === "string" &&
      /(?:\/bin\/launchctl|\/usr\/bin\/systemctl|\blaunchctl\b|\bsystemctl\b)/u.test(
        candidate,
      )
    ) {
      const retry =
        retryAction === undefined
          ? "refresh System and choose the lifecycle-valid Startup action"
          : `refresh System, then retry ${retryAction === "start" ? "Start" : retryAction === "restart" ? "Restart" : retryAction === "stop" ? "Stop" : "Remove integration"}`;
      return `Inspect the identified platform service in an owner-local terminal, resolve the reported service error, ${retry}.`;
    }
    return candidate;
  };
  const sanitized = sanitize(value) as T;
  if (
    retryAction === "remove" &&
    typeof value === "object" &&
    value !== null &&
    "code" in value &&
    "message" in value &&
    "evidence" in value &&
    "nextAction" in value
  ) {
    const diagnostic = value as unknown as QueueDiagnostic;
    if (
      diagnostic.code === "STARTUP_SERVICE_CONTROL_FAILED" &&
      diagnostic.evidence.operation === "reload"
    ) {
      return {
        ...(sanitized as QueueDiagnostic),
        nextAction:
          "Reload the identified platform user's service-manager configuration and confirm the integration is absent; if cleanup cannot be confirmed, run 'omqueue startup start' followed by 'omqueue startup remove'.",
      } as T;
    }
    if (
      diagnostic.code === "STARTUP_SERVICE_CONTROL_FAILED" ||
      diagnostic.code === "STARTUP_SERVICE_STOP_FAILED"
    ) {
      return {
        ...(sanitized as QueueDiagnostic),
        nextAction:
          "Inspect the identified platform service in an owner-local terminal, resolve the stop failure, then retry 'omqueue startup remove'.",
      } as T;
    }
  }
  return sanitized;
}

function startupObservationFingerprint(
  startup: StartupStatusResult | null,
  startupDiagnostic: QueueDiagnostic | null,
): string {
  return hashUtf8(
    canonicalJson({
      startup:
        startup === null
          ? null
          : {
              adapter: startup.adapter,
              installation: startup.installation,
              platformService: startup.platformService,
              queue: startup.queue,
              ownership: startup.ownership,
            },
      startupDiagnostic,
    }),
  );
}

function startupActionAvailability(
  startup: StartupStatusResult | null,
  startupDiagnostic: QueueDiagnostic | null,
): SystemProjection["startupActions"] {
  const observationFingerprint = startupObservationFingerprint(
    startup,
    startupDiagnostic,
  );
  const startExpected =
    "Install or converge the owner-private manifest, delegate to the platform service, and verify that its PID owns a ready Queue.";
  const restartExpected =
    "Restart the matching adapter-owned Queue daemon, preserve Attempt supervisors, and verify that the replacement service PID owns a ready Queue.";
  const stopExpected =
    "Disable and stop the matching installed service while retaining its manifest and all durable Queue state for an explicit later Start.";
  const removeExpected =
    "Remove only the owned launchd or systemd Startup integration while preserving Host configuration, Jobs, Schedules, artifacts, and history.";
  if (startup === null) {
    const reason =
      startupDiagnostic?.nextAction ??
      "Obtain a complete Startup observation before choosing a service action.";
    return {
      observationFingerprint,
      start: {
        available: false,
        expectedOutcome: startExpected,
        unavailableReason: reason,
      },
      restart: {
        available: false,
        expectedOutcome: restartExpected,
        unavailableReason: reason,
      },
      stop: {
        available: false,
        expectedOutcome: stopExpected,
        unavailableReason: reason,
      },
      remove: {
        available: false,
        expectedOutcome: removeExpected,
        unavailableReason: reason,
      },
    };
  }
  const observationSafe =
    startup.installation.state !== "observation_failed" &&
    startup.platformService.state !== "observation_failed";
  const ownershipSafe =
    startup.ownership.state !== "foreground" &&
    startup.ownership.state !== "mismatch";
  const startAvailable =
    observationSafe &&
    ownershipSafe &&
    (startup.installation.state === "not_installed" ||
      startup.installation.state === "manifest_drift" ||
      startup.platformService.state === "stopped");
  const restartAvailable =
    observationSafe &&
    startup.installation.state === "installed" &&
    startup.platformService.state === "running" &&
    startup.queue.state === "available" &&
    startup.ownership.state === "service";
  const removeAvailable = restartAvailable;
  return {
    observationFingerprint,
    start: {
      available: startAvailable,
      expectedOutcome: startExpected,
      unavailableReason: startAvailable
        ? null
        : startup.ownership.state === "foreground"
          ? startup.ownership.nextAction
          : startup.ownership.state === "mismatch"
            ? startup.ownership.nextAction
            : "Start is available only for absent, stopped, or drifted integration under an unambiguous ownership observation.",
    },
    restart: {
      available: restartAvailable,
      expectedOutcome: restartExpected,
      unavailableReason: restartAvailable
        ? null
        : startup.ownership.state === "foreground"
          ? startup.ownership.nextAction
          : startup.ownership.state === "mismatch"
            ? startup.ownership.nextAction
            : "Restart is available only for a matching installed adapter-owned daemon.",
    },
    stop: {
      available: restartAvailable,
      expectedOutcome: stopExpected,
      unavailableReason: restartAvailable
        ? null
        : startup.queue.state === "unavailable"
          ? "Stop requires a responding Queue so every active Attempt and Execution hold can be checked without implicit Cancellation."
          : startup.ownership.state === "foreground" ||
              startup.ownership.state === "mismatch"
            ? startup.ownership.nextAction
            : startup.installation.state === "manifest_drift"
              ? startup.installation.nextAction
              : "Stop is available only for a matching installed, running, adapter-owned Queue daemon.",
    },
    remove: {
      available: removeAvailable,
      expectedOutcome: removeExpected,
      unavailableReason: removeAvailable
        ? null
        : startup.queue.state === "unavailable"
          ? "Remove integration requires a responding Queue so every active Attempt blocker can be checked without implicit Cancellation."
          : startup.ownership.state === "foreground" ||
              startup.ownership.state === "mismatch"
            ? startup.ownership.nextAction
            : startup.installation.state === "manifest_drift"
              ? startup.installation.nextAction
              : "Remove integration is available only for a matching installed, running, adapter-owned Queue daemon.",
    },
  };
}

async function systemProjection(
  env: NodeJS.ProcessEnv,
  readQueueStatus: (env: NodeJS.ProcessEnv) => Promise<QueueStatus>,
  readStartupStatus: (
    env: NodeJS.ProcessEnv,
    queueStatus: QueueStatus | null,
    queueDiagnostic: QueueDiagnostic | null,
  ) => Promise<StartupStatusResult>,
): Promise<SystemProjection> {
  let queueStatus: QueueStatus | null = null;
  let queueDiagnostic: QueueDiagnostic | null = null;
  try {
    queueStatus = await readQueueStatus(env);
  } catch (error) {
    queueDiagnostic = asDiagnostic(error);
  }
  let startup: StartupStatusResult | null = null;
  let startupDiagnostic: QueueDiagnostic | null = null;
  try {
    startup = await readStartupStatus(env, queueStatus, queueDiagnostic);
  } catch (error) {
    startupDiagnostic = asDiagnostic(error);
  }
  const browserStartup = sanitizeStartupBrowserEvidence(startup);
  const browserStartupDiagnostic =
    sanitizeStartupBrowserEvidence(startupDiagnostic);
  return {
    observedAt: new Date().toISOString(),
    queueStatus,
    queueDiagnostic,
    startup: browserStartup,
    startupDiagnostic: browserStartupDiagnostic,
    startupActions: startupActionAvailability(
      browserStartup,
      browserStartupDiagnostic,
    ),
  };
}

interface StartupControlIntent {
  readonly action: StartupAction;
  readonly interactionId: string;
  readonly observationFingerprint: string;
  readonly cursor?: string;
}

interface StartupControlOutcome {
  readonly ok: boolean;
  readonly observedAt: string;
  readonly interactionId: string;
  readonly action: StartupAction;
  readonly observationFingerprint: string;
  readonly result?:
    StartupStartResult | StartupStopResult | StartupRemoveResult;
  readonly diagnostic?: QueueDiagnostic;
  readonly continuation?: { readonly cursor: string; readonly limit: number };
  readonly platformOutcome?: "unchanged" | "stopped" | "removed" | "partial";
  readonly projection: SystemProjection;
}

interface StartupControlInteraction {
  readonly action: StartupAction;
  readonly observationFingerprint: string;
  readonly pages: Map<string, StartupControlOutcome>;
  readonly pending: Map<string, Promise<StartupControlOutcome>>;
  nextCursor?: string;
  settledCursor?: string;
  outcome?: StartupControlOutcome;
}

class StartupControlInteractions {
  readonly #interactions = new Map<string, StartupControlInteraction>();

  bind(intent: StartupControlIntent): StartupControlInteraction {
    const existing = this.#interactions.get(intent.interactionId);
    if (existing !== undefined) {
      if (
        existing.action !== intent.action ||
        existing.observationFingerprint !== intent.observationFingerprint
      ) {
        throw new QueueDiagnosticError({
          code: "WEB_STARTUP_INTENT_CONFLICT",
          message:
            "Startup interaction identity is already bound to another action or ownership observation.",
          evidence: {
            interactionId: intent.interactionId,
            action: intent.action,
            boundAction: existing.action,
            observationFingerprint: intent.observationFingerprint,
            boundObservationFingerprint: existing.observationFingerprint,
          },
          nextAction:
            "Retry the original unchanged Startup interaction, or refresh System and separately confirm a new action.",
        });
      }
      return existing;
    }
    if (this.#interactions.size >= MAX_STARTUP_INTERACTIONS) {
      throw new QueueDiagnosticError({
        code: "WEB_STARTUP_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Startup interaction.",
        evidence: { maximum: MAX_STARTUP_INTERACTIONS },
        nextAction:
          "Finish current work, then restart 'omqueue web' before confirming another Startup action.",
      });
    }
    const interaction = {
      action: intent.action,
      observationFingerprint: intent.observationFingerprint,
      pages: new Map<string, StartupControlOutcome>(),
      pending: new Map<string, Promise<StartupControlOutcome>>(),
    };
    this.#interactions.set(intent.interactionId, interaction);
    return interaction;
  }
}

function assertUniqueJsonObjectFields(text: string): void {
  const stack: Array<
    | { readonly type: "array" }
    | {
        readonly type: "object";
        readonly keys: Set<string>;
        expectingKey: boolean;
      }
  > = [];
  for (let index = 0; index < text.length; index += 1) {
    const token = text[index];
    if (token === '"') {
      const start = index;
      index += 1;
      while (index < text.length) {
        if (text[index] === "\\") {
          index += 2;
          continue;
        }
        if (text[index] === '"') break;
        index += 1;
      }
      const frame = stack.at(-1);
      if (frame?.type === "object" && frame.expectingKey) {
        const key = JSON.parse(text.slice(start, index + 1)) as string;
        if (frame.keys.has(key)) throw new Error(`duplicate field ${key}`);
        frame.keys.add(key);
        frame.expectingKey = false;
      }
      continue;
    }
    if (token === "{") {
      stack.push({ type: "object", keys: new Set(), expectingKey: true });
    } else if (token === "[") {
      stack.push({ type: "array" });
    } else if (token === "}" || token === "]") {
      stack.pop();
    } else if (token === ",") {
      const frame = stack.at(-1);
      if (frame?.type === "object") frame.expectingKey = true;
    }
  }
}

async function readStartupControlIntent(
  request: IncomingMessage,
): Promise<StartupControlIntent> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > MAX_STARTUP_INTENT_BYTES) {
      throw new QueueDiagnosticError({
        code: "WEB_STARTUP_INTENT_INVALID",
        message: "Startup intent exceeds the browser request limit.",
        evidence: { maximumBytes: MAX_STARTUP_INTENT_BYTES },
        nextAction:
          "Submit one bounded confirmed Start, Restart, Stop, or Remove integration intent.",
      });
    }
    chunks.push(bytes);
  }
  const text = Buffer.concat(chunks).toString("utf8");
  let value: unknown;
  try {
    assertUniqueJsonObjectFields(text);
    value = JSON.parse(text) as unknown;
  } catch {
    throw new QueueDiagnosticError({
      code: "WEB_STARTUP_INTENT_INVALID",
      message: "Startup intent is not valid JSON.",
      evidence: { path: "/" },
      nextAction:
        "Submit one confirmed Start, Restart, Stop, or Remove integration intent.",
    });
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new QueueDiagnosticError({
      code: "WEB_STARTUP_INTENT_INVALID",
      message: "Startup intent must be one structured object.",
      evidence: { path: "/" },
      nextAction:
        "Submit one confirmed Start, Restart, Stop, or Remove integration intent.",
    });
  }
  const record = value as Readonly<Record<string, unknown>>;
  const fields = Object.keys(record).sort();
  if (
    (fields.length !== 3 && fields.length !== 4) ||
    fields.some(
      (field) =>
        field !== "action" &&
        field !== "interactionId" &&
        field !== "observationFingerprint" &&
        field !== "cursor",
    ) ||
    typeof record.action !== "string" ||
    !STARTUP_ACTIONS.has(record.action as StartupAction) ||
    typeof record.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(record.interactionId) ||
    typeof record.observationFingerprint !== "string" ||
    !/^[0-9a-f]{64}$/u.test(record.observationFingerprint) ||
    (record.cursor !== undefined &&
      ((record.action !== "remove" && record.action !== "stop") ||
        typeof record.cursor !== "string" ||
        record.cursor.length === 0 ||
        Buffer.byteLength(record.cursor, "utf8") > 16 * 1024))
  ) {
    throw new QueueDiagnosticError({
      code: "WEB_STARTUP_INTENT_INVALID",
      message: "Startup intent has an invalid or unknown field.",
      evidence: { path: "/", fields: fields.join(",") },
      nextAction:
        "Submit only one action, interaction identity, and observed ownership fingerprint from System.",
    });
  }
  return {
    action: record.action as StartupAction,
    interactionId: record.interactionId,
    observationFingerprint: record.observationFingerprint,
    ...(typeof record.cursor === "string" ? { cursor: record.cursor } : {}),
  };
}

async function handleStartupControlIntent(
  request: IncomingMessage,
  response: ServerResponse,
  origin: string,
  env: NodeJS.ProcessEnv,
  interactions: StartupControlInteractions,
  readQueueStatus: (env: NodeJS.ProcessEnv) => Promise<QueueStatus>,
  readStartupStatus: (
    env: NodeJS.ProcessEnv,
    queueStatus: QueueStatus | null,
    queueDiagnostic: QueueDiagnostic | null,
  ) => Promise<StartupStatusResult>,
  startStartup: (env: NodeJS.ProcessEnv) => Promise<StartupStartResult>,
  restartStartup: (env: NodeJS.ProcessEnv) => Promise<StartupStartResult>,
  stopStartup: (
    env: NodeJS.ProcessEnv,
    limit: number,
    cursor?: string,
  ) => Promise<StartupStopResult>,
  removeStartup: (
    env: NodeJS.ProcessEnv,
    limit: number,
    cursor?: string,
  ) => Promise<StartupRemoveResult>,
): Promise<void> {
  if (
    request.headers.origin !== origin ||
    request.headers["sec-fetch-site"] !== "same-origin" ||
    request.headers["content-type"] !== "application/json"
  ) {
    send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
    return;
  }
  let intent: StartupControlIntent;
  let interaction: StartupControlInteraction;
  try {
    intent = await readStartupControlIntent(request);
    interaction = interactions.bind(intent);
  } catch (error) {
    sendJobDiagnostic(request, response, error);
    return;
  }
  const cursorKey = intent.cursor ?? "";
  if (
    (interaction.outcome !== undefined &&
      interaction.settledCursor !== cursorKey) ||
    (interaction.outcome === undefined &&
      !interaction.pages.has(cursorKey) &&
      !interaction.pending.has(cursorKey) &&
      ((interaction.nextCursor === undefined && intent.cursor !== undefined) ||
        (interaction.nextCursor !== undefined &&
          intent.cursor !== interaction.nextCursor)))
  ) {
    sendJobDiagnostic(
      request,
      response,
      new QueueDiagnosticError({
        code: "WEB_STARTUP_INTENT_CONFLICT",
        message: `Startup ${intent.action === "stop" ? "Stop" : "Remove integration"} continuation does not match this interaction's next bounded blocker page.`,
        evidence: { interactionId: intent.interactionId },
        nextAction: `Use only the next blocker action returned for this unchanged ${intent.action === "stop" ? "Stop" : "Remove integration"} interaction.`,
      }),
    );
    return;
  }
  const execute = async (): Promise<StartupControlOutcome> => {
    const before = await systemProjection(
      env,
      readQueueStatus,
      readStartupStatus,
    );
    if (
      before.startupActions.observationFingerprint !==
      intent.observationFingerprint
    ) {
      const diagnostic: QueueDiagnostic = {
        code: "WEB_STARTUP_OBSERVATION_CHANGED",
        message:
          "Startup integration or Queue ownership changed after this System observation.",
        evidence: {
          interactionId: intent.interactionId,
          action: intent.action,
          expectedObservationFingerprint: intent.observationFingerprint,
          observedObservationFingerprint:
            before.startupActions.observationFingerprint,
        },
        nextAction:
          "Review the refreshed System evidence and separately confirm a lifecycle-valid Startup action.",
      };
      return {
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        observationFingerprint: intent.observationFingerprint,
        diagnostic,
        ...(intent.action === "remove" || intent.action === "stop"
          ? { platformOutcome: "unchanged" as const }
          : {}),
        projection: before,
      };
    }
    const availability = before.startupActions[intent.action];
    if (!availability.available) {
      const actionName =
        intent.action === "start"
          ? "Start"
          : intent.action === "restart"
            ? "Restart"
            : intent.action === "stop"
              ? "Stop"
              : "Remove integration";
      const diagnostic: QueueDiagnostic = {
        code: "WEB_STARTUP_ACTION_UNAVAILABLE",
        message: `${actionName} is not valid for the observed Startup lifecycle and ownership state.`,
        evidence: {
          interactionId: intent.interactionId,
          action: intent.action,
          observationFingerprint: intent.observationFingerprint,
        },
        nextAction:
          availability.unavailableReason ??
          "Review System and choose only an available Startup action.",
      };
      return {
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        observationFingerprint: intent.observationFingerprint,
        diagnostic,
        ...(intent.action === "remove" || intent.action === "stop"
          ? { platformOutcome: "unchanged" as const }
          : {}),
        projection: before,
      };
    }
    try {
      const result =
        intent.action === "start"
          ? await startStartup(env)
          : intent.action === "restart"
            ? await restartStartup(env)
            : intent.action === "stop"
              ? await stopStartup(
                  env,
                  STARTUP_REMOVAL_DIAGNOSTIC_LIMIT,
                  intent.cursor,
                )
              : await removeStartup(
                  env,
                  STARTUP_REMOVAL_DIAGNOSTIC_LIMIT,
                  intent.cursor,
                );
      const projection = await systemProjection(
        env,
        readQueueStatus,
        readStartupStatus,
      );
      return {
        ok: true,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        observationFingerprint: intent.observationFingerprint,
        result,
        ...(intent.action === "remove"
          ? { platformOutcome: "removed" as const }
          : intent.action === "stop"
            ? { platformOutcome: "stopped" as const }
            : {}),
        projection,
      };
    } catch (error) {
      const diagnostic = sanitizeStartupBrowserEvidence(
        asDiagnostic(error),
        intent.action,
      );
      const nextCursor =
        (diagnostic.code === "STARTUP_ACTIVE_ATTEMPTS" ||
          diagnostic.code === "STARTUP_STOP_BLOCKED") &&
        typeof diagnostic.evidence.nextCursor === "string"
          ? diagnostic.evidence.nextCursor
          : undefined;
      const partial =
        intent.action === "remove"
          ? diagnostic.code === "STARTUP_MANIFEST_REMOVE_FAILED" ||
            diagnostic.code === "STARTUP_SERVICE_INSPECTION_FAILED" ||
            diagnostic.code === "STARTUP_SERVICE_STOP_FAILED" ||
            diagnostic.code === "STARTUP_SERVICE_CONTROL_FAILED"
          : intent.action === "stop" &&
            (diagnostic.code === "STARTUP_STOP_VERIFICATION_FAILED" ||
              diagnostic.code === "STARTUP_SERVICE_STOP_FAILED" ||
              diagnostic.code === "STARTUP_SERVICE_CONTROL_FAILED" ||
              (diagnostic.code === "STARTUP_STOP_ADMISSION_RESUME_FAILED" &&
                diagnostic.evidence.platformControlAttempted === true));
      const projection = await systemProjection(
        env,
        readQueueStatus,
        readStartupStatus,
      );
      return {
        ok: false,
        observedAt: new Date().toISOString(),
        interactionId: intent.interactionId,
        action: intent.action,
        observationFingerprint: intent.observationFingerprint,
        diagnostic,
        ...(nextCursor === undefined
          ? {}
          : {
              continuation: {
                cursor: nextCursor,
                limit: STARTUP_REMOVAL_DIAGNOSTIC_LIMIT,
              },
            }),
        ...(intent.action === "remove" || intent.action === "stop"
          ? {
              platformOutcome: partial
                ? ("partial" as const)
                : ("unchanged" as const),
            }
          : {}),
        projection,
      };
    }
  };
  let outcome = interaction.outcome ?? interaction.pages.get(cursorKey);
  if (outcome === undefined) {
    let pending = interaction.pending.get(cursorKey);
    if (pending === undefined) {
      pending = execute();
      interaction.pending.set(cursorKey, pending);
    }
    try {
      outcome = await pending;
      if (outcome.continuation !== undefined) {
        interaction.pages.set(cursorKey, outcome);
        interaction.nextCursor = outcome.continuation.cursor;
      } else {
        interaction.outcome = outcome;
        interaction.settledCursor = cursorKey;
      }
    } finally {
      interaction.pending.delete(cursorKey);
    }
  }
  send(
    request,
    response,
    outcome.ok ? 200 : 409,
    JSON.stringify(outcome),
    "application/json; charset=utf-8",
  );
}

function createRequestHandler(
  expectedHost: string,
  origin: string,
  basePath: string,
  authority: WebAuthority,
  interactions: CancellationInteractions,
  recoveryInteractions: RecoveryInteractions,
  definitionApplyInteractions: DefinitionApplyInteractions,
  definitionLifecycleInteractions: DefinitionLifecycleInteractions,
  quickRunInteractions: QuickRunInteractions,
  triggerInteractions: TriggerInteractions,
  scheduleInteractions: WebScheduleInteractions,
  scheduleLifecycleInteractions: ScheduleLifecycleInteractions,
  startupInteractions: StartupControlInteractions,
  observer: DashboardObserver,
  env: NodeJS.ProcessEnv,
  readQueueStatus: (env: NodeJS.ProcessEnv) => Promise<QueueStatus>,
  readStartupStatus: (
    env: NodeJS.ProcessEnv,
    queueStatus: QueueStatus | null,
    queueDiagnostic: QueueDiagnostic | null,
  ) => Promise<StartupStatusResult>,
  startStartup: (env: NodeJS.ProcessEnv) => Promise<StartupStartResult>,
  restartStartup: (env: NodeJS.ProcessEnv) => Promise<StartupStartResult>,
  stopStartup: (
    env: NodeJS.ProcessEnv,
    limit: number,
    cursor?: string,
  ) => Promise<StartupStopResult>,
  removeStartup: (
    env: NodeJS.ProcessEnv,
    limit: number,
    cursor?: string,
  ) => Promise<StartupRemoveResult>,
): (request: IncomingMessage, response: ServerResponse) => Promise<void> {
  const rootPath = `${basePath}/`;
  const bootstrapPrefix = `${basePath}/bootstrap/`;
  const stylesheetPath = `${basePath}/style.css`;
  const scriptPath = `${basePath}/app.js`;
  const eventPath = `${basePath}/events`;
  const jobsPath = `${basePath}/jobs`;
  const jobsDataPath = `${basePath}/jobs-data`;
  const schedulesPath = `${basePath}/schedules`;
  const schedulesDataPath = `${basePath}/schedules-data`;
  const systemPath = `${basePath}/system`;
  const systemDataPath = `${basePath}/system-data`;
  const startupControlPath = `${basePath}/startup-control`;
  const scheduleDataPath = `${basePath}/schedule-data`;
  const scheduleApplyPath = `${basePath}/schedule-apply`;
  const scheduleLifecyclePath = `${basePath}/schedule-lifecycle`;
  const runPath = `${basePath}/run`;
  const quickRunPath = `${basePath}/quick-run`;
  const quickRunPreviewPath = `${basePath}/quick-run-preview`;
  const runDefinitionsDataPath = `${basePath}/run-definitions-data`;
  const triggerDefinitionPath = `${basePath}/trigger-definition`;
  const definitionsPath = `${basePath}/definitions`;
  const definitionsDataPath = `${basePath}/definitions-data`;
  const definitionDataPath = `${basePath}/definition-data`;
  const definitionReadinessDataPath = `${basePath}/definition-readiness-data`;
  const definitionRevisionsDataPath = `${basePath}/definition-revisions-data`;
  const definitionReferencesDataPath = `${basePath}/definition-references-data`;
  const definitionExportPath = `${basePath}/definition-export`;
  const definitionApplyPath = `${basePath}/definition-apply`;
  const definitionLifecyclePath = `${basePath}/definition-lifecycle`;
  const jobDataPath = `${basePath}/job-data`;
  const outputEventsPath = `${basePath}/output-events`;
  const jobCancelPath = `${basePath}/job-cancel`;
  const jobRecoveryPath = `${basePath}/job-recovery`;

  return async (request, response) => {
    if (!requestBoundaryAccepted(request, expectedHost, origin)) {
      send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
      return;
    }

    const target = requestTarget(request, origin);
    if (target === undefined) {
      send(
        request,
        response,
        400,
        "Bad request.\n",
        "text/plain; charset=utf-8",
      );
      return;
    }

    const sessionAuthorized =
      authority.session !== undefined &&
      hasSessionCookie(request.headers.cookie, authority.session);

    if (!sessionAuthorized) {
      const suppliedBootstrap = target.pathname.startsWith(bootstrapPrefix)
        ? target.pathname.slice(bootstrapPrefix.length)
        : undefined;
      const bootstrapMatches =
        request.method === "GET" &&
        target.search === "" &&
        suppliedBootstrap !== undefined &&
        authority.bootstrap !== undefined &&
        sameSecret(suppliedBootstrap, authority.bootstrap);
      if (authority.session === undefined && bootstrapMatches) {
        authority.session = capability();
        authority.bootstrap = undefined;
        sendEmpty(response, 303, {
          Location: rootPath,
          "Set-Cookie": `${SESSION_COOKIE}=${authority.session}; HttpOnly; SameSite=Strict; Path=${rootPath}`,
        });
        return;
      }
      send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
      return;
    }

    if (target.pathname === startupControlPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleStartupControlIntent(
        request,
        response,
        origin,
        env,
        startupInteractions,
        readQueueStatus,
        readStartupStatus,
        startStartup,
        restartStartup,
        stopStartup,
        removeStartup,
      );
      return;
    }
    if (target.pathname === jobCancelPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleCancellationIntent(
        request,
        response,
        origin,
        env,
        interactions,
      );
      return;
    }
    if (target.pathname === jobRecoveryPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleRecoveryIntent(
        request,
        response,
        origin,
        env,
        recoveryInteractions,
      );
      return;
    }
    if (target.pathname === quickRunPreviewPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleQuickRunPreview(
        request,
        response,
        origin,
        quickRunInteractions,
      );
      return;
    }
    if (target.pathname === quickRunPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleQuickRunIntent(
        request,
        response,
        origin,
        env,
        quickRunInteractions,
      );
      return;
    }
    if (target.pathname === triggerDefinitionPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleTriggerIntent(
        request,
        response,
        origin,
        env,
        triggerInteractions,
      );
      return;
    }
    if (target.pathname === scheduleApplyPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleScheduleApplyIntent(
        request,
        response,
        origin,
        env,
        scheduleInteractions,
      );
      return;
    }
    if (target.pathname === scheduleLifecyclePath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleScheduleLifecycleIntent(
        request,
        response,
        origin,
        env,
        scheduleLifecycleInteractions,
      );
      return;
    }
    if (target.pathname === definitionLifecyclePath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleDefinitionLifecycleIntent(
        request,
        response,
        origin,
        env,
        definitionLifecycleInteractions,
      );
      return;
    }
    if (target.pathname === definitionApplyPath) {
      if (request.method !== "POST") {
        send(
          request,
          response,
          405,
          "Method not allowed.\n",
          "text/plain; charset=utf-8",
          { Allow: "POST" },
        );
        return;
      }
      await handleDefinitionApplyIntent(
        request,
        response,
        origin,
        env,
        definitionApplyInteractions,
      );
      return;
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      send(
        request,
        response,
        405,
        "Method not allowed.\n",
        "text/plain; charset=utf-8",
        { Allow: "GET, HEAD" },
      );
      return;
    }

    if (target.pathname === systemDataPath) {
      const projection = await systemProjection(
        env,
        readQueueStatus,
        readStartupStatus,
      );
      send(
        request,
        response,
        200,
        JSON.stringify({ ok: true, ...projection }),
        "application/json; charset=utf-8",
      );
      return;
    }
    if (target.pathname === runDefinitionsDataPath) {
      try {
        const projection = await runDefinitionListProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === definitionsDataPath) {
      try {
        const projection = await definitionListProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === definitionDataPath) {
      try {
        const projection = await definitionProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === definitionReadinessDataPath) {
      try {
        const projection = await definitionReadinessProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === definitionReferencesDataPath) {
      try {
        const projection = await definitionReferencesProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === definitionRevisionsDataPath) {
      try {
        const projection = await definitionRevisionsProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === definitionExportPath) {
      try {
        const query = parseDefinitionQuery(target, {
          identity: true,
          revision: true,
          cursor: false,
        });
        const exported = await requestQueueDefinitionExport(
          env,
          query.definitionId as string,
          query.revision,
        );
        send(
          request,
          response,
          200,
          `${JSON.stringify(exported.definition, null, 2)}\n`,
          "application/json; charset=utf-8",
          {
            "Content-Disposition": `attachment; filename="omqueue-definition-r${exported.revision}.json"`,
          },
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === schedulesDataPath) {
      try {
        const projection = await scheduleListProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === scheduleDataPath) {
      try {
        const projection = await scheduleInspectionProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === jobsDataPath) {
      try {
        const projection = await jobListProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.pathname === outputEventsPath) {
      let jobId: string;
      try {
        jobId = outputObservationJobId(target);
      } catch (error) {
        sendJobDiagnostic(request, response, error);
        return;
      }
      if (request.method === "HEAD") {
        send(request, response, 200, "", "text/event-stream; charset=utf-8");
        return;
      }
      response.writeHead(200, {
        ...securityHeaders(),
        Connection: "keep-alive",
        "Content-Type": "text/event-stream; charset=utf-8",
      });
      await writeWithBackpressure(
        response,
        `event: output-start\ndata: ${JSON.stringify({ state: "following", jobId, observedAt: new Date().toISOString() })}\n\n`,
      );
      await observeJobOutput(response, env, jobId);
      return;
    }
    if (target.pathname === jobDataPath) {
      try {
        const projection = await jobInspectionProjection(env, target);
        send(
          request,
          response,
          200,
          JSON.stringify({ ok: true, ...projection }),
          "application/json; charset=utf-8",
        );
      } catch (error) {
        sendJobDiagnostic(request, response, error);
      }
      return;
    }
    if (target.search !== "") {
      const directIdentityField =
        target.pathname === jobsPath
          ? "jobId"
          : target.pathname === schedulesPath
            ? "scheduleId"
            : undefined;
      const directIdentity =
        directIdentityField === undefined
          ? undefined
          : target.searchParams.getAll(directIdentityField);
      if (
        directIdentityField === undefined ||
        [...target.searchParams.keys()].some(
          (name) => name !== directIdentityField,
        ) ||
        directIdentity?.length !== 1 ||
        directIdentity[0]?.length === 0
      ) {
        send(
          request,
          response,
          404,
          "Not found.\n",
          "text/plain; charset=utf-8",
        );
        return;
      }
    }
    if (target.pathname.startsWith(bootstrapPrefix)) {
      sendEmpty(response, 303, { Location: rootPath });
      return;
    }
    if (target.pathname === stylesheetPath) {
      send(request, response, 200, STYLESHEET, "text/css; charset=utf-8");
      return;
    }
    if (target.pathname === scriptPath) {
      send(
        request,
        response,
        200,
        BROWSER_SCRIPT,
        "text/javascript; charset=utf-8",
      );
      return;
    }
    if (target.pathname === eventPath) {
      if (request.method === "HEAD") {
        send(request, response, 200, "", "text/event-stream; charset=utf-8");
        return;
      }
      response.writeHead(200, {
        ...securityHeaders(),
        Connection: "keep-alive",
        "Content-Type": "text/event-stream; charset=utf-8",
      });
      await writeWithBackpressure(response, "retry: 500\n\n");
      const unsubscribe = observer.subscribe(async (projection) => {
        await writeWithBackpressure(
          response,
          `event: dashboard\ndata: ${JSON.stringify(projection)}\n\n`,
        );
      });
      response.once("close", unsubscribe);
      return;
    }
    if (
      target.pathname !== rootPath &&
      target.pathname !== runPath &&
      target.pathname !== jobsPath &&
      target.pathname !== schedulesPath &&
      target.pathname !== systemPath &&
      target.pathname !== definitionsPath
    ) {
      send(request, response, 404, "Not found.\n", "text/plain; charset=utf-8");
      return;
    }

    send(
      request,
      response,
      200,
      pageDocument(
        basePath,
        target.pathname === jobsPath
          ? "jobs"
          : target.pathname === schedulesPath
            ? "schedules"
            : target.pathname === systemPath
              ? "system"
              : target.pathname === runPath
                ? "run"
                : target.pathname === definitionsPath
                  ? "definitions"
                  : "dashboard",
      ),
      "text/html; charset=utf-8",
    );
  };
}

async function listen(server: Server): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const fail = (error: Error): void => {
      server.off("listening", ready);
      reject(error);
    };
    const ready = (): void => {
      server.off("error", fail);
      resolve();
    };
    server.once("error", fail);
    server.once("listening", ready);
    server.listen({ host: LOOPBACK_HOST, port: 0, exclusive: true });
  });
}

async function waitForTermination(
  server: Server,
  stopSignal?: AbortSignal,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const cleanUp = (): void => {
      process.off("SIGINT", stop);
      process.off("SIGTERM", stop);
      stopSignal?.removeEventListener("abort", stop);
      server.off("error", fail);
    };
    const stop = (): void => {
      cleanUp();
      resolve();
    };
    const fail = (error: Error): void => {
      cleanUp();
      reject(error);
    };
    process.once("SIGINT", stop);
    process.once("SIGTERM", stop);
    stopSignal?.addEventListener("abort", stop, { once: true });
    server.once("error", fail);
    if (stopSignal?.aborted) stop();
  });
}

async function closeServer(server: Server): Promise<void> {
  server.closeAllConnections();
  if (!server.listening) return;
  await new Promise<void>((resolve, reject) => {
    server.close((error) => (error === undefined ? resolve() : reject(error)));
  });
}

function listenDiagnostic(error: unknown): QueueDiagnosticError {
  const errorCode =
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    typeof error.code === "string"
      ? error.code
      : "UNKNOWN";
  return new QueueDiagnosticError(
    {
      code: "WEB_CONSOLE_LISTEN_FAILED",
      message: "OMQueue web console could not open its loopback listener.",
      evidence: { host: LOOPBACK_HOST, errorCode },
      nextAction:
        "Verify local networking is available, then retry 'omqueue web'.",
    },
    error instanceof Error ? { cause: error } : undefined,
  );
}

export async function runLocalWebConsole(
  options: LocalWebConsoleOptions,
): Promise<void> {
  const consoleId = randomBytes(CONSOLE_ID_BYTES).toString("base64url");
  const basePath = `/${consoleId}`;
  const authority: WebAuthority = {
    bootstrap: capability(),
    session: undefined,
  };
  const observer = new DashboardObserver(options.env);
  const interactions = new CancellationInteractions();
  const recoveryInteractions = new RecoveryInteractions();
  const definitionApplyInteractions = new DefinitionApplyInteractions();
  const definitionLifecycleInteractions = new DefinitionLifecycleInteractions();
  const quickRunInteractions = new QuickRunInteractions();
  const triggerInteractions = new TriggerInteractions();
  const scheduleInteractions = new WebScheduleInteractions(
    MAX_SCHEDULE_APPLY_INTERACTIONS,
  );
  const scheduleLifecycleInteractions = new ScheduleLifecycleInteractions();
  const startupInteractions = new StartupControlInteractions();
  let server: Server | undefined;
  try {
    server = createServer({ maxHeaderSize: 16 * 1024 });
    server.maxHeadersCount = 32;
    server.headersTimeout = 5_000;
    server.requestTimeout = 10_000;
    server.keepAliveTimeout = 1_000;
    await listen(server);
    const address = server.address() as AddressInfo;
    const expectedHost = `${LOOPBACK_HOST}:${address.port}`;
    const origin = `http://${expectedHost}`;
    const handleRequest = createRequestHandler(
      expectedHost,
      origin,
      basePath,
      authority,
      interactions,
      recoveryInteractions,
      definitionApplyInteractions,
      definitionLifecycleInteractions,
      quickRunInteractions,
      triggerInteractions,
      scheduleInteractions,
      scheduleLifecycleInteractions,
      startupInteractions,
      observer,
      options.env,
      options.readQueueStatus ?? requestQueueStatus,
      options.observeStartup ??
        ((env, queueStatus, queueDiagnostic) =>
          observeStartupStatus({
            env,
            status: async () => {
              if (queueStatus !== null) return queueStatus;
              throw new QueueDiagnosticError(
                queueDiagnostic ?? {
                  code: "QUEUE_DAEMON_UNAVAILABLE",
                  message: "Queue daemon availability could not be observed.",
                  evidence: { source: "system" },
                  nextAction:
                    "Start the Queue or repair its owner-private protocol socket, then reload System.",
                },
              );
            },
          })),
      options.startStartup ?? ((env) => startInstalledQueue({ env })),
      options.restartStartup ?? ((env) => restartInstalledQueue({ env })),
      options.stopStartup ??
        ((env, limit, cursor) =>
          stopInstalledQueue({ env, limit, ...(cursor ? { cursor } : {}) })),
      options.removeStartup ??
        ((env, limit, cursor) =>
          removeInstalledQueue({ env, limit, ...(cursor ? { cursor } : {}) })),
    );
    server.on("request", (request, response) => {
      void handleRequest(request, response).catch(() => {
        if (response.headersSent) {
          response.destroy();
          return;
        }
        send(
          request,
          response,
          500,
          "Internal error.\n",
          "text/plain; charset=utf-8",
        );
      });
    });
    const bootstrap = authority.bootstrap as string;
    options.onReady?.({ url: `${origin}${basePath}/bootstrap/${bootstrap}` });
    await waitForTermination(server, options.stopSignal);
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    throw listenDiagnostic(error);
  } finally {
    authority.bootstrap = undefined;
    authority.session = undefined;
    if (server !== undefined) await closeServer(server);
    await observer.stop();
  }
}
