import { readFile } from "node:fs/promises";
import { runNativeRun } from "./cli-run.js";
import { BASH_COMPLETION } from "./bash-completion.js";
import { ZSH_COMPLETION } from "./zsh-completion.js";
import type { QueueCheckPage } from "./check.js";
import type { DefinitionProtectionPage } from "./definition-protection.js";
import type { DefinitionReadinessPage } from "./definition-readiness.js";
import { runForegroundDaemon } from "./daemon.js";
import {
  applyHostConfiguration,
  parseHostConfiguration,
  type ApplyResult,
  type HostConfiguration,
} from "./host-config.js";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import { parseDefinitionApplyDocument } from "./definition.js";
import {
  parseScheduleApplyDocument,
  parseScheduleApplyPayload,
} from "./schedule.js";
import {
  observeStartupStatus,
  removeInstalledQueue,
  restartInstalledQueue,
  startInstalledQueue,
  stopInstalledQueue,
  type StartupRemoveResult,
  type StartupStopResult,
  type StartupStartResult,
  type StartupStatusResult,
} from "./startup.js";
import {
  requestQueueCheck,
  requestQueueDefinitionApply,
  requestQueueDefinitionArchive,
  requestQueueDefinitionDisable,
  requestQueueDefinitionEnable,
  requestQueueDefinitionExport,
  requestQueueDefinitionInspect,
  requestQueueExecutionHoldRelease,
  requestQueueJobCancel,
  requestQueueJobInspect,
  requestQueueJobList,
  requestQueueJobRetry,
  requestQueueOutputRead,
  requestQueueDefinitionList,
  requestQueueDefinitionReadiness,
  openQueueEventWatch,
  normalizeConcurrencyKeyFilter,
  normalizeJobLabelFilter,
  normalizeJobStateFilter,
  normalizeScheduleLabelFilter,
  normalizeScheduleStatusFilter,
  requestQueueDefinitionRestore,
  requestQueueDefinitionRevisions,
  requestQueueEventCatchUp,
  requestQueueStatus,
  requestQueueScheduleApply,
  requestQueueScheduleArchive,
  requestQueueScheduleDisable,
  requestQueueScheduleEnable,
  requestQueueScheduleExport,
  requestQueueScheduleInspect,
  requestQueueScheduleList,
  requestQueueScheduleRestore,
  requestQueueScheduleRevisions,
  requestQueueTrigger,
  type QueueEventCatchUpResponse,
  type QueueEventWatchFrame,
  type QueueStatus,
} from "./protocol.js";
import type { JobInspection } from "./trigger.js";
import {
  followJobOutput,
  type OutputFollowIo,
  type OutputFollowMode,
} from "./output-follow.js";
import type {
  LosslessOutputPayload,
  OutputReadResult,
  OutputView,
} from "./output.js";
import { runLocalWebConsole } from "./web.js";
import {
  parseTriggerInputDocument,
  type TriggerValidationPage,
} from "./trigger.js";

interface CliIo extends OutputFollowIo {}

export interface CliContext {
  readonly env: NodeJS.ProcessEnv;
  readonly io: CliIo;
  readonly readDocument: (path: string) => Promise<Uint8Array>;
  readonly validate: (input: Uint8Array) => HostConfiguration;
  readonly apply: (
    input: Uint8Array,
    env: NodeJS.ProcessEnv,
  ) => Promise<ApplyResult>;
  readonly status?: (env: NodeJS.ProcessEnv) => Promise<QueueStatus>;
  readonly check?: (
    env: NodeJS.ProcessEnv,
    limit?: number,
    cursor?: string,
  ) => Promise<QueueCheckPage>;
  readonly runDaemon?: typeof runForegroundDaemon;
  readonly runWeb?: typeof runLocalWebConsole;
  readonly startupStatus?: (
    env: NodeJS.ProcessEnv,
  ) => Promise<StartupStatusResult>;
  readonly startupStart?: (
    env: NodeJS.ProcessEnv,
  ) => Promise<StartupStartResult>;
  readonly startupRestart?: (
    env: NodeJS.ProcessEnv,
  ) => Promise<StartupStartResult>;
  readonly startupStop?: (
    env: NodeJS.ProcessEnv,
    limit?: number,
    cursor?: string,
  ) => Promise<StartupStopResult>;
  readonly startupRemove?: (
    env: NodeJS.ProcessEnv,
    limit?: number,
    cursor?: string,
  ) => Promise<StartupRemoveResult>;
}

const defaultContext: CliContext = {
  env: process.env,
  io: { stdout: process.stdout, stderr: process.stderr },
  readDocument: readFile,
  validate: parseHostConfiguration,
  apply: applyHostConfiguration,
  status: requestQueueStatus,
  check: requestQueueCheck,
  runDaemon: runForegroundDaemon,
  startupStatus: (env) => observeStartupStatus({ env }),
  startupStart: (env) => startInstalledQueue({ env }),
  startupRestart: (env) => restartInstalledQueue({ env }),
  startupStop: (env, limit, cursor) =>
    stopInstalledQueue({
      env,
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    }),
  startupRemove: (env, limit, cursor) =>
    removeInstalledQueue({
      env,
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    }),
};

function renderTopLevelHelp(io: CliIo): void {
  io.stdout.write(`OMQueue — durable local Job queue and Scheduler

Usage:
  omqueue <command> [options]

Everyday tasks:
  run          Submit a literal command now or later
  jobs         Find active or uncertain Jobs
  schedules    Find enabled Schedule rules
  logs         Follow a Job's stdout and stderr

Observe:
  status       Show a fast Queue health summary
  check        Run comprehensive Queue diagnostics
  watch        Stream live Queue events
  event        Catch up on retained Queue events
  web          Launch the secured attached local operator console

Manage work:
  definition   Manage immutable Job Definitions
  schedule     Find, edit, and manage durable Schedules
  trigger      Create a Job from a Definition
  job          Inspect and recover Jobs
  output       Read or follow captured stdout and stderr

Operate:
  daemon       Run the Queue daemon in the foreground
  startup      Manage the user startup adapter
  config       Validate or apply Host configuration

Shell integration:
  completion   Print a static offline shell-completion script

Global option:
  --json       Emit stable structured operational output

Run 'omqueue <command> --help' for contextual help.
`);
}

const CONTEXTUAL_HELP: Readonly<Record<string, string>> = {
  jobs: `Find current Jobs without inspecting every row.

Usage:
  omqueue jobs [--all | --state STATES] [options]

Inputs:
  No positional inputs. Defaults to 25 active or uncertain Jobs:
  queued,running,retry_wait,cancel_requested,unknown. Unknown is not running proof.

Options:
  --all                  Remove the state preset, not the page bound.
  --state STATES         Replace the preset with exact comma-separated states.
  --concurrency-key KEY  Match the exact captured key.
  --label TEXT           Match an exact Label; never infer identity from a name.
  --limit COUNT          Bound this page (default 25, capped at 200).
  --cursor CURSOR        Continue with the same filters and effective limit.
  --json                 Preserve the existing 'job list' response envelope.

Uses one bounded list request, with no per-row inspection. Human rows show full
identity, safely quoted Label, state, exact creation instant and latest outcome.
Partial pages include an exact Bash/Zsh continuation command. --all and --state
cannot be combined. Ordering remains newest-first, not execution priority.
Use 'omqueue job list' for the unchanged detailed low-level human presentation.
`,
  schedules: `Find scheduled work without predicting a next-fire agenda.

Usage:
  omqueue schedules [--all | --status STATUSES] [options]

Inputs:
  No positional inputs. Defaults to one bounded page of 25 enabled Schedules.

Options:
  --all              Include discoverable disabled/completed records too.
  --status STATUSES  Replace the preset with enabled,disabled,completed choices.
  --label TEXT       Match an exact Label, without trimming or normalization.
  --limit COUNT      Bound this page (default 25, capped at 200).
  --cursor CURSOR    Continue with the same filters and effective limit.
  --json             Preserve the existing 'schedule list' response envelope.

--all never includes archived identities or unbounded history, and cannot be
combined with --status. Uses one bounded list request, with no per-row inspection.
Rows retain complete ID, Label, status, exact instant or cron, zone and Late policy.
Canonical identity ordering is not chronological next-to-run ordering. Partial
pages include exact Bash/Zsh continuation. Use 'omqueue schedule inspect' for one
identity and 'omqueue schedule edit' to change it without registering again.
Use 'omqueue schedule list' for the unchanged low-level human presentation.
`,
  logs: `Follow one Job's latest visible and later eligible Attempt Output.

Usage:
  omqueue logs JOB_ID [--json | --raw]

Inputs:
  JOB_ID  Complete stable Job identity from run, jobs, or job inspection.

Options:
  --json  Existing output-follow NDJSON, including identities and byte evidence.
  --raw   Exact stdout/stderr bytes to their separate process descriptors.

Default chunks identify Attempt and stream, with safely escaped UTF-8 or tagged
Base64, without repeated artifact IDs. The existing follow loop preserves stream
order independently, backpressure, terminal draining, and unknown incompleteness.
Daemon loss ends observation; there is no automatic reconnection. Ctrl-C stops
observation, not execution. Successful observation is not business success.
'output follow' remains unchanged. A later Manual Retry needs a new observation.
`,
  run: `Submit a literal command without manually creating a Definition or JSON.

Usage:
  omqueue run [--cwd DIR] [--label TEXT] [--concurrency-key KEY] [--stdin]
      [--json] [--in DURATION | --at ISO_MINUTE | --cron EXPR --tz IANA_ZONE]
      [--late-policy skip|fire_once] -- EXECUTABLE [ARGS...]

Inputs:
  -- EXECUTABLE [ARGS...]  Required delimiter; everything after it is literal.
  No shell expansion, aliases, functions, custom environment, or client Secrets.
  A bare executable resolves once from caller PATH, without forwarding that PATH.
  A path containing / resolves against selected cwd, preserving symlink spelling.

Options:
  --cwd DIR             Existing directory; relative to invocation cwd by default.
  --label TEXT          Exact optional Label; quote as one value, up to 256 bytes.
  --concurrency-key KEY  Fixed key; select a separately managed Definition.
  --stdin               Read redirected UTF-8 through EOF, including empty input.
                        Input is durable Queue data unsuitable for Secrets.
                        Reading and full canonical input are bounded to 1 MiB.
  --json                Stable structured receipt; help stays human text.
  --in DURATION         Positive integer plus m/h/d; 1d is exactly 24 hours.
                        Authorizes upward rounding once to a whole UTC minute.
  --at ISO_MINUTE       Future whole-minute ISO instant with Z or numeric offset.
  --cron EXPR --tz ZONE Numeric five-field rule and explicit IANA time zone.
  --late-policy POLICY  Scheduled only: skip (default) or explicit fire_once.

Without --stdin the command receives EOF; terminal input is never accepted.
One-time timing uses UTC; --tz is only for cron. No finite repetition is offered.
Immediate run returns acceptance, not completion. Scheduled run applies then
separately enables one Schedule. A failed or uncertain enable retains its saved
identity; unknown acceptance warns against blind resubmission, not rollback.
Each invocation intentionally creates new work, using an internal UUID. There is
no automatic transport retry, persistent client ledger, or exactly-once claim.
The managed launcher keeps canonical Command environment, one Attempt, no
execution timeout, 64 MiB Output and 16 MiB Result ceilings. Host limits still
apply. Native run does not transparently replace bq's environment or timing rules.

Examples:
  omqueue run --label 'Report' -- /usr/bin/printf '%s\\n' 'literal *'
  printf 'durable input' | omqueue run --stdin -- /usr/bin/wc -c
  omqueue run --in 10m -- /absolute/path/to/task
  omqueue run --cron '30 9 * * 1-5' --tz UTC -- /absolute/path/to/task
`,
  web: `Launch the secured attached local operator console.

Usage:
  omqueue web [--json]

Inputs:
  No positional inputs.

Options:
  --json   Startup output is stable JSON; help stays human text.

The process binds a collision-free ephemeral port on IPv4 loopback, prints one
bounded authorized local URL, and stays attached until SIGINT or SIGTERM. The
first valid browser navigation exchanges its one-time in-memory bootstrap
capability for the process's one HttpOnly SameSite=Strict browser session.
Tabs sharing that cookie share the session; an independent session is rejected.

The bundled task-first Dashboard, Jobs browser, and Advanced Job Definitions
workbench contact the Queue only through the production owner-private Queue
protocol. They lead with plain status, freshness, Labels, public state, and
lifecycle-valid next actions while complete technical evidence stays inspectable.
The Advanced editor applies inert immutable Definition revisions; it provides no
lifecycle action. Queue unavailability remains explicit. The listener provides no
remote binding, port option, auto-open, persistent startup, or undelivered route.
`,
  completion: `Print a static offline shell-completion script.

Usage:
  omqueue completion <shell>

Inputs:
  Exactly one required shell selector. Supported values: bash or zsh.

Options:
  No options. Explicit --json and unrelated extra arguments are invalid.

The command writes only the selected sourceable shell script bytes to plain
stdout. It works without Host configuration or a running Queue. Generation and
loaded completion never invoke OMQueue dynamically, locate or contact the Queue,
start a daemon, inspect Queue-owned state, or discover Queue-owned identities.

Examples:
  source <(omqueue completion bash)
  source <(omqueue completion zsh)
`,
  status: `Show a fast, bounded Queue health summary.

Usage:
  omqueue status [--json]

Inputs:
  No positional inputs.

Options:
  --json   Operational output is stable JSON; help stays human text.

Reports recovery, daemon and protocol versions, Scheduler heartbeat, socket and
Host-configuration drift, storage and migration health, durable counts, Queue
depth, Dead Letters, active Attempts, Execution holds, and capacity. It does not
run comprehensive host probes, inspect application files, repair or mutate state,
reload configuration, or restart the Queue. Use 'omqueue check' for comprehensive
read-only host diagnostics.
`,
  check: `Run comprehensive read-only host diagnostics without repair.

Usage:
  omqueue check [--limit <count>] [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --limit <count>    Maximum findings on this Diagnostic page. Default 50;
                     explicit counts are capped at 200.
  --cursor <cursor>  Server-issued opaque continuation cursor for findings.
  --json             Operational output is stable JSON; help stays human text.

Checks Host configuration, the optional Startup adapter, socket permissions,
storage, Path roots, and the current revision of every Definition, including
archived Definitions. It does not repair state or inspect application-owned
configuration or file contents.

The default page stops at the first of 50 findings or 64 KiB. Every page obeys
an absolute 1 MiB response bound. The opaque cursor is bound to the same
evaluation and effective limit. A changed limit is rejected; if source state changes,
the cursor is stale, so restart without it. Use 'omqueue status' for a fast,
bounded health summary instead.
`,
  watch: `Open the dedicated acknowledged live Queue-event stream.

Usage:
  omqueue watch [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --cursor <cursor>  Resume from an opaque cursor returned by event catch-up or
                     a prior watch event or heartbeat frame.
  --json             Emit stable NDJSON frames; help stays human text.

The stream replays retained events in ascending order, then live events without
a gap or duplicate. The CLI acknowledges each event after writing it; there is no
acknowledgement option. On disconnect, reconnect with the last confirmed cursor.
When idle, the Queue sends a heartbeat every five seconds with that cursor.

An expired cursor is rejected instead of reset: resynchronize current Queue state,
then reconnect without it. Use 'omqueue event catch-up' for finite retained pages.
`,
  event: `Navigate retained Queue-event history.

Usage:
  omqueue event <command> [options]

Required command:
  catch-up   Read finite pages of retained Queue events in ascending order.

Run 'omqueue event catch-up --help' for its pagination and retention options.
Live observation is the top-level 'watch' command; run 'omqueue watch --help'.
`,
  "event catch-up": `Read a finite page of retained Queue events.

Usage:
  omqueue event catch-up [--limit <count>] [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --limit <count>    Maximum events on this page. Default 50; capped at 200.
  --cursor <cursor>  Opaque retained-event continuation or resume position.
  --json             Operational output is stable JSON; help stays human text.

Without a cursor, reading starts at the oldest retained event. Events are returned
in ascending durable sequence order. For another catch-up page, a cursor is bound
to the effective limit; changing that limit is rejected. The same returned cursor
may start top-level 'watch'; other operations reject it. The first page freezes the
catch-up window. Keep every returned cursor: after the finite window is complete,
it resumes at later events without extending the completed page.

Retention is configurable and defaults to 30 days or 250,000 events, whichever
removes an event first. An expired cursor is never reset silently: resynchronize
current Queue state, then restart catch-up without it. Use 'omqueue watch' for a
continuing live stream with retained replay and heartbeats.
`,
  definition: `Administer inert Job Definitions and their immutable revisions.

Usage:
  omqueue definition <command> [options]

Required command:
  apply       Create or converge a Definition from a JSON document
  enable      Enable a ready Definition
  disable     Prevent future Triggers
  archive     Hide a Definition while preserving history
  restore     Restore an archived Definition as disabled
  inspect     Show one Definition revision
  list        List non-archived Definitions
  revisions   List immutable revisions
  readiness   Check host readiness
  export      Write a portable apply document

Options:
  --json   Operational output is stable JSON; help stays human text.

These commands store configuration without creating Jobs or executing commands.
Each accepted edit appends an immutable numbered revision; future Triggers use
only the current revision, while existing Jobs keep their captured revision.
Administrative status is enabled, disabled, or archived; there is no deletion.
Run 'omqueue definition <command> --help' for operation details.
`,
  "definition apply": `Create or converge an inert Job Definition revision.

Usage:
  omqueue definition apply <document.json> [--limit <count>]
      [--cursor <cursor>] [--json]

Inputs:
  <document.json>  Portable Job Definition apply document. Creation omits the
                   identity and base revision; updates include both.

Options:
  --limit <count>    Maximum Schedule-compatibility findings on this Diagnostic
                     page. Default 50; the cap is 200 findings.
  --cursor <cursor>  Opaque continuation for those validation findings.
  --json             Operational output is stable JSON; help stays human text.

Apply stores configuration only; new Definitions start disabled. Identical
content converges without appending a revision, stale different content is
rejected, and other accepted updates append an immutable revision. New or
currently disabled Definitions may stage host-unready content, but every requested
Resource limit must remain at or below its loaded Host ceiling. Updating an enabled
Definition requires readiness and enabled-Schedule compatibility atomically.

A Diagnostic page stops at the first of 50 findings or 64 KiB; the count cap is
200 findings and the absolute bound is 1 MiB. Continue with the same rejected
request and effective limit. A changed query is a cursor mismatch; changed source
state makes it stale. Rejection creates no revision or other durable effect.
`,
  "definition enable": `Enable the current ready Job Definition revision.

Usage:
  omqueue definition enable <definition-id> [--json]

Inputs:
  <definition-id>  Stable Definition identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Enable succeeds only when the current revision is ready on this host. It changes
administrative status without creating a revision or a Job. Repeating it is a
no-op. Later host drift does not disable or rewrite the Definition; use readiness
to observe drift.
`,
  "definition disable": `Prevent future Triggers for a Job Definition.

Usage:
  omqueue definition disable <definition-id> [--json]

Inputs:
  <definition-id>  Stable Definition identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Disable blocks future manual Triggers and Schedule firings only. It does not
cancel or change existing Jobs in any state, or edit Schedules. No revision is
created, and repeating the operation is a no-op.
`,
  "definition archive": `Archive a Job Definition without deleting history.

Usage:
  omqueue definition archive <definition-id> [--limit <count>]
      [--cursor <cursor>] [--json]

Inputs:
  <definition-id>  Stable Definition identity.

Options:
  --limit <count>    Maximum enabled Schedule blocker findings on this
                     Diagnostic page. Default 50; the cap is 200 findings.
  --cursor <cursor>  Opaque continuation for those blocker findings.
  --json             Operational output is stable JSON; help stays human text.

Archive removes the Definition from list but preserves its identity, immutable
revisions, Jobs, and Queue history. Direct operations remain available. Enabled
Schedule references block it atomically; disabled or archived Schedules do not.

A Diagnostic page stops at the first of 50 findings or 64 KiB; the count cap is
200 findings and the absolute bound is 1 MiB. Continue with the same rejected
archive request and effective limit. A changed query is a cursor mismatch;
changed Definition or enabled-Schedule state makes it stale. No revision is made.
`,
  "definition restore": `Restore an archived Job Definition as disabled.

Usage:
  omqueue definition restore <definition-id> [--json]

Inputs:
  <definition-id>  Stable Definition identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Restore preserves identity and revision history and returns it as disabled. It
does not check readiness or enable future Triggers; run enable separately. No
revision is created, and repeating the operation is a no-op.
`,
  "definition inspect": `Inspect one immutable Job Definition snapshot.

Usage:
  omqueue definition inspect <definition-id> [revision] [--json]

Inputs:
  <definition-id>  Stable Definition identity, including an archived one.
  [revision]       Optional positive immutable revision; default is the current
                   revision.

Options:
  --json   Operational output is stable JSON; help stays human text.

Inspect returns the selected snapshot plus current status and current-revision
identity. It does not change the Definition and never executes it.
`,
  "definition list": `List non-archived Job Definition records.

Usage:
  omqueue definition list [--limit <count>] [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --limit <count>    Maximum records on this page. Default 50 records; capped at
                     200.
  --cursor <cursor>  Opaque continuation for stable Definition records.
  --json             Operational output is stable JSON; help stays human text.

The cursor traverses stable Definition records in ascending identity order, not
Diagnostic findings, and is bound to the effective limit. Archived Definitions
are excluded. Direct operations remain available for their stable identities.
`,
  "definition revisions": `List one Job Definition's immutable revision history.

Usage:
  omqueue definition revisions <definition-id> [--limit <count>]
      [--cursor <cursor>] [--json]

Inputs:
  <definition-id>  Stable Definition identity, including an archived one.

Options:
  --limit <count>    Maximum revision records on this page. Default 50 records;
                     capped at 200.
  --cursor <cursor>  Opaque continuation for this revision history.
  --json             Operational output is stable JSON; help stays human text.

The cursor traverses revision-history records in ascending numeric order, not
Diagnostic findings, and is bound to the Definition and effective limit.
`,
  "definition readiness": `Evaluate host readiness for one Definition revision.

Usage:
  omqueue definition readiness <definition-id> [revision] [--limit <count>]
      [--cursor <cursor>] [--json]

Inputs:
  <definition-id>  Stable Definition identity, including an archived one.
  [revision]       Optional positive immutable revision; default is the current
                   revision.

Options:
  --limit <count>    Maximum host-specific readiness findings on this Diagnostic
                     page. Default 50; capped at 200 findings.
  --cursor <cursor>  Opaque continuation for readiness findings.
  --json             Operational output is stable JSON; help stays human text.

The default Diagnostic page stops at the first of 50 findings or 64 KiB; its
absolute bound is 1 MiB. The cursor is bound to the selected Definition revision,
effective limit, and evaluated host state. Query mismatch is rejected; Definition
or host source changes make it stale. Readiness is computed and changes no state.
`,
  "definition export": `Export one immutable Job Definition as a portable document.

Usage:
  omqueue definition export <definition-id> [revision] [--json]

Inputs:
  <definition-id>  Stable Definition identity, including an archived one.
  [revision]       Optional positive immutable revision; default is the current
                   revision.

Options:
  --json   Wrap operational output in stable JSON; help stays human text.

Export emits the selected portable apply document and omits installation-local
apply identity fields. Human output can be applied to another Queue installation.
Export does not change or execute the Definition.
`,
  schedule: `Administer inert Schedules and their immutable revisions.

Usage:
  omqueue schedule <command> [options]

Inputs:
  Required command:
  edit        Change an existing Schedule's time, zone, or Label
  apply       Create or converge a Schedule from a JSON document
  enable      Enable future Occurrences
  disable     Prevent future Occurrences
  archive     Hide a Schedule while preserving history
  restore     Restore an archived Schedule as disabled
  inspect     Show one Schedule revision and completion summary
  list        List non-archived Schedules
  revisions   List immutable revisions
  export      Write a portable apply document

Options:
  --json   Operational output is stable JSON; help stays human text.

Each Schedule has a stable identity and immutable numbered revisions. An edit,
including a Label change or removal, appends a revision used only by future
Occurrences; lifecycle administration creates no revision. Status is enabled,
disabled, completed, or archived.
Configuration and lifecycle operations affect future Occurrences only and never
cancel or mutate existing Jobs. There is no deletion. Run
'omqueue schedule <command> --help' for operation details and exact options.
`,
  "schedule edit": `Change an existing Schedule without registering it again.

Usage:
  omqueue schedule edit <schedule-id>
      [--at <ISO-minute> | --cron <five-field-rule>] [--tz <IANA-zone>]
      [--label <text> | --clear-label] [--json]

Inputs:
  <schedule-id>  Complete stable identity from 'omqueue schedule list'.

Options:
  --at <ISO-minute>         One-time instant with Z or an offset and zero seconds.
  --cron <five-field-rule>  Numeric five-field recurrence; quote it as one value.
  --tz <IANA-zone>          Change the time zone; otherwise preserve its value.
  --label <text>            Set a nonblank Label, at most 256 UTF-8 bytes.
  --clear-label             Remove the optional Label.
  --json                    Stable structured output; help stays human text.

Supply at least one change. Duplicate, unknown, or contradictory options fail.
Changing timing mode replaces the old mode; zone-only and Label-only edits keep
it. Unmentioned settings, opaque Trigger input, and Definition reference remain.
The CLI loads the current identity and base revision for you and uses ordinary
Schedule apply. Enabled stays enabled; disabled stays disabled. Identical saves
create no new revision. A conflicting edit requires reloading current details;
there is no automatic retry or rebase. Archived work must be restored first;
a completed one-time Schedule cannot be moved to another instant.

Only future scheduled work changes; already accepted Jobs and history remain.
Portable export is for portability, not editing an existing identity.

Examples:
  omqueue schedule edit <schedule-id> --at '2030-06-15T09:30:00-03:00'
  omqueue schedule edit <schedule-id> --cron '30 9 * * 1-5' --tz UTC
  omqueue schedule edit <schedule-id> --label 'Morning report'
`,
  "schedule apply": `Create or converge an inert Schedule revision.

Usage:
  omqueue schedule apply <document.json> [--json]

Inputs:
  <document.json>  One strict UTF-8 JSON portable Schedule apply document;
                   duplicate or unknown fields are rejected. For creation omit
                   scheduleId and baseRevision; updates include both.

Options:
  --json   Operational output is stable JSON; help stays human text.

Apply stores future scheduling configuration only; a new Schedule starts
disabled and creates no Trigger, Job, Attempt, or Occurrence. Identical canonical
content converges without a new revision. Stale different content is rejected;
an accepted change appends an immutable revision. A completed one-time Schedule
cannot be changed; create a new Schedule for another intended instant.

Exactly one of at or cron is required, with an explicit IANA timeZone. latePolicy
accepts only skip or fire_once and defaults to skip. Optional top-level label is
preserved exactly and must be nonblank well-formed Unicode without null bytes,
at most 256 UTF-8 bytes. Omit it to remove a prior Label. A new, disabled, or
archived Schedule only requires its referenced Definition to exist. An enabled
Schedule update atomically requires that Definition to be enabled and the stored Trigger
input to satisfy its schema and lower effective byte ceiling. See
'docs/queue-daemon-protocol.md' for exact cron, time-zone, DST, Late-policy, and
overlap semantics.
`,
  "schedule enable": `Enable future Schedule Occurrences.

Usage:
  omqueue schedule enable <schedule-id> [--json]

Inputs:
  <schedule-id>  Stable Schedule identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

The current referenced Definition must be enabled. Stored Trigger input must
satisfy its current schema and the lower of its and the loaded Host Trigger-input
byte ceilings. Enable affects future Occurrences only and creates no revision,
Job, or Occurrence itself. An already enabled Schedule is a no-op. An archived
Schedule must be restored first; a completed one-time Schedule cannot be enabled.
`,
  "schedule disable": `Prevent future Schedule Occurrences.

Usage:
  omqueue schedule disable <schedule-id> [--json]

Inputs:
  <schedule-id>  Stable Schedule identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Disable affects future Occurrences only. It does not cancel or mutate existing
Jobs; use explicit Job Cancellation where needed. No revision is created, and an
already disabled Schedule is a no-op.
`,
  "schedule archive": `Archive a Schedule without deleting history.

Usage:
  omqueue schedule archive <schedule-id> [--json]

Inputs:
  <schedule-id>  Stable Schedule identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Archive affects future Occurrences only and removes the identity from normal list
discovery. It preserves direct access and history and does not cancel or mutate
existing Jobs. No revision is created, and an already archived Schedule is a
no-op. A completed one-time Schedule cannot be archived.
`,
  "schedule restore": `Restore an archived Schedule as disabled.

Usage:
  omqueue schedule restore <schedule-id> [--json]

Inputs:
  <schedule-id>  Stable archived or already restored disabled Schedule identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Restore preserves identity, immutable revisions, Occurrences, Jobs, and history,
and returns it as disabled, so it cannot fire work automatically. Enable
separately to perform current Definition and Trigger-input compatibility checks.
No revision is created; no Job or Occurrence is created, and no Cancellation is
performed. Restoring an already restored disabled Schedule is a no-op.
`,
  "schedule inspect": `Inspect one immutable Schedule revision.

Usage:
  omqueue schedule inspect <schedule-id> [revision] [--json]

Inputs:
  <schedule-id>  Stable Schedule identity, including an archived one.
  [revision]     Optional positive immutable revision; default is the current
                 revision.

Options:
  --json   Operational output is stable JSON; help stays human text.

Inspect returns the selected snapshot plus current status and current-revision
identity without mutation. Human output shows Label absence as (unnamed) and
safely quotes supplied text; structured output omits absence and preserves text
exactly. For a completed one-time Schedule it also exposes its single completion
Occurrence summary and direct Job link when one exists. No pagination options are
accepted.
`,
  "schedule list": `List non-archived stable Schedule identity records.

Usage:
  omqueue schedule list [--status <status[,status...]>] [--label <label>]
      [--limit <count>] [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --status <status[,status...]>  Exact current statuses: enabled, disabled, or
                                 completed.
  --label <label>                Exact case-sensitive current immutable Schedule
                                 Label; nonblank well-formed Unicode, no null
                                 bytes, at most 256 UTF-8 bytes. Preserved without
                                 trimming; no fuzzy or normalized matching.
  --limit <count>                Maximum identity records on this page. Default
                                 50 records; capped at 200.
  --cursor <cursor>              Server-issued opaque continuation for this
                                 query.
  --json                         Operational output is stable JSON;
                                 help stays human text.

Multiple statuses use OR semantics and normalize to canonical public order;
status and Label filters use AND. Unlabeled Schedules do not match a Label.
Records are ordered in ascending scheduleId order. Each row includes the current
revision's safely presented Label, Definition identity, status, exact at or cron
timing, time zone, Late policy, identity timestamps, and any one-time completion
links. Rows exclude Trigger input and computed next-fire predictions. The cursor
is bound to this operation, Label digest, normalized complete status set, and
effective limit. Each page evaluates current revision and status at request time
and may shorten to stay within the protocol frame bound. Archived identities are
excluded; direct operations remain available by stable identity.
`,
  "schedule revisions": `List one Schedule's immutable revision-history records.

Usage:
  omqueue schedule revisions <schedule-id> [--limit <count>]
      [--cursor <cursor>] [--json]

Inputs:
  <schedule-id>  Stable Schedule identity, including an archived one.

Options:
  --limit <count>    Maximum revision records on this page. Default 50 records;
                     capped at 200.
  --cursor <cursor>  Server-issued opaque continuation for that revision
                     history.
  --json             Operational output is stable JSON; help stays human text.

Records are ordered in ascending numeric order. The cursor is bound to this
operation, Schedule identity, and effective limit; it never paginates
Occurrences or Jobs.
`,
  "schedule export": `Export one immutable Schedule revision as a portable document.

Usage:
  omqueue schedule export <schedule-id> [revision] [--json]

Inputs:
  <schedule-id>  Stable Schedule identity, including an archived one.
  [revision]     Optional positive immutable revision; default is the current
                 revision.

Options:
  --json   Operational output is stable JSON; help stays human text.

Export emits the selected canonical portable apply document and omits
installation-local apply identity fields and an absent Label. A present Label is
preserved exactly. Export does not mutate the Schedule or create a Trigger, Job,
or Occurrence. See 'docs/queue-daemon-protocol.md' for exact scheduler semantics.
`,
  trigger: `Durably create one Job from an enabled Job Definition.

Usage:
  omqueue trigger <definition-id> <input.json> --idempotency-key <key>
      [--label <text>] [--limit <count>] [--cursor <cursor>] [--json]

Inputs:
  Exactly two positional inputs:
  <definition-id>  Stable Definition identity; its current revision is captured.
  <input.json>     One strict UTF-8 JSON Trigger-input document, containing any
                   JSON value. Duplicate object fields are rejected.

Options:
  --idempotency-key <key>  Required caller-chosen Idempotency key for this
                           installation-wide manual-Trigger namespace.
  --label <text>           Optional immutable Job Label: nonblank well-formed
                           Unicode, no null bytes, at most 256 UTF-8 bytes.
  --limit <count>          Maximum Trigger-input validation findings on this
                           Diagnostic page. Default 50; capped at 200 findings.
  --cursor <cursor>        Opaque continuation for validation findings, not Jobs.
  --json                   Operational output is stable JSON; help stays human
                           text.

A valid request durably accepts one queued Job and returns immediately, without
waiting for Dispatch, Attempt start, or completion. Input is strictly validated
without coercion or defaults and is captured unchanged in the Job snapshot. Its
canonical UTF-8 bytes must fit the lower of the loaded Host ceiling, which defaults
to 1 MiB, and the selected Definition revision's limit.

Reusing a key with the same Definition, canonical input, and exact Label absence
or value returns the original Job, even after Definition edits. Reuse for a
different request conflicts and creates nothing. Use a new key for each
intentional new execution; rejected Triggers do not consume the key.

A validation page stops at the first of 50 findings or 64 KiB, is capped at 200
findings, and has an absolute bound of 1 MiB. Continue with the exact rejected
Trigger and effective limit. A changed request is a cursor mismatch; a changed
selected Definition revision or validation source makes it stale.
`,
  job: `Observe current state and immutable execution evidence, cancel work, or recover.

Usage:
  omqueue job <command> [options]

Inputs:
  Required command:
  list             Discover current Jobs newest first
  inspect          Show Job, Attempt, Output, and Result evidence
  cancel           Request durable Cancellation
  retry            Add one Manual Retry Attempt
  execution-hold   Manage an uncertainty fence

Options:
  --json   Operational output is stable JSON; help stays human text.

All observation and control use the owner-private Queue protocol. These commands
never expose direct SQLite, artifact-file, log, or process-discovery access.
Run 'omqueue job <command> --help' for operation details and safety scope.
`,
  "job list": `Discover current Jobs newest first without replaying Queue events.

Usage:
  omqueue job list [--state <state[,state...]>]
      [--concurrency-key <key>] [--label <label>] [--limit <count>]
      [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --state <state[,state...]>  Exact public states: queued, running, retry_wait,
                              succeeded, failed, cancel_requested, cancelled,
                              or unknown.
  --concurrency-key <key>     Exact captured Concurrency-key filter.
  --label <label>             Exact case-sensitive immutable Job Label; nonblank
                              well-formed Unicode, no null bytes, at most 256
                              UTF-8 bytes. Preserved without trimming; no fuzzy
                              or normalized matching.
  --limit <count>             Maximum records. Default 50 records; capped at 200.
  --cursor <cursor>           Server-issued opaque continuation for this query.
  --json                      Operational output is stable JSON; help stays
                              human text.

Multiple states use OR; state, Concurrency-key, and Label filters use AND.
Ordering is by immutable creation time and identity, newest first. The cursor is
bound to this operation, normalized states, exact filters, and effective limit.
Each page reevaluates current-state membership, so a Job may enter or leave the
filter between pages.
Each row includes the optional immutable Label and either no latest Attempt or
the highest persisted Attempt's compact state, timestamps, outcome, stdout,
stderr, and optional Result artifact identities. Use 'omqueue job inspect
<job-id>' for full Attempt history and bounded Output views.
`,
  "job inspect": `Show structured Job history and artifact references.

Usage:
  omqueue job inspect <job-id> [--json]

Inputs:
  <job-id>  Stable Job identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Inspect returns the compact Job summary, exact immutable Label when present,
captured Definition revision and snapshot hashes, current state, immutable
Attempt outcomes, Retry, Cancellation, Schedule origin, Execution-hold evidence,
and bounded Output and Result references. Human output safely quotes a supplied
Label and shows (unnamed) for absence; JSON omits an absent Label. Available
Output views retain at most the first 2 KiB and last 6 KiB
of each stream. It is read-only and uses the Queue protocol; it does not read
SQLite, artifact files, or process state. Use each Output artifact identity with
'omqueue output read'.
`,
  "job cancel": `Request durable, race-safe Job Cancellation.

Usage:
  omqueue job cancel <job-id> [--json]

Inputs:
  <job-id>  Stable Job identity.

Options:
  --json   Operational output is stable JSON; help stays human text.

Waiting queued or retry_wait work becomes terminal cancelled directly. For
active work, the Queue first records a durable request and control intent; the
command does not wait synchronously for process termination. Control sends a
graceful signal, waits the loaded grace interval (default 10 seconds), then forces
remaining owned process-group members. Repeated or racing requests are
idempotent. Natural completion before signal delivery keeps its actual outcome.
Active work becomes cancelled only after confirmed process-group termination;
unconfirmed termination becomes unknown with an Execution hold.
Cancellation does not roll back completed or external effects, escaped
processes, remote resources, filesystem changes, or network activity.
`,
  "job retry": `Add one idempotent Manual Retry Attempt to an existing Job.

Usage:
  omqueue job retry <job-id> --recovery-key <key>
      [--acknowledge-duplicate-effects] [--json]

Inputs:
  <job-id>  Stable identity of the Job to recover.

Options:
  --recovery-key <key>              Required Recovery idempotency key, separate
                                    from Trigger Idempotency keys.
  --acknowledge-duplicate-effects   Sets the required literal acknowledgement for
                                    an unknown Job; accepts possible repeated
                                    external effects.
  --json                            Operational output is stable JSON; help stays
                                    human text.

A new Retry is eligible only for a terminal failed Job with no automatic
progress, or a terminal unknown Job. It adds one Attempt from the same immutable
snapshot beyond the automatic budget; all prior outcomes remain immutable.
Acknowledged unknown recovery may cause possible duplicate external effects and
atomically releases its Execution hold. Dispatch still enforces Schedule overlap,
capacity, and Concurrency-key safety. Recovery-key replay returns the same
Attempt. For succeeded or cancelled work, or to intentionally use the current
Definition, create a new Trigger with a new Trigger Idempotency key instead.
`,
  "job execution-hold": `Manage the non-expiring uncertainty fence on an unknown Job.

Usage:
  omqueue job execution-hold <command> [options]

Inputs:
  Required command:
  release   Remove the fence after acknowledging possible duplicate effects

Options:
  --json   Operational output is stable JSON; help stays human text.

An active hold reserves capacity, Concurrency key, Schedule overlap, and
artifacts because termination is unconfirmed. Release requires duplicate-effects
acknowledgement, not a Recovery key, starts no Attempt, and leaves every prior
unknown outcome immutable. Manual Retry instead requires a Recovery key, is
eligible only for terminal failed work with no automatic progress or terminal
unknown work, and requires the same acknowledgement for unknown work. Use a new
Trigger for succeeded or cancelled work, or to run the current Definition as a
new intended execution.
`,
  "job execution-hold release": `Release one unknown Job's Execution hold without starting work.

Usage:
  omqueue job execution-hold release <job-id>
      --acknowledge-duplicate-effects [--json]

Inputs:
  <job-id>  Stable identity of an unknown Job with an Execution hold.

Options:
  --acknowledge-duplicate-effects   Required literal acknowledgement that
                                    effects may be repeated.
  --json                            Operational output is stable JSON; help stays
                                    human text.

Release starts no Attempt and needs no Recovery key. It accepts possible
duplicate external effects and removes its capacity, Concurrency-key, and
Schedule-overlap reservations. It also starts the artifact-retention clock,
which defaults to seven days. The unknown state and every prior outcome remain
immutable; repeating release is a no-op. For a terminal failed Job with no
automatic progress or a terminal unknown Job, use Manual Retry with a Recovery
key to add one Attempt. For succeeded or cancelled work, or execution from the
current Definition, create a new Trigger.
`,
  output: `Read captured stdout or stderr through bounded Queue-protocol reads.

Usage:
  omqueue output <command> [options]

Inputs:
  Required command:
  read     Read one safe chunk or explicitly stream exact raw bytes
  follow   Follow one Job's latest and later Attempt Output

Options:
  --json   Operational output is stable JSON; help stays human text.

Find artifact identities with 'omqueue job inspect <job-id>'. Read returns a safe
structured UTF-8 or Base64 chunk by default. Follow observes one Job through
supported inspection and bounded reads. Emit exact bytes only with explicit
--raw; Output may still be active. Run the operation's contextual help for
chunk bounds, completion evidence, and option incompatibilities.
`,
  "output read": `Read captured stdout or stderr bytes by opaque artifact identity.

Usage:
  omqueue output read <artifact-id> [--cursor <byte-offset>] [--json]
  omqueue output read <artifact-id> [--cursor <byte-offset>] --raw

Inputs:
  <artifact-id>  Opaque Output identity found with Job inspection.

Options:
  --cursor <byte-offset>  Non-negative safe-integer byte offset; default 0.
  --json                  Emit one structured UTF-8 or Base64 chunk; incompatible
                          with --raw. Help stays human text.
  --raw                   Emit exact bytes; incompatible with --json.

Each protocol response contains at most 65,536 bytes. Structured human and JSON
reads preserve arbitrary bytes with tagged UTF-8 or Base64. Raw mode follows the
first response's currently available endpoint and writes only exact bytes, with
no label or added newline. Output may still be active; reaching that endpoint
does not imply Output completion.
`,
  "output follow": `Follow one Job's live stdout and stderr through bounded reads.

Usage:
  omqueue output follow <job-id> [--json]
  omqueue output follow <job-id> --raw

Inputs:
  <job-id>  Stable Job identity.

Options:
  --json   Emit stable lossless NDJSON chunk frames; incompatible with --raw.
           Help stays human text.
  --raw    Write captured stdout bytes only to process stdout and captured
           stderr bytes only to process stderr; incompatible with --json.

Follow may start before claim and waits through queued, running, retry_wait, and
cancel_requested. It starts at byte zero of the latest Attempt visible at
invocation, skips older Attempts, and follows later Attempts created before the
Job is observed terminal. Reads remain at most 65,536 bytes with independent
stdout and stderr cursors and sink backpressure; no cross-stream order is
claimed. Human chunks safely tag Job, Attempt, artifact, stream, byte range,
endpoint, and UTF-8 or Base64 payload evidence.

A succeeded, final failed, or cancelled Job completes only after observed
terminal totals drain, then exits zero independently of outcome. Cancellation
before any Attempt completes with no bytes. Unknown Output without terminal
evidence drains its current snapshots and fails as OUTPUT_FOLLOW_INCOMPLETE.
A Manual Retry after terminal observation needs a new invocation. Follow does
not reconnect automatically after daemon loss, choose format by TTY, open a
pager, read Queue files directly, or add Output bytes to Queue events.
`,
  daemon: `Run the attached foreground Queue daemon.

Usage:
  omqueue daemon <command> [options]

Inputs:
  Required command:
  run   Run attached until interrupted.

Options:
  --json   Operational output is stable JSON; help stays human text.

The daemon never self-daemonizes. This namespace does not install the Startup adapter.
Use 'omqueue startup start' for optional background operation through a user-level
platform adapter.
`,
  "daemon run": `Run the Queue daemon attached in the foreground.

Usage:
  omqueue daemon run [--json]

Inputs:
  No positional inputs.

Options:
  --json   Operational startup output is stable JSON; help stays human text.

The process stays attached until SIGINT or SIGTERM and never self-daemonizes. It
does not install or use the Startup adapter. It loads Host configuration once at
startup; disk changes require stopping and rerunning this command. A second
daemon for the same Queue installation fails without replacing its owner.
`,
  startup: `Manage the optional user-level Startup adapter.

Usage:
  omqueue startup <command> [options]

Inputs:
  Required command:
  status    Observe adapter, platform, Queue, and ownership without mutation.
  start     Install or converge the adapter and start the Queue.
  restart   Explicitly restart the installed Queue daemon.
  stop      Keep integration and durable state while stopping background operation.
  remove    Safely remove only the adapter.

Options:
  --json   Operational output is stable JSON; help stays human text.

On macOS launchd or Linux systemd owns background operation. Other platforms use
'daemon run'. Status remains useful without a responding Queue and never changes
service or manifest state. Start, restart, stop, and remove preserve durable
Queue state; run each operation's help for safety details.
`,
  "startup status": `Observe Startup integration without changing it.

Usage:
  omqueue startup status [--json]

Inputs:
  No positional inputs.

Options:
  --json   Operational output is stable JSON; help stays human text.

Validates the owner-private generated manifest and reads bounded structured
launchd or systemd state without service control, file replacement, or raw
manager output. Queue availability is observed independently through the
production Queue protocol. When it responds, the exact Queue owner and PID are
correlated with the platform service PID; foreground and disagreeing ownership
remain explicit. Use this command while the Queue is unavailable or recovering.
`,
  "startup start": `Install or converge the Startup adapter and start the Queue.

Usage:
  omqueue startup start [--json]

Inputs:
  No positional inputs.

Options:
  --json   Operational output is stable JSON; help stays human text.

Only macOS and Linux support this operation; on other platforms use attached
'omqueue daemon run'. It installs or converges the current user's launchd or
systemd service and delegates background operation; OMQueue never self-daemonizes.
A matching running service is not restarted. Changed adapter content is converged
before service control without cancelling active Attempts or deleting durable
Queue state.

Success waits up to 60 seconds and requires the platform service PID and ready
Queue protocol to agree. If a foreground daemon owns the Queue installation,
start refuses without adapter mutation. The adapter directly runs 'daemon run
--json' with fixed arguments and a bounded service environment.
`,
  "startup restart": `Explicitly restart the installed adapter-owned Queue daemon.

Usage:
  omqueue startup restart [--json]

Inputs:
  No positional inputs.

Options:
  --json   Operational output is stable JSON; help stays human text.

Only macOS and Linux support this operation; on other platforms use attached
'omqueue daemon run'. Restart preserves durable Queue state and does not cancel
active Attempts; their independent supervisors reconnect. It verifies the
replacement for up to 60 seconds by matching the service PID to the ready Queue
protocol.

Missing integration or manifest drift is rejected before service control. Restart
does not rewrite the manifest or Host configuration. A foreground daemon is not
restarted; stop and rerun 'omqueue daemon run' instead.
`,
  "startup stop": `Stop installed background operation without removing integration.

Usage:
  omqueue startup stop [--limit <count>] [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --limit <count>    Maximum active Attempt or Execution-hold blockers on this page.
                     Default 50 blockers; capped at 200.
  --cursor <cursor>  Opaque continuation for the same blocker inspection.
  --json             Operational output is stable JSON; help stays human text.

Stop requires a matching installed adapter-owned daemon and owner-private
manifest. It fails closed before platform effects when Queue evidence is
unavailable, ownership changes, the manifest drifts, an Attempt is active, or an
Execution hold remains unresolved. It never Cancels work or signals a foreground
daemon. A blocker-free Queue preflight pauses only new Attempt admission, then
launchd is unloaded or systemd is disabled and stopped and persistent stopped
state is verified.

The Startup manifest, Host configuration, SQLite, Jobs, Schedules, artifacts,
and history remain. Run 'omqueue startup start' later to re-enable, launch, and
verify this same Queue installation.
`,
  "startup remove": `Safely remove the Startup adapter without deleting Queue state.

Usage:
  omqueue startup remove [--limit <count>] [--cursor <cursor>] [--json]

Inputs:
  No positional inputs.

Options:
  --limit <count>    Maximum active Attempt blockers on this Diagnostic page.
                     Default 50 blockers; capped at 200.
  --cursor <cursor>  Opaque continuation for those active Attempt blockers.
  --json             Operational output is stable JSON; help stays human text.

Only macOS and Linux support this operation; on other platforms use attached
'omqueue daemon run'. The cursor is bound to the Queue owner, effective limit,
and blocker set. Removal refuses before effects while any Attempt is active; an
unavailable Queue fails closed. It does not cancel Attempts. After an empty
preflight pauses new Attempt
admission, removal stops the adapter-owned daemon and removes only the launchd
plist or systemd user unit.

Host configuration, SQLite, Jobs, Attempts, artifacts, structured history, Queue
events, and other durable Queue state remain intact. A later 'startup start'
reinstalls the adapter against that state.
`,
  config: `Validate or atomically apply Host configuration.

Usage:
  omqueue config <command> [options]

Inputs:
  Required command:
  validate   Validate a document without writing it.
  apply      Atomically replace disk Host configuration.

Options:
  --json   Operational output is stable JSON; help stays human text.

Host configuration is strict version 1 JSON at
'\${XDG_CONFIG_HOME:-$HOME/.config}/omqueue/config.json'. Validation never writes;
application atomically replaces disk configuration. Neither command contacts or
starts the Queue. Application does not live-reload or implicitly restart a daemon.
`,
  "config validate": `Validate one Host configuration document without writing it.

Usage:
  omqueue config validate <document.json> [--json]

Inputs:
  Exactly one positional input:
  <document.json>  Host configuration document to read and validate.

Options:
  --json   Operational output is stable JSON; help stays human text.

The document must be strict UTF-8 JSON: configVersion must be 1, all version 1
fields are required, unknown and duplicate fields are rejected, and numeric
settings are positive safe integers. Validation does not write Host configuration,
create Queue roots, or contact or start the Queue.
`,
  "config apply": `Validate and atomically apply one Host configuration document.

Usage:
  omqueue config apply <document.json> [--json]

Inputs:
  Exactly one positional input:
  <document.json>  Host configuration document to validate and apply.

Options:
  --json   Operational output is stable JSON; help stays human text.

Apply writes '\${XDG_CONFIG_HOME:-$HOME/.config}/omqueue/config.json' through a
private temporary file and atomic replacement. Byte-identical canonical content
leaves the file unchanged; failure preserves the prior file.

Applying configuration neither live-reloads nor implicitly restarts a daemon.
For an installed Queue, run 'omqueue startup restart'. For attached foreground
operation, stop and rerun 'omqueue daemon run'. Apply does not contact or start
the Queue.
`,
};

function commandOptionValueIndexes(
  argv: readonly string[],
): ReadonlySet<number> {
  const valueIndexes = new Set<number>();
  const command = argv.filter((argument) => argument !== "--json");
  let commandArgumentCount: number;
  let valueOptions: ReadonlySet<string>;
  if (command[0] === "jobs" || command[0] === "schedules") {
    commandArgumentCount = 1;
    valueOptions = new Set(
      command[0] === "jobs"
        ? ["--state", "--concurrency-key", "--label", "--limit", "--cursor"]
        : ["--status", "--label", "--limit", "--cursor"],
    );
  } else if (command[0] === "trigger") {
    commandArgumentCount = 3;
    valueOptions = new Set([
      "--idempotency-key",
      "--label",
      "--limit",
      "--cursor",
    ]);
  } else if (command[0] === "job" && command[1] === "list") {
    commandArgumentCount = 2;
    valueOptions = new Set([
      "--state",
      "--concurrency-key",
      "--label",
      "--limit",
      "--cursor",
    ]);
  } else if (command[0] === "schedule" && command[1] === "edit") {
    commandArgumentCount = 3;
    valueOptions = new Set(["--at", "--cron", "--tz", "--label"]);
  } else if (command[0] === "schedule" && command[1] === "list") {
    commandArgumentCount = 2;
    valueOptions = new Set(["--status", "--label", "--limit", "--cursor"]);
  } else {
    return valueIndexes;
  }

  let positionalCount = 0;
  let optionsStart = argv.length;
  for (let index = 0; index < argv.length; index += 1) {
    if (argv[index] === "--json") continue;
    positionalCount += 1;
    if (positionalCount === commandArgumentCount) {
      optionsStart = index + 1;
      break;
    }
  }

  for (let index = optionsStart; index < argv.length; index += 1) {
    if (!valueOptions.has(argv[index] ?? "")) continue;
    if (index + 1 < argv.length) valueIndexes.add(index + 1);
    index += 1;
  }
  return valueIndexes;
}

function contextualHelpKey(argv: readonly string[]): string | undefined {
  const command = argv.filter(
    (argument) => argument !== "--help" && argument !== "--json",
  );
  while (command.length > 0) {
    const key = command.join(" ");
    if (CONTEXTUAL_HELP[key] !== undefined) return key;
    command.pop();
  }
  return undefined;
}

function renderContextualHelp(io: CliIo, key: string): void {
  const help = CONTEXTUAL_HELP[key];
  if (help === undefined) return;
  io.stdout.write(`${help}\n`);
}

function usageDiagnostic(helpKey?: string): QueueDiagnosticError {
  const helpCommand =
    helpKey === undefined ? "omqueue --help" : `omqueue ${helpKey} --help`;
  return new QueueDiagnosticError({
    code: "CLI_USAGE_INVALID",
    message: "Invalid OMQueue command.",
    evidence: {},
    nextAction: `Run '${helpCommand}' and retry with a supported command.`,
  });
}

function terminalSafeJson(value: unknown): string {
  return JSON.stringify(value).replace(
    /[\u007f-\u009f\u2028-\u202e\u2066-\u2069]/gu,
    (character) =>
      `\\u${character.charCodeAt(0).toString(16).padStart(4, "0")}`,
  );
}

function renderJson(
  io: CliIo,
  value: Readonly<Record<string, unknown>>,
  error = false,
): void {
  const stream = error ? io.stderr : io.stdout;
  stream.write(`${terminalSafeJson(value)}\n`);
}

function renderReadinessPage(
  io: CliIo,
  readiness: DefinitionReadinessPage,
  error = false,
): void {
  const stream = error ? io.stderr : io.stdout;
  stream.write(
    `Readiness: ${readiness.ready ? "ready" : "unready"} definition=${readiness.definitionId} revision=${readiness.revision} currentRevision=${readiness.currentRevision} status=${readiness.status} checkedAt=${readiness.checkedAt}\n`,
  );
  if (readiness.summary.length > 0) {
    stream.write(
      `Summary: ${readiness.summary
        .map((entry) => `${entry.code}:${entry.severity}=${entry.count}`)
        .join(", ")}\n`,
    );
  }
  for (const finding of readiness.findings) {
    stream.write(
      `${finding.code} [${finding.severity}]: ${finding.message} Evidence=${JSON.stringify(finding.evidence)} Next=${finding.nextAction}\n`,
    );
  }
  stream.write(`Has more: ${readiness.hasMore}\n`);
  if (readiness.hasMore && readiness.nextCursor !== undefined) {
    stream.write(`Next cursor: ${readiness.nextCursor}\n`);
  }
  stream.write(`Next action: ${readiness.nextAction}\n`);
}

function renderTriggerValidationPage(
  io: CliIo,
  validation: TriggerValidationPage,
  error = false,
): void {
  const stream = error ? io.stderr : io.stdout;
  stream.write(
    `Trigger validation: definition=${validation.definitionId} revision=${validation.definitionRevision} inputBytes=${validation.inputBytes} effectiveLimit=${validation.effectiveInputByteLimit} checkedAt=${validation.checkedAt}\n`,
  );
  if (validation.summary.length > 0) {
    stream.write(
      `Summary: ${validation.summary
        .map((entry) => `${entry.code}:${entry.severity}=${entry.count}`)
        .join(", ")}\n`,
    );
  }
  for (const finding of validation.findings) {
    stream.write(
      `${finding.code} [${finding.severity}]: ${finding.message} Evidence=${JSON.stringify(finding.evidence)} Next=${finding.nextAction}\n`,
    );
  }
  stream.write(`Has more: ${validation.hasMore}\n`);
  if (validation.hasMore && validation.nextCursor !== undefined) {
    stream.write(`Next cursor: ${validation.nextCursor}\n`);
  }
  stream.write(`Next action: ${validation.nextAction}\n`);
}

function renderDefinitionProtectionPage(
  io: CliIo,
  protection: DefinitionProtectionPage,
): void {
  io.stderr.write(
    `Definition protection: operation=${protection.operation} definition=${protection.definitionId} status=${protection.definitionStatus} currentRevision=${protection.currentRevision} candidateRevision=${protection.candidateRevision} checkedAt=${protection.checkedAt}\n`,
  );
  if (protection.summary.length > 0) {
    io.stderr.write(
      `Summary: ${protection.summary
        .map((entry) => `${entry.code}:${entry.severity}=${entry.count}`)
        .join(", ")}\n`,
    );
  }
  for (const finding of protection.findings) {
    io.stderr.write(
      `${finding.code} [${finding.severity}]: ${finding.message} Evidence=${JSON.stringify(finding.evidence)} Next=${finding.nextAction}\n`,
    );
  }
  io.stderr.write(`Has more: ${protection.hasMore}\n`);
  if (protection.nextCursor !== undefined) {
    io.stderr.write(`Next cursor: ${protection.nextCursor}\n`);
  }
  io.stderr.write(`Next action: ${protection.nextAction}\n`);
}

function renderDiagnostic(
  io: CliIo,
  diagnostic: QueueDiagnostic,
  json: boolean,
): void {
  if (json) {
    renderJson(io, { ok: false, error: diagnostic }, true);
    return;
  }
  io.stderr.write(`${diagnostic.code}: ${diagnostic.message}\n`);
  if (Object.keys(diagnostic.evidence).length > 0) {
    io.stderr.write(`Evidence: ${JSON.stringify(diagnostic.evidence)}\n`);
  }
  if (diagnostic.readiness !== undefined) {
    renderReadinessPage(io, diagnostic.readiness, true);
  }
  if (diagnostic.validation !== undefined) {
    renderTriggerValidationPage(io, diagnostic.validation, true);
  }
  if (diagnostic.protection !== undefined) {
    renderDefinitionProtectionPage(io, diagnostic.protection);
  }
  io.stderr.write(`Next action: ${diagnostic.nextAction}\n`);
}

function renderCheck(io: CliIo, check: QueueCheckPage): void {
  io.stdout.write(
    `Check: ${check.healthy ? "healthy" : "unhealthy"} checkedAt=${check.checkedAt} findings=${check.findingCount} limit=${check.limit}\n`,
  );
  for (const source of check.sources) {
    io.stdout.write(
      `Source ${source.source}: health=${source.health} checked=${source.checkedCount} findings=${source.findingCount}\n`,
    );
  }
  io.stdout.write(
    `Summary: ${check.summary.length === 0 ? "none" : check.summary.map((entry) => `${entry.code}:${entry.severity}=${entry.count}`).join(", ")}\n`,
  );
  for (const finding of check.findings) {
    io.stdout.write(
      `${finding.code} [${finding.severity}] source=${finding.source}: ${finding.message} Evidence=${JSON.stringify(finding.evidence)} References=${JSON.stringify(finding.references)} Next=${finding.nextAction}\n`,
    );
  }
  io.stdout.write(`Has more: ${check.hasMore}\n`);
  if (check.nextCursor !== undefined) {
    io.stdout.write(`Next cursor: ${check.nextCursor}\n`);
  }
  if (check.nextRequest !== undefined) {
    io.stdout.write(`Next request: ${JSON.stringify(check.nextRequest)}\n`);
  }
  io.stdout.write(`Next action: ${check.nextAction}\n`);
}

function renderStatusDiagnostic(
  io: CliIo,
  dimension: string,
  diagnostic: NonNullable<QueueStatus["scheduler"]["diagnostic"]>,
): void {
  io.stdout.write(
    `Status diagnostic ${dimension}: ${diagnostic.code}: ${diagnostic.message} Evidence=${JSON.stringify(diagnostic.evidence)} References=${JSON.stringify(diagnostic.references)} ObservedAt=${diagnostic.observedAt} Next=${diagnostic.nextAction}\n`,
  );
}

function renderStatus(io: CliIo, status: QueueStatus): void {
  io.stdout.write(
    `Overall: ${status.overall.health} observedAt=${status.overall.observedAt}\n`,
  );
  io.stdout.write(`Queue state: ${status.queue.state}\n`);
  if (status.queue.retryAfterMs !== undefined) {
    io.stdout.write(`Recovery retry after: ${status.queue.retryAfterMs} ms\n`);
  }
  io.stdout.write(
    `Recovery: health=${status.recovery.health} phase=${status.recovery.phase} retryAfterMs=${status.recovery.retryAfterMs ?? "none"} observedAt=${status.recovery.observedAt}\n`,
  );
  if (status.recovery.diagnostic !== null) {
    renderStatusDiagnostic(io, "recovery", status.recovery.diagnostic);
  }
  io.stdout.write(`Protocol major: ${status.protocol.major}\n`);
  io.stdout.write(
    `Daemon: version=${status.daemon.version} ownerId=${status.daemon.ownerId} pid=${status.daemon.pid} startedAt=${status.daemon.startedAt} processStartEvidence=${JSON.stringify(status.daemon.processStartEvidence)}\n`,
  );
  io.stdout.write(
    `Scheduler: health=${status.scheduler.health} heartbeatAt=${status.scheduler.heartbeatAt ?? "unavailable"} intervalMs=${status.scheduler.intervalMs} observedAt=${status.scheduler.observedAt}\n`,
  );
  if (status.scheduler.diagnostic !== null) {
    renderStatusDiagnostic(io, "scheduler", status.scheduler.diagnostic);
  }
  io.stdout.write(
    `Storage: health=${status.storage.health} databaseSizeBytes=${status.storage.databaseSizeBytes ?? "unavailable"} observedAt=${status.storage.observedAt}\n`,
  );
  if (status.storage.diagnostic !== null) {
    renderStatusDiagnostic(io, "storage", status.storage.diagnostic);
  }
  io.stdout.write(
    `Migration: health=${status.migration.health} schemaVersion=${status.migration.schemaVersion ?? "unavailable"} supportedSchemaVersion=${status.migration.supportedSchemaVersion} migratedFrom=${status.migration.migratedFrom ?? "none"} backupCreated=${status.migration.backupCreated} observedAt=${status.migration.observedAt}\n`,
  );
  if (status.migration.diagnostic !== null) {
    renderStatusDiagnostic(io, "migration", status.migration.diagnostic);
  }
  io.stdout.write(
    `Host configuration: version=${status.hostConfiguration.version} loadedAt=${status.hostConfiguration.loadedAt} file=${JSON.stringify(status.hostConfiguration.file)} diskHealth=${status.hostConfiguration.disk.health} diskMatchesLoaded=${status.hostConfiguration.disk.matchesLoaded ?? "unavailable"} diskVersion=${status.hostConfiguration.disk.version ?? "unavailable"} observedAt=${status.hostConfiguration.disk.observedAt}\n`,
  );
  if (status.hostConfiguration.disk.diagnostic !== null) {
    renderStatusDiagnostic(
      io,
      "hostConfiguration.disk",
      status.hostConfiguration.disk.diagnostic,
    );
  }
  io.stdout.write(
    `Socket: path=${JSON.stringify(status.socket.path)} mode=${status.socket.mode}\n`,
  );
  io.stdout.write(
    `Durable records: health=${status.durableRecords.health} counts=${JSON.stringify(status.durableRecords.counts)} observedAt=${status.durableRecords.observedAt}\n`,
  );
  if (status.durableRecords.diagnostic !== null) {
    renderStatusDiagnostic(
      io,
      "durableRecords",
      status.durableRecords.diagnostic,
    );
  }
  io.stdout.write(
    `Queue depth: health=${status.queueDepth.health} queued=${status.queueDepth.byState.queued ?? "unavailable"} running=${status.queueDepth.byState.running ?? "unavailable"} retry_wait=${status.queueDepth.byState.retry_wait ?? "unavailable"} succeeded=${status.queueDepth.byState.succeeded ?? "unavailable"} failed=${status.queueDepth.byState.failed ?? "unavailable"} cancel_requested=${status.queueDepth.byState.cancel_requested ?? "unavailable"} cancelled=${status.queueDepth.byState.cancelled ?? "unavailable"} unknown=${status.queueDepth.byState.unknown ?? "unavailable"} observedAt=${status.queueDepth.observedAt}\n`,
  );
  if (status.queueDepth.diagnostic !== null) {
    renderStatusDiagnostic(io, "queueDepth", status.queueDepth.diagnostic);
  }
  io.stdout.write(
    `Dead Letters: health=${status.deadLetters.health} count=${status.deadLetters.count ?? "unavailable"} observedAt=${status.deadLetters.observedAt}\n`,
  );
  if (status.deadLetters.diagnostic !== null) {
    renderStatusDiagnostic(io, "deadLetters", status.deadLetters.diagnostic);
  }
  io.stdout.write(
    `Capacity: health=${status.capacity.health} configured=${status.capacity.configured} activeAttempts=${status.capacity.activeAttempts ?? "unavailable"} executionHolds=${status.capacity.executionHolds ?? "unavailable"} used=${status.capacity.used ?? "unavailable"} available=${status.capacity.available ?? "unavailable"} referencesTruncated=${status.capacity.referencesTruncated} observedAt=${status.capacity.observedAt}\n`,
  );
  if (status.capacity.diagnostic !== null) {
    renderStatusDiagnostic(io, "capacity", status.capacity.diagnostic);
  }
}

async function readInput(
  path: string,
  context: CliContext,
  code: string,
  nextAction: string,
): Promise<Uint8Array> {
  try {
    return await context.readDocument(path);
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code,
        message: "Document could not be read.",
        evidence: { path },
        nextAction,
      },
      { cause: error },
    );
  }
}

function parseIntArg(value: string, path: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new QueueDiagnosticError({
      code: "CLI_USAGE_INVALID",
      message: "Expected a positive integer argument.",
      evidence: { path, value },
      nextAction: "Use a positive safe integer and retry the command.",
    });
  }
  return parsed;
}

function parseByteCursor(value: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new QueueDiagnosticError({
      code: "CLI_USAGE_INVALID",
      message: "Expected a non-negative Output byte cursor.",
      evidence: { path: "/cursor", value },
      nextAction:
        "Use a non-negative safe-integer byte offset and retry 'omqueue output read'.",
    });
  }
  return parsed;
}

function parseDefinitionProtectionArguments(
  positional: readonly string[],
  startIndex: number,
): { readonly limit: number; readonly cursor?: string } {
  let limit = 50;
  let cursor: string | undefined;
  for (let index = startIndex; index < positional.length; index += 1) {
    const argument = positional[index];
    const value = positional[index + 1];
    if (value === undefined) throw usageDiagnostic();
    if (argument === "--limit") {
      limit = parseIntArg(value, "/limit");
      index += 1;
      continue;
    }
    if (argument === "--cursor" && cursor === undefined && value.length > 0) {
      cursor = value;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }
  return { limit, ...(cursor === undefined ? {} : { cursor }) };
}

async function runDefinitionApply(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const documentPath = positional[2];
  if (documentPath === undefined) throw usageDiagnostic();
  const page = parseDefinitionProtectionArguments(positional, 3);
  const input = await readInput(
    documentPath,
    context,
    "DEFINITION_DOCUMENT_READ_FAILED",
    `Make ${JSON.stringify(documentPath)} readable for omqueue definition apply.`,
  );
  const definition = parseDefinitionApplyDocument(input);
  const result = await requestQueueDefinitionApply(
    context.env,
    definition,
    page.limit,
    page.cursor,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "definition apply",
      result,
    });
    return 0;
  }
  const outcome = result.created
    ? "created"
    : result.changed
      ? "updated"
      : "unchanged";
  context.io.stdout.write(
    `Definition ${result.definitionId} at revision ${result.revision} ${outcome}.\n`,
  );
  return 0;
}

async function runDefinitionEnable(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const definitionId = positional[2];
  if (definitionId === undefined || positional.length !== 3) {
    throw usageDiagnostic();
  }
  const result = await requestQueueDefinitionEnable(context.env, definitionId);
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "definition enable",
      result,
    });
    return 0;
  }
  context.io.stdout.write(
    result.changed
      ? `Definition ${result.definitionId} enabled at revision ${result.revision}.\n`
      : `Definition ${result.definitionId} is already enabled at revision ${result.revision}.\n`,
  );
  return 0;
}

async function runDefinitionLifecycle(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
  operation: "disable" | "archive" | "restore",
): Promise<number> {
  const definitionId = positional[2];
  if (definitionId === undefined) throw usageDiagnostic();
  const page =
    operation === "archive"
      ? parseDefinitionProtectionArguments(positional, 3)
      : positional.length === 3
        ? undefined
        : (() => {
            throw usageDiagnostic();
          })();
  const request =
    operation === "disable"
      ? requestQueueDefinitionDisable
      : operation === "archive"
        ? requestQueueDefinitionArchive
        : requestQueueDefinitionRestore;
  const result = await request(
    context.env,
    definitionId,
    page?.limit,
    page?.cursor,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: `definition ${operation}`,
      result,
    });
    return 0;
  }
  const action = result.changed
    ? `${operation === "archive" ? "archived" : operation === "restore" ? "restored as disabled" : "disabled"} at`
    : `is already ${result.status} at`;
  context.io.stdout.write(
    `Definition ${result.definitionId} ${action} revision ${result.revision}.\n`,
  );
  return 0;
}

async function runDefinitionInspect(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  if (positional.length < 3 || positional.length > 4) {
    throw usageDiagnostic();
  }
  const definitionId = positional[2];
  if (definitionId === undefined) throw usageDiagnostic();
  const revisionArg = positional[3];
  const revision =
    revisionArg === undefined
      ? undefined
      : parseIntArg(revisionArg, "/revision");

  const definition = await requestQueueDefinitionInspect(
    context.env,
    definitionId,
    revision,
  );

  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "definition inspect",
      definition,
    });
    return 0;
  }
  context.io.stdout.write(
    `Definition ${definition.definitionId}: revision ${definition.revision} currentRevision=${definition.currentRevision} status=${definition.status}\n`,
  );
  context.io.stdout.write(
    `Command: ${definition.command.executable} ${definition.command.arguments.join(" ")}\n`,
  );
  context.io.stdout.write(
    `Workdir: ${definition.command.workingDirectory} TimeoutMs: ${definition.executionTimeoutMs ?? "unset"}\n`,
  );
  context.io.stdout.write(
    `Concurrency key: ${definition.concurrencyKey ?? "unset"}\n`,
  );
  context.io.stdout.write(
    `Resource limits: ${JSON.stringify(definition.resourceLimits)}\n`,
  );
  context.io.stdout.write(
    `Retry policy: ${JSON.stringify(definition.retryPolicy)}\n`,
  );
  return 0;
}

async function runDefinitionList(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  let limit = 50;
  let cursor: string | undefined;
  for (let index = 2; index < positional.length; index += 1) {
    const argument = positional[index];
    if (argument === "--limit") {
      if (index + 1 >= positional.length) throw usageDiagnostic();
      const limitArg = positional[index + 1];
      if (limitArg === undefined) throw usageDiagnostic();
      limit = parseIntArg(limitArg, "/limit");
      index += 1;
      continue;
    }
    if (argument === "--cursor") {
      if (index + 1 >= positional.length) throw usageDiagnostic();
      const cursorArg = positional[index + 1];
      if (cursorArg === undefined) throw usageDiagnostic();
      cursor = cursorArg;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }

  const response = await requestQueueDefinitionList(context.env, limit, cursor);
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "definition list",
      ...response,
    });
    return 0;
  }

  for (const definition of response.definitions) {
    context.io.stdout.write(
      `Definition ${definition.definitionId} @ revision ${definition.currentRevision} status=${definition.status}\n`,
    );
  }
  context.io.stdout.write(`Has more: ${response.hasMore}\n`);
  if (response.hasMore && response.nextCursor !== undefined) {
    context.io.stdout.write(`Next cursor: ${response.nextCursor}\n`);
  }
  context.io.stdout.write(`Next action: ${response.nextAction}\n`);
  return 0;
}

async function runDefinitionRevisions(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const definitionId = positional[2];
  if (definitionId === undefined || positional.length < 3) {
    throw usageDiagnostic();
  }

  let limit = 50;
  let cursor: string | undefined;
  for (let index = 3; index < positional.length; index += 1) {
    const argument = positional[index];
    if (argument === "--limit") {
      if (index + 1 >= positional.length) throw usageDiagnostic();
      const limitArg = positional[index + 1];
      if (limitArg === undefined) throw usageDiagnostic();
      limit = parseIntArg(limitArg, "/limit");
      index += 1;
      continue;
    }
    if (argument === "--cursor") {
      if (index + 1 >= positional.length) throw usageDiagnostic();
      const cursorArg = positional[index + 1];
      if (cursorArg === undefined) throw usageDiagnostic();
      cursor = cursorArg;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }

  const response = await requestQueueDefinitionRevisions(
    context.env,
    definitionId,
    limit,
    cursor,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "definition revisions",
      ...response,
    });
    return 0;
  }

  for (const revision of response.revisions) {
    context.io.stdout.write(
      `Revision ${revision.revision}: createdAt ${revision.createdAt}\n`,
    );
  }
  context.io.stdout.write(`Has more: ${response.hasMore}\n`);
  if (response.hasMore && response.nextCursor !== undefined) {
    context.io.stdout.write(`Next cursor: ${response.nextCursor}\n`);
  }
  context.io.stdout.write(`Next action: ${response.nextAction}\n`);
  return 0;
}

async function runDefinitionReadiness(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const definitionId = positional[2];
  if (definitionId === undefined || positional.length < 3) {
    throw usageDiagnostic();
  }

  let revision: number | undefined;
  let limit = 50;
  let cursor: string | undefined;
  let index = 3;
  if (index < positional.length && !positional[index]?.startsWith("--")) {
    const revisionArg = positional[index];
    if (revisionArg === undefined) throw usageDiagnostic();
    revision = parseIntArg(revisionArg, "/revision");
    index += 1;
  }

  for (; index < positional.length; index += 1) {
    const argument = positional[index];
    if (argument === "--limit") {
      if (index + 1 >= positional.length) throw usageDiagnostic();
      const limitArg = positional[index + 1];
      if (limitArg === undefined) throw usageDiagnostic();
      limit = parseIntArg(limitArg, "/limit");
      index += 1;
      continue;
    }
    if (argument === "--cursor") {
      if (index + 1 >= positional.length) throw usageDiagnostic();
      const cursorArg = positional[index + 1];
      if (cursorArg === undefined) throw usageDiagnostic();
      cursor = cursorArg;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }

  const readiness = await requestQueueDefinitionReadiness(
    context.env,
    definitionId,
    revision,
    limit,
    cursor,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "definition readiness",
      ...readiness,
    });
    return 0;
  }
  renderReadinessPage(context.io, readiness);
  return 0;
}

async function runDefinitionExport(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  if (positional.length < 3 || positional.length > 4) {
    throw usageDiagnostic();
  }
  const definitionId = positional[2];
  if (definitionId === undefined) throw usageDiagnostic();
  const revisionArg = positional[3];
  const revision =
    revisionArg === undefined
      ? undefined
      : parseIntArg(revisionArg, "/revision");

  const definition = await requestQueueDefinitionExport(
    context.env,
    definitionId,
    revision,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "definition export",
      definition,
    });
    return 0;
  }

  context.io.stdout.write(`${JSON.stringify(definition.definition)}\n`);
  return 0;
}

async function runScheduleApply(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const documentPath = positional[2];
  if (documentPath === undefined || positional.length !== 3) {
    throw usageDiagnostic();
  }
  const input = await readInput(
    documentPath,
    context,
    "SCHEDULE_DOCUMENT_READ_FAILED",
    `Make ${JSON.stringify(documentPath)} readable for omqueue schedule apply.`,
  );
  const result = await requestQueueScheduleApply(
    context.env,
    parseScheduleApplyDocument(input),
  );
  if (json) {
    renderJson(context.io, { ok: true, operation: "schedule apply", result });
  } else {
    const outcome = result.created
      ? "created"
      : result.changed
        ? "updated"
        : "unchanged";
    context.io.stdout.write(
      `Schedule ${result.scheduleId} at revision ${result.revision} ${outcome} status=${result.status}.\n`,
    );
  }
  return 0;
}

async function runScheduleEdit(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const scheduleId = positional[2];
  if (
    scheduleId === undefined ||
    scheduleId.length === 0 ||
    positional.length < 4
  ) {
    throw usageDiagnostic("schedule edit");
  }
  const changes = new Map<string, string>();
  for (let index = 3; index < positional.length; index += 1) {
    const option = positional[index] as string;
    if (changes.has(option)) throw usageDiagnostic("schedule edit");
    if (option === "--clear-label") {
      changes.set(option, "");
    } else {
      const value = positional[index + 1];
      if (
        !["--at", "--cron", "--tz", "--label"].includes(option) ||
        value === undefined
      ) {
        throw usageDiagnostic("schedule edit");
      }
      changes.set(option, value);
      index += 1;
    }
  }
  if (
    (changes.has("--at") && changes.has("--cron")) ||
    (changes.has("--label") && changes.has("--clear-label"))
  ) {
    throw usageDiagnostic("schedule edit");
  }
  const current = await requestQueueScheduleInspect(context.env, scheduleId);
  if (current.status === "archived") {
    throw new QueueDiagnosticError({
      code: "SCHEDULE_ARCHIVED",
      message: "Archived Schedule cannot be edited here.",
      evidence: { scheduleId, currentRevision: current.currentRevision },
      nextAction: `Restore it with 'omqueue schedule restore ${scheduleId}', then edit the disabled Schedule.`,
    });
  }
  const label = changes.has("--clear-label")
    ? undefined
    : (changes.get("--label") ?? current.label);
  const timing = changes.has("--at")
    ? { at: changes.get("--at") }
    : changes.has("--cron")
      ? { cron: changes.get("--cron") }
      : current.at === undefined
        ? { cron: current.cron }
        : { at: current.at };
  const document = parseScheduleApplyPayload({
    scheduleId,
    baseRevision: current.currentRevision,
    definitionId: current.definitionId,
    triggerInput: current.triggerInput,
    ...(label === undefined ? {} : { label }),
    timeZone: changes.get("--tz") ?? current.timeZone,
    latePolicy: current.latePolicy,
    ...timing,
  });
  const result = await requestQueueScheduleApply(context.env, document).catch(
    (error: unknown) => {
      if (
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "SCHEDULE_UPDATE_REJECTED"
      ) {
        throw new QueueDiagnosticError(
          {
            ...error.diagnostic,
            message:
              "This Schedule changed after it was loaded; your edit was not saved.",
            nextAction: `Reload current details with 'omqueue schedule inspect ${scheduleId}', then deliberately edit again.`,
          },
          { cause: error },
        );
      }
      throw error;
    },
  );
  if (json) {
    renderJson(context.io, { ok: true, operation: "schedule edit", result });
  } else {
    const timing =
      document.at === undefined
        ? `cron=${terminalSafeJson(document.cron)}`
        : `at=${document.at}`;
    context.io.stdout.write(
      `Saved ${timing} timeZone=${document.timeZone} label=${document.label === undefined ? "(unnamed)" : terminalSafeJson(document.label)} status=${result.status}.\nSchedule: ${result.scheduleId}\nAlready accepted Jobs are unchanged.\n`,
    );
  }
  return 0;
}

async function runScheduleLifecycle(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
  operation: "enable" | "disable" | "archive" | "restore",
): Promise<number> {
  const scheduleId = positional[2];
  if (scheduleId === undefined || positional.length !== 3) {
    throw usageDiagnostic();
  }
  const request =
    operation === "enable"
      ? requestQueueScheduleEnable
      : operation === "disable"
        ? requestQueueScheduleDisable
        : operation === "archive"
          ? requestQueueScheduleArchive
          : requestQueueScheduleRestore;
  const result = await request(context.env, scheduleId);
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: `schedule ${operation}`,
      result,
    });
  } else {
    context.io.stdout.write(
      `Schedule ${result.scheduleId} status=${result.status} revision=${result.revision} changed=${result.changed}.\n`,
    );
  }
  return 0;
}

async function runScheduleInspect(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  if (positional.length < 3 || positional.length > 4) throw usageDiagnostic();
  const scheduleId = positional[2];
  if (scheduleId === undefined) throw usageDiagnostic();
  const revision =
    positional[3] === undefined
      ? undefined
      : parseIntArg(positional[3], "/revision");
  const schedule = await requestQueueScheduleInspect(
    context.env,
    scheduleId,
    revision,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "schedule inspect",
      schedule,
    });
  } else {
    context.io.stdout.write(
      `Schedule ${schedule.scheduleId}: revision ${schedule.revision} currentRevision=${schedule.currentRevision} status=${schedule.status}\n`,
    );
    context.io.stdout.write(
      `Label: ${schedule.label === undefined ? "(unnamed)" : terminalSafeJson(schedule.label)}\n`,
    );
    context.io.stdout.write(
      `Definition: ${schedule.definitionId} Time zone: ${schedule.timeZone} Late policy: ${schedule.latePolicy}\n`,
    );
    context.io.stdout.write(
      schedule.at === undefined
        ? `Cron: ${schedule.cron}\n`
        : `At: ${schedule.at}\n`,
    );
    if (schedule.completion !== null) {
      const occurrence = schedule.completion.occurrence;
      context.io.stdout.write(
        `Completed: ${schedule.completion.completedAt} Occurrence: ${occurrence.occurrenceId} ${occurrence.status} localMinute=${occurrence.localMinute} timeZone=${occurrence.timeZone} scheduledAt=${occurrence.scheduledAt} latenessMs=${occurrence.latenessMs}${occurrence.missReason === null ? "" : ` reason=${occurrence.missReason}`}${occurrence.jobId === null ? "" : ` job=${occurrence.jobId}`}${occurrence.overlapBlocker === null ? "" : ` blockerJob=${occurrence.overlapBlocker.jobId} blockerState=${occurrence.overlapBlocker.state}${occurrence.overlapBlocker.executionHold === null ? "" : ` blockerExecutionHoldAttempt=${occurrence.overlapBlocker.executionHold.attemptId}`}`}\n`,
      );
    }
    context.io.stdout.write(
      `Trigger input: ${terminalSafeJson(schedule.triggerInput)}\n`,
    );
  }
  return 0;
}

function parseSchedulePageArguments(
  positional: readonly string[],
  startIndex: number,
): { readonly limit: number; readonly cursor?: string } {
  let limit = 50;
  let cursor: string | undefined;
  for (let index = startIndex; index < positional.length; index += 1) {
    const argument = positional[index];
    const value = positional[index + 1];
    if (value === undefined) throw usageDiagnostic();
    if (argument === "--limit") {
      limit = parseIntArg(value, "/limit");
      index += 1;
    } else if (
      argument === "--cursor" &&
      cursor === undefined &&
      value.length > 0
    ) {
      cursor = value;
      index += 1;
    } else {
      throw usageDiagnostic();
    }
  }
  return { limit, ...(cursor === undefined ? {} : { cursor }) };
}

async function runEverydayList(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const jobs = positional[0] === "jobs";
  const filter = jobs ? "--state" : "--status";
  const allowed = new Set(
    jobs
      ? ["--state", "--concurrency-key", "--label", "--limit", "--cursor"]
      : ["--status", "--label", "--limit", "--cursor"],
  );
  const supplied = new Set<string>();
  const options: string[] = [];
  for (let index = 1; index < positional.length; index += 1) {
    const option = positional[index] as string;
    if (supplied.has(option)) throw usageDiagnostic(positional[0]);
    supplied.add(option);
    if (option === "--all") continue;
    const value = positional[++index];
    if (!allowed.has(option) || value === undefined)
      throw usageDiagnostic(positional[0]);
    options.push(option, value);
  }
  if (supplied.has("--all") && supplied.has(filter))
    throw usageDiagnostic(positional[0]);
  const mode = supplied.has("--all") ? "all" : "compact";
  return jobs
    ? runJobList(["job", "list", ...options], context, json, mode)
    : runScheduleList(["schedule", "list", ...options], context, json, mode);
}

function renderCompactContinuation(
  io: CliIo,
  response: {
    readonly hasMore: boolean;
    readonly nextCursor?: string;
    readonly nextAction: string;
  },
  command: readonly string[],
): void {
  io.stdout.write(
    response.hasMore
      ? "Partial page: more matching records are available.\n"
      : "Page complete: no further matching records at this observation.\n",
  );
  if (response.nextCursor === undefined) {
    io.stdout.write(`Next action: ${response.nextAction}\n`);
    return;
  }
  // UTF-8 byte escapes also work in macOS Bash 3, which lacks Unicode escapes.
  const quote = (value: string): string => {
    if (/^[A-Za-z0-9_./,:=-]+$/u.test(value)) return value;
    let escaped = "";
    for (const byte of Buffer.from(value, "utf8")) {
      if (byte < 0x20 || byte >= 0x7f)
        escaped += `\\x${byte.toString(16).padStart(2, "0")}`;
      else if (byte === 0x27 || byte === 0x5c)
        escaped += `\\${String.fromCharCode(byte)}`;
      else escaped += String.fromCharCode(byte);
    }
    return `$'${escaped}'`;
  };
  io.stdout.write(
    `Next: ${[...command, "--cursor", response.nextCursor].map(quote).join(" ")}\n`,
  );
}

async function runScheduleList(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
  mode: "legacy" | "compact" | "all" = "legacy",
): Promise<number> {
  let limit = mode === "legacy" ? 50 : 25;
  let cursor: string | undefined;
  let status: string | undefined;
  let label: string | undefined;
  for (let index = 2; index < positional.length; index += 1) {
    const argument = positional[index];
    const value = positional[index + 1];
    if (value === undefined) throw usageDiagnostic("schedule list");
    if (argument === "--limit") {
      limit = parseIntArg(value, "/limit");
    } else if (
      argument === "--cursor" &&
      cursor === undefined &&
      value.length > 0
    ) {
      cursor = value;
    } else if (argument === "--status" && status === undefined) {
      status = normalizeScheduleStatusFilter(value).join(",");
    } else if (argument === "--label" && label === undefined) {
      label = normalizeScheduleLabelFilter(value);
    } else {
      throw usageDiagnostic("schedule list");
    }
    index += 1;
  }
  const response = await requestQueueScheduleList(
    context.env,
    limit,
    cursor,
    status ?? (mode === "compact" ? "enabled" : undefined),
    label,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "schedule list",
      ...response,
    });
  } else if (mode !== "legacy") {
    context.io.stdout.write(
      "Schedules in canonical identity order, not a next-to-run agenda.\n",
    );
    for (const schedule of response.schedules) {
      context.io.stdout.write(
        `${schedule.scheduleId} ${schedule.label === undefined ? "(unnamed)" : terminalSafeJson(schedule.label)} ${schedule.status} ${schedule.at === undefined ? `cron=${terminalSafeJson(schedule.cron)}` : `at=${schedule.at}`} zone=${schedule.timeZone} latePolicy=${schedule.latePolicy}\n`,
      );
    }
    if (response.schedules.length === 0)
      context.io.stdout.write("No matching Schedules on this page.\n");
    renderCompactContinuation(context.io, response, [
      "omqueue",
      "schedules",
      ...(mode === "all" ? ["--all"] : []),
      ...(status === undefined ? [] : ["--status", status]),
      "--limit",
      String(limit),
      ...(label === undefined ? [] : ["--label", label]),
    ]);
  } else {
    for (const schedule of response.schedules) {
      const timing =
        schedule.at === undefined
          ? `cron=${JSON.stringify(schedule.cron)}`
          : `at=${schedule.at}`;
      context.io.stdout.write(
        `Schedule ${schedule.scheduleId} @ revision ${schedule.currentRevision} status=${schedule.status}${schedule.completion === null ? "" : ` occurrence=${schedule.completion.occurrence.occurrenceId}${schedule.completion.occurrence.jobId === null ? "" : ` job=${schedule.completion.occurrence.jobId}`} completedAt=${schedule.completion.completedAt}`} label=${schedule.label === undefined ? "(unnamed)" : terminalSafeJson(schedule.label)} createdAt=${schedule.createdAt} updatedAt=${schedule.updatedAt} definition=${schedule.definitionId} ${timing} timeZone=${schedule.timeZone} latePolicy=${schedule.latePolicy}\n`,
      );
    }
    context.io.stdout.write(`Has more: ${response.hasMore}\n`);
    if (response.nextCursor !== undefined) {
      context.io.stdout.write(`Next cursor: ${response.nextCursor}\n`);
    }
    context.io.stdout.write(`Next action: ${response.nextAction}\n`);
  }
  return 0;
}

async function runScheduleRevisions(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const scheduleId = positional[2];
  if (scheduleId === undefined) throw usageDiagnostic();
  const page = parseSchedulePageArguments(positional, 3);
  const response = await requestQueueScheduleRevisions(
    context.env,
    scheduleId,
    page.limit,
    page.cursor,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "schedule revisions",
      ...response,
    });
  } else {
    for (const revision of response.revisions) {
      context.io.stdout.write(
        `Revision ${revision.revision}: createdAt ${revision.createdAt}\n`,
      );
    }
    context.io.stdout.write(`Has more: ${response.hasMore}\n`);
    if (response.nextCursor !== undefined) {
      context.io.stdout.write(`Next cursor: ${response.nextCursor}\n`);
    }
    context.io.stdout.write(`Next action: ${response.nextAction}\n`);
  }
  return 0;
}

async function runScheduleExport(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  if (positional.length < 3 || positional.length > 4) throw usageDiagnostic();
  const scheduleId = positional[2];
  if (scheduleId === undefined) throw usageDiagnostic();
  const revision =
    positional[3] === undefined
      ? undefined
      : parseIntArg(positional[3], "/revision");
  const schedule = await requestQueueScheduleExport(
    context.env,
    scheduleId,
    revision,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "schedule export",
      schedule,
    });
  } else {
    context.io.stdout.write(`${JSON.stringify(schedule.schedule)}\n`);
  }
  return 0;
}

function renderOutputView(
  io: CliIo,
  stream: "stdout" | "stderr",
  output: OutputView,
): void {
  io.stdout.write(`    ${stream}:\n`);
  io.stdout.write(`      Artifact: ${output.artifactId}\n`);
  if (output.availability !== "expired") {
    io.stdout.write(
      `      Read full: omqueue output read ${output.artifactId} --raw\n`,
    );
  }
  io.stdout.write(`      Availability: ${output.availability}\n`);
  io.stdout.write(
    `      Bytes: ${output.totalBytes} (${output.omittedBytes} omitted)\n`,
  );
  io.stdout.write(`      SHA-256: ${output.sha256 ?? "pending"}\n`);
  io.stdout.write(`      Expires: ${output.expiresAt ?? "pending"}\n`);
  if (output.expiredAt !== null) {
    io.stdout.write(`      Expired: ${output.expiredAt}\n`);
  }
  io.stdout.write(`      First preview: ${terminalSafeJson(output.first)}\n`);
  io.stdout.write(`      Tail preview: ${terminalSafeJson(output.tail)}\n`);
  if (output.availability === "expired") {
    io.stdout.write(
      "      Next action: Trigger a new Job only if fresh Output is required.\n",
    );
  }
}

function renderJobInspection(io: CliIo, inspection: JobInspection): void {
  const { job } = inspection;
  io.stdout.write("Job\n");
  io.stdout.write(`  ID: ${job.jobId}\n`);
  io.stdout.write(`  State: ${job.state}\n`);
  io.stdout.write(
    `  Definition: ${job.definitionId} (revision ${job.definitionRevision})\n`,
  );
  io.stdout.write(`  Created: ${job.createdAt}\n`);
  io.stdout.write(`  Queued: ${job.queuedAt}\n`);
  io.stdout.write(
    `  Label: ${job.label === undefined ? "(unnamed)" : terminalSafeJson(job.label)}\n`,
  );
  if (job.origin.kind === "manual") {
    io.stdout.write("  Origin: manual\n");
  } else {
    io.stdout.write(`  Origin: Schedule ${job.origin.scheduleId}\n`);
    io.stdout.write(`    Revision: ${job.origin.scheduleRevision}\n`);
    io.stdout.write(`    Occurrence: ${job.origin.occurrenceId}\n`);
    io.stdout.write(`    Local minute: ${job.origin.localMinute}\n`);
    io.stdout.write(`    Time zone: ${job.origin.timeZone}\n`);
    io.stdout.write(`    Scheduled: ${job.origin.scheduledAt}\n`);
    io.stdout.write(`    Lateness: ${job.origin.latenessMs} ms\n`);
  }
  io.stdout.write(`  Dead Letter: ${inspection.deadLetter ? "yes" : "no"}\n`);
  io.stdout.write(
    `  Definition snapshot: ${terminalSafeJson(inspection.snapshot.definition)}\n`,
  );
  io.stdout.write(
    `  Trigger input: ${terminalSafeJson(inspection.snapshot.triggerInput)}\n`,
  );

  for (const retry of inspection.automaticRetries) {
    io.stdout.write("\nAutomatic Retry\n");
    io.stdout.write(`  Failed Attempt: ${retry.failedAttemptId}\n`);
    io.stdout.write(`  Failed number: ${retry.failedAttemptNumber}\n`);
    io.stdout.write(`  Next number: ${retry.nextAttemptNumber}\n`);
    io.stdout.write(`  Eligible: ${retry.eligibleAt}\n`);
    io.stdout.write(`  Delay: ${retry.delayMs} ms\n`);
    io.stdout.write(`  Claimed: ${retry.claimedAt ?? "pending"}\n`);
  }
  for (const retry of inspection.manualRetries) {
    io.stdout.write("\nManual Retry\n");
    io.stdout.write(
      `  Attempt: ${retry.attemptId} (number ${retry.attemptNumber})\n`,
    );
    io.stdout.write(`  Requested: ${retry.requestedAt}\n`);
    io.stdout.write(`  Claimed: ${retry.claimedAt ?? "pending"}\n`);
    io.stdout.write(
      `  Duplicate effects acknowledged: ${retry.duplicateEffectsAcknowledged}\n`,
    );
  }
  if (inspection.cancellation !== null) {
    const cancellation = inspection.cancellation;
    io.stdout.write("\nCancellation\n");
    io.stdout.write(`  Status: ${cancellation.status}\n`);
    io.stdout.write(`  Request: ${cancellation.requestId}\n`);
    io.stdout.write(`  Attempt: ${cancellation.attemptId ?? "none"}\n`);
    io.stdout.write(`  Requested: ${cancellation.requestedAt}\n`);
    io.stdout.write(
      `  Signal delivered: ${cancellation.signalDeliveredAt ?? "none"}\n`,
    );
    io.stdout.write(`  Resolved: ${cancellation.resolvedAt ?? "none"}\n`);
  }
  if (inspection.executionTimeout !== null) {
    const timeout = inspection.executionTimeout;
    io.stdout.write("\nExecution timeout\n");
    io.stdout.write(`  Status: ${timeout.status}\n`);
    io.stdout.write(`  Request: ${timeout.requestId}\n`);
    io.stdout.write(`  Attempt: ${timeout.attemptId}\n`);
    io.stdout.write(`  Limit: ${timeout.timeoutMs} ms\n`);
    io.stdout.write(`  Started: ${timeout.startedAt}\n`);
    io.stdout.write(`  Requested: ${timeout.requestedAt ?? "none"}\n`);
    io.stdout.write(
      `  Signal delivered: ${timeout.signalDeliveredAt ?? "none"}\n`,
    );
    io.stdout.write(`  Resolved: ${timeout.resolvedAt ?? "none"}\n`);
    io.stdout.write(
      `  Automatic Retry eligible: ${timeout.automaticRetryEligible ?? "pending"}\n`,
    );
  }
  if (inspection.executionHold !== null) {
    const hold = inspection.executionHold;
    io.stdout.write("\nExecution hold\n");
    io.stdout.write(`  Status: ${hold.status}\n`);
    io.stdout.write(`  Attempt: ${hold.attemptId}\n`);
    io.stdout.write(`  Created: ${hold.createdAt}\n`);
    io.stdout.write(`  Released: ${hold.releasedAt ?? "none"}\n`);
    io.stdout.write(`  Release reason: ${hold.releaseReason ?? "none"}\n`);
    io.stdout.write(
      `  Duplicate effects acknowledged: ${hold.duplicateEffectsAcknowledged}\n`,
    );
    io.stdout.write(`  Concurrency key: ${hold.concurrencyKey ?? "none"}\n`);
  }

  for (const attempt of inspection.attempts) {
    io.stdout.write(`\nAttempt ${attempt.attemptNumber}\n`);
    io.stdout.write(`  ID: ${attempt.attemptId}\n`);
    io.stdout.write(`  State: ${attempt.state}\n`);
    io.stdout.write(`  Claimed: ${attempt.claimedAt}\n`);
    if (attempt.finishedAt !== undefined) {
      io.stdout.write(`  Finished: ${attempt.finishedAt}\n`);
    }
    if (attempt.outcome !== undefined) {
      io.stdout.write(`  Outcome: ${attempt.outcome.code}\n`);
      io.stdout.write(`    Exit code: ${attempt.outcome.exitCode ?? "none"}\n`);
      io.stdout.write(
        `    Exit signal: ${attempt.outcome.exitSignal ?? "none"}\n`,
      );
      io.stdout.write(`    Diagnostic: ${attempt.outcome.diagnostic}\n`);
      if (attempt.outcome.terminationEvidence !== undefined) {
        io.stdout.write(
          `    Termination evidence: ${attempt.outcome.terminationEvidence}\n`,
        );
      }
    }
    io.stdout.write("  Output\n");
    renderOutputView(io, "stdout", attempt.output.stdout);
    renderOutputView(io, "stderr", attempt.output.stderr);
    if (attempt.lateEvidence !== undefined) {
      io.stdout.write("  Late evidence\n");
      io.stdout.write(`    Attached: ${attempt.lateEvidence.attachedAt}\n`);
      io.stdout.write(`    Finished: ${attempt.lateEvidence.finishedAt}\n`);
      io.stdout.write(`    Outcome: ${attempt.lateEvidence.outcome.code}\n`);
      io.stdout.write(
        `    Exit code: ${attempt.lateEvidence.outcome.exitCode ?? "none"}\n`,
      );
      io.stdout.write(
        `    Exit signal: ${attempt.lateEvidence.outcome.exitSignal ?? "none"}\n`,
      );
      io.stdout.write(
        `    Diagnostic: ${attempt.lateEvidence.outcome.diagnostic}\n`,
      );
      io.stdout.write(
        `    Output: ${terminalSafeJson(attempt.lateEvidence.output)}\n`,
      );
      io.stdout.write(
        `    Result: ${terminalSafeJson(attempt.lateEvidence.result)}\n`,
      );
    }
    if (attempt.result === null) {
      io.stdout.write("  Result: none\n");
    } else {
      io.stdout.write("  Result\n");
      io.stdout.write(`    Artifact: ${attempt.result.artifactId}\n`);
      io.stdout.write(`    Availability: ${attempt.result.availability}\n`);
      io.stdout.write(`    Bytes: ${attempt.result.totalBytes}\n`);
      io.stdout.write(`    SHA-256: ${attempt.result.sha256}\n`);
      io.stdout.write(`    Expires: ${attempt.result.expiresAt}\n`);
      if (attempt.result.expiredAt !== null) {
        io.stdout.write(`    Expired: ${attempt.result.expiredAt}\n`);
        io.stdout.write(
          "    Next action: Trigger a new Job only if fresh Result bytes are required.\n",
        );
      }
    }
  }
}

async function runJobList(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
  mode: "legacy" | "compact" | "all" = "legacy",
): Promise<number> {
  let limit = mode === "legacy" ? 50 : 25;
  let cursor: string | undefined;
  let state: string | undefined;
  let concurrencyKey: string | undefined;
  let label: string | undefined;
  for (let index = 2; index < positional.length; index += 1) {
    const argument = positional[index];
    const value = positional[index + 1];
    if (value === undefined) throw usageDiagnostic("job list");
    if (argument === "--limit") {
      limit = parseIntArg(value, "/limit");
    } else if (
      argument === "--cursor" &&
      cursor === undefined &&
      value.length > 0
    ) {
      cursor = value;
    } else if (argument === "--state" && state === undefined) {
      state = normalizeJobStateFilter(value).join(",");
    } else if (
      argument === "--concurrency-key" &&
      concurrencyKey === undefined
    ) {
      concurrencyKey = normalizeConcurrencyKeyFilter(value);
    } else if (argument === "--label" && label === undefined) {
      label = normalizeJobLabelFilter(value);
    } else {
      throw usageDiagnostic("job list");
    }
    index += 1;
  }
  const response = await requestQueueJobList(
    context.env,
    limit,
    cursor,
    state ??
      (mode === "compact"
        ? "queued,running,retry_wait,cancel_requested,unknown"
        : undefined),
    concurrencyKey,
    label,
  );
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "job list",
      ...response,
    });
    return 0;
  }
  if (mode !== "legacy") {
    context.io.stdout.write(
      "Jobs in canonical newest-first order. Unknown is not confirmed running.\n",
    );
    for (const job of response.jobs) {
      context.io.stdout.write(
        `${job.jobId} ${job.label === undefined ? "(unnamed)" : terminalSafeJson(job.label)} ${job.state} createdAt=${job.createdAt} outcome=${job.latestAttempt?.outcomeCode ?? "none"}\n`,
      );
    }
    if (response.jobs.length === 0)
      context.io.stdout.write("No matching Jobs on this page.\n");
    renderCompactContinuation(context.io, response, [
      "omqueue",
      "jobs",
      ...(mode === "all" ? ["--all"] : []),
      ...(state === undefined ? [] : ["--state", state]),
      "--limit",
      String(limit),
      ...(concurrencyKey === undefined
        ? []
        : ["--concurrency-key", concurrencyKey]),
      ...(label === undefined ? [] : ["--label", label]),
    ]);
    return 0;
  }
  for (const job of response.jobs) {
    context.io.stdout.write(
      `Job ${job.jobId}: label=${job.label === undefined ? "(unnamed)" : terminalSafeJson(job.label)} state=${job.state} createdAt=${job.createdAt} queuedAt=${job.queuedAt} definition=${job.definitionId}@${job.definitionRevision} concurrencyKey=${job.concurrencyKey === null ? "null" : JSON.stringify(job.concurrencyKey)} origin=${job.origin.kind}\n`,
    );
    if (job.latestAttempt === null) {
      context.io.stdout.write("  Latest Attempt: none\n");
    } else {
      const attempt = job.latestAttempt;
      context.io.stdout.write(
        `  Latest Attempt ${attempt.attemptNumber} ${attempt.attemptId}: state=${attempt.state} claimedAt=${attempt.claimedAt} finishedAt=${attempt.finishedAt ?? "none"} outcome=${attempt.outcomeCode ?? "none"} stdout=${attempt.stdoutArtifactId} stderr=${attempt.stderrArtifactId} result=${attempt.resultArtifactId ?? "none"}\n`,
      );
    }
    context.io.stdout.write(`  Inspect: omqueue job inspect ${job.jobId}\n`);
  }
  context.io.stdout.write(`Has more: ${response.hasMore}\n`);
  if (response.nextCursor !== undefined) {
    context.io.stdout.write(`Next cursor: ${response.nextCursor}\n`);
  }
  context.io.stdout.write(`Next action: ${response.nextAction}\n`);
  return 0;
}

async function runJobInspect(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const jobId = positional[2];
  if (jobId === undefined || positional.length !== 3) throw usageDiagnostic();
  const job = await requestQueueJobInspect(context.env, jobId);
  if (json) {
    renderJson(context.io, { ok: true, operation: "job inspect", job });
  } else {
    renderJobInspection(context.io, job);
  }
  return 0;
}

async function runJobCancel(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const jobId = positional[2];
  if (
    positional.length !== 3 ||
    positional[0] !== "job" ||
    positional[1] !== "cancel" ||
    jobId === undefined
  ) {
    throw usageDiagnostic();
  }
  const result = await requestQueueJobCancel(context.env, jobId);
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "job cancel",
      result,
    });
  } else {
    context.io.stdout.write(
      `Cancellation request: changed=${result.changed} status=${result.cancellation.status} requestId=${result.cancellation.requestId} attemptId=${result.cancellation.attemptId ?? "none"} jobId=${result.cancellation.jobId} requestedAt=${result.cancellation.requestedAt} signalDeliveredAt=${result.cancellation.signalDeliveredAt ?? "none"} resolvedAt=${result.cancellation.resolvedAt ?? "none"}.\n`,
    );
    context.io.stdout.write(
      `Job ${result.job.jobId} ${result.job.state} from Definition ${result.job.definitionId} revision ${result.job.definitionRevision} createdAt=${result.job.createdAt} queuedAt=${result.job.queuedAt}.\n`,
    );
  }
  return 0;
}

async function runJobRetry(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const jobId = positional[2];
  if (
    positional[0] !== "job" ||
    positional[1] !== "retry" ||
    jobId === undefined
  ) {
    throw usageDiagnostic();
  }
  let recoveryKey: string | undefined;
  let acknowledgeDuplicateEffects = false;
  for (let index = 3; index < positional.length; index += 1) {
    const argument = positional[index];
    if (argument === "--acknowledge-duplicate-effects") {
      if (acknowledgeDuplicateEffects) throw usageDiagnostic();
      acknowledgeDuplicateEffects = true;
      continue;
    }
    if (argument === "--recovery-key") {
      const value = positional[index + 1];
      if (
        recoveryKey !== undefined ||
        value === undefined ||
        value.length === 0
      ) {
        throw usageDiagnostic();
      }
      recoveryKey = value;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }
  if (recoveryKey === undefined) throw usageDiagnostic();
  const result = await requestQueueJobRetry(
    context.env,
    jobId,
    recoveryKey,
    acknowledgeDuplicateEffects,
  );
  if (json) {
    renderJson(context.io, { ok: true, operation: "job retry", result });
  } else {
    context.io.stdout.write(
      `Manual Retry: changed=${result.changed} jobId=${result.job.jobId} state=${result.job.state} attemptId=${result.manualRetry.attemptId} attemptNumber=${result.manualRetry.attemptNumber} requestedAt=${result.manualRetry.requestedAt} claimedAt=${result.manualRetry.claimedAt ?? "pending"} duplicateEffectsAcknowledged=${result.manualRetry.duplicateEffectsAcknowledged}.\n`,
    );
  }
  return 0;
}

async function runExecutionHoldRelease(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const jobId = positional[3];
  if (
    positional.length !== 5 ||
    positional[0] !== "job" ||
    positional[1] !== "execution-hold" ||
    positional[2] !== "release" ||
    jobId === undefined ||
    positional[4] !== "--acknowledge-duplicate-effects"
  ) {
    throw usageDiagnostic();
  }
  const result = await requestQueueExecutionHoldRelease(context.env, jobId);
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "job execution-hold release",
      result,
    });
  } else {
    const { job, executionHold } = result;
    context.io.stdout.write(
      `Execution hold release: changed=${result.changed}.\n`,
    );
    context.io.stdout.write(
      `Job ${job.jobId} ${job.state} from Definition ${job.definitionId} revision ${job.definitionRevision} createdAt=${job.createdAt} queuedAt=${job.queuedAt}.\n`,
    );
    context.io.stdout.write(
      `Trigger input: bytes=${job.triggerInputBytes} sha256=${job.triggerInputSha256}.\n`,
    );
    context.io.stdout.write(
      `Definition snapshot: sha256=${job.definitionSnapshotSha256}.\n`,
    );
    context.io.stdout.write(
      `Execution hold: status=${executionHold.status} attemptId=${executionHold.attemptId} jobId=${executionHold.jobId} definitionId=${executionHold.definitionId} definitionRevision=${executionHold.definitionRevision} concurrencyKey=${executionHold.concurrencyKey ?? "none"} createdAt=${executionHold.createdAt} releasedAt=${executionHold.releasedAt ?? "none"} releaseReason=${executionHold.releaseReason ?? "none"} duplicateEffectsAcknowledged=${executionHold.duplicateEffectsAcknowledged}.\n`,
    );
  }
  return 0;
}

function outputPayloadBytes(payload: LosslessOutputPayload): Buffer {
  return payload.encoding === "utf8"
    ? Buffer.from(payload.text, "utf8")
    : Buffer.from(payload.base64, "base64");
}

function renderOutputRead(io: CliIo, output: OutputReadResult): void {
  io.stdout.write(
    `Output ${output.artifactId}: availability=${output.availability} bytes=${output.startByte}..${output.endByte} totalBytes=${output.totalBytes} sha256=${output.sha256 ?? "pending"} expiresAt=${output.expiresAt ?? "pending"} expiredAt=${output.expiredAt ?? "none"} nextCursor=${output.nextCursor} payload=${terminalSafeJson(output.payload)}\n`,
  );
  io.stdout.write(`Next action: ${output.nextAction}\n`);
}

async function writeRawOutput(io: CliIo, bytes: Uint8Array): Promise<void> {
  const accepted = io.stdout.write(bytes);
  if (accepted === false && io.stdout.once !== undefined) {
    await new Promise<void>((resolve) => io.stdout.once?.("drain", resolve));
  }
}

async function runOutputFollow(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
  compact = false,
): Promise<number> {
  if (
    positional[0] !== "output" ||
    positional[1] !== "follow" ||
    positional[2] === undefined
  ) {
    throw usageDiagnostic();
  }
  const jobId = positional[2];
  let raw = false;
  for (let index = 3; index < positional.length; index += 1) {
    if (positional[index] !== "--raw" || raw) throw usageDiagnostic();
    raw = true;
  }
  if (raw && json) throw usageDiagnostic();
  const mode: OutputFollowMode = raw
    ? "raw"
    : json
      ? "json"
      : compact
        ? "compact"
        : "human";
  await followJobOutput(context.env, context.io, jobId, mode);
  return 0;
}

async function runOutputRead(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  if (
    positional[0] !== "output" ||
    positional[1] !== "read" ||
    positional[2] === undefined
  ) {
    throw usageDiagnostic();
  }
  const artifactId = positional[2];
  let cursor = 0;
  let raw = false;
  for (let index = 3; index < positional.length; index += 1) {
    const argument = positional[index];
    if (argument === "--raw") {
      if (raw) throw usageDiagnostic();
      raw = true;
      continue;
    }
    if (argument === "--cursor") {
      const value = positional[index + 1];
      if (value === undefined) throw usageDiagnostic();
      cursor = parseByteCursor(value);
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }
  if (raw && json) throw usageDiagnostic();

  if (!raw) {
    const output = await requestQueueOutputRead(
      context.env,
      artifactId,
      cursor,
    );
    if (json) {
      renderJson(context.io, {
        ok: true,
        operation: "output read",
        output,
      });
    } else {
      renderOutputRead(context.io, output);
    }
    return 0;
  }

  let nextCursor = cursor;
  let endpoint: number | undefined;
  do {
    const output = await requestQueueOutputRead(
      context.env,
      artifactId,
      nextCursor,
    );
    endpoint ??= output.totalBytes;
    if (
      output.startByte !== nextCursor ||
      output.totalBytes < endpoint ||
      (output.endByte <= nextCursor && nextCursor < endpoint)
    ) {
      throw new QueueDiagnosticError({
        code: "PROTOCOL_RESPONSE_MALFORMED",
        message: "Queue daemon returned inconsistent Output cursor evidence.",
        evidence: { artifactId, requestedCursor: nextCursor },
        nextAction: "Restart the Queue daemon and retry the raw Output read.",
      });
    }
    const bytes = outputPayloadBytes(output.payload);
    const remaining = endpoint - output.startByte;
    await writeRawOutput(context.io, bytes.subarray(0, remaining));
    nextCursor = output.nextCursor;
  } while (nextCursor < (endpoint ?? cursor));
  return 0;
}

function queueEventReferences(
  event: QueueEventCatchUpResponse["events"][number],
): string {
  return [
    event.definitionId === undefined
      ? undefined
      : `definition=${event.definitionId}`,
    event.definitionRevision === undefined
      ? undefined
      : `revision=${event.definitionRevision}`,
    event.scheduleId === undefined ? undefined : `schedule=${event.scheduleId}`,
    event.scheduleRevision === undefined
      ? undefined
      : `scheduleRevision=${event.scheduleRevision}`,
    event.occurrenceId === undefined
      ? undefined
      : `occurrence=${event.occurrenceId}`,
    event.jobId === undefined ? undefined : `job=${event.jobId}`,
  ]
    .filter((reference): reference is string => reference !== undefined)
    .join(" ");
}

function renderEventCatchUp(
  io: CliIo,
  response: QueueEventCatchUpResponse,
): void {
  for (const event of response.events) {
    const references = queueEventReferences(event);
    io.stdout.write(
      `Event ${event.sequence} ${event.eventCode} at ${event.createdAt}${references.length === 0 ? "" : ` ${references}`} details=${JSON.stringify(event.details)}\n`,
    );
  }
  io.stdout.write(
    `Available sequences: ${response.availableFromSequence}..${response.availableThroughSequence}\n`,
  );
  io.stdout.write(`Has more: ${response.hasMore}\n`);
  io.stdout.write(`Next cursor: ${response.nextCursor}\n`);
  io.stdout.write(`Next action: ${response.nextAction}\n`);
}

function renderWatchFrame(frame: QueueEventWatchFrame): string {
  if (frame.type === "heartbeat") {
    return `Heartbeat at ${frame.sentAt} confirmedCursor=${frame.confirmedCursor}\n`;
  }
  const references = queueEventReferences(frame.event);
  return `Event ${frame.event.sequence} ${frame.event.eventCode} at ${frame.event.createdAt}${references.length === 0 ? "" : ` ${references}`} details=${JSON.stringify(frame.event.details)}\nResume cursor: ${frame.cursor}\n`;
}

async function runEventCatchUp(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  if (positional[0] !== "event" || positional[1] !== "catch-up") {
    throw usageDiagnostic();
  }
  let limit = 50;
  let cursor: string | undefined;
  for (let index = 2; index < positional.length; index += 1) {
    const argument = positional[index];
    const value = positional[index + 1];
    if (value === undefined) throw usageDiagnostic();
    if (argument === "--limit") {
      limit = parseIntArg(value, "/limit");
      index += 1;
      continue;
    }
    if (argument === "--cursor" && cursor === undefined && value.length > 0) {
      cursor = value;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }

  const response = await requestQueueEventCatchUp(context.env, limit, cursor);
  if (json) {
    renderJson(context.io, {
      ok: true,
      operation: "event catch-up",
      ...response,
    });
    return 0;
  }
  renderEventCatchUp(context.io, response);
  return 0;
}

async function writeWatchOutput(
  io: CliIo,
  output: string,
  stopSignal: AbortSignal,
): Promise<boolean> {
  if (io.stdout.write(output) !== false) return true;
  if (io.stdout.once === undefined) {
    if (stopSignal.aborted) return false;
    await new Promise<void>((resolve) =>
      stopSignal.addEventListener("abort", () => resolve(), { once: true }),
    );
    return false;
  }

  return await new Promise<boolean>((resolve, reject) => {
    let settled = false;
    const onDrain = (): void => settle(() => resolve(true));
    const onClose = (): void => settle(() => resolve(false));
    const onError = (error: Error): void => settle(() => reject(error));
    const onStop = (): void => settle(() => resolve(false));
    const cleanUp = (): void => {
      io.stdout.off?.("drain", onDrain);
      io.stdout.off?.("close", onClose);
      io.stdout.off?.("error", onError);
      stopSignal.removeEventListener("abort", onStop);
    };
    const settle = (complete: () => void): void => {
      if (settled) return;
      settled = true;
      cleanUp();
      complete();
    };

    io.stdout.once?.("drain", onDrain);
    io.stdout.once?.("close", onClose);
    io.stdout.once?.("error", onError);
    stopSignal.addEventListener("abort", onStop, { once: true });
    if (stopSignal.aborted) onStop();
  });
}

async function runWatch(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  if (positional[0] !== "watch") {
    throw usageDiagnostic();
  }
  let cursor: string | undefined;
  for (let index = 1; index < positional.length; index += 1) {
    const argument = positional[index];
    const value = positional[index + 1];
    if (
      argument === "--cursor" &&
      cursor === undefined &&
      value !== undefined
    ) {
      if (value.length === 0) throw usageDiagnostic();
      cursor = value;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }

  const watch = await openQueueEventWatch(context.env, cursor);
  let stopped = false;
  const stopController = new AbortController();
  const stopSignal = new Promise<void>((resolve) => {
    stopController.signal.addEventListener("abort", () => resolve(), {
      once: true,
    });
  });
  const stop = (): void => {
    stopped = true;
    stopController.abort();
  };
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  try {
    while (!stopped) {
      const nextFramePromise = watch.nextFrame();
      const next = await Promise.race([
        nextFramePromise.then(
          (frame) => ({ kind: "frame" as const, frame }),
          (error) => ({ kind: "error" as const, error }),
        ),
        stopSignal.then(() => ({ kind: "stop" as const })),
      ]);
      if (next.kind === "stop") {
        void watch.close();
        void nextFramePromise.catch(() => undefined);
        return 0;
      }
      if (next.kind === "error") {
        throw next.error;
      }
      const frame: QueueEventWatchFrame = next.frame;
      const output = json
        ? `${terminalSafeJson({ ok: true, operation: "watch", ...frame })}\n`
        : renderWatchFrame(frame);
      if (
        !(await writeWatchOutput(context.io, output, stopController.signal))
      ) {
        return 0;
      }
      if (frame.type === "event") {
        await watch.acknowledge(frame.cursor);
      }
    }
    return 0;
  } finally {
    process.off("SIGINT", stop);
    process.off("SIGTERM", stop);
    void watch.close();
  }
}

async function runTrigger(
  positional: readonly string[],
  context: CliContext,
  json: boolean,
): Promise<number> {
  const definitionId = positional[1];
  const inputPath = positional[2];
  if (definitionId === undefined || inputPath === undefined) {
    throw usageDiagnostic();
  }

  let idempotencyKey: string | undefined;
  let label: string | undefined;
  let limit = 50;
  let cursor: string | undefined;
  for (let index = 3; index < positional.length; index += 1) {
    const argument = positional[index];
    const value = positional[index + 1];
    if (value === undefined) throw usageDiagnostic();
    if (argument === "--idempotency-key") {
      if (idempotencyKey !== undefined || value.length === 0) {
        throw usageDiagnostic();
      }
      idempotencyKey = value;
      index += 1;
      continue;
    }
    if (argument === "--label") {
      if (label !== undefined) throw usageDiagnostic();
      label = value;
      index += 1;
      continue;
    }
    if (argument === "--limit") {
      limit = parseIntArg(value, "/limit");
      index += 1;
      continue;
    }
    if (argument === "--cursor") {
      if (cursor !== undefined || value.length === 0) throw usageDiagnostic();
      cursor = value;
      index += 1;
      continue;
    }
    throw usageDiagnostic();
  }
  if (idempotencyKey === undefined) throw usageDiagnostic();

  const document = await readInput(
    inputPath,
    context,
    "TRIGGER_INPUT_READ_FAILED",
    `Make ${JSON.stringify(inputPath)} readable for omqueue trigger.`,
  );
  const input = parseTriggerInputDocument(document);
  const job = await requestQueueTrigger(
    context.env,
    definitionId,
    idempotencyKey,
    input,
    limit,
    cursor,
    label,
  );
  if (json) {
    renderJson(context.io, { ok: true, operation: "trigger", job });
    return 0;
  }
  context.io.stdout.write(
    `Job ${job.jobId} ${job.state} from Definition ${job.definitionId} revision ${job.definitionRevision} createdAt=${job.createdAt} queuedAt=${job.queuedAt}.\n`,
  );
  context.io.stdout.write(
    `Label: ${job.label === undefined ? "(unnamed)" : terminalSafeJson(job.label)}\n`,
  );
  context.io.stdout.write(
    `Trigger input: bytes=${job.triggerInputBytes} sha256=${job.triggerInputSha256}\n`,
  );
  context.io.stdout.write(
    `Definition snapshot: sha256=${job.definitionSnapshotSha256}\n`,
  );
  return 0;
}

export async function runCli(
  argv: readonly string[],
  context: CliContext = defaultContext,
): Promise<number> {
  // Run owns its token grammar before legacy flag removal can alter literal argv.
  const runIndex =
    argv[0] === "run" ? 0 : argv[0] === "--json" && argv[1] === "run" ? 1 : -1;
  if (runIndex >= 0) {
    const outcome = await runNativeRun(
      [...argv.slice(0, runIndex), ...argv.slice(runIndex + 1)],
      context.env,
    );
    if (outcome.kind === "help") {
      renderContextualHelp(context.io, "run");
      return 0;
    }
    if (outcome.kind === "rejected") {
      renderDiagnostic(context.io, outcome.diagnostic, outcome.json);
      return 2;
    }
    const partial = outcome.result.outcome === "partial_success";
    if (outcome.json)
      renderJson(
        context.io,
        { ok: !partial, operation: "run", result: outcome.result },
        partial,
      );
    else {
      context.io.stdout.write(outcome.human);
      if (
        outcome.result.outcome === "partial_success" &&
        outcome.result.enableDiagnostic !== undefined
      )
        renderDiagnostic(context.io, outcome.result.enableDiagnostic, false);
    }
    return partial ? 2 : 0;
  }
  const optionValueIndexes = commandOptionValueIndexes(argv);
  const json = argv.some(
    (argument, index) =>
      argument === "--json" && !optionValueIndexes.has(index),
  );
  const positional = argv.filter(
    (argument, index) => argument !== "--json" || optionValueIndexes.has(index),
  );

  try {
    if (
      argv.length === 0 ||
      (positional.length === 1 && positional[0] === "--help")
    ) {
      renderTopLevelHelp(context.io);
      return 0;
    }

    if (
      argv.some(
        (argument, index) =>
          argument === "--help" && !optionValueIndexes.has(index),
      )
    ) {
      const key = contextualHelpKey(argv);
      if (key === undefined) throw usageDiagnostic();
      renderContextualHelp(context.io, key);
      return 0;
    }

    if (positional[0] === "logs") {
      return await runOutputFollow(
        ["output", "follow", ...positional.slice(1)],
        context,
        json,
        true,
      );
    }

    if (positional[0] === "jobs" || positional[0] === "schedules") {
      return await runEverydayList(positional, context, json);
    }

    if (positional[0] === "completion") {
      if (argv.length === 2 && positional.length === 2) {
        if (positional[1] === "bash") {
          context.io.stdout.write(BASH_COMPLETION);
          return 0;
        }
        if (positional[1] === "zsh") {
          context.io.stdout.write(ZSH_COMPLETION);
          return 0;
        }
      }
      throw usageDiagnostic("completion");
    }

    if (positional.length === 1 && positional[0] === "web") {
      await (context.runWeb ?? runLocalWebConsole)({
        env: context.env,
        onReady: ({ url }) => {
          if (json) {
            renderJson(context.io, { ok: true, operation: "web", url });
          } else {
            context.io.stdout.write(`Web console: ${url}\n`);
          }
        },
      });
      return 0;
    }

    if (positional.length === 1 && positional[0] === "status") {
      const status = await (context.status ?? requestQueueStatus)(context.env);
      if (json) {
        renderJson(context.io, { ok: true, operation: "status", status });
      } else {
        renderStatus(context.io, status);
      }
      return 0;
    }

    if (positional[0] === "check") {
      let limit: number | undefined;
      let cursor: string | undefined;
      for (let index = 1; index < positional.length; index += 1) {
        const argument = positional[index];
        const value = positional[index + 1];
        if (value === undefined) throw usageDiagnostic();
        if (argument === "--limit" && limit === undefined) {
          limit = parseIntArg(value, "/limit");
          index += 1;
          continue;
        }
        if (
          argument === "--cursor" &&
          cursor === undefined &&
          value.length > 0
        ) {
          cursor = value;
          index += 1;
          continue;
        }
        throw usageDiagnostic();
      }
      const check = await (context.check ?? requestQueueCheck)(
        context.env,
        limit,
        cursor,
      );
      if (json) {
        renderJson(context.io, { ok: true, operation: "check", check });
      } else {
        renderCheck(context.io, check);
      }
      return 0;
    }

    if (
      positional.length === 2 &&
      positional[0] === "startup" &&
      positional[1] === "status"
    ) {
      const result = await (
        context.startupStatus ?? ((env) => observeStartupStatus({ env }))
      )(context.env);
      if (json) {
        renderJson(context.io, {
          ok: true,
          operation: "startup status",
          result,
        });
      } else {
        context.io.stdout.write(
          `Startup observation: observedAt=${result.observedAt} platform=${result.adapter.platform} label=${result.adapter.label} target=${result.adapter.target}\n`,
        );
        context.io.stdout.write(
          `Installation: state=${result.installation.state} manifestPath=${JSON.stringify(result.adapter.manifestPath)} expectedSha256=${result.installation.expectedSha256} observedSha256=${result.installation.observedSha256 ?? "none"}\nNext: ${result.installation.nextAction}\n`,
        );
        if (result.installation.diagnostic !== null) {
          context.io.stdout.write(
            `${result.installation.diagnostic.code}: ${result.installation.diagnostic.message} Evidence=${JSON.stringify(result.installation.diagnostic.evidence)} Next=${result.installation.diagnostic.nextAction}\n`,
          );
        }
        context.io.stdout.write(
          `Platform service: state=${result.platformService.state} evidence=${JSON.stringify(result.platformService.evidence)}\nNext: ${result.platformService.nextAction}\n`,
        );
        if (result.platformService.diagnostic !== null) {
          context.io.stdout.write(
            `${result.platformService.diagnostic.code}: ${result.platformService.diagnostic.message} Evidence=${JSON.stringify(result.platformService.diagnostic.evidence)} Next=${result.platformService.diagnostic.nextAction}\n`,
          );
        }
        context.io.stdout.write(
          `Queue: state=${result.queue.state} queueState=${result.queue.queueState ?? "none"} ownerId=${result.queue.ownerId ?? "none"} pid=${result.queue.pid ?? "none"} startedAt=${result.queue.startedAt ?? "none"} processStartEvidence=${JSON.stringify(result.queue.processStartEvidence)}\nNext: ${result.queue.nextAction}\n`,
        );
        if (result.queue.diagnostic !== null) {
          context.io.stdout.write(
            `${result.queue.diagnostic.code}: ${result.queue.diagnostic.message} Evidence=${JSON.stringify(result.queue.diagnostic.evidence)} Next=${result.queue.diagnostic.nextAction}\n`,
          );
        }
        context.io.stdout.write(
          `Ownership: state=${result.ownership.state} servicePid=${result.ownership.servicePid ?? "none"} queuePid=${result.ownership.queuePid ?? "none"}\nNext: ${result.ownership.nextAction}\n`,
        );
        if (result.ownership.diagnostic !== null) {
          context.io.stdout.write(
            `${result.ownership.diagnostic.code}: ${result.ownership.diagnostic.message} Evidence=${JSON.stringify(result.ownership.diagnostic.evidence)} Next=${result.ownership.diagnostic.nextAction}\n`,
          );
        }
      }
      return 0;
    }

    if (
      positional.length === 2 &&
      positional[0] === "startup" &&
      positional[1] === "start"
    ) {
      const result = await (
        context.startupStart ?? ((env) => startInstalledQueue({ env }))
      )(context.env);
      if (json) {
        renderJson(context.io, {
          ok: true,
          operation: "startup start",
          result,
        });
      } else {
        context.io.stdout.write(
          `Startup adapter: platform=${result.platform} label=${result.label} target=${result.target}\n`,
        );
        context.io.stdout.write(
          `Manifest: path=${JSON.stringify(result.manifestPath)} changed=${result.manifestChanged}\n`,
        );
        context.io.stdout.write(
          `Service: state=${result.service.state} pid=${result.service.pid}\n`,
        );
        context.io.stdout.write(
          `Queue: state=${result.queue.state} ownerId=${result.queue.ownerId} pid=${result.queue.pid} startedAt=${result.queue.startedAt} processStartEvidence=${JSON.stringify(result.queue.processStartEvidence)}\n`,
        );
      }
      return 0;
    }

    if (
      positional.length === 2 &&
      positional[0] === "startup" &&
      positional[1] === "restart"
    ) {
      const result = await (
        context.startupRestart ?? ((env) => restartInstalledQueue({ env }))
      )(context.env);
      if (json) {
        renderJson(context.io, {
          ok: true,
          operation: "startup restart",
          result,
        });
      } else {
        context.io.stdout.write(
          `Startup adapter: platform=${result.platform} label=${result.label} target=${result.target}\n`,
        );
        context.io.stdout.write(
          `Manifest: path=${JSON.stringify(result.manifestPath)} drift=false\n`,
        );
        context.io.stdout.write(
          `Service restarted: state=${result.service.state} pid=${result.service.pid}\n`,
        );
        context.io.stdout.write(
          `Queue: state=${result.queue.state} ownerId=${result.queue.ownerId} pid=${result.queue.pid} startedAt=${result.queue.startedAt} processStartEvidence=${JSON.stringify(result.queue.processStartEvidence)}\n`,
        );
      }
      return 0;
    }

    if (
      positional.length >= 2 &&
      positional[0] === "startup" &&
      positional[1] === "stop"
    ) {
      let limit: number | undefined;
      let cursor: string | undefined;
      for (let index = 2; index < positional.length; index += 1) {
        const argument = positional[index];
        const value = positional[index + 1];
        if (value === undefined) throw usageDiagnostic();
        if (argument === "--limit" && limit === undefined) {
          limit = parseIntArg(value, "/limit");
          index += 1;
          continue;
        }
        if (
          argument === "--cursor" &&
          cursor === undefined &&
          value.length > 0
        ) {
          cursor = value;
          index += 1;
          continue;
        }
        throw usageDiagnostic();
      }
      const result = await (
        context.startupStop ??
        ((env, pageLimit, pageCursor) =>
          stopInstalledQueue({
            env,
            ...(pageLimit === undefined ? {} : { limit: pageLimit }),
            ...(pageCursor === undefined ? {} : { cursor: pageCursor }),
          }))
      )(context.env, limit, cursor);
      if (json) {
        renderJson(context.io, {
          ok: true,
          operation: "startup stop",
          result,
        });
      } else {
        context.io.stdout.write(
          `Background operation stopped: platform=${result.platform} label=${result.label} target=${result.target}\n`,
        );
        context.io.stdout.write(
          `Manifest retained: path=${JSON.stringify(result.manifestPath)} retained=${result.manifestRetained}\n`,
        );
        context.io.stdout.write(
          `Service: state=${result.service.state} previousPid=${result.service.previousPid}\n`,
        );
        context.io.stdout.write(
          `Queue stopped: ownerId=${result.queue.ownerId} pid=${result.queue.pid} startedAt=${result.queue.startedAt} processStartEvidence=${JSON.stringify(result.queue.processStartEvidence)}\n`,
        );
        context.io.stdout.write(
          "Host configuration, database, Jobs, Schedules, artifacts, and history were preserved.\n",
        );
        context.io.stdout.write(`Next: ${result.nextAction}\n`);
      }
      return 0;
    }

    if (
      positional.length >= 2 &&
      positional[0] === "startup" &&
      positional[1] === "remove"
    ) {
      let limit: number | undefined;
      let cursor: string | undefined;
      for (let index = 2; index < positional.length; index += 1) {
        const argument = positional[index];
        const value = positional[index + 1];
        if (value === undefined) throw usageDiagnostic();
        if (argument === "--limit" && limit === undefined) {
          limit = parseIntArg(value, "/limit");
          index += 1;
          continue;
        }
        if (
          argument === "--cursor" &&
          cursor === undefined &&
          value.length > 0
        ) {
          cursor = value;
          index += 1;
          continue;
        }
        throw usageDiagnostic();
      }
      const result = await (
        context.startupRemove ??
        ((env, pageLimit, pageCursor) =>
          removeInstalledQueue({
            env,
            ...(pageLimit === undefined ? {} : { limit: pageLimit }),
            ...(pageCursor === undefined ? {} : { cursor: pageCursor }),
          }))
      )(context.env, limit, cursor);
      if (json) {
        renderJson(context.io, {
          ok: true,
          operation: "startup remove",
          result,
        });
      } else {
        context.io.stdout.write(
          `Startup adapter removed: platform=${result.platform} label=${result.label} target=${result.target}\n`,
        );
        context.io.stdout.write(
          `Manifest: path=${JSON.stringify(result.manifestPath)} removed=${result.manifestRemoved}\n`,
        );
        context.io.stdout.write(
          `Service: state=${result.service.state} previousPid=${result.service.previousPid}\n`,
        );
        context.io.stdout.write(
          `Queue stopped: ownerId=${result.queue.ownerId} pid=${result.queue.pid} startedAt=${result.queue.startedAt} processStartEvidence=${JSON.stringify(result.queue.processStartEvidence)}\n`,
        );
        context.io.stdout.write(
          "Durable Queue state and Host configuration were preserved.\n",
        );
      }
      return 0;
    }

    if (
      positional.length === 2 &&
      positional[0] === "daemon" &&
      positional[1] === "run"
    ) {
      await (context.runDaemon ?? runForegroundDaemon)({
        env: context.env,
        onReady: ({ status }) => {
          if (json) {
            renderJson(context.io, {
              ok: true,
              operation: "daemon run",
              status,
            });
          } else {
            context.io.stdout.write("Queue daemon ready:\n");
            renderStatus(context.io, status);
          }
        },
      });
      return 0;
    }

    if (
      positional.length === 3 &&
      positional[0] === "config" &&
      (positional[1] === "validate" || positional[1] === "apply")
    ) {
      const operation = positional[1];
      const documentPath = positional[2];
      if (documentPath === undefined) throw usageDiagnostic();
      const input = await readInput(
        documentPath,
        context,
        "HOST_CONFIG_READ_FAILED",
        `Make ${JSON.stringify(documentPath)} readable for omqueue config ${operation}.`,
      );

      if (operation === "validate") {
        const configuration = context.validate(input);
        if (json) {
          renderJson(context.io, {
            ok: true,
            operation: "validate",
            configVersion: configuration.configVersion,
          });
        } else {
          context.io.stdout.write(
            `Host configuration is valid (version ${configuration.configVersion}).\n`,
          );
        }
        return 0;
      }

      const result = await context.apply(input, context.env);
      if (json) {
        renderJson(context.io, {
          ok: true,
          operation: "apply",
          changed: result.changed,
          configVersion: result.configuration.configVersion,
          configFile: result.roots.configFile,
          stateRoot: result.roots.stateRoot,
          runtimeRoot: result.roots.runtimeRoot,
          runtimeSource: result.roots.runtimeSource,
          nextAction: result.changed
            ? "Restart the installed daemon explicitly before expecting it to load this disk configuration."
            : "No action is required; disk configuration was already identical.",
        });
      } else {
        context.io.stdout.write(
          result.changed
            ? `Host configuration version ${result.configuration.configVersion} written to ${result.roots.configFile}.\n`
            : `Host configuration version ${result.configuration.configVersion} at ${result.roots.configFile} is unchanged.\n`,
        );
        context.io.stdout.write(`State root: ${result.roots.stateRoot}\n`);
        context.io.stdout.write(
          `Runtime root: ${result.roots.runtimeRoot} (${result.roots.runtimeSource})\n`,
        );
        context.io.stdout.write(
          result.changed
            ? "Next action: Restart the installed daemon explicitly before expecting it to load this disk configuration.\n"
            : "Next action: No action is required; disk configuration was already identical.\n",
        );
      }
      return 0;
    }

    if (positional.length >= 1 && positional[0] === "watch") {
      return await runWatch(positional, context, json);
    }

    if (
      positional.length >= 2 &&
      positional[0] === "job" &&
      positional[1] === "list"
    ) {
      return await runJobList(positional, context, json);
    }

    if (
      positional.length >= 2 &&
      positional[0] === "job" &&
      positional[1] === "inspect"
    ) {
      return await runJobInspect(positional, context, json);
    }

    if (
      positional.length >= 2 &&
      positional[0] === "job" &&
      positional[1] === "cancel"
    ) {
      return await runJobCancel(positional, context, json);
    }

    if (
      positional.length >= 2 &&
      positional[0] === "job" &&
      positional[1] === "retry"
    ) {
      return await runJobRetry(positional, context, json);
    }

    if (
      positional.length >= 3 &&
      positional[0] === "job" &&
      positional[1] === "execution-hold" &&
      positional[2] === "release"
    ) {
      return await runExecutionHoldRelease(positional, context, json);
    }

    if (
      positional.length >= 2 &&
      positional[0] === "output" &&
      positional[1] === "read"
    ) {
      return await runOutputRead(positional, context, json);
    }

    if (
      positional.length >= 2 &&
      positional[0] === "output" &&
      positional[1] === "follow"
    ) {
      return await runOutputFollow(positional, context, json);
    }

    if (positional.length >= 1 && positional[0] === "trigger") {
      return await runTrigger(positional, context, json);
    }

    if (
      positional.length >= 2 &&
      positional[0] === "event" &&
      positional[1] === "catch-up"
    ) {
      return await runEventCatchUp(positional, context, json);
    }

    if (positional.length >= 2 && positional[0] === "schedule") {
      if (positional[1] === "edit") {
        if (
          argv.filter(
            (argument, index) =>
              argument === "--json" && !optionValueIndexes.has(index),
          ).length > 1
        ) {
          throw usageDiagnostic("schedule edit");
        }
        return await runScheduleEdit(positional, context, json);
      }
      if (positional[1] === "apply") {
        return await runScheduleApply(positional, context, json);
      }
      if (
        positional[1] === "enable" ||
        positional[1] === "disable" ||
        positional[1] === "archive" ||
        positional[1] === "restore"
      ) {
        return await runScheduleLifecycle(
          positional,
          context,
          json,
          positional[1],
        );
      }
      if (positional[1] === "inspect") {
        return await runScheduleInspect(positional, context, json);
      }
      if (positional[1] === "list") {
        return await runScheduleList(positional, context, json);
      }
      if (positional[1] === "revisions") {
        return await runScheduleRevisions(positional, context, json);
      }
      if (positional[1] === "export") {
        return await runScheduleExport(positional, context, json);
      }
    }

    if (positional.length >= 2 && positional[0] === "definition") {
      if (positional[1] === "apply") {
        return await runDefinitionApply(positional, context, json);
      }
      if (positional[1] === "enable") {
        return await runDefinitionEnable(positional, context, json);
      }
      if (
        positional[1] === "disable" ||
        positional[1] === "archive" ||
        positional[1] === "restore"
      ) {
        return await runDefinitionLifecycle(
          positional,
          context,
          json,
          positional[1],
        );
      }
      if (positional[1] === "inspect") {
        return await runDefinitionInspect(positional, context, json);
      }
      if (positional[1] === "list") {
        return await runDefinitionList(positional, context, json);
      }
      if (positional[1] === "revisions") {
        return await runDefinitionRevisions(positional, context, json);
      }
      if (positional[1] === "readiness") {
        return await runDefinitionReadiness(positional, context, json);
      }
      if (positional[1] === "export") {
        return await runDefinitionExport(positional, context, json);
      }
    }

    throw usageDiagnostic();
  } catch (error) {
    const diagnostic = isQueueDiagnosticError(error)
      ? error.diagnostic.code === "CLI_USAGE_INVALID"
        ? usageDiagnostic(contextualHelpKey(argv)).diagnostic
        : error.diagnostic
      : {
          code: "OMQUEUE_INTERNAL_ERROR",
          message: "OMQueue encountered an unexpected error.",
          evidence: {},
          nextAction: "Inspect the command invocation and retry.",
        };
    renderDiagnostic(
      context.io,
      diagnostic,
      positional[0] === "completion" ? false : json,
    );
    return isQueueDiagnosticError(error) ? 2 : 1;
  }
}
