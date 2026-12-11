# OMQueue Product Specification

> Status: Delivered, living spec-anchored contract.
>
> Approved baseline: [GitHub issue #1](https://github.com/luizomf/omqueue/issues/1).
> Observable changes require an accepted issue or specification and must update
> this document when they amend this contract.

## Delivered amendments

The following accepted contracts extend or clarify the original delivery:

- [#178](https://github.com/luizomf/omqueue/issues/178) adds native everyday `run`,
  compact `jobs` / `schedules`, and `logs` journeys through the existing managed
  Quick Run launcher, bounded lists and Output-follow loop. It preserves literal
  argv, strict bounded preflight, canonical execution environment, truthful
  acceptance uncertainty, old structured interfaces and external automation.
- [#174](https://github.com/luizomf/omqueue/issues/174) makes existing Schedule
  editing an ordinary CLI and Web task: timing, zone, and Label changes preserve
  identity, status, opaque work and history; revision bookkeeping stays internal
  or read-only; repeated deliberate Web saves advance their base while unchanged
  ambiguous transport replays the original request. Existing low-level clients
  and Queue mechanics remain unchanged.
- [#172](https://github.com/luizomf/omqueue/issues/172) records bounded trusted
  host-boot identity in supervisor evidence and lets startup preserve an
  Attempt's immutable `unknown` outcome with durable `host_reboot` termination
  evidence and without an Execution hold when a changed boot identity proves
  that its prior local process tree ended, while legacy,
  missing, invalid, and same-boot uncertainty remains fenced without redelivery.
- [#149](https://github.com/luizomf/omqueue/issues/149) adds reversible
  Startup Stop through CLI, stable JSON, and System: Queue-owned bounded active
  Attempt and Execution-hold preflight, admission fencing, exact adapter
  ownership and manifest checks, persistent service disablement, retained
  integration and durable state, bounded partial recovery, and explicit later
  Start.
- [#148](https://github.com/luizomf/omqueue/issues/148) adds a separately
  confirmed dangerous-administration System action that removes only the owned
  Startup integration after fail-closed Queue preflight, bounded active-Attempt
  blockers, admission fencing, ownership verification, and exact partial
  outcome evidence, while preserving all durable Queue state and stable replay.
- [#147](https://github.com/luizomf/omqueue/issues/147) adds separately
  confirmed, lifecycle-valid System Start and Restart controls over the existing
  Startup adapter, with observation-fenced interaction replay, exact ownership
  rejection, bounded verified-ready progress, and no Host-configuration or
  durable Queue-state mutation.
- [#146](https://github.com/luizomf/omqueue/issues/146) adds daemon-independent
  Startup status through CLI and read-only System presentation, preserving
  independent Queue, Host-configuration, storage, migration, manifest, platform,
  and ownership evidence without Startup controls or raw manager output.
- [#145](https://github.com/luizomf/omqueue/issues/145) extends the primary
  Quick Run command journey to ordinary durable exact, relative-to-exact, and
  cron Schedules, with explicit time zone, Late policy, apply-then-enable
  partial outcomes, interaction-stable replay, and linked managed Definition
  evidence.
- [#144](https://github.com/luizomf/omqueue/issues/144) makes Quick Run the
  primary Run journey through a packaged direct-execution launcher, strict
  command form, ordinary managed Definitions, fail-closed marker/key discovery,
  relocation and payload reconciliation, fixed default ceilings and Retry, and
  interaction-stable asynchronous Trigger acceptance.
- [#143](https://github.com/luizomf/omqueue/issues/143) adds selected Schedule
  enable, disable, archive, and restore controls to the attached console, with
  Definition and Trigger compatibility protection, future-Occurrence-only
  effects, stable replay/no-op evidence, authoritative refresh, retained
  history, disabled restoration, and explicit separate Job Cancellation.
- [#142](https://github.com/luizomf/omqueue/issues/142) adds a guided Schedule
  editor for exact, strict relative-to-exact, and numeric cron timing, ordinary
  immutable apply and convergence, exact Definition Trigger input, and explicit
  post-apply enablement with durable disabled partial-success evidence.
- [#141](https://github.com/luizomf/omqueue/issues/141) adds bounded Dashboard
  Schedule evidence and a read-only Schedules journey through canonical summary
  filters and continuation, direct archived inspection, and on-demand selected
  Schedule, Trigger input, Occurrence, and fixed Definition command evidence.
- [#140](https://github.com/luizomf/omqueue/issues/140) adds the explicit
  Advanced Trigger Definition lane within Run, preserving enabled stable
  identity selection, exact JSON Trigger input and optional Label, bounded
  validation continuation, interaction-stable Idempotency, asynchronous durable
  Job acceptance, and browser authority protections.
- [#139](https://github.com/luizomf/omqueue/issues/139) adds confirmed,
  complete-identity browser Definition enable, disable, archive, and restore
  through existing Queue lifecycle operations, preserving fresh readiness,
  enabled-Schedule protection, future-only admission, stable no-ops, and exact
  refreshed evidence.
- [#138](https://github.com/luizomf/omqueue/issues/138) adds a sectioned
  Advanced Definition editor for complete ordinary apply documents, preserving
  disabled creation, convergent replay, immutable current-base revisions,
  stale rejection, readiness and enabled-Schedule protection, exact bounded
  diagnostics, and browser interaction identity without lifecycle actions.
- [#137](https://github.com/luizomf/omqueue/issues/137) adds the Advanced,
  read-only Job Definitions browser library through bounded canonical discovery,
  immutable revision inspection, host readiness, and portable export evidence.
- [#136](https://github.com/luizomf/omqueue/issues/136) adds guarded browser
  Manual Retry and Execution-hold release choices, with interaction-stable
  Recovery identity, exact duplicate-effect acknowledgement, and refreshed
  immutable Attempt and hold evidence.
- [#135](https://github.com/luizomf/omqueue/issues/135) adds guarded,
  identity-selected browser Job Cancellation through one closed-shape intent,
  with waiting-versus-active confirmation, non-rollback warnings,
  interaction-stable retries, and exact refreshed Queue evidence.
- [#134](https://github.com/luizomf/omqueue/issues/134) adds one explicit
  browser Output observation for a selected Job through supported bounded
  Queue reads, independent stdout and stderr panes, browser backpressure,
  terminal draining, byte-safe tagged rendering, and explicit incomplete or
  lost-daemon evidence.
- [#133](https://github.com/luizomf/omqueue/issues/133) adds recent Dashboard
  Jobs and a complete read-only Jobs browser journey through canonical bounded
  `job list` and `job inspect` evidence, exact filters, opaque continuation, and
  progressive selected-Job inspection.
- [#132](https://github.com/luizomf/omqueue/issues/132) keeps the bounded
  Dashboard current through acknowledged Queue events, explicit reconnect and
  cursor/source discontinuity evidence, and complete supported-state
  resynchronization without collapsing independent status dimensions.
- [#151](https://github.com/luizomf/omqueue/issues/151) establishes the attached
  console's task-first application shell, Dashboard status language, progressive
  exact evidence, accessibility baseline, semantic state patterns, and narrow
  layout without adding later browser destinations or Queue behavior.
- [#131](https://github.com/luizomf/omqueue/issues/131) adds an attached,
  secured, status-only local browser console on a collision-free loopback port,
  with one in-memory bootstrap exchange and one process-lifetime browser
  session using the production Queue protocol.
- [#110](https://github.com/luizomf/omqueue/issues/110) adds optional immutable
  Labels, bounded operational Job and Schedule discovery, exact Label filters,
  and supported live Output following through the existing Queue boundary.

- [#113](https://github.com/luizomf/omqueue/issues/113) filters bounded current
  Job discovery by one exact case-sensitive immutable Label, composes it with
  state and captured Concurrency-key filters, and binds only its SHA-256 digest
  into opaque continuation.
- [#114](https://github.com/luizomf/omqueue/issues/114) filters bounded current
  Schedule discovery by one exact case-sensitive current-revision Label,
  composes it with the canonical Schedule-status set, and binds only its SHA-256
  digest into opaque continuation.
- [#117](https://github.com/luizomf/omqueue/issues/117) follows one Job's
  latest visible and later Attempt Output in one long-lived CLI process through
  ordinary bounded Queue reads, with safe tagged, NDJSON, and exact raw modes,
  terminal draining, backpressure, and explicit incomplete-unknown evidence.
- [#116](https://github.com/luizomf/omqueue/issues/116) filters bounded
  normally discoverable Schedule pages by one or more exact current `enabled`,
  `disabled`, or `completed` statuses, with canonical OR-set normalization,
  live per-page membership, and query-bound continuation.
- [#111](https://github.com/luizomf/omqueue/issues/111) enriches bounded
  current-state Schedule discovery with each current immutable revision's
  optional Label, Definition identity, exact `at` or `cron` timing and time zone,
  and Late policy, without per-row inspection or Trigger-input interpretation.
- [#112](https://github.com/luizomf/omqueue/issues/112) enriches bounded
  current-state Job discovery with optional immutable Labels and each Job's
  highest persisted Attempt plus direct stdout, stderr, and optional Result
  artifact identities, without per-row inspection or dense history.
- [#118](https://github.com/luizomf/omqueue/issues/118) copies each fired
  Occurrence's exact immutable Schedule revision Label or absence into its Job,
  preserving Job immutability and all Queue mechanics across later revisions and
  restart.
- [#115](https://github.com/luizomf/omqueue/issues/115) retains optional bounded
  Labels on manually Triggered Jobs, including exact Idempotency and
  validation-cursor identity, migration compatibility, immutable inspection,
  and safe human presentation, without changing Queue mechanics.
- [#119](https://github.com/luizomf/omqueue/issues/119) retains optional bounded
  Labels in immutable Schedule revisions, including validation, migration,
  convergence, inspection, export, and safe human presentation, without changing
  scheduling mechanics.
- [#73](https://github.com/luizomf/omqueue/issues/73) makes contextual CLI
  help self-explanatory, adds static offline Bash and Zsh completion, and adds a
  concise task-oriented CLI guide without changing Queue behavior or existing
  operational interfaces.
- [#60](https://github.com/luizomf/omqueue/issues/60) clarifies concise,
  discoverable human CLI help and Output artifact navigation.
- [#65](https://github.com/luizomf/omqueue/issues/65) adds bounded,
  current-state Job discovery through the Queue protocol and CLI.
- [#66](https://github.com/luizomf/omqueue/issues/66) adds filtering of current
  Job discovery by public Job state.
- [#67](https://github.com/luizomf/omqueue/issues/67) adds exact filtering by
  captured Concurrency key.

## Problem Statement

Local automation currently depends on ad hoc scripts, platform schedulers, tool-specific automation, and process-name cleanup. Those mechanisms can launch work, but they do not provide one durable account of what was accepted, which execution is active, what happened across daemon restarts, whether Cancellation was confirmed, or whether a repeated submission created duplicate effects. They also make humans and models reconstruct state from logs and host files.

OMQueue needs to provide a durable, per-user, per-host Job queue and Scheduler for macOS and Linux. It must reliably manage registered executable work without interpreting the Workflow, credentials, application behavior, remote resources, or business result inside that work.

## Solution

Deliver the first OMQueue runtime as a TypeScript/Node.js 24 Queue core, Queue daemon, OMQueue CLI, Scheduler, Dispatcher, and Command Runner. Clients use a versioned local Queue protocol over an owner-only Unix socket. The Queue persists Jobs, Attempts, immutable configuration revisions, Schedule Occurrences, Queue events, idempotency bindings, outcomes, and recovery evidence in SQLite-backed durable state.

A Job Definition fixes a structured executable, argument vector, working directory, validation schema, limits, Retry policy, and optional Concurrency key. A Trigger supplies strictly validated JSON input and creates an immutable Job snapshot. An independent Attempt supervisor owns each local process group, Output capture, Cancellation, and terminal evidence so work can survive daemon restarts without allowing supervisors to write SQLite.

The Queue owns durable admission, scheduling, dispatch, lifecycle, capacity, Output, mechanical outcomes, and actionable diagnostics. The invoked command remains free to orchestrate agents, network access, filesystem changes, PTYs, sockets, subprocesses, SSH, and external services; OMQueue neither interprets nor secures that internal behavior.

The default durable state location is `${XDG_STATE_HOME:-~/.local/state}/omqueue`, the bootstrap configuration is `${XDG_CONFIG_HOME:-~/.config}/omqueue/config.json`, and ephemeral sockets and locks use `${XDG_RUNTIME_DIR}/omqueue` when available or the private state-root fallback.

Operator intent may be captured as an optional immutable Label on a Schedule revision or Job without changing Queue identity or mechanics. Existing bounded Job and Schedule discovery grows additively to expose those Labels and the compact current evidence needed for routine observation. Exact Label filters return stable identities even when Labels repeat. One explicit long-lived CLI invocation follows a Job's live Output through supported Queue reads without exposing SQLite, artifacts, runtime files, or processes directly.

An optional attached `omqueue web` presentation adapter serves a bundled,
task-first Dashboard from a collision-free ephemeral IPv4 loopback port. Its
first valid authorized navigation exchanges one high-entropy in-memory bootstrap
capability for the process's only HttpOnly SameSite=Strict browser session. The
Dashboard leads with plain current, recovering, degraded, partial, stale,
or unavailable Queue status, freshness, and a useful next action while
preserving complete exact technical evidence under progressive disclosure. A
System destination independently presents Queue availability,
Host-configuration drift, storage, migration, Startup integration, platform
state, and exact ownership. It remains available without a Queue response by
using the existing bounded Startup module. Only lifecycle-valid Start, Restart, or reversible Stop is shown: each is
separately confirmed and fenced to the complete ownership observation. Start and
Restart succeed only after platform-service PID and ready Queue owner agree. Stop
first obtains Queue-owned bounded active Attempt and Execution-hold evidence,
pauses new admission only when blocker-free, disables and stops or unloads the
owned service, verifies persistent stopped state, and retains the manifest and all
durable Queue state for explicit later Start. After platform stop control, it
observes termination for at most five monotonic seconds without repeating control.
A different service PID, failed or timed-out observation, a still-running service,
loaded launchd service, enabled systemd service, or changed retained manifest
remains explicit unverified post-control evidence, never success or permission to
stop another owner. A visually isolated
dangerous-administration area separately offers Remove
integration only for a matching installed adapter-owned Queue. Its confirmation
names the exact platform integration and states that Host configuration, Jobs,
Schedules, artifacts, and history remain. Removal fails closed without a Queue
response, reports active Attempt blockers through interaction-bound bounded
continuation, never Cancels work, and retains exact unchanged, partial, or
removed platform outcomes across transport replay. It uses bounded event catch-up, an acknowledged Queue-event watch, and periodic
status refresh to stay live. Disconnect, expired cursor, and changed daemon
source evidence remains explicit until a complete supported-state
resynchronization finishes. Recent Dashboard Jobs and one Jobs destination use
bounded canonical Job summaries, exact existing filters, opaque continuation,
and on-demand inspection of one stable Job identity, including direct links without
a source row. Loading or unavailable selection clears actionable Job state;
late inspection, Cancellation, recovery, and Output responses cannot restore a
previous selection or superseded lifecycle controls. Terminal Output evidence
updates the selected inspection and its valid actions together. A selected Job can start
one browser Output observation at the latest Attempt then visible, follow later
eligible Attempts through independent stdout and stderr byte cursors, and stop
only after proven terminal totals drain or explicit incomplete or daemon-loss
evidence ends that observation. Eligible selected Jobs can request guarded
Cancellation by complete stable identity. The browser explains immediate
waiting behavior versus active confirmed termination and the non-rollback
boundary before submission, preserves one interaction identity across transport
retries, and refreshes exact Queue Cancellation or race evidence. Eligible
failed and unknown Jobs also present Manual Retry from the immutable snapshot,
while an active unknown Execution hold can be released without starting work or
rewriting the outcome. The browser preserves one Recovery identity across
transport replay and requires the Queue's duplicate-effect acknowledgement only
for uncertain recovery. The Queue daemon remains Unix-socket-only and never
hosts HTTP or browser authority. An explicitly Advanced Job Definitions
library adds bounded discovery and direct archived inspection, selection of
current or immutable historical revisions, bounded readiness and revision
continuation, and portable export. Its Advanced editor creates disabled
Definitions or revises the current immutable contract through ordinary
convergent apply documents, with exact pre-mutation readiness and enabled
Schedule compatibility evidence and no lifecycle mutation or second durable
source. A selected Definition exposes only its current-status-valid enable,
disable, archive, or restore action through guarded complete-identity browser
intents. The console distinguishes future Trigger admission from accepted Jobs,
preserves fresh readiness and enabled-Schedule archive blockers with bounded
continuation, and refreshes canonical Definition evidence after every result. Run leads with Quick Run for one structured executable, literal argument
vector, absolute working directory, optional durable UTF-8 standard input,
optional Label, and optional fixed Concurrency key. The packaged launcher
executes the target directly with the canonical Command environment and no shell,
custom environment, Secret, `.env`, PTY, interactive, or binary-input facility.
The console provisions and reuses an ordinary managed Definition identified only
by a stable reserved package marker and exact Concurrency key, fails closed on
observed duplicates, reconciles marker-preserving package payload drift through
one current-base revision, readiness-checks and enables disabled managed
Definitions, and leaves archived or unmarked Definitions untouched. Managed
Definitions remain inspectable with 1 MiB Trigger input, 64 MiB Attempt Output,
16 MiB Result, one Attempt, and no timeout. The browser preserves one interaction identity across retries and returns Job
identity and initial state without waiting. The same command form can instead
apply one ordinary Schedule targeting the stable managed Definition identity:
an exact ISO instant, a strict positive relative delay converted upward once to
a visibly confirmed future whole-minute UTC instant, or numeric five-field cron
with an explicit IANA zone and Late policy. Apply precedes optional explicit
enablement; failed enablement reports the durable disabled Schedule identity and
revision with the exact Queue repair action. Exact replay creates no additional
Schedule identity or revision, and finite repeated one-time batches remain
unavailable. Quick Run locks all command and timing fields to the first preview
or submission. **Edit as new request** explicitly unlocks the preserved values
and discards the prior preview; it is unavailable during an in-flight request.
After an unconfirmed submission, unchanged retry retains the complete request
and interaction; abandoning it for new work requires duplicate-effect confirmation.
Known success instead links to the Job and logs or saved Schedule, including
partial enablement success, and offers deliberate **Start another Quick Run**,
not promoted replay. Run also retains one explicit Advanced Trigger Definition lane
over the production manual Trigger operation. It discovers enabled Definitions
through bounded canonical pages,
preserves exact JSON editor and optional Job Label input, binds one browser
interaction to its first complete request, retains that identity across exact
transport replay and validation continuation, exposes changed replay as an
Idempotency conflict, and returns durable Job identity and initial state without
waiting for execution. Bounded Dashboard Schedule evidence and a Schedules
journey preserve canonical status and exact Label filtering, opaque
continuation, archived exclusion, exact timing, time zone, Late policy,
Definition identity, and one-time completion links without per-row inspection.
Jobs and Schedules continuation uses the filters applied to that page, never
unsubmitted draft filter changes. Applying filters or restarting discovery starts
a new bounded query without the prior cursor.
Only one selected stable Schedule identity loads its immutable revision, Trigger
input, available completion Occurrence evidence, and current fixed Definition
command through supported Queue reads. A guided editor creates or revises
ordinary immutable Schedule apply documents with exact one-time, strict relative
delay converted upward once to a visible whole-minute exact instant, or numeric
five-field cron timing in an explicit IANA zone. It preserves exact JSON Trigger
input and field-local rejection evidence. An explicit enable choice runs only
after durable apply; failed enablement leaves and reports the durable disabled
Schedule identity and revision without rollback. Interaction-stable replay cannot
create another identity or revision. A selected current Schedule exposes only
its status-valid enable, disable, archive, or restore action by complete stable
identity. The console refreshes authoritative Schedule evidence after every
result, retains exact compatibility blockers and stable replay/no-op outcomes,
and explains before confirmation that disable or archive affects only future
Occurrences while accepted Jobs and Execution holds require separate Job
Cancellation and are never rolled back. Restore always returns disabled;
completed one-time Schedules remain directly inspectable without lifecycle
controls. The browser does not infer wrapper meaning or calculate a next-fire
instant.

## User Stories

1. As a local operator, I want one independent Queue installation for my operating-system user on one host, so that unrelated users and hosts do not share runtime state.
2. As a macOS or Linux operator, I want the same portable Queue core with user-level launchd or systemd startup integration, so that platform startup details do not enter Job Definitions.
3. As an operator, I want to run the daemon attached in the foreground, so that development and manual diagnosis do not require a background service.
4. As an operator, I want background startup delegated to the installed platform adapter, so that OMQueue never self-daemonizes or creates duplicate daemons.
5. As an operator, I want startup installation to converge and verify the Queue protocol before succeeding, so that a written manifest is not mistaken for a working Queue.
6. As an operator, I want startup-adapter removal to refuse while Attempts are active and preserve durable Queue data, so that uninstalling startup integration does not terminate work or erase history.
7. As an operator, I want one strict versioned JSON Host configuration loaded only at daemon startup, so that runtime behavior is deterministic and not partially live-reloaded.
8. As an operator, I want configuration writes to be atomic and restarts explicit, so that I can see disk-versus-loaded drift before applying it.
9. As an operator, I want portable Path roots with declared and resolved diagnostics, so that Definitions can move between hosts without pretending paths are a sandbox.
10. As an operator, I want a registered Job Definition to remain inert until Triggered, so that configuration changes never execute work by themselves.
11. As an operator, I want every accepted Job Definition edit to create an immutable numbered revision, so that existing Jobs retain the executable contract they accepted.
12. As an operator, I want an identical apply document to converge without creating another revision, so that repeated administration is safe.
13. As an operator, I want a stale, different apply document to fail with a revision conflict, so that concurrent edits never overwrite each other silently.
14. As an operator, I want new or disabled Definitions to retain structurally valid host-unready revisions, so that portable configuration can be staged before host dependencies exist.
15. As an operator, I want updates to enabled Definitions to require atomic readiness and compatibility checks, so that an edit cannot replace working configuration with a broken revision.
16. As an operator, I want readiness failures to report every missing executable and Path root through bounded Diagnostic pages, so that I can fix all known blockers without a fail-one-at-a-time loop.
17. As an operator, I want disabling a Definition to prevent future Jobs without changing existing Jobs, so that admission control has no hidden Cancellation side effects.
18. As a Scheduler operator, I want Occurrences due while their Definition is disabled recorded as missed with reason `definition_disabled`, so that a scheduling gap remains visible.
19. As an operator, I want archiving to preserve Definition identity, revisions, and history, so that normal discovery can stay clean without destructive deletion.
20. As an operator, I want restoring an archived Definition to return it disabled, so that restoration cannot execute work before readiness and explicit enablement.
21. As a caller, I want Trigger input strictly validated by the Definition's self-contained JSON Schema Draft 2020-12 document, so that invalid work is rejected before Job creation.
22. As a caller, I want schema validation to avoid coercion, default insertion, field removal, filesystem references, and network references, so that the accepted input is exactly the value I sent.
23. As a caller, I want Trigger input retained unchanged in the immutable Job snapshot, so that inspection and recovery use the original request.
24. As a wrapper author, I want the complete canonical JSON Trigger input written once to standard input and then closed, so that input transformation remains in my program rather than a Queue mapping language.
25. As a caller, I want Job submission to return the durable Job identity and initial state without waiting for execution, so that submission remains asynchronous.
26. As a caller, I want every external Trigger to carry a Queue-installation-wide Idempotency key, so that an ambiguous response cannot create duplicate Jobs.
27. As a caller, I want reuse of an Idempotency key with the same Definition and input to return the original Job, even after Definition edits, so that retries remain stable.
28. As a caller, I want reuse of an Idempotency key with a different request to fail with `IDEMPOTENCY_CONFLICT`, so that accidental key reuse never executes different work.
29. As an operator, I want the public Job states to be `queued`, `running`, `retry_wait`, `succeeded`, `failed`, `cancel_requested`, `cancelled`, or `unknown`, so that lifecycle observations are stable and provider-neutral.
30. As an operator, I want each Job to retain all Attempt identities and immutable outcomes, so that Retry never rewrites execution history.
31. As an operator, I want a failed Job with no automatic progress remaining to remain inspectable as a Dead Letter, so that recovery is an explicit decision rather than deletion.
32. As an operator, I want deterministic FIFO dispatch among eligible Jobs, so that submission order remains understandable without priorities or preemption.
33. As an operator, I want host capacity to default to two active Attempts or Execution holds, so that local work is bounded without serializing the entire Queue.
34. As an operator, I want changing host capacity not to terminate active work, so that configuration changes affect admission rather than preempting Jobs.
35. As a Definition author, I want one optional fixed literal Concurrency key, so that Jobs sharing an external resource cannot have overlapping Attempts.
36. As an operator, I want a Job blocked by a Concurrency key not to block unrelated eligible Jobs, so that one serialized resource does not cause global head-of-line blocking.
37. As an operator, I want one independent supervisor per Attempt, so that daemon restart does not lose process ownership, Output, terminal status, or Cancellation control.
38. As an operator, I want only the Queue daemon to write SQLite, so that supervisors cannot become competing durable-state authorities.
39. As an operator, I want each Attempt to own one exclusive OS process group, so that signaling and cleanup target its descendants rather than process names or reusable PIDs.
40. As an operator, I want an Attempt to remain active until its entire process group terminates, even if the initial executable exits first, so that background descendants remain managed.
41. As a wrapper author, I want deliberately escaped processes and remote resources to remain my responsibility, so that the Queue does not claim control it cannot prove.
42. As an operator, I want a supervisor to publish one atomic fenced terminal packet only after the owned process group terminates, so that finalization can be replayed safely after daemon downtime.
43. As an operator, I want terminal packets converted idempotently into one SQLite transition and one Queue event, so that recovery cannot duplicate terminal history.
44. As an operator, I want Attempt leases heartbeated every five seconds, stale after twenty seconds, and reconciled for thirty seconds by default, so that a temporary daemon/supervisor disconnect does not authorize duplicate execution.
45. As an operator, I want an Attempt with insufficient terminal evidence to become `unknown` rather than guessed success or failure, so that durable history remains honest.
46. As an operator, I want a terminal `unknown` with possibly live execution to retain an Execution hold, so that capacity, Concurrency keys, Schedule overlap, and artifacts remain fenced against automatic duplication.
47. As an operator, I want an Execution hold released only by confirmed late evidence or explicit duplicate-effect acknowledgement, so that time alone never authorizes another execution.
48. As an operator, I want late evidence attached to an `unknown` without relabeling its outcome, so that the original uncertainty remains auditable.
49. As an operator, I want startup recovery to finalize packets and reconnect or reconcile prior Attempts before Schedule catch-up or Dispatch, so that restart ordering cannot change overlap behavior.
50. As a client during startup recovery, I want read-only status to report `recovering` and effectful requests to fail with `QUEUE_RECOVERING` plus retry timing, so that partial readiness is explicit.
51. As a wrapper author, I want a deterministic mechanical Command environment with identity variables, a conventional fixed PATH, protected `OMQUEUE_*` values, and an isolated Attempt temporary directory, so that execution does not depend on the submitting client's environment.
52. As a wrapper author, I want no Queue-managed custom environment, Secret injection, `.env` loading, or Output redaction, so that credentials and application security remain entirely under my program's control.
53. As a wrapper author, I want the Queue to execute my fixed structured command without a shell evaluator, PTY, interactive session, or socket proxy, so that the execution boundary remains small and deterministic.
54. As a wrapper author, I want my command to remain free to create its own subprocesses, PTYs, sockets, network access, and filesystem effects, so that complex internal orchestration remains opaque to the Queue.
55. As an operator, I want stdout and stderr streamed as raw bytes outside memory, so that long-running work does not depend on buffering process Output in RAM.
56. As an operator, I want Job summaries to include the first 2 KiB and last 6 KiB of each Output stream with total and omitted byte counts, so that common diagnostics are visible without downloading whole artifacts.
57. As a protocol client, I want Output chunks capped at 64 KiB and represented as UTF-8 when valid or Base64 otherwise, so that arbitrary process bytes survive JSON transport.
58. As a CLI user, I want exact binary Output written to stdout only under explicit `output read --raw`, so that normal terminal output cannot accidentally emit binary data.
59. As an operator, I want a valid optional Result artifact attached without interpreting its contents, so that wrappers can publish an opaque service result independently of diagnostic Output.
60. As an operator, I want absence of a Result artifact to remain valid, so that Command success does not depend on a Queue-specific business-result format.
61. As an operator, I want Trigger input, combined Output, and Result limits to default to 1 MiB, 64 MiB, and 16 MiB respectively, so that one Job cannot exhaust Queue resources silently.
62. As an operator, I want a Definition to lower but never raise host resource ceilings, so that local policy remains authoritative.
63. As an operator, I want an Output limit breach to preserve every captured byte and valid Result reference, then terminate the process group gracefully and forcibly if necessary, so that evidence survives without allowing unbounded storage.
64. As an operator, I want post-limit bytes drained without persistence and the outcome fixed as `OUTPUT_LIMIT_EXCEEDED`, so that process pipes cannot deadlock or report silently truncated success.
65. As an operator, I want Output and Result bytes retained for seven days after terminal completion or later Execution-hold release by default, so that recent evidence remains inspectable.
66. As an operator, I want artifact garbage collection hourly and at startup while excluding active Attempts and Execution holds, so that cleanup is automatic without deleting live evidence.
67. As an operator, I want structured Job, Attempt, revision, outcome, Trigger input, and Idempotency-key history to remain without automatic expiry in the first delivery, so that pruning policy can follow measured use.
68. As a Definition author, I want automatic Retry disabled by default with `maxAttempts: 1`, so that repeated external effects require an explicit policy.
69. As a Definition author, I want enabled Retry to use exponential backoff beginning at five seconds and capped at five minutes without jitter by default, so that repeated process failures do not spin.
70. As an operator, I want Retry eligibility persisted as a UTC instant plus monotonic duration, so that daemon restart preserves the remaining wait and elapsed retries become immediately eligible.
71. As an operator, I want ordinary process failures and Execution timeouts retryable when policy permits, while Cancellation, `unknown`, validation failures, and resource-limit failures never retry automatically, so that the Queue uses mechanical classifications only.
72. As an operator, I want a Manual Retry to create exactly one Attempt from the immutable snapshot beyond the automatic budget, so that explicit recovery cannot reset hidden automatic work.
73. As an operator, I want every Manual Retry to carry a separate Recovery idempotency key, so that a lost response cannot create duplicate recovery Attempts.
74. As an operator, I want Retry of an `unknown` to require duplicate-effect acknowledgement and atomically release its Execution hold, so that uncertainty cannot be bypassed accidentally.
75. As an operator, I want Retry of a Schedule-originated Job rejected while another Job from that Schedule is nonterminal or holds unresolved execution, so that recovery preserves Schedule overlap.
76. As an operator, I want succeeded and cancelled Jobs to direct me to a new Trigger rather than Manual Retry, so that a new intended execution receives a new Job identity.
77. As a Definition author, I want Execution timeout optional with no inferred default, so that valid long-running work is not killed by a guessed duration.
78. As an operator, I want Cancellation of `queued` or `retry_wait` Jobs to transition directly and idempotently to `cancelled`, so that waiting Jobs cannot remain stuck in `cancel_requested`.
79. As an operator, I want Cancellation of active work to persist intent, signal gracefully, wait ten seconds by default, and force termination when necessary, so that cleanup is attempted without losing control.
80. As an operator, I want natural completion observed before any Cancellation signal to preserve the actual outcome and record Cancellation as late, so that intent does not overwrite evidence.
81. As an operator, I want a delivered Cancellation signal to produce `cancelled` only after confirmed process-tree termination, so that Cancellation is not claimed while work may remain active.
82. As an operator, I want impossible Cancellation confirmation to produce `unknown`, so that external effects and escaped resources are never presented as rolled back.
83. As a Scheduler user, I want one-time Schedules defined by explicit ISO 8601 instants and recurring Schedules defined by five-field cron in an explicit IANA time zone, so that due times are portable and unambiguous.
84. As a Scheduler user, I want cron to support numeric wildcards, lists, ranges, and steps with Sunday normalized from `0` or `7`, so that standard minute-resolution recurrence is available.
85. As a Scheduler user, I want traditional OR semantics between restricted day-of-month and day-of-week, so that expressions match familiar crontab behavior.
86. As a Scheduler user, I want Schedule edits to create immutable numbered revisions used only by future Occurrences, so that recorded Occurrences retain the rule that planned them.
87. As a Scheduler user, I want each firing to resolve the current enabled Definition revision and snapshot it into the resulting Job, so that Schedule identity remains stable while future work can adopt Definition edits.
88. As a Scheduler user, I want at most one nonterminal Job or Execution hold from the same Schedule, so that recurring work cannot overlap silently.
89. As a Scheduler user, I want overlap-skipped Occurrences retained as evidence rather than queued for later, so that skipped calendar work is visible without creating a backlog.
90. As a Scheduler user, I want a nonexistent DST local minute to create no Occurrence and a repeated local minute to create at most one, so that clock changes cannot duplicate calendar work.
91. As a Scheduler user, I want late work skipped by default with a recorded missed Occurrence, so that daemon downtime never causes an implicit catch-up burst.
92. As a Scheduler user, I want optional `fire_once` to coalesce all missed instants into one late Job for the newest Occurrence, so that selected work can catch up once without replaying every minute.
93. As a Scheduler user, I want one-time Schedules to become `completed` after their due instant is recorded as fired or missed, so that one-time history is visible and final.
94. As a Scheduler user, I want recurring Schedules to preserve their calendar cadence after Job failure, lateness, or terminal completion, so that execution duration and outcomes do not shift recurrence.
95. As a Scheduler user, I want disabling or archiving to affect only future Occurrences, so that existing Jobs remain governed by explicit Cancellation.
96. As a Scheduler user, I want restoring an archived Schedule to return it disabled, so that restoration cannot fire work automatically.
97. As a client, I want all Queue management and observation to use one local versioned protocol rather than SQLite, artifacts, logs, or process discovery, so that durable invariants stay behind one interface.
98. As a local client, I want owner-only Unix-socket permissions to provide local admission without another same-user token, so that local authentication does not add a fictitious boundary.
99. As an SSH gateway author, I want to invoke a narrow local client operation without exposing OMQueue over TCP, so that gateway authentication and authorization remain external.
100. As a protocol client, I want every request to carry an integer protocol major and unsupported majors rejected before effects, so that compatibility failures are explicit.
101. As a protocol client, I want additive compatibility within one protocol major without fields changing meaning, so that old clients remain valid.
102. As a protocol client, I want UTF-8 NDJSON frames bounded to 2 MiB, with one ordinary request and response per connection, so that the local protocol stays inspectable and bounded.
103. As an event consumer, I want a dedicated acknowledged `watch` stream with heartbeat frames, so that live observation does not require multiplexing ordinary requests.
104. As a client, I want list pagination to default to 50 and cap at 200 records with deterministic opaque cursors, so that concurrent inserts do not shift offset pages.
105. As a client, I want partial list and diagnostic responses to expose `hasMore`, `nextCursor`, and an exact next action, so that neither humans nor models miss hidden truncation.
106. As a client, I want Diagnostic pages summarized by stable code and severity, defaulting to 50 findings or 64 KiB and capped at 200 or 1 MiB, so that large failures remain navigable within protocol limits.
107. As a client, I want a changed diagnostic source to make its cursor stale, so that pages never mix different evaluations.
108. As an operator, I want concise human-readable CLI output by default and stable structured output under explicit `--json`, so that humans and models receive the same evidence without TTY-dependent behavior.
109. As an automation author, I want the CLI never to open a pager automatically, so that scripts and agents cannot become trapped in an interactive program.
110. As an operator, I want a fast `status` summary of versions, Scheduler heartbeat, storage, migration, Queue depth, Execution holds, and capacity, so that routine checks remain cheap.
111. As an operator, I want a comprehensive read-only `check` that evaluates configuration, startup integration, socket permissions, storage, Path roots, and Definition readiness, so that host problems appear together without automatic repair.
112. As a human or model operator, I want stable Queue error codes, exact timestamps, identities, evidence, references, and next actions, so that diagnosis does not require log correlation.
113. As an event consumer, I want append-only sequenced Queue events available for catch-up and live subscription, so that external clients can resume observation.
114. As an event consumer, I want Queue events retained for thirty days or 250,000 events, whichever limit is reached first, so that event storage remains bounded independently of Job history.
115. As an event consumer, I want an expired cursor rejected with available bounds, lost interval, and resynchronization action, so that lost events are never hidden by an automatic reset.
116. As an operator upgrading OMQueue, I want supported older SQLite schemas migrated automatically under the installation lock before the protocol opens, so that user services recover without manual migration steps.
117. As an operator upgrading OMQueue, I want one consistent private pre-migration backup retained and migrations committed transactionally, so that interrupted or logically incorrect upgrades remain recoverable.
118. As an operator using an older binary, I want a newer database schema rejected without automatic downgrade, so that incompatible code cannot rewrite newer durable state.
119. As a caller, I want an optional bounded Label on a Schedule revision or manually Triggered Job, so that operator intent is visible without becoming Queue identity or execution input.
120. As a caller, I want Labels validated as nonblank well-formed Unicode without null bytes and capped at 256 UTF-8 bytes, so that presentation metadata remains safe and bounded.
121. As a structured client, I want an absent Label omitted rather than stored or serialized as `unnamed`, so that absence remains distinguishable from user text.
122. As a Scheduler user, I want a Label change or removal to create an ordinary immutable Schedule revision, so that Label history follows existing convergence and conflict rules.
123. As an operator, I want each Job to retain its accepted Label permanently, including the Label copied from the exact Schedule revision that produced it, so that later revisions never rename recorded work.
124. As a caller, I want Trigger Idempotency equality to include Label absence or exact value, so that replay cannot silently return a differently labeled Job.
125. As an operator, I want Labels ignored by scheduling, Dispatch, Concurrency, Retry, Cancellation, readiness, recovery, authorization, and execution, so that presentation metadata cannot alter Queue mechanics.
126. As an operator, I want bounded Job discovery to expose each Job's Label and compact latest-Attempt and Output/Result references, so that routine recent-Job observation does not require per-row inspection.
127. As an operator, I want bounded Schedule discovery to expose each current Label, status, Definition reference, timing rule, time zone, and Late policy, so that routine Schedule observation does not require per-row inspection or Trigger-input interpretation.
128. As an operator, I want normally discoverable Schedules filtered by one or more exact current statuses, so that a bounded page can answer enabled and disabled operational questions without scanning all Schedules.
129. As an operator, I want exact case-sensitive Label filters on Job and Schedule discovery, so that I can find labeled work without fuzzy or normalized matching.
130. As an operator, I want duplicate Labels to return every matching stable Queue identity, so that effects continue to target identities rather than presentation text.
131. As an operator, I want one explicit CLI process to follow a Job's live stdout and stderr through bounded Queue reads, so that observation does not repeatedly launch another client process.
132. As an operator following Output, I want the latest Attempt visible at invocation and later Attempts created while the Job remains nonterminal followed in Attempt order without replaying older history, so that Retry remains observable without an unbounded historical read.
133. As an operator, I want Output follow to drain proven terminal bytes before exiting and report unresolved `unknown` Output as incomplete, so that reaching a current byte endpoint is never mistaken for terminal evidence.
134. As a model or CLI user, I want safe tagged human chunks, stable NDJSON chunks, and explicit raw stdout/stderr modes with backpressure, so that arbitrary bytes remain lossless and automation remains deterministic.
135. As an existing client author, I want unlabeled documents, requests, responses, and workflows to remain compatible while these fields and filters are added, so that adoption is incremental.
136. As a local operator, I want `omqueue web` to print one authorized loopback URL and remain attached, so that browser authority is explicit and disappears with the process.
137. As a local operator, I want the first valid navigation to create exactly one process-lifetime browser session shared only by tabs with its cookie, so that another independent browser session is rejected.
138. As a local operator, I want the bundled status page to distinguish a reachable Queue from Queue unavailability through the production Queue protocol, so that it never reconstructs status from private Queue state.
139. As an operator, I want the console to lead with plain status, exact freshness, and the next useful action while keeping complete Queue evidence inspectable and copyable, so that routine observation does not require protocol vocabulary.
140. As a keyboard or narrow-window user, I want semantic controls, visible focus, non-color-only states, reduced-motion support, and no page-level horizontal scrolling, so that the delivered Dashboard remains usable without a pointer or desktop-width viewport.
141. As an operator, I want Queue health, recovery, work depth, Dead Letters, and execution capacity shown as independently timestamped dimensions, so that one failed read does not fabricate the state of another dimension.
142. As an operator, I want the Dashboard to acknowledge Queue events only after its bounded live projection accepts the refreshed evidence, so that browser backpressure cannot silently advance observation.
143. As an operator, I want disconnect, expired cursor, and changed Queue-daemon source evidence shown explicitly, so that the Dashboard never silently resets lost progress or calls stale evidence current.
144. As an operator, I want a complete bounded catch-up and production `status` resynchronization before the Dashboard returns to current, so that reconnect recovery has an inspectable completion point.
145. As an operator, I want recent Dashboard Jobs and bounded Jobs discovery to lead with Label, public state, relative age, concise outcome, and lifecycle-valid next-action descriptions, so that routine scanning does not require protocol vocabulary.
146. As an operator, I want the Jobs browser to preserve exact state, Label, and Concurrency-key filters, deterministic newest-first ordering, bounded pages, and opaque continuation, so that it does not create a competing discovery contract.
147. As an operator, I want selection by stable Job identity to load complete supported `job inspect` evidence on demand, including the captured Definition payload and complete canonical Trigger input plus Definition identity, revision, and snapshot hash, complete Attempt history, outcomes, bounded Output previews, and Result references, so that no per-row inspection or private-state reconstruction is needed.
148. As an operator, I want every Job identity, Definition revision, Attempt and artifact identity, exact timestamp, diagnostic, and pagination action to remain escaped, inspectable, and copyable under progressive disclosure, so that task-first presentation does not remove canonical evidence.
149. As an operator, I want one selected Job's latest visible and later eligible Attempt Output followed in separate stdout and stderr panes through bounded reads and browser backpressure, so that live observation preserves Queue byte and Attempt semantics.
150. As an operator, I want browser Output completion to require drained proven terminal totals while unresolved unknown and daemon loss remain explicit, so that an endpoint is never mistaken for complete evidence and a later Manual Retry starts a new observation.
151. As an operator, I want Cancellation offered only for a selected `queued`, `retry_wait`, or `running` Job's complete stable identity, so that presentation metadata or row position never selects an effect.
152. As an operator, I want browser confirmation to distinguish immediate waiting Cancellation from active graceful and possibly forced termination and warn that completed or external effects are not rolled back, so that the action's limit is clear before submission.
153. As an operator, I want a browser Cancellation transport retry to retain one interaction identity and target Job while exact accepted, rejected, late, terminal, timeout, or uncertain Queue evidence refreshes in place, so that ambiguity cannot silently create another intent or discard the selected Job.
154. As an operator, I want eligible failed and unknown Jobs to present Manual Retry separately from releasing an active Execution hold, so that repeating execution and releasing uncertainty are deliberate distinct choices.
155. As an operator, I want one browser Recovery identity preserved across transport replay and a new identity for a deliberate new retry, so that an ambiguous response cannot create another Attempt.
156. As an operator, I want uncertain browser recovery to require the Queue's exact duplicate-effect acknowledgement while hold release starts no Attempt and preserves the unknown outcome, so that convenience cannot weaken recovery safety.
157. As an operator, I want browser recovery rejection and success to refresh exact Attempt, hold, blocker, diagnostic, identity, and next-action evidence, so that the selected Job remains actionable without private-state reconstruction.
158. As an advanced operator, I want bounded Job Definition discovery and direct archived inspection, so that I can find reusable execution contracts without private-state discovery.
159. As an advanced operator, I want current and historical revisions to show their complete fixed command, Trigger schema, limits, Retry policy, timeout, Concurrency key, exact identity, and current host readiness, so that immutable execution authority stays assessable.
160. As an advanced operator, I want bounded readiness and revision continuation plus portable export, so that exact repair paths, changed-source cursor failure, and reusable documents remain available without private-state discovery or a second source of truth.
161. As an advanced operator, I want a sectioned form for every supported Definition apply field, so that I can create or revise a fixed executable contract without composing raw Queue requests, shell text, custom environment, external schema references, or hidden defaults.
162. As an advanced operator, I want browser creation to return one disabled stable identity and revision while identical apply replay converges, so that an ambiguous browser response cannot create duplicate durable configuration.
163. As an advanced operator, I want a current-base different edit to append one immutable revision and a stale different edit to preserve my input while failing without mutation or automatic rebase, so that concurrent administration remains explicit.
164. As an advanced operator, I want enabled readiness and enabled-Schedule compatibility blockers shown at exact form paths through bounded continuation before mutation, so that every deterministic repair remains available without weakening Queue protection.
165. As an advanced operator, I want only lifecycle-valid Definition actions selected by complete stable identity, so that Labels, rows, and historical revision positions never select administrative effects.
166. As an advanced operator, I want enabling to freshly check every bounded current-revision readiness blocker and archiving to reject every enabled Schedule reference before effects, so that the browser preserves Queue-owned transition safety.
167. As an advanced operator, I want Definition disable and archive explained as future-Trigger admission changes rather than Job Cancellation, and restore to return disabled without hidden readiness or enablement, so that accepted Jobs and future work are never conflated.
168. As an advanced operator, I want transport replay and concurrent status changes to return stable lifecycle results plus authoritative refreshed Definition evidence, so that ambiguous responses never fabricate another action or stale success.
169. As an operator, I want Trigger Definition to remain the explicit Advanced lane within Run, so that reusable execution contracts do not displace the future primary Quick Run journey.
170. As an operator, I want to select one enabled stable Definition identity and submit exact JSON Trigger input plus an optional immutable Job Label, so that presentation never selects or rewrites execution.
171. As an operator, I want every Trigger validation path, code, evidence, cursor, and next action preserved while my editor input remains unchanged, so that bounded correction does not hide Queue evidence.
172. As an operator, I want one browser interaction identity retained across exact Trigger replay and validation continuation, so that ambiguous transport cannot create another Job.
173. As an operator, I want changed input, Label, or Definition under that interaction to fail as an Idempotency conflict and deliberate new work to require an explicit new Trigger, so that changed replay never silently mints execution identity.
174. As a Scheduler user, I want bounded browser Schedule discovery with exact status and Label filters, canonical timing summaries, and opaque continuation, so that routine observation requires no per-row inspection.
175. As a Scheduler user, I want one selected stable Schedule to load immutable revision, Trigger input, available Occurrence completion evidence, and the fixed Definition command on demand, so that rich inspection remains bounded and authoritative.
176. As a Scheduler user, I want archived Schedules available only through direct stable-identity inspection and no browser next-fire prediction or unrelated lifecycle control, so that discovery and lifecycle boundaries remain honest.
177. As a Scheduler user, I want a guided create and revise form for exact one-time, strict relative, or numeric cron timing, explicit IANA zone, Late policy, enabled Definition identity, exact JSON Trigger input, and optional Label, so that the browser composes only canonical Schedule apply documents.
178. As a Scheduler user, I want relative delay rounded visibly upward once to an exact whole-minute instant before Queue submission, so that transport replay remains stable and the Scheduler never receives relative time or runs early.
179. As a Scheduler user, I want apply and enablement sequenced as separate Queue actions, so that failed enablement reports the durable disabled identity, revision, exact diagnostic, and repair action without fabricated rollback.
180. As a Scheduler user, I want stale different editor content preserved and rejected without automatic rebase while identical content converges, so that browser convenience preserves immutable revision safety.
181. As a Scheduler user, I want only current-status-valid Schedule lifecycle actions selected by complete stable identity, so that Labels and stale rows never select effects.
182. As a Scheduler user, I want browser enablement to preserve every current Definition-status and Trigger-input blocker before effects, so that repair evidence remains equivalent to the Queue contract.
183. As a Scheduler user, I want disable and archive presented as future-Occurrence administration separate from Job Cancellation, so that accepted Jobs, Execution holds, and external effects are never presented as Cancelled or rolled back.
184. As a Scheduler user, I want archive, restore, repeated actions, and stale browser replay to preserve stable identity, history, disabled restoration, no-op outcomes, and authoritative current evidence, so that concurrent administration stays explicit.
185. As an operator, I want Quick Run to ask only for a structured executable, literal arguments, absolute working directory, optional durable UTF-8 standard input, optional Label, and optional fixed Concurrency key, so that managed Definition mechanics and shell syntax do not obstruct running one command.
186. As an operator, I want Quick Run to preserve one interaction identity across retries and return the durable Job identity and initial state without waiting, so that transport ambiguity cannot duplicate one intentional submission.
187. As an operator, I want managed Quick Run Definitions to remain ordinary inspectable Queue records and duplicate marker/key candidates to fail closed with exact repair actions, so that convenience never creates a hidden durable authority.
188. As an operator, I want daemon-independent Startup status to distinguish absent, stopped, running, drifted, foreground-owned, unavailable, mismatched, and failed observations without changing integration state.
189. As an operator, I want System to present Queue availability, Host-configuration drift, storage, migration, Startup integration, platform state, and ownership as independent plain-language dimensions with complete copyable evidence rather than one red or green status.
190. As an operator, I want a responding Queue correlated with the exact observed service PID and every disagreement kept explicit, so that foreground or duplicate ownership is never called healthy.
191. As an operator, I want Start offered only for absent, stopped, or drifted integration and verified only when the service PID owns a ready Queue, so that manifest or platform effects are never mistaken for readiness.
192. As an operator, I want Restart offered only for a matching installed adapter-owned daemon and to preserve independent Attempt supervisors, so that foreground ownership and accepted execution are not disrupted.
193. As an operator, I want one confirmed browser Startup interaction fenced to its complete observation and retained across ambiguous replay, so that transport loss cannot invoke a second action under changed ownership.
194. As an operator, I want Remove integration isolated from Stop, Restart, Job Cancellation, and durable Queue deletion, with bounded active-Attempt blockers and explicit durable-state preservation before effects, so that platform integration can be removed without hidden Cancellation or data loss.
195. As an operator, I want Stop to keep installed integration and every durable Queue record while bounded active Attempts and Execution holds fail closed, so that background operation remains stopped until I explicitly Start the same installation.
196. As an operator, I want startup to treat a trusted changed host-boot identity as proof that a prior local Attempt process tree ended, preserving an unknown outcome with durable `host_reboot` termination evidence and without an Execution hold or redelivery while all weaker evidence remains conservatively fenced.

## Native everyday CLI (#178)

The native interface is:

```text
omqueue run [--cwd DIR] [--label TEXT] [--concurrency-key KEY]
  [--stdin] [--json]
  [--in DURATION | --at ISO_MINUTE | --cron EXPR --tz IANA_ZONE]
  [--late-policy skip|fire_once] -- EXECUTABLE [ARGS...]
omqueue jobs [--all | --state STATES] [existing list filters/options]
omqueue schedules [--all | --status STATUSES] [existing list filters/options]
omqueue logs JOB_ID [--json | --raw]
```

`run` owns a narrow token grammar before legacy global flag removal. Its required
`--` makes every later token literal argv, including help/JSON flags, another
delimiter, empty strings and shell metacharacters. Pre-delimiter values are
consumed before interpreting flags. Unknown, duplicate and contradictory options
fail before effects. Offline help before the delimiter stays human text and
never reads stdin. No generic parser rewrite or second Runner is introduced.

Cwd defaults to the invocation directory, with relative `--cwd` resolved against
it and checked as an accessible existing directory. Executables containing `/`
resolve against selected cwd; bare executables resolve once from caller PATH to
an absolute executable file while preserving symlink spelling. Missing or
non-executable targets fail before provisioning. Lookup does not copy PATH,
credentials or other client environment into execution. No shell synthesis,
tilde/variable expansion, aliases, functions, custom environment or
application-specific forwarding is added.

Without `--stdin`, do not read caller input; the target receives EOF. With it,
require redirected/piped well-formed UTF-8 through EOF, preserve empty versus
absent input, and reject terminals, invalid encoding and more than 1 MiB of raw
input. A target that exits or closes stdin before reading all input keeps its
own exit outcome. Validate the complete canonical Quick Run payload, including
escaped stdin and command fields, against the existing 1 MiB ceiling before
provisioning.
Input is durable and unsuitable for Secrets. Use the existing managed Quick Run
Definition discovery, duplicate refusal, reconciliation, readiness and launcher;
keep canonical Command environment, 64 MiB Output, 16 MiB Result, one Attempt and
no timeout. Lower Host ceilings keep their existing rejection behavior.

No timing means immediate asynchronous acceptance, not completion. `--in` is a
strict positive integer plus m/h/d; one day is exactly 24 hours. Convert once only
after input/preflight, upward to a whole UTC minute, and retain/report that exact
instant. The option authorizes noninteractive upward rounding. `--at` requires a
whole-minute ISO instant with Z or numeric offset and rejects already-past input
at preflight without predicting later delay/drift. One-time work uses UTC and
rejects `--tz`; numeric five-field cron requires an explicit IANA zone. Scheduled
Late policy defaults to `skip`, with `fire_once` explicit. Reject Late policy on
immediate work. No finite repetition, natural-language parsing, next-fire agenda
or disabled-creation option is added.

Generate one internal UUID per prepared invocation; separate calls intentionally
mean new work. Keep one interaction inside the invocation without a caller request
key, persistent ledger, automatic transport retry or cross-process exactly-once
claim. Scheduled work applies then enables one ordinary Schedule. Deterministic
enable rejection exits nonzero with saved disabled identity/revision and repair
evidence. Unknown enable outcome must not be called disabled; retain the known
saved identity. Ambiguous submission reports acceptance unknown, warns against
blind resubmission and exposes bounded known interaction, phase and identities
without stdin or environment contents. A lost creation response may leave the new
identity unknown. Never roll back or create a replacement. Shared Quick Run error
evidence grows only with those bounded mechanical references; existing diagnostic
codes and Queue operations keep their meanings.

Receipts lead with accepted Job or saved Schedule identity, state or exact timing,
and useful jobs/logs or schedule inspect/edit commands. `run` JSON success is
`{ ok: true, operation: "run", result }` using the Quick Run result plus canonical
`result.timing` for scheduled work. Relative conversion evidence remains in that
result. Deterministic partial success uses the same envelope with `ok: false` on
stderr and exits nonzero; ordinary failures preserve `{ ok: false, error }`.
Success never claims business completion.

`jobs` defaults to one bounded page of 25 active/uncertain Jobs
(`queued,running,retry_wait,cancel_requested,unknown`). `--all` removes only that
preset; explicit `--state` replaces it. Retain exact current filters, limit cap,
canonical ordering and cursor rules. Human rows show full identity, safely quoted
Label/fallback, state, exact creation instant and latest outcome without every
artifact reference. Unknown is not confirmed running. `schedules` defaults to 25
enabled rules; `--all` includes normally discoverable disabled/completed records,
not archived identities or unbounded history. Explicit `--status` replaces the
preset. Show full identity, Label, status, exact instant/cron, zone and Late policy,
without pretending canonical identity ordering predicts next execution. Both
commands make partial pages and exact Bash/Zsh continuation explicit and use one
bounded list request with no per-row inspection. `--all` and explicit state/status
cannot be combined. Their JSON envelopes and old detailed low-level human list
commands remain unchanged.

`logs` uses the existing follow loop for the latest visible and later eligible
Attempt Output. Compact human chunks identify Attempt/stream and safely escaped
UTF-8 or tagged Base64 without repeated artifact IDs. Raw and NDJSON behavior,
independent streams, backpressure, terminal draining, unknown incompleteness and
daemon-loss behavior remain unchanged. Ctrl-C stops observation, not execution;
successful observation is not business success. Leave `output follow` unchanged.
Static completion honors token/value boundaries and stops OMQueue completion after
`run`'s delimiter, retaining the Schedule-edit Label collision regression coverage.

`bq`, Daily Paper, Omnews, existing wrappers, protocol operations, schema, domain
transitions, Scheduler and Runner mechanics remain unchanged. Native run is not a
transparent substitute for bq's environment forwarding, wider PATH, fallback,
finite batches or timing defaults. No Definition migration, opaque-input
interpretation or production service change belongs to this increment. Web
interaction issues in #176 remain separate.

## Everyday Schedule editing (#174)

`omqueue schedule edit <schedule-id>` accepts `--at <ISO-minute>`,
`--cron <five-field-rule>`, `--tz <IANA-zone>`, `--label <text>`, and
`--clear-label`, plus explicit `--json`. At least one change is required.
Duplicate, unknown, contradictory, and malformed options fail before mutation;
`--at`/`--cron` and `--label`/`--clear-label` are mutually exclusive pairs. A timing
mode change removes the other field, while zone-only or Label-only editing keeps
the observed mode. Existing strict instant, cron, zone, and Label validation
remains authoritative.

The CLI composes current Schedule inspection and ordinary Schedule apply,
carrying the stable identity and observed base revision without asking the user
for bookkeeping. Every unmentioned value, especially opaque Trigger input,
Definition reference and Late policy, remains unchanged. Enabled remains enabled
and disabled remains disabled. No provisioning, Cancellation, automatic lifecycle
change, replacement identity, or stale-write retry/rebase is added. Identical
content converges without a revision. The receipt leads with saved timing, zone,
Label and status, includes the complete identity, and explains that already
accepted Jobs are unchanged. Structured success uses `operation: "schedule edit"`
and the ordinary apply `result`; existing commands and JSON meanings remain
unchanged. Stale edits retain `SCHEDULE_UPDATE_REJECTED` and instruct the user to
reload current details before a deliberate new edit. An observed archived
Schedule is refused by this adapter as `SCHEDULE_ARCHIVED`, with explicit restore
as disabled guidance. Races after inspection retain existing Queue authority;
this convenience interface adds no atomic lifecycle fence. Completed one-time
timing cannot be changed.

The Schedules page leads with discovery and a compact Create action, rather than
a redundant workbench introduction. Direct identity lookup is advanced. Selected
work offers **Edit schedule / Save changes**, prefilled with timing, zone and
optional name first. Stable identity and base revision are read-only under
technical details; Definition selection, exact Trigger JSON and Late policy stay
available in an explicit advanced disclosure. Creation opens those execution
fields and retains its explicit post-apply enable choice. Editing preserves
status without an enable step, keeps raw input after errors, and uses existing
Web authorization and ordinary Queue operations.

A successful creation changes the editor to the returned existing identity; a
successful save advances its internal base for the next deliberate edit. A saved
relative delay becomes its exact stored instant in the form, unless the user has
already changed the draft timing; later name-only edits do not restart that delay.
This bookkeeping does not replace the original frozen request: unchanged replay keeps
its interaction, while a changed draft starts another interaction only after a
known outcome. An ambiguous browser response offers **Retry unchanged save**;
that retries the original request even if later draft fields differ, and leaves
those changes available for a deliberate save once the outcome is known. A stale
save preserves unsaved input and asks for reload without automatic rebase. Exact
history, identities, revisions, diagnostics and refreshed evidence remain
inspectable. Edits affect future scheduled work; already accepted Jobs and past
executions retain what actually ran. Pausing a Schedule is not Job Cancellation.

### Structured scheduled Quick Run command input (#179)

For one selected Schedule, the ordinary editor offers command fields only when
its related observed Definition has the supported `omqueue:managed-quick-run:v1`
marker in its two-element launcher argument vector and the input strictly matches
that version's closed shape: nonempty executable, literal string argv, absolute
cwd, and optional string stdin. Null bytes are disallowed in executable, argv and
cwd. Recognition is contextual presentation, not authorization or a claim about
arbitrary wrapper meaning. The shared launcher remains exact technical evidence,
explicitly distinguished from the scheduled target command.

Name and timing remain first. Executable, repeatable literal arguments (including
empty strings and line feeds), cwd and optional durable UTF-8 stdin edit only this
Schedule's Trigger input. A separate stdin presence choice preserves absent versus
explicit empty input. No shell interpretation, environment forwarding, expansion,
binary or interactive input, executable denylist, provisioning, reconciliation,
Definition mutation, implicit enablement, replacement Schedule or Job rerun is
added. The same ordinary Schedule apply preserves identity, current status,
reference, unedited metadata, history, convergence, base-revision checks and frozen
interaction replay. Already accepted Job snapshots remain unchanged.

One exact JSON document is authoritative. In command mode it is a read-only
progressive view synchronized by guided edits. **Edit exact JSON** explicitly
leaves command mode without dropping the draft; **Use command fields** validates
and projects that same document without rewriting it. Changing the Definition
explicitly leaves command mode and retains the JSON for review. A different
Definition requires fresh selected evidence before guided recognition; discovery
rows never trigger per-row inspection. Invalid guided command values preserve the
draft and are rejected before a new save; an ambiguous pending save still replays
its original request, not the changed draft. A background post-save inspection
refreshes selected evidence without moving keyboard focus away from the receipt or
next edit; deliberate selected inspection still receives focus.

Unsupported markers, versions, shapes or unknown fields, mismatched or missing
Definition evidence, and arbitrary application/bq input remain opaque JSON. A
successful selected Schedule read can retain its evidence when the related
Definition read fails, with a null Definition and exact diagnostic, never guessed
command content. Browser-normalized values also remain explicitly in JSON mode:
CR anywhere in command strings, or LF in executable/cwd, cannot silently pass
through text controls. Timing/name-only saves preserve those originals. An
untouched Label similarly retains its original line breaks even if its single-line
control cannot display them; editing the name deliberately replaces that value.

## Implementation Decisions

- Target one TypeScript package on Node.js 24, with modules separated by Queue responsibility rather than speculative backend abstractions.
- Keep all durable transition invariants in one deep SQLite-backed domain module. It atomically owns Jobs, Attempts, Definition and Schedule revisions, Queue events, leases, idempotency, Occurrence uniqueness, Retry, Execution holds, and Dead Letters.
- Do not add a generic storage adapter until a second durable backend creates observable variation.
- Run every Attempt under an independent supervisor process. The supervisor owns exactly one process group, Output capture, control channel, Result path, lease heartbeat, and atomic terminal packet; only the Queue daemon writes SQLite.
- Fence Attempt ownership and terminal packets so stale or duplicate supervisors cannot finalize newer work.
- Avoid enumerating unchanged retained Attempt runtime entries on every Dispatcher tick. Directory identity or timestamp changes invalidate cached evidence names; a monotonic one-second fallback scan must still discover late publications on filesystems with coarse timestamps. Never cache evidence contents or skip their existing validation, fencing, or retry rules. Startup recovery always performs fresh discovery.
- Use monotonic time for durations, leases, backoff, and grace periods; persist UTC instants for audit and restart recovery.
- Separate durable XDG state from ephemeral XDG runtime entries, with a private runtime fallback when the platform runtime directory is unavailable.
- Use `0700` for private directories and `0600` for sensitive files and sockets. Remove a stale-looking socket only after installation ownership is locked and the previous daemon identity is confirmed dead.
- Store bootstrap configuration in the accepted XDG configuration location as strict versioned JSON; validate and replace it atomically, never live-watch it, and require explicit daemon restart for changes.
- Generate and own launchd/systemd user manifests as platform adapters. Keep platform manifests out of public configuration and leave the core platform-neutral.
- Provide `npm run setup:linux` from a trusted source checkout as a repeatable non-root preparation command: install locked dependencies, build, initialize shared default Host configuration only when absent, install a Node-pinned user-local CLI, enable lingering through the narrowly required administrator step, and reuse `startup start` followed by production status/check verification. Preserve configuration bytes and all durable Queue state. Tighten only fixed current-user-owned real private entries, reject symlinks/hard-linked files/foreign ownership before mode repairs, and never recursively chown, delete state, take over a system service, or infer Job execution success from startup health.
- Use startup modes `startup start` for installed background operation and `daemon run` for attached foreground operation; never self-daemonize.
- Perform startup in this order: installation lock and configuration, forward-only Database migration, terminal-packet finalization, supervisor reconnect/reconciliation, Schedule catch-up, then Dispatch. Persist bounded host-boot identity with new supervisor records; when trusted startup evidence proves a record belongs to a prior boot, reconcile its outcome as `unknown` without an Execution hold or redelivery and start artifact retention immediately. Treat missing, invalid, legacy, or same-boot evidence as uncertain under the existing hold contract.
- Use transactional forward-only migrations, create one consistent pre-migration backup, retain only the newest such backup, refuse newer schemas, and never auto-downgrade.
- Model Job Definitions and Schedules as stable identities with immutable revisions and explicit `enabled`, `disabled`, and `archived` administration. Include `completed` for one-time Schedule completion.
- Make apply documents convergent through stable identity and `baseRevision`; return the existing revision for identical content and reject stale different content.
- Reject deterministic breaking administration before effects with complete paginated blockers and exact repair actions.
- Validate Trigger input using self-contained JSON Schema Draft 2020-12 with internal `$ref` only and no mutation.
- Measure Trigger input limits from canonical UTF-8 JSON bytes and retain the complete input in the immutable Job snapshot.
- Require Queue-installation-wide Idempotency keys for external Triggers and a separate Recovery-idempotency namespace for Manual Retry.
- Execute only a structured executable, argument vector, and working directory. Never construct or evaluate shell text or map Trigger fields into arguments.
- Supply only the canonical Command environment: `HOME`, `USER`, `LOGNAME`, `PATH=/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin`, protected `OMQUEUE_*` values, and isolated Attempt temporary-directory variables. Remove the Attempt temporary directory as soon as the Attempt is terminal with confirmed termination; keep it while an unresolved Execution hold says the Command may still run, and remove any leftover at the artifact retention deadline.
- Treat Path roots as deterministic portability aliases, not containment or authorization boundaries. Report declared and resolved paths.
- Keep application configuration, Secrets, model/provider behavior, remote resources, and internal Workflow opaque to OMQueue.
- Stream stdout and stderr as separate raw-byte artifacts outside process memory and enforce the host's combined Output ceiling.
- Preserve captured evidence at an Output limit breach, terminate the process group through graceful/forced signaling, and keep draining discarded post-limit bytes to avoid pipe deadlock.
- Treat Result as an optional opaque atomic artifact separate from diagnostic Output.
- Default resource ceilings to 1 MiB Trigger input, 64 MiB combined Output per Attempt, and 16 MiB Result; Definitions may only lower them.
- Default artifact retention to seven days after terminal completion; start an uncertain `unknown` only at later Execution-hold release, but start a prior-boot `unknown` immediately when trusted host-reboot evidence proves local termination. Run garbage collection hourly and at startup.
- Keep structured history and Idempotency bindings without automatic expiry in the first delivery; report database size and counts for later policy decisions.
- Default automatic Retry to one Attempt. When enabled, use deterministic exponential backoff from five seconds to five minutes without jitter unless configured otherwise.
- Never automatically Retry Cancellation, `unknown`, validation failures, or resource-limit failures; do not inspect exit-code meaning or diagnostic text.
- Let Manual Retry create one idempotent Attempt beyond the automatic budget from the immutable snapshot; use a new Trigger for execution from the current Definition.
- Implement Cancellation as a durable race-safe transition: waiting Jobs cancel immediately, active Jobs require supervisor-confirmed graceful/forced termination, and uncertain termination becomes `unknown`.
- Default host capacity to two active Attempts plus Execution holds. Dispatch eligible work FIFO, skip blocked Concurrency keys, and do not prioritize or preempt.
- Support one fixed literal Concurrency key per Definition in the first delivery.
- Implement one-time and five-field numeric cron Schedules at minute resolution with explicit IANA zones, standard day-field OR semantics, DST uniqueness, explicit Late policy, immutable revisions, and one nonterminal Job or Execution hold per Schedule.
- Record every due Schedule decision as a fired, missed, or overlap-skipped Occurrence with its exact reason and revision.
- Serve the Queue daemon protocol only through its owner-private Unix-domain socket; do not embed TCP, SSH, HTTP, browser assets, or browser-session authority in the daemon.
- Keep `omqueue web` as a separate attached presentation process. Bind only `127.0.0.1` on an operating-system-selected ephemeral port, print one bounded bootstrap URL, bundle its status page and stylesheet in OMQueue, and add no explicit port, remote-binding, auto-open, or persistent-startup option.
- Keep one high-entropy bootstrap capability and one high-entropy session capability only in the web process. Exchange the first valid bootstrap navigation into one host-only, path-scoped, process-session HttpOnly SameSite=Strict cookie, invalidate bootstrap authority, accept tabs sharing that cookie as one session, and reject every independent session.
- Before Queue contact, require the exact loopback Host, reject a present nonmatching Origin and cross-site browser request, allow only safe status-resource methods, expose no permissive CORS, and send a restrictive Content Security Policy plus no-store and browser-isolation headers.
- Resolve the web Dashboard's only operational view with production Queue
  `status`, bounded `event catch-up`, and acknowledged `watch`. Initial and
  cursor-discontinuity synchronization catches up in pages capped at 200;
  ordinary reconnect resumes acknowledged watch progress one event at a time.
  Both paths refresh complete supported status before presenting current state.
  After live invalidation, accept the refreshed browser projection under bounded
  HTTP backpressure before acknowledging the event. Refresh status on watch
  heartbeats without turning them into durable events.
- Preserve the last confirmed cursor across reconnect. Present disconnect,
  `EVENT_CURSOR_EXPIRED`, changed daemon-owner source, available sequence bounds,
  catch-up page count, and exact synchronization timestamps explicitly. An
  expired cursor restarts bounded catch-up without it only after exposing the
  discontinuity, and the completed projection retains that evidence rather than
  silently resetting it.
- Lead with plain current, recovering, degraded, partial, stale, or unavailable
  state, exact freshness, and the first useful next action. Present recovery,
  Queue depth, Dead Letters, and capacity as independently timestamped sections;
  keep complete status identities, diagnostics, event-cursor evidence, and
  actions copyable in a native progressive-disclosure control.
- Establish one self-contained semantic shell and presentation language for loading, empty, current, stale, partial, unavailable, success, warning, and dangerous states. Render only the delivered Dashboard, Run, Jobs, Schedules, and Advanced Job Definitions destinations from the accepted Dashboard, Run, Jobs, Schedules, System, and Advanced Definitions hierarchy; provide no later route, inert control, or fabricated state.
- Resolve Dashboard Schedules and the Schedules destination through bounded production `schedule list` requests. Preserve exact status and Label filters, server-issued opaque continuation, archived exclusion, canonical exact timing, time zone, Late policy, Definition identity, and one-time completion links without per-row inspection. Resolve only one selected stable identity through `schedule inspect` and one related `definition inspect`; race-fence browser selection and expose Trigger input and available completion Occurrence evidence.
- Compose one closed Schedule editor intent into production `schedule apply` and, only after its durable success and an explicit operator choice, production `schedule enable`. Convert a strict positive decimal delay in minutes, hours, or days upward once to an exact UTC whole-minute instant and retain that conversion with the browser interaction. Preserve raw JSON editor text, canonical Schedule validation, resource limits, convergence, stale-base rejection, complete identities, revisions, diagnostics, and repair actions. Cache the apply result for creation replay and rely on identified convergence; never automatically rebase, roll back a successful apply, infer Trigger meaning, predict a next fire, or expose unrelated Schedule lifecycle control.
- Offer Schedule enable, disable, archive, and restore only for a selected stable identity whose authoritative current status admits that action. Bind one browser interaction identity to its first complete Schedule identity and action before Queue contact; share one in-flight request and retain its first successful result so transport replay cannot perform another transition. Compose only production Schedule lifecycle requests and refresh production `schedule inspect` plus related Definition evidence after every result. Preserve exact Definition-status and Trigger-input blockers, stable Queue no-ops, and concurrent status differences. Explain before confirmation that disable and archive affect only future Occurrences, preserve revisions, Occurrences, Jobs, Execution holds, and effects, and require separate Job Cancellation for accepted execution; restore returns disabled and completed one-time Schedules expose no lifecycle action.
- Resolve recent Dashboard Jobs and Jobs discovery through bounded production `job list` requests. Preserve exact state, Label, and Concurrency-key filters, deterministic ordering, live page membership, server-issued opaque continuation, and canonical compact summaries without per-row inspection.
- Resolve only a selected stable Job identity through production `job inspect`. Present the captured Definition payload and immutable canonical Trigger input, Job and Definition identity, revision, and snapshot-hash evidence, complete supported Attempt history, outcomes and diagnostics, bounded stdout and stderr previews, and optional Result references. Add no raw Queue-protocol proxy.
- Offer Cancellation only for a selected `queued`, `retry_wait`, or `running` Job. Submit one same-origin JSON-only closed-shape intent containing the complete Job identity and one browser interaction identity retained across retries. Bind that interaction to its first Job before Queue contact, call production `job cancel`, and return its exact result, diagnostics, and refreshed `job inspect` evidence without reading private state or claiming rollback. Waiting Jobs refresh directly to `cancelled`; accepted active Cancellation refreshes until its canonical terminal race evidence appears or Queue loss ends that refresh explicitly.
- Offer Manual Retry only for a selected terminal `failed` Job without automatic progress or terminal `unknown` Job, and active Execution-hold release only as a separate unknown recovery choice. Bind one browser interaction identity to its complete stable Job and recovery action before Queue contact; use that identity as the production Recovery key for `job retry`, preserve it across transport replay, and require a new identity for deliberate recovery. Ask for duplicate-effect acknowledgement only for unknown Retry and hold release. Return exact Queue results, blockers, diagnostics, next actions, and refreshed `job inspect` evidence; never reset automatic Retry, Trigger the current Definition, start work for hold release, or relabel unknown evidence.
- Compose one selected-Job browser Output observation from production `job inspect` and bounded `output read` requests. Start at byte zero of the highest Attempt visible at invocation, skip older Attempts, and follow later eligible Attempts in Attempt order with independent stdout and stderr cursors and no cross-stream ordering claim.
- Carry each browser Output chunk under HTTP sink backpressure with its Job, Attempt, artifact, stream, byte range, observed endpoint, and lossless UTF-8 or Base64 tag. Render bytes only as bounded text, keep panes independently scrollable, and progressively disclose current cursor, artifact, encoding, and terminal evidence.
- Report completion only after proven terminal Output totals drain, carrying the frozen final Job inspection and each observed Attempt's independent cursor and terminal total so selected lifecycle and progressive evidence refresh together. End unresolved `unknown` as `OUTPUT_FOLLOW_INCOMPLETE`, end Queue daemon loss explicitly without automatic reconnect, and require a new observation for any Manual Retry accepted after terminal observation. A stopped or disconnected browser observation never changes the Job, and request-scoped observations do not install process-wide signal handlers per browser connection.
- Lead Job rows with the exact Label or `(unnamed)`, public state, relative age with the exact instant available, concise latest outcome, and a lifecycle-valid read-only next-action description. Keep complete identities, hashes, revisions, timestamps, diagnostics, and continuation evidence escaped and copyable through native progressive disclosure.
- Keep the shell keyboard accessible with logical headings, visible focus, accessible names, sufficient contrast, reduced-motion support, and a narrow layout without page-level horizontal scrolling. Render arbitrary values only as escaped untrusted text.
- Expose `startup status` as a daemon-independent read-only composition of exact owner-private manifest comparison, bounded structured launchd/systemd inspection, optional production Queue `status`, and exact service-versus-Queue PID correlation. Keep installation, platform, Queue, and ownership states independent; never invoke service control, rewrite a manifest, or copy raw manager output.
- Resolve System observation from production Queue `status` plus daemon-independent Startup observation. Present Queue availability, disk-versus-loaded Host configuration, storage, migration, Startup integration, platform state, and ownership separately with exact freshness, diagnostics, identities, and next actions under progressive disclosure. Keep the page available under partial failure. Offer Start only for an absent, stopped, or drifted integration under unambiguous ownership, and Restart only for a matching installed adapter-owned daemon. Confirm them separately, bind one browser interaction to its action and exact observation fingerprint, retain its first settled outcome for ambiguous replay, and reobserve before effects. Delegate only to the existing Startup adapter, preserve exact diagnostics, and refresh only from verified observations. Neither action edits Host configuration or durable Queue state. Offer reversible Stop only for a matching installed, running, adapter-owned Queue under a responding Queue preflight. Bind it to the complete observation and browser interaction, report every active Attempt or Execution hold through bounded continuation, and pause new admission only after a blocker-free Queue-owned check. Never Cancel work or signal a foreground daemon. Disable and stop or unload the user service, verify persistent stopped state, retain the owner-private manifest and Host configuration, database, Jobs, Schedules, artifacts, and history, and direct an explicit later Start. Resume admission on pre-stop failure; retain exact partial or post-stop recovery without claiming success. Isolate Remove integration in dangerous administration and offer it only for a matching installed adapter-owned Queue under a responding Queue preflight. Bind bounded active-Attempt continuation to the same interaction and observation; never Cancel work implicitly. Retain the first settled unchanged, partially removed, or removed platform outcome so ambiguous transport cannot repeat effects. Confirmation names the exact platform integration and states that Host configuration, Jobs, Schedules, artifacts, and history remain.
- Render explicit Queue, Jobs, and Job Definition unavailability without reading SQLite, artifacts, runtime entries, logs, or process state. Resolve the Advanced Job Definitions library through production `definition list`, `definition inspect`, `definition revisions`, `definition readiness`, `definition schedule references`, `definition export`, and ordinary `definition apply`. Definition discovery adds current executable purpose, readiness, freshness, and next-action evidence to stable identity and status while shortening before the protocol frame bound. Pin every selected current inspection to the revision first observed before composing readiness, reference, and export reads. Preserve bounded opaque continuation, direct archived identity access, exact current or historical revision content, every bounded Schedule-compatibility finding and repair path, changed readiness or reference-source failure, and portable documents without installation identity.
- Present Definition apply as one semantic, keyboard-accessible Advanced workbench rather than raw protocol JSON. Expose every supported command, Trigger schema, resource-limit, Retry, optional timeout, optional Concurrency-key, stable-identity, and base-revision field explicitly; add no shell, custom environment, external schema, or implicit value. Bind one browser interaction identity to the complete validated apply document before Queue contact. Cache a successful creation result for ambiguous replay and rely on canonical apply convergence for identified content; changed content requires a new interaction. Preserve all form input after local, readiness, Schedule-compatibility, stale-base, or daemon rejection. Continue protection pages with the same interaction, document, limit, and Queue cursor, render exact paths beside their fields, and keep complete evidence copyable. Refresh the canonical library and selected immutable revision only after durable success.
- Present Quick Run as the primary Run lane. Accept only one target executable,
  repeatable literal argument vector, absolute working directory, optional UTF-8
  standard input, optional Label, and optional fixed Concurrency key. Identify
  managed ordinary Definitions only by the stable reserved
  `omqueue:managed-quick-run:v1` package marker in their fixed payload plus the
  exact optional Concurrency key; scan only bounded ordinary Definition list and
  inspection pages. Create disabled when absent, recheck after creation, reuse a
  sole match, and fail closed with every identity and an exact archive-or-revise
  repair action on observed duplicates. Do not claim atomic cross-console
  uniqueness or automatically merge, delete, reclaim archived, or reclaim
  marker-removed Definitions.
- Reconcile the packaged Node executable, launcher location, working directory,
  schema, limits, Retry, timeout absence, or other marker-preserving managed
  payload drift through one ordinary current-base revision without stale retry.
  Readiness-check and enable a disabled selected Definition before Triggering.
  Fix managed limits at 1 MiB Trigger input, 64 MiB Attempt Output, and 16 MiB
  Result, `maxAttempts: 1`, and no Execution timeout; lower Host ceilings retain
  existing readiness rejection and create no Job.
- Package the strict Quick Run launcher with OMQueue. Its closed Trigger schema
  accepts exactly executable, literal `argv`, absolute `cwd`, and optional UTF-8
  `stdin`. It directly spawns that target with an explicitly reconstructed
  canonical Command environment and accepts no shell text, environment map,
  Secret, `.env`, PTY, interactive or binary input, application-specific
  forwarding, or executable-name denylist.
- Preserve one browser interaction as the Trigger Idempotency identity across
  exact immediate Quick Run retries. For scheduled Quick Run, retain the same
  interaction across a relative-delay preview, ordinary Schedule apply, optional
  explicit enablement, and transport replay. Target the stable managed Definition
  identity rather than pinning its revision; return linked Schedule and managed
  Definition identities plus immutable/current revision evidence. Deterministic
  enablement rejection returns durable disabled partial success and the exact
  Queue diagnostic without rollback; unavailable or ambiguous transport never
  claims disabled state and retains the interaction for idempotent replay. Warn
  before submission that standard input is
  durable Queue data unsuitable for Secrets, and return immediate Job identity
  and initial state without waiting. Keep managed identity, revision, status,
  readiness, limits, Retry, timeout, and Concurrency key progressively inspectable
  after success or failure. Accept no finite repeated one-time batch.
- Present Trigger Definition as the explicit Advanced lane within Run. Discover
  enabled stable Definition identities through bounded canonical Definition
  pages, accept one exact JSON input document and optional exact Label, and
  compose only the production manual `trigger` operation. Bind one browser
  interaction identity to its first complete Definition, exact JSON document,
  and Label request before Queue contact; retain it across exact retries and
  validation continuation, reject changed replay as `IDEMPOTENCY_CONFLICT`, and
  require an explicit new interaction for deliberate new work. Preserve editor
  text after every rejection, render every bounded validation path beside the
  editor, keep complete cursor, revision, Idempotency, diagnostic, and Job
  evidence inspectable, and return asynchronous durable Job acceptance without
  waiting for execution.
- Offer Definition enable, disable, archive, and restore only for a selected stable identity whose authoritative current status admits that action. Submit one same-origin JSON-only closed-shape intent containing the complete stable Definition identity, one browser interaction identity, and only archive's fixed diagnostic limit plus optional Queue-issued cursor. Bind the interaction before Queue contact to its first action, identity, and archive limit. Compose only production Definition lifecycle requests, sharing one in-flight request and retaining its first successful result so transport replay cannot perform another transition; a deliberate new interaction may receive the Queue's stable no-op. Retain the same interaction, action, identity, limit, and Queue cursor across bounded archive continuation. Explain before every confirmation that status controls future Triggers without Cancelling accepted Jobs; additionally explain fresh readiness for enable, discovery and enabled-Schedule protection for archive, and disabled restoration without hidden readiness or enablement. Return exact lifecycle no-op, retained result, diagnostic, bounded findings, and authoritative refreshed canonical Definition evidence; when a concurrent later transition makes refreshed status differ from the lifecycle result, present both explicitly and lead with the current controls rather than generic failure, Job Cancellation, or stale success.
- Use one UTF-8 NDJSON frame per ordinary request/response, cap frames at 2 MiB, and use a dedicated acknowledged stream for `watch` events and heartbeats.
- Version the protocol with an integer major on every request; preserve field meaning and evolve additively within one major.
- Provide deterministic opaque cursor pagination for lists and byte-bounded Diagnostic pages for validation, blockers, and checks.
- Keep human CLI output concise and structured output stable under explicit `--json`, with no TTY-dependent format selection or automatic pager.
- Separate fast `status` from comprehensive read-only `check`.
- Retain Queue events for thirty days or 250,000 events, whichever bound is reached first, independently of structured Job history.
- Follow accepted architecture decisions: SQLite-backed durable transitions, independent Attempt supervisors, and forward-only automatic SQLite migrations.
- Treat a Label as optional non-unique presentation metadata accepted only on Schedule apply documents and manual Trigger requests. Do not add Definition Labels or infer Labels from Trigger input.
- Validate a present Label as a nonblank well-formed Unicode string without null bytes and no more than 256 UTF-8 bytes. Preserve accepted text exactly without trimming or Unicode normalization; reject explicit `null` rather than treating it as omission.
- Persist Label absence as SQL `NULL` and omit it from structured representations. Human presentation may show `(unnamed)` and must quote or escape supplied Labels so literal user text remains distinguishable from the fallback.
- Include the Label in canonical Schedule revision content and convergence. Omitting a previously present Label creates an ordinary unlabeled revision; stale-base behavior remains unchanged.
- Include Label absence or exact value in manual Trigger Idempotency equality and validation-cursor identity. Existing unlabeled bindings replay as omitted Labels; a different Label under the same key fails with `IDEMPOTENCY_CONFLICT`.
- Copy a Schedule-produced Job's Label from the exact immutable Schedule revision recorded by its Occurrence. Keep Job Labels immutable across Retry, Cancellation, recovery, Definition edits, and later Schedule revisions.
- Keep Labels out of Queue-event details and every scheduling, Dispatch, Concurrency, Retry, Cancellation, readiness, recovery, authorization, and Command execution decision.
- Extend existing `job list` and `schedule list` rows additively rather than duplicating their ordering, pagination, and filter contracts in new operational-summary operations.
- Define the latest Job-list Attempt as the highest persisted Attempt number. Its compact row includes identity, number, state, claim and optional finish timestamps, optional outcome code, separate stdout and stderr artifact identities, and an optional Result artifact identity; it excludes Output bytes, previews, diagnostics, hashes, private paths, and complete Attempt history.
- Enrich Schedule-list rows from the current revision with Label, Definition identity, `at` or `cron` plus time zone, and Late policy. Do not expose Trigger input, infer wrapper commands, or compute a speculative next-fire instant.
- Preserve existing list ordering and live current-state membership. Richer pages may shorten before the protocol frame bound and continue exactly from the last returned row.
- Add an exact comma-separated Schedule-status filter for normally discoverable `enabled`, `disabled`, and `completed` Schedules. Normalize duplicates and token order, combine states with OR, bind the canonical set to the cursor, and keep archived Schedules excluded from normal discovery.
- Add exact case-sensitive byte-preserving Label filters to Job and Schedule lists. Combine a Job Label with state and Concurrency-key filters using AND; combine a Schedule Label with status using AND; bind the exact Label by digest to the opaque cursor; return every duplicate Label under its stable identity.
- Expose `omqueue output follow <job-id> [--json | --raw]` as one long-lived client process composed from supported Job inspection and bounded `output read` requests. Ordinary requests may still use separate Queue-protocol connections; do not add a streaming protocol in this amendment.
- Start Output follow at byte zero of the latest Attempt visible at invocation, skip older Attempts, and follow later Attempts created before the observed Job becomes terminal. Keep one cursor per Attempt and stream, preserve byte order independently for stdout and stderr, apply sink backpressure, and make no cross-stream ordering claim.
- Complete Output follow only after a proven `succeeded`, final `failed`, or `cancelled` Job has drained observed terminal totals; a waiting Job cancelled without an Attempt completes with no bytes. A later Manual Retry starts a new observation journey.
- Treat successful observation independently from Job outcome and exit zero. If a Job becomes `unknown` without terminal Output evidence, drain current snapshots, fail with `OUTPUT_FOLLOW_INCOMPLETE`, and never claim completeness. Do not reconnect automatically after daemon loss.
- Emit safe lossless tagged chunks in ordinary mode and stable NDJSON chunks under `--json`. Explicit `--raw` writes only captured stdout bytes to process stdout and captured stderr bytes to process stderr on successful completion; Queue diagnostics may share process stderr after a raw failure. Follow existing clean termination behavior for signals and disconnected sinks.

## Testing Decisions

- **Test rule:** assert behavior observable through the confirmed seam, not implementation details.
- **Primary seam:** start the real foreground Queue daemon against temporary XDG configuration, state, and runtime directories; communicate through the production Unix-socket Queue protocol and invoke the real OMQueue CLI as a client.
- **Modules:** exercise Host configuration, SQLite durable transitions, Queue protocol, CLI, Job Definition administration, Scheduler, Dispatcher, Attempt supervisor, Command Runner, Output/Result artifacts, Queue events, startup recovery, migrations, retention, and platform startup adapters.
- **Controlled dependencies:** inject a controllable Clock for Schedule, Retry, lease, grace, and retention behavior; use deterministic fixture executables for exit codes, Output bytes, process descendants, signals, background children, Result publication, timeouts, and resource-limit breaches; use a controlled platform-service boundary for launchd/systemd manifests and command outcomes.
- **Storage:** exercise domain behavior against real temporary SQLite databases, including upgrade fixtures for every supported schema version, failed migrations, newer-schema refusal, backup creation, crash recovery, and idempotent terminal-packet collection.
- **Crash/recovery:** terminate and restart the daemon around claim, process start, terminal-packet publication, Retry wait, Schedule downtime, and SQLite finalization while independent supervisors continue.
- **Concurrency:** verify global capacity, FIFO eligibility, Concurrency-key skipping, Schedule overlap, Execution holds, Cancellation-versus-claim races, and manual-recovery idempotency under concurrent requests.
- **Protocol:** verify 2 MiB frame enforcement, protocol-major rejection before effects, NDJSON framing, dedicated watch streams, cursor stability/staleness, Diagnostic-page byte bounds, expired event cursors, human/JSON parity, and raw binary Output reads.
- **Platform tests:** keep normal tests hermetic and verify generated launchd/systemd behavior through the controlled platform seam; reserve real launchd/systemd, SSH, model, TTS, and external-service checks for opt-in platform smoke tests.
- **Prior art:** no OMQueue runtime tests exist yet. Historical `luizomf/ompi-old` tests may supply individual scenarios for atomic claim, fencing, Cancellation races, migrations, and daemon-finalization crashes only after each scenario is aligned with this spec.
- **Label compatibility:** cover legacy Schedule documents, Trigger requests, schema origins, Jobs, and Idempotency bindings that omit Labels; verify Label-only Schedule convergence/conflicts, immutable propagation, exact Idempotency replay, duplicate Labels, absent structured fields, and mechanical neutrality.
- **Operational reads:** verify enriched Job and Schedule rows through temporary SQLite, production protocol, and real CLI; cover no-Attempt Jobs, latest-Attempt selection, exact artifact references, status and Label filter composition, cursor binding, insert/state changes between pages, deterministic ordering, and frame-bounded continuation without client N+1 inspection.
- **Output follow:** use deterministic binary-producing fixtures and the real protocol/CLI to cover pre-claim waiting, chunks larger than 64 KiB, independent streams, backpressure, automatic and Manual Retry timing, terminal drain, no-Attempt Cancellation, incomplete `unknown`, signal/disconnected-sink handling, and exact successful raw bytes.
- **Local web status:** invoke the real attached CLI against temporary XDG roots and a real foreground Queue, then exercise its loopback HTTP boundary for bootstrap exchange, one-session cookies, shared tabs, exact Host and Origin enforcement, cross-site and mutation rejection, CSP and CORS policy, bundled assets, current/recovering/degraded/partial/stale/unavailable presentation, independent health dimensions, task hierarchy, progressive exact evidence, keyboard and narrow-layout structure, escaped untrusted values, live updates, bounded browser backpressure, disconnect/reconnect, cursor expiry, daemon-source change, complete resynchronization, daemon-independent System evidence, absent later-feature routes, ephemeral-port collision avoidance, and authority loss on process exit.
- **Startup status, Stop, and removal:** use controlled launchd and systemd services with temporary owner-private manifests to cover absent, stopped, running-and-matching, drifted, foreground-owned, Queue-unavailable, PID-mismatch, timed-out, and failed observations through module, real CLI, and loopback System boundaries. Cover Stop and Remove integration blockers and continuation, including active Attempts and Stop-specific Execution holds, admission and ownership races, foreground rejection, pre-stop resumption, service inspection and control failures, persistent stopped status, settled partial replay, durable-state preservation, later explicit Start, and later reinstall through controlled adapters and a real temporary Queue. Keep real platform-manager observation explicitly opt-in and read-only.
- **Browser Cancellation:** through the same attached console and real temporary Queue, cover waiting and active Cancellation, complete identity selection, confirmation copy, interaction replay and conflict, invalid terminal races, confirmed terminal evidence, daemon loss, closed request shape, and authorization or cross-origin rejection before Queue effects.
- **Browser recovery:** through the same attached console and real temporary Queue, cover failed and unknown Manual Retry, Execution-hold release, interaction replay and deliberate new identity, acknowledgement omission, automatic and active blockers, Schedule overlap, invalid states, exact diagnostics, and refreshed immutable Attempt and hold evidence.
- **Browser Quick Run:** through the same attached console and real temporary
  Queue, cover immediate, exact one-time, strict relative conversion and visible
  preview, cron, IANA zones, Late policy, apply/enable partial success, Schedule
  replay, daemon downtime, unsupported finite repetition, first provisioning,
  restart reuse, duplicate refusal, late
  competing creation followed by refusal, one Job per interaction, payload and
  package-location reconciliation, disabled and archived behavior, marker
  removal, distinct Concurrency keys, direct literal argv, canonical environment,
  UTF-8 standard input, Labels, fixed limits and Retry, no timeout, lower-Host
  readiness failure, exact duplicate transport, closed unsupported-field
  rejection, task-first hierarchy, preserved form state, semantic controls, and
  desktop and narrow layouts.
- **Browser Trigger Definition:** through the same attached console and real
  temporary Queue, cover enabled stable identity discovery, exact valid and
  invalid JSON schemas, exact optional Labels, oversized input, bounded
  validation continuation, duplicate transport, changed replay, disabled races,
  Startup recovery, preserved editor input, asynchronous Job acceptance, closed
  intent shape, and authorization rejection before Queue effects.
- **Native everyday CLI:** through the real CLI, temporary XDG/SQLite and
  production protocol, verify delimiter/value collisions, literal argv and stdin,
  bounded raw/canonical UTF-8 preflight, path and symlink lookup, canonical
  environment, managed reuse/ambiguity, distinct invocations, exact one-time and
  cron timing, once-only post-input relative conversion, deterministic partial
  enablement and controlled real-protocol response loss. Check no blind retry or
  replacement, bounded phase/identity evidence without input, one list request per
  bounded discovery page, presets/filter composition, unchanged JSON, continuation,
  safe compact logs and raw/NDJSON equivalence. Reuse the existing Output-follow
  signal, backpressure, terminal, retry and incomplete-unknown coverage; preserve
  all old low-level CLI and completion tests. No external integrations enter the
  hermetic suite.
- **Everyday Schedule editing:** through the real CLI and production protocol,
  verify same identity, timing-mode changes, zone-only and Label add/remove,
  unchanged opaque input/Definition/Late policy, enabled/disabled preservation,
  no-op saves, strict option rejection, archived refusal, and controlled stale
  and due-time completion races. Through the attached loopback Web boundary and
  browser-script fixtures, cover prefilling, read-only bookkeeping, advanced
  disclosure, creation-to-edit transition, consecutive saves, response-loss replay
  with a changed draft, preserved raw input and stale conflict, plus retention of
  the current Definition when discovery is unavailable. Reuse existing domain
  history/accepted-Job and Web authorization coverage rather than changing core
  transitions.
- **Browser Schedules:** through the same attached console and real temporary Queue, cover exact status and Label filters, duplicate Labels, bounded continuation and mismatch, recurring and completed one-time canonical summaries, archived direct inspection, selected immutable revision, Trigger input, Occurrence completion evidence, fixed Definition command loading, unavailable and empty states, race-fenced selection, and absence of per-row inspection or next-fire prediction. Also cover exact one-time, strict relative upward conversion, cron and IANA/DST validation, exact raw Trigger incompatibility and limits, convergence, stale bases, apply-success/enable-failure durable partial success, interaction replay, closed intent shape, authorization rejection, preserved form state, field-local diagnostics, semantic controls, and desktop and narrow layouts. Cover selected Schedule enable, disable, archive, and restore through the same boundary, including Definition status drift, Trigger incompatibility, completed one-time evidence, repeated action and transport replay, disabled restoration, accepted Jobs and Execution holds remaining unchanged, stale refreshed status, unauthorized requests, lifecycle-valid controls, confirmation warnings, and progressive exact evidence.
- **Browser Job Definitions:** through the same attached console and real temporary Queue, cover bounded current discovery and continuation, current and historical revision inspection, direct archived identity access, bounded readiness and revision pages, changed readiness sources, portable export, untrusted document rendering, daemon unavailability, complete apply shape, disabled creation, ambiguous creation replay, identified convergence, current-base immutable revision, stale rejection, disabled host-unready staging, enabled readiness rejection, resource ceilings, complete bounded enabled-Schedule incompatibility, preserved input and interaction identity, fresh enablement under readiness drift, future-only disablement with accepted Jobs unchanged, bounded enabled-Schedule archive rejection, archived restoration to disabled, lifecycle no-ops, authorization rejection, and concurrent status races through the real Queue and HTTP boundary.
- **External evidence:** keep `omqueue_top`, `omqueue_schedule`, `omqueue_follow`, `bq`, Omnews, Pi Scheduler, the live 05:15 Schedule, and real user Queue state as compatibility-audit evidence rather than hermetic test dependencies.

## Out of Scope

- Workflow steps, dependency graphs, orchestration semantics, progress interpretation, or Queue-owned business-result validation.
- Hooks, callback cascades, and terminal-event-triggered Jobs in the first delivery.
- Native Pi, Codex, model, provider, harness, inbox, conversation, or notification adapters; these remain external commands or Queue-protocol clients.
- Queue-managed Secrets, custom Definition/Host environment injection, `.env` loading, credential rotation, Output secret detection, or redaction guarantees.
- An execution sandbox, command allowlist, filesystem containment, application security policy, or interpretation of what an authorized command does.
- Queue-provided PTYs, interactive sessions, stdin after Trigger delivery, socket proxies, container adapters, or Docker orchestration. Commands may create or use these internally.
- Queue-daemon TCP or HTTP listeners, SSH servers, remote gateways, non-loopback web binding, multi-user services, clustering, state replication, or shared-network-filesystem Queues.
- Dynamic Trigger-derived Concurrency keys, multiple resource locks per Job, priorities, preemption, or Queue partitions.
- Cron seconds, named months/weekdays, natural-language dates, relative dates, `@daily`, `@reboot`, or other nonstandard aliases.
- Automatic structured-history pruning in the first delivery.
- Automatic daemon restart after Host configuration changes, live configuration watching, automatic repair, automatic database downgrade, or automatic release of uncertain execution. A trusted changed host-boot identity is confirmed local termination rather than uncertain execution.
- Destructive deletion of Definitions, Schedules, Jobs, Attempts, or structured history in the first delivery.
- Mandatory or unique Labels, mutable Job rename, Definition Labels, generic tags, annotations, descriptions, arbitrary metadata, or Label-based authorization and effectful selection.
- Substring, prefix, fuzzy, case-folded, or Unicode-normalized Label search in this amendment.
- Queue interpretation of wrapper-specific Trigger input or `bq` command rendering.
- Output-offset Queue events, a new Output streaming protocol, historical Attempt replay, configurable follow polling, automatic follow reconnection, or cross-stream byte ordering.
- Bulk Cancellation, bulk recovery, bulk Schedule administration, bulk Definition lifecycle operations, or direct client access to SQLite, artifact files, runtime files, or process discovery.
- A TUI, Electron application, desktop package, persistent web service, multiple independent browser sessions, or browser routes and forms beyond the delivered attached task-first Dashboard, System Start/Restart and Remove-integration administration, Advanced Trigger Definition Run lane, Jobs journey (including selected-Job Cancellation, recovery, and Output observation), read-only Schedules journey, primary Quick Run and Advanced Trigger Definition Run lanes, and Advanced Job Definitions library, apply editor, and selected lifecycle administration in these amendments.
- Unrelated CPU, query, index, or migration work tracked by #92 except explicit conflict coordination with this amendment.

## Further Notes

The spec preserves the Queue boundary: OMQueue knows the accepted input, immutable execution snapshot, lifecycle, Attempts, Output, optional Result reference, and mechanical outcome. It does not know whether a Daily Paper, agent orchestration, remote upload, Git publication, or another internal Workflow achieved its business goal.

A future live-session Pi bridge is feasible as an external Pi extension plus injector command and requires no OMQueue-specific runtime behavior. It is not part of this delivery.

The approved contract should be frozen before ticket breakdown. Ticketing should group related decisions into vertical tracer bullets with explicit blocking and conflict edges rather than creating one issue per glossary statement.
