# OMQueue

Language for OMQueue, the durable local runtime that accepts and tracks independently submitted executable work. The Queue treats any coordination inside that work as opaque.

## Language

**OMQueue**:
The canonical product, repository, and command name for this Job queue. Using one explicit name keeps model instructions, diagnostics, process discovery, paths, and examples mechanically aligned.
_Avoid_: omq, generic queue command, different package and executable names

**Job queue**:
The durable execution boundary that records submitted Jobs, their eligibility for execution, attempts, and outcomes. It does not interpret or coordinate the workflow inside a Job.
_Avoid_: Workflow engine, orchestrator, agent coordinator

**Job Definition**:
A registered reusable Runner configuration and payload stored as a Queue-protocol-managed durable record that remains inert until a Trigger creates a Job from it. Each accepted edit creates an immutable numbered revision under the definition's stable identity; future Triggers use the current revision, each Job identifies its captured revision, and reverting creates another revision rather than rewriting history. Files may be applied or exported as documents but are never watched as live configuration or treated as a second source of truth. Disabling prevents future Jobs without cancelling or changing existing Jobs, including those queued, running, or waiting to Retry; archiving removes the definition from normal discovery without deleting history.
_Avoid_: Job, running service, mutable revision, watched configuration file, inline callback script, destructive deletion

**Apply document**:
A portable Job Definition or Schedule document used to create a durable identity or converge an existing one through the Queue protocol. An update carries its stable identity and base revision: matching state creates one immutable revision, content already identical returns the current revision, and stale different content fails without overwriting.
_Avoid_: Blind overwrite, duplicate identical revision, live configuration file, second source of truth

**Definition readiness**:
A computed host-specific diagnostic separate from a Job Definition's durable identity and revisions. A structurally valid but host-unready revision may be stored only for a new or already disabled Definition; updating an enabled Definition requires successful readiness and compatibility checks atomically, with failure preserving its current revision and status. Enabling also requires readiness at that instant, while later host drift is reported without silently rewriting or disabling the Definition.
_Avoid_: Enabled host-unready revision, hidden missing dependency, implicit disable during apply, invalid stored schema, permanent host binding, automatic definition edit

**Definition status**:
The administrative lifecycle value `enabled`, `disabled`, or `archived`. Restoring an archived Job Definition preserves its identity, revisions, and history but returns it as `disabled`, requiring a fresh readiness check and explicit enable before future Triggers.
_Avoid_: Automatic re-enable, destructive deletion, Job state

**Definition reference**:
A durable link from a Schedule to a stable Job Definition identity; enabling the Schedule requires an enabled Definition with compatible Trigger input, and each firing uses the current Definition revision before the resulting Job snapshots it. Administrative changes that would deterministically break enabled references fail atomically: archive reports `DEFINITION_IN_USE`, while an incompatible Definition revision reports `SCHEDULE_INPUT_INCOMPATIBLE`; both expose every blocking Schedule, validation path, and exact action through Diagnostic pages.
_Avoid_: Broken enabled Schedule, cascading administrative edit, generic reference error, partial mutation, pinned Definition revision, silent dependency change

**Job**:
One execution created from a Job Definition and tracked by the Job queue under a stable identity. It owns an immutable snapshot of the definition accepted by its Trigger plus any optional Label accepted for that Job, so later Definition or Schedule edits affect only future Jobs.
_Avoid_: Job Definition, mutable execution plan, Workflow, pipeline, step

**Label**:
Optional non-unique presentation metadata that records operator intent on one immutable Schedule revision or Job without becoming its identity, authorization, execution input, Workflow state, or business meaning. A supplied Label is a nonblank well-formed Unicode string without null bytes, bounded to 256 UTF-8 bytes and preserved exactly without trimming or Unicode normalization; absence remains absent in durable and structured data, while human output may show `(unnamed)`. A manual Trigger may supply a Job Label, and a Schedule-produced Job copies the Label from the exact Schedule revision recorded by its Occurrence; later changes never rename an accepted Job. Stable Queue identities remain authoritative for every action.
_Avoid_: Name as identity, unique key, Concurrency key, tag set, mutable rename, Trigger-input inference, stored unnamed fallback

**Trigger**:
A durable request that creates a Job from a Job Definition. A Trigger may be manual or produced by a Schedule Occurrence.
_Avoid_: Job, inline execution, workflow transition

**Trigger input**:
A JSON value strictly validated against the Job Definition's declared schema without coercion, default insertion, or field removal, then captured unchanged in the Job snapshot for as long as that Job's structured history exists. The Command Runner delivers it whole as canonical JSON on standard input, while wrappers own all interpretation and transformation.
_Avoid_: Coerced value, Definition edit, expired Retry input, argument mapping DSL, mutated input, partial interpolation, shell template, unvalidated form field

**Trigger input schema**:
A self-contained JSON Schema Draft 2020-12 document stored in a Job Definition and validated when that Definition is applied. It permits only internal `$ref` targets, exposes every invalid input path through Diagnostic pages, and never fetches schemas from a URL or host file.
_Avoid_: External schema registry, filesystem reference, network reference, partial validation error

**Job payload**:
Opaque runner-specific input stored and delivered by the Job queue but interpreted only by the selected Runner. A command payload fixes a structured executable, argument vector, and working directory, while Trigger input remains separate and cannot rewrite that configuration.
_Avoid_: Queue instruction, workflow definition, Trigger-time command rewrite, raw shell command

**Command environment**:
The mechanical process environment containing `HOME`, `USER`, `LOGNAME`, a fixed `PATH=/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin`, protected `OMQUEUE_*` values, and isolated per-Attempt temporary-directory variables. OMQueue offers no custom environment or Secret injection, never inherits from the submitting client, and does not load, inspect, or redact application configuration; the invoked command owns any `.env`, credential store, file, or remote access it chooses to use.
_Avoid_: Client environment snapshot, Definition environment map, Secret resolver, automatic `.env`, Output redaction claim, sandbox claim

**Host configuration**:
The single versioned strict-JSON bootstrap document at `${XDG_CONFIG_HOME:-~/.config}/omqueue/config.json`, containing Queue installation settings and Path roots needed before the daemon can serve the Queue protocol. The daemon reads it only at startup; the CLI validates and writes it atomically without restarting or live-reloading the daemon, while status exposes disk-versus-loaded drift and directs an installed daemon to an explicit `startup restart` or a foreground operator to restart `daemon run`.
_Avoid_: Automatic restart, client environment, live-watched configuration, platform-specific config path, platform manifest settings, SQLite bootstrap record, YAML or TOML config

**Path root**:
A named host-local alias used by Job Definitions to resolve portable executable, working-directory, and input paths, with declared and normalized targets exposed by readiness diagnostics. It is not a sandbox: absolute paths, relative parent components, and symlink destinations remain valid, while OMQueue neither inspects command content nor claims path containment.
_Avoid_: Command allowlist, embedded home directory, execution sandbox, hidden path rewrite, shell tilde expansion

**Job submission**:
The atomic durable acceptance of a Job that returns its identity and initial status without waiting for a Runner to start or finish.
_Avoid_: Job completion, synchronous execution

**Idempotency key**:
A required caller-chosen identity unique across one Queue installation for every externally initiated Trigger, generated once per invocation by ordinary local clients and preserved across retries by external gateways. Its first use atomically binds the canonical Definition identity, Trigger input, and optional Label to the resulting Job for as long as that Job's structured history exists; reuse with the same request returns that original Job despite later Definition revisions, reuse with a different input or Label is a conflict, and an intentional new execution uses a new key.
_Avoid_: Job ID, input hash, payload-based deduplication, released terminal key, timestamp deduplication

**Recovery idempotency key**:
A required caller-chosen identity for one manual Retry operation, in a namespace separate from Trigger Idempotency keys. Its first use atomically binds the target Job and resulting Attempt; reuse returns that Attempt, while reuse for a different recovery conflicts.
_Avoid_: Trigger identity, new key after lost response, duplicate manual Attempt

**Attempt**:
One execution of a Job. A Job may have multiple Attempts while retaining its identity and history.
_Avoid_: Duplicate Job, workflow step

**Attempt supervisor**:
The independent single-Attempt process that owns its Runner process tree, control channel, output capture, atomic terminal packet, and bounded host-boot identity evidence. It can outlive and reconnect to a restarted Queue daemon but never writes queue state directly.
_Avoid_: Worker pool, Queue daemon, direct database writer

**Attempt process group**:
The exclusive operating-system process group created and owned by one Attempt supervisor as the scope for local signaling, confirmation, and cleanup. The Attempt remains active until the entire group terminates even when the initial executable exits first; the supervisor verifies process identity rather than trusting a reusable PID, never targets process names or patterns, cannot infer an unreported descendant exit status, and leaves deliberately escaped or remote resources to the wrapper.
_Avoid_: Direct-child exit as process-tree completion, shared process group, PID-only identity, name-based kill, remote-process claim

**Terminal packet**:
The private mechanical evidence atomically published by an Attempt supervisor after its process tree terminates, containing the fenced outcome and Output or Result artifact metadata needed for finalization. The Queue daemon idempotently converts it into one SQLite transition and Queue event before collection; a missing or corrupt packet yields explicit reconciliation rather than guessed state, and the packet is never a second durable-state authority.
_Avoid_: Direct supervisor database write, mutable outcome, second source of truth, unfenced completion

**Attempt lease**:
A renewable fenced ownership claim bound to one Attempt supervisor, heartbeated every five seconds and considered stale after twenty seconds by default, distinct from Schedule lateness and Execution timeout. Expiry starts a configurable reconciliation window of thirty seconds by default and never authorizes redelivery: the Job remains `running` and consumes capacity while a matching supervisor reconnects or a terminal packet finalizes it; absent evidence yields `unknown` with an Execution hold, and later evidence is attached without rewriting that outcome.
_Avoid_: Retry timer, Schedule lateness, Execution timeout, duplicate-execution permission, success evidence

**Execution hold**:
A non-expiring uncertainty fence attached to a terminal `unknown` outcome when available evidence cannot prove that the original process tree ended. It reserves host capacity, Concurrency key, and Schedule overlap and excludes artifacts from garbage collection until late supervisor evidence confirms termination or an operator explicitly acknowledges possible duplicate effects and releases it; release never relabels the outcome and starts its artifact-retention clock. A trusted changed host-boot identity already proves that every process in the prior local tree ended, so startup preserves the unknown outcome without creating a hold and starts artifact retention immediately.
_Avoid_: Automatic expiry, Job state, outcome rewrite, silent capacity release

**Attempt outcome**:
A Runner's normalized mechanical report of running state or terminal success, failure, timeout, cancellation, or an unknown result, with process exit metadata, concise diagnostics, and Output or Result artifact references. It does not interpret service-specific content; the Job queue classifies only mechanical outcome for the Job's Retry policy, and every terminal outcome is immutable, so later evidence may be attached to an unknown Attempt but never relabels it as succeeded or failed.
_Avoid_: Business-result interpretation, raw runner output, retry decision, operator-declared outcome

**Queue error code**:
A stable self-describing mechanical classification owned by the Job queue for its own validation, storage, lifecycle, resource, and Runner-control failures. Every failure pairs it with a concise diagnostic, relevant references, and a next action, while wrapper and service diagnostics remain opaque rather than becoming provider-specific queue codes.
_Avoid_: Opaque numeric code, provider error catalog, model interpretation, raw error text

**Job state**:
The public lifecycle value `queued`, `running`, `retry_wait`, `succeeded`, `failed`, `cancel_requested`, `cancelled`, or `unknown`. Claims and leases remain Attempt details; a Dead Letter is a failed Job with no automatic progress remaining, not a separate state.
_Avoid_: Internal claim state, provider-specific status, Dead Letter as lifecycle value

**Job summary**:
The compact structured Queue-protocol view of a Job's Label, Definition revision, state, exact timestamps, latest persisted Attempt, next action, outcome code, and direct Output or Result artifact references. Bounded Job discovery carries only the latest Attempt evidence needed for routine observation; complete Attempt history and bounded Output previews remain available through Job inspection. It centralizes the evidence an operator or model needs to choose the next action without discovering or correlating host files.
_Avoid_: Raw log, unbounded Attempt history in a list row, prose reconstruction, filesystem scavenger hunt

**Output artifact**:
Raw Runner stdout or stderr bytes streamed outside memory and queryable queue state under a configurable per-Attempt size limit, then referenced by an Attempt outcome with bounded previews in the Job summary. It is diagnostic evidence, never the service result; exceeding the limit fails the Attempt explicitly, and retained bytes expire under configured retention while structured metadata remains.
_Avoid_: Service result, buffered process output, silently truncated success, database log blob, permanent raw history, status message

**Output view**:
The bounded Queue-protocol presentation of each Output stream, showing the first 2 KiB, last 6 KiB, omitted and total byte counts, expiry state, and a direct artifact reference. Full reads use byte cursors with chunks capped at 64 KiB and identify each chunk as UTF-8 when valid or Base64 otherwise; the CLI writes exact bytes only under explicit raw Output commands, while Queue events never embed Output bytes.
_Avoid_: Automatic binary terminal output, entire log in Job summary, Output bytes in Queue event, hidden omission, line-number cursor, lossy decoding

**Output follow**:
One explicit long-lived OMQueue CLI observation that uses supported Job inspection and bounded Output reads to follow the latest Attempt visible at invocation plus later Attempts created while that Job remains nonterminal. It keeps independent byte cursors and process descriptors for stdout and stderr, applies backpressure, injects no bytes in raw mode, and stops only after a proven terminal Job drains its observed Output; `unknown` without terminal evidence is reported as incomplete rather than complete. It is one client process, not a new streaming protocol or single-socket guarantee.
_Avoid_: Artifact-file tail, Output bytes in Queue events, historical Attempt replay, cross-stream ordering claim, terminal endpoint guess, automatic daemon reconnection

**Output limit breach**:
The mechanical failure raised at the first byte beyond an Attempt's combined Output limit, preserving every byte already captured plus any valid Result reference before initiating the standard graceful-then-forced termination of its process group. The supervisor drains but does not persist later bytes to avoid pipe deadlock, and records `OUTPUT_LIMIT_EXCEEDED` regardless of a subsequent zero exit without retrying automatically or rolling back external effects.
_Avoid_: Deleted captured Output, ignored process, silently truncated success, unbounded grace-period storage

**Result artifact**:
An opaque service result that a wrapper may write atomically to the supervisor-provided result path and that the Job queue attaches when present. Absence is a normal null reference; the queue verifies only path ownership and resource bounds, never presence, schema, or service-specific meaning.
_Avoid_: Required result mode, parsed stdout, queue-generated business result, model response contract

**Artifact retention**:
The host-wide configurable lifetime for Output and Result artifact bytes, defaulting to seven days from an Attempt's terminal instant or an Execution hold's later release, after which automatic garbage collection preserves structured metadata, size, digest, and the expiry timestamp. Trusted prior-boot reconciliation establishes the terminal instant immediately because host-reboot evidence proves local termination; unresolved uncertainty delays the clock until hold release. Active Attempts and Execution holds are excluded, cleanup runs hourly and at daemon startup without depending on host reboot, and wrappers publish assets that need longer-lived storage to their service destination.
_Avoid_: Active-artifact collection, broken file reference, permanent Queue archive, reboot-driven cleanup

**Structured history**:
The compact durable records for Jobs, Attempts, Definition and Schedule revisions, outcomes, and Idempotency keys that remain after expiring bulky artifacts and Queue events. The first delivery does not age them out automatically; Queue status reports database size and counts so later pruning policy follows measured use rather than speculation.
_Avoid_: Artifact bytes, automatic metadata expiry, audit deletion, speculative pruning

**Database migration**:
A forward-only schema upgrade performed automatically under the installation lock before the Queue daemon opens its socket, after creating a consistent private backup and retaining only the latest pre-migration backup. The upgrade is transactional, failure leaves the prior database usable, a newer unsupported schema refuses startup, and active supervisors may continue publishing terminal packets for later collection.
_Avoid_: Automatic downgrade, migration after serving requests, nontransactional schema edit, overwritten newer schema, unbounded backup history

**Resource limits**:
Host-wide configurable ceilings defaulting to 1 MiB of Trigger input measured as canonical UTF-8 JSON bytes, 64 MiB of combined Output per Attempt, and 16 MiB per Result artifact; a Job Definition may request only equal or lower limits. Oversized input is rejected before Job creation, while exceeded Output or Result limits fail explicitly without reporting silently truncated success.
_Avoid_: Definition-raised ceiling, memory-buffered Output, silent truncation, unbounded payload

**Retry policy**:
A Job Definition's automatic-Attempt limit and backoff, disabled by the default `maxAttempts: 1`. When enabled, ordinary process failure or Execution timeout persists both its UTC eligibility instant and monotonic delay, starting at 5 seconds and doubling to 5 minutes without jitter unless configured otherwise; restart preserves the remaining wait or makes an elapsed Retry immediately eligible, while Cancellation, `unknown`, and deterministic validation or resource-limit failures never retry automatically.
_Avoid_: Runner decision, diagnostic interpretation, restarted backoff, snapshot mutation, relabeled outcome, unconditional retry

**Manual Retry**:
An operator-requested recovery that uses a Recovery idempotency key to add exactly one Attempt beyond the automatic limit without resetting its budget, using the failed or unknown Job's immutable snapshot. Retrying an unknown Job requires explicit acknowledgement that external effects may be repeated while leaving its prior Attempt unchanged; intentionally using the current Definition instead creates a new Job through a new Trigger.
_Avoid_: Automatic-budget reset, duplicate recovery Attempt, hidden new Job, outcome rewrite

**Job recovery**:
The explicit choice to retry an eligible failed or unknown Job from its immutable snapshot, Trigger a new Job from the current Definition, or reconcile execution evidence without starting work. Retry rejects active or automatically progressing Jobs, atomically releases an unknown Job's Execution hold only with duplicate-effect acknowledgement, and directs succeeded or cancelled Jobs to a new Trigger; retrying a Schedule-originated Job also rejects while another Job from that Schedule is nonterminal or holds unresolved execution and identifies the blocker.
_Avoid_: Generic rerun, hidden new Job, reconcile-as-retry, terminal outcome rewrite

**Execution timeout**:
An optional Job Definition limit that initiates Cancellation and records a timed-out Attempt when exceeded. Jobs have no mandatory or inferred timeout because valid execution duration is workload-dependent.
_Avoid_: Global deadline, duration guess, queue-stall prevention

**Dead Letter**:
A failed Job that has no automatic Attempts remaining and stays inspectable until an explicit recovery decision.
_Avoid_: Deleted failure, automatic retry queue

**Cancellation**:
A durable request that atomically prevents a waiting Job from starting or directs an active Attempt supervisor to terminate its controlled local process tree with a graceful signal, a configurable grace period defaulting to ten seconds, and a forced signal when needed. A Job in `queued` or `retry_wait` moves directly and idempotently to `cancelled`, while `cancel_requested` exists only after an Attempt claim; natural terminal evidence observed before any cancellation signal preserves the actual outcome and records the request as late, a delivered signal yields `cancelled` only after confirmed termination, Execution timeout yields `timed_out`, and impossible confirmation yields `unknown`, without claiming rollback of completed or external effects.
_Avoid_: Abandonment, intent-overwrites-outcome, rollback, waiting Job stuck in cancel_requested, fire-and-forget kill, name-based process kill, assumed remote cleanup

**Runner**:
An execution adapter selected by a Job that interprets its runner-specific payload. Each active Attempt receives its own Runner instance, which handles only that Job.
_Avoid_: Shared job processor, queue backend, workflow engine

**Command Runner**:
The generic Runner that invokes one fixed structured executable with arguments and working directory, delivers the complete Trigger input as canonical JSON and then closes standard input, supplies the Command environment and optional result path, and captures standard output and error without providing a PTY, interactive session, or socket proxy. The command remains free to create its own subprocesses, PTYs, sockets, network access, and filesystem effects while owning input interpretation, orchestration, security, credentials, result validation, and cleanup of external resources.
_Avoid_: Argument mapping engine, execution sandbox, interactive Queue session, shell evaluator, stdout parser, model adapter, Docker adapter

**Concurrency key**:
A Job Definition's optional fixed resource identity, captured in each Job snapshot, that permits at most one active Attempt or unresolved Execution hold across Jobs with that key while unrelated work remains eligible for FIFO dispatch. The first delivery supports one literal key per Definition with no Trigger override or dynamic mapping.
_Avoid_: Runner identity, schedule slot, queue partition, Trigger-controlled key, multi-resource lock set

**Queue installation**:
One independent Job queue owned by one operating-system user on one host, including its local configuration, database, artifacts, socket, and Attempt supervisors. macOS and Linux installations do not replicate runtime identity or state; portable Job Definition and Schedule documents may be applied independently and become local revisions after host readiness validation.
_Avoid_: Cluster member, replicated queue, copied runtime directory, shared supervisor

**Queue state root**:
The private durable directory at `${XDG_STATE_HOME:-~/.local/state}/omqueue` containing SQLite, artifacts, and pending Attempt evidence, separate from Host configuration. Ephemeral sockets and locks use `${XDG_RUNTIME_DIR}/omqueue` when available or a private `run` directory under the state root; directories use mode `0700`, sensitive entries and sockets use `0600`, and stale ownership is removed only after the installation lock proves the prior daemon identity dead.
_Avoid_: Configuration directory, copied runtime state, shared-user directory, unverified stale-socket deletion

**Queue daemon**:
The single long-lived local process that hosts the Scheduler and Dispatcher for one Queue installation while durable state remains outside the process. Stopping or restarting it preserves active Attempt supervisors by default; terminating work always requires explicit Cancellation.
_Avoid_: System service, multi-user service, clustered service, OS cron, workflow daemon, separate scheduler service

**Daemon start mode**:
The exclusive way one Queue daemon is launched: `startup start` delegates background operation to an installed Startup adapter, while `daemon run` stays attached in the foreground for manual use and development. OMQueue never self-daemonizes, and an existing installation owner causes a second start to fail with identity and recovery diagnostics.
_Avoid_: Duplicate daemon, hidden background process, manual process discovery, self-daemonization

**Startup recovery**:
The no-new-effects barrier that, after configuration and Database migration, finalizes pending terminal packets and reconnects or reconciles every prior Attempt before the Scheduler accounts for due Occurrences and the Dispatcher claims Jobs. A trusted supervisor host-boot identity that differs from the current host boot proves local termination: startup records the outcome as `unknown` without an Execution hold or redelivery. Missing, invalid, legacy, or same-boot evidence remains conservatively fenced. Read-only status may report `recovering`, effectful protocol requests fail with `QUEUE_RECOVERING` and retry timing, and Startup adapter verification succeeds only after the barrier completes.
_Avoid_: Catch-up before Attempt recovery, dispatch during recovery, hidden partial readiness

**Startup adapter**:
An optional user-level platform integration generated and owned by OMQueue to start the portable Queue daemon through launchd or systemd; its manifest is not public configuration and the core remains platform-neutral. Installation converges the user service and reports success only after Queue-protocol verification, with failures leaving the adapter inspectable and actionable diagnostics; checks report manifest drift, and removal refuses while Attempts are active before stopping the daemon and deleting the adapter without deleting durable Jobs.
_Avoid_: Queue daemon, mandatory installer, root service, adapter-only installation, forced teardown, hand-edited platform manifest

**Queue protocol**:
The versioned structured local interface through which all clients manage and observe the Queue daemon, served exclusively through a user-private Unix domain socket; external gateways such as SSH forced commands may invoke a local client but never expose the daemon over TCP. The CLI and any external integrations are presentation adapters and never read the database or artifact files directly.
_Avoid_: SQLite API, log scraping, model-specific backend, TCP listener, embedded remote gateway

**Local client authority**:
The Queue authority granted to any process admitted by the owner-only Unix socket under the Queue installation's operating-system user, without a separate OMQueue credential. An external gateway owns its authentication and operation narrowing before invoking a local client; the Queue validates the resulting request but neither embeds the gateway nor interprets its security policy.
_Avoid_: Application login, embedded SSH server, same-user API token, Queue-owned gateway policy

**Protocol major**:
The integer `protocolVersion` carried by every Queue-protocol request, with responses echoing the request identity. Evolution within one major is additive and preserves existing meaning, while an unsupported major is rejected before effects with supported versions and an upgrade action.
_Avoid_: Package-version lockstep, prefixed version string, best-effort incompatible request, repurposed field

**Protocol frame**:
One UTF-8 NDJSON, or JSON Lines, object bounded to 2 MiB on the user-private Queue-protocol socket. Ordinary connections carry one request and response, while `watch` owns a dedicated acknowledged stream of event and heartbeat frames; Output uses bounded chunk reads rather than oversized frames.
_Avoid_: Binary protocol, multiplexed connection, pipelined request, pretty-printed frame, unbounded response

**OMQueue CLI**:
The human and model presentation adapter for the Queue protocol, with concise readable output by default and stable structured output under `--json`, without TTY-dependent format switching or an automatic pager. Both modes carry the same identities, codes, exact timestamps, relevant evidence, direct references, and next actions so operators do not need to correlate host files.
_Avoid_: Automatic pager, database client, implicit output switching, log-scraping interface, model-only command

**Page cursor**:
A server-issued opaque continuation bound to one list operation, filter set, and deterministic ordering, with pages defaulting to 50 and capped at 200 records. Every partial response exposes `hasMore`, `nextCursor`, and the exact next action; cursor-query mismatch fails explicitly rather than using offsets or unbounded lists.
_Avoid_: Client-constructed cursor, offset pagination, hidden truncation, unbounded list

**Diagnostic page**:
A model- and human-readable collection headed by concise counts by stable code and severity, followed by self-contained findings containing identity, evidence, path, and next action without raw application data. A page stops at the first of 50 findings or 64 KiB by default and never exceeds 200 findings or 1 MiB; partial results expose `hasMore`, `nextCursor`, and exact continuation, while changed source state makes the cursor explicitly stale rather than mixing evaluations.
_Avoid_: Entire input value in finding, hidden truncation, repeated raw context, unbounded error response

**Queue status**:
The fast read-only operational summary of overall health, protocol and daemon versions, Scheduler heartbeat, storage and migration health, Queue depth by Job state, and active Attempt capacity. It reports unavailable or degraded dimensions with exact evidence and next actions rather than running exhaustive host probes.
_Avoid_: Full readiness audit, liveness bit, platform service status, silent partial result

**Queue check**:
The comprehensive read-only diagnostic that evaluates Host configuration, Startup adapter, socket permissions, storage, Path roots, and Definition readiness without stopping at the first failure, then exposes its summary and findings through Diagnostic pages. It never repairs state or inspects application-owned configuration, and returns stable codes, relevant references, and concrete next actions.
_Avoid_: Automatic repair, application configuration probe, fail-fast probe, raw platform diagnostics

**Queue event**:
An append-only structured lifecycle record with a durable sequence, available for catch-up and live subscription through the Queue protocol. A configurable window defaulting to thirty days or 250,000 events, whichever limit is reached first, removes old events without deleting structured Job history; an older consumer cursor is rejected with the available sequence bounds, lost time interval, and an explicit resynchronization action rather than advancing silently.
_Avoid_: Log line, conversational notification, unbounded event history, silent cursor reset

**Scheduler**:
The Queue daemon component that turns due Occurrences into Jobs. It accepts explicit instants or calendar rules with an IANA time zone, never relative or natural-language dates.
_Avoid_: Dispatcher, workflow coordinator, natural-language date parser

**Cron rule**:
The canonical five-field numeric recurrence syntax for a Schedule, supporting `*`, lists, ranges, and steps with Sunday accepted as `0` or `7` and normalized to `0`. It excludes seconds, day or month names, and nonstandard aliases such as `@daily` and `@reboot`.
_Avoid_: Named field, natural language, nonstandard alias, seconds field

**Schedule**:
A durable one-time ISO 8601 instant or recurring five-field cron expression with one-minute resolution and traditional day-of-month/day-of-week OR semantics that produces Occurrences for one Job Definition in an explicit IANA time zone. It has a stable identity and immutable numbered revisions: editing its Label, rule, target, Trigger input, or Late policy creates a revision used only by future Occurrences, while recorded Occurrences identify the revision that planned them. Each terminal Job leaves future recurrence unchanged; the Schedule permits at most one nonterminal Job or unresolved Execution hold at a time, disabling or archiving affects only future Occurrences, a nonexistent daylight-saving minute produces nothing, and a repeated local minute produces at most one Occurrence.
_Avoid_: Job, mutable revision, overlapping execution, conjunctive day-field semantics, failure-driven auto-disable, relative date, sub-minute timer, custom recurrence language, destructive deletion, implicit catch-up

**Schedule status**:
The administrative lifecycle value `enabled`, `disabled`, `completed`, or `archived`. A one-time Schedule becomes `completed` after its sole due instant is durably accounted for as fired or missed; its summary links directly to the Occurrence and resulting Job when one exists. A recurring Schedule remains enabled after a late or terminal Job and keeps its original calendar cadence; restoring any archived Schedule preserves its identity, revisions, and history but returns it as `disabled`, requiring explicit enable before another Occurrence can fire.
_Avoid_: Job state, hidden one-time history, recurrence shifted by downtime

**Occurrence**:
One planned firing of a Schedule, uniquely identified by its Schedule, local calendar minute, and time zone, with the resolved precise instant retained for execution and audit.
_Avoid_: Attempt, duplicate daylight-saving instant, approximate time

**Late policy**:
A Schedule's explicit response when one or more due instants pass while the Queue daemon is unavailable or the host clock jumps forward. `skip`, the default, records them as missed without creating a Job. `fire_once` coalesces the due instants into one late Job for the newest Occurrence and records its lateness, preventing a catch-up burst.
_Avoid_: Silent late execution, one Job per missed recurrence, implicit backfill

**Missed occurrence**:
An Occurrence that creates no Job because its scheduled instant passed under a Schedule's `skip` Late policy, an older due Occurrence was coalesced by `fire_once`, or its Job Definition was disabled when due. It is retained with the exact reason, including `definition_disabled`, and never becomes a pending Job; recurring Schedules resume at future Occurrences after re-enabling, while a one-time Schedule is completed by the missed Occurrence.
_Avoid_: Pending Job, invisible gap, catch-up work

**Overlap-skipped occurrence**:
An Occurrence that does not create a Job because the same Schedule already has a nonterminal Job or unresolved Execution hold. It is retained as scheduling evidence rather than queued for later.
_Avoid_: Pending Job, concurrency-key wait

**Dispatcher**:
The Queue daemon component that claims executable Jobs in deterministic FIFO order by eligibility and identity, then invokes their selected Runners while active Attempts plus Execution holds remain within a host-wide capacity limit that defaults to two. It neither prioritizes nor preempts Jobs; changing the limit does not terminate active work, and the limit is a configurable resource-exhaustion fuse rather than submission or scheduling capacity.
_Avoid_: Scheduler, workflow coordinator, priority scheduler, schedule slot allocator

**Workflow**:
Coordination logic and internal progress contained within a Job or its invoked program and therefore opaque to the Job queue. The Queue observes Job and Attempt lifecycle plus Output rather than interpreting service stages.
_Avoid_: Queue lifecycle, retry policy, structured Queue step
