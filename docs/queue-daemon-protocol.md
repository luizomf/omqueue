# Foreground Queue daemon and protocol

For routine operator journeys, start with the concise
[OMQueue CLI guide](cli-guide.md). This document remains the detailed authority
for exact Queue protocol contracts and edge cases.

Apply a valid Host configuration before starting the Queue:

```sh
omqueue config apply ./host.json
omqueue daemon run
```

`daemon run` stays attached and never self-daemonizes. Stop it with `SIGINT` or
`SIGTERM`. On macOS or Linux, `omqueue startup start [--json]` instead delegates
optional background operation to the owned launchd or systemd user adapter and
reports success only after platform-service PID ownership and
production-protocol `queue.state === "ready"` agree. See
[user startup adapters](startup-adapter.md). Starting another daemon for the
same Queue installation fails with
`DAEMON_ALREADY_RUNNING`; the diagnostic identifies the owner by owner ID, PID,
UTC start instant, operating-system process-start evidence, and the exact stop
and retry action.

The daemon loads the strict Host configuration once during startup. Disk changes
are not live-reloaded. Run `startup restart` for an installed Queue daemon, or
stop and rerun `daemon run` for attached foreground operation.

## Attached local web console

`omqueue web [--json]` is a separate attached presentation process, not a Queue
daemon protocol operation or a daemon-hosted HTTP endpoint. It listens only on
`127.0.0.1` at an operating-system-selected collision-free ephemeral port and
prints one bounded authorized URL. It has no explicit port or remote-binding
option, does not auto-open a browser, and has no Startup adapter. Exiting the
process closes the listener and destroys all browser authority.

The printed URL carries one high-entropy bootstrap capability held only in the
web process. The first valid navigation exchanges it for that process's one
high-entropy, host-only, path-scoped, process-session cookie with `HttpOnly` and
`SameSite=Strict`, then invalidates bootstrap authority and redirects to the
capability-free status path. Tabs carrying that cookie are the one session. A
request without it, with another value, or from a second independent browser
session is rejected. A prior process's path-scoped cookie cannot authorize a
later or concurrently attached console.

Before any Queue contact, the HTTP adapter requires the exact loopback Host,
rejects any present nonmatching Origin and browser request identified as
cross-site, and permits only safe reads of the Dashboard, Run, Jobs, Schedules,
and System documents, bundled stylesheet and script, same-origin live event
stream, closed bounded
list or selected-inspection resources, and the closed Trigger Definition and
Schedule apply intents described below. It exposes no permissive CORS, stores
no response in caches, and sends a restrictive Content Security Policy that
allows only its bundled same-origin stylesheet, script, and connection while
disabling forms, objects, frames, media, fonts, and images. Browser isolation,
no-referrer, no-sniff, and frame-denial headers apply to successful and rejected
responses.

After authorization, the Dashboard gateway performs production version 1
`status`, bounded `event catch-up`, acknowledged `watch`, and bounded recent
`job list` operations over the owner-private Unix socket described below. The browser receives same-origin Server-Sent Event projections, not raw Queue-protocol frames or
event details. Each catch-up request uses limit 200; continuation follows only
server-issued opaque cursors. Initial synchronization and recovery after an
expired or stale cursor catch up to the current retained position before reading
complete supported status and establishing a watch. An ordinary reconnect
instead resumes the last acknowledged watch cursor, replays retained events one
at a time under browser backpressure, waits for the live heartbeat boundary, and
then reads complete status before presenting current state.

A live Queue event first makes the projection stale. The gateway reads complete
status, writes the refreshed stale projection under HTTP backpressure, then
acknowledges the event and publishes current evidence with the new confirmed
cursor. It never keeps an unbounded browser message queue. Watch heartbeats
perform periodic complete status refreshes without becoming durable events.

A disconnected watch reconnects from the last confirmed cursor. An
`EVENT_CURSOR_EXPIRED` response remains visible with its lost sequence/time
bounds and action before catch-up restarts without the cursor. The completed
projection retains that discontinuity. A changed daemon owner identity is
reported as a source change and requires the same complete resynchronization;
neither condition silently resets progress.

The Dashboard leads with plain current, recovering, degraded, partial, stale, or
unavailable state, exact freshness, and the first useful next action. Recovery,
Queue depth, Dead Letters, and capacity remain independently timestamped and
retain their own health and diagnostics. Complete identities, status dimensions,
exact timestamps, diagnostic codes, catch-up limit and page count, available
sequence bounds, confirmed and pending cursors, source identity, evidence, and
actions remain escaped, copyable untrusted text inside a native
progressive-disclosure control.

The self-contained semantic shell establishes the accepted Dashboard, Run, Jobs,
Schedules, System, and Advanced Definitions hierarchy and renders those delivered
destinations, with Job Definitions explicitly Advanced. Run contains the primary Quick Run lane and the
explicit Advanced Trigger Definition lane. Its reusable state language distinguishes
loading, empty, current, stale, partial, unavailable, success, warning, and
dangerous states without color alone or optimistic truth. Logical headings,
native keyboard controls, visible focus, accessible names, sufficient contrast,
reduced-motion behavior, and a single-column narrow layout prevent page-level
horizontal scrolling; only bounded technical evidence may scroll horizontally.

The System destination composes two independent production boundaries:
Queue `status` through the owner-private protocol and daemon-independent Startup
observation through the existing platform module. Queue response,
disk-versus-loaded Host-configuration drift, storage, migration, Startup manifest,
bounded manager state, and service-versus-Queue ownership remain separate
plain-language dimensions rather than one overall red or green status. Queue
failure does not remove the System document or Startup evidence, and Startup
failure does not hide known Queue dimensions.

Startup observation validates an owner-private `0600` regular manifest against
exact generated content and reads bounded structured launchd/systemd state. It
performs no service control or file rewrite and carries no raw manager output. A
responding Queue is service-owned only when exact PIDs from one Queue-status
snapshot match; no running service means foreground ownership, and different
PIDs are an explicit mismatch. Exact
owner IDs, PIDs, process-start evidence, manifest digests, manager evidence,
diagnostics, timestamps, and next actions remain copyable under progressive
disclosure.

System may expose one separately confirmed, lifecycle-valid **Start** or
**Restart** task intent. Start is available only for absent, stopped, or drifted
integration under unambiguous observed ownership. Restart is available only for
a matching installed, running, adapter-owned daemon. Foreground ownership, PID
mismatch, unsafe observation, and invalid states expose exact guidance without a
control. Neither intent accepts Host-configuration content, durable Queue-state
operations, a protocol operation name, or a platform-manager command.

The closed JSON mutation carries exactly `action`, one browser `interactionId`,
and the complete Startup-observation SHA-256 fingerprint. Stop and Remove
blocker continuation additively carry only the Queue-issued opaque `cursor` under that
same interaction and observation; its diagnostic limit is fixed at 25. It uses the same
session, Host, Origin, same-site, method, media-type, and body limits as other
console mutations. The gateway reobserves manifest, service, Queue owner, and
PID evidence before delegating to the existing Startup adapter. Changed evidence
fails as `WEB_STARTUP_OBSERVATION_CHANGED`. Reusing an interaction for another
action or fingerprint fails as `WEB_STARTUP_INTENT_CONFLICT`.

Concurrent copies share one in-flight action, and the first settled verified
result or exact diagnostic is retained for replay. Therefore an ambiguous HTTP
response cannot invoke another platform action or retry under changed ownership.
Success is returned only after the adapter verifies that the resulting service
PID owns a ready Queue. The console listener remains attached while the Queue
restarts, shows bounded progress without optimistic readiness, then refreshes
System from new production observations. Start, Restart, and Stop edit neither Host configuration nor durable Queue
state. Stop is a separate reversible installed-service action available only for
a matching installed adapter-owned Queue with a responding Queue preflight. It
uses bounded active-Attempt and Execution-hold pages, pauses new admission only
after a blocker-free check, never Cancels work, disables and stops or unloads the
service, verifies persistent stopped state, and retains the manifest for explicit
later Start. Partial or post-stop evidence remains unverified with exact bounded
recovery. Remove integration is a separate
Dangerous administration action available only for a matching installed,
adapter-owned Queue with a responding Queue preflight. It uses existing bounded
active-Attempt pages and admission pause, never Cancels work, distinguishes
unchanged, partial, and removed platform outcomes, and retains the first settled
result against transport replay. Confirmation names the exact integration and
states that Host configuration, Jobs, Schedules, artifacts, and history remain.
Stop remains visually and semantically distinct from Remove integration and Job
Cancellation.

Recent Dashboard rows come from one `job list` page capped at six and never
inspect each row. The Jobs destination requests pages of 25 by default and caps
browser-requested pages at 100, below the Queue protocol's 200-record maximum.
It forwards only the existing exact public-state OR set, exact case-sensitive
Label, exact captured Concurrency key, effective limit, and server-issued opaque
cursor to production `job list`. Unknown or repeated browser query fields fail
closed. Ordering, live page membership, continuation binding, and canonical
compact summaries remain Queue-owned.

Selecting one stable Job identity performs one production `job inspect`. The
read-only detail presents the captured Definition and canonical Trigger input
plus immutable Job and Definition revision hashes, complete supported Attempt
and recovery history, mechanical outcome diagnostics, bounded stdout and stderr
previews, and optional Result references. Rows lead with Label
or `(unnamed)`, public state, relative age with exact time available, concise
latest outcome, and a lifecycle-valid next-action description. Complete Job,
Definition, Schedule-origin, Attempt, artifact, revision, timestamp, diagnostic,
and pagination evidence remains escaped, inspectable, and copyable under native
progressive disclosure. The gateway adds no per-row inspection or raw protocol
proxy.

For a selected terminal `failed` Job with no automatic progress, **Retry this
execution** opens a guarded Manual Retry confirmation. For a selected terminal
`unknown` Job, the same choice explains possible duplicate effects and requires
the Queue's exact acknowledgement. It adds one Attempt from the immutable Job
snapshot without resetting automatic Retry, Triggering the current Definition,
or rewriting prior outcomes. One browser interaction identity is used as the
Recovery key and retained across transport replay; a deliberate new recovery
creates a new identity.

An `unknown` Job with an active Execution hold separately offers **Release the
hold**. Confirmation requires the same exact duplicate-effect acknowledgement,
starts no Attempt, and leaves the Job and prior Attempt permanently `unknown`.
After either effect, the selected detail refreshes complete supported Attempt,
Manual Retry, and hold evidence. Active, automatically progressing, succeeded,
and cancelled Jobs show their lifecycle-valid alternative instead of impossible
recovery controls. Schedule overlap, active Attempt, automatic progress, prior
Recovery conflict, and invalid-state rejection preserve the Queue's exact code,
evidence, and next action under progressive disclosure.

For a selected Job in `queued`, `retry_wait`, or `running`, **Cancel Job** opens
one guarded confirmation bound to the complete stable Job identity. The action
is absent for other states. Confirmation explains that a waiting Job becomes
`cancelled` immediately without an Attempt, while active work first records
`cancel_requested`, asks the matching supervisor for graceful and possibly
forced process-tree termination, and becomes `cancelled` only after confirmation.
It warns before submission that Cancellation does not roll back completed,
filesystem, network, remote, escaped, or other external effects.

The browser sends one JSON-only closed-shape intent containing `jobId` and a
high-entropy `interactionId` to a same-origin session-authorized mutation
resource. The gateway binds the first valid use of that interaction identity to
that Job before Queue contact and rejects reuse for another Job. A lost response
can therefore retry the same intent; production `job cancel` remains the sole
Queue effect and repeated accepted Cancellation returns its canonical
idempotent result. Exact Host, Origin, same-site, session, method, media-type,
body-shape, and size checks fail before Queue contact. This is a task intent, not
a raw Queue-protocol proxy.

The mutation response carries the exact Queue Cancellation result and a fresh
production `job inspect`. Waiting Cancellation refreshes directly to terminal
evidence. Active Cancellation refreshes the selected detail until canonical
confirmed Cancellation, natural completion, late request, timeout,
superseding resource failure, or uncertain termination evidence appears; Queue
daemon loss ends that refresh explicitly. Rejection and terminal races preserve
the selected Job and return the exact Queue diagnostic plus refreshed inspection
when available. Complete interaction, Job, Cancellation request, Attempt,
diagnostic-code, signal, outcome, and timestamp evidence stays copyable under
progressive disclosure.

From one selected Job detail, **Start observation** begins one explicit browser
Output observation. Its first production `job inspect` fixes the journey: the
highest Attempt then visible starts at byte zero, older Attempts are skipped, and
later eligible Attempts are followed in Attempt order while the Job remains
nonterminal. Starting before claim waits for the first Attempt. Stdout and stderr
use independent byte cursors and independently scrollable, keyboard-focusable
panes; their side-by-side position makes no cross-stream ordering claim.

The gateway composes this observation only from production `job inspect` and
ordinary bounded `output read` operations. Every Queue read remains capped at
65,536 bytes. Same-origin Server-Sent Event chunks preserve the Job, Attempt,
artifact, stream, exclusive byte range, observed endpoint, and lossless `utf8`
or `base64` payload tag. The HTTP response honors browser sink backpressure
before advancing that stream cursor. Stopping or disconnecting the browser
closes that observation without changing Queue work and without retaining an
unbounded gateway message queue.

The browser inserts payloads only through text nodes. UTF-8 control, terminal,
and bidirectional formatting characters are visibly escaped; Base64 bytes are
labeled and never decoded into markup. Each pane bounds retained rendered text,
identifies when older presentation was removed, and keeps current Attempt,
byte cursor, artifact identity, range, encoding, and terminal evidence under
progressive disclosure. This presentation bound does not change the Queue
artifact or the exact bytes already transported.

A succeeded, final failed, or cancelled Job reports browser observation
completion only after all observed proven terminal totals drain. Its terminal
frame carries the frozen final Job inspection plus each observed Attempt's
independent cursor and proven terminal total, so the selected lifecycle,
Attempt history, and progressive technical evidence refresh together without
including a later Manual Retry. An unresolved `unknown` drains its current
snapshots and ends explicitly with
`OUTPUT_FOLLOW_INCOMPLETE`; it never claims complete Output. Queue daemon loss
ends explicitly and is not automatically reconnected. A Manual Retry accepted
after terminal observation requires **Start new observation**, whose own first
inspection selects the then-latest Attempt. Observation success remains
independent of Job outcome.

The Dashboard also requests one canonical Schedule page capped at six. The
read-only **Schedules** destination requests pages of 25 and caps a
browser-requested page at 100. Its closed query forwards only exact canonical
`enabled`, `disabled`, or `completed` status sets, one exact case-sensitive
Label, the effective limit, and the server-issued opaque cursor to production
`schedule list`. Archived Schedules remain outside normal discovery, duplicate
Labels retain every stable identity, and changed filter continuation fails under
the Queue cursor contract. Rows use the canonical summary's Label, status,
Definition identity, exact `at` or `cron`, time zone, Late policy, and one-time
completion Occurrence and Job links. They contain no Trigger input or interpreted
command and issue no per-row inspection.

Selecting one stable Schedule identity performs one production `schedule
inspect`, followed by one production `definition inspect` for that Schedule's
Definition. The browser race-fences list and selected-detail responses. Detail
shows the selected immutable Schedule revision, complete Trigger input, available
one-time completion Occurrence evidence, and the Definition's observed fixed
command and revision. A direct complete identity can inspect an archived
Schedule omitted from normal discovery. Complete identities, revisions,
timestamps, Trigger input, Occurrence links, continuation, and raw selected
evidence remain escaped and copyable under progressive disclosure.

Schedule rows and detail explicitly describe status as future Occurrence
administration. A Job already accepted by the Queue keeps its immutable snapshot
and requires separate Job administration. The route adds only the guided Schedule apply and explicit post-apply enable
sequence described below. It has no unrelated lifecycle control,
wrapper-specific interpretation, speculative next-fire calculation, raw protocol
proxy, or private-state read. Recurring inspection honestly reports that the
supported Schedule inspection has no one-time completion link rather than
inventing Occurrence history.

### Create or revise a Schedule in the browser

**Create a Schedule** opens one guided form for stable identity and base revision,
an enabled Definition identity, exact raw JSON Trigger input, optional Label,
explicit IANA time zone, Late policy, and one timing mode. **Revise this current
Schedule** prefills the selected current immutable revision. Exact one-time
instants retain the Queue's explicit-offset and whole-minute requirements.
Recurring timing accepts only the Queue's numeric five-field cron syntax. The
strict relative convenience accepts one positive decimal delay plus minutes,
hours, or days; the gateway converts it once, rounds upward to the first exact
UTC whole-minute instant that is not early, exposes that instant in the result,
and sends only the canonical `at` value to the Queue. Natural-language dates and
browser next-fire prediction remain unsupported.

The Trigger editor is one exact JSON document. The gateway rejects malformed or
duplicate-field JSON and otherwise passes the parsed value unchanged to
production `schedule apply`; Definition schema validation, canonical byte limits,
Label validation, time-zone recognition, cron canonicalization, and immutable
Schedule rules remain Queue-owned. Rejection preserves every field and presents
the exact path, code, diagnostic, and repair action beside the relevant field and
under copyable progressive evidence.

Creation omits Schedule identity and base revision and returns one disabled stable
identity at revision 1. Revision carries both current identity and base. Identical
content converges without another revision; a current-base difference appends one
immutable revision; stale different content fails without mutation, input loss,
or automatic rebase. One browser interaction binds the complete editor and
explicit enable choice before Queue contact. Exact transport replay retains its
resolved relative instant and successful creation apply result; identified replay
uses ordinary Queue convergence. Changed content or enable choice requires a new
interaction.

**After apply succeeds, separately enable future Occurrences** is an explicit
choice shown before submission. The gateway always completes production
`schedule apply` first, then and only then calls production `schedule enable`.
Success reports both actions. If enablement fails because the Definition is no
longer enabled, Trigger input is incompatible or too large, the Queue is
recovering, or another exact Queue check rejects it, the response is durable
partial success: it reports the applied disabled Schedule identity and revision,
exact enable diagnostic, and repair action. It never deletes the Schedule,
rewrites the revision, claims rollback, or silently substitutes another request.
Lifecycle administration after this explicit enable sequence remains separate.

After one stable Schedule identity is inspected, the console exposes only the
production lifecycle actions admitted by the authoritative current status:
`enable` and `archive` for disabled, `disable` and `archive` for enabled,
`restore` for archived, and none for completed. One closed JSON intent carries
only the complete Schedule identity, action, and browser interaction UUID.
Labels and list positions never select effects. Strict session, Host, Origin,
same-site, method, and media-type checks reject unauthorized requests before
Queue contact.

The gateway binds an interaction to its first identity and action, shares an
in-flight request, and retains the first successful lifecycle result for exact
transport replay. A deliberate new interaction receives the Queue's normal
stable no-op when the target status already applies. After success or rejection,
it refreshes production `schedule inspect` and the referenced `definition
inspect`; if replayed lifecycle evidence differs from a concurrent current
status, both are returned explicitly. Queue unavailability preserves the
interaction for unchanged retry rather than claiming rollback.

Enablement preserves `SCHEDULE_DEFINITION_NOT_ENABLED`,
`SCHEDULE_TRIGGER_INPUT_TOO_LARGE`, and
`SCHEDULE_TRIGGER_INPUT_INVALID` diagnostics with every bounded finding, exact
path, evidence, and repair action before effects. Disable and archive affect
only future Occurrences. Confirmation explicitly states that accepted Jobs and
Execution holds continue unchanged, separate Job Cancellation is required when
intended, and neither action rolls back completed or external effects. Archive
preserves stable identity, revisions, Occurrences, Jobs, and direct inspection;
restore always returns disabled. Completed one-time evidence remains inspectable
without lifecycle controls.

The Advanced Job Definitions destination composes only production `definition
list`, `definition inspect`, `definition revisions`, `definition readiness`,
`definition schedule references`, and `definition export` reads. Discovery requests 25 identities by default and caps
browser-requested pages at 100, below the protocol maximum. Each summary adds
the current executable, host-readiness result and finding count, checked instant,
and repair or inspection action to its stable identity, status, revision, and
updated instant. Protocol pages shorten before the frame bound and continue from
the last returned identity. The browser follows opaque Queue continuation without
client sorting, and direct inspection by complete stable identity remains available
for archived Definitions omitted from normal discovery.

Selecting the current or one historical immutable revision returns its complete
fixed command, Trigger input schema, resource limits, Retry policy, optional
Execution timeout, optional Concurrency key, current administrative status,
exact identity, and revision. Readiness and revision history remain independently
bounded. Readiness continuation preserves exact diagnostic paths and actions and
forwards Queue-issued source-bound cursors, so changed host or Definition evidence
fails as `PROTOCOL_CURSOR_STALE`. The additive read-only `definition schedule references` operation selects one
Definition revision and returns current Schedule references in deterministic
Schedule-identity and finding-path order. A compatible Schedule contributes one
reference entry; an incompatible Schedule contributes one entry for every exact
bounded diagnostic finding. Each entry carries the complete Schedule identity,
current revision and status, whether enabled transition protection is active,
compatibility and finding counts, and the exact diagnostic code, path, schema
path, evidence, and repair action when present. Pages are count- and protocol-frame
bounded. Their opaque cursor binds the Definition identity, selected revision,
effective limit, offset, and complete Definition/Schedule-source fingerprint;
changed current Schedule reference, revision, status, or input fails as
`PROTOCOL_CURSOR_STALE` rather than mixing evaluations. The gateway never probes
reference evidence by attempting a mutation or predicts later host drift.

Export downloads only the selected revision's portable Definition apply payload,
without local Definition identity, base revision, SQLite, files, paths discovered
outside the document, or runtime evidence. The page also previews that raw
portable document as untrusted text.

The same Advanced destination provides one sectioned Definition editor over
production `definition apply`. Its closed browser intent contains one interaction
identity, the complete validated ordinary apply document, and only an optional
Queue-issued protection cursor. Every supported command, literal argument,
working-directory, self-contained Trigger schema, resource-limit, Retry,
optional timeout, optional Concurrency-key, stable-identity, and base-revision
field is explicit; there is no shell text, custom environment, external schema,
or hidden Definition default. A new document returns one disabled stable identity
at revision 1. Identified identical content converges, a current-base difference
appends one immutable revision, and a stale difference fails without mutation or
automatic rebase.

The gateway binds the interaction identity to the complete canonical document
before Queue contact. It retains a successful creation result for ambiguous HTTP
replay, while identified replay retains the same document and uses ordinary
Queue convergence. Reusing an interaction for changed content fails as
`WEB_DEFINITION_APPLY_INTENT_CONFLICT`; a deliberate change receives a new
identity. Enabled readiness and enabled-Schedule compatibility remain Queue-owned
pre-mutation checks. Their bounded `readiness` or `protection` pages, exact paths,
codes, evidence, repair actions, and continuation stay visible beside the
relevant fields and under raw progressive evidence. Protection continuation
replays the same document, interaction, limit, and Queue cursor. Local validation,
readiness, compatibility, stale-base, and daemon failures preserve every form
value. Successful apply refreshes canonical inspection and immutable history.
The editor creates no second live configuration source and does not combine an
apply with a lifecycle transition.

A selected Definition separately exposes only the action admitted by its current
administrative status: **Allow future Triggers** and **Archive from discovery**
while disabled, **Prevent future Triggers** and Archive while enabled, or
**Restore as disabled** while archived. Immutable revision selection does not
change the complete stable identity targeted by the action. Every action opens a
native guarded confirmation
that shows the complete stable Definition identity and explains the boundary
between future Trigger admission and already accepted Jobs. Definition status
never Cancels or rewrites an accepted Job.

The browser submits one JSON-only closed-shape intent containing one interaction
identity, complete Definition identity, and exact `enable`, `disable`, `archive`,
or `restore` action. Archive additionally carries the fixed effective finding
limit of 25 and, only for continuation, the Queue-issued cursor. The gateway
binds the interaction before Queue contact to its first action, Definition
identity, and archive limit. Concurrent copies share one in-flight Queue request,
and the first successful lifecycle result is retained for every later transport
replay, so an intervening status change cannot make the same interaction perform
a second transition. A changed target, action, or limit fails as
`WEB_DEFINITION_LIFECYCLE_INTENT_CONFLICT`. A deliberate new interaction against
the requested status receives the Queue's ordinary stable no-op. The gateway
composes only production `definition enable`, `definition disable`, `definition
archive`, or `definition restore`; it is not a raw protocol proxy.

Enable freshly checks the current revision's readiness. `DEFINITION_NOT_READY`
keeps status disabled and presents every finding on the bounded page with exact
path and repair action; the selected Definition's ordinary readiness continuation
remains available for later pages. Disable prevents future manual and
Schedule-produced Triggers only. Archive removes normal discovery while
preserving identity, revisions, history, direct inspection, references, and
accepted Jobs. Every enabled Schedule reference rejects archive atomically as
`DEFINITION_IN_USE`; **Next archive blockers** repeats the same interaction,
action, identity, effective limit, and Queue cursor until the bounded diagnostic
is complete. No Schedule is changed. Restore returns archived state to disabled
without readiness or hidden enablement.

Every actual transition, retained replay, and stable no-op returns the exact
Queue lifecycle result plus a fresh canonical Definition projection. Rejection
returns the exact Queue diagnostic and, when still inspectable, refreshed
canonical status, readiness, references, revisions, and export evidence. When a
concurrent later transition makes refreshed status differ from the retained
lifecycle result, the response carries both statuses and the browser explicitly
leads with the refreshed current controls rather than announcing stale success.
No result is presented as fabricated rollback, Job Cancellation, or a generic
browser error. If the transition succeeds but the subsequent refresh becomes
unavailable, the exact lifecycle result remains successful and the separate
refresh diagnostic is reported honestly.

`QUEUE_DAEMON_UNAVAILABLE` renders explicit unavailable live evidence while the
web listener and loading shell remain attached. Previously known evidence is
stale rather than unavailable when a later watch disconnects. The adapter never
reads SQLite, artifacts, runtime
entries, locks, logs, or processes to reconstruct Queue state. It exposes only
the selected identity-bound Schedule lifecycle route, the editor's explicit
post-apply enable sequence, Quick Run, and the closed observation-fenced System
Start/Restart/Stop/Remove-integration intent described above; it has no standalone
Output, Host-configuration, raw protocol, or platform-command route. The selected-Job Cancellation,
recovery, and Output resources are narrowed task
presentations over existing production Queue operations, not raw protocol
proxies or new Queue operations. Browser
observations use request-scoped disconnect handling and do not install another
set of process-wide signal handlers per tab.

### Quick Run one structured command

The primary **Run** lane accepts one closed same-origin browser intent containing
an interaction UUID, target executable, literal `argv` array, absolute `cwd`,
optional UTF-8 `stdin`, optional Label, and optional fixed Concurrency key.
Unknown fields—including environment, Secret, `.env`, PTY, interactive, binary,
or application-specific forwarding fields—are rejected before Queue contact.
There is no shell expression, shell synthesis, or executable-name denylist.

Quick Run composes only ordinary protocol operations. It traverses bounded
`definition list` pages and inspects ordinary active Definitions. A candidate
matches only when its fixed payload carries the reserved
`omqueue:managed-quick-run:v1` marker and its optional Concurrency key matches
exactly. The installed launcher path is not identity. No SQLite, sidecar,
registry, artifact, runtime file, or arbitrary metadata is read.

No match creates one disabled ordinary Definition and repeats discovery before
any enable or Trigger. One match is reused. Multiple observed matches fail as
`QUICK_RUN_MANAGED_DEFINITION_AMBIGUOUS` with every identity and an exact action
to archive all but one or remove the marker through ordinary revision; the
console never merges or deletes candidates. Discovery is not an atomic
cross-process uniqueness guarantee. A competitor created after another console
selected its identity may coexist with that one completed interaction; later
discovery refuses.

The desired managed payload fixes the packaged launcher, closed Trigger schema,
1 MiB Trigger input, 64 MiB Attempt Output, 16 MiB Result, `maxAttempts: 1`, no
Execution timeout, and the exact optional Concurrency key. Marker-preserving
path, package, or payload drift is revised once using the observed current base;
`DEFINITION_REVISION_CONFLICT` is not retried. Archived and marker-removed
Definitions remain untouched. The gateway requests readiness and enables a
disabled selected Definition. A lower Host ceiling retains the existing
`DEFINITION_NOT_READY` response and no Job is created.

The packaged launcher receives canonical JSON with exactly `executable`, `argv`,
absolute `cwd`, and optional UTF-8 `stdin`, reconstructs exactly the existing
canonical Command environment fields, and directly spawns the target. It does
not inherit other launcher environment entries. The browser warns that standard
input is durable Queue data unsuitable for Secrets.

One deliberate browser interaction is also the manual Trigger Idempotency key
for an immediate run. Exact transport replay returns the same Job; changed
content conflicts, and a new deliberate run requires a new interaction. Success
returns the Job identity and initial state without waiting.

The same closed intent may instead carry exact ISO, strict positive relative, or
numeric five-field cron timing plus an explicit IANA time zone, Late policy, and
post-apply enable choice. Relative timing is resolved once under the interaction,
rounded upward to a future whole-minute UTC instant, and returned by the narrowed
`quick-run-preview` intent before Queue effects. The gateway applies one ordinary
Schedule targeting the stable managed Definition identity and passes the launcher
Trigger input unchanged. It then explicitly enables only when requested.

The interaction retains the first Schedule apply and enable result. Exact
transport replay therefore cannot create another Schedule identity or immutable
revision. A deterministic enablement rejection is successful durable apply with
a disabled Schedule identity/revision plus the exact Queue diagnostic and next
action; the gateway never rolls it back or replaces it with generic failure. An
unavailable or otherwise ambiguous enable response remains an unavailable request
rather than claiming disabled state; exact interaction replay resolves the
Queue's idempotent current result. Finite repeated one-time batches and unknown
scheduling fields are rejected before Queue contact. The response keeps complete
Schedule and managed Definition identities,
immutable/current revision evidence, status, readiness, fixed limits, Retry,
timeout, Concurrency key, canonical timing, and diagnostics inspectable.

### Trigger an enabled Definition from Run

The **Run** destination also provides one explicit Advanced **Trigger
Definition** lane. It discovers stable enabled Definition identities through
bounded production `definition list` pages and follows only their Queue-issued
opaque continuation. A canonical page may contain no enabled rows while still
having another page; the browser reports that state and allows continuation. A
Definition disabled after selection remains a normal Queue race and is rejected
without a Job. Labels and row positions never select effects.

The form accepts exactly one JSON Trigger input document and one optional Job
Label. The gateway parses the document as strict unambiguous JSON, including
rejecting duplicate object fields, but does not trim, normalize, default,
coerce, remove, or rewrite the editor text. It sends the resulting exact JSON
value and exact Label presence or value only through the production manual
`trigger` operation. The Definition's fixed executable, literal arguments,
working directory, and other immutable execution controls cannot be edited from
this lane. There is no shell field or arbitrary Queue-protocol forwarding.

One deliberate browser submission creates one random interaction identity. The
gateway binds that identity, before Queue contact, to the first complete stable
Definition identity, exact JSON document text, and exact Label absence or value. It uses
the same identity as the production Trigger Idempotency key for every exact
transport retry and every Queue-issued validation continuation. Exact replay
therefore returns the original Job even after a later Definition revision. A
changed Definition, input, or Label under that interaction returns
`IDEMPOTENCY_CONFLICT` and creates no Job; the browser never silently mints a
replacement key. **Start a new Trigger** explicitly ends that browser
interaction while preserving the current form values for deliberate new work.
Rejected validation, oversized input, disabled races, Startup recovery, and
Queue unavailability retain the existing interaction for exact retry.

The gateway fixes the effective validation finding limit at 25. Every
`TRIGGER_INPUT_INVALID` page retains complete summary counts, exact bounded
input and schema paths, keywords, codes, evidence, cursor, and next action.
**Next validation findings** repeats the same request, Label, Definition,
interaction identity, limit, and Queue cursor. The browser accumulates and
highlights every returned path beside the unchanged JSON editor and preserves
all pages as escaped, copyable technical evidence. Malformed JSON, invalid
Labels, input limits, stale validation sources, and Idempotency conflicts retain
their exact Queue diagnostics rather than becoming generic form errors.

Successful submission returns the durable compact Job immediately, including
its stable Job and Definition identities, captured immutable Definition
revision, initial `queued` state, exact timestamps, optional Label, Trigger-input
bytes and digest, and Definition snapshot digest. The gateway and browser do not
wait for Dispatch, Attempt start, or execution completion. Complete interaction,
Idempotency, validation, revision, diagnostic, and Job evidence remains under
progressive disclosure.

The mutation uses one closed JSON-only same-origin browser shape containing only
the interaction identity, stable Definition identity, exact JSON document text,
optional Label, and optional Queue-issued validation cursor. Session, exact
Host, Origin, same-site, method, media-type, shape, and 2 MiB body checks all
run before Queue contact. Unauthorized, cross-origin, malformed, unknown-field,
and arbitrary-operation requests fail without consuming an Idempotency identity
or creating a Job.

## Startup database migration gate

After acquiring installation ownership and loading Host configuration, the daemon
opens the owner-private (`0600`) durable SQLite database at
`<state-root>/queue.sqlite3` through one forward-only migration gate. The gate
completes before stale-socket handling or
listening, so no Queue-protocol request can be served against an unmigrated
database. SQLite and migration files remain internal Queue state rather than a
client interface.

The current schema version is 27 and the oldest supported existing baseline is
version 1. A new or empty Queue database is initialized through the ordered
version 0-to-1, 1-to-2, 2-to-3, 3-to-4, 4-to-5, 5-to-6, 6-to-7, 7-to-8,
8-to-9, 9-to-10, 10-to-11, 11-to-12, 12-to-13, 13-to-14, 14-to-15, 15-to-16,
16-to-17, 17-to-18, 18-to-19, 19-to-20, 20-to-21, 21-to-22, 22-to-23,
23-to-24, 24-to-25, 25-to-26, and 26-to-27 steps. Existing supported databases
are upgraded to version 27 in one transaction and gain
immutable Definition revisions,
durable `disabled`/`enabled`/`archived` lifecycle, queued Job snapshots,
installation-wide Trigger Idempotency bindings, indexed Queue-event catch-up
retention, immutable Attempt outcomes, fenced Output metadata, and optional
opaque Result references. Existing version 3 Definitions become `disabled` without rewriting their revisions or
appending lifecycle events. The 4-to-5 step preserves populated Definition and
Queue-event history while adding empty Job and Idempotency state. The 5-to-6
step preserves all Definitions, revisions, Jobs, Idempotency bindings, and
events while making every existing Definition unarchived with its prior
`disabled` or `enabled` status. The 6-to-7 step preserves those records while
adding the retention index and preventing Queue event updates. The 7-to-8 step
preserves them while adding empty Attempt history and its immutability
constraints. The 8-to-9 step preserves Attempt identities and outcomes while
assigning separate stable stdout and stderr artifact identities; pre-Output
Attempts retain zero-byte legacy artifacts, while newly claimed Attempts
require ownership-fenced terminal byte metadata. The 9-to-10 step preserves
Attempt identities, outcomes, Output metadata, Jobs, Definitions, and Queue
events while recording a normal absent Result for prior terminal Attempts; new
Attempts receive ownership-fenced optional Result metadata. The 10-to-11 step
preserves Attempt identities, outcomes, artifact metadata, Jobs, Definitions,
and Queue events while admitting immutable `OUTPUT_LIMIT_EXCEEDED` and
`RESULT_LIMIT_EXCEEDED` outcomes. The 11-to-12 step preserves all prior state
while adding Queue-daemon-owned Attempt lease-heartbeat evidence. The 12-to-13
step preserves all prior state while adding immutable unknown-outcome evidence,
non-expiring Execution holds with captured Job, Definition revision, and
Concurrency-key associations, and immutable late Terminal-packet evidence. The
13-to-14 step preserves all prior state while adding empty stable Schedule
identities, immutable Schedule revisions, administrative lifecycle, and
Schedule references on Queue events. The 14-to-15 step preserves those records
while adding immutable one-time Occurrences, completed Schedule links, and
Schedule origin references on Jobs and Queue events. The 15-to-16 step preserves populated Occurrences while adding their immutable
local calendar minute and a unique Schedule/local-minute/time-zone identity for
recurring DST decisions. The 16-to-17 step preserves all structured history and
Idempotency bindings while adding durable artifact expiry and compact retained
size and digest metadata. Startup derives that metadata for existing attached
late Terminal evidence before serving inspection. The 17-to-18 step preserves all prior state while adding ownership-fenced
active Cancellation requests and immutable Cancellation outcomes. The 18-to-19
step preserves populated structured history while adding ownership-fenced,
durable optional Execution-timeout intent and immutable timeout resolution;
active predecessor Attempts recover timeout timing from their immutable Job
snapshots. The 19-to-20 step preserves populated version-19 Jobs, Attempts,
Definitions, Schedules, Idempotency bindings, and Queue events while adding
empty durable automatic-Retry eligibility and backoff history. The 20-to-21
step preserves populated version-20 structured history while adding empty
durable waiting-Job Cancellation evidence. The 21-to-22 step preserves
populated version-21 structured history while adding empty durable Manual Retry
bindings and reserved Attempt identities. The 22-to-23 step preserves populated
Schedule, Occurrence, Job, and event history while adding durable accounting
frontiers. On the first version-23 startup, each enabled recurring Schedule
establishes its frontier at the current calendar minute: older pre-version-23
instants are not accounted and create no upgrade-time Job, while a matching
current on-time minute remains eligible. The 23-to-24 step preserves populated
Schedule, Occurrence, Job, Execution-hold, and Queue-event history while
admitting immutable `overlap_skipped` Occurrences with direct blocking Job
state and optional unresolved Execution-hold identity. The 24-to-25 step adds
nullable Label storage to immutable Schedule revisions. Every existing revision
remains unlabeled through SQL `NULL`; the migration rewrites neither its content
hash nor its timing, lifecycle, Occurrence, Job, or Queue-event history. The
25-to-26 step adds nullable immutable Label storage to Jobs. Existing Jobs and
Trigger Idempotency bindings remain unlabeled through SQL `NULL`; no Job
snapshot, binding, lifecycle state, Attempt, or Queue event is rewritten. The 26-to-27
step preserves all prior unknown outcomes and Execution holds while adding
nullable immutable `host_reboot` local-termination evidence; prior outcomes
remain null and conservatively fenced. A database already at version 27 is
opened idempotently without another migration or backup.

Before upgrading an existing supported older database, OMQueue uses SQLite's
online backup mechanism to create one consistent owner-private snapshot at
`<state-root>/queue.pre-migration.sqlite3`. Atomic replacement of that fixed
path retains only the newest pre-migration backup. Startup removes private
partial backup files left by an interrupted backup before retrying the supported
upgrade. A failed migration rolls back its complete transaction, retains the
newly created pre-migration backup, releases daemon ownership, and does not open
the protocol socket. After an abrupt interruption, the next startup first lets
SQLite recover the rollback journal, then retries the supported upgrade.

A schema newer than version 27 fails before backup rotation, writable database
open, migration, or socket handling. `QUEUE_DATABASE_SCHEMA_NEWER` reports the
observed and supported versions and directs the operator to install a daemon
that supports the observed version; OMQueue never auto-downgrades. Other startup
gate diagnostics include `QUEUE_DATABASE_BACKUP_FAILED`,
`QUEUE_DATABASE_MIGRATION_FAILED`, `QUEUE_DATABASE_OPEN_FAILED`, and
`QUEUE_DATABASE_SCHEMA_UNSUPPORTED`. `daemon run --json` emits these in the
same stable error envelope used by other attached-daemon startup failures.

## Installation ownership and private socket

The protocol is available only through `queue.sock` in the private Queue runtime
root:

- `${XDG_RUNTIME_DIR}/omqueue/queue.sock` when the XDG runtime directory passes
  the owner and mode checks; or
- `<state-root>/run/queue.sock` otherwise.

The runtime root is mode `0700` and the Unix-domain socket is mode `0600`. There
is no TCP listener and no same-user OMQueue token. Admission comes from the
owner-only socket; any external gateway owns its own authentication and
operation narrowing.

Installation ownership is anchored at `<state-root>/run/daemon.lock`, even when
the protocol socket uses `XDG_RUNTIME_DIR`. This one state-root identity prevents
a changed or temporarily unavailable runtime-directory environment from
creating a second owner for the same Queue installation.

Ownership records a random owner ID, PID, exact daemon start instant, and
operating-system process-start identity. A competing startup checks both the PID
and that process-start identity before loading disk configuration, so PID reuse
is not treated as the recorded daemon and configuration drift cannot hide a live
owner. A stale socket is removed only after the new startup has serialized
ownership takeover and proved the recorded identity dead. A socket without
verified prior ownership is left untouched with `SOCKET_OWNERSHIP_UNVERIFIED`;
a failed connection alone never authorizes removal.

## Ordinary version 1 requests

An ordinary connection carries exactly one UTF-8 NDJSON request and one
response. The client writes one newline-terminated JSON object and then
half-closes its write side. The daemon waits for that EOF before dispatch, so any
bytes after the first newline are rejected as `PROTOCOL_EXTRA_REQUEST` rather
than being pipelined. It writes one newline-terminated response and closes the
connection.

The JSON bytes before the newline may be at most 2 MiB (2,097,152 bytes). The
server bounds memory while reading and rejects a larger frame as
`PROTOCOL_FRAME_TOO_LARGE`. Invalid UTF-8, JSON, duplicate fields, missing
newline, and invalid request shapes receive stable diagnostics before operation
dispatch.

Every request has an integer `protocolVersion`. Version 1 ordinary requests
support `status`, comprehensive read-only `check`, the internal paginated
`startup removal preflight` and `startup removal cancel` used by `startup
remove`, plus `startup stop preflight` and `startup stop cancel` used by
`startup stop`, manual `trigger`, `job
list`, `job inspect`, `job cancel`, `job retry`,
`job execution-hold release`,
`output read`, `event catch-up`, and the
Definition operations `definition apply`, `definition enable`, `definition
disable`, `definition archive`, `definition restore`, `definition inspect`,
`definition list`, `definition revisions`, `definition readiness`, `definition
schedule references`, and `definition export`, and the Schedule operations `schedule apply`, `schedule
enable`, `schedule disable`, `schedule archive`, `schedule restore`, `schedule
inspect`, `schedule list`, `schedule revisions`, and `schedule export`. `watch`
uses its own dedicated acknowledged stream on a
separate connection.

`startup stop preflight` follows the same owner, cursor, and admission-fence
rules while combining active Attempts and unresolved Execution holds into one
deterministic bounded blocker set. It pauses admission only when both counts are
zero. `startup stop cancel` resumes a still-running matching daemon after a
pre-stop platform failure. Neither operation Cancels work or releases a hold.

`startup removal preflight` is bound to the exact Queue daemon owner identity
and PID observed with the platform service. It returns active Attempt and Job
identities in deterministic pages defaulting to 50 and capped at 200; cursors
are bound to the owner, effective limit, and complete active-Attempt
fingerprint, so changed ownership fails as `STARTUP_DAEMON_CHANGED` and changed
blockers make continuation stale. A non-empty page makes no change. An empty
result synchronously pauses only new Attempt admission before replying, closing
the check-versus-stop race while supervisor recovery and active control remain
available. The platform adapter then stops the daemon. A failed control path
uses `startup removal cancel` to resume admission, and an abandoned preparation
resumes automatically after 30 seconds. Neither operation stops or cancels
Attempts, writes SQLite, inspects platform services, or authorizes durable-state
deletion. Both are rejected with `QUEUE_RECOVERING` until Startup recovery
completes.

`requestId` is optional; when present it is a non-empty string of at most 256
UTF-8 bytes. Responses echo every available valid request identity, including on
errors. Unsupported integer majors return `PROTOCOL_VERSION_UNSUPPORTED` with
the supported major and an upgrade action. Other operation names return
`PROTOCOL_OPERATION_UNSUPPORTED`.

A successful response has this envelope:

```json
{ "ok": true, "protocolVersion": 1, "requestId": "example-1", "result": {} }
```

A failed response has `ok: false` and an `error` containing a stable `code`,
concise `message`, bounded `evidence`, and exact `nextAction`. Definition
readiness failures also include a bounded `readiness` page with code counts,
findings, and continuation metadata.

## Inert Job Definition revisions, readiness, and enablement

Applying a Definition stores configuration only. Apply, inspect, list, revision
history, readiness checks, enablement, and export never create a Job or execute
the command. A new apply omits `definitionId` and `baseRevision`:

```json
{
  "protocolVersion": 1,
  "requestId": "definition-create-1",
  "operation": "definition apply",
  "definition": {
    "command": {
      "executable": "/usr/bin/example",
      "arguments": ["--mode", "batch"],
      "workingDirectory": "/srv/example"
    },
    "triggerInputSchema": {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "properties": {
        "subject": { "type": "string" }
      },
      "required": ["subject"]
    },
    "resourceLimits": {
      "triggerInputBytes": 1048576,
      "attemptOutputBytes": 67108864,
      "resultArtifactBytes": 16777216
    },
    "retryPolicy": { "maxAttempts": 1 },
    "executionTimeoutMs": 60000,
    "concurrencyKey": "example-resource"
  }
}
```

The command is always an executable plus an argument vector and working
directory, never shell text. `command.executable` and
`command.workingDirectory` accept ordinary path strings plus portable Path-root
references written as `@root-name` or `@root-name/subpath`. Direct absolute
paths remain valid. When a referenced root exists, OMQueue resolves that root to
its current target before applying the optional suffix; `..` components and
symlink destinations are therefore allowed and are never treated as containment
violations.

An object Trigger schema must declare Draft 2020-12, be valid against that
dialect, use only internal `$ref` and `$dynamicRef` targets, and omit Ajv's
nonstandard asynchronous `$async` extension. Boolean Draft 2020-12 schemas are
also valid. Every shown command, schema, resource-limit, and Retry field is
required; timeout and one literal Concurrency key are optional.

Creation returns a generated stable `definitionId` at revision 1 with durable
status `disabled`. An update sends that identity and `baseRevision` inside
`definition`. If its content is already identical to the current revision, apply
returns the current revision with `changed: false`, even when `baseRevision` is
stale. Different content with a stale base fails with
`DEFINITION_UPDATE_REJECTED` and no mutation. Different content with the current
base appends the next immutable revision. Applying content from an older
revision likewise appends a new revision rather than rewriting history.

A new or currently disabled Definition may store a structurally valid but
filesystem-unready revision. Resource limits are a compatibility boundary, not
portable staging: every new or updated Definition must keep each requested limit
at or below the daemon's loaded Host configuration ceiling. Updating an enabled
Definition additionally requires complete readiness for the candidate revision
at that instant. When that check fails, apply returns `DEFINITION_NOT_READY`
before evaluating Schedule compatibility, with no new identity or revision, no
status change, and no Queue event. After readiness succeeds, every enabled
Schedule whose current revision references the Definition is validated against
the candidate schema and the lower of the candidate Definition and loaded Host
Trigger-input byte ceilings. Any violation rejects the complete apply as
`SCHEDULE_INPUT_INCOMPATIBLE`; disabled and archived Schedules do not
participate. Identical-content convergence and stale-different-base rejection
still occur before these candidate checks. Each creating, revision-appending, or
successful enable transition atomically adds one Queue event; no-op and rejected
requests add none. Retained
events are available through `event catch-up`.

`definition inspect` and `definition export` accept a stable `definitionId` and
an optional positive `revision`; omission selects the current revision. Inspect
returns the selected immutable snapshot plus the Definition's current
`status` and `currentRevision`. Export returns the selected identity and
revision plus a portable `definition` document without installation-local
identity fields; its human CLI form can be passed to `definition apply` in
another Queue installation.

`definition list` lists non-archived stable identities in ascending identity
order together with each current revision and status, current fixed executable,
updated instant, and a current host-readiness summary with finding count, checked
instant, and next action. Pages shorten before the protocol frame bound and
continue from the last returned identity. Archiving therefore removes a Definition
from normal discovery; direct inspect, revision, readiness, and export operations
remain available by stable identity. `definition
revisions` also requires
`definitionId` and lists revision numbers in ascending order. Both accept an
optional `limit` and opaque `cursor`. The limit defaults to 50 and is capped at 200. A cursor is bound to its operation and the complete query, including the
Definition identity and effective limit; continue with the exact limit returned
in `nextAction`. Query mismatch fails explicitly. A partial result includes
`hasMore: true`, `nextCursor`, and a `nextAction` that contains the exact next
request fields. A complete result has `hasMore: false`, omits `nextCursor`, and
states that no further page is available.

`definition readiness` evaluates one selected revision against the daemon's
loaded Host configuration and current host filesystem state. It reports:

- `DEFINITION_EXECUTABLE_MISSING` when the executable cannot be found or used;
- `DEFINITION_WORKING_DIRECTORY_MISSING` when the resolved working directory is absent, not a directory, or inaccessible;
- `DEFINITION_PATH_ROOT_MISSING` when a referenced Path root is absent from the loaded Host configuration or its resolved target does not exist;
- `DEFINITION_PATH_EVIDENCE_TOO_LARGE` when a stored path cannot be copied exactly into a bounded finding, with a direct inspect-and-update action instead; and
- `DEFINITION_LIMIT_EXCEEDS_HOST` when a Definition limit is above the loaded Host configuration ceiling.

The readiness result is a Diagnostic page with `ready`, `checkedAt`, summary
counts by code and severity, bounded findings, `hasMore`, `nextCursor`, and an
exact `nextAction`. The page limit defaults to 50 findings and is capped at 200. A readiness cursor is also bound to the selected Definition revision and a
fingerprint of the evaluated host state; if the Definition or host findings
change between pages, continuation fails with `PROTOCOL_CURSOR_STALE` instead of
mixing evaluations.

`definition enable` requires the current revision to be ready at that instant.
A disabled ready Definition transitions atomically to `enabled` and appends one
Queue event. Repeating enable on an already enabled Definition returns
`changed: false`. Later host drift is reported through readiness and never
silently rewrites or disables the durable Definition state.

`definition disable` changes an enabled Definition to `disabled`, preventing all
future Triggers without cancelling or mutating accepted Jobs in any state.
`definition archive` changes either a disabled or enabled Definition to
`archived`, removes it from `definition list`, and preserves its stable identity,
immutable revisions, direct references, Jobs, and Queue history. An enabled
Schedule reference rejects archive atomically as `DEFINITION_IN_USE`; disabled
or archived Schedules do not block. `definition restore` changes an archived
Definition to `disabled`; it never enables the Definition or performs readiness
as a side effect. A later separate `definition
enable` performs the required fresh readiness check before future Triggers can
succeed. Repeating a completed lifecycle request returns `changed: false` and
appends no duplicate transition event. Each actual disable, archive, or restore
transition updates lifecycle state and appends exactly one Queue event in the
same SQLite transaction. There is no Definition or revision deletion operation.

The CLI exposes the same operations without a pager or TTY-dependent output:

```sh
omqueue definition apply definition.json [--limit 50] [--cursor <cursor>] [--json]
omqueue definition enable <definition-id> [--json]
omqueue definition disable <definition-id> [--json]
omqueue definition archive <definition-id> [--limit 50] [--cursor <cursor>] [--json]
omqueue definition restore <definition-id> [--json]
omqueue definition inspect <definition-id> [revision] [--json]
omqueue definition list [--limit 50] [--cursor <cursor>] [--json]
omqueue definition revisions <definition-id> [--limit 50] [--cursor <cursor>] [--json]
omqueue definition readiness <definition-id> [revision] [--limit 50] [--cursor <cursor>] [--json]
omqueue definition export <definition-id> [revision] [--json]
```

`DEFINITION_IN_USE` and `SCHEDULE_INPUT_INCOMPATIBLE` carry a Definition
protection Diagnostic page. Findings are ordered by Schedule identity and then
validation path, identify the Schedule and current Schedule revision plus the
Definition candidate revision, never copy raw Trigger input values, and give an
exact repair action. Pages default to 50 findings and 64 KiB, accept an effective
finding limit up to 200, and remain below the absolute 1 MiB diagnostic bound.
Partial pages expose `hasMore`, an opaque `nextCursor`, and an exact continuation
action. Continue by repeating the rejected apply or archive with the same
effective limit, cursor, and otherwise identical request. A query change returns
`PROTOCOL_CURSOR_MISMATCH`; changed Definition state or changed enabled current
Schedule references, revisions, or inputs returns `PROTOCOL_CURSOR_STALE`.
Every first or continuation rejection occurs inside the same SQLite transaction
and appends no revision, lifecycle transition, Job, or Queue event.

`definition disable` remains admission-only. It does not edit Schedule state or
revision history and does not mutate or cancel existing Jobs.

## Inert Schedule revisions and administration

Applying a Schedule stores only future scheduling configuration. It never
creates a Trigger, Job, Attempt, or Occurrence. A new apply omits `scheduleId`
and `baseRevision` and references an existing stable Definition identity:

```json
{
  "protocolVersion": 1,
  "requestId": "schedule-create-1",
  "operation": "schedule apply",
  "schedule": {
    "label": "Weekday example",
    "definitionId": "stable-definition-id",
    "triggerInput": { "subject": "example" },
    "timeZone": "America/Sao_Paulo",
    "cron": "0,30 9-17 * * 1-5",
    "latePolicy": "skip"
  }
}
```

Exactly one of `at` or `cron` is required. `at` is an ISO 8601 date-time with
an explicit `Z` or numeric UTC offset, aligned to a whole minute with zero
seconds and fractional seconds, and stored and returned as an exact UTC instant.
`cron` is a numeric five-field minute-resolution rule supporting
wildcards, lists, ranges, and steps. Field bounds are minute 0-59, hour 0-23,
day of month 1-31, month 1-12, and day of week 0-7; Sunday `7` canonicalizes to
`0`. Canonicalization preserves whether each day-of-month and day-of-week field
starts with a wildcard because traditional cron OR semantics distinguish that
marker from a restricted field selecting the same numeric set. Seconds, names,
aliases, natural language, and invalid descending ranges are rejected. The
runtime recognizes and canonicalizes the explicit IANA time
zone. `latePolicy` defaults canonically to `skip`; `fire_once` is the other
accepted value.

The optional top-level `label` records presentation text on that immutable
Schedule revision. When present it must be a nonblank well-formed Unicode string
without null bytes whose UTF-8 representation is at most 256 bytes. OMQueue
preserves accepted text exactly without trimming or Unicode normalization.
Explicit `null`, empty or whitespace-only text, malformed Unicode, null bytes,
and oversized text fail at `/label` before mutation as
`SCHEDULE_APPLY_INVALID`. Omit `label` to keep a Schedule unlabeled or to remove
the Label in a later revision. Unknown fields and unsupported forms use the same
bounded code with a path and correction action.

The CLI convenience operation `omqueue schedule edit <schedule-id>` composes
ordinary `schedule inspect` and `schedule apply`; it adds no protocol operation.
It accepts timing (`--at` or `--cron`), `--tz`, and `--label` or `--clear-label`,
preserving unmentioned values and supplying the inspected identity/base revision.
See [everyday Schedule editing](cli-guide.md#edit-an-existing-schedule). Existing
portable export intentionally omits local identity and is not an edit workflow.

Creation returns a stable `scheduleId` at immutable revision 1 with status
`disabled`. An update carries both `scheduleId` and `baseRevision`. Content
identical to the current canonical revision returns that current revision with
`changed: false`, including from a stale base. Stale different content fails as
`SCHEDULE_UPDATE_REJECTED` without mutation. Reverting content appends another
numbered revision. Label absence and exact supplied text participate in the
same canonical content and hash: changing or removing only the Label creates an
ordinary revision, exact replay converges, and stale different Label content
conflicts. Omitted `latePolicy` and explicit `skip`, equivalent time zone
identities, offset-equivalent instants, and semantically equal canonical cron
fields converge.

A new, disabled, or archived Schedule requires its referenced Definition to
exist but may stage Trigger input that the Definition does not currently accept,
or may reference a disabled or archived Definition. Enabling requires the
referenced current Definition to be enabled and the stored canonical Trigger
input to satisfy that revision's Trigger input schema and the lower of its and
the Host's Trigger-input byte ceilings. Different content applied to an enabled
Schedule performs those same checks atomically before appending its revision.
Failures use `SCHEDULE_DEFINITION_NOT_FOUND`,
`SCHEDULE_DEFINITION_NOT_ENABLED`, `SCHEDULE_TRIGGER_INPUT_TOO_LARGE`, or
`SCHEDULE_TRIGGER_INPUT_INVALID` and leave Schedule state and Queue events
unchanged.

`schedule disable` prevents only future Occurrences. `schedule archive` also
removes the identity from normal `schedule list` discovery while preserving
direct inspect, export, revisions, and history. `schedule restore` always
returns the identity as `disabled`; a later explicit enable performs current
compatibility checks. Repeating a completed lifecycle request is an idempotent
no-op. Every actual create, revision append, enable, disable, archive, or restore
transition appends exactly one Queue event in the same transaction. There is no
destructive Schedule deletion operation.

`schedule inspect` and `schedule export` select the current revision unless an
optional positive revision is supplied. Their structured forms preserve a
present Label exactly and omit `label` when absent. Human inspection renders
absence as `(unnamed)` and JSON-quotes and terminal-escapes supplied text, so a
literal Label cannot be confused with the fallback or inject terminal layout.
Export returns the canonical portable Schedule document without
installation-local apply identity fields. `schedule list` orders non-archived
stable identities by `scheduleId`. Every compact row retains `scheduleId`,
`currentRevision`, current `status`, `createdAt`, `updatedAt`, and the nullable
one-time `completion` links, and additively carries the current immutable
revision's present `label`, `definitionId`, `latePolicy`, `timeZone`, and exactly
one canonical timing field, `at` or `cron`. An absent Label is omitted. The row
excludes Trigger input, wrapper-specific command meaning, computed next-fire
predictions, and private state, so one list request provides routine generic
Schedule evidence without per-row inspection. Human list output renders absence
as `(unnamed)` and JSON-quotes and terminal-escapes a supplied Label; structured
output preserves a supplied Label and omits absence.

`schedule list` accepts an optional `status` string containing one exact
lowercase token or a comma-separated set. The normally discoverable tokens, in
canonical public order, are `enabled`, `disabled`, and `completed`; multiple
statuses use OR semantics, and duplicate or reordered tokens normalize to that
order before pagination. Whitespace, empty input or segments, leading or
trailing separators, case variants, `archived`, unknown tokens, and non-string
values fail as `PROTOCOL_REQUEST_INVALID` with the accepted tokens and repair
action. Archived Schedules remain excluded. A valid filter with no current
matches succeeds as an empty complete page.

The optional `label` accepts exactly one nonblank well-formed Unicode string
without null bytes and at most 256 UTF-8 bytes. It matches the current immutable
Schedule revision's Label exactly and case-sensitively, preserving the request
without trimming or Unicode normalization. Explicit `null`, blank text,
malformed Unicode, null bytes, oversized text, and non-string values fail as
`PROTOCOL_REQUEST_INVALID` with a correction action. Unlabeled Schedules do not
match; duplicate Labels return every matching stable Schedule identity.
Substring, prefix, fuzzy, case-folded, and Unicode-normalized search are not
supported. Label and status filters use AND semantics while multiple statuses
retain OR semantics. Archived Schedules remain excluded even when their current
revision has the requested Label.

For example, this request discovers enabled and completed Schedules whose
current immutable revision has the exact Label `Morning report`:

```json
{
  "protocolVersion": 1,
  "operation": "schedule list",
  "status": "completed,enabled,enabled",
  "label": "Morning report",
  "limit": 50
}
```

`schedule revisions` orders one identity's revisions numerically. Both list
operations use a server-issued cursor, default limit 50, cap 200, `hasMore`,
`nextCursor`, and exact continuation-action conventions as Definition lists.
Schedule-list filtering occurs before the page limit, and membership, current
revision evidence, Label, and status are reevaluated at each request; no query
snapshot is stored. A Schedule may therefore enter or leave a filtered
traversal between pages. The immutable ascending `scheduleId` anchor still
prevents newer identities from shifting continuation. A Schedule-list cursor
binds the exact Label when present through only its SHA-256 digest, the
normalized complete status set, and the effective limit. Reordered or duplicated
equivalent status sets may continue it, while a changed Label, status set, or
limit fails as `PROTOCOL_CURSOR_MISMATCH`. Neither the cursor nor its mismatch
diagnostic or continuation action exposes Label text. An unfiltered cursor
remains bound to the omitted Label and status filters. A rich Schedule page may
return fewer rows than its effective limit to remain inside the 2 MiB protocol
frame; its cursor anchors the exact last returned `scheduleId`, so continuation
has no gap or duplicate.

```sh
omqueue schedule apply schedule.json [--json]
omqueue schedule enable <schedule-id> [--json]
omqueue schedule disable <schedule-id> [--json]
omqueue schedule archive <schedule-id> [--json]
omqueue schedule restore <schedule-id> [--json]
omqueue schedule inspect <schedule-id> [revision] [--json]
omqueue schedule list [--status <status[,status...]>] [--label <label>] [--limit 50] [--cursor <cursor>] [--json]
omqueue schedule revisions <schedule-id> [--limit 50] [--cursor <cursor>] [--json]
omqueue schedule export <schedule-id> [revision] [--json]
```

After Startup recovery completes, the daemon Scheduler immediately accounts for
due enabled Schedules before Dispatch begins, then continues heartbeating once
per second while the daemon runs. After one successful accounting pass for an
observed UTC minute, later heartbeats in that same minute refresh Scheduler
status without repeating Schedule accounting. A distinct observed minute
accounts again, and a failed pass remains retryable on the next heartbeat. This
suppression is daemon-local, so restart always performs the immediate
post-recovery pass. Enabling or re-enabling a Schedule also requests another
pass so its matching current on-time calendar minute remains eligible.

Each enabled Schedule advances one durable UTC minute accounting frontier
atomically with all Occurrences, Jobs, and Queue events decided through that
minute. Disabling or archiving closes the enabled window; enabling or
re-enabling starts a new window that excludes older disabled time while still
admitting a matching current on-time calendar minute. A one-time instant is on
time throughout its UTC calendar minute; lateness begins at the next minute. Its
atomic decision creates one immutable Occurrence and completes the Schedule
exactly once.

An on-time instant fires one queued Schedule-originated Job. A late instant
fires only under `fire_once`; `skip` records a missed Occurrence with reason
`late_policy_skip`. A disabled or archived current Definition takes precedence
and records `definition_disabled`. An enabled Definition is resolved at its
current revision and the stored Trigger input is revalidated against that
revision and the loaded effective input-byte ceiling. Revalidation records
`trigger_input_invalid` or `trigger_input_too_large` without a Job. Every fired
Job snapshots that current Definition revision and Trigger input, copies the
exact Label or absence from the immutable Schedule revision recorded by its
Occurrence, and directly identifies that Schedule revision, Occurrence,
scheduled instant, and lateness. The copied Label remains immutable through
later Schedule or Definition revisions, Retry, Cancellation, recovery, and
daemon restart. Existing unlabeled Schedule revisions and Jobs remain unlabeled
without backfill. Schedule-originated Jobs do not use the manual Trigger
Idempotency-key namespace.

`schedule inspect` and `schedule list` expose `status: "completed"` plus a
`completion` object containing the exact completion instant and direct
Occurrence and optional Job links. The Occurrence carries `scheduledAt`,
`localMinute`, `accountedAt`, `timeZone`, `latenessMs`, status, and its stable
miss reason. An `overlap_skipped` Occurrence instead carries `missReason: null`,
`jobId: null`, and `overlapBlocker` with the blocking Job identity and public
state plus its unresolved Execution-hold Attempt identity when the blocker is
`unknown`. `job inspect`, Queue events, and human and JSON CLI
forms expose the same Schedule revision and Occurrence origin. A completed
one-time Schedule cannot be edited, enabled, or archived; create a new Schedule
for another intended instant.

For an enabled recurring Schedule, each Schedule accounting pass evaluates the
current five-field cron revision against the current local calendar minute in
its canonical IANA time zone. Restricted day-of-month and day-of-week fields use
traditional OR semantics; if either field starts with a wildcard, both selected
field sets must match. A matching on-time minute creates one atomic Occurrence
and Schedule-originated Job using the current Schedule revision and current
enabled Definition revision with the same firing-time Trigger-input
revalidation as a one-time Schedule. The Schedule remains enabled and future
minutes continue on the cron calendar cadence regardless of earlier Job state,
duration, or outcome.

A nonexistent spring-forward local minute is never observed and creates no
Occurrence. An autumn repeated local minute resolves to its earlier UTC instant,
and the durable Schedule/local-minute/time-zone identity prevents a second
Occurrence during the later duplicate or after daemon restart. Queue events and
Schedule-originated Job views expose `localMinute`, `timeZone`, the resolved
`scheduledAt`, and the Schedule revision.

After downtime or a forward clock jump, catch-up discovers matching local
calendar candidates from the canonical cron fields after the durable frontier
through the current minute, resolves them exactly in the Schedule's IANA time
zone, and accounts every resolved UTC candidate in global order. It neither
scans nonmatching elapsed minutes nor caps the enabled window. For a UTC
`0 0 1 1 *` Schedule from an exclusive 2026-01-02 frontier through
2027-01-02, the prior search evaluated 525,600 elapsed minutes; candidate
discovery probes 62 selected-month calendar dates and resolves the one due
instant. The default `skip` policy records every matching late instant as a
missed Occurrence with reason `late_policy_skip`, exact lateness, and no late
Job. `fire_once` records older matching instants as missed with reason
`late_policy_coalesced` and selects only the newest matching instant for a late
Job. A disabled Definition takes
precedence for every due instant. `skip` and older coalesced instants do not
attempt to fire; the newest `fire_once` candidate undergoes firing-time Trigger
input validation and may instead be missed with the corresponding validation
reason. Every decision retains its Schedule revision, resolved UTC instant,
local minute, time zone, accounting instant, exact lateness, result, reason,
direct Job link when fired, and Queue-event evidence in one transaction. Labels
are not copied into Queue-event details and are not consulted for timing,
readiness, Definition compatibility, Late policy, overlap, Trigger-input
interpretation, lifecycle, or administrative decisions. An
Occurrence that would otherwise fire first checks the same Schedule for a Job in
`queued`, `running`, `retry_wait`, or `cancel_requested`, or an `unknown` Job
with an unresolved Execution hold. A conflict records immutable status
`overlap_skipped`, creates no Job or backlog, and appends the distinct
`SCHEDULE_OCCURRENCE_OVERLAP_SKIPPED` event with the same `overlapBlocker`
evidence. Disabled-Definition and Late-policy missed decisions retain
precedence, while overlap admission precedes firing-time Trigger-input
validation. Unrelated Schedules remain eligible in the same accounting
transaction. Recurring cadence remains calendar-based and a one-time Schedule
completes when its admitted instant is fired, missed, or overlap-skipped.

## Manual Trigger and canonical input

`trigger` accepts one manual Trigger for the current revision of an enabled Job
Definition. Acceptance creates one durable Job in public state `queued`, appends
one `JOB_QUEUED` Queue event, and returns immediately without waiting for
Dispatch or command completion:

```json
{
  "protocolVersion": 1,
  "requestId": "trigger-1",
  "operation": "trigger",
  "definitionId": "7bc075d8-f958-42b0-b879-8f852ef86f67",
  "idempotencyKey": "caller-operation-2026-08-01",
  "label": "Build the example",
  "input": {
    "subject": "example"
  },
  "limit": 50
}
```

`definitionId`, `idempotencyKey`, and `input` are required. `input` may be any
JSON value, including explicit `null` and values nested more deeply than the
JavaScript call stack. The optional top-level `label` must be a nonblank,
well-formed Unicode string without null bytes and at most 256 UTF-8 bytes.
`TRIGGER_LABEL_INVALID` rejects explicit `null`, malformed Unicode, null bytes,
blank text including U+0085 or U+FEFF, and oversized text before mutation.
Accepted Label text is preserved exactly without trimming or normalization.
The Idempotency key is a non-empty, well-formed Unicode caller string without
unpaired surrogate code units and uses one installation-wide manual-Trigger
namespace. Its first successful use atomically binds the stable Definition
identity, canonical Trigger input, Label absence or exact value, and new Job.
Concurrent or later reuse with the same identity, canonical input, and Label
returns that Job, even after later Definition revisions. Reuse for another
Definition, canonical input, or Label fails with `IDEMPOTENCY_CONFLICT` and
identifies the original Job without creating a Job, binding, or Queue event. A
rejected Trigger does not consume its key.

OMQueue canonical JSON has these deterministic rules:

- encode exactly one JSON value as UTF-8 with no insignificant whitespace;
- order canonical array-index object names numerically first, then sort every
  other object member name by JavaScript UTF-16 code-unit order;
- preserve array order and JSON string values;
- serialize finite numbers using ECMAScript `JSON.stringify` representation,
  including normalizing negative zero to `0`; and
- reject values that are not representable as JSON.

Those exact UTF-8 bytes are used for the effective Trigger-input byte limit,
Idempotency equality, immutable Job snapshot storage, its SHA-256 reference, and
the Command Runner standard input. Object member order and insignificant
source whitespace therefore do not make different Trigger requests.

Before mutation, OMQueue computes the smaller of the loaded Host configuration
`resources.triggerInputBytes` ceiling and the selected Definition revision's
`resourceLimits.triggerInputBytes`. `TRIGGER_INPUT_TOO_LARGE` reports canonical
input bytes and both ceilings. Existing same-request Idempotency replay still
returns its already accepted Job after later Host or Definition changes.

Input is compiled and validated against the selected immutable revision's
already accepted self-contained JSON Schema Draft 2020-12 document. Validation
uses all errors and never coerces types, inserts defaults, removes fields, or
loads a filesystem or network reference. `TRIGGER_INPUT_INVALID` contains a
Diagnostic page with complete counts and bounded findings. Findings identify
input path, schema path, keyword, and a correction action without copying input
values. Pages default to 50 findings, cap requested counts at 200, and remain
within 64 KiB. Continue by repeating the exact rejected Trigger with unchanged
Definition, Idempotency key, input, Label absence or exact value, and effective
`limit`, adding the returned `cursor`. A changed request fails with
`PROTOCOL_CURSOR_MISMATCH`; a changed
selected Definition revision or validation source fails with
`PROTOCOL_CURSOR_STALE` rather than mixing evaluations. Exceptionally long paths
that cannot fit exactly carry the byte length and SHA-256 locator of the path
string's canonical UTF-8 JSON representation in one bounded finding, preserving
a unique locator even for escaped surrogate code units.

The durable Job stores the complete canonical Trigger input and complete
canonical selected Definition configuration independently of later Definition
edits. The compact Trigger response contains `jobId`, `definitionId`,
`definitionRevision`, state, exact creation and queue timestamps, canonical
input byte count, Trigger-input SHA-256, and Definition-snapshot SHA-256. It
also includes the exact accepted `label` when present and omits the field when
absent. The immutable Label remains attached through Definition edits, Retry,
Cancellation, recovery, daemon restart, and every Job lifecycle state. It does
not enter Queue events or any scheduling, Dispatch, Concurrency, readiness,
authorization, or Command execution decision. The response does not expose
SQLite as a client API and remains bounded even when the stored schema and input
are large.

The CLI reads one strict UTF-8 JSON input document and exposes the same request:

```sh
omqueue trigger <definition-id> <input.json> \
  --idempotency-key <key> [--label <text>] \
  [--limit 50] [--cursor <cursor>] [--json]
```

Duplicate object fields in the input document fail as
`TRIGGER_INPUT_MALFORMED`. Human and JSON output contain the same Job identity,
revision, state, timestamp, and Label evidence; human output renders `(unnamed)`
for absence and safely JSON-quotes supplied text. Structured output omits an
absent Label. Validation errors expose the same page and continuation cursor.
The command never opens a pager and does not wait for execution.

## Bounded current-state Job discovery

`job list` is the authoritative current-state discovery operation. It returns
all durable Jobs newest first by immutable `createdAt`, with descending `jobId`
as the deterministic tie-breaker. It does not replay lifecycle history; Queue
event catch-up remains ascending lifecycle replay.

```json
{
  "protocolVersion": 1,
  "requestId": "job-list-1",
  "operation": "job list",
  "state": "queued,running",
  "concurrencyKey": "omnews-tts-playback",
  "label": "Morning playback",
  "limit": 50,
  "cursor": "server-issued-opaque-cursor"
}
```

Omit `cursor` for the newest page. Optional `state` is one exact lowercase
public Job-state token or a comma-separated set. The accepted tokens, in
canonical order, are `queued`, `running`, `retry_wait`, `succeeded`, `failed`,
`cancel_requested`, `cancelled`, and `unknown`. Multiple states use OR
semantics; duplicate and reordered tokens normalize to that canonical order.
Whitespace, empty input or segments, separators at either end, case variants,
unknown tokens, and non-string values fail strictly. Optional `concurrencyKey`
performs exact literal matching against the key captured in each Job's immutable
Definition snapshot. It must be a non-empty, well-formed Unicode string without
null bytes. A valid key with no matches succeeds with an empty complete page.
Optional `label` performs exact case-sensitive matching against the immutable
Job Label. It accepts exactly one nonblank well-formed Unicode string without
null bytes and at most 256 UTF-8 bytes, preserving the request exactly without
trimming or Unicode normalization. Explicit `null`, blank text, malformed
Unicode, null bytes, oversized text, and non-string values fail as
`PROTOCOL_REQUEST_INVALID` with a correction action. Unlabeled Jobs do not
match; duplicate Labels return every matching stable Job identity. Substring,
prefix, fuzzy, case-folded, and Unicode-normalized search are not supported.
Label, Concurrency-key, and state filters use AND semantics; multiple states
retain OR semantics. An empty matching result is a successful complete page.
The limit defaults to 50 and is capped at 200. Each compact row contains `jobId`, current public `state`, immutable
`createdAt`, `queuedAt`, captured `definitionId`, captured
`definitionRevision`, captured `concurrencyKey` (including explicit `null`), and
`origin: { "kind": "manual" | "schedule" }`. A present immutable Job Label is
returned as `label`; an absent Label is omitted.

Every row also contains `latestAttempt`. It is `null` when the Job has no
persisted Attempt. Otherwise it is the Attempt with the highest persisted
`attemptNumber` and contains `attemptId`, `attemptNumber`, Attempt `state`,
`claimedAt`, required separate `stdoutArtifactId` and `stderrArtifactId`, plus
`finishedAt` and `outcomeCode` when terminal and `resultArtifactId` only when a
Result is attached. A Manual Retry identity reserved before Dispatcher claim is
not an Attempt and therefore neither replaces nor creates `latestAttempt` until
claim persists it in Attempt history.

The row excludes Trigger input, command environment, Output bytes and previews,
diagnostics, hashes, private paths, and complete Attempt history. Use `job
inspect` for complete structured Attempt history and bounded Output views; use
the stdout and stderr artifact identities from either operation with `output
read`.

Rows use keyset continuation after the last `(createdAt, jobId)` pair returned.
Each page reevaluates the requested current states at request time; filtered
membership is not frozen or persisted. A Job may therefore enter or leave the
matching set between pages. The immutable creation-time and identity anchor
still prevents newer Jobs from shifting older traversal. Cursors are bound to
`job list`, the exact Label when present through its SHA-256 digest, the exact
Concurrency key when present through its SHA-256 digest, the normalized complete
state set, and the effective limit. Equivalent reordered or duplicated state
sets may continue the same cursor; a genuinely changed Label, key, state set, or
limit returns `PROTOCOL_CURSOR_MISMATCH`. Neither the cursor nor its mismatch
diagnostic or continuation action exposes Label text. A different operation
returns `PROTOCOL_CURSOR_INVALID`. Every response includes
`hasMore` and `nextAction`;
a partial response also includes `nextCursor`, while a complete response omits
it and states that no further page is available. A page may contain fewer than
the effective record limit when necessary to keep the complete response within
the Queue protocol's frame bound; continuation still returns every older
matching Job without gaps or duplicates.

```sh
omqueue job list [--state <state[,state...]>] [--concurrency-key <key>] [--label <label>] [--limit <count>] [--cursor <cursor>] [--json]
```

Human output safely renders an absent Label as `(unnamed)` and JSON-quotes a
supplied Label, then shows the compact latest-Attempt state and artifact
identities or `none`; it still gives `omqueue job inspect <job-id>` for complete
history. Explicit `--json` emits the stable compact fields and continuation
metadata. Neither form uses TTY-dependent presentation or opens a pager. For
example, `omqueue job list --label 'Morning playback' --json` identifies every
exact matching Job without Queue-event replay or per-candidate inspection.

## Automatic Retry and Dead Letters

The default immutable Retry policy is `maxAttempts: 1`, so an ordinary failed
Attempt leaves its Job in `failed` with `deadLetter: true` and no automatic
progress. A Dead Letter is not another Job state. A larger `maxAttempts` allows
only ordinary `COMMAND_EXITED_NONZERO` and `COMMAND_TERMINATED_BY_SIGNAL`
outcomes, plus confirmed `EXECUTION_TIMED_OUT`, to schedule another Attempt.
Cancellation, `unknown`, command-start failure, Output or Result limit failure,
invalid Result publication, and every other mechanical classification remain
terminal regardless of unused budget. OMQueue never classifies Retry from exit
code meaning, diagnostic text, Output, Result contents, or Workflow meaning.

The first Retry waits 5,000 milliseconds. Each later delay doubles until the
300,000-millisecond cap, with no jitter or configurable backoff fields. The Job
uses public state `retry_wait`, and finalization atomically persists the failed
Attempt plus the next Attempt number, exact UTC `eligibleAt`, and `delayMs`.
`JOB_RETRY_SCHEDULED` represents an ordinary retryable failure;
`JOB_TIMED_OUT` carries the same Retry evidence for a confirmed timeout. Once
the wait expires, one Dispatcher claim atomically marks that Retry claimed,
creates the next immutable Attempt on the same Job and snapshot, and changes the
Job to `running`. Exhausting the immutable budget leaves all Attempts unchanged
and the Job as an inspectable failed Dead Letter.

A live daemon anchors each pending wait to monotonic time, so UTC clock movement
does not shorten or extend it. At startup, OMQueue reconstructs remaining time
once from durable UTC evidence, bounded by the stored delay, and resumes a new
monotonic measurement. An already elapsed eligibility instant is immediately
eligible, but Dispatch still begins only after Attempt recovery and Schedule
accounting. Capacity and Concurrency-key checks remain part of the same claim;
a Retry cannot overlap another active Attempt for its Job or bypass a reserved
key.

## Manual Retry recovery

`job retry` grants one explicit Attempt from an eligible Job's immutable
snapshot. It does not create a new Job, rewrite prior Attempts or outcomes, or
reset the snapshot's automatic Retry budget:

```json
{
  "protocolVersion": 1,
  "requestId": "recovery-1",
  "operation": "job retry",
  "jobId": "job-identity",
  "recoveryKey": "caller-recovery-operation"
}
```

```sh
omqueue job retry <job-id> --recovery-key <key> \
  [--acknowledge-duplicate-effects] [--json]
```

The Recovery key is a required non-empty well-formed Unicode caller string in a
namespace separate from manual Trigger Idempotency keys. Its first successful
use atomically binds the target Job, one reserved Attempt identity and number,
and one `JOB_MANUAL_RETRY_QUEUED` event. Exact replay returns that same binding
with `changed: false`, including after daemon restart and while the resulting
Job is queued, running, or terminal. Reuse for another Job fails as
`RECOVERY_IDEMPOTENCY_CONFLICT`; rejected requests do not consume the key.
Bindings are retained with structured history.

A newly accepted recovery changes the same Job to `queued`; the ordinary
Dispatcher later claims the reserved Attempt under the normal capacity and
Concurrency-key checks and launches it through the existing structured Command
boundary. Inspection exposes `manualRetries` with each stable `attemptId`,
`attemptNumber`, `requestedAt`, nullable `claimedAt`, and duplicate-effect
acknowledgement. Once that Attempt terminates, it cannot schedule automatic
progress even if the immutable policy had unused Attempts. A later intentional
recovery of another eligible terminal outcome uses a fresh Recovery key for one
further Attempt.

Only a terminal `failed` Job with no automatic progress remaining or a terminal
`unknown` Job is eligible for a new recovery. `queued`, `running`,
`retry_wait`, and `cancel_requested` fail as `MANUAL_RETRY_BLOCKED` with the
blocking state. `succeeded` and `cancelled` fail as
`MANUAL_RETRY_NEW_TRIGGER_REQUIRED` and direct the operator to create a new
Trigger from the current enabled Definition with a new Trigger Idempotency key.

Every `unknown` recovery requires literal
`"acknowledgeDuplicateEffects": true`, exposed by the CLI flag above. If its
Execution hold is active, acceptance releases it in the same SQLite transaction,
appends the existing `EXECUTION_HOLD_RELEASED` evidence, and leaves the unknown
Attempt and outcome unchanged. An already released hold remains released and no
second release event is emitted. Failed requests neither release the hold nor
partially queue recovery work.

Schedule-originated Jobs retain their Schedule revision and Occurrence origin.
A fresh Manual Retry additionally checks for another Job from that Schedule in
`queued`, `running`, `retry_wait`, or `cancel_requested`, or another `unknown`
Job with an unresolved Execution hold. A conflict returns
`MANUAL_RETRY_BLOCKED` with `scheduleId`, `blockingJobId`, `blockingState`, and,
when applicable, `blockingExecutionHoldAttemptId`, consumes no Recovery key,
and releases no hold. The target Job is excluded from this check: its own
unknown Execution hold may be acknowledged and released atomically before that
same Job is requeued and occupies the Schedule fence. Exact Recovery-key replay
still returns the prior Manual Retry without reevaluating current overlap.
Schedule firing, fresh recovery, own-hold release, binding, requeue, and Queue
events serialize through one SQLite transaction, so a race admits at most one
Schedule effect.

## Dispatcher admission

After startup recovery and Schedule accounting, the Dispatcher claims eligible
Jobs by their initial `queuedAt` or automatic-Retry `eligibleAt`, then stable
`jobId`. A `retry_wait` Job is ineligible until its monotonic deadline expires.
It has no priority or preemption. An eligible Job whose captured literal
Concurrency key is already reserved is skipped without preventing a later
unrelated eligible Job from being claimed.

The loaded `dispatcher.capacity` is one global bound over active Attempts plus
unresolved Execution holds. Each SQLite claim rechecks that bound and the
candidate Job snapshot's optional Concurrency key inside the same atomic
transaction that creates its Attempt. At most one active Attempt or unresolved
Execution hold may reserve a given key. Definitions still capture at most one
fixed literal key into each immutable Job snapshot; Triggers cannot derive or
override it.

Host configuration is loaded only at daemon startup. Lowering capacity below
current usage starts no new work until active Attempts finish or Execution holds
are released; raising it permits future claims. Neither change terminates,
cancels, or otherwise mutates active work, and disk changes require an explicit
daemon restart before affecting admission.

The Dispatcher reuses evidence filenames while the Attempt runtime directory's
identity and timestamps remain unchanged, with a fresh scan at least every
second of polling as a fallback for coarse filesystem timestamps. This avoids
repeatedly enumerating retained temporary entries on every idle tick. Evidence
contents are still read and validated on each applicable tick; startup recovery
always discovers entries afresh. This optimization does not delete temporary
files, expire history, or change Job admission and fencing.

## Command execution, Attempt inspection, Output, and Result

The daemon claims queued Jobs into immutable Attempts and launches one detached,
independent supervisor per claimed Attempt. The supervisor never writes SQLite.
It resolves portable Path-root references against the loaded Host configuration,
executes the snapshot's fixed executable and argument vector directly in the
resolved working directory, and supplies no shell, PTY, interactive session, or
Queue socket proxy.

The command receives the complete canonical Trigger input once on standard input
followed by EOF. OMQueue supplies only `HOME`, `USER`, `LOGNAME`, the fixed
`PATH`, protected Job, Definition, and Attempt `OMQUEUE_*` identities,
`OMQUEUE_RESULT_PATH`, and `TMPDIR`, `TMP`, and `TEMP` pointing to the private
per-Attempt temporary directory (`/tmp/omq-<12 hex of the Attempt id>`, mode
0700, short enough for macOS Unix socket paths). The supervisor removes that
directory once the Attempt's process group is confirmed terminated, before it
publishes terminal evidence, and terminal collection removes it again if it
remains (see [artifact retention](#artifact-retention-and-garbage-collection)).
A process that escapes the Attempt process group must not rely on it, for a
Unix socket or anything else, after the Attempt ends.
At execution, the supervisor enforces the lower of each immutable Job-snapshot
limit and the loaded Host `attemptOutputBytes` or `resultArtifactBytes` ceiling.
Later Host drift therefore may lower a queued Job's effective limit but cannot
raise the limit captured by its Definition snapshot.

The supervisor owns one exclusive Attempt process group. After the initial
executable exits, the Attempt and Job remain `running` while any verified live
Runner member of that owned group remains. The supervisor publishes terminal
evidence only after the group is fully terminated, preserving the initial
executable's mechanical exit code or signal as the Attempt outcome. Group
observation is anchored to operating-system process-start identity and
process-group membership; OMQueue never discovers or targets work by process
name or by a reusable PID alone.

A process that deliberately creates another process group or session has escaped
the Attempt process group. OMQueue does not wait for or claim control of that
process, and wrappers likewise own remote resources and their cleanup. The
Attempt process group is a signaling and completion boundary, not a sandbox or
containment guarantee.

The supervisor streams stdout and stderr separately and byte-exactly to
Queue-owned Output artifacts while the command and inherited writers in the
owned Attempt process group remain active. It does not retain complete streams
in process memory. The artifact directory remains private mode `0700` and each
artifact file mode `0600`. Artifact filesystem paths are private implementation
details and never appear in Queue-protocol responses or diagnostics.

For Result publication, the supervisor places private empty placeholders at
`OMQUEUE_RESULT_PATH` and its sibling `${OMQUEUE_RESULT_PATH}.atomic` before
command launch. A publishing wrapper writes its complete bytes into the existing
mode `0600` `.atomic` staging file without replacing that file, then atomically
renames the staging file over `OMQUEUE_RESULT_PATH`. The supervisor accepts only
the pre-recorded staging-file identity at the final path, so unlinking the final
placeholder and writing directly there is not mistaken for atomic publication.
Both unchanged placeholders mean no Result. A directly modified final
placeholder, an unrenamed or replaced staging file, a leftover partial or
misplaced entry, a symlink or non-regular file, a non-private mode, an ownership
mismatch, or unstable metadata fails the Attempt mechanically as
`RESULT_PUBLICATION_INVALID` with a bounded diagnostic and a null Result
reference. Only after all publication, identity, ownership, mode, regular-file,
and stability checks pass does the supervisor enforce the effective Result byte
ceiling. An oversized Result fails as `RESULT_LIMIT_EXCEEDED`, exposes a null
Result reference, and preserves captured Output. The Queue reads bytes only to
record size and SHA-256 metadata; it never parses contents or makes Result
presence a condition of command success.

The supervisor atomically publishes one private ownership-fenced terminal packet
for mechanical success or ordinary failure, including the two Output artifact
identities, exact terminal byte counts, and a null or validated Result reference.
Only the daemon converts matching evidence into one immutable Attempt outcome,
terminal Output and Result metadata, a durable Job transition, and one terminal
or automatic-Retry Queue event. A stale or mismatched ownership fence or
artifact association cannot finalize the Attempt.
An exact duplicate packet or a packet retained while the daemon was unavailable
is collected idempotently: replay produces no second transition or terminal
Queue event. The packet remains private mechanical evidence rather than Queue
state or a client interface.

Stdout and stderr share one effective persisted-byte ceiling. The first byte
beyond it fixes `OUTPUT_LIMIT_EXCEEDED`, preserves exactly the bytes through the
ceiling, and starts graceful then forced termination of the verified owned
Attempt process group using the loaded cancellation grace interval. Both pipes
continue to be drained without persisting post-limit bytes until that process
group terminates, preventing concurrent or infinite writers from deadlocking.
A later zero exit cannot replace the resource failure. An independently valid
Result at or below its effective ceiling remains attached, including one
atomically published during graceful termination; an oversized Result remains
null, while the earlier Output breach stays authoritative. Output and Result
resource failures are deterministic and never automatically Retry.

## Optional Execution timeout

A Definition may omit `executionTimeoutMs`. Omission remains in the immutable
Job snapshot and gives the Job no global, inferred, or guessed deadline. When
present, each claimed Attempt durably records the positive timeout duration and
its exact UTC `startedAt` audit instant. The daemon measures the live remaining
duration with monotonic time; after daemon restart it subtracts UTC elapsed time
from the durable duration and then resumes monotonic measurement. This avoids
restricting a valid positive safe-integer duration to the JavaScript `Date`
range. An already elapsed timeout becomes immediately eligible for control.

At expiry, the Queue daemon first persists one ownership-fenced mechanical
Execution-timeout request and appends `JOB_EXECUTION_TIMEOUT_REQUESTED`, then
writes structured private control evidence for the matching independent Attempt
supervisor. The supervisor uses the loaded
`supervision.cancellationGraceMs` interval and the same verified graceful
`SIGTERM`, monotonic grace, forced `SIGKILL`, and whole-process-group completion
boundary as active Cancellation. The supervisor never writes SQLite.

Confirmed timeout termination exposes the Attempt as `timed_out` with outcome
`EXECUTION_TIMED_OUT` and appends one `JOB_TIMED_OUT` event. When the immutable
Retry policy permits another Attempt, the Job enters `retry_wait` and that event
includes the exact eligibility instant, delay, and next Attempt number;
otherwise the Job becomes a failed Dead Letter. `job inspect` also exposes
`executionTimeout` with its request and Attempt identities, `timeoutMs`,
`startedAt`, `requestedAt`, status, `signalDeliveredAt`, `resolvedAt`, and
`automaticRetryEligible`.

Terminal completion before timeout control is durably requested resolves the
recorded limit as `not_reached`. Natural command completion observed after the
request but before timeout signal delivery keeps its actual success or failure
and resolves the timeout as `late`. A fixed
`OUTPUT_LIMIT_EXCEEDED`, `RESULT_LIMIT_EXCEEDED`, or
`RESULT_PUBLICATION_INVALID` remains authoritative after timeout signal delivery
and resolves the timeout as `superseded`; neither case is automatically Retry
eligible. If termination cannot be confirmed, the Attempt and Job become
immutable `unknown`, the timeout resolves as `unknown`,
`JOB_EXECUTION_UNKNOWN` is appended, and a non-expiring Execution hold continues
to reserve capacity, Concurrency key, Schedule overlap, and artifacts. Timing
out does not imply rollback and is independent of Schedule lateness, leases,
reconciliation windows, operator Cancellation, and Workflow meaning.

## Cancellation

Waiting and active work are cancelled through one durable Queue operation:

```json
{
  "protocolVersion": 1,
  "requestId": "cancel-1",
  "operation": "job cancel",
  "jobId": "job-identity"
}
```

```sh
omqueue job cancel <job-id> [--json]
```

For a `queued` or `retry_wait` Job, the first accepted request atomically changes
the Job directly to `cancelled`, records durable waiting Cancellation evidence,
and appends one `JOB_CANCELLED` event. It does not create an Attempt or expose
`cancel_requested`. The returned Cancellation has `attemptId: null`,
`status: "cancelled"`, no signal-delivery instant, and equal request and
resolution instants. Repeating or concurrently issuing the operation returns
the same request with `changed: false` and appends no duplicate event.

The waiting transition and Dispatcher claim are serialized by one SQLite-owned
transaction. If Cancellation wins, the terminal Job cannot later be claimed or
launched. If claim wins, the same operation observes the claimed Attempt and
follows active Cancellation instead of rejecting or losing intent. Cancelling a
`retry_wait` Job preserves its immutable failed Attempt and automatic-Retry
history while preventing the pending Retry from being claimed.

For active work, the first accepted request atomically binds a generated
Cancellation request to the currently claimed Attempt and ownership fence,
changes the Job from `running` to `cancel_requested`, and appends one
`JOB_CANCELLATION_REQUESTED` event before the daemon writes supervisor control
evidence. Repeating the operation returns the same request with `changed:
false`; it neither sends another logical Cancellation nor appends another
request event. `job inspect` exposes the request identity, nullable Attempt
identity, `requestedAt`, status, signal-delivery instant when one exists, and
resolution instant. A Job cannot expose `cancel_requested` before an Attempt
claim. Other terminal Jobs keep their immutable outcome and reject another
Cancellation transition. The operation is effectful and returns
`QUEUE_RECOVERING` during startup recovery.

The matching Attempt supervisor verifies the ownership-fenced process group,
sends `SIGTERM`, waits the loaded `supervision.cancellationGraceMs` using
monotonic time, and sends `SIGKILL` to the complete group when live members
remain. A confirmed group termination finalizes the Job as `cancelled`, exposes
Attempt outcome `CANCELLATION_CONFIRMED`, and appends one `JOB_CANCELLED` event.
The Queue makes no rollback claim for filesystem, network, remote, escaped, or
other external effects.

If the group naturally terminates before Cancellation signal delivery, its
actual immutable success or failure wins. The Cancellation becomes `late`,
`JOB_CANCELLATION_LATE` is appended, and the ordinary terminal event remains.

A fixed `OUTPUT_LIMIT_EXCEEDED`, `RESULT_LIMIT_EXCEEDED`, or
`RESULT_PUBLICATION_INVALID` failure also remains authoritative when a
Cancellation signal was delivered and owned-group termination was confirmed.
The Cancellation becomes `superseded`, retains its exact `signalDeliveredAt`,
and appends `JOB_CANCELLATION_SUPERSEDED` before the ordinary `JOB_FAILED`
event. It never becomes `late` or emits `JOB_CANCELLED` in this race.

If the supervisor or daemon cannot confirm termination, the Attempt and Job
become immutable `unknown`, `JOB_EXECUTION_UNKNOWN` is appended, and one
non-expiring Execution hold continues to reserve capacity and the captured
Concurrency key. Later trustworthy terminal evidence may release that hold but
never relabels the unknown outcome. Deliberately escaped process groups and
remote resources remain wrapper-owned.

## Startup recovery barrier

After migration, the daemon opens the private protocol socket in `recovering`
state and first collects valid pending Terminal packets. It then gives every
remaining active Attempt the loaded reconciliation window to acknowledge a
fenced reconnect request through its private structured control boundary. The
acknowledgement carries the supervisor's verified PID and operating-system
process-start evidence. New supervisor records also carry bounded trusted
host-boot identity: Linux's boot UUID or macOS's stable boot-session UUID plus
a validated boot instant. A PID alone, a stale fence, a corrupt record, or an
unacknowledged request cannot refresh ownership. Dispatch starts only after all
prior Attempts reconnect or the one global reconciliation window closes.

During this barrier, `status` remains available and reports `recovering` plus
the current `retryAfterMs`. Effectful operations (`trigger` and Definition
mutations) fail before mutation with `QUEUE_RECOVERING`, the same bounded retry
timing, and an exact retry action. Read-only inspection, Output, events, and
watch remain available. Matching supervisors continue their existing process
groups, byte-exact Output capture, terminal packet publication, and private
control boundary; daemon restart, stale lease, or invalid evidence never
relaunches or redelivers an Attempt.

Each supervisor publishes a private heartbeat immediately and then at the
loaded interval, five seconds by default. The daemon converts only a new
heartbeat from the verified matching supervisor into the durable lease instant.
No new heartbeat for the loaded twenty-second default makes the lease stale and
starts the loaded thirty-second reconciliation window, without authorizing
another execution. A later matching heartbeat or reconnect acknowledgement
renews the same fenced lease. During startup, a valid supervisor record whose same-platform trusted
host-boot identity differs from the current host boot proves that every member
of its prior local process tree ended only when the complete process-start
evidence belongs to the recorded boot and, where boot instants are comparable,
falls before the current boot boundary. The Queue then atomically finalizes
the Attempt and Job as immutable `unknown`, appends one
`JOB_EXECUTION_UNKNOWN` event with `terminationEvidence: "host_reboot"`, starts
artifact retention immediately, and creates no Execution hold or new Attempt.

Otherwise, if the window closes without a valid Terminal packet or matching
live-supervisor evidence, the Queue atomically finalizes the Attempt and Job as
immutable `unknown`, appends one `JOB_EXECUTION_UNKNOWN` event, and creates one
non-expiring Execution hold. Missing, invalid, legacy, unavailable, and
same-boot evidence stays on this conservative path. The hold preserves the
captured Job, Definition revision, and Concurrency key for capacity, overlap,
and artifact-retention consumers. Startup performs this transition before
becoming ready; runtime stale-lease reconciliation performs the same uncertain
transition. Neither path redelivers the Job.

`job inspect` returns the immutable Job summary plus a `snapshot` containing the
complete captured Definition payload and canonical Trigger input, a derived
`deadLetter` marker, and durable automatic-Retry history. The captured Definition
remains identified by its stable identity, immutable revision, and snapshot
SHA-256. Trigger input is untrusted
structured data; clients preserve it as JSON rather than interpreting command or
Workflow meaning. Each Retry record identifies the failed
Attempt, failed and next Attempt numbers, exact `eligibleAt`, deterministic
`delayMs`, and eventual `claimedAt`. It also returns Attempts ordered by
Attempt number, including exact claim and terminal timestamps plus mechanical
outcome code, diagnostic, exit code, and signal when terminal. It also returns
the current Cancellation request, including direct waiting Cancellation or an
immutable active late, cancelled, superseded, or unknown resolution. For an uncertain
Attempt it exposes `EXECUTION_OUTCOME_UNKNOWN`, any current Execution-hold
status, creation and release timestamps, release reason, duplicate-effect
acknowledgement, captured Concurrency key, and any attached late evidence. A
prior-boot unknown has no hold because trusted host evidence already proved local
termination, and its outcome carries durable
`terminationEvidence: "host_reboot"`. Every Attempt,
including a running Attempt, has an `output` object with separate `stdout` and
`stderr` views and a `result` field. `result` is normally `null` while absent,
including ordinary successful commands that publish nothing. A valid published Result is exposed only as its opaque `artifactId`, exact
`totalBytes`, SHA-256 digest, `availability`, `expiresAt`, and `expiredAt`;
private filesystem paths and Result bytes are not exposed. After collection the
same compact metadata remains with `availability: "expired"`.

Each Output view is one current byte snapshot containing its stable opaque
`artifactId`, exact `totalBytes` and `omittedBytes`, `availability`, SHA-256 when
terminal, exact `expiresAt` and `expiredAt` retention evidence, and `first` and
`tail` payloads. Active Output uses `availability: "available"` with pending
null digest and expiry fields. Expired Output keeps its identity, byte count,
digest, and exact retention instants while returning empty previews whose
`omittedBytes` equals the retained historical total. The first payload preserves up to the first 2,048 bytes; the
tail then preserves up to the last 6,144 bytes without overlap. Each payload is
`{"encoding":"utf8","text":"..."}` only when all of its bytes pass fatal
UTF-8 validation, or `{"encoding":"base64","base64":"..."}` otherwise.
Empty streams are ordinary zero-byte artifacts. A running view is only a
currently available snapshot and does not claim terminal completion.

```sh
omqueue job inspect <job-id> [--json]
```

Human output groups Job, Attempt, Output, and Result evidence into indented
sections. Each available stdout and stderr view shows its artifact identity and
a directly copyable `omqueue output read <artifact-id> --raw` action; expired
views retain metadata and instead show the required next action. JSON output
retains the stable protocol shape.

A valid ownership-fenced Terminal packet arriving after an unknown transition
is attached atomically as late mechanical evidence, including terminal Output
metadata and optional Result. It releases an active hold and appends one
`EXECUTION_HOLD_RELEASED` event without changing the Attempt or Job from
`unknown`. Duplicate, stale, fence-mismatched, or artifact-mismatched packets do
not mutate evidence, release a hold, or append another event.

An operator may instead accept possible duplicate effects and release the active
hold explicitly:

```json
{
  "protocolVersion": 1,
  "operation": "job execution-hold release",
  "jobId": "job-identity",
  "acknowledgeDuplicateEffects": true
}
```

```sh
omqueue job execution-hold release <job-id> \
  --acknowledge-duplicate-effects [--json]
```

The acknowledgement must be literal `true`. The first release records its exact
UTC instant and reason `duplicate_effects_acknowledged`, appends one
`EXECUTION_HOLD_RELEASED` event, and leaves all prior Attempt evidence and the
Job's `unknown` state unchanged. Repeating a completed release is an idempotent
no-op returning `changed: false`. Releasing a Job without an Execution hold
fails with `EXECUTION_HOLD_NOT_FOUND`; missing or false acknowledgement fails
before mutation with `DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED`. This operation
is effectful and returns `QUEUE_RECOVERING` during startup recovery.

`output read` accepts an opaque artifact identity and an optional non-negative
safe-integer zero-based byte cursor, defaulting to zero:

```json
{
  "protocolVersion": 1,
  "requestId": "output-1",
  "operation": "output read",
  "artifactId": "opaque-artifact-id",
  "cursor": 0
}
```

A successful response contains at most 65,536 bytes. `startByte` is the
requested offset, `endByte` is the exclusive byte end, `totalBytes` is the
currently available endpoint observed for that read, and `nextCursor` equals
`endByte`. `payload` uses the same fatal-UTF-8-or-Base64 representation as an
Output view. `nextAction` gives the exact continuation request; reaching the
currently available endpoint does not claim that an active artifact is
terminal. A cursor exactly equal to `totalBytes` succeeds with an empty UTF-8
payload. A cursor beyond it fails with `OUTPUT_CURSOR_OUT_OF_RANGE`; an unknown
identity fails with `OUTPUT_ARTIFACT_NOT_FOUND`. Neither diagnostic discloses a
filesystem path.

Top-level and contextual help are available without a running Queue and always
use deterministic human presentation:

```sh
omqueue --help
omqueue output --help
omqueue output read --help
```

Bare `omqueue` is equivalent to `omqueue --help`; successful help writes to
stdout and exits zero. Invalid usage remains `CLI_USAGE_INVALID` and directs the
caller to the nearest contextual help instead of embedding the complete command
catalog in Diagnostic evidence.

The production CLI exposes one safe chunk by default or under `--json`:

```sh
omqueue output read <artifact-id> [--cursor <byte-offset>] [--json]
```

Human mode quotes the tagged payload, and JSON mode retains its explicit UTF-8
or Base64 representation. Neither mode decodes arbitrary bytes to stdout.
Explicit `--raw`, which is incompatible with `--json`, snapshots the currently
available endpoint from its first response, follows chunks only through that
endpoint, and writes the exact concatenated bytes with no label or added
newline:

```sh
omqueue output read <artifact-id> [--cursor <byte-offset>] --raw
```

Starting at the endpoint writes zero bytes and succeeds. Diagnostics go to CLI
stderr and never become raw stdout bytes. Reading collected Output fails as
`OUTPUT_ARTIFACT_EXPIRED`, with the retained identity, size, digest, expiry and
collection instants, and an action to inspect structured Job history or Trigger
new work only when fresh Output is required. Expected collection is never
reported as Queue storage corruption.

### Output follow CLI composition

`omqueue output follow <job-id> [--json | --raw]` is one long-lived CLI process
composed only from the supported `job inspect` operation and ordinary bounded
`output read` requests. Each request still uses the existing one-request
Queue-protocol connection and returns at most 65,536 Output bytes. Follow adds
no protocol operation, daemon stream, schema, lifecycle transition, artifact
authority, Queue-event field, or Output bytes in Queue events. The CLI never
reads SQLite, artifact files, runtime files, logs, or processes directly.

The first Job inspection fixes the observation journey. When Attempts are
already visible, follow selects the highest Attempt number and starts that
Attempt's stdout and stderr at byte zero; older Attempts are never replayed. If
no Attempt exists, it waits through `queued` until the first claim. It also waits
through `running`, `retry_wait`, and `cancel_requested`, following later
Attempts created before terminal Job observation in Attempt-number order. A
Manual Retry accepted before that terminal observation is therefore included;
one accepted afterward requires a new invocation.

Each followed Attempt has separate stdout and stderr artifact identities and
byte cursors. Each successful bounded read advances its cursor only after the
matching destination accepts the chunk and drains any backpressure. Byte order
is preserved independently within each stream. OMQueue makes no stdout-versus-
stderr ordering claim. Reaching a current endpoint while the Job is nonterminal
continues polling supported inspection; polling cadence and internal request
connections are not public configuration.

Ordinary mode emits one deterministic terminal-safe line per non-empty chunk.
Every line carries Job identity, Attempt identity and number, artifact identity,
stream, half-open byte range, observed endpoint, and the existing tagged UTF-8
or Base64 payload. `--json` emits the equivalent stable NDJSON frame with
`ok: true`, operation `output follow`, and that evidence under `output`. Neither
mode decodes arbitrary bytes, chooses presentation from TTY state, or opens a
pager.

Explicit `--raw` is incompatible with `--json`. On successful observation it
injects no labels, separators, newlines, completion messages, or other Queue
presentation bytes. Captured stdout bytes are written only to process stdout and
captured stderr bytes only to process stderr, preserving exact bytes. If raw
observation fails after captured stderr, the stable Queue diagnostic may follow
those bytes on process stderr; it never enters process stdout.

A Job observed as `succeeded`, final `failed`, or `cancelled` completes only
after all selected terminal Output totals drain. A waiting Job cancelled before
any Attempt succeeds with zero bytes. Follow then exits zero independently of
the Job's mechanical outcome. An `unknown` Attempt with attached late terminal
Output evidence can drain those proven totals. Without that evidence, follow
freezes and drains the current stdout and stderr snapshots, then fails with
`OUTPUT_FOLLOW_INCOMPLETE`; it never presents the snapshot endpoints as complete
Output.

Follow does not automatically reconnect after a failed daemon request. `SIGINT`
and `SIGTERM` stop it cleanly, and a disconnected output sink retains the same
clean CLI termination behavior as watch. A subsequent invocation starts a new
journey from the latest Attempt then visible.

## Artifact retention and garbage collection

The daemon uses the loaded Host configuration's `retention.artifactMs`. A
terminal Attempt starts that clock at `finishedAt`. An uncertain `unknown`
Attempt starts it only when late evidence or explicit duplicate-effect
acknowledgement releases its Execution hold; a prior-boot `unknown` starts it
immediately when trusted host evidence confirms local termination, so no hold is
created. A valid Result publication left unattached by the reboot is registered
for the same retention deadline without claiming a Result outcome. At that
deadline, Queue-owned exact-name Result files are also removed when publication
was interrupted or exceeded its limit; unsafe directory shapes remain untouched
and retryable rather than authorizing broad deletion. The Attempt's private
temporary directory (its Command's `TMPDIR`) does not wait for this deadline:
it is removed when the Attempt ends with confirmed termination (terminal
evidence, or a prior-boot `unknown`). An `unknown` Attempt under an unresolved
Execution hold keeps it, since its Command may still run; one whose hold is
released by acknowledgement keeps it until the artifact deadline, which also
removes any directory an earlier step missed (a crash, say). Every removal is
recursive without following links (the legacy location inside the runtime
directory too); a symlink or foreign-owned entry is left untouched and retried.
Job and Attempt history is never pruned. Collection runs after startup recovery
and every hour while the daemon remains running. Active Attempts and unresolved
Execution holds are excluded.

Each eligible stdout, stderr, and present Result is deleted independently. A
filesystem failure leaves that artifact available and retryable without blocking
other eligible artifacts. The Queue durably records collection intent before
unlinking bytes; startup reconciles an interrupted unlink and metadata transition
before opening the protocol socket, so expected collection never reappears as a
broken artifact after restart. Successful collection preserves the artifact identity,
size, SHA-256, exact expiry and collection instants, Job and Attempt outcomes,
Trigger input, Definition and Schedule revisions, Queue history, and Trigger
Idempotency bindings. OMQueue does not automatically prune structured history or
any Idempotency namespace. Human and JSON `job inspect` output expose Result and
Output availability and retention evidence without filesystem paths.

## Durable Queue-event catch-up and retention

`event catch-up` returns retained Queue events in ascending durable `sequence`
order. Each event contains its exact `createdAt`, stable `eventCode`, structured
`details`, and direct Definition revision or Job references when applicable:

```json
{
  "protocolVersion": 1,
  "requestId": "events-1",
  "operation": "event catch-up",
  "limit": 50,
  "cursor": "server-issued-opaque-cursor"
}
```

Omit `cursor` to start at the oldest retained event. The limit defaults to 50
and is capped at 200. Every successful response includes `events`,
`availableFromSequence`, `availableThroughSequence`, `hasMore`, `nextCursor`,
and an exact `nextAction`. Retain `nextCursor` even when `hasMore` is false; it
is the durable resume position for later events.

The first page freezes the latest sequence in that catch-up window. Inserts
committed between pages do not shift or extend it. A partial continuation reads
only through the frozen sequence; after that page reports `hasMore: false`, the
returned cursor starts a new window and exposes later inserts. Cursors are bound
to this operation and the effective page limit. Using another operation's
cursor fails as `PROTOCOL_CURSOR_INVALID`; changing the limit fails as
`PROTOCOL_CURSOR_MISMATCH` rather than silently changing the query.

The loaded Host configuration removes the oldest Queue events after either
`retention.eventMs` or `retention.eventCount` is reached, whichever removes an
event first. Cleanup runs in the same transaction as each new durable event and
before every catch-up read. It deletes only Queue-event rows: Definition
revisions, Jobs, Trigger input, Idempotency bindings, and other structured
history remain unchanged.

A cursor whose next sequence has already expired fails as
`EVENT_CURSOR_EXPIRED`. Evidence includes the requested position, retained
`availableFromSequence` and `availableThroughSequence`, first and last lost
sequences, and the exact `lostFromExclusive` / `lostThroughExclusive` UTC time
interval. The Queue never advances or resets it silently. `nextAction` directs
the client to resynchronize current durable state through the Queue protocol,
then restart catch-up without the cursor.

The production CLI exposes both deterministic human output and stable JSON:

```sh
omqueue event catch-up [--limit 50] [--cursor <cursor>] [--json]
```

## Acknowledged live Queue-event watch stream

`watch` uses a dedicated Queue-protocol connection rather than the ordinary
request/response pattern. The client sends one newline-terminated JSON request
object and keeps the connection open for acknowledgements; the daemon starts
streaming without waiting for request-side EOF. Both client-to-daemon and
daemon-to-client watch frames use the same 2 MiB UTF-8 NDJSON bound as ordinary
requests.

A watch request accepts an optional cursor returned by either `event catch-up`
or a prior `watch` event or heartbeat frame:

```json
{
  "protocolVersion": 1,
  "requestId": "watch-1",
  "operation": "watch",
  "cursor": "server-issued-opaque-cursor"
}
```

The stream first replays retained Queue events in ascending durable `sequence`
order, then continues with newly published events on the same ordered stream.
Concurrent publication between finite catch-up and live delivery therefore
appears with no gap or duplicate. Each event frame contains the Queue event and
one resumable cursor for the exact durable position after that event:

```json
{
  "ok": true,
  "protocolVersion": 1,
  "requestId": "watch-1",
  "type": "event",
  "event": {
    "sequence": 42,
    "createdAt": "2026-08-01T00:00:00.000Z",
    "eventCode": "JOB_QUEUED",
    "jobId": "job-123",
    "details": { "jobId": "job-123", "state": "queued", "trigger": "manual" }
  },
  "cursor": "server-issued-opaque-cursor"
}
```

The client acknowledges processed durable progress on the same connection with
one newline-terminated frame:

```json
{ "type": "ack", "cursor": "server-issued-opaque-cursor" }
```

Only acknowledgements advance that stream's resumable position; delivery alone
does not. Reconnect explicitly with the last confirmed cursor. Re-acknowledging
that confirmed cursor is idempotent. A malformed or invalid acknowledgement
fails the stream with `WATCH_ACK_INVALID` and an exact retry action.

When no event is ready, the daemon emits a heartbeat every five seconds measured
with monotonic time. Its `sentAt` evidence is the exact UTC instant from the
loaded Clock:

```json
{
  "ok": true,
  "protocolVersion": 1,
  "requestId": "watch-1",
  "type": "heartbeat",
  "sentAt": "2026-08-01T00:00:05.000Z",
  "confirmedCursor": "server-issued-opaque-cursor"
}
```

An expired starting cursor fails as `EVENT_CURSOR_EXPIRED` with the same lost
sequence and time-interval evidence as finite catch-up. Queue events may report
Output availability with offsets or references, but Queue events never embed
Output bytes.

The production CLI exposes the same dedicated stream with deterministic human
output by default and explicit stable NDJSON under `--json`:

```sh
omqueue watch [--cursor <cursor>] [--json]
```

The command never chooses its format from TTY state and never opens a pager.

## Complete fast status

Use the production CLI rather than reading runtime files or SQLite:

```sh
omqueue status
omqueue status --json
```

Human output is the deterministic default. Stable structured output is emitted
only for explicit `--json`; OMQueue does not inspect TTY state or invoke a pager.
Both presentations carry the same evidence. Every observation has an exact UTC
instant, and the top-level health is deterministically `healthy`, `recovering`,
`degraded`, or `partial`. An unavailable dimension makes the summary `partial`;
otherwise Startup recovery takes precedence over a degraded dimension.

Status preserves the original daemon identity, socket, loaded Host
configuration, Queue recovery retry, protocol-major, and daemon-version evidence
and additionally reports:

- Startup recovery phase `reconciling_attempts` or `complete`;
- the Scheduler's latest successful accounting heartbeat and one-second
  interval;
- database byte size and the completed migration gate's observed and supported
  schema versions, migration source, and backup creation evidence;
- disk-versus-loaded Host-configuration equality without live reload;
- durable counts for Definitions and revisions, Schedules and Occurrences,
  Jobs, Attempts, Retry and Idempotency bindings, Execution holds, outcome and
  control evidence, artifact metadata, and Queue events;
- Queue depth for all eight public Job states, including explicit zeroes;
- Dead Letter count separately from Job state; and
- loaded Dispatcher capacity, active Attempts, unresolved Execution holds,
  total used capacity, and non-negative available capacity.

Active Attempts plus unresolved Execution holds consume the one global loaded
capacity. A full capacity with no other fault is ordinary healthy admission
pressure. Unresolved Execution holds or use above a newly lowered loaded limit
make the capacity dimension degraded and include bounded direct Job references
and an exact operator action. A Dead Letter remains a failed Job and is never a
ninth state.

Each dimension remains present if its cheap observation fails. Degraded or
unavailable dimensions include a stable Queue-owned code, concise bounded
evidence, direct references where relevant, the exact observation instant, and
a concrete next action. Examples include
`SCHEDULER_HEARTBEAT_UNAVAILABLE`, `SCHEDULER_HEARTBEAT_STALE`,
`QUEUE_STORAGE_STATUS_UNAVAILABLE`, `HOST_CONFIGURATION_DRIFT`, and
`EXECUTION_HOLDS_UNRESOLVED`. Invalid or unreadable disk configuration does not
replace the loaded configuration. For a foreground daemon, repair or intentional drift is applied only by
stopping it and rerunning `omqueue daemon run`. A daemon launched by an
OMQueue-owned startup adapter instead directs the operator to explicit
`omqueue startup restart`. Status never performs the restart, rewrites Host
configuration, or inspects platform manifests.

Status performs only bounded filesystem metadata/configuration reads and
read-only aggregate SQLite queries behind the Queue domain module. It does not
probe Path-root targets, scan Definition readiness, inspect Startup adapters or
platform manifests, inspect application-owned files, repair state, reload
configuration, restart the daemon, or mutate Queue state. Those comprehensive
host diagnostics belong to Queue `check`. Locating an unavailable daemon still
does not create Queue roots.

## Comprehensive read-only Queue check

Use one production Queue-protocol operation to evaluate all configured host
integration without repair:

```sh
omqueue check [--limit <count>] [--cursor <cursor>]
omqueue check [--limit <count>] [--cursor <cursor>] --json
```

`check` remains available during Startup recovery. One complete evaluation
observes, in deterministic code-unit order, loaded-versus-disk Host
configuration and its private paths, the optional Startup adapter manifest and
read-only user-service metadata, the owner-private `0700` Queue runtime root and
`0600` socket, bounded Queue storage health and metadata, every configured
Path-root target, and the current revision of every Job Definition, including
archived Definitions. Startup adapter absence alone is healthy because
installation is optional. An installed adapter preserves manifest findings when
service inspection independently fails and reports manifest drift, unavailable
or stopped service metadata, disabled or pending-reload systemd state, and
adapter-owned daemon PID mismatch when applicable. Findings never copy raw
launchctl or systemctl output. Regular tests provide controlled platform-service
observations; this does not claim that every invocation exercised a live launchd
or systemd manager.

Path-root and Definition probes resolve only declared Queue path metadata and
availability. They do not read application file contents, inspect command
contents, apply containment rules, or inspect credentials, Result bytes, or
Output bytes. Storage details stay behind the daemon's SQLite domain module.
The operation never creates roots, rewrites configuration or manifests, changes
permissions, controls or restarts a service, repairs storage, reloads the daemon,
or mutates durable Queue state.

A successful result is a Diagnostic page containing `healthy`, exact
`checkedAt`, total `findingCount`, source health and checked/finding counts,
summary counts by stable code and severity, self-contained `findings`, the
effective `limit`, and continuation metadata. Each finding identifies its
source, code, severity, concise message, bounded evidence, direct references,
and exact `nextAction`. Severity is `error` or `info`: only `error` findings make
`healthy` false or a source `degraded`. Readiness findings for archived
Definitions, which cannot run until restored, are `info`. The default page stops
at the first of 50 findings or 64 KiB. An explicit count is capped at 200; no response exceeds the absolute 1 MiB
check bound or the enclosing protocol-frame bound.

A partial result has `hasMore: true`, opaque `nextCursor`, structured
`nextRequest`, and a deterministic `nextAction` containing the exact equivalent
CLI command and protocol request. A complete page has `hasMore: false`, omits
the cursor and request, and says the evaluation is complete. Cursors bind the
effective limit, byte policy, offset, and fingerprint of the complete
multi-source evaluation. Changing the limit fails as
`PROTOCOL_CURSOR_MISMATCH`; any source-state change fails as
`PROTOCOL_CURSOR_STALE`. Restart without the cursor rather than combining pages
from different evaluations. Human output uses fixed lines for the same source,
summary, finding evidence, references, and actions carried by explicit JSON;
neither mode selects presentation from TTY state or opens a pager.
