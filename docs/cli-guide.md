# OMQueue CLI guide

This guide covers routine operator tasks with the delivered CLI. Use contextual
help for the exact invocation available in the installed version:

```sh
omqueue --help
omqueue definition --help
omqueue job retry --help
```

Help is offline and can be combined with `--json` without changing it from human
text. Operational commands use concise human output by default; add `--json` for
stable structured output.

For exact lifecycle, validation, pagination, Scheduler, Output, and recovery
contracts and edge cases, use the
[Queue protocol reference](queue-daemon-protocol.md).

## Run, find, edit, and read everyday work

With a responding Queue, submit a command directly rather than first writing a
Definition or Trigger document:

```sh
omqueue run --label 'Report' -- /absolute/path/to/report --format html
omqueue jobs
omqueue logs <job-id>
omqueue schedules
omqueue schedule edit <schedule-id> --at '2030-06-15T09:30:00-03:00'
```

`run` returns **acceptance, not completion**. Each invocation intentionally means
new work; an internal UUID supplies the interaction identity. No manual request
key, persistent client ledger, automatic transport retry, or cross-process
exactly-once guarantee is added. The receipt names the accepted Job and useful
next commands. JSON success is `{ ok: true, operation: "run", result }`, where
`result` contains the ordinary Quick Run outcome and managed Definition evidence.

### Literal command and standard input

`run` requires `-- EXECUTABLE [ARGS...]`. Every token after that delimiter belongs
to the executable, including `--help`, `--json`, another `--`, empty strings and
shell metacharacters. Before it, option values are consumed as values: for example,
`--label --help` sets that exact Label. Unknown, repeated and contradictory options
fail before effects. Help before the delimiter remains offline human text, even
with `--json` or `--stdin`, and never reads standard input.

The default working directory is the invocation directory; `--cwd DIR` resolves
relative to it and must name an accessible existing directory. An executable
containing `/` resolves against the selected working directory. A bare executable
resolves once from the caller's PATH into an absolute executable file, preserving
symlink spelling. This lookup does **not** forward that PATH or any other client
environment. The managed launcher uses the canonical Command environment, direct
executable/argv execution, 1 MiB canonical Trigger input, 64 MiB Output, 16 MiB
Result, one Attempt and no timeout. Lower Host ceilings retain existing readiness
rejection. No shell synthesis, tilde/variable expansion, alias/function lookup,
custom environment or application-specific forwarding is provided.

Without `--stdin`, the CLI does not read caller stdin and the target receives EOF.
With it, pipe or redirect well-formed UTF-8 through EOF, including an intentionally
empty value:

```sh
printf '%s' 'durable input' | omqueue run --stdin -- /usr/bin/wc -c
omqueue run --stdin -- /absolute/path/to/task < ./input.txt
```

Terminal and invalid UTF-8 input are rejected. Reading is bounded to 1 MiB and the
complete canonical Quick Run input must also fit that bound, including executable,
arguments, cwd and JSON escaping; usable stdin capacity is therefore smaller.
Preparation completes before managed provisioning. **Input is durable Queue data
and is unsuitable for Secrets.** `--label TEXT` uses the existing exact Label
contract; `--concurrency-key KEY` selects a managed Definition with that fixed key.
Managed discovery, readiness, relocation reconciliation and duplicate refusal
remain shared with Quick Run; this is not a second Runner.

### Run later

```sh
omqueue run --in 10m -- /absolute/path/to/task
omqueue run --at '2030-06-15T09:30:00-03:00' -- /absolute/path/to/task
omqueue run --cron '30 9 * * 1-5' --tz America/Sao_Paulo -- /absolute/path/to/task
omqueue run --in 1d --late-policy fire_once -- /absolute/path/to/task
```

Choose only one timing mode. `--in` accepts a strict positive integer followed by
`m`, `h` or `d`; a day means exactly 24 hours. After input and preflight, it converts
once and rounds upward to a whole UTC minute. This noninteractive option
explicitly authorizes that rounding; the receipt retains the exact converted
instant. `--at` requires a whole-minute ISO instant with Z or a numeric offset and
rejects an already-past instant at preflight, without predicting later delay or
host drift. One-time timing uses UTC and rejects `--tz`. Numeric five-field cron
requires explicit `--tz`; no next-fire calculation is offered. Scheduled Late
policy defaults to `skip`; `fire_once` is explicit. Immediate work rejects
`--late-policy`. There is no finite repetition or disabled-creation option.

Scheduled `run` applies then separately enables one ordinary Schedule. Its receipt
leads with saved identity, enabled status, canonical timing, zone, Late policy and
inspect/edit commands. JSON adds that timing under `result.timing`; relative work
also retains the original conversion evidence. Success still does not mean an
execution or business result completed.

A deterministic enable rejection exits nonzero with the saved disabled identity,
revision and exact repair diagnostic: JSON is emitted on stderr as
`{ ok: false, operation: "run", result }` with `outcome: "partial_success"`.
No rollback or replacement is attempted. Unknown enable outcome is **not** called
disabled: the error preserves the known saved identity and phase and directs
inspection. Ambiguous Trigger or Schedule-apply transport reports acceptance
unknown, retains bounded known interaction/Definition/Schedule evidence, and warns
against blind resubmission. Inspect `jobs --all`, `schedules --all`, or the named
identity after restoring connectivity before deciding what to do. A lost creation
response can leave an identity unknown; the CLI never invents it. Ordinary errors
retain the existing `{ ok: false, error }` shape and stable diagnostic codes,
without copying stdin or environment contents.

### Compact discovery and Output

`jobs` makes one bounded list request with a default page of 25 active or uncertain
Jobs (`queued,running,retry_wait,cancel_requested,unknown`). Unknown is not proof
of running execution. `--all` removes this state preset, not the bound; `--state`
replaces it. Both retain existing exact Label, Concurrency-key, limit and cursor
rules, with a maximum effective page of 200. Rows show complete identity, safely
quoted Label or `(unnamed)`, state, exact creation instant and latest outcome,
without listing every artifact identity.

`schedules` defaults to 25 enabled rules. `--all` includes normally discoverable
disabled and completed records, never archived identities or unbounded history;
`--status` replaces the preset. Rows show complete identity, Label, status, exact
instant or cron, zone and Late policy. Ordering remains canonical identity order,
not chronological next-to-run order. Both commands avoid per-row inspection and
make partial pages explicit with exact Bash/Zsh continuation commands. Keep the
same filters and effective limit while continuing. `--all` cannot accompany an
explicit state/status filter.

```sh
omqueue jobs --all --limit 25
omqueue jobs --state failed,unknown --label 'Report' --json
omqueue schedules --status enabled,disabled --limit 25
omqueue logs <job-id> --json
omqueue logs <job-id> --raw
```

`jobs --json` and `schedules --json` preserve the exact existing `job list` and
`schedule list` envelopes, respectively. Their old detailed human commands remain
available. `logs` uses the same Output-follow loop as `output follow`, beginning
with the latest visible Attempt and following later eligible Attempts. Human
chunks identify Attempt/stream and safely escaped UTF-8 or tagged Base64 without
repeated artifact IDs. NDJSON and explicit raw stdout/stderr retain existing
semantics, independent stream ordering, backpressure, terminal draining, unknown
incompleteness and explicit daemon loss. Ctrl-C stops observation, **not execution**;
successful observation is not business success. `output follow` stays unchanged.

### Existing automation

`bq`, other wrapper scripts and installed consumers stay unchanged. Native `run` is
not a transparent replacement for `bq`'s application environment, broader PATH,
fallback mode, finite batches or timing defaults. Do not migrate its Definitions
or reinterpret its opaque input merely to adopt these task-first commands.

## Load shell completion

Load the static completion script for the current Bash or Zsh session:

```sh
source <(omqueue completion bash)
source <(omqueue completion zsh)
```

Choose the command matching the current shell. Add that line to `~/.bashrc` or
`~/.zshrc` to load it in future sessions. The loaded completion is offline and
does not discover Queue-owned identities; supply Definition, Schedule, Job, and
artifact identities from CLI results. Native command completion consumes option
values literally and stops interpreting OMQueue options after `run`'s executable
delimiter. This does not add completion or interpretation of the target command.

## Configure and start the Queue

### One-command Linux setup

From a trusted source checkout, as the normal account that will own the Queue:

```sh
npm run setup:linux
```

Prerequisites: Node.js 24 or newer and npm on PATH, Bash, systemd with a reachable
user manager (normally provided by logging in), and network access to install the
locked npm dependencies. The command asks for `sudo` only if it needs to enable
lingering for this account, so the user service can start at boot and survive
logout. Do **not** run the setup command itself with `sudo`.

Setup installs dependencies, builds the checkout, creates private Queue paths,
and initializes the shared default Host configuration **only when absent**.
Existing configuration bytes, Jobs, Schedules, and history are retained. It
installs a Node-pinned launcher at `~/.local/bin/omqueue`, delegates to
`startup start`, and requires a healthy production `check`. It does not submit a
test Job, configure `bq`, reboot the machine, or claim application execution
succeeded. Repeat the same command after rebuilding the environment; an unchanged
user-service manifest does not cause a restart. After updating code in the same
checkout, explicitly run `omqueue startup restart` to load the new build.

```sh
export PATH="$HOME/.local/bin:$PATH" # Add to your shell profile if needed.
omqueue status
omqueue check
```

Keep the checkout and selected Node executable in place: the launcher and service
pin them. When `XDG_RUNTIME_DIR` is missing, setup uses `/run/user/UID`; the
installed launcher restores that same runtime default for later headless calls
while respecting an explicit caller override. An existing different `~/.local/bin/omqueue` is never overwritten;
inspect and move that file explicitly if you want this launcher instead. Existing
wrappers earlier on PATH remain earlier; use `~/.local/bin/omqueue` explicitly to
select this installation.

Setup tightens modes on its fixed, real, current-user-owned configuration/state
roots, runtime roots, database sidecars, configuration, user unit, and launcher.
It does not recursively walk history or change arbitrary parent directories.
Symlinks, hard-linked files, foreign ownership, or inaccessible entries are
reported together before permission repairs; setup never runs `chown`, takes
over a system service, or deletes the database. An existing system-level
`omqueue.service` blocks setup until an administrator resolves it. For a damaged
installation, back up the Queue and resolve the service identity before repairing
only the identified entries; `chmod` cannot fix a wrong owner.

If the user manager is unavailable, log in normally as that account. On a
headless host an administrator may need to enable lingering and start that
account's `user@UID.service` first. Then rerun setup; do not install OMQueue as a
system-wide root service.

### Manual configuration and startup

Create a strict version 1 Host configuration as described in
[Host configuration](host-configuration.md), then validate and apply it:

```sh
omqueue config validate ./host.json
omqueue config apply ./host.json
```

For attached operation, run the daemon in the foreground:

```sh
omqueue daemon run
```

On macOS or Linux, optional installed background operation uses the user startup
adapter instead:

```sh
omqueue startup status
omqueue startup start
omqueue startup stop
```

Run these commands as the account that owns the Queue, **without `sudo`**.
`startup start` creates the private startup manifest and enables the user service;
do not copy or link that manifest into `/etc/systemd/system`. On Linux, direct
service commands must use `systemctl --user`, not `sudo systemctl`: the latter
controls a different service manager and can run the same Queue as root.

For manual Linux installation without the setup command, enable lingering once
for the same account to start at boot and keep running after logout. This is the
administrator step; Queue commands still run without `sudo`:

```sh
sudo loginctl enable-linger "$(id -un)"
omqueue startup start
omqueue status
omqueue check
```

If startup reports `PRIVATE_PATH_UNSAFE`, first check that the service runs as the
Queue's owner. In particular, `expectedUid: 0` against another user's home is a
warning to fix the service identity, **not** to transfer that user's Queue to root.
Restore only the affected OMQueue entries to the intended owner; do not delete the
database, recursively change the home directory, or alternate ownership to satisfy
two competing services. Private Queue directories use `0700`, and sensitive files
use `0600`.

`startup status` remains useful before the Queue responds. It independently
reports manifest installation or drift, bounded launchd/systemd state, Queue
availability, and exact service-versus-Queue PID ownership without changing
service or file state. A responding foreground owner or PID disagreement is
never presented as healthy.

Configuration changes are not live-reloaded. Restart an installed daemon with
`omqueue startup restart`; stop and rerun `omqueue daemon run` for foreground
operation. Use `omqueue startup stop` only for a matching installed adapter-owned
daemon when background operation should remain stopped until explicit later
`startup start`. Stop retains integration and all durable Queue state, refuses
active Attempts and unresolved Execution holds, and never Cancels work. See
[user startup adapters](startup-adapter.md) for installation, reversible Stop,
and safe removal details.

## Open the local operator console

Launch the optional task-first browser Dashboard in a separate attached process:

```sh
omqueue web
```

The command binds only IPv4 loopback on an operating-system-selected ephemeral
port and prints one bounded authorized URL. It does not open a browser. Keep the
process attached and navigate to that exact URL. The first valid navigation
exchanges its high-entropy, one-time, in-memory bootstrap capability for the
process's only HttpOnly SameSite=Strict browser session cookie. Tabs sharing
that cookie share the session; a second independent browser session is rejected.
Stopping the command removes all bootstrap and session authority immediately.
There is no explicit port, remote-binding, or persistent-startup option.

The self-contained application shell and stylesheet ship with OMQueue and use no
CDN or external frontend. Delivered navigation contains Dashboard, Run, Jobs, Schedules, System, and an
explicitly Advanced Job Definitions destination. Run leads with Quick Run and
retains Trigger Definition as an explicit Advanced lane. No undelivered
destination, placeholder, or inert control is rendered.

The Dashboard uses only production Queue `status`, bounded `event catch-up`, and
acknowledged `watch` through the owner-private Queue protocol. Initial
synchronization and recovery from a cursor discontinuity read Queue events in
pages capped at 200. An ordinary reconnect resumes the last acknowledged watch
position and replays one event at a time under backpressure. Both paths refresh
complete supported status before the view calls itself current. Live events
invalidate the view, refresh status, and advance the confirmed cursor only after
the browser stream accepts the projection under backpressure. Watch heartbeats
also refresh status dimensions that can change without a durable event.

The page leads with plain current, recovering, degraded, partial, stale, or
unavailable state, the exact observation time, and the first useful next action.
Recovery, work depth, Dead Letters, and execution capacity each retain their own
health, exact timestamp, diagnostic, and action; one unavailable read does not
convert known dimensions into guessed failure or success. Truthful empty
evidence remains concise.

If the Queue connection drops, prior evidence is labeled stale while the console
reconnects from its last confirmed cursor. `EVENT_CURSOR_EXPIRED` and a changed
Queue-daemon owner source are shown explicitly. The console never silently skips
lost events: it exposes available and lost sequence bounds, restarts bounded
catch-up without the expired cursor, and retains the discontinuity in the
completed resynchronization evidence.

The Dashboard also shows six recent Jobs from one bounded canonical `job list`
request. These rows lead with Label or `(unnamed)`, public state, relative age,
latest outcome, and a lifecycle-valid read-only next-action description. They do
not inspect each Job. Expand **Recent Job pagination evidence** to copy the exact
bounded response and continuation action.

Open **Jobs** to query pages of 25 Jobs in deterministic newest-first order.
Public-state checkboxes preserve the existing OR-set filter; exact Label and
Concurrency-key fields compose with it using AND. **Next older page** follows
only the server-issued opaque continuation with the filters already applied to
that page. In both Jobs and Schedules, changing draft filter controls does not
change **Next**. Apply the filters or restart discovery to begin a new query
without the previous cursor. **Restart from newest** also avoids mixing changed
live membership into an older page journey.

Select one row or open a direct Job link by its stable identity to issue one
supported `job inspect`. While another Job loads, or if it is unavailable, the
previous Job is no longer actionable. Late responses cannot restore that older
selection. Terminal Output refresh updates both the selected evidence and its
lifecycle-valid controls.
The detail shows the complete captured Definition and canonical Trigger input
plus the Definition identity, immutable revision, and snapshot hash, lifecycle
next-action description, complete supported Attempt history, outcomes and
untrusted diagnostics, bounded stdout and stderr previews, and optional Result
reference. Expand the Job evidence to inspect and copy complete Job, Definition,
Schedule-origin, Attempt, recovery, revision, artifact, timestamp, diagnostic,
and raw structured evidence.

For a selected failed Job with no automatic progress, choose **Retry this
execution** to add one Manual Retry Attempt from its immutable snapshot. This
does not reset automatic Retry or use the current Definition. An unknown Job
offers the same action only after acknowledging that external effects may be
repeated. One interaction keeps its Recovery identity when browser transport is
retried; deliberately starting another recovery creates another identity.

For an unknown Job with an active Execution hold, choose **Release the hold** as
a separate acknowledgement-only action. It starts no Attempt and never changes
the unknown outcome. The console explains duplicate-effect risk before either
uncertain action, refreshes Attempt and hold evidence after effects, and keeps
exact Recovery identities, Schedule blockers, diagnostics, and next actions
copyable under progressive disclosure. Active, automatically progressing,
succeeded, and cancelled Jobs show their valid alternative rather than an
ineligible recovery control.

For a selected waiting or active Job, choose **Cancel Job** to review a guarded
confirmation. A `queued` or `retry_wait` Job becomes `cancelled` immediately and
will not start another Attempt. A `running` Job first records the request, asks
its Attempt supervisor for graceful and possibly forced process-tree
termination, and reports `cancelled` only after termination is confirmed.
Cancellation does not roll back completed, filesystem, network, remote, escaped,
or other external effects.

The action always uses the complete stable Job identity shown in the dialog,
never its Label or row position. If browser transport loses the response,
**Retry Cancellation** replays the same browser interaction and target instead
of creating a different intent. Accepted duplicates remain idempotent. The
selected detail stays visible after rejection, Queue daemon loss, or a terminal
race; expand **Cancellation intent, diagnostic, and refreshed evidence** for the
exact interaction and Job identities, Queue diagnostic, timestamps,
Cancellation request, refreshed Attempt outcome, and next action. Cancellation
is not offered for lifecycle-ineligible Jobs.

Choose **Start observation** to follow that selected Job's live Output in one
browser observation. It starts at byte zero of the latest Attempt visible at
that moment, skips older Attempts, and follows later eligible Attempts in order.
Starting before claim waits for the first Attempt. **Standard output (stdout)**
and **Standard error (stderr)** have independent byte cursors and bounded,
keyboard-focusable panes; their visual position does not claim ordering between
the streams.

Each bounded chunk remains tagged UTF-8 or Base64. Terminal escapes, control
bytes, binary payloads, and arbitrary user text are shown only as escaped or
labeled text and never inserted as markup. Expand **Output byte, artifact,
range, encoding, and terminal evidence** for current Attempt, artifact, cursor,
endpoint, encoding, and completion details. The panes may remove older rendered
text to keep the browser bounded; this does not change retained Queue artifacts
or bytes already transported.

Keep the observation open until it reports that all proven terminal totals were
drained. At that point the selected Job lifecycle and Attempt history refresh
from the same frozen terminal observation, while progressive evidence preserves
each observed stream cursor and proven total. `OUTPUT_FOLLOW_INCOMPLETE` means
an unresolved unknown Job could not
prove complete Output. Queue daemon loss ends the observation explicitly and
does not reconnect automatically. **Stop observation** disconnects only the
browser view and never changes Queue work. A Manual Retry accepted after a
terminal observation requires **Start new observation**.

Expand **Technical evidence, freshness, and resynchronization** with the keyboard
or pointer to inspect and copy complete identities, status dimensions, exact
timestamps, diagnostic codes, available event bounds, the catch-up limit and
page count, confirmed or pending cursor, source owner, evidence, and next
actions.

The initial loading state remains visible until complete supported-state
synchronization succeeds. The semantic shell distinguishes loading, empty,
current, stale, partial, unavailable, success, warning, and dangerous patterns
without color alone. It
provides visible keyboard focus, accessible names, reduced-motion behavior, and
a narrow-window layout without page-level horizontal scrolling. Only bounded
technical evidence may scroll horizontally. Browser-visible Queue values are
escaped untrusted text.

The Dashboard includes six Schedules from one bounded canonical `schedule list`
request. Open **Schedules** to query pages of 25 by exact current status and one
exact case-sensitive Label. Multiple statuses use the Queue's OR-set semantics;
Label composes with them using AND. Duplicate Labels retain every stable
Schedule identity. **Next Schedule page** follows only the server-issued opaque
continuation, while **Restart discovery** starts from current membership.
Archived Schedules remain excluded from normal pages.

Rows lead with Label or `(unnamed)`, exact `at` or numeric cron timing, time zone,
Late policy, status, Definition identity, and the useful future-Occurrence action
or completed one-time Occurrence and Job link. This evidence comes directly from
canonical summaries: the browser does not inspect each row, interpret wrapper
input, or calculate a next-fire instant.

Select one stable Schedule identity to load its immutable revision and Trigger
input plus available one-time completion Occurrence evidence. The same selected
journey loads the referenced Definition's observed fixed command and revision
through production Queue inspection. Enter a complete identity in **Inspect a
stable identity directly** to inspect an archived Schedule omitted from normal
discovery. Complete Schedule and Definition identities, revisions, exact
timestamps, Trigger input, Occurrence links, command, and raw selected evidence
remain escaped, copyable, and progressively disclosed.

The same page provides the guided create and revise editor described below and,
for one selected stable Schedule identity, only the lifecycle actions valid for
its authoritative current status. A disabled Schedule may be enabled or
archived, an enabled Schedule may be disabled or archived, and an archived
Schedule may be restored. Completed one-time Schedules remain inspectable with
no lifecycle action. Every confirmation explains that Schedule status controls
only future Occurrences: accepted Jobs and Execution holds remain unchanged and
require separate Job Cancellation when intended. Neither lifecycle
administration nor Cancellation implies rollback of completed or external
effects.

Open **System** to diagnose availability without reducing the installation to
one red or green result. Queue response, disk-versus-loaded Host-configuration
drift, storage, migration, Startup-manifest integration, bounded platform state,
and Queue ownership are separate plain-language dimensions with independent
freshness and next actions. Expand the complete evidence for exact Queue owner
and service PIDs, manifest digests, manager state, diagnostics, timestamps, and
actions.

System shows **Start background operation** only when current observation admits
installation, convergence, or a stopped service without foreground or mismatched
ownership. It shows **Restart the installed Queue daemon** only for a matching
installed adapter-owned daemon. Start and Restart have separate confirmations.
Before either effect, the dialog explains the expected verified outcome: the
platform service PID must own a ready Queue. Restart also explains that the
attached console and independent active Attempt supervisors remain available.
No success is shown while recovery or PID verification is incomplete.

**Stop background operation** appears only for the same matching installed,
running, adapter-owned Queue that admits Restart. Its confirmation asks the plain
operator question first: keep this integration and durable Queue state but stop
background operation until explicit Start? It explains before effects that every
active Attempt and unresolved Execution hold blocks Stop, no Job is Cancelled,
foreground operation is never signalled, and Host configuration, database, Jobs,
Schedules, artifacts, and history remain. Exact identities, blockers,
diagnostics, and partial recovery stay available under progressive evidence.

One browser interaction remains bound to its action and observed ownership across
an ambiguous HTTP response. Use **Retry unchanged Startup interaction** after
transport loss; the console returns its retained settled result and never invokes
a second platform action. Changed ownership or intent requires a fresh System
observation and confirmation. Exact Startup diagnostics and foreground-daemon
terminal guidance remain under progressive evidence. System has no repair, raw platform-command, or Host-configuration editing
control. Start, Restart, and Stop change no durable Queue state. **Remove Startup
integration** is a separate control in **Dangerous administration**, never a Stop
control.

System stays available when Queue-dependent dimensions fail because Startup
status is observed directly through the existing read-only Startup module. A
responding Queue is correlated with the observed service PID; foreground
ownership and PID disagreement remain explicit. Failed platform observation is
bounded and never replaced with raw manager output or guessed current state.

**Remove Startup integration** is available only for a matching installed,
running, adapter-owned Queue. Its confirmation identifies the exact launchd or
systemd target and manifest path and states before effects that Host
configuration, Jobs, Schedules, artifacts, and history remain. It fails closed
when the Queue is unavailable, never Cancels Jobs, and lists every active Attempt
blocker through **Next active Attempt blockers** under the same browser
interaction. Wait for terminal completion or Cancel the identified Job
explicitly and confirm termination before starting a fresh removal attempt.

After a blocker-free admission pause, OMQueue stops and removes only the owned
platform integration. The result distinguishes no platform change, complete
removal, and partial cleanup. **Retry unchanged Startup interaction** replays the
settled outcome without another removal; follow the exact displayed Startup
recovery sequence after service-control, manifest-cleanup, or user-manager reload
failure. A later Start reinstalls integration against the preserved Queue state.

The console remains available when the Queue daemon is down and explicitly
reports `QUEUE_DAEMON_UNAVAILABLE`; it never reads SQLite, artifacts, runtime
files, logs, or process state. The web listener is separate from the Queue daemon
and exposes only the selected identity-bound task intents described above, not a
raw Queue or platform-manager proxy. Its Startup route accepts only the closed
Start, Restart, Stop, or Remove integration interaction shape described above, with a
Queue-issued cursor only for bounded Stop or removal-blocker continuation.
Selected-Job Output observation
uses only supported bounded Queue reads; guarded Cancellation and recovery use
only the production `job cancel`,
`job retry`, `job execution-hold release`, and refreshed `job inspect`
operations.
Strict Host, Origin, session, same-site, method, media-type, and closed-body
checks reject unauthorized or unsupported mutation requests before Queue effects.
No permissive CORS, a restrictive Content Security Policy, and a path-scoped
process-session cookie protect its local authority.

Use `omqueue web --json` when a launcher needs the same single authorized URL in
bounded structured startup output. The command still remains attached and does
not auto-open a browser.

### Run or schedule one command with Quick Run

Open **Run** for the primary **Quick Run** journey. Enter one target executable,
add each literal argument in its own field, and provide an absolute working
directory. Optional UTF-8 standard input, Job Label, and fixed Concurrency key
remain separate values. There is no shell-expression field, shell synthesis, or
executable-name denylist.

Standard input is durable Trigger data retained in Queue history. Do not put
Secrets in it. Quick Run does not accept environment maps, Secret fields, `.env`
loading, PTYs, interactive or binary input, or application-specific environment
forwarding. The packaged OMQueue launcher executes the target directly with the
same canonical Command environment used by ordinary commands.

On first use for an exact optional Concurrency key, the console creates a
disabled ordinary managed Definition, checks its readiness, enables it, and
submits one ordinary Trigger. Later console processes reuse its stable identity.
The managed contract fixes the documented default Host ceilings—1 MiB Trigger
input, 64 MiB Attempt Output, and 16 MiB Result—plus `maxAttempts: 1` and no
Execution timeout. A Host configured below those ceilings returns the ordinary
readiness failure and creates no Job.

Management remains visible under **Managed Definition, readiness, Idempotency,
and Job evidence** and in Advanced Job Definitions. Recognition uses the
reserved `omqueue:managed-quick-run:v1` package marker in the ordinary fixed
payload plus the exact optional Concurrency key, not the installed launcher
path. A package relocation or marker-preserving managed-payload change creates
one current-base revision on that identity. A stale revision is not retried.
Archived Definitions and Definitions whose marker was removed are not reclaimed.

If multiple active marker/key candidates are observed, Quick Run refuses before
enablement or Trigger submission and lists every candidate identity. Inspect
those identities and either archive all but one or revise all but one to remove
the reserved marker; OMQueue never merges or deletes them automatically. This
bounded discovery is not an atomic cross-console uniqueness claim: a late
competing console may create another candidate after one identity was selected,
and that selected interaction may finish once, but later discovery refuses.

Choose **Now** to create an immediate Job, or choose an ordinary durable
Schedule: one exact ISO instant, one strict positive relative delay, or numeric
five-field cron. Every Schedule uses an explicit IANA time zone and `skip` or
`fire_once` Late policy. Relative timing is rounded upward once and shown as a
future whole-minute UTC instant for confirmation before Queue submission. Cron
accepts five numeric fields only; seconds, names, aliases, natural language,
next-fire prediction, and finite repeated one-time batches are unavailable.

Scheduled Quick Run applies one ordinary Schedule targeting the stable managed
Definition identity, then enables it only when requested. If enablement fails,
the result is partial success: the disabled Schedule identity and immutable
revision remain durable alongside the exact Queue diagnostic and repair action;
nothing is rolled back. An unavailable or ambiguous enable response does not
claim that the Schedule stayed disabled; retry the same interaction so the Queue
can return its authoritative idempotent state. Expand evidence to inspect
complete Schedule and managed Definition identities, immutable/current revisions,
fixed limits, Retry, timeout absence, Concurrency key, canonical timing, and
Trigger input.

One deliberate interaction remains stable through relative preview, apply,
optional enablement, and exact browser transport retries. Replay creates neither
another Job nor another Schedule identity or revision. Command and timing fields
lock at the first preview or submission so the visible values match that request.
After a preview, use **Edit as new request** to unlock the preserved values and
choose different work; a new relative request receives a new conversion. Editing
is unavailable while a request is in flight. After an unconfirmed submission,
retry unchanged to preserve its identity. Choosing a new request instead requires
confirmation that earlier effects are not undone and duplicate work is possible.

Known success offers **Open Job and logs** or **Open Schedule**, including a
Schedule whose enablement was rejected. It no longer promotes replay. Choose
**Start another Quick Run** only for deliberate new work. Immediate acceptance
returns the stable Job identity and initial state without waiting for Dispatch
or completion.

### Trigger an existing Job Definition from Run

Open **Run** for the explicit Advanced **Trigger Definition** lane. Select one
stable enabled Job Definition from bounded canonical discovery, enter exactly
one JSON value, and optionally supply a Job Label. The complete identity selects
the effect; the Label never does. This lane cannot edit the Definition command,
evaluate shell text, or forward an arbitrary Queue operation.

The JSON editor preserves your text after malformed input, schema rejection,
oversized input, a disabled-Definition race, Startup recovery, Queue
unavailability, or transport loss. OMQueue validates against the selected
current immutable revision without coercing types, inserting defaults, removing
fields, or rewriting input. Every returned input path, schema path, code,
keyword, evidence item, cursor, and next action appears beside the editor and in
copyable progressive evidence. Choose **Next validation findings** to continue a
bounded rejection with the exact same request.

The first deliberate submission creates one Trigger Idempotency identity and
keeps it for exact transport retries and validation continuation. Exact replay
returns the original durable Job even after a later Definition revision. If the
Definition, input, or Label changes under that interaction, OMQueue reports
`IDEMPOTENCY_CONFLICT` rather than silently creating another Job or key. Choose
**Start a new Trigger** explicitly for deliberately changed or repeated work;
the form values remain available.

Successful submission reports the stable Job identity, captured Definition
revision, and initial `queued` state immediately. It does not wait for Dispatch,
an Attempt, or completion. Expand **Trigger Idempotency, revision, validation,
and Job evidence** to inspect and copy the complete interaction identity,
revision, exact timestamps, diagnostics, continuation, input and snapshot
digests, Label, and durable Job result.

### Create or revise a Schedule in the browser

Select an existing Schedule and choose **Edit schedule**, change its time or
optional name (Label), then **Save changes**. The form opens with current values;
you do not register the work again. Edits change future scheduled work; already
accepted Jobs and past executions retain what actually ran. Enabled Schedules
stay enabled and disabled Schedules stay disabled without another enable step.

Timing, time zone, and name lead the form. **Advanced: execution and missed times**
retains Definition selection, exact JSON Trigger input, and Late policy. Untouched
values remain unchanged in meaning, including opaque input from external clients.
**Technical details** contains read-only identity and base revision, managed by
the console rather than the operator. The editor never changes the Definition's
command or interprets application-specific input fields.

Schedules created by Web or native **Quick Run** also offer **Scheduled command**
fields when the selected Definition marker and input shape are recognized. Change
the executable, add/remove literal arguments, or change the absolute working
directory and optional UTF-8 standard input, then save the same Schedule. Each
argument field is one literal value, including empty strings and line feeds—not a
shell command. There is no tilde/variable expansion or environment forwarding.
The shared managed launcher Definition and other Schedules stay unchanged.

Check **Supply standard input** to include a string, even when empty; uncheck it
to omit stdin. Input becomes durable Queue data and is unsuitable for Secrets.
Binary and interactive input are unsupported. Exact JSON in Advanced is a
read-only view of the command draft while guided fields are active. Choose
**Edit exact JSON** to edit that same draft directly, or **Use command fields**
to return after strict shape validation. Changing the Definition explicitly
switches to exact JSON and preserves your input for review; reload its selected
evidence before expecting guided editing for a different Definition.

Unrecognized versions, unknown fields, unavailable Definition evidence and
application/bq payloads stay opaque. Values containing CR/CRLF, or line breaks in
executable/cwd, also stay in exact JSON with an explanation: browser controls
could otherwise normalize them. Use JSON escapes for those values. A time/name-only
save preserves them exactly. Original Label line breaks are also retained on
unrelated edits; the form explains when its single-line name field cannot display
them. Editing the name explicitly replaces that Label.

**Create a Schedule** remains a compact visible action. Creation opens the
advanced execution fields and offers explicit post-apply enablement. Direct
identity lookup, including archived Schedules, is under **Advanced: find by
identity**. Archived Schedules must be restored before ordinary editing; completed
one-time Schedules remain history and cannot be moved to another instant.

For one-time work, enter an exact ISO 8601 instant with `Z` or a numeric offset
and zero seconds. For recurring work, enter five numeric cron fields. **Relative
delay** accepts a strict positive decimal plus minutes, hours, or days. Before
Queue submission the gateway converts that delay once, rounds upward to an exact
whole-minute UTC instant so it cannot run early, and reports the converted
instant. The Queue Scheduler receives only that canonical exact instant; natural
language and browser next-fire prediction are not accepted.

Apply stores configuration only. New Schedules are disabled at revision 1,
identical identified content converges, current-base changes append one immutable
revision, and stale different content is rejected without automatic rebase. Your
form values and field-local exact diagnostic paths remain after malformed JSON,
Label, zone, cron, Trigger-schema, resource-limit, stale-base, recovery, or daemon
rejection.

For creation, select **After apply succeeds, separately enable future
Occurrences** only when you intend both steps. The console performs ordinary
`schedule apply` first and then production `schedule enable`. If enablement fails, the result is durable
partial success: the applied Schedule remains disabled and its complete identity,
revision, exact Queue diagnostic, and repair action are shown. Nothing is rolled
back. Retry unchanged after transport loss to retain the same browser interaction
and converted instant; deliberately changed content starts another interaction.
A successful creation turns the same form into editing that returned identity.
Every successful save advances its internal base, so the next deliberate edit
works without reopening or recreating the Schedule. A saved relative delay becomes
its exact stored instant in the form, so a later name-only edit does not move it;
newer unsaved timing changes remain untouched. An unchanged resubmission
retains the original request and interaction; a changed draft uses a new
interaction only after a known outcome. After browser response loss, **Retry
unchanged save** resends the original request, not later draft changes. Once its
outcome is known, save those preserved changes deliberately. A concurrent edit
requires reloading current details; the console never automatically rebases, and
your unsaved input remains visible.

Schedule disable, archive, and restore remain outside the content editor and
appear only after authoritative inspection under **Future Occurrence
administration**. Before enabling, the Queue requires the current Definition to
remain enabled and the stored Trigger input to satisfy its current schema and
byte ceiling; every returned blocker path, diagnostic, and repair action remains
copyable. Disable and archive stop only future Occurrences. Archive removes
normal discovery while preserving stable identity, immutable revisions,
Occurrences, Jobs, Execution holds, and direct inspection. Restore always
returns disabled. Repeated or replayed actions retain exact changed/no-op results,
and a concurrent status difference is shown beside refreshed current controls.

### Inspect Advanced Job Definitions in the browser

Open **Advanced → Job Definitions** to browse canonical pages of current enabled
and disabled Definitions. **Next Definition page** follows only the Queue-issued
opaque continuation; **Restart discovery** deliberately starts again. Rows lead
with the current executable purpose, administrative status, readiness, freshness,
and inspection action while retaining the complete stable identity and current
revision without inspecting private files.

Select a row, or enter a complete identity under **Inspect a stable identity
directly**. Direct inspection works for archived Definitions omitted from normal
discovery. The selected current or historical immutable revision leads with its
fixed executable purpose, current administrative status, readiness, freshness,
and one next action. Fixed literal arguments, working directory, complete Trigger
input schema, resource limits, Retry policy, Execution timeout, Concurrency key,
identity, revision, and raw evidence remain copyable under progressive
disclosure. Documents and diagnostics are inserted only as untrusted text.

Readiness findings retain exact paths and repair actions in bounded pages.
Continuation follows the Queue-issued cursor; changed Definition or host source
evidence fails as `PROTOCOL_CURSOR_STALE` instead of mixing evaluations.
Revision history is also bounded and each selection requests that exact immutable
revision. The Schedule reference panel uses bounded production `definition
schedule references` pages to show each current Schedule identity and revision,
its administrative status, whether transition protection is active, compatibility
with the selected Definition revision, and every exact bounded Trigger finding
with its path and repair action. Continuation is byte- and count-bounded and fails
as `PROTOCOL_CURSOR_STALE` if any current Schedule reference, revision, status, or
input changes between pages. It performs no transition and does not predict future
host drift.

**Download portable JSON** returns only the selected revision's portable apply
document. It excludes local Definition identity, base revision, private Queue
files, and runtime evidence, and remains an inert document rather than another
live source of truth.

### Create or revise a Job Definition in the browser

Choose **Create a Job Definition** for a new disabled identity, or inspect a
current non-archived revision and choose **Revise this current contract**. The
sectioned editor exposes every supported apply field: stable identity and base
revision, executable, literal JSON argument vector, working directory,
self-contained Draft 2020-12 Trigger schema, all three resource limits, maximum
automatic Attempts, and optional Execution timeout and literal Concurrency key.
It has no shell, custom environment, Secret, external-schema, or raw-protocol
field, and it inserts no hidden Definition default.

Creation leaves identity and base revision empty and returns one disabled stable
identity at revision 1. Revision prefill carries the current identity and base.
Identical identified content reports the current revision without duplication;
a current-base difference creates exactly one immutable revision. A stale
different update remains rejected without automatic rebase. Applying never
executes work or changes Definition lifecycle.

Enabled updates must remain host-ready and compatible with every enabled
Schedule. Readiness, resource-ceiling, and Schedule compatibility rejection
appears before mutation with exact field paths and repair actions. Use **Next
compatibility blockers** to follow a Queue-issued bounded continuation; the same
interaction, complete document, page limit, and cursor remain bound throughout.
The raw evidence disclosure preserves exact identities, revisions, timestamps,
codes, findings, and next actions.

The form keeps every value after local validation, readiness, compatibility,
stale-base, or daemon failure. **Retry apply** retains one browser interaction
identity for unchanged content. A successful creation response is retained for
ambiguous HTTP replay, while identified content relies on ordinary convergent
Queue apply. Deliberately changing a value starts a new interaction rather than
silently reusing an old intent. Applying never combines content revision with a lifecycle change. If the Queue
daemon is unavailable, the attached shell and entered form stay available with
exact `QUEUE_DAEMON_UNAVAILABLE` evidence.

### Change whether a Job Definition accepts future Triggers

Select a Definition to see only the action valid for its current administrative
status: **Allow future Triggers** and **Archive from discovery** while disabled,
**Prevent future Triggers** and Archive while enabled, or **Restore as disabled**
while archived. Selecting an immutable historical revision does not change the
complete stable Definition identity targeted by the action. Every action shows
that identity and asks for confirmation.

The confirmation explains the important boundary before effects: Definition
status controls only future manual and Schedule-produced Triggers. It never
Cancels or rewrites Jobs the Queue already accepted. Use explicit Job
Cancellation separately when that is intended.

Enable performs a fresh readiness check against the current revision and current
host evidence. A rejection leaves status unchanged and shows the bounded
`DEFINITION_NOT_READY` findings, exact paths, and repair actions; use the
selected Definition's readiness continuation for additional pages. Disable stops
future Triggers only. Archive removes normal discovery while preserving stable
identity, immutable revisions, history, direct inspection, references, and
accepted Jobs. Every enabled Schedule reference blocks Archive atomically as
`DEFINITION_IN_USE`; **Next archive blockers** follows the Queue-issued bounded
continuation without changing any Schedule. Restore returns the Definition to
normal discovery as disabled and performs no readiness check or hidden
enablement.

A lost browser response can retry the same interaction and target. The attached
console shares an in-flight request and retains its first successful lifecycle
result, so transport replay never invokes another transition. A deliberate new
interaction against a Definition already in the requested status returns the
Queue's stable no-op without another lifecycle event. Success, rejection, Queue
unavailability, and concurrent status change refresh exact canonical Definition
evidence. If refreshed status differs from the retained lifecycle result, the
console reports both explicitly and leads with the current controls. Expand
**Lifecycle interaction, diagnostic, and refreshed evidence** to copy complete
identities, status, revision, timestamps, diagnostic findings, cursor, and next
action.

## Administer Job Definitions

Apply a portable Definition document, check its host readiness, and enable it
before submitting work:

```sh
omqueue definition apply ./definition.json
omqueue definition readiness <definition-id>
omqueue definition enable <definition-id>
```

Discover and inspect stored Definitions and their immutable revisions:

```sh
omqueue definition list --limit 25
omqueue definition inspect <definition-id>
omqueue definition revisions <definition-id> --limit 25
omqueue definition export <definition-id> > definition-export.json
```

Use `definition disable` to prevent future Triggers, `definition archive` to
remove a Definition from normal discovery while preserving history, and
`definition restore` to restore it as disabled. Run each operation with
`--help` before an administrative transition.

## Submit and find Jobs

Submit a manual Trigger with a caller-chosen Idempotency key:

```sh
omqueue trigger <definition-id> ./input.json \
  --idempotency-key <caller-key> [--label <text>]
```

Successful submission returns after durable Job acceptance; it does not wait for
execution. `--label` optionally records immutable presentation text on the Job.
A supplied Label must contain non-whitespace well-formed Unicode, contain no null
byte, and fit within 256 UTF-8 bytes; accepted text is preserved exactly. Preserve
the key, input, and exact Label absence or value when retrying the same
submission. A Label-only change under the same key conflicts; use a new key for
an intentional new execution. Structured Trigger and Job inspection output omit
an absent Label and preserve a present Label. Human output shows `(unnamed)` for
absence and safely quotes supplied text.

List a bounded page of current Jobs, optionally filtering by public state, the
captured Concurrency key, or one immutable Label, then inspect one Job's
structured evidence:

```sh
omqueue job list --state queued,running --limit 25
omqueue job list --concurrency-key <key> --limit 25
omqueue job list --label <label> --limit 25
omqueue job inspect <job-id>
```

`--label` accepts exactly one valid Label under the same 256-byte contract as a
manual Trigger and matches it exactly, case-sensitively, and without trimming or
Unicode normalization. Unlabeled Jobs do not match. Repeated Labels return every
matching stable Job identity, while a valid unmatched Label succeeds with an
empty complete page. There is no substring, prefix, fuzzy, case-folded, or
normalized search. Label, state, and Concurrency-key filters combine with AND;
multiple states retain OR semantics.

Follow the returned continuation action with the same exact Label, captured
Concurrency key, normalized complete state set, and effective limit when a page
has more results. The opaque cursor binds only a SHA-256 digest of Label text and
continuation diagnostics do not expose it. Each Job list row already carries its
safely presented Label, or `(unnamed)`, and either no latest Attempt or the
highest persisted Attempt's state, timestamps, outcome,
separate stdout and stderr artifact identities, and optional Result artifact
identity. Use the stdout and stderr identities directly with `output read` for
routine recent observation. Inspection remains the bounded source for complete
Attempt history and Output previews without requiring access to Queue files or
SQLite.

## Read Output

Read one safe structured chunk from a stdout or stderr artifact identity found
through Job discovery or inspection:

```sh
omqueue output read <artifact-id>
omqueue output read <artifact-id> --cursor <byte-offset> --json
```

Only request raw mode when exact arbitrary bytes are appropriate for the
receiver:

```sh
omqueue output read <artifact-id> --raw > output.bin
```

Raw mode and `--json` are incompatible. `output read` remains one bounded
snapshot rather than a live-follow interface.

Follow one Job through one long-lived CLI process when live observation is
needed:

```sh
omqueue output follow <job-id>
omqueue output follow <job-id> --json
omqueue output follow <job-id> --raw
```

Human mode emits terminal-safe lossless tagged chunks, and `--json` emits the
equivalent stable NDJSON frames. Each frame identifies the Job, Attempt,
artifact, stream, byte range, observed endpoint, and a tagged UTF-8 or Base64
payload. Explicit `--raw`, which is incompatible with `--json`, adds no Queue
presentation bytes on successful observation: captured stdout goes only to
process stdout and captured stderr only to process stderr.

Follow may start while the Job is queued. It begins at byte zero of the highest
Attempt visible at invocation, never replays older Attempts, and observes later
Attempts created before it sees a terminal Job. Each Attempt and stream keeps an
independent byte cursor; reads stay within 65,536 bytes and wait for the matching
output destination's backpressure. There is no cross-stream ordering guarantee.

A succeeded, final failed, or cancelled Job exits follow successfully only after
its observed terminal Output totals drain. Cancellation before any Attempt
produces no bytes. Observation success is independent of Job outcome. An
`unknown` Job without terminal Output evidence drains its current snapshots and
fails with `OUTPUT_FOLLOW_INCOMPLETE`; inspect for late evidence and start a new
invocation. A Manual Retry accepted after terminal observation also requires a
new invocation. Follow does not reconnect automatically after daemon loss and
never reads SQLite, artifact files, runtime files, or process state directly.

## Edit an existing Schedule

Find the work, then change only what you need. No apply document or manually
chosen revision is required:

```sh
omqueue schedule list --status enabled,disabled --limit 25
omqueue schedule edit <schedule-id> --at '2030-06-15T09:30:00-03:00'
omqueue schedule edit <schedule-id> --cron '30 9 * * 1-5' --tz America/Sao_Paulo
omqueue schedule edit <schedule-id> --tz UTC
omqueue schedule edit <schedule-id> --label 'Morning report'
omqueue schedule edit <schedule-id> --clear-label --json
```

Supply at least one change option. `--at` and `--cron` are mutually exclusive;
changing mode removes the previous timing field. Zone-only and Label-only edits
preserve the timing mode. `--at` requires an ISO instant with an explicit offset
and whole-minute precision; cron remains numeric five-field syntax. `--label`
uses the existing exact 256-byte Label contract and cannot accompany
`--clear-label`. Duplicate, unknown, contradictory, or malformed options fail
before mutation. An omitted Label option preserves the existing Label.

The CLI inspects the current Schedule and applies a complete document under its
same identity and observed base revision. Definition reference, opaque Trigger
input, Late policy, and every unmentioned setting remain unchanged. Enabled stays
enabled; disabled stays disabled. No provisioning, implicit lifecycle change,
Cancellation, or replacement Schedule is performed. Identical saves converge
without another revision. The receipt reports saved timing, zone, Label, status,
and the complete identity; `--json` returns the ordinary apply result under
`operation: "schedule edit"`.

A stale edit fails with `SCHEDULE_UPDATE_REJECTED`: reload current details and
choose your edit again, rather than entering a revision number or overwriting
someone else's changes. There is no automatic retry or rebase. Observed archived
Schedules are refused with `SCHEDULE_ARCHIVED`; restore them as disabled before
ordinary editing. The Queue remains authoritative for races after inspection,
including a one-time Schedule completing while an edit is in flight. Completed
one-time timing cannot be changed. Already accepted Jobs and history are never
rewritten by an edit.

**Portable export is not an edit workflow.** It intentionally omits local identity
and base revision. Reapplying an edited export without those fields creates a new
Schedule. Existing `schedule apply`, inspect, export, revision and lifecycle
interfaces remain available for integrations and advanced administration.

## Administer Schedules

Apply a portable Schedule document and explicitly enable future Occurrences:

```sh
omqueue schedule apply ./schedule.json
omqueue schedule enable <schedule-id>
```

Use bounded discovery and direct inspection for routine administration:

```sh
omqueue schedule list --limit 25
omqueue schedule list --status enabled,disabled --limit 25
omqueue schedule list --label <label> --limit 25
omqueue schedule inspect <schedule-id>
omqueue schedule revisions <schedule-id> --limit 25
omqueue schedule export <schedule-id> > schedule-export.json
```

A Schedule apply document may include one optional top-level `label` for
operator presentation. It must contain non-whitespace well-formed Unicode,
contain no null byte, and fit within 256 UTF-8 bytes. Accepted text is preserved
exactly. Change it through an ordinary immutable revision; remove it by omitting
`label` from the next apply document. Human inspection shows `(unnamed)` when it
is absent and safely quotes supplied text. Structured inspection and export omit
an absent Label and preserve a present Label exactly. Each fired Occurrence
copies the exact Label or absence from its recorded immutable Schedule revision
into the resulting Job. Later Schedule Label changes or removal affect only
future Occurrences; accepted Jobs keep their Label through Retry, Cancellation,
recovery, and daemon restart. Stable Schedule identities, not Labels, remain
authoritative for every operation.

Each `schedule list` row already contains its current safely presented Label or
`(unnamed)`, Definition identity, status, exact `at` or `cron` timing, time zone,
Late policy, identity timestamps, and any one-time completion Occurrence and Job
links. Structured `--json` output preserves a present Label and omits absence.
Use `--status` with one or more exact lowercase `enabled`, `disabled`, or
`completed` tokens joined by commas. Multiple statuses use OR semantics;
duplicates and input order normalize to that public order. Whitespace, empty
segments, separators at either end, case variants, `archived`, and unknown
values are rejected. Archived Schedules remain outside normal discovery, and a
valid filter with no matches succeeds as an empty complete page.

`--label` accepts exactly one valid Label under the same 256-byte contract as a
Schedule apply document. It matches the current immutable Schedule revision
exactly and case-sensitively without trimming or Unicode normalization.
Unlabeled Schedules do not match. Repeated Labels return every matching stable
Schedule identity; an unmatched valid Label succeeds with an empty complete
page. There is no substring, prefix, fuzzy, case-folded, or normalized search.
Label and status filters combine with AND while multiple statuses retain OR.
Archived Schedules remain excluded.

The bounded page excludes Trigger input, wrapper-specific command rendering, and
computed next-fire predictions, so routine discovery does not require a separate
`schedule inspect` request for every row. Follow the returned continuation action
with the same exact Label, complete normalized status set, and effective limit.
The opaque cursor binds only a SHA-256 digest of Label text and does not expose
it. Each page evaluates current Label revision and status at request time while
preserving its ascending Schedule-identity anchor; a rich page may stop before
its requested record limit to stay within the Queue protocol frame bound.

`schedule disable` prevents future Occurrences, `schedule archive` removes the
Schedule from normal discovery while preserving history, and `schedule restore`
restores it as disabled. These operations do not cancel existing Jobs; use
explicit Job Cancellation when needed.

## Cancel and recover Jobs

Request durable Cancellation by Job identity:

```sh
omqueue job cancel <job-id>
```

Cancellation does not roll back completed or external effects. Inspect the Job
to observe its resulting evidence.

For an eligible failed Job, add one Manual Retry Attempt from its immutable
snapshot with a caller-chosen Recovery idempotency key:

```sh
omqueue job retry <job-id> --recovery-key <recovery-key>
```

An unknown Job requires explicit acceptance of possible duplicate effects:

```sh
omqueue job retry <job-id> --recovery-key <recovery-key> \
  --acknowledge-duplicate-effects
```

To release an unknown Job's Execution hold without starting another Attempt,
use the separate acknowledgement-only operation:

```sh
omqueue job execution-hold release <job-id> \
  --acknowledge-duplicate-effects
```

Release preserves the unknown outcome. Inspect the Job and read
`omqueue job retry --help` and `omqueue job execution-hold release --help`
before choosing between another Attempt and hold release. After startup proves
from trusted host-boot identity that a prior local process tree ended, the Job
may be `unknown` with no Execution hold and durable
`terminationEvidence: "host_reboot"`; no release is then needed, no new Attempt
was started, artifact retention starts at that reconciliation, and Manual Retry
still requires explicit duplicate-effect acknowledgement.
