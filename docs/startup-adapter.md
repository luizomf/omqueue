# User startup adapters

On macOS and Linux, install, converge, start, and verify optional background
Queue startup with one command:

```sh
omqueue startup status
omqueue startup start
omqueue startup restart
omqueue startup stop
omqueue startup remove

# Add --json to any command for stable structured output.
```

`startup start` is not a self-daemonizing mode. It atomically writes an
owner-private, OMQueue-owned platform manifest outside public Host
configuration, then delegates background operation to the current user's
platform service manager:

| Platform | Adapter state                                                    | Service target                 |
| -------- | ---------------------------------------------------------------- | ------------------------------ |
| macOS    | `$HOME/Library/LaunchAgents/com.omqueue.daemon.plist`            | `gui/<uid>/com.omqueue.daemon` |
| Linux    | `${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/omqueue.service` | `omqueue.service`              |

## Read-only Startup status

`omqueue startup status [--json]` observes Startup integration without requiring
a responding Queue. It validates that an installed manifest is an owner-private
regular file with mode `0600`, compares its exact generated content by SHA-256,
and reads only bounded structured launchd or systemd state. It never writes or
replaces the manifest, invokes service control, or copies raw manager output.

The result keeps four dimensions independent:

- installation is `not_installed`, `installed`, `manifest_drift`, or
  `observation_failed` when owner-private manifest validation itself fails;
- platform service is independently `stopped`, `running`, or
  `observation_failed` with a five-second bound, including when no manifest is
  installed;
- Queue protocol evidence is `available` or `unavailable`, retaining exact owner
  ID, PID, start instant, process-start evidence, diagnostics, and next action;
- ownership is `service`, `foreground`, `mismatch`, or `unavailable`.

A responding Queue is adapter-owned only when its exact daemon PID from the
same status observation matches the running platform service PID. A responding
Queue with no running service is
reported as foreground-owned. Different PIDs are `mismatch`, never healthy.
Unavailable Queue or platform evidence remains explicit rather than being
inferred from the other dimension. Human and JSON output carry the same states,
identities, bounded manager evidence, diagnostics, and next actions.

Both manifests directly run the current absolute Node.js executable with the
current absolute OMQueue CLI entry point and the fixed arguments `daemon run
--json`. They contain no shell command. The service receives only absolute
`HOME`, the operating-system account's `USER` and `LOGNAME`, OMQueue's fixed
`PATH`, the fixed internal `OMQUEUE_STARTUP_ADAPTER` launch marker, and valid
absolute `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, or `XDG_RUNTIME_DIR` values used
by the installation. The marker selects installed-daemon restart guidance; it
is not configuration or an authorization boundary. The service does not
receive the invoking client's other environment variables. Platform syntax is escaped so
paths and arguments are passed as literal values rather than evaluated as shell,
systemd variable, or systemd specifier text.

The launchd manifest uses `RunAtLoad` and `KeepAlive`. The systemd unit is
enabled for `default.target`, uses `Restart=always`, and uses `KillMode=process`
so a service restart does not terminate independent Attempt supervisors. The
Queue daemon remains the service's main attached process.

## Convergence and service control

Repeated calls converge byte-identical manifest content without replacing the
file or restarting an already running matching service.

On macOS, a new service is bootstrapped. Changed manifest content is written
before the owned service is booted out and bootstrapped again. Because
`launchctl bootout` can return before launchd finishes unloading, every boot out
waits up to 10 seconds until `launchctl print` no longer finds the service; if
it is still listed, the command fails without bootstrapping. An unchanged,
loaded, stopped service is kick-started.

On Linux, OMQueue uses only fixed `/usr/bin/systemctl --user` executable and
argument vectors. New or changed unit content is written before `daemon-reload`.
A later retry also honors systemd's pending-reload state, so a failed reload
cannot make unchanged disk content look converged. The unit is enabled and
started with `enable --now`; a running service is restarted only when its unit
content changed or a reload remains pending so the loaded content takes effect.
An unchanged stopped unit is enabled and started without an additional restart.
A matching running but disabled unit is enabled without restarting it. OMQueue
does not fork, detach, construct shell text, or directly launch another Queue
daemon on either platform.

## Explicit restart and manifest drift

`omqueue startup restart [--json]` restarts only an installed, running,
adapter-owned Queue daemon and verifies the replacement daemon through the same
service-PID and ready Queue-protocol checks as `startup start`. A stopped service
is not Restart: use `startup start`. An unavailable Queue response cannot prove
adapter ownership and fails before service control. The service PID is inspected
again after Queue-owner correlation; changed ownership fails as
`STARTUP_DAEMON_CHANGED` before restart. Restart preserves durable
Queue state and does not cancel active Attempts: independent Attempt supervisors
continue while the Queue daemon restarts and reconnects to them.

Before service control, restart compares the owner-private installed manifest
with the exact manifest generated for the current OMQueue executable,
arguments, installation roots, user identity, and platform. Missing integration
fails as `STARTUP_ADAPTER_NOT_INSTALLED`. Different content fails as
`STARTUP_MANIFEST_DRIFT` with the manifest path and expected and observed
SHA-256 evidence. Restart neither rewrites the manifest nor edits public Host
configuration; inspect the drift and run `omqueue startup start` to converge the
adapter explicitly.

A Queue daemon owned by a different PID is never restarted. In particular,
`startup restart` reports `STARTUP_FOREGROUND_DAEMON_RUNNING` with daemon and
adapter identities and directs the operator to stop and rerun `omqueue daemon
run`, preserving attached foreground operation.

## Reversible installed-service Stop

`omqueue startup stop [--limit <count>] [--cursor <cursor>] [--json]`
stops background operation while retaining the owner-private Startup manifest,
Host configuration, database, Jobs, Schedules, artifacts, Queue events, and
structured history. It is distinct from Remove integration and Job Cancellation.
A later explicit `startup start` re-enables, launches, and verifies the same Queue
installation.

Stop requires an exact matching installed manifest, a running adapter-owned
service, a responding ready Queue whose owner PID matches that service, and a
second unchanged service-owner observation immediately before platform effects.
Missing integration, manifest drift, foreground ownership, changed ownership,
Queue unavailability, or failed bounded service inspection rejects before
platform control. It never discovers or kills a process by name or PID alone and
never signals a foreground daemon.

The Queue-owned `startup stop preflight` reports every active Attempt and
unresolved Execution hold in deterministic pages defaulting to 50 and capped at 200. Cursors bind the exact daemon owner, effective limit, and complete blocker
set. A nonempty page changes nothing and gives the exact continuation or repair
action. Only a blocker-free check synchronously pauses new Attempt admission;
Stop never Cancels work or releases an Execution hold.

After the ownership fence, macOS unloads the launchd user service while retaining
its plist. Linux uses a fixed `systemctl --user disable --now omqueue.service`
argument vector and retains the unit file. OMQueue then observes manager state
within a five-second monotonic settling budget, rather than treating the first
terminating observation (such as launchd `SIGTERMed`) as final. It never repeats
platform stop control. Success still requires no running state or PID, launchd
unloaded or systemd not enabled, and the retained matching private manifest.
An observed different PID immediately ends verification without controlling that
replacement. Persistent state, hanging or failed observation, and manifest drift
remain `STARTUP_STOP_VERIFICATION_FAILED` with bounded evidence and recovery
guidance; they never trigger automatic Start or post-control admission resumption.
Daemon-independent `startup status` therefore reports an installed integration
and stopped service after verified success.

A platform-control failure before stop verification requests Queue admission
resumption and reports a Stop retry. If admission resumption itself cannot be
verified, or service inspection or stopped-state verification fails after
platform control, the result is partial or unverified rather than success. Its
bounded recovery directs the operator to inspect the identified owner-local
service, run `startup start` to restore and verify the retained installation,
and retry Stop only after ownership agrees. No post-stop failure claims rollback
or resumes admission through an unavailable daemon.

## Safe adapter removal

`omqueue startup remove [--limit <count>] [--cursor <cursor>] [--json]`
removes only the installed startup integration. It reads the production Queue
protocol before any platform or filesystem effect and refuses as
`STARTUP_ACTIVE_ATTEMPTS` while any Attempt is active. The bounded diagnostic
pages default to 50 blockers and cap at 200, exposing every blocking Attempt and
associated Job identity across deterministic continuation, plus the Queue
daemon owner identity and PID, service label or unit, service target and PID,
manifest path, and the exact action to continue inspection, wait for terminal
completion, or explicitly cancel and confirm termination before retrying.

The preflight binds the exact Queue owner identity and PID already matched to
the platform service, then, when there are no active Attempts, pauses new
Attempt admission before replying. This prevents both daemon replacement and a
new claim between the blocker check and service stop. A platform-control
failure explicitly resumes admission; an abandoned preparation resumes after
30 seconds. Removal stops and unloads or disables the service, confirms it
stopped, and removes only the OMQueue launchd plist or systemd unit. Systemd
then reloads its user manager. It never deletes or edits Host configuration,
SQLite, Jobs, Attempts, artifacts, structured history, Queue events, or any
other durable Queue state. A later `startup start` reinstalls the adapter
against that intact state. A pre-stop failure resumes admission and directs a
retry of `startup remove`; a post-stop manifest or systemd reload failure gives
the exact `startup start`/`startup remove` or `systemctl --user daemon-reload`
recovery sequence needed to converge safely. An unavailable Queue cannot prove
that Attempts are inactive and fails closed as
`STARTUP_REMOVAL_QUEUE_UNAVAILABLE`.

Before manifest or service mutation, OMQueue inspects the platform service and
the production Queue protocol for an existing installation owner. If a
foreground `daemon run` process owns the Queue installation, `startup start`
leaves it running, performs no adapter mutation, and fails with
`STARTUP_FOREGROUND_DAEMON_RUNNING`. Stop the identified foreground PID, wait
for it to exit, and retry.

## Verified success

The command succeeds only when all of these observations agree:

1. launchd or systemd reports the owned service as `running` with a PID;
2. the production owner-private Queue protocol answers `status`;
3. status identifies that same PID as the Queue daemon; and
4. `status.queue.state` is `ready`.

The final condition is reached only after Attempt recovery and Schedule
catch-up. Other degraded status dimensions do not redefine Startup readiness.
Verification polls for at most 60 seconds. A manifest write, successful platform
control command, or a ready foreground daemon is not sufficient.

Human and `--json` success output provide the adapter platform, label or unit,
service target, manifest path and convergence result, service state and PID,
and matching ready Queue owner evidence.

On platforms other than macOS and Linux, `STARTUP_PLATFORM_UNSUPPORTED` is
returned before manifest or platform-service mutation. Use attached `daemon
run` on unsupported platforms.

## Failure evidence

Manifest, platform control, service ownership, and readiness failures use stable
Queue diagnostics in equivalent human and `--json` forms. Evidence includes the
launchd label or systemd unit name, service target, manifest path, bounded
service state, relevant PIDs, and an exact next action. Linux actions identify
`/usr/bin/systemctl --user status omqueue.service --no-pager`; macOS actions
identify the corresponding `/bin/launchctl print` target.

A successfully generated manifest remains in place for inspection when platform
control or daemon readiness fails. An atomic replacement failure preserves the
prior manifest and identifies a complete generated temporary file when one was
written. Platform command execution and captured output are bounded; the regular
test suite uses controlled platform-service boundaries and does not require a
live launchd or systemd user manager.

The opt-in `OMQUEUE_REAL_PLATFORM_SMOKE=1` test performs only this read-only
observation against the current user's real platform manager while every normal
test uses controlled services and temporary XDG roots.

## System console controls

The attached **System** page composes the same daemon-independent observation
with separately confirmed **Start**, **Restart**, and reversible **Stop
background operation** controls. A visually isolated
**Dangerous administration** area separately presents **Remove Startup
integration**; it is never labeled or presented as Stop, Restart, Job
Cancellation, or durable Queue deletion. Start appears only
for absent, stopped, or drifted integration under unambiguous ownership. Restart
appears only for a matching installed, running, adapter-owned Queue daemon.
Foreground ownership, PID mismatch, unsafe or failed observation, and invalid
lifecycle states show guidance instead of a service control.

Before confirmation, System explains that Start may install or converge the
owner-private manifest while Restart preserves the matching manifest and active
Attempt supervisors. Both delegate only through this Startup module and report
success only after the service PID and ready Queue owner agree. Bounded progress
never claims readiness early, and the attached console remains available while
the Queue daemon restarts.

Each browser interaction is bound to Start, Restart, Stop, or Remove integration and
to the complete observed manifest, platform, Queue-owner, and PID fingerprint.
System reobserves
that fingerprint before effects, retains the first settled verified result or
exact diagnostic, and replays an ambiguous HTTP delivery without invoking the
platform action again. Changed intent or ownership fails closed and requires a
fresh observation and confirmation. The endpoint accepts no platform command,
Host-configuration field, or durable Queue-state operation.

Stop appears only beside Restart for a matching installed, running,
adapter-owned Queue under a complete responding observation. Its confirmation
states plainly that active Attempts and unresolved Execution holds block it, no
work is Cancelled, integration and durable state remain, and explicit Start is
the later resume action. Blocker continuation, exact ownership reobservation,
settled replay, partial recovery, and raw-manager-output filtering use the same
System safety patterns while preserving the Queue versus gateway authority
boundary.

Remove appears only for a matching installed, running, adapter-owned Queue under
a complete observation. Its confirmation names the launchd or systemd target and
manifest path before stating that Host configuration, Jobs, Schedules, artifacts,
and history remain. A missing Queue response withholds the control because active
Attempts cannot be proven absent. Bounded blocker pages keep every Attempt and Job
identity and continue under the same interaction and observation without implicit
Cancellation. Blocker-free removal uses the existing Queue admission pause,
ownership fence, controlled stop, manifest cleanup, verification, and pre-stop
resumption behavior described above.

The first settled browser outcome is retained as unchanged, partially removed,
or removed. Exact replay therefore returns the same blockers, success, or
recovery diagnostic without invoking removal again under a changed owner. A
pre-stop service failure directs a safe Remove retry; manifest cleanup or
post-stop user-manager reload failure is presented as a partial platform outcome
with the exact Startup restore-and-remove recovery sequence. Raw platform-manager
output and arbitrary manager commands are not browser interfaces.

These commands do not automatically restart after Host configuration writes,
watch configuration, repair drift without an explicit operator command, or
delete durable Queue state. `omqueue check` separately observes the optional
owner-private manifest and bounded structured user-service metadata through the
Queue protocol. Manifest drift remains visible if service inspection fails, and
systemd disabled or pending-reload state is reported without copying raw manager
output. It never invokes bootstrap, bootout, kickstart, daemon reload, enable,
start, restart, stop, or manifest replacement; adapter absence alone is not a
failure because installed Startup integration is optional.
