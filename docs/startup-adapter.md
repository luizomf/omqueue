# launchd user startup adapter

On macOS, install, converge, start, and verify optional background Queue startup
with one command:

```sh
omqueue startup start
omqueue startup start --json
```

`startup start` is not a self-daemonizing mode. It atomically writes the
owner-private launchd manifest at
`$HOME/Library/LaunchAgents/com.omqueue.daemon.plist`, then asks the current
user's launchd domain to load or start `com.omqueue.daemon`. The manifest is an
OMQueue-owned platform adapter, not part of public Host configuration.

The manifest runs the current absolute Node.js executable with the current
absolute OMQueue CLI entry point and the fixed arguments `daemon run --json`.
There is no shell command. The launchd job receives only `HOME`, the operating
system account's `USER` and `LOGNAME`, OMQueue's fixed `PATH`, and valid absolute
`XDG_CONFIG_HOME`, `XDG_STATE_HOME`, or `XDG_RUNTIME_DIR` values used by the
installation. It does not receive the invoking client's other environment
variables.

Repeated calls converge byte-identical manifest content without replacing the
file or restarting an already running matching service. If generated content
changes, OMQueue writes it atomically before booting out and bootstrapping the
owned launchd service. A stopped loaded service is kick-started. OMQueue does
not fork, detach, or directly launch another Queue daemon.

## Verified success

The command succeeds only when all of these observations agree:

1. launchd reports the owned service as `running` with a PID;
2. the production owner-private Queue protocol answers `status`;
3. status identifies that same PID as the Queue daemon; and
4. `status.queue.state` is `ready`.

The final condition is reached only after Attempt recovery and Schedule
catch-up. Other degraded status dimensions do not redefine Startup readiness.
Verification polls for at most 60 seconds. A manifest write, successful
`launchctl` command, or a ready foreground daemon is not sufficient.

If a foreground `daemon run` process owns the Queue installation, `startup
start` leaves it running, performs no launchd mutation, and fails with
`STARTUP_FOREGROUND_DAEMON_RUNNING`. Stop the identified foreground PID, wait
for it to exit, and retry.

On platforms other than macOS, `STARTUP_PLATFORM_UNSUPPORTED` is returned before
manifest or platform-service mutation. Linux systemd startup is not delivered
by this adapter; use attached `daemon run` until the systemd adapter is
available.

## Failure evidence

Manifest, launchd control, service ownership, and readiness failures use stable
Queue diagnostics in equivalent human and `--json` forms. Evidence includes the
label, service target, manifest path, bounded launchd state, relevant PIDs, and
an exact next action. A successfully generated manifest remains in place for
inspection when launchd control or daemon readiness fails. An atomic replacement
failure preserves the prior manifest and identifies a complete generated
temporary file when one was written.

This command does not implement startup restart, drift checking, adapter
removal, or automatic restart after Host configuration changes.
