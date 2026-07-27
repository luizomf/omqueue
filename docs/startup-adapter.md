# User startup adapters

On macOS and Linux, install, converge, start, and verify optional background
Queue startup with one command:

```sh
omqueue startup start
omqueue startup start --json
```

`startup start` is not a self-daemonizing mode. It atomically writes an
owner-private, OMQueue-owned platform manifest outside public Host
configuration, then delegates background operation to the current user's
platform service manager:

| Platform | Adapter state                                                    | Service target                 |
| -------- | ---------------------------------------------------------------- | ------------------------------ |
| macOS    | `$HOME/Library/LaunchAgents/com.omqueue.daemon.plist`            | `gui/<uid>/com.omqueue.daemon` |
| Linux    | `${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/omqueue.service` | `omqueue.service`              |

Both manifests directly run the current absolute Node.js executable with the
current absolute OMQueue CLI entry point and the fixed arguments `daemon run
--json`. They contain no shell command. The service receives only absolute
`HOME`, the operating-system account's `USER` and `LOGNAME`, OMQueue's fixed
`PATH`, and valid absolute `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, or
`XDG_RUNTIME_DIR` values used by the installation. It does not receive the
invoking client's other environment variables. Platform syntax is escaped so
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
before the owned service is booted out and bootstrapped again. An unchanged,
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

This command does not implement startup restart, drift checking, adapter
removal, automatic restart after Host configuration changes, or comprehensive
Queue check.
