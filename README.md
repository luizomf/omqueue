# OMQueue

OMQueue is a durable, per-user, per-host local Job queue and Scheduler for macOS and Linux.

The project is under initial implementation and has no runtime release yet.

On Linux with Node.js 24+, npm, and a systemd user manager, prepare the checkout
and start the per-user Queue with one command, **without sudo**:

```sh
npm run setup:linux
```

It preserves existing configuration/history and installs `~/.local/bin/omqueue`.
See [Linux setup](docs/cli-guide.md#one-command-linux-setup) for prerequisites,
boot startup, PATH, repeat runs, and safe ownership recovery.

Alternatively, build the TypeScript CLI, apply Host configuration, and run one attached Queue:

```sh
npm install
npm run build
node dist/src/bin.js config validate ./host.json
node dist/src/bin.js config apply ./host.json
node dist/src/bin.js daemon run
```

On macOS or Linux, delegate optional background startup to the verified launchd
or systemd user adapter instead of running the attached daemon:

```sh
node dist/src/bin.js startup start [--json]
node dist/src/bin.js startup restart [--json]
node dist/src/bin.js startup stop [--limit <count>] [--cursor <cursor>] [--json]
node dist/src/bin.js startup remove [--limit <count>] [--cursor <cursor>] [--json]
```

`daemon run` stays attached to the invoking process and does not restart itself
when it exits. `startup start` installs or converges a user service instead, so
launchd or systemd automatically starts a replacement Queue daemon after an
unexpected exit, including forced termination. Apply a valid Host configuration
before starting either mode.

Restart detects adapter-manifest drift without rewriting Host configuration.
Stop refuses active Attempts and unresolved Execution holds, disables background
operation while retaining the manifest and all durable Queue state, and resumes
the same installation only through explicit later Start. Removal separately
refuses while any Attempt is active and preserves all durable Queue state.

In another process, query the production owner-private protocol through the CLI.
Run `node dist/src/bin.js --help` for grouped commands or append `--help` to any
command or operation for deterministic contextual help; help never contacts the
daemon. Human output is the default, while explicit `--json` provides stable
structured output for automation and models.

Launch the optional secured task-first browser console in another attached
process. It prints one authorized ephemeral-loopback URL, serves the bundled
Dashboard shell, and queries Queue status only through the production protocol:

```sh
node dist/src/bin.js web
```

The first valid navigation creates the process's single browser session. The
Dashboard leads with plain Queue state, freshness, and the next useful action;
complete exact status evidence remains inspectable under technical details. It
reports Queue unavailability while the daemon is down and disappears, including
all browser authority, when its attached process exits. No later console route or
effectful Queue action is delivered yet.

See the [task-oriented CLI guide](docs/cli-guide.md) for routine setup, Job
Definition and Schedule administration, Job submission and discovery, Output,
Cancellation, and recovery journeys. When running from this checkout, substitute
`node dist/src/bin.js` for the guide's installed `omqueue` executable.

For a real-world wrapper example, see
[`bq`](https://github.com/luizomf/dotfiles/blob/main/scripts/bq). It turns direct
executable-and-argument submissions into reusable Definitions, Triggers, and
Schedules. This external personal script is illustrative and may evolve
independently of OMQueue's supported interfaces.

See [Host configuration](docs/host-configuration.md) for the strict versioned
shape, defaults, XDG roots, and private-permission rules. The
[Queue protocol reference](docs/queue-daemon-protocol.md) is the detailed
authority for ownership, lifecycle, scheduling, pagination, Output, recovery,
and edge contracts. See [user startup adapters](docs/startup-adapter.md) for
background installation, convergence, ownership verification, readiness, and
failure behavior.
