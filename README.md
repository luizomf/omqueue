# OMQueue

OMQueue is a durable, per-user, per-host local Job queue and Scheduler for macOS and Linux.

The project is under initial implementation and has no runtime release yet.

Build the TypeScript CLI, apply Host configuration, and run one attached Queue:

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
node dist/src/bin.js startup remove [--limit <count>] [--cursor <cursor>] [--json]
```

Restart detects adapter-manifest drift without rewriting Host configuration.
Removal refuses while any Attempt is active and preserves all durable Queue
state.

In another process, query the production owner-private protocol through the CLI.
Run `node dist/src/bin.js --help` for grouped commands or append `--help` to any
command or operation for deterministic contextual help; help never contacts the
daemon. Human output is the default, while explicit `--json` provides stable
structured output for automation and models.

```sh
node dist/src/bin.js status
node dist/src/bin.js status --json
node dist/src/bin.js definition apply definition.json --limit 50 --json
node dist/src/bin.js definition enable <definition-id> --json
node dist/src/bin.js definition disable <definition-id> --json
node dist/src/bin.js definition archive <definition-id> --limit 50 --json
node dist/src/bin.js definition restore <definition-id> --json
node dist/src/bin.js definition inspect <definition-id> --json
node dist/src/bin.js definition list --limit 25 --json
node dist/src/bin.js definition revisions <definition-id> --json
node dist/src/bin.js definition readiness <definition-id> --json
node dist/src/bin.js definition export <definition-id> [revision]
node dist/src/bin.js schedule apply schedule.json --json
node dist/src/bin.js schedule enable <schedule-id> --json
node dist/src/bin.js schedule disable <schedule-id> --json
node dist/src/bin.js schedule archive <schedule-id> --json
node dist/src/bin.js schedule restore <schedule-id> --json
node dist/src/bin.js schedule inspect <schedule-id> [revision] --json
node dist/src/bin.js schedule list --limit 25 --json
node dist/src/bin.js schedule revisions <schedule-id> --json
node dist/src/bin.js schedule export <schedule-id> [revision]
node dist/src/bin.js trigger <definition-id> input.json --idempotency-key <key> --json
node dist/src/bin.js job list --state running --concurrency-key omnews-tts-playback --json
node dist/src/bin.js job inspect <job-id>
node dist/src/bin.js output read <artifact-id> --raw
node dist/src/bin.js event catch-up --limit 50 --json
node dist/src/bin.js watch [--cursor <cursor>] --json
```

For a real-world wrapper example, see
[`bq`](https://github.com/luizomf/dotfiles/blob/main/scripts/bq). It turns direct
executable-and-argument submissions into reusable Definitions, Triggers, and
Schedules. This external personal script is illustrative and may evolve
independently of OMQueue's supported interfaces.

See [Host configuration](docs/host-configuration.md) for the strict versioned
shape, defaults, XDG roots, and private-permission rules. See
[Foreground Queue daemon and protocol](docs/queue-daemon-protocol.md) for
ownership, startup migrations, socket privacy, framing, and current status
evidence. See [user startup adapters](docs/startup-adapter.md) for background
installation, convergence, ownership verification, readiness, and failure
behavior.
