# Host configuration

OMQueue has one bootstrap Host configuration at
`${XDG_CONFIG_HOME:-$HOME/.config}/omqueue/config.json`. The document is strict,
versioned JSON. The CLI validates and replaces existing configuration:

```sh
omqueue config validate ./host.json
omqueue config apply ./host.json
```

The [Linux setup command](cli-guide.md#one-command-linux-setup) can also create
this document from the shared defaults when absent; it never replaces an existing
document, even when invalid.

Add `--json` to either command for stable structured output. `apply` validates the
whole input before writing a temporary private file and atomically replacing
`config.json`. Reapplying byte-identical canonical content does not replace the
existing file. A successful apply only changes disk configuration; it does not
start, stop, signal, restart, or live-reload a daemon. A running daemon must be
restarted explicitly. For an installed Queue, run `omqueue startup restart`;
that command detects manifest drift before service control and never rewrites
Host configuration. The attached System console's separately confirmed Start and
Restart and reversible Stop controls delegate to the same Startup contracts and
likewise never edit this document or durable Queue state. Stop retains the
owner-private manifest and every durable record while disabling background
operation until explicit later Start. Its separately confirmed dangerous
**Remove Startup integration** action deletes only the owned launchd or systemd
integration; this Host configuration and every durable Queue record remain. For an attached foreground Queue, stop and
rerun `omqueue daemon run`.

## Version 1 shape

Every shown field is required. Unknown fields are rejected. Durations are
positive integer milliseconds and byte limits are positive integer bytes. The
numeric values are the version 1 defaults from the Queue contract; the
`workspace` Path root is an illustrative operator declaration:

```json
{
  "configVersion": 1,
  "pathRoots": {
    "workspace": "/srv/example/workspace"
  },
  "dispatcher": {
    "capacity": 2
  },
  "supervision": {
    "leaseHeartbeatMs": 5000,
    "leaseStaleAfterMs": 20000,
    "reconciliationWindowMs": 30000,
    "cancellationGraceMs": 10000
  },
  "resources": {
    "triggerInputBytes": 1048576,
    "attemptOutputBytes": 67108864,
    "resultArtifactBytes": 16777216
  },
  "retention": {
    "artifactMs": 604800000,
    "eventMs": 2592000000,
    "eventCount": 250000
  }
}
```

`dispatcher.capacity` bounds active Attempts plus unresolved Execution holds.
The Dispatcher admits eligible queued Jobs by `queuedAt` ascending and then
stable Job identity ascending. It skips Jobs blocked by a captured Concurrency
key and does not prioritize or preempt work. The loaded capacity is rechecked atomically with
Concurrency-key eligibility when each Attempt is claimed. Lowering it below
current usage blocks future admission until usage falls below the limit; raising
it allows future admission. Because Host configuration is startup-loaded only,
capacity changes require a daemon restart and never terminate or mutate active
work. The `supervision` values configure supervisor heartbeat, stale detection,
reconciliation, and Cancellation grace periods. A matching supervisor
heartbeats every `leaseHeartbeatMs`; no new verified heartbeat for
`leaseStaleAfterMs` starts a `reconciliationWindowMs` reconnect window without
authorizing redelivery. These values are loaded once at daemon startup.
`resources` contains host-wide
ceilings that later Job Definition behavior may only lower. `retention` contains the artifact lifetime and both Queue-event retention
bounds. `artifactMs` starts at terminal Attempt completion, or at the later
release of an Execution hold, and defaults to seven days. The daemon removes
eligible stdout, stderr, and present Result bytes at startup and hourly while
excluding active Attempts and unresolved holds. Job inspection keeps explicit
expired availability plus identity, size, SHA-256, expiry, and collection
instants; structured Queue history and Idempotency bindings are not pruned. A
failed artifact deletion remains available for a later run and does not block
independent artifacts. The Queue removes an event when either its age reaches
`eventMs` or keeping it would exceed `eventCount`, whichever bound is reached
first. Cleanup runs atomically
with event-producing transitions and before event catch-up reads; it never
prunes structured Definition, Job, Trigger, or Idempotency history.
`resources.triggerInputBytes` is measured from OMQueue's canonical UTF-8 JSON
serialization, not from source-file whitespace or object member order. A
Definition may lower but never raise any Host resource ceiling. Manual Trigger
admission enforces the smaller loaded-Host and selected-Definition value before
creating a Job or Idempotency binding. At execution, each Attempt similarly uses
the smaller loaded-Host and immutable Job-snapshot value for combined persisted
stdout and stderr Output and for the optional Result artifact, so later Host
drift cannot raise a captured Definition limit. Output persists exactly through
its effective limit, then drains discarded bytes while gracefully and forcibly
terminating the verified process group; the durable outcome is
`OUTPUT_LIMIT_EXCEEDED`. An otherwise-valid oversized Result is not exposed and
fails as `RESULT_LIMIT_EXCEEDED`. Both resource outcomes are deterministic and
never automatically Retry.

`supervision.cancellationGraceMs` is the graceful active-Cancellation interval,
defaulting to ten seconds. After a durable request reaches the matching
ownership-fenced Attempt supervisor, it sends `SIGTERM`, measures this interval
with monotonic time, and sends `SIGKILL` to the complete owned process group only
when verified members remain. The interval does not imply rollback or control of
escaped processes or remote resources. A `cancelled` outcome requires confirmed
owned-group termination; failed confirmation produces immutable `unknown` and
an Execution hold. A simultaneous Output-limit, Result-limit, or invalid-Result
failure remains authoritative and records the delivered Cancellation as
`superseded` with its signal instant instead of falsely calling it `late`.

`pathRoots` maps non-empty names to non-empty declared path strings. Values are
stored exactly as declared: OMQueue performs no shell-variable or tilde
expansion. Absolute paths, relative paths, `..` components, and symlink targets
are allowed. A Path root is a portability alias, not a sandbox or containment
rule. When a Definition resolves a relative root, OMQueue resolves it against
the loaded `config.json` directory, then readiness may separately expose the
current resolved target without changing the declared value.

## Private XDG roots

OMQueue keeps these roots distinct. Optional OMQueue-owned startup manifests
are stored separately at
`$HOME/Library/LaunchAgents/com.omqueue.daemon.plist` on macOS and
`${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/omqueue.service` on Linux. They
are platform adapter state and never Host configuration fields. See
[user startup adapters](startup-adapter.md).

| Purpose                   | Root                                            |
| ------------------------- | ----------------------------------------------- |
| Host configuration        | `${XDG_CONFIG_HOME:-$HOME/.config}/omqueue`     |
| Durable Queue state       | `${XDG_STATE_HOME:-$HOME/.local/state}/omqueue` |
| Ephemeral runtime entries | `${XDG_RUNTIME_DIR}/omqueue`, when safe         |
| Runtime fallback          | `<state-root>/run`                              |

Relative or empty XDG configuration/state overrides are ignored according to
XDG path rules. `HOME` must be absolute. Configuration and state roots must not
resolve to the same or nested directories.

OMQueue uses `XDG_RUNTIME_DIR` only when it already exists as a real directory,
is owned by the installation user, has mode `0700`, and is writable and
searchable by that user. Otherwise OMQueue uses the private state-root fallback.
It never changes the permissions of an arbitrary XDG parent directory.

OMQueue-owned configuration, state, and runtime directories have mode `0700`.
The Host configuration and temporary replacement files have mode `0600`.
Existing owned entries with a different owner, type, or mode fail with
`PRIVATE_PATH_UNSAFE`; the diagnostic includes the path, evidence, and a repair
action. A mode-only failure names the owner's `chmod`; an owner mismatch first
asks to verify which account should run the Queue, since a wrong caller such as
root is the usual cause and `chmod` cannot change ownership. Ordinary Queue/configuration commands do not repair an unsafe
existing entry automatically. Explicit Linux setup can tighten modes on its fixed
set of real current-user-owned entries, but refuses foreign owners and unsafe
links rather than taking ownership or deleting state.

## Stable configuration diagnostics

The configuration commands return a stable Queue code, concise evidence, and a
`nextAction`. Current codes are:

- `HOST_CONFIG_MALFORMED`: invalid UTF-8, JSON syntax, or duplicate fields;
- `HOST_CONFIG_VERSION_UNSUPPORTED`: unsupported `configVersion`;
- `HOST_CONFIG_INVALID`: missing, unknown, or invalid fields;
- `HOST_CONFIG_READ_FAILED`: the input document cannot be read;
- `HOST_CONFIG_REPLACE_FAILED`: atomic replacement failed;
- `PRIVATE_PATH_UNSAFE`: an existing OMQueue-owned entry is not private;
- `PRIVATE_PATH_CREATE_FAILED`: a private root cannot be created, with the failing path and filesystem reason;
- `XDG_HOME_INVALID`: `HOME` is absent or not absolute;
- `XDG_ROOTS_NOT_DISTINCT`: configuration and state roots overlap;
- `HOST_PLATFORM_UNSUPPORTED`: per-user ownership checks are unavailable.

A failed validation never changes `config.json`. A failed atomic replacement
removes its temporary file and preserves the prior `config.json`.

## Observational host check

Run `omqueue check [--limit <count>] [--cursor <cursor>] [--json]` against the
running Queue daemon to compare the loaded and disk bootstrap configuration,
verify owner-private OMQueue paths, and evaluate every declared Path-root target
together with Startup integration, socket, storage, and every Job Definition's
readiness. The check reports all known findings through bounded Diagnostic pages
and never applies configuration, creates roots, changes permissions, restarts a
daemon, controls a user service, or reads application-owned file contents. A
Path root remains a portability alias: check reports its declared and resolved
target availability without treating it as containment or authorization.
