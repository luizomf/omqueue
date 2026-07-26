# Foreground Queue daemon and protocol

Apply a valid Host configuration before starting the Queue:

```sh
omqueue config apply ./host.json
omqueue daemon run
```

`daemon run` stays attached and never self-daemonizes. Stop it with `SIGINT` or
`SIGTERM`. Starting another daemon for the same Queue installation fails with
`DAEMON_ALREADY_RUNNING`; the diagnostic identifies the owner by owner ID, PID,
UTC start instant, operating-system process-start evidence, and the exact stop
and retry action.

The daemon loads the strict Host configuration once during startup. Disk changes
are not live-reloaded; stop and rerun `daemon run` to load them.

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

Every request has an integer `protocolVersion`. Version 1 currently accepts only
these fields:

```json
{ "protocolVersion": 1, "requestId": "example-1", "operation": "status" }
```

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
concise `message`, bounded `evidence`, and exact `nextAction`.

## Minimal status

Use the production CLI rather than reading runtime files:

```sh
omqueue status
omqueue status --json
```

Human output is the deterministic default. Stable structured output is emitted
only for explicit `--json`; OMQueue does not inspect TTY state or invoke a pager.
Both presentations contain the same current evidence:

- Queue state (`ready`) and protocol major;
- daemon version, owner ID, PID, exact UTC start instant, and process-start
  evidence;
- loaded Host configuration version, exact load instant, and file path; and
- protocol socket path and mode.

This is the minimal read-only status tracer bullet. Locating an unavailable
daemon does not create Queue roots. Scheduler, storage, migration, Queue-depth,
Attempt-capacity, and recovery dimensions remain for the later complete Queue
status work.
