# Working on OMQueue

This repository is public: never write private names, hosts, users, domains or
local paths into code, docs, commits, issues or PRs.

OMQueue is a durable per-user, per-host Job queue and Scheduler for macOS and
Linux: strict ESM TypeScript, Node.js 24, built-in `node:sqlite` and `node:test`,
and npm with `package-lock.json`.

## Map

`docs/spec.md` defines behavior, `CONTEXT.md` domain language, `docs/adr/`
decisions, `docs/agents/` tracker conventions. Resolve discrepancies against
the accepted request, and update the spec and user docs when behavior changes.
Substantial work goes through GitHub issues and small, issue-linked PRs,
squash-merged; docs, workflow, and quick fixes can go straight to `main`.
`src/definition-store.ts` is the hot spot: avoid concurrent edits there.

## Core guardrails

- Only the Queue daemon writes SQLite. Keep state transitions, idempotency,
  fencing, reference checks and event append together in the domain transaction
  in `src/definition-store.ts`.
- Clients use the versioned owner-private Queue protocol, not SQLite, runtime
  files or process discovery. Preserve immutable Job snapshots and history;
  Queue outcomes describe mechanics, not business success.
- Execute fixed executables and literal argument vectors directly; deliver
  canonical Trigger JSON on stdin. Never evaluate shell text or inherit the
  submitting client's environment. The Runner is not a sandbox or Secret manager.
- Validate untrusted inputs at their entry point. Keep diagnostics bounded,
  actionable and free of environment values or file contents. Treat command
  Output as opaque bytes and preserve Queue-owned private filesystem modes.
- Never commit Secrets, user data, sessions, runtime databases, logs or
  artifacts. Releases, tags and publication need an explicit request.

## Verification

- Test observable behavior through temporary SQLite databases and, for client
  behavior, the production protocol and real CLI. Keep regular tests hermetic
  with controllable clocks and deterministic fixtures; external integrations
  belong in opt-in smoke tests. Migration changes need supported-version,
  rollback, backup and newer-schema coverage.
- Code or behavior changes: `npm run format:check`, `npm run typecheck` and
  `npm test` (it builds first). There is no lint script. The format scripts
  skip this file, `docs/adr/` and `docs/agents/`; run Prettier on those
  explicitly when you touch them.
