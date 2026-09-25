# Working on OMQueue

OMQueue is a durable per-user, per-host Job queue and Scheduler for macOS and
Linux: strict ESM TypeScript, Node.js 24, built-in `node:sqlite` and `node:test`,
and npm with `package-lock.json`.

## Working style

- Prefer removing or simplifying code. Add a layer or dependency only when it
  makes the current problem easier to understand and maintain. Keep changes
  cohesive; leave unrelated refactors out.
- Check Git status and ongoing work before editing; preserve other people's
  changes and avoid concurrent writers, especially in `src/definition-store.ts`.
- Read the relevant contract, code and tests: `docs/spec.md` defines behavior,
  `CONTEXT.md` defines domain language, and `docs/adr/` records decisions. Resolve
  discrepancies against the accepted request, not whichever implementation is
  convenient. Update the spec and affected user docs when behavior changes.
- Use GitHub issues and small, issue-linked PRs for substantial work; squash
  merge completed PRs. Owner-requested documentation, workflow and quick fixes
  can stay on the current branch. Tracker details are in `docs/agents/`.
- Put lasting decisions and discoveries in the relevant issue, spec, ADR or
  test—not in an ever-growing `AGENTS.md`.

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
- Keep the repository private. Never commit Secrets, user data, sessions,
  runtime databases, logs or artifacts. Releases, tags and publication need an
  explicit request.

## Verification

- Prefer test-first changes and a failing regression test before each bug fix.
  Test observable behavior through temporary SQLite databases and, for client
  behavior, the production protocol and real CLI.
- Keep regular tests hermetic with controllable clocks and deterministic
  fixtures. External integrations belong in opt-in smoke tests. Migration
  changes need supported-version, rollback, backup and newer-schema coverage.
- During development, build and run the smallest relevant tests. For code or
  behavior changes, run `npm run format:check`, `npm run typecheck` and `npm test`
  before handoff; reuse results when nothing relevant changed. `npm test` builds
  first. Format touched files using the existing Prettier configuration.
- For docs-only changes, check formatting, links and the exact diff; skip
  unrelated gates. The format scripts exclude this file, `docs/adr/` and
  `docs/agents/`, so check those explicitly when touched.
- Report exact checks and outcomes, including failures and skipped checks.
  Don't weaken tests or suppress errors to get green results. Use the existing
  toolchain; there is no lint script.
