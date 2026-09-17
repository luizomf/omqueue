# OMQueue Repository Instructions

This file applies to the entire repository. A nested `AGENTS.md`, if one is
added later, may refine these rules for its subtree but must not silently weaken
the product contract, architecture decisions, or safety boundaries below.

## Non-negotiable rules

1. **Start simple.** First consider removing or simplifying existing code to
   solve the current accepted requirement. Add complexity, dependencies,
   abstractions, or infrastructure only for a concrete current need. Reduce what
   must be understood and maintained, not just line count; preserve required
   behavior and safety. Prefer explicit, readable code over pattern purity.
2. **Understand the accepted request before changing behavior.** Read the live
   issue, `docs/spec.md`, `CONTEXT.md`, applicable ADRs, relevant code, and tests.
   Ask only when behavior, safety, scope, workflow, or authority remains
   materially ambiguous.
3. **The approved contract controls.** Code and tests implement the contract;
   they do not silently redefine it. Resolve conflicts with the originating
   accepted requirement and update governing artifacts with the change.
4. **Use canonical OMQueue language.** Follow `CONTEXT.md` in code, tests,
   issues, diagnostics, and documentation.
5. **Test shared behavior through real boundaries.** Use temporary SQLite
   databases and, where client behavior is involved, the production Queue
   protocol and real CLI. Every behavior change needs targeted coverage; every
   bug fix needs a regression test that fails without the fix.
6. **Keep durable transitions deep and execution structured.** Only the Queue
   daemon writes SQLite. Keep state-transition invariants in the SQLite domain
   module. Execute fixed executables and argument vectors directly, deliver
   canonical Trigger JSON on stdin, and never evaluate shell text or inherit a
   submitting client's environment.
7. **Preserve useful evidence.** Do not swallow errors, weaken valid tests to
   make code pass, or delete surprising code and intent-bearing comments without
   tracing their governing requirement and relevant history.
8. **Keep work reviewable and durable.** Do not hide broad refactors inside a
   feature. Record accepted behavior, decisions, bugs, plans, and constraints in
   the smallest appropriate issue, spec, ADR, domain doc, user doc, test, or
   repository rule.

Before feature or behavior work, inspect live GitHub issues and current
branch/dependency/conflict state. Confirm that the request is accepted, open,
unblocked, not already delivered, and not competing with another writer at the
same seam—especially `src/definition-store.ts`.

## Product and boundaries

OMQueue is a durable per-user, per-host local Job queue and Scheduler for macOS
and Linux. It is one strict ESM TypeScript package on Node.js 24, using built-in
`node:sqlite`, `node:test`, and npm (`package-lock.json`). Use English for code,
comments, commits, issues, and repository documentation; use the owner's
language in chat.

- A Job Definition is inert until a manual or Schedule-produced Trigger creates
  a Job from an immutable revision snapshot.
- The Queue owns mechanical admission, scheduling, Attempts, outcomes, Output,
  recovery evidence, and durable lifecycle. Workflow progress and business
  success inside an authorized command are opaque.
- The versioned owner-private Unix-socket Queue protocol is the client boundary.
  SQLite, artifacts, logs, runtime files, sockets, and process discovery are not
  client APIs.
- Only the Queue daemon writes SQLite. State transitions, idempotency, fencing,
  reference checks, and event append belong in one domain transaction. Do not
  add a generic storage adapter without a second durable backend with observable
  differences.
- The Command Runner is not a shell, sandbox, Secret manager, `.env` loader,
  Output redactor, PTY, or socket proxy. Authorized commands may create their
  own subprocesses, network connections, filesystem effects, PTYs, and sockets.
- Path roots are portability aliases, not containment or authorization
  boundaries. Application configuration, credentials, remote resources, and
  command internals remain outside Queue interpretation.
- The accepted contract includes only manual and Schedule-produced Triggers. Do
  not infer Hooks, dependency edges, terminal-event cascades, or Workflow
  semantics from deferred possibilities, and do not turn today's deferrals into
  permanent product rejection.
- Treat command Output as opaque bytes. Queue diagnostics must remain concise,
  bounded, stable, actionable, and must not copy environment values or file
  contents.
- Use monotonic time for durations, leases, backoff, and grace periods; use UTC
  instants for durable audit timestamps and presentation boundaries.

## Sources of truth

- `docs/spec.md` — living versioned observable product contract.
- Accepted GitHub Issues — approved baselines, amendments, discussion, and
  executable delivery units.
- `CONTEXT.md` — canonical domain language and boundaries.
- `docs/adr/` — accepted architecture decisions.
- `docs/agents/` — issue-tracker, triage-label, and domain-doc configuration.
- Current source, migrations, and tests — evidence of integrated behavior
  already delivered under the accepted contract.

When sources disagree, trace the newest accepted specification or issue rather
than choosing code, tests, comments, or stale prose silently. Update
`docs/spec.md` in the same delivery whenever accepted observable behavior
changes. Never rewrite documentation merely to rationalize current code.

## Repository map

- `src/daemon.ts`, `src/protocol.ts`, `src/cli.ts` — daemon lifecycle, versioned
  protocol, and human/JSON client presentation.
- `src/sqlite-state.ts` — forward-only migration gate and schema sequence.
- `src/definition-store.ts` — deep SQLite-backed Queue transitions and events.
- `src/definition.ts`, `src/definition-readiness.ts`, `src/schedule.ts`,
  `src/trigger.ts` — Definition, readiness, Schedule, Job, Attempt, and Trigger
  contracts.
- `src/attempt-*.ts`, `src/output*.ts`, `src/result.ts` — Attempt launch,
  supervision, terminal evidence, and artifact behavior.
- `src/host-config.ts`, `src/startup.ts` — strict Host configuration and
  launchd/systemd user adapters.
- `test/` — hermetic domain, migration, protocol, CLI, process, recovery,
  scheduling, startup, and artifact coverage.
- `docs/queue-daemon-protocol.md`, `docs/host-configuration.md`,
  `docs/startup-adapter.md`, `docs/cli-guide.md` — canonical operator and client
  documentation for delivered interfaces.

## Workflow

OMQueue uses spec-anchored development. The default substantial-change flow is:

**accepted spec -> executable issue -> short-lived branch -> PR -> squash merge**

### Worktree location

All new Git worktrees must live under
`~/sannux-data/worktrees/<repo>/<worktree_name>`. Never create them inside a
project checkout or as its sibling. This host-local root is excluded from
`synchosts`; transfer anything needed on another host deliberately. Do not move
or remove existing worktrees solely to satisfy this policy.

1. Inspect Git status and recent history; read the governing contract and the
   live issue, including comments, dependencies, blockers, and conflicts.
2. Pick one executable issue within the approved contract and assign it before
   modifying behavior. One issue per session is the default.
3. Use a short-lived branch for substantial work. Keep commits small and use
   `feat`, `fix`, `refactor`, `test`, `docs`, or `chore` prefixes.
4. Open a PR referencing the issue and include exact verification evidence.
5. Synchronize `docs/spec.md` and affected protocol/operator docs when
   observable behavior changed.
6. Squash merge, delete the branch, and leave issue, parent-specification, and
   repository state accurate.

An owner-requested tiny documentation or workflow adjustment may stay on the
current branch. Explicitly authorized pairing, debugging, or quick-fix work may
do the same. Releases, versions, tags, and publication require separate owner
authorization. Never force-push `main` or use destructive Git operations without
explicit authorization.

GitHub Issues in this private repository are the tracker; use the repository's
`gh` remote inference. See `docs/agents/issue-tracker.md` and
`docs/agents/triage-labels.md`. Pull requests are delivery/review artifacts, not
the request or triage surface. Before reviewing, updating, or commenting on a
pull request, verify its current state. Treat merged or closed pull requests as
read-only historical records: do not modify or comment on them unless explicitly
requested; put follow-up work in an issue or a new pull request.

Before handoff, capture durable project-relevant learning in the appropriate
existing artifact when possible. If no artifact is needed, say why rather than
creating noise.

## Engineering and tests

- Prefer test-driven development (TDD) whenever possible.
- Prefer cohesive deep modules and precise interfaces. Avoid high cyclomatic
  complexity, deep nesting, god modules, vague utility layers, `any`, speculative
  factories, and abstractions without a current second behavior.
- Each new layer must identify a present difficulty in use or maintenance that
  it removes. Prefer small explicit interfaces at real change boundaries; a
  function or concrete module may be enough. Avoid layers that only forward
  calls or rename concepts without hiding meaningful complexity. Do not split
  durable invariants across layers to satisfy an architectural pattern.
- Prefer the shorter solution when both are equally clear and reliable. Add
  lines for concrete gains in readability, explicit control flow, removal of
  duplication, or isolation of an actual dependency. Do not hide behavior in
  dense expressions or compressed formatting.
- Make the smallest coherent change, not merely the smallest diff. When a small
  feature requires edits across unrelated layers, identify the coupling and fix
  the narrow boundary when practical within the accepted scope. Record larger
  cleanup separately; avoid parallel implementations, unrelated renames,
  formatting churn, and speculative extension points.
- Preserve error context. Validate untrusted boundaries strictly, reject unknown
  fields where the contract is closed, and use explicit public types, stable
  Queue error codes, exact identities/timestamps, bounded evidence, and a next
  action.
- Keep state transition, idempotency, fencing, and event-append invariants in one
  SQLite transaction owned by the domain module.
- Reject deterministic forward breakage before mutation and report every known
  blocker with an exact repair action. Do not claim transactional prediction of
  future host drift or external failures.
- Assert stable observable behavior and public contracts, not incidental call
  order, timestamps, generated IDs, log prose, provider names, or mock counts
  unless that detail is itself contractual.
- Keep the regular suite hermetic: no real models, Docker, SSH, TTS, credentials,
  external services, or user data. Real integrations are opt-in smoke tests.
- Inject controllable clocks and use deterministic fixtures for time, signals,
  descendants, Cancellation, Output, Result, and resource-limit behavior.
- When migrations change, test every supported source schema, rollback on
  failure, backup behavior, and newer-schema refusal.
- Comments should preserve non-obvious why, constraints, tradeoffs, and
  consequences—not narrate visible code. Preserve or update intent-bearing
  comments unless their rationale is proven obsolete.
- Treat `luizomf/ompi-old` only as historical evidence. Port an invariant or
  scenario only after validating it against the current OMQueue contract.

## Quality gates

The actual npm scripts are:

- `npm run build` — compile `src/**/*.ts` and `test/**/*.ts` to `dist/`.
- `npm run format` / `npm run format:check` — write/check Prettier formatting for
  source, tests, `package.json`, `tsconfig.json`, `README.md`, and root
  `docs/*.md`.
- `npm run typecheck` — strict TypeScript checking without emit.
- `npm test` — build, then run every compiled `dist/test/*.test.js` with
  `node:test`.

During development, run the smallest relevant test after building. Before
handoff for code or behavior changes, run `npm run format:check`,
`npm run typecheck`, and `npm test`. Report exact commands and outcomes; never
claim an unrun gate passed.

There is currently no lint script and no GitHub Actions workflow invoking these
gates. Prettier also does not cover `AGENTS.md`, `docs/adr/`, or `docs/agents/`.
For changes confined to those paths, manually inspect Markdown, links, claims,
and the exact diff; do not run unrelated gates merely for ceremony.

Use the established toolchain. If an expected quality check is absent, report the
gap and recommend separate setup work rather than adding tooling during unrelated
maintenance. Never weaken a passing gate or broadly suppress violations to make
new code pass; keep any necessary exception narrow and document its rationale.

## Safety and completion

- Inspect `.gitignore` before adding generated files, fixtures, runtime paths, or
  artifacts.
- Never commit Secrets, `.env` files, credentials, Pi sessions, conversations,
  runtime databases, artifacts, real logs, PIDs, sockets, or private user data.
- Treat paths, protocol frames, JSON, database rows, command arguments, and
  artifact metadata as untrusted at their boundary. Never log Secrets, tokens,
  keys, authorization headers, environment contents, or file contents.
- Preserve contract-required private modes for Queue-owned directories, files,
  and sockets. Keep the GitHub repository private.
- Before recursive or batch deletion, inspect the fully expanded target and
  prefer reversible deletion when practical.
- Review the exact diff for unrelated churn. End significant work with a concise
  summary, exact verification evidence, skipped checks with reasons, and any
  unresolved contract, safety, workflow, or enforcement gaps.
