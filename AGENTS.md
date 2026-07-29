# Rules

AI context for this repository. Read this before doing anything.

---

## Hard Rules

These are non-negotiable. If speed conflicts with these rules, follow the rules.

1. **Start with simple solutions and increase complexity only for a current
   need.** Do not add dependencies, generic abstractions, or infrastructure for
   deferred possibilities.
2. **Understand the accepted request before changing behavior.** Read the live
   issue, governing contract, `CONTEXT.md`, applicable ADRs, and relevant code.
   Ask only when a material behavior, safety, scope, or authority decision
   remains unresolved.
3. **The approved contract controls.** Implementation and tests must not
   silently redefine observable behavior. Clarify an issue or specification
   before or with a behavior change without inventing new acceptance criteria.
4. **Use canonical OMQueue language.** Names in code, tests, issues, and docs
   must follow `CONTEXT.md`.
5. **Every shared behavior change ships with a targeted test.** Exercise domain
   behavior against real temporary SQLite databases and observable client
   behavior through the production Queue protocol.
6. **Run the smallest relevant test during development and the required
   formatter, type checker, and hermetic suite before handoff.** State clearly
   what was inspected but not executed.
7. **Keep durable Queue transitions behind the SQLite domain module.** Only the
   Queue daemon writes SQLite; do not add a generic storage adapter without a
   second durable backend with observable differences.
8. **Keep the execution boundary structured and deterministic.** Execute a fixed
   executable and argument vector directly, deliver canonical Trigger JSON on
   stdin, and never construct or evaluate shell text or inherit a submitting
   client's environment.
9. **Turn project conversations into durable artifacts.** Capture accepted
   product context, decisions, bugs, plans, and constraints in the smallest
   appropriate issue, specification, ADR, domain doc, user doc, test, or
   repository rule instead of leaving them only in chat.
10. **Keep `AGENTS.md` as a map, not an encyclopedia.** Put durable invariants
    and navigation here. Put detailed product behavior in issues, `CONTEXT.md`,
    ADRs, protocol docs, and tests.

**CRITICAL:** Check live GitHub issues and native dependency/conflict state before
starting feature work. Confirm whether the request is open, blocked, deferred,
already delivered, or in conflict with another change to the single SQLite
module. Keep tracker state accurate as part of delivery.

---

## Repository context

- **Product:** OMQueue, a durable per-user, per-host local Job queue and
  Scheduler for macOS and Linux.
- **Stack:** Node.js 24, TypeScript strict ESM, built-in `node:sqlite`, and
  `node:test`.
- **Client boundary:** the versioned owner-private Unix-socket Queue protocol;
  SQLite, artifacts, logs, and process discovery are not client APIs.
- **Language:** English for code, comments, commits, issues, and repository
  documentation. Use the owner's language in chat.
- Models are primary operators of the structured local interface, so diagnostics
  must remain concise, bounded, stable, and actionable.
- Otavio may dictate informal or imperfectly transcribed messages. Infer intent
  from the accepted issue and repository evidence, but do not guess through a
  material ambiguity.
- End significant changes with a clear summary and exact verification evidence.

## Project map

OMQueue accepts manual or Schedule-produced Triggers, snapshots immutable Job
Definitions into Jobs, and executes authorized Commands while keeping internal
Workflow and business meaning opaque.

### Sources of truth

- `docs/spec.md` is the living, versioned observable product contract.
- GitHub Issues preserve approved baselines, amendments, discussion, and
  executable delivery units.
- `CONTEXT.md` defines canonical domain language and boundaries.
- `docs/adr/` contains accepted architecture decisions.
- `docs/agents/` configures tracker, labels, and domain-document discovery.
- Current source, migrations, and tests establish integrated behavior already
  delivered under the approved contract.

When sources conflict, the newest accepted specification or issue controls.
Updating `docs/spec.md` is part of delivering any amendment to its observable
contract. Surface conflicts rather than silently choosing implementation
behavior.

### Stable paths

- `src/daemon.ts` — foreground daemon ownership, startup, and lifecycle
- `src/protocol.ts` — versioned Queue protocol parsing, dispatch, and clients
- `src/cli.ts` — human and JSON CLI presentation
- `src/sqlite-state.ts` — forward-only database migration gate and schema
  sequence
- `src/definition-store.ts` — deep SQLite-backed domain transitions and Queue
  events
- `src/definition.ts`, `src/definition-readiness.ts` — Definition contracts,
  readiness, and Path-root resolution
- `src/trigger.ts` — public Job, Attempt, and Trigger representations
- `src/attempt-*.ts` — Attempt launch, supervision, and terminal evidence
- `test/` — hermetic protocol, CLI, process, migration, and domain coverage
- `docs/queue-daemon-protocol.md` — delivered daemon/protocol behavior
- `docs/host-configuration.md` — strict Host configuration and XDG roots

## Product boundaries

- A Job Definition is inert until a Trigger creates a Job from an immutable
  revision snapshot.
- The Queue manages mechanical lifecycle, Attempts, outcomes, Output, and
  recovery evidence. It does not interpret Workflow progress or business
  success.
- Path roots are portability aliases, not a sandbox or authorization boundary.
- Authorized commands may create their own subprocesses, PTYs, sockets, network
  connections, and filesystem effects. OMQueue does not provide an interactive
  session, PTY, or socket proxy.
- The Queue owns no application Secrets, custom environment injection, `.env`
  loading, credential policy, or Output-redaction guarantee.
- Model, provider, harness, and notification integrations remain external
  commands or Queue-protocol clients.
- The current contract admits manual and Schedule-produced Triggers. Do not
  infer Hooks, dependency edges, or terminal-event cascades.
- Treat command Output as opaque bytes. Queue diagnostics must not copy
  environment values or file contents.
- Use monotonic time for durations, leases, backoff, and grace periods. Use UTC
  instants for durable audit timestamps and presentation boundaries.
- Do not convert deferred possibilities into permanent product rejection.

---

## Workflow

OMQueue uses spec-anchored development. Freeze observable product behavior in
an approved specification or parent contract, commit the accepted contract to
`docs/spec.md`, and then break it into executable issues. Keep the document
synchronized when accepted learning changes observable behavior. Implementation
issues may clarify delivery but must not silently add acceptance criteria or
revise the contract.

Default flow: **accepted spec -> executable issue -> short-lived branch -> PR ->
squash merge**.

Tiny workflow or documentation adjustments may be committed directly when the
owner requests them. A quick local fix, debugging pass, or pairing session may
also stay on the current branch when explicitly authorized.

1. Inspect Git status, recent history, the governing specification, the live
   issue, and dependency/conflict state.
2. Pick or create one executable issue within the approved contract and assign
   it before modifying the repository.
3. Create a short-lived branch for substantial work.
4. Work in small conventional commits: `feat`, `fix`, `refactor`, `test`,
   `docs`, or `chore`.
5. Open a PR that references the issue and includes verification evidence.
6. Update `docs/spec.md` in the same delivery when observable behavior changed.
7. Squash merge, delete the branch, close completed parent specifications, and
   leave the issue and repository state accurate.

Release versions, tags, and publication require explicit owner authorization.
Never force-push `main`.

Keep sessions focused. One issue per session is the default. Leave a clear
handoff when work continues in another context.

### Conversation capture

Before handoff, decide whether accepted project-relevant conversation should
create or update a durable artifact:

- **Issue:** actionable work, bug, cleanup, follow-up, or delivery slice.
- **Specification:** product behavior, user workflows, acceptance boundaries, or
  a larger delivery contract.
- **ADR:** durable architecture, persistence, process, security, migration, or
  operational decisions.
- **`CONTEXT.md`:** canonical language and domain boundaries.
- **Documentation:** stable setup, protocol, CLI, troubleshooting, or operator
  behavior.
- **Test or check:** a mechanical invariant or repeated regression.

Prefer updating an existing artifact over creating a duplicate. If the correct
artifact is not established, recommend one and ask before publishing. When no
artifact is needed, say why in the handoff.

When the same mistake recurs, record the smallest durable correction and prefer
an enforceable test or check over another prose reminder.

---

## Agent skills

### Issue tracker

Specs and issues are tracked in this repository's private GitHub Issues. See
`docs/agents/issue-tracker.md`.

### Triage labels

Use the standard omskills category and state labels. See
`docs/agents/triage-labels.md`.

### Domain docs

This is a single-context repository with `CONTEXT.md` at the root and durable
architecture decisions under `docs/adr/`. See `docs/agents/domain.md`.

---

## Implementation defaults

- Keep changes small, complete, reviewable, and limited to the accepted issue.
- Preserve unrelated work and integrated protocol, CLI, migration, event, and
  watch behavior unless the issue explicitly changes it.
- Separate modules by real responsibility. Prefer a deep interface that hides
  durable invariants over thin repository or storage facades.
- Keep all state transition, idempotency, fencing, and event-append invariants in
  one SQLite transaction owned by the domain module.
- Reject deterministic forward breakage before mutation and report every known
  blocking reference with an exact repair action. Do not claim transactional
  prediction of later host drift or external failures.
- Treat `luizomf/ompi-old` only as historical evidence. Port an invariant or test
  scenario only after validating it against the current OMQueue contract.
- Validate every external boundary strictly, reject unknown fields where the
  contract is closed, and use explicit types for public shapes.
- Use stable Queue error codes, exact timestamps, direct identities and
  references, bounded evidence, and an exact next action.
- Never use shell text for Command execution. Pass executable and argument
  vectors directly.
- Keep application configuration, credentials, remote resources, and command
  internals opaque to the Queue.
- Inject controllable clocks and use deterministic fixture executables for time,
  signals, descendants, Cancellation, Output, Result, and resource-limit tests.
- Exercise migrations from every supported schema version and test failure
  rollback, backup behavior, and newer-schema refusal when migration behavior
  changes.
- Keep the regular suite hermetic: no real models, Docker, SSH, TTS, credentials,
  external services, or user data. Real integrations are opt-in smoke tests.
- Assert observable behavior and invariants rather than provider names,
  incidental configuration, or implementation call order. Inspect SQL schema
  directly only when testing migrations or durable database invariants.
- Use guard clauses, precise names, explicit interfaces, and strict TypeScript.
  Avoid `any`, vague utility modules, speculative factories, and abstractions
  without a current second behavior.
- Update public protocol and operator documentation with delivered observable
  changes.
- Use the repository formatter and type checker; do not bikeshed enforced style.

---

## Safety rules

Always apply these checks:

- Inspect `.gitignore` when adding generated files, fixtures, runtime paths, or
  artifacts.
- **Never commit secrets, `.env` files, credentials, Pi sessions,
  conversations, runtime databases, artifacts, real logs, PIDs, or sockets.**
- Treat paths, protocol frames, JSON, database rows, command arguments, and
  artifact metadata as untrusted at their boundary.
- Never log Secrets, tokens, private keys, authorization headers, environment
  contents, file contents, or private user data.
- Use private modes for Queue-owned directories and sensitive files as required
  by the contract.
- Keep the GitHub repository private.
- No destructive Git operations or force-pushes without explicit owner
  authorization.
- Before recursive or batch deletion, inspect the fully expanded target and
  prefer reversible deletion when practical.
