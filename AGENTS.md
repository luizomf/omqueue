# Project Guidelines

## Repository Context

OMQueue is a private project for a durable, per-user, per-host local Job queue
and Scheduler on macOS and Linux. The runtime targets TypeScript on Node.js 24,
and models are primary operators of its structured local interface.

## Sources of Truth

- `docs/spec.md` defines the current observable product contract when it exists.
- `CONTEXT.md` defines canonical domain language.
- `docs/adr/` records durable architecture decisions.
- GitHub Issues hold specs and executable units of work.

Development is spec-driven: when implementation and the approved spec conflict,
the spec controls until an explicit product decision revises it. Update the spec
before or with an observable behavior change; code and tests must not silently
redefine the product. Keep the contract evolvable by describing delivered
capabilities and genuine invariants without turning deferred possibilities into
permanent rejections.

Read the applicable sources before changing behavior or architecture. Surface
conflicts instead of silently overriding them.

## Working Agreements

- Keep changes small, explicit, complete, and easy to inspect.
- Prefer one package initially and modules separated by real responsibility.
- Use small interfaces, explicit names, strict types at boundaries, and validate
  all external input.
- Add dependencies and abstractions only for a current need.
- Reject deterministic forward breakage before a durable transition, reporting
  all blocking references and exact next actions. Do not pretend that later
  host drift or external failures can be predicted transactionally.
- Do not introduce a generic storage abstraction without a second durable
  backend with observable differences; follow ADR 0001.
- Use the canonical terms from `CONTEXT.md` in code, tests, issues, and docs.
- Use the user's language in chat. Use English for code, comments, repository
  documentation, issues, and commits.
- Ask only when ambiguity materially changes behavior, safety, scope, or
  required authority.

## Delivery Convergence

- Freeze the approved spec or issue before implementation. Implementation-era
  documentation may clarify delivery but does not create new acceptance criteria.
- Use one accountable implementation pass, one independent whole-diff review as
  evidence, and one consolidated correction pass. A targeted re-review is
  justified only when corrections materially change behavior, durable data,
  security, or acceptance evidence.
- Review findings must identify a reachable failure, regression, security issue,
  or violation of the approved contract. If work does not converge, simplify,
  split, or stop instead of launching autonomous writer/reviewer loops.
- Treat the queue in `luizomf/ompi-old` as Pi-specific historical evidence, not
  the initial implementation baseline. Port individual invariants and test
  scenarios only after validating them against the current OMQueue contract.

## Product Boundaries

- The Queue protocol is the only client interface. SQLite, artifacts, logs, and
  process state are not client APIs.
- The Command Runner uses a fixed structured executable, argument vector, and
  working directory, and delivers the complete validated Trigger input as
  canonical JSON on standard input. Wrappers own input transformation. Never
  construct or evaluate shell text.
- The current delivery ships the Queue core, OMQueue CLI, and Command Runner.
  Model and harness integrations remain external commands or protocol clients.
- The current delivery accepts manual and Schedule-produced Triggers only. Do
  not infer Hooks, dependency edges, or cascade behavior.
- The Queue daemon never inherits a submitting client's environment. It supplies
  only the canonical Command environment defined in `CONTEXT.md`.
- Path roots are portability aliases, not a sandbox. Do not inspect, allowlist,
  or reinterpret the behavior of an authorized command.
- OMQueue protects Queue integrity, not the host from an authorized Job. The
  invoked command or wrapper owns credentials, application security, and remote
  access; do not add Secret management or application policy to the Queue.
- The Command Runner does not provide an interactive session, PTY, or socket
  proxy, but it never blocks the command from creating or using those itself.
- Keep model-facing feedback concise and structured, with stable codes, exact
  timestamps, bounded Output, and direct references.
- Use monotonic time for durations, leases, backoff, and grace periods; use UTC
  instants for durable audit timestamps and convert only at presentation edges.
- Do not turn deferred possibilities into permanent product rejections.

## Security

- Never commit secrets, `.env` files, credentials, Pi sessions, conversations,
  runtime databases or artifacts, real logs, PIDs, or sockets.
- Treat command Output as opaque bytes and do not claim secret detection or
  redaction. Queue-owned diagnostics must not copy environment or file contents.
- Preserve unrelated work and never force-push or use destructive Git commands
  without explicit approval.

## Verification

- Exercise domain behavior against real temporary SQLite databases.
- Use a controlled clock and deterministic fixture executables for output,
  signals, descendants, Cancellation, Result artifacts, and resource limits.
- Test through the production Queue protocol interface and cover versioned
  migrations.
- Keep the regular suite hermetic: no real models, Docker, SSH, TTS, credentials,
  or user data. Real integrations are opt-in smoke tests.
- Assert observable behavior and invariants, not provider names or incidental
  configuration values.
- Run the relevant formatter, type checker, and tests. State clearly what was
  inspected but not executed.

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

## Git as Project Memory

Use Git as the durable backup, checkpoint system, and memory for this project:

- Inspect Git status, recent history, and relevant diffs before resuming work.
- Treat every coherent repository edit as checkpoint-worthy: verify it, commit
  it, and push it unless the owner explicitly says not to or the push is blocked.
- Create a checkpoint before risky experiments or broad changes.
- Use conventional commits and explain non-obvious intent in commit bodies or
  project docs.
- Keep the working tree understandable and do not mix unrelated changes.
- Never use Git to store secrets, raw conversations, or generated runtime state.

Keep the GitHub repository private. Use issues and short-lived branches for
substantial features. Tiny workflow or documentation adjustments may be
committed directly when requested. Release and version changes require explicit
authorization.
