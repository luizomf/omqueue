# Domain Docs

OMQueue is a single-context repository. Engineering skills consume these files
as distinct sources of truth:

- `CONTEXT.md` defines shared domain language and boundaries.
- `docs/adr/` records durable architecture decisions and their rationale.
- `docs/spec.md` defines observable product behavior when it exists.

Before changing behavior or architecture, read `CONTEXT.md`, the relevant ADRs,
and `docs/spec.md` when present. Proceed silently when `docs/spec.md` does not
yet exist; do not create a placeholder.

Use canonical glossary terms in code, tests, issues, and documentation. If a
proposed change conflicts with an ADR or the spec, surface the conflict instead
of silently overriding it.
