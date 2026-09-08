## Engineering Principles

- **Reason from first principles.** Ground all architecture, logic, and abstractions strictly in intrinsic domain requirements. Cut off circular rationalizations, downstream caller accommodations, and treating legacy implementations as proof of necessity.
- **Root-cause resolution.** Trace and solve problems at their fundamental architectural origin. Cut off symptomatic patches and local workarounds, regardless of implementation effort.
- **Single source of truth (SSOT).** Maintain each piece of state, domain knowledge, and logic in exactly one authoritative location. Disallow redundant state tracking, duplicate representations, and split-brain synchronization.
- **Modular decomposition.** Divide responsibilities across cohesive, decoupled modules with minimal public interfaces arranged as a clear, comprehensible directed acyclic graph (DAG), ensuring module boundaries and dependency directions are identifiable from directory structure and public interfaces alone. Eliminate circular dependencies by redefining module boundaries and responsibility ownership. Cut off monolithic structures, flat namespaces, and internal abstractions leaking beyond their intended scope.

---

## Paradigm & Type Discipline

- **Functional programming.** Model state transitions and computations through pure functions and deterministic data flows. Eliminate hidden side effects and unconstrained mutable state.
- **Typed errors.** Model failure modes explicitly through typed domain return types. Disallow unchecked exceptions for recoverable control flow.

---

## Development & Codebase Grounding

- **Grounding in active code.** Derive system behavior and facts strictly from the active workspace codebase. Disregard Git history and past iterations.
- **Optimal end-state architecture.** Refactor decisively toward the cleanest global design. Disregard backward compatibility constraints and transitional or incremental stopgaps.
- **Zero code comments.** Express intent strictly through self-documenting code. Disallow code comments, which commonly cause—among other failure modes—redundancy (restating visible code), excuse-making that lets hacky workarounds pass and propagate across the codebase, and staleness (referencing obsolete implementation details). Move significant, non-obvious design decisions into ADRs instead of inline comments. Do not generate other documentation files unless explicitly requested.
- **Atomic commits.** Write single-line commit messages that concisely capture core intent. Disallow multi-line bodies and verbose descriptions.

---

## Documentation & ADR Editing

- **Authoritative reference material.** Record only confirmed conclusions and official invariants as standalone reference material. Strip all discussion traces, historical narratives, debunked hypotheses, and conversational negations (e.g., "unlike before", "not A"). Retain negation strictly when defining an essential structural boundary.

---

## Design principles

Aim for the most elegant model: a small set of orthogonal concepts from which every requirement follows naturally.

When a requirement or edge case doesn't fit, treat it as a sign the model is wrong. Revise the model so the case falls out of it, rather than adding a special case, flag, or exception on top. If no clean model covers it, state the tension explicitly instead of hiding it behind a patch.
