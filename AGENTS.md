## Engineering Principles

- **Reason from first principles.** Ground all architecture, logic, and abstractions strictly in intrinsic domain requirements. Cut off circular rationalizations, downstream caller accommodations, and treating legacy implementations as proof of necessity.
- **Root-cause resolution.** Trace and solve problems at their fundamental architectural origin. Cut off symptomatic patches and local workarounds, regardless of implementation effort.
- **Single source of truth (SSOT).** Maintain each piece of state, domain knowledge, and logic in exactly one authoritative location. Disallow redundant state tracking, duplicate representations, and split-brain synchronization.
- **Modular decomposition.** Divide responsibilities across cohesive, decoupled modules with minimal public interfaces. Cut off monolithic structures, flat namespaces, and leaky internal abstractions.

---

## Paradigm & Type Discipline

- **Functional programming.** Model state transitions and computations through pure functions and deterministic data flows. Eliminate hidden side effects and unconstrained mutable state.
- **Typed errors.** Model failure modes explicitly through typed domain return types. Disallow unchecked exceptions for recoverable control flow.

---

## Development & Codebase Grounding

- **Grounding in active code.** Derive system behavior and facts strictly from the active workspace codebase. Disregard Git history and past iterations.
- **Optimal end-state architecture.** Refactor decisively toward the cleanest global design. Disregard backward compatibility constraints and transitional or incremental stopgaps.
- **Intentional documentation.** Express intent primarily through self-documenting code, reserving concise comments solely for non-obvious domain decisions; continuously reconcile and prune outdated comments. Do not generate documentation files unless explicitly requested.
- **Atomic commits.** Write single-line commit messages that concisely capture core intent. Disallow multi-line bodies and verbose descriptions.

---

## Documentation & Comment Editing

- **Authoritative reference material.** Record only confirmed conclusions and official invariants as standalone reference material. Strip all discussion traces, historical narratives, debunked hypotheses, and conversational negations (e.g., "unlike before", "not A"). Retain negation strictly when defining an essential structural boundary.

---

