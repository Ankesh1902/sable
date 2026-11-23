# ADR 0004 — SPL dialect: Splunk-compatible surface, stricter underneath

**Status:** accepted (Phase 1)
**Deciders:** query engine
**Affects:** Phase 4, Phase 6

## Context

Users migrating from Splunk have muscle memory for a specific dialect. Fidelity matters
for adoption, but Splunk's grammar has genuine ambiguities (implicit AND vs. OR,
`NOT` precedence, bare terms that look like field assignments) and several features that
are impossible to implement safely at scale (unbounded backtracking regex, unbounded
subsearches).

Sable also needs properties Splunk does not guarantee: a deterministic plan for a saved
search, a hard scan budget, and a stable error taxonomy.

## Decision

1. **Surface compatibility.** Support the commands in `03-spl-grammar.ebnf` with Splunk's
   names and argument shapes, including the ergonomic bare leading term list
   (`index=main error` == `search index=main error`), implicit AND between adjacent terms,
   and `NOT` > `AND` > `OR` precedence.
2. **Explicit grammar.** The grammar is published as EBNF and is the parser's contract. It
   is *more* precise than Splunk's documentation where Splunk is ambiguous, and every
   divergence is listed in `docs/reference/spl-reference.md` under "Differences".
3. **Stricter semantics, surfaced early.**
   - Unknown commands and unknown `eval` functions are **parse-time errors**, not silent
     no-ops. (`SPL-E002`)
   - Arity and type errors are caught at plan time with the offending column named.
   - `bins` and `span` together on `timechart` is an error (`SPL-E011`) rather than one
     quietly winning.
   - Subsearch nesting is capped at 4 (`SPL-E009`); `append`/`set` are the supported
     composition primitives.
4. **RE2 regex only** (`rex`, `regex`, `where match()`). No backreferences, no lookaround.
   This is a deliberate availability trade-off: linear-time matching means a hostile or
   careless pattern cannot stall a shared indexer. Named groups `(?P<name>...)` are
   supported and are the documented extraction form.
5. **Deterministic planning.** A saved search records its `normalized_plan` and the
   `snapshot_bucket_set` it ran against, so a re-run is reproducible and auditable.
6. **Budgets are part of the language contract.** `max_rows`, `scan_budget_bytes`, and
   `timeout_sec` are query properties; exceeding them yields a structured
   `RESULT_TRUNCATED` warning with counts, never a silent partial answer.

## Alternatives considered

1. **Full Splunk compatibility including regex backreferences.** Rejected: PCRE backtracking
   is a denial-of-service vector in a multi-tenant indexer, and no scan budget can bound a
   catastrophic pattern.
2. **Design a cleaner, non-compatible language (e.g. SQL-like).** Best engineering, worst
   adoption; migration cost for the target user is the entire point of the project.
3. **Embed an existing query engine (DataFusion/Calcite).** Would not give Splunk command
   semantics (`transaction`, `timechart` `by` with `limit`/`other`, `eval` multivalue
   functions) without a large translation layer, and the map/reduce split would fight the
   engine's optimizer.

## Consequences

- Some Splunk searches will fail loudly where Splunk silently succeeded. This is the
  intended behavior and is documented with a migration table.
- The parser must be robust: a fuzz corpus in `test/testdata/spl/{valid,invalid}` plus
  `tools/splgen` runs under `go test -fuzz` in CI, with a rule that no input may panic or
  take > 5 ms to reject.
- The planner owns RBAC filter injection, so a search can never be planned against an
  index the role cannot read — enforced structurally rather than by a runtime check.

## Verification

- Golden corpus round-trip: parse → print → parse must be stable for every valid query.
- Table-driven tests asserting the exact error code for each malformed query class.
- An end-to-end fixture set replays 40 representative Splunk searches and compares results
  against recorded expectations in `test/integration/spl_end_to_end_test.go`.
