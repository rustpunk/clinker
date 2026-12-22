# AI Onboarding: Open Questions

Verified against working tree fb07dd7c (2026-07-26).

Purpose: Track unresolved documentation, architecture, API-stability, and
testing questions before future agents treat them as facts.

Dating convention: questions 1-27 were filed 2026-06-15 with the initial
registry; entries filed later carry an explicit `Filed:` line, and every new
question must include one. Question numbers are stable and never reused;
resolved or merged entries move to the Resolved Archive at the end of this
file, keeping their numbers.

## Source Evidence

Validate this page against:

- `docs/ai/*.md`
- `AGENTS.md`
- `crates/*/AGENTS.md`
- `Cargo.toml`
- `crates/*/Cargo.toml`
- Current Rust source, tests, examples, CI, and user/engine docs before acting
  on any item below.

Existing files under `docs/*`, `notebooklm-sources/*`, and older planning docs
may be stale. Do not copy their claims into code or docs without source
evidence.

## High Priority

### 1. Should executor runs consume the stored `CompiledPlan` DAG directly, or is re-entering compilation through `CompiledPlan::config()` intentional?

- Question: Is `PipelineExecutor::run_plan_with_readers_writers` expected to
  execute the stored `CompiledPlan` artifacts directly, or is the current
  delegation through `plan.config()` part of the intended runtime contract?
- Why it matters: The public boundary says executor APIs accept compiled plans,
  not raw config. If runtime recompilation is accidental, plan reuse,
  diagnostics, provenance, and tests may be weaker than the API suggests. If it
  is intentional, docs should explain why.
- Files/modules involved: `docs/ai/10_ARCHITECTURE.md`,
  `docs/ai/30_DESIGN_RULES.md`, `crates/clinker-exec/AGENTS.md`,
  `crates/clinker-plan/AGENTS.md`, `crates/clinker-exec/src/executor/mod.rs`,
  `crates/clinker-plan/src/plan/compiled.rs`,
  `crates/clinker-plan/src/config/pipeline/`.
- Suggested way to resolve it: Trace the executor run path and decide whether
  direct DAG execution is the target. Add regression tests around plan reuse or
  document the deliberate recompile step with its invariants.
- Priority: High
- Status: Resolved
- Decision: D-01 through D-11
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` records the authoritative stored-plan and runtime-envelope contract; `crates/clinker-exec/src/executor/mod.rs` and `crates/clinker-plan/src/plan/compiled.rs` show the current recompile path and stored artifacts.
- Implementation owner: Phase 5 / PERF-01
- Verified: 2026-07-29

### 2. Should the folder overlay gain a `resources:` surface, and how broad should composition resources become?

(Absorbs former question 9, which asked how far composition resource kinds
should extend beyond file resources — the same declaration-only subsystem.
The per-value `fixed`-lock half of this entry is resolved; see the archive.)

- Resolution: The planning fork is implemented. A bounded, strict
  `[catalog.resources]` admits the typed `file` kind; composition signatures
  declare slots, scalar call sites bind logical identities, and group,
  channel-wide, and per-target `resources:` leaves rebind those slots through
  the existing fixed/provenance rules. Unknown kinds, names, slots,
  capability mismatches, inline objects, and credential-like selectors fail
  closed. Runtime credential resolution and opener activation remain the
  deliberately separate, partially implemented half of D-12/D-15.
- Why it matters: Future work may add a resource kind only by extending the
  closed descriptor/capability/opener/identity matches with tests and docs. It
  must not infer schemas or add credentials to reusable catalog, call-site, or
  overlay content.
- Files/modules involved: `crates/clinker-channel/src/manifest.rs`,
  `crates/clinker-channel/src/resolve.rs`,
  `crates/clinker-plan/src/config/composition/resource.rs`,
  `crates/clinker-plan/src/resources/mod.rs`,
  `crates/clinker-plan/src/plan/bind_schema/`,
  `docs/user/src/pipelines/compositions.md`.
- Resolution evidence: `crates/clinker-plan/tests/runtime_resources.rs`,
  `crates/clinker-channel/tests/resource_rebinding.rs`, and
  `crates/clinker-lineage/tests/logical_identity.rs` pin the typed planning,
  overlay, bounds, redaction, fingerprint, and dataset-identity contracts.
- Priority: Medium
- Filed: 2026-06-15; updated 2026-07-03 (fixed-lock half landed) and 2026-07-24
  (merged question 9).
- Documentation status: The user guide documents the planning syntax and the
  implemented credential-free file-resource activation path. It states
  explicitly that credential-profile selection and credential-bearing
  activation have not landed.
- Status: Resolved
- Decision: D-12 through D-15
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` records D-13/D-14 as implemented and D-12/D-15 as partial; the three focused targets named above exercise current source.
- Implementation owner: AUTH-01
- Verified: 2026-08-16

### 3. Should pipeline-target channel config keys be validated before overlay application?

- Question: Is deferred validation for pipeline-targeting channel config keys
  intentional, or should pipeline targets get validation comparable to
  composition targets?
- Why it matters: Composition-target channel keys are checked against a symbol
  table, but pipeline-targeting fixtures are described as deferred. Weak
  validation can hide misspelled overrides until later or allow inconsistent
  provenance.
- Files/modules involved: `crates/clinker-channel/AGENTS.md`,
  `crates/clinker-channel/src/resolve.rs`,
  `crates/clinker-channel/src/overlay.rs`,
  `crates/clinker-channel/src/manifest.rs`,
  `crates/clinker-channel/tests/overlay_resolution_test.rs`,
  `docs/user/src/pipelines/channels.md`.
- Suggested way to resolve it: Define the intended pipeline-target validation
  surface. Add tests for valid keys, unknown keys, precedence, diagnostics, and
  the exact point where invalid overlays fail.
- Priority: High
- Status: Resolved
- Decision: D-43
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` requires pre-fold validation of every overlay layer; `crates/clinker-channel/src/resolve.rs` and `crates/clinker-channel/src/overlay.rs` are the current resolution boundary.
- Implementation owner: Phase 2 / CORR-06
- Verified: 2026-07-29

### 4. What is the intended boundary between `clinker-schema` and `clinker-plan`, and how complete should its validation be?

(Absorbs former question 5 — discovery/validation depth is one half of the same
strengthen-or-keep-advisory decision.)

- Question: Should `clinker-schema` remain an advisory edge/authoring crate, or
  should schema discovery and validation move into the planner's compile-time
  boundary? If it stays advisory, how complete should `extract_schema_refs`,
  include/exclude glob behavior, format matching, and CXL field validation be?
- Why it matters: `clinker-schema` currently depends on `clinker-plan`, returns
  warnings, and uses lighter validation than the planner: glob matching is
  simple filename wildcards, `schema:` extraction is line-oriented, CXL field
  extraction is heuristic, and some warning variants appear unused. Agents need
  to know whether to strengthen this crate or keep it separate from canonical
  planning; docs and tests should not imply full workspace validation unless it
  is implemented.
- Files/modules involved: `docs/ai/20_CRATE_MAP.md`,
  `docs/ai/90_CRATE_AGENT_PLAN.md`, `crates/clinker-schema/AGENTS.md`,
  `crates/clinker-schema/src/lib.rs`, `crates/clinker-schema/src/validate.rs`,
  `crates/clinker-schema/src/discovery.rs`, `crates/clinker-plan/src/schema/`,
  `crates/clinker-plan/src/config/pipeline/`.
- Suggested way to resolve it: Maintainers should choose the boundary and
  document it in crate docs and AI docs. If `clinker-schema` stays advisory,
  user docs should avoid compiler-grade claims and tests should pin the current
  heuristic limitations; if it moves toward planning, replace heuristics with
  structured YAML/CXL parsing, expand warning coverage, and add planner tests.
- Priority: High
- Filed: 2026-06-15; merged question 5 on 2026-07-24.
- Status: Resolved
- Decision: D-17
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` makes `clinker-plan` the sole execution-admission authority and bounds `clinker-schema` as advisory; `crates/clinker-schema/src/validate.rs` contains the current advisory checks.
- Implementation owner: AUTH-02
- Verified: 2026-07-29

### 6. Should user-facing docs be updated to the unified `nodes:` shape and all current node types?

(Absorbs former question 20 — choosing canonical envelope/document-context
docs and marking stale envelope examples historical is part of the same
stale-user-docs sweep.)

- Question: Which older user/engine docs still describe retired
  `inputs:` / `outputs:` / `transformations:` shapes or "eight node types",
  which envelope/document-context examples use retired shapes, and should they
  be modernized now?
- Why it matters: Current planning code accepts a unified `nodes:` list with
  eleven node variants. Stale docs can cause agents to revive retired config
  shapes, omit active nodes such as `reshape`, `cull`, and `envelope`, or copy
  stale envelope snippets into tests and examples.
- Files/modules involved: `docs/ai/70_GLOSSARY.md`,
  `crates/clinker-plan/AGENTS.md`,
  `crates/clinker/AGENTS.md`, `docs/user/src/getting-started/concepts.md`,
  `docs/user/src/pipelines/structure.md`, `docs/user/src/pipelines/envelope-and-doc-context.md`,
  `docs/user/src/nodes/envelope.md`,
  `crates/clinker-plan/src/config/pipeline_node.rs`,
  `crates/clinker-exec/src/executor/envelope_dispatch.rs`.
- Suggested way to resolve it: Audit user and engine docs for retired shapes,
  update examples to unified `nodes:`, pick canonical envelope examples, and
  add doc/example checks where feasible so future changes do not drift.
- Priority: High
- Filed: 2026-06-15; merged question 20 on 2026-07-24.
- Status 2026-07-26: The live user and engine books now describe all eleven
  node variants, node-specific wiring, the `_compose:` plus `nodes:` definition
  shape, and current analytic-window nesting. The committed
  `examples/pipelines/compositions/*.comp.yaml` corpus still contains retired
  `transformations:` definitions, so this question remains open until those
  examples are modernized or explicitly marked historical.
- Status: Resolved
- Decision: D-44
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` classifies the composition examples as executable documentation and requires `_compose:` plus `nodes:`; `examples/pipelines/compositions/` is the owned migration corpus.
- Implementation owner: AUTH-04
- Verified: 2026-07-29

### 96. How should a composition deliver rows directly from a Cull terminal?

- Filed: 2026-12-21.
- Status: Open. A local two-row execution with `partition_by: [k]`,
  `removed_to: excluded` and a rule dropping groups with amount above five
  compiled all three aliases `screen`, `screen.main` and `screen.excluded`.
  Each run stopped because the planned producer input was unavailable.
  A Transform consuming the selected branch inside the composition returned
  only the expected kept or removed row.
- Evidence: `clinker-exec/src/executor/cull_dispatch.rs` materializes
  outgoing edges. `composition_dispatch.rs` requests an unqualified
  terminal buffer. Retaining the selector in `BoundBody` for static
  lineage does not reserve a runtime reader. Qualify buffer ownership,
  spill and deferred execution before promising delivery of either group.

## Medium Priority

### 8. Is `clinker-format -> cxl` a permanent layering rule?

- Question: Should `clinker-format` continue depending on `cxl` for
  doc-path-aware envelope/extraction behavior, or should CXL-aware logic move
  into planning or execution?
- Why it matters: The dependency is current and working, but it makes the
  format crate more than a pure serialization leaf. Future format or envelope
  changes need to know whether this coupling is architectural or transitional.
- Files/modules involved: `docs/ai/10_ARCHITECTURE.md`,
  `docs/ai/20_CRATE_MAP.md`, `crates/clinker-format/AGENTS.md`,
  `crates/clinker-format/Cargo.toml`, `crates/clinker-format/src/schema.rs`,
  `crates/clinker-format/src/doc_index.rs`, `crates/cxl/`.
- Suggested way to resolve it: Ask maintainers to classify the edge as
  intentional or debt. If intentional, document the allowed CXL use in
  `clinker-format`; if not, plan a refactor boundary and tests.
- Priority: Medium
- Status: Resolved
- Decision: D-20
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` permits only logical-type and document-path/index use; `crates/clinker-format/Cargo.toml`, `crates/clinker-format/src/schema.rs`, and `crates/clinker-format/src/doc_index.rs` show the current dependency and use.
- Implementation owner: Phase 1 / CONT-05
- Verified: 2026-07-29

### 10. Which planner and CXL public APIs are stable user-facing API versus internal exposed surface?

- Question: Should public symbols such as `cxl::resolve::HashMapResolver`,
  `cxl::typecheck::Row`, and legacy `clinker_plan::config::route::RouteConfig`
  / `RouteBranch` be documented as stable, test/support, or cleanup debt?
- Why it matters: AI docs list public APIs so future agents recognize them, but
  public visibility does not always imply a compatibility promise. Extending or
  documenting test doubles and legacy config structs as stable would freeze
  accidental surface area.
- Files/modules involved:
  `crates/cxl/AGENTS.md`, `crates/cxl/src/resolve/mod.rs`,
  `crates/cxl/src/resolve/test_double.rs`,
  `crates/cxl/src/typecheck/row.rs`,
  `crates/clinker-plan/src/config/route.rs`,
  `crates/clinker-plan/src/config/pipeline_node.rs`.
- Suggested way to resolve it: Add crate-level public API policy. Deprecate,
  hide, or document each public symbol based on intended downstream use, and add
  tests only for the promised surface.
- Priority: Medium
- Status: Resolved
- Decision: D-18 and D-19
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` defines the curated compatibility facade and classifies every seeded symbol; current exports live in `crates/cxl/src/resolve/mod.rs`, `crates/cxl/src/typecheck/row.rs`, and `crates/clinker-plan/src/config/route.rs`.
- Implementation owner: Phase 1 / CONT-04
- Verified: 2026-07-29

### 11. Are parsed CLI flags that appear weakly wired intentional placeholders or documentation drift?

- Question: Which `clinker run` flags are fully implemented runtime behavior,
  and which are parse-only, test-only, or future placeholders?
- Why it matters: The CLI is public. Docs should not promise behavior for flags
  that are not used in the run path, and agents should not wire them casually in
  core crates without tests.
- Files/modules involved: `crates/clinker/AGENTS.md`,
  `crates/clinker/src/main.rs`,
  `docs/user/src/ops/cli-reference.md`,
  `crates/clinker/tests/`.
- Suggested way to resolve it: Audit `RunArgs` fields from parsing through
  execution. For each flag, add behavior tests, document it, or mark/remove it
  if intentionally reserved.
- Priority: Medium
- Documentation status: The known `--channel` omission and the incorrect claim
  that `-n/--dry-run-n` implies `--dry-run` were corrected on 2026-07-26. The
  broader field-by-field wiring audit remains open.
- Status: Resolved
- Decision: D-45
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` prohibits accepted parse-only options and names the first audit set; `crates/clinker/src/main.rs` is the current `RunArgs` and run-path authority.
- Implementation owner: AUTH-05
- Verified: 2026-07-29

### 14. Should `PipelineCounters::ok_count` use a globally unique source-row identity?

- Question: Should successful-record deduplication use source plus row identity
  instead of `row_num` alone?
- Why it matters: Row-number collisions across sources can undercount distinct
  inputs; `counters.rs` now documents this as a known limitation but still keys
  by `row_num`. Counter semantics are visible through metrics and `$pipeline`
  CXL counters.
- Files/modules involved: `crates/clinker-record/AGENTS.md`,
  `crates/clinker-record/src/counters.rs`,
  `crates/clinker-exec/src/executor/params.rs`,
  `docs/user/src/ops/metrics.md`,
  `docs/user/src/pipelines/variables.md`.
- Suggested way to resolve it: Define the row identity model, update counters
  and serialization if needed, and add multi-source tests that pin expected
  counts.
- Priority: Medium
- Status: Resolved
- Decision: D-46
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` defines `SourceRowId { source: PlanNodeId, ordinal: u64 }`; `crates/clinker-record/src/counters.rs` documents the current row-number-only limitation.
- Implementation owner: Phase 2 / CORR-02
- Verified: 2026-07-29

### 15. Is the optional `clinker-exec -> clinker-bench-support` `bench-alloc` edge acceptable long term?

- Question: Should allocation instrumentation remain as a feature-gated normal
  dependency edge from executor to benchmark support, or move elsewhere?
- Why it matters: The edge is feature-gated but still crosses from runtime into
  benchmark support. Future agents need to know whether this is a blessed
  exception or debt.
- Files/modules involved: `docs/ai/10_ARCHITECTURE.md`,
  `docs/ai/20_CRATE_MAP.md`, `docs/ai/40_COMMON_PATTERNS.md`,
  `docs/ai/60_PERFORMANCE_NOTES.md`, `crates/clinker-exec/AGENTS.md`,
  `crates/clinker-bench-support/AGENTS.md`,
  `crates/clinker-exec/Cargo.toml`,
  `crates/clinker-exec/src/executor/stage_metrics.rs`,
  `crates/clinker-bench-support/src/alloc.rs`.
- Suggested way to resolve it: Confirm the feature-gated edge policy. If kept,
  document it as an explicit exception and add dependency tests/gates if
  practical. If not, move allocation hooks into a lower or benchmark-only crate.
- Priority: Medium
- Status: Resolved
- Decision: D-21
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` permits only repaired feature-gated instrumentation and marks current measurements untrusted; `crates/clinker-exec/Cargo.toml` carries the `bench-alloc` edge.
- Implementation owner: Phase 1 / CONT-05
- Verified: 2026-07-29

### 16. Which benchmark identifiers, cache keys, generated formats, and CI JSON fields are compatibility surfaces?

- Question: Are `Scale` labels, `FieldKind`/`DataFormat` discriminants,
  `BenchDataCache` hash inputs, unsupported generated formats, and
  `target/bench-results/summary.json` fields stable enough to preserve?
- Why it matters: Changing these can invalidate benchmark comparisons, cached
  data, and downstream CI/report tooling. Adding unsupported benchmark YAML
  without generator support can create false coverage.
- Files/modules involved: `crates/clinker-bench-support/AGENTS.md`,
  `crates/clinker-benchmarks/AGENTS.md`,
  `crates/clinker-bench-support/src/lib.rs`,
  `crates/clinker-bench-support/src/cache.rs`,
  `crates/clinker-benchmarks/src/format_mapping.rs`,
  `crates/clinker-benchmarks/src/report.rs`,
  `benches/pipelines/`.
- Suggested way to resolve it: Write a benchmark compatibility note covering
  stable identifiers, cache invalidation policy, unsupported generated formats,
  and report schema expectations. Add tests for report JSON if downstream tools
  depend on it.
- Priority: Medium
- Status: Resolved
- Decision: D-47
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` defines versioned machine IDs, manifests, caches, and report envelopes; `crates/clinker-bench-support/src/cache.rs` and `crates/clinker-benchmarks/src/report.rs` expose the current surfaces.
- Implementation owner: Phase 5 / PERF-07
- Verified: 2026-07-29

### 17. Should direct `serde_saphyr::from_str` calls in tests be allowed exceptions?

- Question: Is direct use of `serde_saphyr::from_str` in tests an approved
  test-local exception to the YAML chokepoint rule, or should all tests use
  `clinker_plan::yaml::from_str` too?
- Why it matters: The production rule is strict because spans, parser budgets,
  and `Spanned<T>` behavior are load-bearing. Tests can accidentally become
  copy-paste sources for production code.
- Files/modules involved: `docs/ai/30_DESIGN_RULES.md`,
  `docs/ai/40_COMMON_PATTERNS.md`, `crates/clinker-plan/AGENTS.md`,
  `crates/clinker-plan/src/yaml.rs`,
  `crates/clinker-exec/tests/composition_binding_test.rs`.
- Suggested way to resolve it: Decide whether tests may bypass the chokepoint.
  If allowed, document the narrow exception. If not, update tests and add an
  `rg`-based check or review rule.
- Priority: Medium
- Status: Resolved
- Decision: D-22
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` rejects test-local parser bypasses; `crates/clinker-plan/src/yaml.rs` is the canonical wrapper and `crates/clinker-exec/tests/composition_binding_test.rs` contains the current exception to remove.
- Implementation owner: Phase 6 / EVID-03
- Verified: 2026-07-29

### 18. Should the remaining E109 and E111 conditions get explain pages?

- Question: Should `E109` and `E111` get dedicated `docs/explain/` pages and
  lookup coverage?
- Why it matters: E109 is a user-visible channel overlay failure and E111 is a
  composition-body validation failure. E110 now has a dedicated extraction
  page, and the former channel meanings split to E116-E118 with their own
  pages; these two older conditions remain without lookup coverage.
- Files/modules involved:
  `crates/clinker-channel/src/overlay.rs`,
  `docs/user/src/pipelines/channels.md`,
  `docs/user/src/pipelines/variables.md`,
  `crates/clinker-plan/src/plan/explain_provenance.rs`,
  `crates/clinker/src/main.rs`, `docs/explain/`,
  `docs/user/src/ops/explain.md`.
- Suggested way to resolve it: Decide whether these conditions warrant public
  long-form pages, then add the pages and lookup tests or document why they are
  intentionally registry-only.
- Priority: Medium

### 19. What charset and non-UTF-8 support is actually promised by format docs?

- Question: Should only X12 document ISO-8859-1 behavior, while HL7/SWIFT/other
  formats remain UTF-8 only, or is broader charset support planned?
- Why it matters: Encoding support is user-visible and format-specific. Docs
  should not imply non-UTF-8 support where readers reject it.
- Files/modules involved: `docs/user/src/formats/x12.md`,
  `docs/user/src/formats/hl7.md`, `docs/user/src/formats/swift.md`,
  `crates/clinker-format/AGENTS.md`,
  `crates/clinker-format/src/x12/`,
  `crates/clinker-format/src/hl7/tokenizer.rs`,
  `crates/clinker-format/src/swift/`.
- Suggested way to resolve it: Audit format readers and docs by format. Add
  acceptance/rejection tests for non-UTF-8 cases and update docs to match.
- Priority: Medium
- Status: Resolved
- Decision: D-49
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` locks the per-format charset matrix. CSV supports UTF-8/true Latin-1; native JSON/XML use strict UTF-8. Fixed-width validates selected physical cells as UTF-8 without decoding ignored gaps/tails, and SWIFT validates blocks strictly while preserving continuation bytes and discarding failed initialization state. Format, runtime and compiled-CLI tests cover these paths. EDIFACT, X12 and HL7 integration and the complete matrix remain partial. See the [fixed-width](../user/src/formats/fixed-width.md#strict-selected-cell-input) and [SWIFT](../user/src/formats/swift.md#malformed-message-handling) contracts.
- Implementation owner: AUTH-06
- Verified: 2026-09-18

### Why can the fused Merge telemetry inventory miss its closing span?

- Filed: 2026-12-21.
- Status: Open.
- Evidence: `operator_telemetry_inventory` intermittently observed zero
  closed spans for `Merge (interleaved)` after successful execution. Across
  two builds (workspace and package), the single test passed 40 of 40
  isolated runs. Running the five tests together reproduced the failure in
  7 of 40 runs. The fixture contains two sources, one Merge and one sink.
- Hypothesis: Telemetry admission can drop a signal when the arena lock is
  busy. The failed assertion alone cannot identify the cause.
- Files/modules involved: `crates/clinker-exec/tests/operator_telemetry_inventory.rs`
  and `crates/clinker-exec/src/telemetry.rs`.
- Suggested way to resolve it: Collect admission outcomes and drop counters
  alongside the failed span assertion. Distinguish a missing emission from
  delivery loss before changing the test or the runtime.
- Implementation owner: Executor telemetry maintainers.

## Low Priority

### 22. What is the intended expansion of "CXL"?

- Question: Should docs expand the acronym "CXL", or should they define it
  only by behavior as Clinker's expression language?
- Why it matters: AI docs can safely describe CXL behavior, but inventing an
  acronym expansion would create false terminology.
- Files/modules involved: `docs/ai/70_GLOSSARY.md`,
  `docs/user/src/getting-started/concepts.md`,
  `docs/engine/src/cxl-internals.md`, `crates/cxl/Cargo.toml`,
  `crates/cxl/src/lib.rs`.
- Suggested way to resolve it: Ask maintainers for the canonical expansion. If
  none exists, add a note that CXL is a name, not an expanded acronym.
- Priority: Low
- Status: Resolved
- Decision: D-50
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` establishes Clinker Expression Language and per-record ETL framing; `docs/ai/70_GLOSSARY.md` applies the canonical expansion.
- Implementation owner: Phase 1 / CONT-08
- Verified: 2026-07-29

### 24. Are weakly used declared dependencies intentional compatibility hooks or cleanup debt?

- Question: Should declared dependencies with weak current source use, such as
  `miette` in `clinker-core-types` / `cxl-cli` and some `clinker-schema`
  manifest entries, be kept intentionally?
- Why it matters: Agents may remove dependencies as cleanup or cite them as
  important architecture without understanding whether they are reserved for
  compatibility, diagnostics, or stale.
- Files/modules involved: `crates/clinker-core-types/AGENTS.md`,
  `crates/cxl-cli/AGENTS.md`, `crates/clinker-schema/AGENTS.md`,
  `crates/clinker-core-types/Cargo.toml`, `crates/cxl-cli/Cargo.toml`,
  `crates/clinker-schema/Cargo.toml`.
- Suggested way to resolve it: Run a source-use audit, ask maintainers for
  intent, and either remove unused dependencies or document why they are kept.
- Priority: Low
- Status: Resolved
- Decision: D-23
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` requires source-unused declarations to be removed after a complete source/feature/API audit; current declarations are visible in the named crate manifests.
- Implementation owner: CONT-05
- Verified: 2026-07-29

### 25. Is `tokio` reserved dependency surface or stale workspace debt?

- Question: Why does the workspace include `tokio` when AI docs say current
  core execution and REST transport are synchronous and source search found no
  async runtime use?
- Why it matters: Future agents might treat `tokio` as permission to add async
  execution or connectors, which would be an architectural change.
- Files/modules involved: `docs/ai/10_ARCHITECTURE.md`,
  `docs/ai/30_DESIGN_RULES.md`, `docs/ai/60_PERFORMANCE_NOTES.md`,
  `Cargo.toml`, `crates/clinker-exec/AGENTS.md`,
  `crates/clinker-net/AGENTS.md`.
- Suggested way to resolve it: Ask maintainers whether `tokio` is reserved,
  stale, or for external tooling. Document the answer near dependency rules and
  async-runtime guidance.
- Priority: Low
- Status: Resolved
- Decision: D-23
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` classifies unused workspace Tokio as removable source-unused debt; `Cargo.toml` records the current declaration while production source remains synchronous.
- Implementation owner: CONT-05
- Verified: 2026-07-29

### 26. Which weakly inferred AI common-pattern notes should become project rules?

- Question: Should notes such as "DAG dispatcher, not ECS" and project-wide
  `SchemaBuilder` preference be promoted from observed patterns to reviewed
  design rules?
- Why it matters: These rules are useful but partly wording- and convention-
  based. Agents should know whether they are enforceable review criteria or
  local heuristics.
- Files/modules involved: `docs/ai/40_COMMON_PATTERNS.md`,
  `docs/ai/30_DESIGN_RULES.md`,
  `crates/clinker-record/src/schema.rs`,
  `crates/clinker-plan/src/plan/execution/mod.rs`,
  `crates/clinker-exec/src/executor/dispatch/`.
- Suggested way to resolve it: Maintainers should review the human-review notes
  in `40_COMMON_PATTERNS.md` and either move approved items into
  `30_DESIGN_RULES.md` or label them explicitly as local patterns.
- Priority: Low
- Status: Resolved
- Decision: D-51
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` defines the promotion rule; `docs/ai/30_DESIGN_RULES.md` and `docs/ai/40_COMMON_PATTERNS.md` now separate reviewed invariants from observed, preferred, and local patterns.
- Implementation owner: Phase 1 / CONT-08
- Verified: 2026-07-29

### 27. Should docs-only AI changes have a renderer or link-check gate beyond `git diff --check`?

- Question: Is `git diff --check` sufficient for AI docs, or should docs-only
  changes also run mdBook builds, Markdown rendering checks, or link checks?
- Why it matters: AI docs are not currently an mdBook, but large tables and
  links can still break readability. Future agents need a consistent smallest
  relevant gate.
- Files/modules involved: `docs/ai/50_TESTING_AND_COMMANDS.md`, `AGENTS.md`,
  `docs/ai/*.md`.
- Suggested way to resolve it: Decide the docs-only validation policy for
  `docs/ai`. Update `50_TESTING_AND_COMMANDS.md` and root `AGENTS.md` if a
  renderer or link checker becomes required.
- Priority: Low
- Status: Resolved
- Decision: D-52
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` selects the pinned offline documentation check plus scoped whitespace validation; `scripts/check-ai-docs.sh` implements the repository-owned gate.
- Implementation owner: Phase 1 / CONT-08
- Verified: 2026-07-29

### 29. Should `ProvenanceDb` be keyed by `PlanNodeId` despite its name-addressed query contract?

- Question: After the `PlanNodeId` identity rip, `CompileArtifacts.provenance`
  (`ProvenanceDb`) is the one per-node compile facility still keyed by the bare
  `(node_name, param_name)`. A top-level node and a composition-body node that
  share a name and both carry provenance-tracked config params collide in the
  flat map. It was left name-keyed because its query surface is user-facing.
- Why it matters: `explain --provenance` resolves a dotted `node_name.param_name`
  path, and `ProvenanceDb`'s public API (`get`, `params_for_node`,
  `node_names`) is name-addressed by contract — so re-keying the internal store
  to `PlanNodeId` would require a `PlanNodeId → name` reverse map at every query
  site and changes the externally-observable lookup model. The residual
  collision is narrow (same name across scopes, both with tracked params) but
  real.
- Files/modules involved:
  `crates/clinker-plan/src/plan/explain_provenance.rs` (`ProvenanceDb`),
  `crates/clinker-plan/src/plan/bind_schema/` (`bind_composition` provenance
  population), the `explain --provenance` CLI path.
- Suggested way to resolve it: Decide whether cross-scope node-name reuse is
  supported for provenance-tracked compositions. If so, key the internal store
  by `PlanNodeId` and resolve the user-facing dotted path to an id at query
  time (preserving the external contract); add a nested-composition regression
  test. If not, add a bind-time diagnostic rejecting the same-name collision, or
  document that provenance is attributed by scoped path.
- Priority: Low
- Filed: 2026-06-24 (residual of resolved question 28).
- Status: Resolved
- Decision: D-53
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` selects `PlanNodeId`-keyed provenance with canonical escaped addresses and ambiguity errors; `crates/clinker-plan/src/plan/explain_provenance.rs` shows the current name-keyed query contract.
- Implementation owner: Phase 2 / CORR-04
- Verified: 2026-07-29

### 30. Analytic windows inside a nested composition body are never resolved

- Question: `resolve_composition_body_windows`
  (`crates/clinker-plan/src/plan/execution/composition.rs`) resolves each
  composition call site only against the TOP-LEVEL DAG's `id_to_index` bridge.
  A composition node whose call site lives inside an enclosing body (a
  composition-of-composition) has no entry in the top-level bridge, so its
  `composition_idx` stays `None` and the inner body's analytic-window
  `IndexSpec`s are never built/backfilled. Should body-window resolution walk
  nested scopes?
- Why it matters: A window builtin over a nested composition body sees an
  unpopulated `window_index` and silently emits `Null`/incorrect window results
  at runtime instead of a diagnostic. This is a pre-existing limitation — the
  prior name-map scheme had the same top-level-only reach — surfaced (but not
  changed) by the move to the `PlanNodeId -> NodeIndex` bridge.
- Files/modules involved:
  `crates/clinker-plan/src/plan/execution/composition.rs`
  (`resolve_composition_body_windows`),
  `crates/clinker-plan/src/plan/composition_body.rs`
  (`body_indices_to_build`).
- Suggested way to resolve it: Decide whether analytic windows are supported in
  nested composition bodies. If so, resolve each body's call site against the
  enclosing scope's bridge (recurse through `composition_bodies`), not only the
  top-level DAG; add a nested-composition window regression test. If not, emit a
  bind-time diagnostic rejecting `analytic_window:` in a body reachable only
  through a nested composition.
- Priority: Low
- Filed: 2026-06-24.
- Documentation status: The window-function guide now warns authors not to use
  analytic windows inside nested composition calls until this question is
  resolved.
- Status: Resolved
- Decision: D-54
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` requires scope-local windows at every otherwise valid nesting depth; `crates/clinker-plan/src/plan/execution/composition.rs` contains the current top-level-only resolution path.
- Implementation owner: Phase 2 / CORR-03
- Verified: 2026-07-29

### 31. Authoring-time `numeric -> int|float` inference (`clinker guess`)

(The schema-resolver unification and the authoring-time inference flow have
landed. Runtime admission still rejects unresolved `numeric` with E158.)

- Resolution: `clinker guess` supplies bounded preview, exhaustive check, and
  guarded write modes. It can resolve numeric placeholders and review repeated
  source fields. Runtime execution requires concrete schema types.
- Why it matters: Authoring inference does not introduce runtime type guessing.
  See [the user contract](../user/src/ops/validation.md#guessing-numeric-types-and-repeated-source-fields)
  for budgets, evidence requirements, and publication safeguards.
- Files/modules involved: `crates/clinker-plan/src/schema/mod.rs`,
  `crates/cxl/src/typecheck/types.rs`, `crates/clinker/src/main.rs`,
  `docs/user/src/nodes/source.md`.
- Priority: Medium
- Filed: 2026-07-02; narrowed to the `clinker guess` follow-on 2026-07-24.
- Status: Resolved
- Decision: D-55
- Evidence: `crates/clinker/src/guess.rs` implements the flow;
  `crates/clinker/src/main.rs` exposes the command; runtime schema admission
  remains in `crates/clinker-plan/src/schema/mod.rs`.
- Implementation owner: AUTH-03
- Verified: 2026-09-18 against `3b343a4e`.

### 32. Should reserved composition call-site `outputs:` and `alias:` be removed or implemented?

- Resolution: Ordinary composition call-site `outputs:` and `alias:` are
  rejected at their authored locations with E377 and cannot enter
  `PipelineNode::Composition`. `_compose.outputs` remains the port contract,
  downstream consumers use `node.port`, the composition node `name` supplies
  its namespace, and overlay `add.alias` remains valid only in that distinct
  operation.
- Why it matters: The strict surface no longer accepts either successful
  no-op, and future changes must not revive a second spelling for ports or
  composition names.
- Files/modules involved:
  `crates/clinker-plan/src/config/pipeline_node.rs`,
  `crates/clinker-plan/src/plan/bind_schema/` (`compute_output_rows`),
  `docs/user/src/pipelines/compositions.md`.
- Resolution evidence: `crates/clinker-plan/tests/runtime_resources.rs` covers
  top-level and nested negatives plus accepted `_compose.outputs`;
  `crates/clinker-core-types/tests/registry_no_orphan_codes.rs` and
  `crates/clinker/tests/diagnostics_cli.rs` pin the sole active E377 descriptor,
  detail page, and list/code discovery. The existing overlay add test preserves
  `add.alias`.
- Priority: Medium
- Filed: 2026-07-26. Resolved by rejection on 2026-08-16.
- Status: Resolved
- Decision: D-16
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` records D-16 as implemented; `crates/clinker-plan/src/config/pipeline_node.rs` retains only rejection-only deserialization fields and no plan representation.
- Implementation owner: AUTH-01
- Verified: 2026-08-16

### 33. Should parsed `PipelineMeta` specification stubs remain accepted YAML?

- Question: `date_locale`, `log_rules`, and `include_provenance` are declared as
  specification stubs on `PipelineMeta`, and source-wide use is limited to
  parsing/holding those values. Should Clinker reject them until implemented,
  remove them, or define and wire their runtime behavior?
- Why it matters: Pipeline metadata is a strict public authoring surface.
  Accepting a setting that does nothing can produce a successful run whose
  formatting, logging, or provenance behavior differs from the author's
  expectation.
- Files/modules involved: `crates/clinker-plan/src/config/pipeline/`,
  `docs/user/src/pipelines/structure.md`, planner and executor consumers chosen
  by the eventual behavior.
- Suggested way to resolve it: Choose reject, remove, or implement for each
  field. If a field remains reserved, emit an explicit validation diagnostic
  instead of silently accepting it; if implemented, add behavior tests and
  user documentation in the same change.
- Priority: Medium
- Filed: 2026-07-26. The user guide currently warns that `date_locale` and
  `include_provenance` have no runtime effect; `log_rules` remains undocumented.
- Status: Resolved
- Decision: D-24
- Evidence: `docs/ai/15_PRODUCTION_CONTRACTS.md` requires rejection until each field has end-to-end behavior; `crates/clinker-plan/src/config/pipeline/` contains the current accepted specification stubs.
- Implementation owner: Phase 2 / CORR-05
- Verified: 2026-07-29

### 32. Output permissions are secure but not configurable for shared drop zones

- Question: Unix output files are created with owner-only mode `0600`. Should
  Clinker expose a validated output-permission policy for destinations whose
  intended consumer is a different service account or group?
- Why it matters: `0600` is a safe default and prevents accidental disclosure,
  but it requires an external ACL/ownership policy for common ETL drop-zone
  workflows. Silently honoring process umask would make the effective access
  harder to review and would weaken the current default.
- Files/modules involved:
  `crates/clinker-exec/src/output/containment.rs`, output configuration in
  `clinker-plan`, and `docs/user/src/nodes/sink.md`.
- Suggested way to resolve it: Research group-owned drop-zone practices on
  Unix, NFS, and SMB; decide whether the surface should be an explicit mode,
  an ACL-oriented policy, or remain external. Preserve `0600` as the default
  and reject unsafe or unsupported values rather than inheriting ambient umask.
- Priority: Medium
- Filed: 2026-08-02.

### 33. Corporate TLS roots are not configurable for REST sources

- Question: Should REST sources trust the platform certificate store, accept an
  explicit CA bundle path, or support both for TLS-inspecting corporate
  proxies?
- Why it matters: Proxy routing already follows the standard proxy environment,
  but the current `ureq` Rustls feature uses bundled public Web PKI roots. A
  private corporate CA installed on the host is therefore not enough to make an
  intercepted vendor connection trusted.
- Files/modules involved: root `Cargo.toml`, `crates/clinker-net/src/rest.rs`,
  and `docs/user/src/formats/source-network.md`.
- Suggested way to resolve it: Compare Rustls platform verification with an
  explicit PEM bundle surface across Linux, macOS, and Windows; threat-model CA
  path substitution and diagnostics; obtain dependency approval before adding
  a verifier or certificate-loading crate. Never add an insecure skip-verify
  option.
- Priority: High
- Filed: 2026-08-02.

## Runtime findings from documentation verification

### 63. Mismatched Sink names can fail writing or publish empty files

- Filed: 2026-09-18.
- Status: Open; reproduced against `3b343a4e`.
- Priority: High.
- Evidence: With Sink node `report` and `config.name: salary_report`, the
  first-pipeline recipe plans successfully but fails an ordinary run with
  `compiled writer mode Streaming reached the RecordsOnly byte-emission path`.
  Routing and aggregation recipes with mismatched names instead exit zero and
  publish empty files. Aligning each `config.name` with its node `name` restores
  the expected output. Documentation examples now use matching names.
- Files/modules involved: `crates/clinker-exec/src/executor/sink_dispatch.rs`,
  `crates/clinker-plan/src/config/pipeline_node.rs`,
  `docs/user/src/nodes/sink.md`.
- Suggested way to resolve it: Establish one canonical Sink identity or reject
  inconsistent names during planning. Cover both explicit writer-boundary
  failure and empty-file publication in execution tests.
- Implementation owner: Planner and executor maintainers.

## Dead-letter output findings

### 64. The relaxed-correlation retraction loop's dead-letter event list is uncharged

- Filed: 2026-09-24.
- Status: Open.
- Priority: Medium.
- Evidence: With a relaxed correlation-key Aggregate, the commit pass re-runs
  the deferred region until it converges. Each iteration collects a
  `Vec<DlqEvent>` (one 16-byte `SourceRowId` per dead letter that iteration
  pushed, plus every source row the post-dispatch detect saw) and folds it
  into the retract scope, whose trigger set grows with the failures of the
  whole commit pass. Neither is registered with the memory arbitrator. The
  per-call capture that feeds the list (`DlqWalkState::arm_capture` /
  `take_capture`) holds only one dispatch call's ids and is empty between
  calls, so the dead-letter writer adds nothing here; the growth is retraction
  operator state, outside the dead-letter subset of MEM-01.
- Files/modules involved: `crates/clinker-exec/src/executor/commit/mod.rs`
  (the convergence loop and `DlqEvent`),
  `crates/clinker-exec/src/executor/commit/dispatch.rs`,
  `crates/clinker-exec/src/executor/commit/detect.rs`
  (`expand_with_dlq_events`).
- Suggested way to resolve it: Decide whether the retract scope is charged as
  operator state under the run's memory budget, like the correlation buffer,
  or bounded by the relaxed-CK group limits; then add a residency test that
  sweeps the commit-pass failure fraction.
- Implementation owner: Executor maintainers.

### 65. A per-document Aggregate finalize failure is dead-lettered or fatal depending on the arm

- Filed: 2026-09-24.
- Status: Open; needs a maintainer decision.
- Priority: Medium.
- Evidence: Under `strategy: continue`, an Aggregate whose accumulator fails
  at finalize (for example a `sum` that overflows) while flushing a document's
  group behaves differently by execution arm. The materialized arm routes the
  failure to the DLQ as `aggregate_finalize` (`route_document_flush_result`);
  the streaming-ingest arm propagates it as a hard error and the run fails.
  The doc comment on `finalize_bucket` in
  `crates/clinker-exec/src/executor/aggregate_dispatch.rs` records the split
  as intentional, because the ingest thread holds no executor context and
  cannot reach the DLQ. Which arm runs is a planner choice the author does not
  make, so one pipeline can dead-letter the row on one input and fail on
  another.
- Files/modules involved:
  `crates/clinker-exec/src/executor/aggregate_dispatch.rs`
  (`finalize_bucket`, `flush_closing_document`, `drain_remaining`).
- Suggested way to resolve it: Once side threads write dead letters through
  their own part files, the streaming arm can reach the DLQ; decide whether it
  then dead-letters the row like the materialized arm, and pin both arms with
  one test.
- Implementation owner: Executor maintainers.

### 66. Combine join kernels hold output-row failures until the join returns

- Filed: 2026-09-24.
- Status: Open.
- Priority: High.
- Evidence: The grace-hash, IEJoin and sort-merge join kernels collect every
  recoverable output-row failure as a `CombineOutputEvalFailure`, which owns a
  clone of the probe record and of the matched build record, into
  `output_eval_failures`. The dispatcher dead-letters them only after the
  whole kernel returns, including its spilled partitions. The list grows with
  the number of failures, is not charged to the memory arbitrator, and is not
  among the dead-letter holding places the bounded dead-letter work removes
  (the streaming Sink, buffered Sink, Aggregate streaming ingest, Combine
  streaming probe and correlation buffer). A Combine whose body fails on most
  rows therefore still holds a record pair per failure.
- Files/modules involved: `crates/clinker-exec/src/pipeline/combine.rs`
  (`CombineOutputEvalFailure`), `crates/clinker-exec/src/pipeline/iejoin.rs`,
  `crates/clinker-exec/src/pipeline/sort_merge_join.rs`,
  `crates/clinker-exec/src/pipeline/grace_hash/probe.rs`,
  `crates/clinker-exec/src/executor/combine_dispatch.rs`.
- Suggested way to resolve it: Write kernel failures through a dead-letter
  part file as the side threads do, or hand them to the walk in bounded
  batches; add the kernels to the dead-letter-fraction residency sweep.
- Implementation owner: Executor maintainers.

### 67. E315 names two different failures, and E318's registry text states the wrong range

- Filed: 2026-09-24.
- Status: Open.
- Priority: Low.
- Evidence: The diagnostic registry in
  `crates/clinker-core-types/src/diagnostic.rs` defines E315 as the
  pipeline-wide DLQ rate breach, and `PipelineError::DlqRateExceeded` renders
  it so. The planner also emits E315 at compile time when Merge inputs
  disagree on the `$widened` sidecar policy
  (`crates/clinker-plan/src/plan/bind_schema/`), and
  `docs/user/src/formats/auto-widen.md` documents that meaning. Separately,
  the registry describes E318 as "`max_rate` out of `[0.0, 1.0]`", while
  `validate_dlq_per_source` accepts only `(0.0, 1.0]` and rejects `0.0`.
- Files/modules involved: `crates/clinker-core-types/src/diagnostic.rs`,
  `crates/clinker-plan/src/plan/bind_schema/`,
  `docs/user/src/formats/auto-widen.md`.
- Suggested way to resolve it: Give the Merge policy disagreement its own
  code (a user-visible diagnostic change), and correct E318's registry text to
  `(0.0, 1.0]`.
- Implementation owner: Planner maintainers.

### 68. A relaxed Aggregate keeps a condemned group's clean rows that a Sink on the same input dead-letters

- Filed: 2026-10-04.
- Status: Decided 2026-10-05, not yet implemented. One verdict, one survivor
  set: when a group is condemned, every relaxed Aggregate and window drops all
  of its rows, matching the Sink. Tracked in
  [#1390](https://github.com/rustpunk/clinker/issues/1390); the related sibling-Aggregate retraction is
  [#1391](https://github.com/rustpunk/clinker/issues/1391).
- Priority: Medium.
- Evidence: An `orders` Source with `correlation_key: order_id` feeds a
  validating Transform, which feeds both a Sink and an Aggregate with
  `group_by: [dept]`. When one line of order A fails, the Sink's copies of
  A's other lines are dead-lettered as `correlated` at `correlation_commit`,
  but the Aggregate's department totals still include those same lines: the
  retraction path removes only the failing line's contribution. The run's
  two outputs then disagree on whether order A's clean lines were accepted.
  With the Aggregate alone, nothing is inconsistent, because only the
  failing line reaches the DLQ. Reproduced on the main branch at 51935988a
  with an eight-row CSV; the interactive explainer
  `docs/user/src/pipelines/correlation-keys-explainer.html` shows the case.
- Files/modules involved: `crates/clinker-exec/src/executor/commit/detect.rs`
  (`detect_retract_scope` takes the cell's `error_rows` only),
  `crates/clinker-exec/src/executor/commit/recompute_agg.rs`,
  `crates/clinker-exec/src/executor/commit/flush.rs`.
- Suggested way to resolve it: Decide whether a group condemned at commit
  also retracts its clean rows from relaxed Aggregates, so every output
  agrees, or whether keeping them is the intended contract. If keeping them
  is intended, say so in the user guide's Aggregate interaction section;
  otherwise widen the retract scope to the condemned group's rows and add
  a test with a Sink and a relaxed Aggregate on the same input.
- Implementation owner: Executor maintainers.

### 69. Is a `$window.sum` meant to be a whole-partition total or a running total?

- Filed: 2026-10-04.
- Status: Open.
- Priority: Medium.
- Evidence: `PartitionWindowContext` computes `sum`, `avg`, `min`, `max`,
  `count`, `collect`, `distinct`, `first_value`, `last_value`, `first()` and
  `last()` over the record's whole partition, and the predicate folds
  (`any`, `every`, `exists`, `not_exists`) walk every partition record; only
  `cumulative_sum` stops at the current record. The user guide's Window
  Functions page described a fixed `unbounded_preceding..current_row` frame
  and used `$window.sum` and `$window.count()` as a running total and a
  position; it now describes the implemented behaviour. The running-total
  reading survives elsewhere: `examples/pipelines/retract-demo` emits
  `running_total = $window.sum(amount)` and its README calls `sum`, `lag(1)`
  and `first()` "running, prior, and opening totals", and
  `crates/clinker-exec/tests/correlated_window_after_aggregate_retract.rs`
  names a `$window.sum` column `running_total`, though its assertions use
  one-row partitions, where both readings agree. Separately, a record whose
  `group_by` value is null gets no window context at all
  (`executor/transform.rs`, `value_to_group_key` returns `None`), and a
  bare positional call such as `$window.lag(1)` evaluates to null rather
  than failing to compile.
- Files/modules involved: `crates/clinker-exec/src/pipeline/window_context.rs`,
  `crates/clinker-exec/src/executor/transform.rs`,
  `crates/cxl/src/eval/compiled.rs` (`compile_window_call`).
- Suggested way to resolve it: Confirm whole-partition aggregates as the
  contract (then rename the demo and test columns) or decide the frame
  semantics an explicit frame option should provide. Decide what a null
  partition key should yield, and whether a bare positional call should be
  a compile-time error instead of a silent null.
- Implementation owner: CXL and executor maintainers.

## Language surface findings

### 97. How should CXL preserve non-ASCII string literal values?

- Filed: 2026-12-21.
- Status: Open.
- Evidence: `lex_string` in `crates/cxl/src/lexer.rs` appends individual bytes as characters. The compiled literal in `region.pad_left(3, "😀")` contained four characters. Production padding consumes the first character. The debugger refuses non-ASCII padding literals and leaves ordinary execution unchanged.
- Follow-up: Check quoted and escaped UTF-8 strings, span offsets and compatibility for authored expressions before changing the shared lexer.

### 89. CXL cannot name a field whose name is not a plain identifier, so some suggested fixes do not paste

- Filed: 2026-09-29.
- Status: Open; decided, interim landed, full feature not built.
- Decision: D-106 (a backtick-quoted field-name segment, dotted CXL paths
  resolved as column paths, and one shared helper that renders any column name
  as CXL) and D-108 (the interim below until D-106 lands).
- Interim (D-108, landed): `cxl::lexer::is_bare_field_name` decides whether a
  column can be written in CXL as it is, using the lexer's own keyword table
  (`cxl::lexer::KEYWORDS`). When it cannot, the refused-`null_order: drop`
  message prints no CXL and points at the Source schema's `source_name`
  rename; a plain field keeps the paste-able filter. The check is deleted when
  D-106 lands and every suggested fix renders through the shared helper.
- Priority: Medium.
- Evidence: the CXL lexer (`crates/cxl/src/lexer.rs`, `lex_ident`) reads a
  field reference only as `[A-Za-z_][A-Za-z0-9_]*`, and a word in its keyword
  table (`filter`, `in`, `by`, `it`, `now`, `null`, and others) is never a
  field reference. There is no quoted or escaped form: a quoted token is a
  string literal, and `$record.<key>` is declared per-record state, not the
  input row. A source schema may still declare a column such as `order id`:
  a pipeline declaring one compiles, but the row cannot be filtered on that
  field from CXL at all. Before the interim, every refused `null_order: drop`
  (`DropNotAllowed` in `crates/clinker-plan/src/config/sort.rs`) suggested
  `filter not <field>.is_null()` with the field written as-is: for `order id`
  a filter that does not parse, and for a flattened `Address.City` one that
  parses as a path and reads null (dropping every row) or another column's
  value.
- Files/modules involved: `crates/cxl/src/lexer.rs`,
  `crates/cxl/src/parser.rs` (`parse_atom`), the `DropNotAllowed` message in
  `crates/clinker-plan/src/config/sort.rs`, and source schema validation.
- Suggested way to resolve it: build D-106: the quoted field-reference form,
  schema-resolved dotted paths (which also settles #995 and the read side of
  #400), and suggested fixes rendered through the shared helper. Rejecting
  such columns, a generic row accessor and ingest normalization were
  considered and rejected.
- Implementation owner: Phase 4 (authoring surface) or an inserted 04.x
  phase; CXL language maintainers.

### 90. Should a Route reject a `default` that repeats a condition name, or no conditions?

- Filed: 2026-10-04.
- Status: Open.
- Priority: Low.
- Evidence: The user guide's Route page listed four constraints: at least one
  condition, at most 256 branches, unique branch names, and a `default` that
  does not collide with a condition key. The checks exist only in the legacy
  `RouteConfig::validate` (`crates/clinker-plan/src/config/route.rs`), which
  only tests construct. The live node shape `RouteBody`
  (`crates/clinker-plan/src/config/pipeline_node.rs`) and its lowering apply
  none of them, and `PlanNode::output_ports`
  (`crates/clinker-plan/src/plan/execution/mod.rs`) deduplicates a `default`
  that equals a branch name, so its records join that branch's port without
  an error. The Route page now describes this behaviour instead of the
  unenforced rules. Whether a duplicate condition key is rejected depends on
  the YAML parser's duplicate-key handling, which was not verified.
- Files/modules involved: `crates/clinker-plan/src/config/route.rs`,
  `crates/clinker-plan/src/config/pipeline_node.rs` (`RouteBody`),
  `crates/clinker-plan/src/plan/execution/mod.rs` (`output_ports`).
- Suggested way to resolve it: Decide whether `RouteBody` lowering should
  reject an empty `conditions:` map and a `default` equal to a condition key,
  with an author-facing diagnostic, and whether a branch cap is still wanted;
  then delete or wire the legacy `RouteConfig` validation so one rule set
  exists, and update the Route page's Constraints section.
- Implementation owner: Planner maintainers.

### Should an empty inner expansion materialize new output fields?

- Filed: 2026-12-21.
- Status: Open.
- Priority: Medium.
- Evidence: With a CSV source containing one string field `label` and one
  row, a Transform using `emit each it in [] { emit item = it }` followed
  by a CSV sink fails with E314. The sink expects six columns including
  `item` and receives five. Replacing `item` with `label` gives one
  written row and zero filtered rows. The compiled evaluator returns an
  ordinary emission when there are no leaf emissions.
- Files/modules involved: `crates/cxl/src/eval/compiled.rs`,
  `crates/clinker-exec/src/executor/transform.rs` and
  `crates/clinker-exec/tests/debugger_outcomes.rs`.
- Suggested way to resolve it: Decide the empty expansion contract and
  align compiled schema and runtime materialization for new fields. Keep
  incomplete records out of debugger evidence.
- Implementation owner: CXL and executor maintainers.

## Memory attribution findings

### 92. Text a Source admitted stays charged after the Source finishes, but no node is named for it

- Filed: 2026-10-05.
- Status: Open. The cannot-spill count is resolved: an E310 no longer counts
  a finished Source's surviving rows as state that cannot spill, and the
  ranking figure of every holder that keeps such rows is decided (below).
  Naming the step that keeps them alive stays open.
- Priority: Medium.
- Evidence: Long text a Source reads is admitted once, in the Source's name,
  and the admission travels with the allocation to every copy of the row
  until the last copy drops (`FieldStr::try_new`). A parked cross-region edge
  therefore does not charge that text again: its charge covers only what its
  copy allocates itself (`Record::clone_allocation_bytes`). When the Source
  finishes, its memory consumer is unregistered and its name leaves the
  ledger; the plain Source arm unregisters before it hands its rows to the
  slot downstream (`dispatch_source`), so this is the common case, not a
  residue. Bytes still granted in the Source's name stay charged, and the
  ledger now keeps them identifiable as a finished Source's inside the
  unattributed remainder until the last of them drops
  (`LedgerState::remove_consumer`; the snapshot's `retired_source`; the
  ledger test
  `a_finished_sources_rows_stay_identifiable_until_their_last_byte_drops`).
  An E310 never counts them as state that cannot spill, the same rule as for
  a Source still listed (`build_report`; the test
  `rows_a_finished_source_read_never_count_as_state_that_cannot_spill`). The
  run's total stays exact, so no limit is exceeded unnoticed. Two figures
  are still weaker than they could be: an E310 can only report those bytes
  as memory not held by any one node, so it cannot name the step (a parked
  edge, a buffered slot) that keeps them alive; and every holder that keeps
  such rows leaves them out of its ranking figure (below).
- Ranking figure (decided 2026-10-06, delivered with #1394): every row
  holder on the walk ranks as a reclaim victim by its rows' own charge,
  which leaves out text a Source read and is charged for, even when the
  holder keeps the last copy of that text alive and a spill would free it.
  That covers a node-buffer slot, Output's per-document bucket and the Cull
  and Reshape group buffers (`resident_record_reclaimable_bytes`) and a
  parked edge (its resident segments' charge). A node-buffer slot often
  holds the only copy, since rows move rather than copy, so it is the
  common case, not the parked edge.
  The effect is victim order only: a pass can spill a holder whose figure is
  larger, find its target not yet met, and spill the next, which costs extra
  spill I/O. It never causes a refusal: a pass keeps electing until what it
  measured covers its target, and a resident row always has a figure above
  0. Grace partitions and a hash Aggregate count the text in full, the
  opposite error, which the #1394 rule removes; under `memory.backpressure:
  both` their figures outrank row holders across priority tiers. Decided: a
  holder ranks by its charge, derived from the same per-row charge function
  so its ranking figure and its charge cannot disagree. The figure is the
  charged bytes a spill releases; a spill can free more, which the pass
  measures. It stays a lower bound, so a figure of 0 still means there is
  nothing to spill. The #1394 rule delivers it for every holder at once.
  Counting the text a holder alone keeps alive returns as its own change
  only if a benchmark shows spills chosen in the wrong order. The code
  comments and the engine page state the figure as it is.
- Charges made in a finished Source's name (resolved): on the walk,
  governed allocations are charged to the dispatching node's first
  registered consumer (`dispatch_plan_node`), and the plain Source arm
  unregisters its consumer before it builds node-rooted windows, parks
  cross-region copies and admits its slot. `unregister_consumer` clears the
  walk requester when it names the departing consumer, so anything those
  steps allocate through the walk's governed view is charged to no consumer
  and counts as state that cannot spill; it never joins the finished
  Source's figure. None of them allocates through that view today: window
  building, parking and slot admission charge their own labelled handles.
- Unconfirmed general case: a consumer that is not a Source and unregisters
  while rows granted in its name on the walk stay resident downstream leaves
  those rows as memory not held by any one node, still counted as state that
  cannot spill. Walk allocations are attributed to the dispatching node's
  first consumer (`dispatch_plan_node`), so any node whose first consumer
  unregisters before its output drops would show this; no production
  consumer was confirmed to do so.
- Files/modules involved:
  `crates/clinker-exec/src/executor/parked_generations.rs` (`park`, the
  edge's reclaimable figure), `crates/clinker-exec/src/executor/node_buffer.rs`
  (`resident_record_reclaimable_bytes`), `crates/clinker-exec/src/executor/source_dispatch.rs`
  (`dispatch_source`), `crates/clinker-exec/src/executor/dispatch/`
  (`dispatch_plan_node`, `release_source_consumer`),
  `crates/clinker-exec/src/pipeline/memory.rs` (`unregister_consumer`),
  `crates/clinker-exec/src/pipeline/memory/protocol.rs` (the finished
  Source's entry), `crates/clinker-exec/src/pipeline/memory/ledger.rs` (the
  unattributed remainder, `retired_source` and the E310 holder list),
  `crates/clinker-record/src/field_str.rs` (`try_new`).
- Suggested way to resolve it: Decide, with the reclaim victim order and the
  E310 holder report, how an E310 names the step that keeps a finished
  Source's rows alive (by what that step alone keeps alive, or by handing
  the charge over to it). The ranking figure is decided (above).
- Related finding (spill read-back): rows read back from a spill file come
  back with text the run never admitted (`Value`'s deserializer builds it
  with `FieldStr::from`, `crates/clinker-record/src/value.rs`), so no
  admission travels with it and it is under-charged until a consumer charges
  it itself. This is not a regression, and the charge rule decided in
  #1394 (question 93) covers it: a consumer that keeps such rows charges
  what it alone keeps alive.
- Implementation owner: Executor maintainers, with the input-cursor work that
  hands rows over to the step that keeps them.

### 93. A Combine's build table charges text its Source already holds charged

- Filed: 2026-10-05.
- Status: Decided in
  [#1394](https://github.com/rustpunk/clinker/issues/1394), not yet
  implemented: until that change lands, the text double below is still
  charged.
- Priority: Medium.
- Evidence: A Combine's hash table sizes its build rows with
  `Record::estimated_heap_size` (`CombineHashTable::memory_bytes`), which
  counts long shared text at its full size even when the Source that read it
  already carries its charge. In the cross-region test whose composition
  body joins a Source's rows (`composition_body_crossing_parks_under_its_body_key`),
  the build rows' notes are therefore charged twice over the run: once under
  the Source `dept_lookup` and once under the Combine `enriched`, whose
  charge rises by exactly the notes' growth when the notes grow. The run's
  total overstates what is resident, so a limit can be reached, and spilling
  or refusal begin, earlier than the memory actually held requires. A cross-
  region park, by contrast, charges only what its copy alone keeps alive
  (`Record::clone_allocation_bytes`).
- Evidence (the inline hash join's build rows): the inline join's build
  input's reservation charges each build row's slot, and the finished table
  charges the same rows again in its own figure. Once the table is built the
  reservation's charge is handed to the table's handle in one ledger step,
  and the table's finished-build checks count the table less that charge,
  so the slots are charged once and the check agrees with the ledger after
  the hand-over. The table's figure still counts each row's text at full
  size while the Source that read it charges it too, so near the limit an
  inline join can still be refused for text that is resident once.
- Files/modules involved:
  `crates/clinker-exec/src/pipeline/combine.rs` (`memory_bytes` and the
  other build-side sizing), `crates/clinker-exec/src/executor/combine_dispatch.rs`
  (the inline build's check and its handle charge),
  `crates/clinker-record/src/field_str.rs`
  (`heap_size` against the run-aware `unaccounted_heap_size`),
  `crates/clinker-record/src/record/mod.rs` (`clone_allocation_bytes`).
- Decision (#1394): every consumer that keeps rows charges exactly what it
  alone keeps alive, through one function each: held rows by their run-aware
  heap size (`unaccounted_heap_size`), copies about to be made by what the
  copy allocates (`clone_allocation_bytes`). Text the run admitted is
  charged once, by the Source that read it, until its last copy drops, and
  the record-level estimate (`Record::estimated_heap_size`) leaves every
  charge, ranking figure and private spill trigger. The change lands in a
  pull request of its own after the strict-memory-limits change: it audits
  each consumer that keeps rows against the rule and adds a run-wide check
  that every byte is charged once.
- Implementation owner: Executor maintainers.

### 95. A grace-hash join's output order depends on which partitions spilled

- Filed: 2026-10-06.
- Status: Decided 2026-09-29, not yet implemented
  ([#1228](https://github.com/rustpunk/clinker/issues/1228)): the grace join
  emits in driver order at every memory limit. Until that change lands the
  order depends on which partitions spilled, as it always has.
- Priority: Medium.
- Evidence: A grace-hash join emits the matches of its in-memory partitions
  in driver order during the probe, then each spilled partition's matches as
  that partition is read back, and the dispatcher admits those rows as they
  come. Which partitions spill depends on the memory limit, so the same input
  joined under two limits produces the same rows in different orders, and the
  dead letters of its output step follow the same order. The sort-merge and
  range joins sort their own output (by the driver row's identity), so they
  realise one order whatever the limit; the inline hash join emits in driver
  arrival order. The grace
  join tests that run under several limits compare sorted rows for this
  reason (`grace_reload_run` in
  `crates/clinker-exec/src/executor/tests/combine_consumer_lifecycle.rs`,
  and `crates/clinker-exec/tests/combine_match_first_body_skip.rs`).
- Files/modules involved:
  `crates/clinker-exec/src/pipeline/grace_hash/mod.rs` (the probe and reload
  phases), `crates/clinker-exec/src/executor/combine_dispatch.rs` (the grace
  arm's output admission).
- Decision: the grace join's output goes through an ordered, spillable
  buffer keyed on each driver row's arrival, so its order is the inline hash
  join's at every limit. The buffer is charged and replaces the uncharged
  output vector #1228 reports. Recording the order as unspecified was
  rejected: the Combine page promises one order for every strategy and
  offers no ordering option of its own. Byte-identical output across memory
  limits is asserted under
  [#1250](https://github.com/rustpunk/clinker/issues/1250).
- Implementation owner: Executor maintainers.

## Resolved Archive

### 61. Decoded allocation ownership

Resolved by maintainer approval on 2026-09-15; [the production-contract register](15_PRODUCTION_CONTRACTS.md#decoded-allocation-ownership) records both the decision and current implementation. Core storage and CSV decoding now retain reservations through final backing destruction, preserve release state for escaped values, and use shared schema/document carriers with matching legacy accounting. CSV writer, factory and stage owners have actual-deallocation tests. Local qualification establishes this subset; it does not establish all-format admission, release qualification or whole-engine memory bounds. The approved parser/copy allowances remain explicit, and [variable-payload residency #1183](https://github.com/rustpunk/clinker/issues/1183) and [bounded fan-in #1044](https://github.com/rustpunk/clinker/issues/1044) remain separate work. See [memory ownership](../engine/src/memory-arbitration.md#csv-decoding-and-document-ownership) and [writer/storage extension contracts](../engine/src/extension-seams.md#allocation-aware-csv-construction).

Native JSON/XML and physical fixed-width/SWIFT output also use finite admitted
configuration, factories and sealed operation storage. Fixed-width
truncation tallies are sized by the layout when the encoder is built, and
SWIFT retained trailers carry leases through actual backing destruction. Existing fixed-width/SWIFT reader materialization and parser
allocations remain outside that writer guarantee, and EDIFACT, X12 and HL7
writer migration remains outstanding. AUTH-06 is still partial. See
[physical-text ownership](../engine/src/memory-arbitration.md#physical-text-configuration-truncation-tallies-and-trailers).

### 62. Bounded preview can fail node-buffer cleanup

Resolved 2026-10-07 by maintainer decision (an unfused Transform honours its
Sink's compiled streaming writer). A bounded preview runs every Transform
unfused so its Sources drain in a fixed order, while a Sink fed by a
Transform the plan fuses with its Source keeps the streaming writer the
compiled plan gave it. The unfused Transform never took that writer's
sender: it parked its rows in a node buffer nobody read, the Sink wrote
nothing, and the completed walk failed the run on the leaked slot. Now the
unfused Transform sends its rows through the Sink's streaming writer, as
the unfused Route and Merge do, and delivers the rows it produced before a
failure ahead of its error; the cleanup invariant is unchanged and still
checked. Full runs are unchanged, because outside a preview such a
Transform always runs fused (`crates/clinker-exec/src/executor/transform_dispatch.rs`;
the tests `a_preview_of_a_fusable_transform_chain_writes_its_rows` and
`a_preview_transform_delivers_its_rows_before_its_failure_and_reports_the_same_error`
in `crates/clinker-exec/src/executor/tests/stream_hop_end.rs`,
`a_preview_of_a_source_transform_sink_pipeline_prints_its_first_rows` and
`a_transform_chain_preview_writes_the_same_bytes_every_run` in
`crates/clinker/tests/run_flag_contract.rs`, and
`a_transform_preview_that_dead_letters_exits_2_and_writes_no_dead_letter_file`
in `crates/clinker/tests/dlq_streaming.rs`).

### 91. A group that mixes decimals and floats

Resolved 2026-09-29 by maintainer decision (one numeric rule for the
aggregates). `sum` used to return the decimal total without the floats, and
`avg` and `weighted_avg` null. Now a `sum`, `avg` or `weighted_avg` group
holding both a decimal and a float fails with the typed
`AccumulatorError::MixedDecimalFloat`, whose message gives the conversion to
paste, through the `aggregate_finalize` path. The domain comes from one
count-derived classifier, `NumericDomain`, that the three finalizers match
exhaustively, so a silent drop or a substitute null cannot be written
(`crates/clinker-record/src/accumulator/mod.rs`). At compile time every `if`,
`match` and `??` whose branches are a decimal and a float is an E200 naming
the branches and the fix (`crates/cxl/src/typecheck/pass/`), so the mix
reaches an aggregate only through a value typecheck cannot see (an untyped
column, a `numeric` result such as `decimal.clamp(lo, hi)`), where the
run-time error is the backstop. See `docs/user/src/cxl/aggregates.md`.

### 94. The credential preflight refused on process memory with its own error

Resolved 2026-10-06 by maintainer decision (the credential registry grows
through a checked charge, like every other consumer). A credential lease is
charged with `ConsumerHandle::try_resize` on the registry's handle before the
provider allocates it, checked against the run's charged total under the
ledger lock; the process's memory reading takes no part. A lease that does not
fit is refused with `CredentialRegistryErrorKind::MemoryLimitExceeded`, whose
message stays static and whose E310 report, naming the credential registry,
is a separate field (`CredentialRegistryError::memory_report`); the report
holds byte figures and holder labels, never a credential or profile name. A
refusal charges nothing, so the run's peak charged total never records a
refused lease. `MemoryArbitrator::should_abort_local` had no caller left and
was removed (`crates/clinker/src/credential_profile.rs`,
`acquire_attempt`; the tests
`bounds_lease_admission_ignores_the_process_memory_reading`,
`bounds_refused_lease_never_raises_the_run_peak_past_the_limit` and
`bounds_refused_lease_reports_the_credential_registry_as_an_e310` in
`crates/clinker/tests/credential_profiles.rs`).

Numbers are never reused. One line per entry: the answer and its evidence.

- **2 (partial, `fixed` lock; resolved 2026-07-03):** The folder overlay carries
  a `fixed:` block beside `config:` on every layer file; a lower layer locks a
  value against every higher layer via `ResolvedValue::apply_layer_fixed`, and
  `$config` folding plus `channels resolve` honor it (issue #772;
  `docs/user/src/pipelines/channels.md`, "Locking a value: `fixed`"). The
  `resources:` fork remains open as question 2.
- **5 (merged 2026-07-24):** Folded into question 4 — discovery/validation depth
  is one half of the strengthen-or-keep-advisory decision.
- **7 (resolved by documentation):** Current transports are file and finite
  REST; SQL-cursor wording is roadmap-only, stated in
  `crates/clinker-net/AGENTS.md`. Only HTTP pagination cursors exist
  (`crates/clinker-net/src/rest.rs`).
- **9 (merged 2026-07-24):** Folded into question 2 — resource-kind breadth and
  the `resources:` overlay surface are one scope decision.
- **12 (resolved):** `Command::Eval.expr` stays a single `Option<String>`; user
  docs show multiple CXL statements inside one `-e` value; the `cxl-cli`
  package description says validator/evaluator/formatter
  (`crates/cxl-cli/src/main.rs`; `docs/user/src/cxl/cxl-cli.md`).
- **13 (resolved):** `json_to_value` recursively maps JSON objects to
  `Value::Map`; docs list `{object}` as `Map`; unit coverage pins nested
  objects inside maps and arrays (`crates/cxl-cli/src/main.rs`).
- **20 (merged 2026-07-24):** Folded into question 6 — canonical
  envelope/document-context docs are part of the stale-user-docs sweep.
- **21 (resolved by maintainer decision, 2026-07-24):** The cross-record
  document-level transforms design is a historical record, not active
  guidance — it shipped as the `Reshape` and `Cull` nodes
  (`crates/clinker-exec/src/executor/reshape_dispatch.rs`,
  `crates/clinker-exec/src/executor/cull_dispatch.rs`) — and its plan file has
  been retired from the tracked tree to local working notes. Treat any
  surviving copy as history; where it disagrees with source, source wins.
- **23 (resolved):** The `reserve/` package is a crates.io name-reservation
  placeholder only — its README states the role and "pre-release placeholder"
  status. It is intentionally untracked (absent from clones); do not cite its
  files as repository evidence.
- **28 (filed 2026-06-22, resolved 2026-06-24):** Per-node CXL artifact tables
  in `CompileArtifacts` are keyed by a dense `PlanNodeId` minted at graph
  construction (stronger than `(scope, name)`; `ScopedNodeId`/`NodeScope`
  deleted), eliminating the cross-scope last-writer-wins collision
  (`crates/clinker-plan/src/plan/bind_schema/`). The one name-keyed facility
  left by design is `ProvenanceDb` — open question 29.
- **31 (partial, schema-resolver unification; resolved 2026-07-03):** The two
  per-source schema representations collapsed into one `Column`/`SourceSchema`;
  the format-layer `FieldType`/`FieldDef` vocabulary is retired, while the
  unified CXL type now supports first-class exact `decimal` columns with
  `precision`/`scale` attributes; `patch_schema` (E230-E245) is the single
  schema-override path; `CompiledPlan` carries `bound_schemas` plus
  `SchemaProvenanceDb`; unresolved `type: numeric` is rejected at compile
  (E158), and `generated` on a non-EDI format is rejected (E159). The
  `clinker guess` inference follow-on remains open as question 31. This current
  wording supersedes the earlier archive claim that the decimal token was
  retired.
- **32 (filed 2026-08-08):** `send_otlp_json` re-parses each payload into a
  `serde_json::Value` tree to count the items it contains
  (`crates/clinker-net/src/otlp.rs`, `validate_and_count_payload`), although
  the producer already counted them while encoding and passes the count to
  `DeliveryBackend::deliver`. The second parse is not redundant as written:
  this is a public entry point taking arbitrary bytes, and the walk also
  checks the payload matches the selected signal envelope. Removing it means
  either trusting a caller-supplied count at a validated boundary, or
  deserializing into shape-only types whose elements are `IgnoredAny` so the
  count survives without a DOM. The second is the better answer and is a
  change of its own; the cost today is one extra parse and an allocation of
  the payload's order on the exporter thread, per request.
- **33 (filed 2026-08-08):** Twelve dispatchers each carry their own
  `<Kind>DispatchContext` enum, `From` impl, and
  `dispatch_<kind>_mismatch_for_testing` helper (for example
  `crates/clinker-exec/src/executor/cull_dispatch.rs`), differing in nothing
  but the operator name. One generic carrier in `dispatch/` would serve all
  of them. Left as is for now because collapsing them touches every operator
  entry point at once; the risk is that a thirteenth operator copies the block
  again, or that one copy is edited inconsistently and quietly loses its
  mismatch guard.
- **34 (filed 2026-08-08, needs a maintainer decision):** RFC 8288 `Link`
  header parsing in `crates/clinker-net/src/rest/continuation.rs`
  (`parse_link_field`, `split_link_values`, `unquote`) is hand-rolled — roughly
  a hundred lines of quoted-string, comma, and semicolon tokenizing, including
  the `rel` token-list and escaping corners. AGENTS.md is explicit that
  hand-rolling a parser a vetted crate provides is a dependency decision taken
  without review, so this needs approving as either a dependency or a
  deliberate exception rather than being grown further. Each mis-handled corner
  of the grammar is a pagination failure against a real server, and this file
  has now been repaired twice for exactly that class of defect. No behavior
  change is proposed here; the decision is which way to close it.
  Updated 2026-08-12: a search of the ecosystem found no crate that parses
  RFC 8288 over bytes -- the `&str` interfaces of the candidates carry the
  exact defect question 53 describes -- so the parser was ported to bytes and
  kept. What changed in its favour is that the adversary is now automated
  rather than imagined: `no_byte_sequence_panics_or_yields_an_unusable_target`
  runs the parser over a fixed corpus built from exhaustive delimiter
  sequences, every single-byte mutation and truncation of a well-formed field,
  and a seeded random sweep of the full byte range. The dependency-versus-
  exception decision is still a maintainer's; the evidence for the exception
  is stronger than it was.
- **35 (filed 2026-08-09, needs a maintainer decision):** When the machine
  protocol's liveness worker gives up on a sink that has refused records for
  the whole patience window, the only report is a `tracing` warning on stderr.
  A supervisor consuming the protocol stream alone still sees an ordinary
  successful terminal and cannot learn the liveness channel died. The two
  obvious in-band answers are both blocked: the stream itself is the thing
  that failed, so a record announcing it may not arrive either, and the
  bulkhead rule says a delivery outcome never determines process status, so
  the exit code must not change. Closing this properly means a schema-2 field
  on the terminal record stating whether the liveness channel survived, which
  is a protocol change rather than a repair.
- **36 (filed 2026-08-09, needs a maintainer decision):** The recovery-matrix
  release gate in `tools/release-policy/src/recovery.rs` is keyed on internal
  planning identifiers, held as load-bearing constants rather than comments.
  The project's comment rule keeps such labels out of Rust source, and they
  are worse as constants: a reader cannot tell what they name, and the gate
  stops matching the moment that planning artifact moves on. The gate is
  validating a real receipt, so the identifiers cannot simply be deleted --
  closing this means deciding what the receipt should be keyed on instead
  (a content hash, a named capability set, or the command registry itself)
  and reissuing the receipt against it.
- **37 (filed 2026-08-09):** `LogDispatcher::emit` allocates one
  `Vec<SignalField>` per emitted record on the per-record transform path
  (`crates/clinker-exec/src/log_dispatch.rs`). A reusable scratch buffer is
  not available: `SignalField<'a>` borrows both the field name and the record
  value, so the vector cannot outlive the record it describes without unsafe
  lifetime reuse. Directives with no `fields:` already allocate nothing, since
  the vector is built with zero capacity. Removing the remaining cost means
  either an inline-capacity vector (a new dependency) or an arena, both of
  which are approval-gated decisions rather than repairs.
- **38 (filed 2026-08-09, resolved as designed):** A machine-mode run that
  cannot install its signal handler exits 4 having written nothing to the
  protocol stream, so a supervisor reading only the stream sees a process exit
  without a word. Reviewed and kept: the refusal is deliberately pre-effect --
  `signal_handler_installation_failure_is_preeffect` asserts the filesystem is
  untouched and the stream unopened -- and a `started` record would announce a
  run that never began, which is a worse thing for a stream to say than
  nothing. The distinct exit status is what carries the fact. Reopening this
  means deciding whether the protocol should gain a record for "refused before
  starting", which is a schema change and shares its shape with question 35.
- **39 (filed 2026-08-09, needs a maintainer decision):**
  `ObservabilityDropPolicy` has one variant, `DropNewest`, and its only match
  arm is empty. It is a user-facing `clinker.toml` key with two accessors on
  the resolved policies, so an author can set it and nothing they write
  changes anything. Deleting it removes a documented surface, which is a
  human rip-vs-wire decision rather than an agent's; wiring it means deciding
  what the alternative behaviour is (drop-oldest, or refuse) and what a queue
  that is already bounded should do differently under it.
- **40 (filed 2026-08-09):** Four UTF-8 boundary-truncation helpers now exist:
  `clinker-core-types/src/failure.rs`, `clinker-exec/src/telemetry.rs`,
  `clinker-exec/src/progress.rs`, and `clinker-exec/src/executor/util.rs`.
  They differ in return shape -- borrowed `&str`, owned `String` plus a
  truncation flag, and a prefix-with-length -- which is why each was written
  rather than reused, but the boundary walk is the same in all four and a
  correction to it reaches only the copy whoever fixes it happens to find.
  Collapsing them means agreeing one signature that serves every caller.
- **41 (filed 2026-08-09):** Under `if_exists: unique_suffix` on the
  attempt-owned path, a destination the process cannot write into is retried
  up to the shared suffix-search bound before the run fails, and the
  diagnostic then names the last candidate tried -- `report_64.csv` -- rather
  than the template the author wrote. The retrying is deliberate (a contended
  name on Windows reports the same error kind as a permanent refusal, which is
  why the bound exists), but the message should name the authored destination
  and say how many candidates were attempted. Fixing it means carrying the
  template into the failure, which the search does not currently hold.
- **42 (filed 2026-08-09):** The dispatcher set is now written out four times:
  the fault-injection enum, its string-to-variant map, the re-dispatch match
  in `dispatch/`, and the twelve per-file mismatch helpers. This is the same
  duplication as open question 33 seen from the test-support side; whatever
  single carrier resolves 33 should absorb these too, so the count is one
  place rather than four.
- **43 (filed 2026-08-09, needs a maintainer decision):** `collision_key`
  folds case with `to_ascii_lowercase`, so on a case-insensitive volume two
  paths differing only in a non-ASCII letter's case (`Ärger.csv` and
  `ärger.csv`) are one file to the filesystem and two keys to us -- both
  producers admitted, one file written twice. Folding correctly needs Unicode
  simple case folding, and the exact fold a volume applies is filesystem
  specific (NTFS uses a frozen table, APFS a normalization-insensitive one),
  so this is a dependency-and-semantics decision rather than a repair. The
  present fold is the safe direction for the case-sensitive default: it never
  merges two paths a filesystem might keep distinct.
- **44 (filed 2026-08-09):** `destination_identity` returns the path
  unresolved when the walk up reaches a component with no parent, which on
  Windows includes a UNC share root. A destination on a share that is
  momentarily unreachable therefore gets a different identity than the same
  destination once the share responds -- the same before/after divergence the
  resolution was added to remove, in the one case the walk cannot cross. A
  correct answer needs the share root treated as resolvable in its own right;
  it needs a Windows host to verify, which this branch has only through CI.
- **45 (filed 2026-08-09):** The per-directory case-sensitivity memo in
  `fs_type.rs` is process-global and never invalidated. Within one run that is
  sound -- the answer is a property of the volume -- but a long-lived embedder
  that removed a directory and recreated the path on a different volume would
  get the earlier answer. Bounding it means either scoping the memo to a run
  (the natural owner is the staging registry, which does not currently reach
  this function) or keying it on volume identity rather than path.
- **46 (filed 2026-08-09):** `CompositionFile::parse` parses every composition
  YAML twice -- once into the typed form and once into a `serde_json::Value`
  -- to compute a digest most runs never read. Making the digest lazy needs a
  decision about where it is memoized, since the parsed value is discarded
  before the digest's consumers run.
- **47 (filed 2026-08-09, RESOLVED 2026-08-13):** The `log` event-shape rule
  ("one event name, one set of fields") was enforced per node slice, so a body
  transform and a top-level transform declaring one event name with different
  fields were never compared. It now lives in
  `bind_schema::validate_log_event_shapes`, a plan-wide pass that runs after
  composition expansion over the top-level nodes and every bound body's lowered
  transforms, and reports E375. The registry the earlier note ruled out is in
  fact sound there: it compares *field sets*, so a composition instantiated
  twice agrees with itself and only a genuine disagreement is reported.
- **48 (filed 2026-08-09, narrowed 2026-08-13):** Every `validate_node_configs`
  violation -- the per-transform `batch_size` rule and the `log` directive
  rules -- surfaces at the top level as a bare `ConfigError::Validation`
  carrying a message with no diagnostic code and no span, while the same
  violation inside a composition body is reported as E115 with a span. Giving
  the family codes and spans is a diagnostics change across all of its members
  rather than a repair to one of them. (The event-shape rule left the family
  with question 47 and now carries E375; its span is synthetic for a different
  reason -- a cross-scope conflict has two locations and no single offence.)
- **49 (filed 2026-08-09; Resolved 2026-09-24 by maintainer decision):** A
  dead-lettered record whose source has no `per_source` DLQ override, in a
  pipeline with no top-level `error_handling.dlq.path`, has no destination
  (`DlqLayout::bucket_for_source` returns no bucket). The maintainer decided
  this is the contract, not a gap to reject at admission: such a record is
  counted in `dlq_count`, the per-source count and the per-stage and
  per-category counts, sets exit code 2 and feeds the `max_rate` breaker, but
  is never formatted or written. The error-handling guide now says so in the
  `path` row of its DLQ configuration table, replacing its earlier claim that
  such records were "logged". Evidence: `DlqWalkState::push` in
  `crates/clinker-exec/src/executor/dispatch/` writes only when the entry's
  source has a bucket; `no_destination_rows_count_and_write_nothing` in
  `crates/clinker/tests/dlq_streaming.rs`.
- **50 (filed 2026-08-09):** `destination_identity` falls back to the
  unresolved path when `current_dir()` fails. Every caller then falls back
  identically, so two relative spellings still agree with each other; what
  cannot agree is a relative path against an absolute one naming the same
  file. There is no better answer without a working directory, and no caller
  is positioned to supply one, so the case is recorded rather than handled.
- **51 (filed 2026-08-09, needs a maintainer decision):** `destination_identity`
  consults the filesystem, so its answer for one path can change during a run
  -- a run creates the very directories these paths name. Two properties are
  both wanted and are in tension: the identity should be STABLE for a given
  path across a run, and EQUAL for two spellings of one file. Remembering the
  first answer buys stability and loses equality, because a path asked before
  its directory exists keeps the unresolved answer while a different spelling
  asked afterwards gets the resolved one. Resolving afresh each time buys
  equality and loses stability, which is how `register_artifact` can re-derive
  a root key that no longer matches the one admission stored. Settling it means
  deciding when a run's destination identities are fixed -- most likely a
  resolution pass at admission whose results every later question is answered
  from, rather than a memo inside the function.
  Updated 2026-09-24: dead-letter bucket identity is now resolved once, at
  compile time. `bucket_rule` in `crates/clinker-plan/src/plan/dlq_layout.rs`
  keys each configured DLQ path through `destination_identity` while the
  compiled layout is built, and every dead-lettered row is routed by that
  layout's bucket id, never by asking the identity again during the run. The
  staging registry and the attempt ledger still resolve identities afresh, so
  the question stays open for them.
- **52 (filed 2026-08-09; closed 2026-08-12):** Two destinations spelled
  `out/data.csv` and `out/pending/../data.csv`, where `pending` does not exist
  yet, got two identities, so both producers were admitted for one file.
  `resolved_prefix` now cancels a `..` against the component in front of it
  when the filesystem has answered that that component does not exist, and
  leaves it as written otherwise. That is the line the earlier attempt was
  missing: the danger in reducing `a/../b` textually is that `a` may be a
  symlink, whose `..` goes up from where the link lands rather than from `a`'s
  parent -- and a name that does not exist is not a symlink. Absence is
  established with `symlink_metadata`, not inferred from the canonicalize
  failure, which also covers `EACCES` and `ELOOP` -- cases where a symlink is
  exactly what may be there. A `..` that cancels the whole tail pops the
  resolved prefix, which came out of `canonicalize` and so holds no symlinks;
  at the root the pop is a no-op, as `/..` is for the kernel. No surface rule
  was needed. Note that the pipeline surface refuses a `..` in an authored
  path outright (`E-SEC-001`) before the identity is ever asked for, so the
  fix is what keeps the identity truthful for callers that key paths the
  traversal check never saw -- the staging registry, the attempt ledger, and
  the DLQ partitioner.
- **53 (filed 2026-08-09; the `Link` half was closed 2026-08-12, the
  `Location` half still needs a maintainer decision):** `Link` and `Location`
  headers were refused when they carried any byte outside visible ASCII,
  because `HeaderValue::to_str` refuses those bytes -- not only invalid UTF-8.
  A server that puts a non-ASCII character in a link's `title`, or in a
  redirect target, therefore ended the pull and discarded every record already
  extracted. Reading the header lossily instead was tried and reverted: the
  lossy string cannot distinguish "a parameter nothing reads lost bytes" from
  "the target lost bytes", and both attempts at that distinction produced
  worse failures -- one silently ending pagination as though the server had
  finished, one refusing well-formed UTF-8 redirects outright. `Link` is now
  parsed from `HeaderValue::as_bytes` with only the target inside `<...>`
  decoded, which makes that distinction structural rather than guessed at.
  `Location` still goes through `to_str`, where the same split buys nothing --
  the whole value is the target and must be decoded either way. What is left
  open there is only a classification: a redirect target that is valid UTF-8
  outside ASCII is refused as an unreadable header rather than reaching URL
  parsing and being refused as the unresolvable target it is.
- **54 (filed 2026-08-09, needs a maintainer decision):** When a dispatch
  failure ends a run, `execute_dag` joins every ingest thread before returning
  the diagnostic, so no reader or spill handle outlives the run. The comment
  justifies it by every receiver having been dropped, which frees a source
  waiting on the pipeline but not one parked in a network read against a
  server that has sent nothing: that source is waiting on the peer, and the
  join waits with it. Tripping the run's shutdown token before joining would
  free it, but the token is what tells the rest of the process a run was
  cancelled rather than failed, and turning it on inside a failure path
  changes what several other decisions see. The alternative -- detaching the
  threads again -- is what the join was introduced to stop. Needs a decision
  about which of the two the failure path should prefer.
- **55 (filed 2026-08-12):** `run` in `crates/clinker/src/main.rs` is roughly
  1,840 lines and interleaves machine-stream emission, lineage sink setup,
  OTLP worker lifecycle, and publication in one function. Splitting it is the
  right change and is not attempted here: it is a large mechanical diff across
  the path every CLI invocation takes, proposed at the end of a branch whose
  review history shows late restructuring in this area generating its own
  defects. The split wants its own change with its own review, and the natural
  seams are the four concerns already listed -- each of which currently shares
  only local variables with the others.
- **56 (filed 2026-08-13):** `identity_of` now folds each path component under
  a probe of that component's own containing directory, which is exact wherever
  the directory can be probed. Where it cannot -- an unwritable `/` or
  `/Users`, the common case for a non-root process -- the component falls back
  to the whole-path verdict, which is the answer the function gave everywhere
  before, so nothing regresses and the improvement simply does not reach those
  components. Making it exact there needs a read-only way to ask a directory
  how it folds names, which no platform exposes; the alternative of defaulting
  an unprobeable component to "folds nothing" is worse, because it would stop
  folding `/Users/Foo` on the very volume that folds it. This is a fourth axis
  of imprecision beside the three already documented on `collision_key`.
- **57 (filed 2026-08-13, needs a maintainer decision):** `Retry-After` is now
  honoured on the OTLP export path, but only its delay-seconds spelling. The
  HTTP-date spelling is read as "stop here": the delivery reports
  `RetryExhausted` rather than retrying, because guessing a shorter wait is
  exactly what the field exists to prevent. Reading a date needs calendar
  arithmetic, which this crate has no dependency for and which the project
  forbids hand-rolling. So the choice is a date dependency, or the current
  behaviour of declining to retry a collector that answered in a spelling we
  cannot read. Nothing is wrong today -- a throttled export is reported, not
  hurried -- but a collector that only ever answers in dates gets no retries
  at all.
- **58 (filed 2026-08-13, needs a maintainer decision):** The two transports
  disagree about `Io(InvalidData)`. `otlp.rs` treats it as a settled TLS
  mismatch and does not retry; `rest.rs` deliberately excludes it from its
  permanent set and calls it `source_unavailable`, retryable, on the stated
  grounds that the same misconfiguration arrives as a reset on Windows and
  naming it would give one deployment error two verdicts. Both arguments are
  sound in isolation and they cannot both be right for the same byte sequence.
  Related and probably the more useful half: ureq's rustls transport reports a
  refused handshake as `Io(InvalidData)` rather than `Rustls(_)` -- confirmed
  empirically by serving a well-formed fatal `handshake_failure` alert -- so
  `rest.rs`'s `Tls` and `HostNotFound` classifications, and the
  `source.endpoint.untrusted_tls` code they feed, may rarely fire for the case
  they were written for.
- **59 (filed 2026-08-14):** There is no TLS performance envelope. The
  investigation that gated the ring-to-graviola migration asked for handshake
  latency and throughput against ring, and that comparison is not available
  here: measuring it would need ring back in a resolvable graph and a CI job
  exempt from the no-C environment, which is what the pillar exists to prevent,
  and no delta could change a choice made on how ring builds rather than on how
  it performs. The consequence is that a future change to the TLS path has
  nothing to be measured against and a regression in it would not be detected.
  The useful artifact would be an absolute baseline for graviola alone, which
  needs a loopback TLS server — a `rustls` dev-dependency and a committed
  certificate fixture with an expiry, both approval-gated. Reasoning in
  [65_PURE_RUST_BUILD_FINDINGS.md](65_PURE_RUST_BUILD_FINDINGS.md) §3; tracked
  as #1079.
- **60 (filed 2026-08-14):** CI never completes a TLS handshake. Every REST and
  OTLP test binds a loopback listener speaking plain HTTP, and the one test that
  reaches a public endpoint is `#[ignore = "requires outbound network"]`
  (`crates/clinker-net/tests/tls_provider.rs`). The offline test proves a
  handshake attempt fails at the peer rather than in provider setup, which
  rules out a provider that cannot initialize but not one that negotiates
  wrongly. The only evidence of a successful handshake is a dated manual note in
  that file. Closing this is the same loopback-TLS-server work as 59, tracked as
  #1079.
- **61 (filed 2026-09-28):** A queued Source record is charged its exact
  unadmitted heap, and that charge is an upper bound when records share one
  foreign-provider allocation: N queued events holding the same foreign string
  are charged N times, not once. Counting the physical size would need an
  idempotent claim per allocation, so a second holder of the same bytes adds
  nothing. The conservative bound over-reports memory rather than hiding it, so
  it is safe but can make a run pause or spill earlier than necessary. The same
  question applies downstream once foreign heap is charged there, tracked in
  #1291.
