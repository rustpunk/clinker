# AI Changelog

Verified against working tree 56649661 (2026-07-29).

Purpose: Track architectural decisions, history, and evidence that future AI
agents should know before changing Clinker.

This file is not a substitute for source review. It records what was documented
or inferred at a point in time, links to evidence, and calls out uncertainty.
Do not treat an entry as a human decision unless it explicitly says so and links
to supporting evidence.

The initial 2026-06-15 entries were written from the working tree without git
history; later entries cite the merged PRs and commits they describe.

## Source Evidence

Primary documents for this initial entry:

- [docs/ai/00_READ_THIS_FIRST.md](00_READ_THIS_FIRST.md)
- [docs/ai/10_ARCHITECTURE.md](10_ARCHITECTURE.md)
- [docs/ai/20_CRATE_MAP.md](20_CRATE_MAP.md)
- [docs/ai/30_DESIGN_RULES.md](30_DESIGN_RULES.md)
- [docs/ai/50_TESTING_AND_COMMANDS.md](50_TESTING_AND_COMMANDS.md)
- [docs/ai/80_OPEN_QUESTIONS.md](80_OPEN_QUESTIONS.md)
- [AGENTS.md](../../AGENTS.md)

Representative code and manifest evidence cited by those docs includes:

- [Cargo.toml](../../Cargo.toml)
- [crates/clinker-plan/src/lib.rs](../../crates/clinker-plan/src/lib.rs)
- [crates/clinker-plan/src/config/pipeline/mod.rs](../../crates/clinker-plan/src/config/pipeline/mod.rs)
- [crates/clinker-plan/src/config/pipeline_node.rs](../../crates/clinker-plan/src/config/pipeline_node.rs)
- [crates/clinker-exec/src/executor/mod.rs](../../crates/clinker-exec/src/executor/mod.rs)
- [crates/clinker-exec/src/source/mod.rs](../../crates/clinker-exec/src/source/mod.rs)
- [crates/clinker-format/src/lib.rs](../../crates/clinker-format/src/lib.rs)
- [crates/clinker-record/src/lib.rs](../../crates/clinker-record/src/lib.rs)
- [crates/cxl/src/lib.rs](../../crates/cxl/src/lib.rs)

## Entries

### Filtered pairs in a paused Combine

The optional debugger exposes one-based driver and lookup positions for matched pairs removed by a join body filter. Complete retained inputs distinguish repeated source records by event. The original count query remains independent. See the finite preview guide for authorization and bounds.

### Pipeline variable lineage for editors

`crates/clinker-lineage/src/builder/variables.rs` derives authoring evidence
from the compiled plan separately from event assembly. Tests in
`crates/clinker-lineage/tests/variable_lineage.rs` exercise effective channel
overrides, call-site isolation, control and value roles, incomplete evidence,
and unchanged static and live events.

### 2026-08-31: Guess Writes Multiplicity Only From Exhaustive Same-Record Proof

Type: Source-backed fact.

Summary: `clinker guess --field <source>.<column>` now reviews directly
authored single-record CSV, JSON, and XML columns for multiplicity. XML needs
two siblings in one logical record; JSON needs one array longer than one. Empty
and singleton arrays abstain and are never summed across records. CSV needs one
bounded delimiter/activated-escape interpretation that parses and re-encodes
every non-null cell to identical bytes in the declared character set, with at
least one multi-token cell. Ambiguity, candidate overflow, late conflict, and
singleton-only evidence remain review-only or unconfirmed.

Conclusive evidence reuses `multiple` and `split_values`; there is no new
author syntax. The typed edit resolves one direct owner, proves the staged
configuration differs only by that mutation, then uses the existing input
snapshot, stable lock, final byte comparisons, atomic replacement, and parent
sync. No-op, conflicting, indirect, stale, interrupted, and concurrent paths
leave configuration bytes unchanged. Numeric-only reports remain byte-stable.
The report retains counts and proof states, never sampled values; interpretation
state is fixed-size. This is plan-time authoring, so it adds no lineage edge or
runtime telemetry vocabulary.

Evidence: `crates/clinker/src/guess.rs`,
`crates/clinker-plan/src/config/{patch,canonical}.rs`,
`crates/clinker/tests/guess_multiple_cli.rs`, and the focused `config::patch`,
`config::canonical`, `guess_multiple_cli`, and `guess_cli` test targets.

### 2026-08-14: The No-C Gate Proves Itself, and the `pure` Trade Is Measured

Type: Source-backed fact (issues #952 and #954), with one human decision noted.

Summary: The `Build portability` job now builds the whole workspace and every
test and benchmark target with no working C compiler, which is the scope the
README and installation guide already claimed and previously outran — only
`-p clinker` was built. It then builds `tools/no-c-gate-fixture`, a crate
excluded from the workspace whose build script compiles C through the real `cc`
crate, and requires it to succeed with a working toolchain and to fail *in `cc`*
without one. A gate that only ever sees compliant code cannot distinguish "no
crate compiles C" from "the mechanism stopped working"; the fixture is what
separates them. The ring check was rewritten to read `cargo tree`'s own exit
status instead of piping it into `grep`, which reported grep's status and turned
a failed `cargo tree` into a silent pass, and to resolve `--target all` so a ring
edge reachable only from the Windows or macOS resolution is still caught.

Measured, and it corrected a claim: blake3's `pure` feature costs roughly 15% of
hashing throughput against the assembly build at the same instruction set, and
roughly 43% against one using AVX-512 kernels `pure` has no equivalent for. The
root `Cargo.toml` comment previously asserted `pure` was "not a performance
compromise"; that was never measured and is not true. The trade is still correct
— the alternative compiles C — but it is now stated as a cost rather than as a
free lunch. Figures in
[docs/ai/60_PERFORMANCE_NOTES.md](60_PERFORMANCE_NOTES.md), method and
interpretation in
[docs/ai/65_PURE_RUST_BUILD_FINDINGS.md](65_PURE_RUST_BUILD_FINDINGS.md).

Human decision: the TLS half of the investigation's performance criterion was
closed unmet rather than executed. Comparing graviola against ring needs ring
back in a resolvable graph and a CI job exempt from the no-C environment, which
is what the guarantee exists to prevent, and no measured delta could change a
choice made on how ring builds rather than on how it performs. The consequence —
no TLS performance envelope, and no successful handshake in CI — is recorded as
open questions 59 and 60 rather than left implicit.

Rejected: adding a committed `pure`-versus-default benchmark. Cargo unions
features per package-version per resolve, so two blake3 edges in one manifest
collapse into a single `pure` build unit and both arms measure the same code.
The comparison needs two separate resolves and a C toolchain for one of them, so
it cannot live in this tree and is recorded as dated one-off evidence instead.

Evidence: `.github/workflows/ci.yml` (`build-portability`),
`tools/no-c-gate-fixture/`, root `Cargo.toml`, `deny.toml`.

### 2026-07-27: Materialized Slots Declare Their Readers at Publication

Type: Source-backed fact (issues #996 and #1033).

Summary: Each materialized `NodeBufferKey` generation is published with an
authoritative remaining-reader count. All logical slot readers use one O(1)
boundary: the single-reader path removes the original directly, earlier shared
readers receive one reservation-backed clone at a time, and the final reader
takes the original independent of node declaration or dispatch order. The same
ledger follows node-buffer state through Composition and deferred scopes;
successful scope completion rejects slot/count/registration residue. Both
ordinary and event-aware Output paths use this ownership rule, so several
Outputs reading one producer are a complete broadcast rather than a partial or
order-dependent write. Evidence: `crates/clinker-exec/src/executor/dispatch/`,
the direct fan-out and composition executor regressions, and Scenario 02.

### 2026-07-26: A Missing Planned Node Buffer Is Not Empty Input

Type: Source-backed fact (issue #1029).

Summary: Required materialized-input reads use one checked retrieval boundary.
After certified streaming/fused and explicit alternate-slot paths are excluded,
an absent planned slot returns `PipelineError::Internal` naming the consumer
and producer/port; it is never converted to an empty collection. A real zero-
row stage remains represented by an occupied `NodeBuffer::Memory(Vec::new())`.
The guard is allocation-free on the successful path and deliberately does not
change fan-out reader counts, slot addressing, clone reservation, or spill
eligibility. Evidence: `crates/clinker-exec/src/executor/dispatch/` and the
dispatcher integration tests.

### 2026-07-25: `ErrorStrategy` Has Exactly Two Variants

Type: Source-backed fact (issue #951).

Summary: `ErrorStrategy` is `{ FailFast, Continue }`. The former third variant
`BestEffort` carried no distinct runtime behaviour — every handler was either
the combined arm `Continue | BestEffort` or an `== FailFast` test — so it was a
second spelling for `Continue` on a surface that promised a third disposition.
`ErrorStrategy` now hand-rolls `Deserialize` (the `Serialize` derive stays) so
`strategy: best_effort` is rejected with a migration message naming
`strategy: continue`, instead of a bare unknown-variant list. Evidence:
`crates/clinker-plan/src/config/pipeline/` (`ErrorStrategy`,
`ERROR_STRATEGY_VARIANTS`, `mod error_strategy_tests`);
`docs/user/src/pipelines/error-handling.md`.

### 2026-07-25: `record_path` Has One Grammar, Enforced at Both Layers

Type: Source-backed fact (issue #949).

Summary: A source's `record_path` is parsed through a single grammar rather than
split ad hoc by each reader. XML takes a slash-separated path of XML element
names rooted at the document element; JSON takes a dot-separated path of object
keys from the document root. XPath and JSONPath shapes (`//product`, `$.data`, a
leading `/`, empty segments) are rejected — an XPath-shaped value used to split
into a segment no element name can equal, so the run emitted zero records and
reported success. Rejection happens at plan time with E363 (over the call-site
pipeline's nodes and each composition body's nodes) and again at reader
construction, which covers callers that build a reader config directly.
Evidence: `crates/clinker-format/src/record_path.rs`;
`crates/clinker-plan/src/config/record_path.rs`; `docs/explain/E363.md`.

### 2026-07-24: Multi-Value Fields Replace `array_paths`

Type: Source-backed fact (PRs #925, #930-#932, #934, #935, #938, #939,
#942/#943/#946; 2026-07-22 through 2026-07-24).

Summary: Columns can now declare `multiple: true`, holding zero or more values
per record. CSV reads/writes them as delimited cells; XML writes repeated child
elements. Undeclared repeated input fails loud instead of dropping values, and
the old `array_paths:` config key is retired (rejected with E360; E359-E362
family covers declaration/format mismatches). `clinker config --resolved`
prints a pipeline config in canonical form with multi-value shorthand
expanded. Evidence: `crates/clinker-plan/src/config/multi_value.rs`;
`crates/clinker/src/main.rs` (`ConfigArgs`).

### 2026-07-20: Batch Merge — Format Fidelity, CXL Soundness, Port-Aware Node Buffers

Type: Source-backed fact (PRs #884, #885, #889-#907, #909/#910; merged
2026-07-20).

Summary: Twenty PRs landed in one batch: CXL now rejects type-mismatched
operands, unknown method calls, and oversized int literals (#884); node-buffer
keys are port-aware so multi-output fan-in keeps every port (#885); the
overloaded E200 diagnostic split into distinct parse/resolve/type codes
(#898); DateTime spill payloads widened to i128 nanoseconds (#890); EDI
round-trip fidelity fixes (EDIFACT UNH, chunked UNA, SWIFT block-id interning,
#896); sub-second datetime precision in default CSV output (#903); and a root
`README.md` (#891). CI gained an example-pipeline `--explain` smoke gate and a
manually startable gauntlet (#895, #910).

### 2026-07-18: Memory-Budget Milestone Ratified

Type: Human-ratified decision plus source-backed facts (PRs #182, #671/#358,
#868; merged 2026-07-18).

Summary: Startup memory-budget validation is hard-limit-only with a clearer
E312 (#671/#358 — the soft threshold is derived, not user-set); the CLI
`--memory-limit` flag overrides `pipeline.memory.limit` per invocation (#182);
and wide multi-run spill merges are bounded to a fixed k-way fan-in via a
cascaded multi-pass loser-tree merge (#868,
`crates/clinker-exec/src/pipeline/loser_tree.rs`).

### 2026-07-09 to 2026-07-20: Bounded-Memory Join Campaign

Type: Source-backed fact (PRs #845-#885 spanning 2026-07-09 through
2026-07-20).

Summary: Every combine strategy is now bounded on both the input and output
axes. Pure-range IEJoin became a block-band external join (#856, output axis
#846/#860, equi+range input axis #871; `pipeline/iejoin/block/`); sort-merge
join gained complete multi-run external sort (#849); unmatched-driver
residency is bounded (#852); `match: collect` gained an output backstop
(#848/#853) and `match: first` unified on post-match-projection semantics
(#855); range-join float keys use order-preserving encoding (#845) and
datetime range/sort/join keys reduce to one exact i128-nanosecond order
(#877/#880). The memory-arbitration resume controller landed 2026-07-09 with a
liveness guarantee and `resume_threshold` config (#822).

### 2026-07-04 to 2026-07-05: Correctness Batch Campaign

Type: Source-backed fact (batch PRs #796-#822 spanning 2026-07-04 through
2026-07-09).

Summary: Cross-cutting correctness batches: spill-disk-cap parity across
aggregate/sort/sort-merge/grace-hash writers (#817), format-writer hot-path
de-allocation across JSON/XML/CSV/fixed-width (#818), node-buffer accounting
(spill-request servicing, metered drains, admission gating, #819), plan
diagnostics and composition-body validation parity (#820), lossless
auto-widen and single-byte pad contract (#821), and the resume controller
(#822).

### 2026-07-02 to 2026-07-03: Overlay Epic, Schema Unification, Exact Decimal, Live Lineage

Type: Source-backed facts (merged 2026-07-02/03).

Summary: The channel/group folder overlay replaced the legacy channel-file
path in a full rip (#773) and gained a per-value `fixed:` lock (#777). Source
schemas unified onto one `Column` type — format layout and CXL type merged,
`decimal` type token retired in favor of `float` + `precision`/`scale`
(#774, #762), with the standalone exact fixed-point decimal for monetary
columns landing the same window (#780). `clinker-lineage` gained live
run-lifecycle OpenLineage events over the file transport (#779).

### 2026-06-25: clinker-lineage Crate Added

Type: Source-backed fact (crate skeleton #667; column lineage, composition
tracing, and `$doc`-envelope DIRECT lineage in follow-ups #659-#664, #730,
#734 through early July).

Summary: A fourteenth workspace crate, `clinker-lineage`, emits OpenLineage
column-level lineage (core spec 2-0-2, `ColumnLineageDatasetFacet` 1-2-0) from
compiled plans as NDJSON, consumed by the CLI `run --lineage` /
`run --lineage-events` flags. The engine core has no lineage dependency; run
lifecycle is orchestrated at the CLI edge.

### 2026-06-15: GitHub Issue Agent Workflow Defined

Type: AI workflow documentation update.

Summary: Split the GitHub issue workflow into a short routing entry point plus
focused workflow slices for milestone planning, readiness reviews, decision
gates, implementation, pull request review/merge, operations, WIP limits, and
failure controls.

What this entry can say factually:

- Agent implementation is now documented as gated on scoped Agent Task issues
  marked `agent-ready`.
- Vague, stale, broad, or under-specified work routes through Readiness Review
  before implementation.
- Product, architecture, dependency, public API, schema, auth, security, memory,
  or compatibility ambiguity routes through Decision Gate before
  implementation.
- Agent-authored PRs are documented as evidence for one Agent Task.
- Agents must not merge PRs by default; in this public-contribution repository,
  maintainers review and merge unless they explicitly instruct otherwise.
- Sequence dependencies are tracked primarily with native GitHub `blocked by` /
  `blocking` relationships, plus project status and project ordering. Body
  blocks/comments are fallback mirrors for external blockers or tool permission
  gaps. Blocked issues are excluded from `Agent Ready`.
- GitHub Projects are documented as flow boards only; stale projects should be
  archived or rebuilt, and the active Project should expose focused queue,
  grounding, decision, review, milestone, and decision-register views.
- Workflow-relevant issues and PRs are expected to be added to the active
  Project and default to `Status = Intake` until routed.
- Closed issues tied to active umbrellas or dependency chains should remain in
  the Project as `Status = Done`; only confirmed unrelated closed items should
  be archived.
- Rejected, superseded, or intentionally abandoned items that remain useful
  board context should use `Status = Won't Do`.
- GitHub Projects saved views are documented as a manual web UI setup step
  because current `gh project` commands do not manage saved views and the
  available GraphQL schema exposes Project v2 views for reading, not creating
  or updating.
- Implementation agents now have a post-implementation follow-up check to
  compare acceptance criteria against the diff, scan for shortcut/scope-creep
  signatures, and capture deferred findings as comments or follow-up issues.
- Implementation agents are pointed at the implementation and review slices
  instead of the full planning workflow.

Changed files:

- [AGENTS.md](../../AGENTS.md)
- [docs/ai/GITHUB_ISSUE_AGENT_WORKFLOW.md](GITHUB_ISSUE_AGENT_WORKFLOW.md)
- [docs/ai/github-workflow/PLANNING.md](github-workflow/PLANNING.md)
- [docs/ai/github-workflow/GROUNDING.md](github-workflow/GROUNDING.md)
- [docs/ai/github-workflow/DECISIONS.md](github-workflow/DECISIONS.md)
- [docs/ai/github-workflow/IMPLEMENTATION.md](github-workflow/IMPLEMENTATION.md)
- [docs/ai/github-workflow/REVIEW.md](github-workflow/REVIEW.md)
- [docs/ai/github-workflow/OPERATIONS.md](github-workflow/OPERATIONS.md)
- [docs/ai/AI_CHANGELOG.md](AI_CHANGELOG.md)

### 2026-06-15: Initial AI Documentation Set Recorded

Type: AI documentation creation.

Summary: Added this lightweight changelog as the initial architectural
decision/history file for future AI agents.

What this entry can say factually:

- The AI onboarding docs currently describe Clinker as a bounded-memory,
  single-process, finite-batch DAG executor for ETL-style jobs.
- The docs separate verified facts, hypotheses, stale references, and open
  questions.

What this entry does not claim:

- It does not claim to know the original author's intent.
- It does not claim any historical decision that is not documented in the
  current files.
- It does not claim that the AI docs are authoritative over source code.

Changed file:

- [docs/ai/AI_CHANGELOG.md](AI_CHANGELOG.md)

## Major Architecture Facts Discovered

The following are documented facts or source-backed inferences from the current
working tree. Future agents should re-check them before making architecture
changes.

- Clinker is organized as a Rust workspace with planning, execution, record,
  core-types, CXL, format, channel, network, schema, lineage, CLI (`clinker`
  and the standalone `cxl-cli`), and benchmark/support crates.
- Pipelines use YAML and the current documented shape is a unified top-level
  `nodes:` list.
- `clinker-plan` owns config loading, validation, schema binding, CXL
  compilation/typechecking, DAG construction, and `CompiledPlan` creation.
- `clinker-exec` owns runtime execution, source ingestion, operator dispatch,
  bounded channels, memory arbitration, spill handling, metrics, DLQ, and
  shutdown.
- Executor APIs are documented as taking validated/compiled plans rather than
  raw YAML config.
- The runtime is documented as finite and synchronous: OS threads,
  `crossbeam_channel`, and Rayon are used; an async runtime is not currently
  part of core pipeline execution.
- Bounded-memory behavior is architectural, not incidental. Memory
  arbitration, backpressure, spill behavior, and node buffers are load-bearing.
- `clinker-record` and `clinker-core-types` are lower-level vocabulary crates;
  `cxl` sits above records; `clinker-plan` sits below execution; CLI,
  channel, network, and schema crates are edge/integration surfaces.
- `clinker-format` currently depends on `cxl`, which is a documented layering
  edge to review rather than something this file should explain away.
- `clinker-net` currently adapts finite REST sources into executor
  `RecordSource` inputs. This means network transport is integrated at the
  executor-source boundary, not isolated as a pure low-level IO crate.

## Open Question Routing

Current unresolved questions are tracked in `docs/ai/80_OPEN_QUESTIONS.md`. Keep this changelog focused on dated evidence, resolved uncertainty, and factual documentation maintenance history.
## Instructions For Future Agents

- Update this file when making architectural changes, changing subsystem
  boundaries, adding/removing public config, changing executor/planner
  contracts, adding transports, changing memory/spill behavior, or resolving an
  open question.
- Record rejected approaches when they explain why a boundary or behavior was
  chosen. Keep these short and factual.
- Link to changed files, tests, examples, docs, and relevant issue/decision
  notes when available.
- Distinguish human decisions from AI inferences. Use labels such as
  "Human decision", "Source-backed fact", "AI inference", and "Open question".
- Do not invent past decisions. If the evidence is missing, say that it is
  missing and add or link an open question.
- Do not claim the original author intended something unless that intent is
  documented.
- If source code and this file disagree, source code and current tests win.
  Update this file after validating the new state.
- Keep entries lightweight. Prefer precise links and short explanations over
  broad architecture essays.

## 2026-12-14 — Static variable overlay origins

`ChannelOverlayResult::static_origin` shares the runtime merge decision for each static key. Rejected candidates leave the previous origin intact. Inspect overlay diagnostics before using this metadata alongside the compiled variable lineage query.

- Reshape partition keys now contribute INDIRECT GROUP_BY on their originating source columns. Ordering and conditional influence remain separate, including when one column serves several roles.

- Reshape variable lineage follows conditional writes from independent rule snapshots, including bound composition calls. Envelope column lineage excludes header edges in authoring and OpenLineage. Document context remains partial.

- Plain composition inputs can propagate variable evidence from a distinct first declared output. Missing named port evidence remains incomplete. The OpenLineage event format is unchanged.

- Reshape binding now rejects unknown `synthesize.overrides` targets with E200 in both copy modes. Each override needs a declared upstream column because synthesized rows use the same output schema as originals. This keeps impossible writes out of compiled lineage.

- Bound composition outputs retain their internal references alongside the terminal indices. Variable impacts on a direct Cull removed output stay local and the caller's consumer has incomplete coverage. This metadata grows with the declared output references only. Execution, telemetry and OpenLineage event serialization are unchanged.

## 2026-12-21 — Opt-in debugger selectors

The planner can discover authored boundaries and recheck them against an effective semantic fingerprint. The debugger feature is off by default. The executor feature forwards it without enabling a transport. The current implementation provides selection only. Runtime capture, capability admission and replay require further work.

## 2026-12-21 — Compiled replay requirements

Debugger discovery now reports operator-local replay eligibility and typed remediation guidance. Only proven row-local Transform and Route behavior can qualify for single-record scope. No capture or execution rights follow from this descriptor.

## 2026-12-21 — Finite preview selection

The optional planner debugger now selects before and after boundaries over a borrowed compiled plan. The default policy denies source access. A virtual input grant permits selection of an immutable replacement only. Capture and executor integration remain pending.

## 2026-12-21 — Preview comparison and admission

The planner distinguishes changes to a selected operator from changes to its required inputs. The optional executor API now binds a selection to bounded preview policy. Lineage tests compare authored identities and both field and variable evidence before and after selection. No capture or replay runs during these checks.

## 2026-12-21 — Bounded display rows

Debugger admission can project a supplied record into versioned display JSON. Explicit terminal and field grants enable scalar values. Tests pin masking, metadata exclusion, exact integer text, partial-write clearing, hidden branches and budget exhaustion.

## 2026-12-21 — Direct virtual snapshot batches

The optional debugger samples direct virtual source boundaries into a caller-owned buffer with explicit read and end evidence per ordered prefix. The versioned manifest and complete newline-delimited rows share one checksum. Cuts requiring operator execution are refused by this API.

## 2026-12-21 — Private event encoding

The executor debugger now encodes one checksummed frame at a time for rows, document boundaries, structural rejection, filtering and rejection. Record variables are borrowed under a separate opt-in feature. Versioned frame tests cover field roles, precision, ordered containers, document grain, capacity, integrity and failure attribution. Frames alone cannot authorize replay.

## 2026-12-21 — Run-scoped private frame storage

The optional executor debugger now retains ordered terminal frames under the run memory and disk limits. Sealing checks resident and spilled bytes together. A one-pass reader revalidates each frame. This store has no session lifetime and provides no input completeness claim.

## 2026-12-21 — Direct virtual input coverage

A private versioned ingress manifest now binds one virtual snapshot to its pre-dispatch selection and ordered frame digest. The executor requires explicit EOF evidence, including for empty snapshots. A failed charge leaves no usable prefix.

## 2026-12-21 — Private session handoff

Verified virtual input can outlive the run under a time-limited host reservation. Each session holds one anonymous file and checks owner scope and data integrity before visiting it. Expiry and revocation require host sweeping when idle. No network API or durable restart format was added.

## 2026-12-21 — Sequential compiled runs

Regression coverage now reuses the same plan through a cancelled read and a subsequent successful run with different IDs, records and progress counters. The route fixture alternates tight and ample ledger capacity while checking identical output, per-run spill totals and cleanup.

## 2026-12-21 — Static debugger inputs

The private ingress format advances to version 2. It captures the effective static inputs referenced by eligible typed programs and excludes unrelated declarations. Existing display and event frame versions are unchanged.

## 2026-12-21 — Private terminal observations

The optional executor debugger now stores direct virtual inputs alongside supplied outcomes, with one ordered inventory covering every compiled output port. A separate session handoff checks the manifest and the complete frame stream. This does not establish baseline replay.

## 2026-12-21 — Private capture comparison

The optional executor debugger verifies a virtual snapshot against retained input frames for both ingress and after-observations. A separate comparison reads both complete observation artifacts under current session access. It rejects ingress-only evidence and includes hidden outcomes. Neither comparison authorizes a run.

## 2026-12-21 — Finite virtual Route dispatch

The gated executor can dispatch a direct Route over a virtual snapshot through the same private row dispatcher as production. The cut carries the original error strategy and a source layout for unframed records. Evaluation failures follow fail-fast or record rejection policy. Authored source, sink and DLQ activation are absent.

## 2026-12-21 — Direct virtual Transform execution

The optional debugger executes a directly sourced row-local Transform with the ordinary compiled evaluator. Captured emissions, filter drops and rejections retain the input ordinal. A schema mismatch or partial fan-out invalidates the entire capture.

## 2026-12-21 — Inspecting retained execution results

The optional executor debugger now retains a typed execution handle for authorized, bounded inspection of one visible output. Its display format masks fields by default and omits hidden outcomes, engine metadata, private diagnostic text and nested values. The host still authenticates each request and issues grants.

The optional debugger can verify an original direct Route or Transform by repeating production dispatch on the same authorized virtual input and comparing the full private evidence. This requires an independent temporary quota and gives no permission to execute edits.

Debugger observation format 2 records intermediate schemas, port inventories and parent links for eligible top-level paths of Routes and row-local Transforms. The public recorder remains direct-only. Display format 1 suppresses source ordinals on multi-stage paths.

Debugger observation format 3 adds a before-stage input terminal to the private execution path. Top-level input capture supports a direct virtual source and eligible Transform or Route ancestors. Inspection and baseline verification enforce the original phase.

The optional debugger dispatches before and after selections inside nested calls reached through bound input ports. The planner supplies the intervening layouts and the executor checks each arriving record. Inspection omits source ordinals within calls.

The optional executor debugger now requires hosts to report EOF, failed reads or incomplete input with each virtual snapshot. The terminal status is checked on a charged read. Incomplete snapshots cannot verify retained executions.

The gated debugger now reports private frame, storage, spill and peak page counts after verified handoff. Equivalent captures compare across memory budgets. The report is excluded from display pages and semantic digests.

The gated executor can reproduce a verified retained selection using only the original compiled cut, current authorization and the private transcript. It restores one source row at a time through the shared dispatch path and compares all outcomes before returning a storage report.

Debugger compatibility tests now pin the three manifest checksum domains and verify the type boundary between display samples and retained executions. A virtual Route fixture checks that success and budget failure leave configured files unchanged.

The optional debugger supports replaying a changed direct Transform or Route after exact original verification. The edited capture inherits the original scope, expiry and revocation. Multi-stage edits still require an intermediate ingress binding.

Edited replay can now follow retained intermediate Transform and Route outputs. Complete baseline verification still runs first. The second pass dispatches only the edited target, remapping intermediate ports and parent links when the output shape changes.

Added a version-negotiated synchronous Rust preview API behind the debugger feature. It exposes canonical compilation, authored discovery, capture, bounded inspection, baseline checks, edited replay and cleanup with typed failures. The production register documents its compatibility scope.

The public preview qualification suite now compares repeated Transform and Route edits with fresh captures and verifies typed refusals, original evidence preservation and spill cleanup. A compile-fail example checks that a display page cannot be used as a private capsule.

Deterministic preview now admits scalar text conversion and fixed-width left padding with an optional single ASCII fill. The planner still checks receiver locality, argument literals, allocation bounds and module bindings.

Variable lineage retains named Route impacts within composition outputs and stops unproven propagation to consumers. The query remains plan-local. OpenLineage serialization, row execution and telemetry are unchanged.

The plan-local variable query now traces upstream control dependencies through compiled Route conditions inside compositions. OpenLineage wire output and execution remain unchanged.

Added variable control dependencies for Cull partition and output order keys and recovered removal predicate controls inside compositions. The control set leaves field value dependencies separate.

Variable lineage now separates aggregate grouping and filter decisions from field values through composition outputs. The compiler retains the typed program alongside extracted accumulator slots. OpenLineage serialization is unchanged.

## Distinct keys and analytic windows

Configuration variables that feed deduplication keys now appear as step
controls. An implicit same-input window records grouping and ordering
controls. Window attribution remains incomplete, including named lookups.

## Preview and lineage isolation

The CLI integration test uses its existing lineage dependency with the
planner debugger feature to check authored provenance before and after
preview selection. The lineage manifest adds no feature or dependency.

## 2026-12-22 — Replay a target from captured inputs

Edit verification now evaluates the original target against retained predecessor events and checks the entire transcript before evaluating the edited target. Earlier evaluators run only on initial capture or explicit full-path verification. Tests count dispatches and distinguish an earlier boundary, the edited step, its dependent and an independent branch.

The debugger feature exposes InspectInput on single-source previews. A trusted host may separately authorize inspection of one original snapshot input on a visible terminal. The executor selects matching origins before display limits, preserves all visible descendants, and applies existing masking. Ordinary inspection still hides intermediate and routed source ordinals.

The gated preview facade can project all authorized source ordinals on a single-source cut, including through Route and Transform ancestors. The inspector reads existing origins without adding retained state or changing execution, lineage or telemetry.

The gated debugger resolves ordered input arms and checks a complete virtual source set against one shared budget. Binding records consumes caller-provided frame scratch and retains only borrowed snapshots and plan metadata. It emits no telemetry or lineage and opens no pipeline resources.

- Added debugger-only finite multi-source capture, ordered verification and edited replay over immutable inputs. Live and preview joins share the same key extractors and probe kernel. Driving record associations require separate host authorization.

- Multi-input preview outputs share the debugger transcript consumer's arbitrated spill path. Baseline and edited output pages share a budget. Verification computes a digest without retaining a second set of results.

- Gated multi-input preview exposes compiled driving arms and source-scoped inspection before display pagination, including multiple descendants per input.

- Debugger-only multi-input captures support named Route outputs in one bounded stream and enforce terminal-specific display grants.

- Added gated MultiCapture::inspect_parents for source and ordinal evidence from emitted first and all join matches. Existing inspection responses and negotiation remain unchanged.

- Reshape's internal debugger evaluator carries optional trigger sequence evidence through stable sorting and synthesis. Private frame tests cover all three audit stamps, identical inputs and rolled-back children. Public replay eligibility is unchanged.

- Added private driving-event links to multi-input debugger frames and verified typed Reshape trigger evidence across forced spill. Display grants and public response shapes are unchanged.

- Added private ordered batch collection for Reshape with sealed per-key pages and stable trigger links across spill. Public selection remains closed.

- Reused bound evaluators and sort keys within a private Reshape batch. Added estimates for restoration and rule caches, refusal tests for simultaneous charges, and a repeatable pressure profile varying group skew and cardinality.

- Shared the Cull decision aggregate constructor and within-group sorting with private debugger batches. Restricted the private path to direct count thresholds and preserved both output memberships and parent events.

- Qualified private grouped selection from compiled edges and retained replay across a threshold edit. Isolated audit stamps by terminal, role and grant. Bounded registration fan-out for partition pages while retaining individual spill seals.

- Exposed `Preview::partition_inputs` under the existing executor debugger build feature for complete, deterministic virtual partitions. Ordinary record and multi-input selection retain their original limits.

- Bounded grouped debugger spill to one anonymous file per operator dispatch. Each partition keeps independent ordering and verification. Shared disk charges include extent headers and remain live until the last stream closes.

- Kept downstream debugger recapture and draft replay in the paused result’s resource pool with one absolute deadline. Tested refusal at each step and continued access to prior authorized results.

- Added `Boundary::field_membership` under the plan debugger feature. Hosts supply an authorized field and the exact output of a unary boundary. Open, unbound, hidden and ambiguous names remain inconclusive. This query inspects compiled rows only and leaves retained event disclosure unchanged.

With the debugger feature enabled, bound compositions retain signature and per-operator digests for nested record replay. An eligible target-only edit may reuse its input. Changes to enclosing contracts and upstream semantics require recapture. Full plan identity continues to include the bound bodies.

Debugger builds expose an optional bounded Reshape trigger map beside the live authorized display. The mapping checks incoming frame identity and typed audit evidence. Existing display serialization and production operators are unchanged.

The optional debugger projects stage-local input ranks for authorized direct Reshape and Cull histories with up to eight driver events across the outputs. The existing spool scan supplies the evidence. See the preview replay guide for grant and completeness rules.

## Grouped debugger memory checks

Reshape and Cull in the finite preview now call the shared hard-limit check during grouping and evaluation. The retained replay fixture measures distinct input shapes with real process sampling enabled and checks that replay preserves the original output. See the performance notes for invocation and measurement scope.

- Added isolated debugger library probes under bench-alloc for nested frame restoration, retained evaluator caches, mutation and synthesis, sorting and Cull. See the performance notes for the serial invocation and measurement limits.

- Source columns accept optional typed profiling roles. Channel patches preserve role provenance and stage headers accept field_roles. Debugger builds retain sparse role declarations for nested calls and resolve them by full authored address. The host must authorize projected names. No record or runtime telemetry fields were added.

- Grouped debugger partitions now start with a compact page for short frames and can use one intermediate page for small overflows. Reclaim releases each page by its actual allocation size. Ordinary capture pages retain the same allocation size on 64-bit hosts.

- Sealed debugger batches now check spill capacity before moving a read cursor. When quota prevents a replay, the previous join and downstream output remain available. Spill accounting distinguishes reserved capacity from bytes written.

- The optional preview API can inspect the ordered input to a captured single-input operator. The retained session keeps one optional forwarded port index. Inspection streams the existing authenticated frames through the bounded display projection. No operator executes and no additional record collection, lineage edge or execution span is created.

- Opt-in multi-input preview retention moves sealed producer streams into the original capture at final consumption. Aliases share the same pages. The shared ledger charges handles and spool metadata, and existing page reclamation and spill limits continue through release. Projection adds no operator, row routing, lineage change or execution lifecycle. Ordinary captures and replay results retain output only.

### Retain typed transform outcomes for authorized inspection

Private debugger frames now use version 2. A rejection carries a fixed category derived from the typed evaluation error alongside its private message. Reusing earlier stages preserves that category. Selection::inspect_outcomes permits a host that separately authorized causes and source associations to request a bounded transform display. Rejected events stay restricted. Ordinary readers omit reasons. The feature remains optional and offline.

### Compare unchanged retained targets

The optional debugger exposes Selection::compare for a fresh comparison at a pause point even when only a later stage changed. Cut::comparison_fragment permits Unchanged and EditedTarget with the same after-phase record, limits, layout and dependency checks. Cut::replay_fragment and Selection::replay still require EditedTarget. Both paths authenticate the original, reproduce all target outcomes, then dispatch the candidate using the retained inputs and original lease. Comparing a target does not qualify any downstream execution.

### Preserve finite multi-source transform outcomes

The optional debugger accounts for filtered and rejected transform inputs in the execution digest and event and byte budgets. Only a selected target retains these outcomes for inspection. Intermediate streams and retained ingress contain emitted records only. Under continue, a rejection stores the classified reason with an empty diagnostic. Fail-fast still ends capture. MultiCapture::inspect_outcomes requires host authorization for reasons and parent identities. Other inspection methods retain their row-only contract. MultiCapture::is_group_target distinguishes compiled Reshape and Cull targets from transforms when the same field grants cover several stages.

### Route rejection evidence

The debugger feature exposes Selection::inspect_route_failures and MultiCapture::inspect_route_failures for whole-route captures after evaluation. Hosts must separately authorize failure reasons and driver identities across the route. The projection carries a closed reason and one-based driving input, plus source name for merged inputs. It omits terminal, lookup, cells and diagnostic text. The private zero port of a rejection never establishes destination membership. Under continue, failed multi-source route decisions consume the same digest and event and byte budgets as other outcomes and never enter a consumer stream. Fail-fast still aborts the capture.

### Bounded transcript restoration

The optional debugger counts entries and value atoms during frame validation. Borrowed iterators carry remaining counts so restoring a retained input can check schema width and the combined field and private variable budget before allocating a row. Counts include containers and map keys. The serialized format is unchanged.

### Exact lookup events in a retained join

The optional debugger advances private frames to version 3. A matched Combine row retains both source identities and both immediate parent positions, including when the build side contains multiple emissions from the same source row. The display version stays unchanged. An explicitly authorized retained join can link complete original input and output pages by position. Raw sequences never enter the display. This concerns observed debug events only. Compiled field lineage, production outcomes and telemetry are unchanged.

### Named Combine debugger inputs

With the debugger feature, direct Combine inputs can be selected by compiled alias, including inside repeated composition calls. Changing the alias order invalidates the earlier observation. The before-stage sample still requires every input. The optional metadata does not extend the executor's supported replay scopes.

### Invocation-scoped debugger batches

Nested joins and concatenations can consume bounded virtual inputs through compiled caller bindings. Retained input pages respect port visibility. Changing a binding, a crossed schema or the selected invocation invalidates reuse. Tests compare repeated calls with ordinary execution and exercise edits against the same retained inputs.

### Finite batch discovery

The optional preview facade distinguishes available batch operations from the classes a selection requires. Compiled setup checks join locality before input binding. Hosts can request root sources without matching executor operators. The current frame requirement is version 3.

### Completion counters and driver destinations

The gated preview facade exposes private whole-batch accounting independently of per-driver Route and Cull output presence. Both read the sealed target under the original access and storage limits. Storage accounting and display counts keep their existing meanings.

### Per-driver Combine decisions

The finite debugger offers `BatchCapability::JoinStops` for hosts authorized to inspect a driver across all participating inputs. Successful capture separates skipped misses, filtered matches and filtered null-filled misses. Existing capture methods and stored frames remain compatible.

### Inline CXL filter lineage

Plan consumers can request inline filter columns independently of Route, Cull and Combine WHERE predicates. OpenLineage now identifies Transform and Combine filter influences, including through local variables. Closure parameters no longer create a dependency on an unrelated source column of the same name.

### Pre-aggregation filter influence

The plan query and OpenLineage now include the columns controlling which rows enter an aggregate. Filter reads include local substitutions and the exporter also traces declared envelope fields.

### Variable lineage between nested calls

Variable lineage follows a unique first declared output between nested composition calls when every binding from that producer is bare. Named or mixed references with a missing producer port remain incomplete.

### Inspect unmatched driver events

RetainedJoinMisses reports the original driver position and whether Combine skipped the input, filtered the null-filled row or emitted it. It uses existing private inspection storage and leaves ordinary execution and lineage unchanged.

### Streaming Sources and delivered-row counts

A Source with one reader now streams into a Sink, a strict Aggregate or a hash Combine's driver side instead of filling a node buffer. It stays materialized when several nodes read it, when a window is rooted on it, when its reader reads `$source.count`, or when it is an `auto_widen` Source other than CSV or fixed-width feeding a CSV Sink with `include_unmapped`, whose header is the union of every record's columns. A Source that fails partway therefore leaves the rows it had read in the failed run's retained attempt; the run still publishes nothing. When an earlier row also fails in the reader, the run reports that failure and its exit code rather than the Source's, as Source → Transform → Sink already did. Writers gather small records into writes of up to 8 KiB, and a record counts as written once its bytes reach the destination. A streamed Aggregate dead-letters a group that fails to finalize under `continue`, as the materialized one does. Measurements are in the performance notes.

### A composition call is a planned reader of its output

The call that collects a composition's output has no edge in the body's plan. It is now counted beside the readers inside, so the output step may be read there too, may be either port of a Cull, and may be a range join whose rows stay on disk. A body with several output ports is not counted this way while only the first carries rows (#1315).

Steps behind an Aggregate that the correlation commit runs again get every column of it, unless all of them are Transforms and Sinks: only those name the columns they read (`propagate_through_node_for_body` in `clinker-plan/src/plan/deferred_region.rs`). A step without a schema check reads a missing column as null, so leaving one out can change rows without an error.
