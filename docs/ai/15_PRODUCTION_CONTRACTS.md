# AI Onboarding: Production Contracts

Verified against the current working tree and the locked Phase 1 context on
2026-08-07.

Purpose: provide the canonical status-aware index for Clinker's production
contracts. Current source, manifests, tests, and examples remain authoritative
for **observed behavior**. The locked targets below are implementation inputs for
their owning phases; their presence here does not mean that behavior has landed.

## How to read this register

Every row separates three facts that must not be collapsed:

- **Observed now** describes the current implementation or repository state.
- **Locked target** records the decision later work must implement.
- **Owner** identifies the phase that must make and verify that change.

The status vocabulary is intentionally small:

- `implemented` — current evidence matches the locked contract.
- `partially-implemented` — part of the boundary exists, but a material gap remains.
- `locked-not-implemented` — Phase 1 selected the target, but current behavior differs.
- `deferred` — the contract explicitly assigns implementation outside the current scope.
- `external-mutable` — the authoritative state is outside the repository and must be refreshed.

Every contract table uses the same ten columns. An Owner names at least one
`Phase N` or versioned `vN` boundary. Evidence names a multiword source or test
surface, a repository validation command, or one or more backticked
repository-relative locators. Each locator names an existing file or directory
and contains no parent traversal; backticks used for code or command typography
do not waive those rules. Last verified is always `YYYY-MM-DD`.

Compatibility describes the migration posture, not Rust visibility. A `pub`
symbol is reachable, but it is a supported integration API only when this
register classifies it that way.

## Requirement and audience index

| Requirement | Primary audience | Decision coverage | Downstream owner |
|---|---|---|---|
| CONT-01 | Maintainers and runtime integrators | D-01 through D-11 | Phase 5 / PERF-01 |
| CONT-02 | Pipeline and composition authors | D-12 through D-16 and D-43 | AUTH-01; Phase 2 / CORR-06 for overlay validation |
| CONT-03 | Tool integrators | D-17 and D-22 | AUTH-02; Phase 2 for the parser-bypass repair |
| CONT-04 | Rust library consumers | D-18 and D-19 | D-18 and D-19 compatibility-facade work |
| CONT-05 | Contributors and dependency reviewers | D-20 through D-23 | Phases 2, 4, and 5 at the boundaries listed below |
| CONT-06 | Maintainers and document owners | D-00 through D-56 as routed from the question ledger | Phase 1 documentation reconciliation |
| CONT-07 | Maintainers and campaign coordinators | D-00 | Refreshed campaign crosswalk and maintainer-authorized external updates |
| CONT-08 | Maintainers and all downstream implementers | D-24 through D-56 | Phases 2, 3, 4, 4.1, 5, and 6 as listed below |

## Campaign authority

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-00 | Maintainers and campaign coordinators | external-mutable | The campaign is split across milestone 21 (qualification gate and programme exit) and outcome milestones 22 (correctness), 23 (windowing), 24 (memory contract), 25 (endpoints), 26 (authoring), 27 (Klinx preview), 28 (agent interface) and 29 (restart and replay, deferred past v1 parity); their prose and issue state can change independently of this checkout. | Refresh live issue and pull-request state, map every workstream to a v1 requirement and phase or an approved deferral, and treat cross-host resume and exactly-once publication as v2. | CONT-07, CONT-08 | CONT-07 campaign crosswalk; later writes require maintainer authorization | Additive local mapping; external state must be re-read before use or mutation. | GitHub milestones 21-29 live state | 2026-10-06 |

## Stored-plan execution and cache identity

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-01 | Runtime maintainers and plan consumers | implemented | Plan-taking executor entry points execute the supplied `&CompiledPlan` DAG, composition bodies, statistics, resolved source bodies, and DLQ layout directly without calling `config.compile(...)`. | Execute the supplied `CompiledPlan` artifacts directly; embedded configuration is not a second execution input. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Behavioral correction in existing APIs; compile-and-run must remain separately named. | `crates/clinker-exec/src/executor/mod.rs`; `crates/clinker-exec/tests/direct_compiled_plan.rs`; `crates/clinker-plan/src/plan/compiled.rs` | 2026-12-20 |
| D-02 | Runtime maintainers | implemented | Direct `CompiledPlan` execution no longer refreshes topology, schemas, compiled expressions, or statistics via execution-time recompilation; only runtime envelope parameters (readers, writers, run policy, memory arbitrator, spill root, shutdown token) are supplied per run. | Refresh only an enumerated runtime envelope; every semantic planning result requires replanning. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Tightening; callers may no longer rely on execution-time replanning. | `crates/clinker-exec/src/executor/mod.rs`; `crates/clinker-exec/tests/direct_compiled_plan.rs` | 2026-12-20 |
| D-03 | Cache and planner maintainers | locked-not-implemented | `CompiledPlan` has no complete semantic planning-input fingerprint. | Fingerprint the complete parsed and resolved semantic input closure while allowing ordinary records to change within the compiled contract. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Additive identity; a fingerprint-version change invalidates reuse. | `crates/clinker-plan/src/plan/compiled.rs` | 2026-07-29 |
| D-04 | Planner and cache maintainers | locked-not-implemented | No persistent semantic-plan comparison exists. | Hash a deterministic typed representation after canonical strict parsing and resolution; formatting-only YAML differences do not invalidate a plan. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Additive; malformed, duplicate, or ambiguous input still fails normally. | `crates/clinker-plan/src/yaml.rs`; `crates/clinker-plan/src/plan/compiled.rs` | 2026-07-29 |
| D-05 | Runtime API consumers | implemented | All `run_*plan*` and `explain_plan*` entry points execute the supplied `&CompiledPlan` directly; test-only compile-and-run helpers (`run_with_readers_writers*`) remain separately named and explicitly compile before delegating to direct execution. | Correct plan-taking APIs in place and keep any compile-and-run convenience explicit and separate. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Existing plan API semantics change to match its typed boundary; no silent compatibility alias. | `crates/clinker-exec/src/executor/mod.rs`; `crates/clinker-exec/tests/direct_compiled_plan.rs` | 2026-12-20 |
| D-06 | In-process plan consumers | implemented | `CompiledPlan` is borrowed immutably by direct execution and `explain_plan*` entry points and supports sequential no-recompile in-process reuse even after source workspace files are removed. Successive runs refresh execution and batch IDs, progress observers, cancellation, memory limits and spill accounting. | Preserve the artifact and support sequential reuse in one process; concurrent reuse is not promised. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Additive sequential guarantee; concurrency remains unspecified. | `crates/clinker-exec/src/executor/mod.rs`; `crates/clinker-exec/tests/direct_compiled_plan.rs`, `crates/clinker-exec/tests/ledger_capacity_override.rs` | 2026-12-21 |
| D-07 | Maintainers and operators | deferred | No versioned persistent compiled-plan cache exists. | Keep Phase 1's lifetime and identity rules; add persistent caching only after direct stored-plan execution is correct. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Optional additive cache; safe fallback is compilation. | `crates/clinker-plan/src/plan/compiled.rs`; repository cache search | 2026-07-29 |
| D-08 | Runtime and cache maintainers | locked-not-implemented | No persistent lookup exists before source, output, or lineage effects. | Finish identity and freshness checks before every execution side effect. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Fail-closed admission rule; no compatibility exception. | `crates/clinker-exec/src/executor/mod.rs` | 2026-07-29 |
| D-09 | Runtime and cache maintainers | locked-not-implemented | There is no cache-entry integrity or replacement path. | Treat missing, stale, incompatible, corrupt, or integrity-failing entries as safe misses and publish replacements atomically after fresh compilation. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Corrupt or old entries safe-miss instead of executing. | `crates/clinker-plan/src/plan/compiled.rs` | 2026-07-29 |
| D-10 | Planner and cache maintainers | locked-not-implemented | No dependency manifest, raw-digest fast path, semantic comparison, or compatibility envelope exists. | Use staged raw-digest then semantic comparison across the full dependency closure and version every planner and engine input that affects execution. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Cache format is versioned and invalidates conservatively. | `crates/clinker-plan/src/plan/compiled.rs`; composition planning code | 2026-07-29 |
| D-11 | Diagnostic and cache maintainers | locked-not-implemented | Compiled semantics and current source spans or provenance are not separated for cache refresh. | Separate executable semantics from source maps; until then, miss rather than return stale locations or provenance. | CONT-01, PERF-01 | Phase 5 / PERF-01 | Conservative safe miss; no stale-diagnostic compatibility promise. | `crates/clinker-plan/src/plan/compiled.rs` | 2026-07-29 |

## Composition resources and call-site surface

The typed catalog, slot/binding, overlay, identity, and rejected-call-field
syntax in this section is implemented and copyable from the user book. Runtime
credential resolution and handle activation remain future preflight work.

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-12 | Composition authors and planner maintainers | partially-implemented | The bounded registry admits strict `file` descriptors with closed capabilities, opener kind/lifetime metadata, redacted logical bindings, provenance, stable dataset identity, tests, and docs; runtime opener activation remains absent. | Use a bounded typed resource-kind registry; every kind owns schema, validation, opener, capabilities, redaction, provenance, tests, and docs; reject unknown kinds. | CONT-02, AUTH-01 | AUTH-01 | Breaking tightening of inert accepted input; unknown kinds fail closed. | `crates/clinker-plan/src/resources/mod.rs`; `crates/clinker-plan/tests/runtime_resources.rs`; `crates/clinker-lineage/tests/logical_identity.rs` | 2026-08-16 |
| D-13 | Composition authors and deployment integrators | implemented | `[catalog.resources]` holds strict secret-free descriptors; `_compose.resources_schema` declares typed slots; scalar call-site bindings select logical catalog identities and compile recursively. | Store concrete resources in a named catalog; declare typed slots in `_compose.resources_schema`; bind slots to catalog names at call sites; keep secrets out of reusable content. | CONT-02, AUTH-01 | AUTH-01 | New typed surface replaces inert fields; no untyped compatibility payload. | `crates/clinker-plan/src/config/composition/resource.rs`; `crates/clinker-plan/src/plan/bind_schema/mod.rs`; `crates/clinker-plan/tests/runtime_resources.rs` | 2026-08-16 |
| D-14 | Channel, group, and provenance maintainers | implemented | Group, channel-wide, and per-target `resources:` leaves rebind declared slots under existing precedence/fixed rules; compiled bodies retain all attempts and the winner, while credential selectors and sealed/internal slots fail closed. | Permit overlays to rebind slots to catalog names under precedence and fixed-lock rules; reject unknown slots or names and preserve both attempted and winning bindings. | CONT-02, AUTH-01 | AUTH-01 | Additive typed overlay behavior with fail-closed validation. | `crates/clinker-channel/src/resolve.rs`; `crates/clinker-channel/tests/resource_rebinding.rs`; `crates/clinker-plan/src/plan/composition_body.rs` | 2026-08-16 |
| D-15 | Security, planner, and runtime maintainers | partially-implemented | Planning validates descriptor kind/capabilities, logical bindings, semantic identity, and secret-free provenance. Credential references, preflight credential resolution, run-local handles, and failure-path handle closure are not implemented. | Validate non-secret semantics in planning; store only secret-safe references; resolve credentials and run-local handles during preflight before effects; close all handles on failure. | CONT-02, AUTH-01 | AUTH-01 | Fail-closed and secret-safe; no secret values or live handles in plans. | `crates/clinker-plan/src/plan/bind_schema/mod.rs`; `crates/clinker-plan/src/plan/composition_body.rs`; `crates/clinker-plan/tests/runtime_resources.rs` | 2026-08-16 |
| D-16 | Composition authors | implemented | Ordinary call-site `outputs` and `alias` are consumed only to emit source-located E377 and cannot enter `PipelineNode::Composition`; `_compose.outputs`, composition node names, and overlay `add.alias` remain distinct accepted surfaces. | Reject ordinary call-site `outputs` and `alias`; keep `_compose.outputs`, the composition node name, and the distinct overlay insertion alias. | CONT-02, AUTH-01 | AUTH-01 | Breaking rejection of successful no-ops; distinct overlay alias remains compatible. | `crates/clinker-plan/tests/runtime_resources.rs`; `crates/clinker-core-types/tests/registry_no_orphan_codes.rs`; `crates/clinker/tests/diagnostics_cli.rs`; `docs/explain/E377.md` | 2026-08-16 |

## Validation authority and Rust API compatibility

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-17 | Tool integrators and pipeline authors | partially-implemented | `clinker-plan` compiles executable plans; `clinker-schema` emits advisory warnings, skips some inputs, and uses bounded heuristic discovery and field extraction. | Make `clinker-plan` the sole admission authority; reuse canonical parsing and shared semantics for authoritative schema checks and label advisory coverage analyzed, partial, skipped, or failed. | CONT-03, AUTH-02 | AUTH-02 | Tightens claims, not accepted YAML; advisory findings never become admission by reachability. | `crates/clinker-plan/src/yaml.rs`; `crates/clinker-schema/src/validate.rs`; `crates/clinker-schema/src/discovery.rs` | 2026-07-29 |
| D-18 | Rust library consumers | locked-not-implemented | Crate and module visibility expose a mixture of supported, internal, and test-oriented items without a structural compatibility facade. | Curate root re-exports, visibility, feature gates, and publication boundaries for supported integration API, workspace-internal exposed API, test support, and deprecated cleanup debt. | CONT-04 | CONT-04 compatibility-facade work | Breaking a supported facade requires a decision and migration note even before 1.0. | crate roots and module re-exports listed under D-19 | 2026-07-29 |
| D-19 | Rust library consumers and crate maintainers | partially-implemented | All seeded symbols are reachable at the paths listed below, but reachability does not carry one uniform support promise. | Apply exactly one class: `clinker_record::{FieldResolver, HashMapResolver, WindowContext}` supported integration API; `cxl::resolve::HashMapResolver` deprecated route; `cxl::resolve::test_double` cleanup debt; `cxl::typecheck::{Row, RowTail, TailVarId, ColumnLookup, QualifiedField}` workspace-internal compiler representation; `clinker_plan::config::{RouteConfig, RouteBranch}` cleanup debt. | CONT-04 | CONT-04 compatibility-facade work | Supported root types require migration notes; deprecated and debt paths may be removed through bounded cleanup. | `crates/clinker-record/src/lib.rs`; `crates/cxl/src/resolve/mod.rs`; `crates/cxl/src/typecheck/mod.rs`; `crates/clinker-plan/src/config/mod.rs` | 2026-07-29 |

### Opt-in preview integration under D-18 and D-19

The supported Rust entry point for finite preview is `clinker_exec::preview` with the `debugger` feature. The public negotiation constants, versions, capabilities, budget, cancellation, access, program discovery, selection, private capsule, inspection, summary and typed errors documented there form the host contract. Re-exported configuration, record and planner types are supported for the operations in that contract. Their unrelated methods and the underlying executor debugger modules acquire no additional compatibility guarantee.

The current tuple requires protocol 1, display 1, capsule 3 and frame 3. Hosts that used earlier frame layouts must explicitly update their version requirement and recapture. The original eight `Capability` variants remain unchanged. The additive, non-exhaustive `BatchCapability` vocabulary, `BATCH_CAPABILITIES`, `MultiSelection::required_capabilities` and the planner's `CompiledPlan::debug_batch_setup` source and partition queries cover finite batch discovery. Hosts must check each required class and treat unrecognized classes as unavailable. Internal steps and operator layouts remain outside the host contract. Skew fails before session creation. Handles are process-local and bound to their original negotiation. Breaking this surface requires a maintainer decision and migration note. No persistent capsule import, network endpoint or concurrent session guarantee is included. The broader crate visibility work in D-18 remains open.

With the debugger feature, `MultiCapture::summary` and `MultiCapture::observed_terminals` are separate, additive facade operations. Check `CompletionSummary` or `DriverDestinations` as appropriate. The private `MultiSummary` and `BatchOperation` types cover only committed execution accounting. They grant no display permission, durable export or replay authority. The caller must already have permission for the whole capture to obtain totals. Driver destinations require permission for every output association of the specified driver.

The optional `BatchCapability::JoinStops` grants no authority on its own. A host calling `InputSet::capture_following_join` must authorize the selected source association, match multiplicity and filter outcomes across both inputs. The three counters apply to one driver at one successful target execution. They cannot identify individual parents or establish replay eligibility.

Evidence is in `crates/clinker-exec/src/preview.rs`, its executable example and `crates/clinker-exec/tests/preview.rs`.

## Approved exceptions and rejected placeholders

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-20 | Dependency and layering reviewers | implemented | `clinker-format` reaches into CXL only for logical type and document path or index vocabulary. | Keep that edge as a narrow transitional exception; parser, resolver, evaluator, planner, and other analyzer dependencies remain forbidden. | CONT-05 | CONT-05 dependency contract; neutral extraction deferred | Compatible bounded exception; extraction to a neutral lower crate may happen later. | `crates/clinker-format/src`; crate manifests | 2026-07-29 |
| D-21 | Benchmark and runtime maintainers | partially-implemented | `clinker-exec -> clinker-bench-support` is optional under `bench-alloc` and absent from the default graph, but current allocation measurements are not trusted end to end. | Keep only repaired feature-gated instrumentation with forwarding, allocator identity, plausible nonzero measurements, and distortion documentation. | CONT-05, PERF-07 | Phase 5 / PERF-07 | Default and release graphs remain unchanged; measurement schemas may break while untrusted. | `crates/clinker-exec/Cargo.toml`; benchmark feature graph | 2026-07-29 |
| D-22 | Test and parser maintainers | implemented | All production and test callers outside `crates/clinker-plan/src/yaml.rs` (and the standalone `tools/release-policy/src/yaml.rs` helper) route YAML parsing through `clinker_plan::yaml::from_str`; `.github/workflows/ci.yml` enforces this via the `Check YAML chokepoint (D-22)` gate. | Use `clinker_plan::yaml` outside parser-specific tests and add a static regression gate; tests receive no bypass. | CONT-03, CONT-05 | Phase 2 parser-boundary repair; Phase 6 / EVID-03 qualification | Tightening of tests only; production YAML authority remains unchanged. | `crates/clinker-exec/tests/composition_binding_test.rs`; `crates/clinker-plan/src/yaml.rs`; `.github/workflows/ci.yml` | 2026-12-21 |
| D-23 | Dependency reviewers | implemented | Workspace Tokio has been removed (pure-Rust synchronous core with no async runtime in `Cargo.toml` or workspace crates); `tools/dependency-policy` audits dependency declarations across the workspace graph. | Remove source-unused declarations after auditing source, build scripts, generated code, features, tests, and supported API exposure; reinstate only for an approved implementation. | CONT-05 | CONT-05 bounded dependency cleanup | Dependency cleanup is reversible, but adding runtime coupling still requires approval. | `Cargo.toml`; `tools/dependency-policy`; crate manifests and source search | 2026-12-21 |
| D-24 | Pipeline authors | locked-not-implemented | `pipeline.date_locale`, `pipeline.log_rules`, and `pipeline.include_provenance` are parsed without complete production behavior; `write_meta: true` is the current output-provenance spelling. | Reject the three inert fields with source-located paste-ready corrections until real behavior exists; telemetry follows D-34 through D-40. | CONT-08, CORR-05 | Phase 2 / CORR-05 | Breaking rejection of successful no-ops; `write_meta` remains the current compatible surface. | pipeline config and executor logging code | 2026-07-29 |

## Orchestrator and per-attempt publication

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-25 | Operators and orchestrator integrators | implemented | Clinker remains a finite synchronous CLI and now exposes an opt-in orchestrator-neutral machine contract; the external scheduler still owns schedules, retries, deadlines, heartbeats, and process cancellation delivery. | Keep orchestration external: a Temporal Activity launches the process and owns schedules, retries, timeouts, heartbeats, and cancellation delivery; embed no SDK or daemon. | CONT-08, ORCH-01, ORCH-02 | Phase 3 / ORCH-01 and ORCH-02 | Additive machine contract; finite synchronous architecture is preserved. | `crates/clinker/src/machine.rs`; `docs/user/src/ops/orchestrator-contract.md`; `crates/clinker/tests/machine_protocol_cli.rs` | 2026-08-06 |
| D-26 | Orchestrator integrators | implemented | The direct-process conformance suite keeps bounded stdout/stderr drains live, delivers real Linux SIGTERM, starts a distinct grace interval, forces exactly once only after expiry, reaps before joining drains, reconciles terminal/status/artifact truth, and proves a fresh-process retry with a new execution identity. The contract remains adapter-neutral; concrete SDK packaging is external to the Clinker binary. | Validate an orchestrator-neutral protocol with a Temporal adapter for events, identities, cancellation, progress, plan pinning, failure classes, correlation, and per-attempt integrity. | CONT-08, ORCH-01, ORCH-02, ORCH-03 | Phase 3 / ORCH-01 through ORCH-03 | Additive; no cross-attempt exactly-once or resume promise. | `docs/user/src/ops/orchestrator-contract.md`; `crates/clinker/tests/support/process.rs`; `crates/clinker/tests/machine_supervision.rs` | 2026-08-07 |
| D-27 | Operators and workflow authors | deferred | A retry can rerun from scratch and current temporary state is attempt-local. | Keep cross-host resume, cross-attempt deduplication, and exactly-once commit in v2; caller policy and destination semantics own application deduplication. | CONT-08 | v2 / RST-01 through RST-03 | Explicit non-guarantee; adding it later requires durable identity and fencing design. | `docs/user/src/ops/orchestrator-contract.md`; current runtime staging | 2026-07-29 |
| D-28 | Operators and sink maintainers | locked-not-implemented | Current outputs do not uniformly implement one documented per-artifact publish-after-complete protocol across all normal, fan-out, DLQ, and sidecar paths. | Publish each final artifact only after it is individually complete; sets are not atomic and the terminal result is authoritative. | CONT-08, ORCH-03 | Phase 3 / ORCH-03 | Stronger fail-closed publication; multi-artifact atomicity remains explicitly unsupported. | executor output and DLQ paths | 2026-07-29 |
| D-29 | CLI and orchestrator integrators | implemented | `--machine ndjson-v1` reserves stdout for a promptly flushed schema-1 lifecycle stream with bounded publication-inventory chunks and exactly one terminal; admission rejects conflicting stdout modes. | In explicit machine mode, reserve stdout for promptly flushed started, throttled-progress, and exactly one terminal event; send human output to stderr and reject stdout conflicts. | CONT-08, ORCH-01 | Phase 3 / ORCH-01 | Additive opt-in protocol; event schema is versioned. | `crates/clinker/src/machine.rs`; `crates/clinker/src/main.rs`; `crates/clinker/tests/machine_protocol_cli.rs` | 2026-08-06 |
| D-30 | Orchestrator and identity consumers | implemented | Every schema-1 event carries the caller `batch_id`, a fresh non-overridable UUIDv7 `execution_id`, and pending, resolved semantic-fingerprint, or unavailable plan identity; retry tests prove a fresh process and execution identity. | Carry caller-provided `batch_id`, non-overridable fresh UUIDv7 `execution_id`, and plan fingerprint on every event; adapter identities remain adapter context. | CONT-08, ORCH-01 | Phase 3 / ORCH-01 | Additive identities; neither Clinker identifier claims idempotency. | `crates/clinker/src/machine.rs`; `crates/clinker-plan/src/plan/semantic_identity.rs`; `crates/clinker/tests/machine_protocol_cli.rs`; `crates/clinker/tests/machine_supervision.rs` | 2026-08-06 |
| D-31 | Orchestrator integrators | implemented | Schema-1 failed terminals serialize the shared stable code, broad category, sanitized message, and tri-state retry advice; completed-with-DLQ and cancellation remain distinct and direct-process tests require matching terminal and process status. | Terminal failures carry stable code, broad category, sanitized message, and tri-state retry advice; cancellation and DLQ partial success remain distinct. | CONT-08, ORCH-02 | Phase 3 / ORCH-02 | Versioned machine surface; ordinary standalone exit codes remain supported while machine consumers require terminal/status reconciliation. | `crates/clinker/src/machine.rs`; `crates/clinker-core-types/src/failure.rs`; `crates/clinker/tests/machine_protocol_cli.rs`; `crates/clinker/tests/machine_supervision.rs` | 2026-08-06 |
| D-32 | Operators and adapter authors | implemented | Machine mode emits bounded transition snapshots plus coalesced periodic progress with monotonic event sequence, logical identities, advisory counts, and truncation flags; the adapter contract keeps scheduler heartbeats independent. Counts are a non-decreasing `records_read` with no total — a streaming source establishes no record cardinality until its last row — plus two independent denominators: `bytes_read`/`bytes_total`, counted inside `ReopenableSource`'s single open funnel so every format is covered without any reader implementing or delegating anything, and `files_done`/`files_total`, enumerated before the read. `bytes_total` is `null` when a size cannot be read and when any reader takes a second pass (the json/xml envelope pre-scan), whose bytes cross the counter twice; `files_total` is `null` when any source is not a file set. No percentage is emitted. | Emit transition and at-most-once-per-second advisory snapshots with monotonic sequence and logical IDs, never record data, secrets, or physical paths; adapters heartbeat independently. | CONT-08, ORCH-02 | Phase 3 / ORCH-02 | Additive advisory surface; not an audit log or resume cursor. | `crates/clinker-exec/src/progress.rs`; `crates/clinker-format/src/source.rs`; `crates/clinker/src/machine.rs`; `crates/clinker/tests/machine_protocol_cli.rs`; `docs/user/src/ops/orchestrator-contract.md` | 2026-08-14 |
| D-33 | Operators and runtime maintainers | partially-implemented | A real-SIGTERM cooperative test proves cancellation before publication, exit 130, a matching cancelled terminal, retained failed-attempt evidence, and unchanged prior finals; the forced path remains incomplete and also leaves prior finals unchanged. The repository does not yet prove the whole signal, bounded in-flight drain, staging-preservation, and publication-gate contract across every production path. | On SIGINT or SIGTERM, stop new work, drain bounded in-flight work, preserve staging, emit cancellation when possible, leave final paths unchanged, and exit 130; publish only after success. | CONT-08, ORCH-02, ORCH-03 | Phase 3 / ORCH-02 and ORCH-03 | Stronger fail-closed behavior; uncontrolled crash during promotion may expose a complete subset. | `crates/clinker/tests/machine_supervision.rs`; `crates/clinker/tests/support/process.rs`; CLI signal handling and executor output paths | 2026-08-07 |

## Logging, telemetry, and lineage

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-34 | Operators and observability maintainers | implemented | Operational logs, metrics, traces, and OpenLineage now use finite drop-or-coalesce paths with independent capacities, deadlines, workers, and typed outcomes; the fault matrix proves those outcomes cannot change ETL, publication, machine, or retained-attempt truth. Guaranteed events remain ordinary outputs. | Keep operational observability bounded and best effort; delivery cannot fail or stall ETL; guaranteed business or compliance events remain ordinary outputs; machine control remains separate. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Tightened operational contract; no lossless observability promise. | `crates/clinker-exec/src/telemetry.rs`; `crates/clinker-lineage/src/delivery.rs`; `crates/clinker/tests/observability_isolation.rs` | 2026-08-07 |
| D-35 | Deployment and telemetry integrators | implemented | One secret-free workspace origin is admitted to an opaque network-owned HTTPS endpoint proof and three fixed OTLP routes; a finite synchronous worker enforces queue, request, retry, response, and flush bounds without an async runtime. Credential-free delivery sends no headers; referenced auth remains the AUTH-01 capability. | Allow one deployment-configured OTLP/HTTP destination with bounded queue and deadlines; a Collector owns fan-out, auth, translation, retry, and filtering; add no async runtime. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Additive optional integration; vendor-specific routing stays outside Clinker. Optional in the literal sense since 2026-08-13: `otlp` is a default-on Cargo feature of the `clinker` crate, and a build without it links no exporter, reserves no telemetry arena, and refuses an `observability.otlp` block at config validation. | `crates/clinker-net/src/otlp.rs`; `crates/clinker-net/src/otlp/delivery.rs`; `crates/clinker/src/observability/export.rs`; `crates/clinker/src/capability.rs`; `crates/clinker-net/tests/otlp_http.rs` | 2026-08-13 |
| D-36 | Deployment and pipeline authors | partially-implemented | Deployment-owned sampling, rate, field privacy, endpoint, and explicit auth intent are outside pipeline semantics and the semantic fingerprint; `pipeline.log_rules` is rejected and retired `log_rule` is not revived. Header-free HTTPS is production-reachable, but resolving a referenced credential handle at preflight remains D-13/D-15 and AUTH-01 work. | Keep routing, credentials, sampling, filtering, and redaction outside pipeline semantics and the plan fingerprint; resolve secrets at preflight; do not revive `log_rules`. | CONT-08, ORCH-04 | Phase 3 / ORCH-04; AUTH-01 for referenced credentials | Breaking rejection of inert pipeline policy; deployment policy is additive. | `crates/clinker-plan/src/config/observability.rs`; `crates/clinker-plan/src/config/pipeline/mod.rs`; `crates/clinker-plan/src/config/transform.rs`; `crates/clinker/src/observability.rs` | 2026-08-07 |
| D-37 | Pipeline authors and telemetry maintainers | implemented | Stable named transform events require static messages and explicit cadence; requested fields remain typed until exact deployment authorization. The real buffered and fused executor paths emit before, after, per-record, on-error, metric, and span facts through production dispatch. | Emit stable named structured diagnostic events with static messages; requested fields need deployment authorization; require explicit `every`, remove `log_rule`, and wire production dispatch before support. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Tightens a weakly wired author surface; no implicit per-record logging. | `crates/clinker-plan/src/config/transform.rs`; `crates/clinker-exec/src/log_dispatch.rs`; `crates/clinker-exec/src/executor/transform_dispatch.rs` | 2026-08-07 |
| D-38 | Security and telemetry maintainers | implemented | Exact event-field policy authorizes allow, hash, or replace before arena admission and bounded rendering; denied fields never enter request bodies, OpenLineage, counters, diagnostics, or machine records, and only aggregate loss counters leave the arena. | Allow, hash, or replace each exact event-field pair by deployment policy; redact and limit before every queue, renderer, or exporter; report aggregate counters only. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Fail-closed privacy tightening; Collector filtering is only defense in depth. | `crates/clinker-exec/src/telemetry.rs`; `crates/clinker-exec/tests/observability_isolation.rs`; `crates/clinker/tests/observability_isolation.rs` | 2026-08-07 |
| D-39 | Memory and telemetry maintainers | implemented | One preallocated arena has disjoint ordinary and high-severity lanes plus independently coalesced fixed metrics; direct capped serialization, drop-newest admission, and finite retry/flush paths add no telemetry spill, disk spool, unbounded allocation, or ETL blocking. | Reserve fixed baseline bytes; filter before serialization; bound and drop or coalesce without blocking ETL, spilling, disk spooling, or unbounded retry; report aggregate loss counters. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Additive bounded facility; exact capacities remain measurement-driven. | `crates/clinker-exec/src/telemetry.rs`; `crates/clinker-exec/tests/observability_isolation.rs` | 2026-08-07 |
| D-40 | Operators and security reviewers | implemented | Strict policy, URI, TLS, credential-intent, capacity, and cross-bound validation fails before sources, outputs, workers, or network effects. After admission, every partial, rejection, transport, shutdown, flush, lineage sink, and deadline outcome is typed and non-authoritative. Referenced auth fails before exporter effects until AUTH-01 supplies the applicator. | Reject malformed, insecure, unresolved-secret, or impossible-resource config before effects; isolate every later network, auth, timeout, rejection, retry, or flush failure from ETL outcome. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Fail-closed admission plus non-fatal delivery; no reachability probe at admission. | `crates/clinker-plan/tests/observability_config.rs`; `crates/clinker-net/tests/otlp_http.rs`; `crates/clinker/tests/observability_isolation.rs` | 2026-08-07 |
| D-41 | Lineage and telemetry integrators | implemented | One CLI-owned immutable lifecycle source supplies exact batch ID, execution ID, semantic fingerprint, and terminal facts to machine, OTLP, and OpenLineage consumers. OpenLineage NDJSON and its bounded worker remain separate from the telemetry arena, fixed OTLP routes, worker, deadlines, and outcomes. | Keep OpenLineage separate from OTLP logs; permit NDJSON and at most one HTTP endpoint; correlate independent bounded signals by batch, execution, and plan identity. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Preserves current lineage shape while adding correlation and bounded delivery. | `crates/clinker/src/lifecycle.rs`; `crates/clinker-lineage/src/delivery.rs`; `crates/clinker/tests/lineage_cli.rs` | 2026-08-07 |
| D-42 | Lineage consumers and resource authors | implemented | External lineage requires canonical datasource or exact catalog namespace/name identity before effects. Stable collection names retain authorized concrete input/output subsets and aliases in standard subset and symlinks facets; no worker, temporary, attempt, drive, or hash fallback exists. Path identity is confined to explicit `local_diagnostic_paths`. | Use independently reconstructible canonical datasource identity or require explicit catalog identity; never infer identity from worker paths, temporary directories, drive letters, names, attempts, or path hashes. | CONT-08, ORCH-04 | Phase 3 / ORCH-04 | Tightening may reject lineage admission until identity is supplied; explicit local diagnostics remain optional. | `crates/clinker-lineage/src/logical_identity.rs`; `crates/clinker-lineage/src/openlineage/facet.rs`; `crates/clinker/tests/lineage_cli.rs` | 2026-08-07 |

### Phase 3 runtime-invariant decision (SECU-03)

SECU-03 is a Phase 3 STATE decision, not a numbered Phase 1 production
contract. All twelve production-reachable specialized dispatcher boundaries
return `DispatchMismatch` with `runtime.invariant.dispatch_mismatch`,
`FailureCategory::InternalInvariant`, and `RetryAdvice::PolicyRequired` before
mutable operator or publication effects. The payload is limited to fixed
dispatcher/kind tags and bounded logical node identity; the finite-attempt
matrix proves cleanup, unchanged intended finals, and retained manifest and
quarantine evidence. Internal algorithm assertions, including locally proven
Output invariants, remain assertions.

### Phase 3 shared failure dependency decision

The Phase 3 D-41 dependency decision is narrower than Phase 1 D-41 above. It
approves only the normal edges `clinker-net -> clinker-core-types` and
`clinker-lineage -> clinker-core-types`, and only consumer use of
`FailureClassification`, `FailureCategory`, and `RetryAdvice`. It adds no
re-export, feature, serialization policy, package, identity, or other shared
type.

## Maintained surfaces and resolution order

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-43 | Overlay and composition authors | partially-implemented | Overlay precedence, parameter folding, and a post-compile E113 guard exist, but complete validation of winning and losing layers after scoped symbol resolution is not guaranteed. | Resolve structural overlays first, then validate every key and value in every layer before folding or compilation, with source-located diagnostics and complete provenance. | CONT-02, CONT-08, CORR-06, AUTH-01 | Phase 2 / CORR-06 and AUTH-01 | Tightening of ambiguous or invalid input; post-compile E113 remains defense in depth. | channel and composition planning code | 2026-07-29 |
| D-44 | Composition authors and documentation maintainers | implemented | All five committed composition fragments use `_compose` plus `nodes`; a recursive exact-set inventory loads each fragment through the production loader and executes deterministic cases through the real CLI with exact-byte checks. | Keep every executable example on the current surface with no compatibility parser; require one exact case for every recursively discovered fragment and reject empty, missing, extra, duplicate, or path-escaping inventory entries. | CONT-08, AUTH-04 | AUTH-04 | One-way example migration; retired syntax stays rejected. | `examples/pipelines/compositions`; `crates/clinker/tests/composition_examples.rs` | 2026-09-01 |
| D-45 | CLI users and maintainers | partially-implemented | Visible flags parse, but some are inert, weakly typed, permissive, or insufficiently conflict-validated. | Wire, document, type, conflict-check, and behavior-test every accepted flag; remove unsupported options or retain nonzero tombstones with paste-ready replacements. | CONT-08, AUTH-05 | AUTH-05 | Breaking removal or rejection of successful no-ops; working flags remain supported. | `crates/clinker/src/main.rs`; CLI tests and reference | 2026-07-29 |
| D-46 | Runtime and result consumers | locked-not-implemented | Successful-record identity can collapse equal row ordinals from different sources and is not carried as a typed source-plus-ordinal identity through every path. | Use `SourceRowId { source: PlanNodeId, ordinal: u64 }`, monotonic per source across files, through stream, buffer, spill, fan-out, correlation, DLQ, and sinks; count fan-out once. | CONT-08, CORR-02 | Phase 2 / CORR-02 | Internal correction; attempt-local identity is not an idempotency key. | executor record identity and count paths | 2026-07-29 |
| D-47 | Benchmark, cache, and report consumers | partially-implemented | Benchmark cases, generated inputs, caches, and result JSON exist without one complete versioned identity, integrity, and compatibility envelope. | Separate stable machine IDs from display labels, version serialized codes and report schema, record exact generation and platform identity, safe-miss corrupt data, and compare only compatible envelopes. | CONT-08, PERF-07 | Phase 5 / PERF-07 | Versioned tooling contract; breaking identity, type, or unit changes bump the major. | benchmark support, generation manifests, and report code | 2026-07-29 |
| D-48 | CLI users and diagnostic maintainers | partially-implemented | A diagnostic registry and explanation pages exist, but emission, catalog, lookup, docs, metadata, and representative tests are not one enforced inventory. | Drive every visible compile, runtime, warning, and machine code plus `clinker explain --list` from one catalog; reserve retired codes forever and enforce parity in CI. | CONT-08, AUTH-07 | AUTH-07 | Additive catalog authority; retired identifiers are never reused. | `crates/clinker-core-types/src/diagnostic.rs`; `docs/explain` | 2026-07-29 |
| D-49 | Format authors and pipeline authors | partially-implemented | CSV has locally qualified UTF-8 and true ISO-8859-1 input/output across supported single-schema and multi-record paths, with semantic charset identity, admitted decoding and operation preparation. Exact-byte CLI tests cover supported routes and explicit rejections. JSON/XML now use finite prepared output and strict UTF-8 physical-file boundaries, with literal CLI/runtime bytes and failure counts. Remaining-format integration and the complete input/output matrix remain unfinished; AUTH-06 is partial. | Decode once and encode once with no guessing or lossy fallback; enforce the locked CSV, X12, EDIFACT, JSON, fixed-width, SWIFT, HL7, and XML matrix; include charset in plan identity. | CONT-08, AUTH-06 | AUTH-06 | Tightening may reject previously guessed or lossy input; broader codecs remain future work. | `crates/clinker-format/tests/encoding_contract.rs`; `crates/clinker-exec/tests/encoding_runtime_contract.rs`; `crates/clinker/tests`; `docs/engine/src/sink-internals.md` | 2026-09-16 |
| D-50 | Documentation readers and language users | partially-implemented | The `cxl` crate and tool name are stable, but documents do not consistently expand or characterize the acronym. | Expand first use as Clinker Expression Language and describe it as a per-record ETL expression language, not SQL; avoid alternate expansions and “CXL language.” | CONT-08 | CONT-08 documentation governance | Documentation-only and reversible; crate and tool names remain unchanged. | `crates/cxl`; current documentation corpus | 2026-07-29 |
| D-51 | Contributors and design reviewers | partially-implemented | AI design and pattern pages mix invariants, repeated observations, slogans, and contextual preferences. | Keep reviewed correctness, security, bounded-resource, layering, and stable-contract invariants in design rules; classify other practices as observed, preferred, or local and preserve counterexamples. | CONT-08 | CONT-08 documentation governance | Documentation classification is reversible; authoritative DAG topology remains an invariant. | `docs/ai/30_DESIGN_RULES.md`; `docs/ai/40_COMMON_PATTERNS.md` | 2026-07-29 |
| D-52 | Documentation contributors | implemented | `scripts/check-ai-docs.sh` now performs dependency-free offline structure, local-reference, fragment, contract, and ledger checks and is invoked by CI; scoped whitespace and mdBook gates remain audience-specific. | Keep the repository-owned offline gate blocking; build changed books; run scheduled cached external-link checks without making network availability a merge gate. | CONT-01, CONT-02, CONT-03, CONT-04, CONT-05, CONT-06, CONT-07, CONT-08, EVID-04 | Phase 1 gate; Phase 6 / EVID-04 qualification | Additive validation; changing rules requires fixture and CI updates. | `scripts/check-ai-docs.sh`; `.github/workflows/ci.yml` | 2026-07-29 |

## Scoped provenance, nested windows, and numeric authoring

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-53 | Provenance consumers and planner maintainers | locked-not-implemented | Configuration provenance can be keyed by authored node names and parameter names, allowing nested or sibling composition collisions. | Key by `(PlanNodeId, param_name)`, retain structured call-site paths and authored names, export versioned escaped addresses, and reject ambiguous shorthand with canonical candidates. | CONT-08, CORR-04 | Phase 2 / CORR-04 | Versioned external address migration; `PlanNodeId` alone is never durable identity. | planner provenance and composition binding code | 2026-07-29 |
| D-54 | Composition authors and runtime maintainers | partially-implemented | Analytic windows work in supported top-level shapes, while nested composition state has warning, lookup, and scope-collision gaps. | Support scope-local windows at every otherwise valid nesting depth; traverse typed body or call relationships; use body scope plus local slot; reject unsupported roots at compile time and treat missing state as an invariant error. | CONT-08, CORR-03 | Phase 2 / CORR-03 | Expands supported nesting while replacing warning or `Null` fallbacks with compile or invariant errors. | planner window analysis and executor window arenas | 2026-07-29 |
| D-55 | Pipeline authors and schema maintainers | implemented | Runtime E158 still rejects `numeric`. `clinker guess` resolves one effective base/channel/group configuration, reports every exact single- or multi-record owner, reuses runtime reader construction and parser-owned arbitrary-precision observations, and supplies deterministic bounded preview plus exhaustive check/write modes. Preview pins every selected reader to its admitted discovered length, rejecting pre-open mismatch, truncation, or growth without handing excess bytes to a format reader. Write admits only one inline literal owner in the base config, streams fixed-bounded input digests, revalidates exact config bytes, typed effective semantics, the complete manifest, input contents, and owner provenance, resolves the staged sibling and proves its semantic diff, then publishes through a stable sibling advisory lock, atomic rename, and directory fsync. All other ownership or drift shapes are patch-only. The persistent lock path coordinates cooperating writers across replacement; it is not a kernel content-conditional rename against writers that ignore advisory locking. Guess now records one fixed started metric, one mutually exclusive completed/unresolved/failed/interrupted metric, and one post-completion closed span through the existing lossy arena. Signal names and attributes contain no authored name, selector, path, format, record, evidence, count, or rendered error, and signal admission or delivery cannot change command truth. This authoring command changes no row value or route, so it emits no lineage. Its metrics use a fixed atomic array and its sole bounded span uses the preallocated arena, retaining nothing that grows with input and requiring no `MemoryConsumer`. | Keep authoring-only bounded preview and exhaustive modes; write only after conclusive exact evidence and unchanged snapshots; reuse canonical source and format paths; keep runtime schemas concrete and fail closed. | CONT-08, AUTH-03 | AUTH-03 | Additive command; never silently rewrites ambiguous, lossy, remote, generated, or non-replayable input. | `crates/clinker/src/guess.rs`; `crates/clinker-plan/src/config/canonical.rs`; `crates/clinker-channel/src/staging_copy.rs`; `crates/clinker-exec/src/telemetry.rs`; `crates/clinker/src/observability/export.rs`; `crates/clinker/tests/guess_cli.rs`; `crates/clinker-exec/tests/format_pipelines/numeric_guess_parity.rs`; `docs/user/src/ops/validation.md` | 2026-08-17 |

### AUTH-08 fixed-width repeating-group slice

Fixed-width sources and sinks now admit one explicit bounded positional group:
`Column.fields` describes an occurrence, `occurs.max` fixes the physical upper
bound, and an optional leading `count_field` controls cardinality without
entering the logical schema. The strict shape participates in patches,
configuration provenance, and semantic identity before the normal planner
admits it. Both format directions share checked layout resolution; the reader
retains one declared-length row and the writer validates a complete
declared-length record before its first destination write. Exact-byte tests
cover zero through maximum cardinality, padding and shifting, adjacent groups,
count disagreement, explicit first/last truncation, stable equal-value order,
malformed layouts, and destination atomicity. See
`crates/clinker-format/src/fixed_width/field.rs`,
`crates/clinker-plan/src/config/multi_value.rs`, and
`crates/clinker-format/tests/fixed_width_repeating_groups.rs`.

This closes only the positional fixed-width part of AUTH-08. Repeated-value
discovery and authoring remain separate work; this evidence must not be read as
completion of that delivery group.

## Terminal destination vocabulary

| Contract | Audience | Status | Observed now | Locked target | Requirement | Owner | Compatibility / reversibility | Evidence | Last verified |
|---|---|---|---|---|---|---|---|---|---|
| D-56 | Pipeline authors, library consumers, and endpoint implementers | implemented | The terminal node is `PipelineNode::Sink` with `SinkConfig`, Sink dispatch, canonical Sink documentation, and public YAML `type: sink`. The retired `type: output` spelling fails with source-located E376 and a paste-ready correction. | Keep only the terminal destination concept named Sink. Preserve composition and node output ports, artifacts and paths, serialization formats, stdout, command and machine output, writer results, and OpenLineage output datasets. | CONT-08, AUTH-09 | AUTH-09, wholly before endpoint expansion | One-way breaking YAML and serialized-plan migration; retired variants safe-miss and no compatibility alias is accepted. | `crates/clinker-plan/src/config/pipeline_node.rs`; `crates/clinker-plan/src/config/sink.rs`; `crates/clinker-exec/src/executor/sink_dispatch.rs`; `crates/clinker/tests/sink_surface.rs`; current examples and docs | 2026-08-17 |

## Decoded allocation ownership

**Status: implemented for core ownership, CSV and native JSON/XML;
broader admission remains partial.** The maintainer approved this
AUTH-06 design on 2026-09-15, including the necessary MEM-01/MEM-02/MEM-03
accounting subset. Shared strings can outlive their original Record through
clones, projections and nested values. A reservation beside a Record or
source event does not establish final allocation lifetime.

The implementation attaches leases to actual decoded storage through final
backing destruction and retains release-capable ledger state for escaped
values without retaining the run. Core containers and shared schema/context
handles migrate together. Matched legacy retention charges structurally
exclude governed storage; estimates for future independent copies retain
the cost of their new allocations. The exact approved fallible shared-allocation
dependency stays behind a sealed API.

The design permits breaking Rust storage APIs and inline layout changes while
preserving logical values, serialization and existing independent clone
behavior. Existing parser intermediates and unchanged downstream copies and
reloads remain explicit legacy allowances. This does not establish whole-reader
or whole-engine allocation admission.

The [core ownership foundation #1199](https://github.com/rustpunk/clinker/issues/1199)
provides the supporting API, lifetime and accounting changes. The current
[CSV integration #1189](https://github.com/rustpunk/clinker/issues/1189) uses
admitted decoding, coercion, shared schema/document carriers and retained
header state. CSV output requires finite resources through the CLI, executor
and direct writer API. Sealed writer, factory and operation-stage owners keep
their concrete boxed backings charged through actual deallocation, including
error and unwinding. JSON/XML output now uses the same finite stage and erased
owner contracts, with admitted configuration/schema caches and borrowed native
encoding. Raw JSON/XML writer constructors are removed; direct callers use
finite encoders and prepared writers. Schema cache identities retain no schema
payload and account for legacy weak backing until deallocation. Strict UTF-8
opens reject unsupported BOMs and XML declarations per physical file; malformed
input remains a data failure during schema discovery and envelope pre-scan.
Unchanged codecs remain explicit legacy boundaries, not evidence of mandatory
admission for every format.

The approved design is no longer awaiting an implementation decision. Local
tests establish the current CSV/native behavior and ownership subset; that evidence
does not assert release qualification or complete AUTH-06. The broader
[variable-payload contract #1183](https://github.com/rustpunk/clinker/issues/1183)
and [bounded fan-in work #1044](https://github.com/rustpunk/clinker/issues/1044)
remain separate. Source and Combine can still retain whole inputs, and the
parser/copy allowances above still apply.

Source and executable evidence include `crates/clinker-record/src/field_str.rs`,
`crates/clinker-record/src/record/mod.rs`,
`crates/clinker-format/src/preparation.rs`,
`crates/clinker-format/tests/writer_preparation.rs` and the CSV format, runtime
and native CLI encoding tests. See [CSV decoding and document ownership](../engine/src/memory-arbitration.md#csv-decoding-and-document-ownership),
[sink preparation](../engine/src/sink-internals.md#csv-preparation-and-writer-ownership)
and [extension APIs](../engine/src/extension-seams.md#allocation-aware-csv-construction)
for the implemented boundaries and remaining legacy paths.

## Aggregate finalize DLQ boundary

The retained-hash/retraction aggregation path routes accumulator `finalize()`
errors to the DLQ under `error_handling.strategy: continue`
(`crates/clinker-exec/src/executor/aggregate_dispatch.rs:340-344`). The
streaming aggregation hop executes on a worker thread without direct DLQ writer
ownership, so `finalize()` errors during document close drain the hop channel
and surface as a hard error (`aggregate_dispatch.rs:1726-1741`).

## Authority and update rules

- Update **Observed now** only after checking the current source, tests,
  manifests, examples, or generated artifacts named in Evidence.
- Update a **Locked target** only through an explicit contract decision; do not
  infer one from public reachability or repeated code patterns.
- Keep user and engine documentation implementation-first. Link here for target
  deltas rather than copying locked-but-unimplemented YAML as usable syntax.
- Reserve `docs/ai/80_OPEN_QUESTIONS.md` for unresolved or explicitly deferred
  questions. Resolved production contracts stay indexed here with stable D IDs.
