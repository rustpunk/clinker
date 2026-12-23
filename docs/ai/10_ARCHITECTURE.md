# AI Onboarding: Architecture

Verified against the current working tree (2026-08-07).

Purpose: Give a senior Rust engineer or AI coding agent a practical, source-backed architecture overview before changing Clinker.

## Source Evidence

Primary evidence used for this pass:

- Workspace and crate boundaries: `Cargo.toml`, `crates/*/Cargo.toml`, `docs/ai/20_CRATE_MAP.md`.
- Planning and config: `crates/clinker-plan/src/lib.rs`, `crates/clinker-plan/src/config/pipeline/`, `crates/clinker-plan/src/config/pipeline_node.rs`, `crates/clinker-plan/src/config/sink.rs`, `crates/clinker-plan/src/resources/mod.rs`, `crates/clinker-plan/src/yaml.rs`, `crates/clinker-plan/src/plan/compiled.rs`, `crates/clinker-plan/src/plan/execution/consumer_registry.rs`, `crates/clinker-plan/src/plan/execution/scheduling.rs`.
- Runtime and IO: `crates/clinker-exec/src/executor/mod.rs`, `crates/clinker-exec/src/executor/params.rs`, `crates/clinker-exec/src/executor/source_stream.rs`, `crates/clinker-exec/src/executor/sink_dispatch.rs`, `crates/clinker-exec/src/executor/stream_event.rs`, `crates/clinker-exec/src/source/mod.rs`, `crates/clinker-exec/src/source/order_barrier.rs`, `crates/clinker-exec/src/pipeline/memory.rs`, `crates/clinker-exec/src/pipeline/shutdown.rs`, `crates/clinker-exec/src/telemetry.rs`, `crates/clinker-format/src/traits.rs`, `crates/clinker-net/src/otlp.rs`.
- Data model and language: `crates/clinker-record/src/lib.rs`, `crates/clinker-record/src/record/mod.rs`, `crates/clinker-record/src/storage.rs`, `crates/clinker-record/src/value.rs`, `crates/cxl/src/lib.rs`.
- Edge surfaces: `crates/clinker/src/main.rs`, `crates/clinker/src/lifecycle.rs`, `crates/clinker/src/observability.rs`, `crates/clinker-lineage/src/logical_identity.rs`, `crates/clinker-lineage/src/delivery.rs`, `crates/clinker-channel/src/lib.rs`, `crates/clinker-channel/src/discovery.rs`, `crates/clinker-channel/src/group.rs`, `crates/clinker-channel/src/resolve.rs`, `crates/clinker-schema/src/lib.rs`, `examples/pipelines/customer_etl.yaml`.
- Tests and CI: `crates/clinker-exec/tests/*`, `crates/clinker-plan/src/plan/tests/*`, `crates/clinker-format/tests/*`, `crates/clinker-net/tests/*`, `crates/clinker-channel/tests/*`, `crates/clinker/tests/machine_supervision.rs`, `crates/clinker/tests/observability_isolation.rs`, `.github/workflows/ci.yml`.

Locked production targets, their current implementation status, compatibility
posture, and downstream owners are indexed in the
[production-contract register](15_PRODUCTION_CONTRACTS.md). This architecture
page remains implementation-first: a locked target is not evidence that the
current binary implements it.

## What Clinker Is

Verified facts:

- Clinker is a Rust workspace with 15 active members. The main executable is `crates/clinker`; the standalone CXL tool is `crates/cxl-cli`; lower layers are split into records, CXL, format, planning, execution, channel, network, schema, lineage, scenario, and benchmark support crates.
- Pipelines are YAML documents using a unified top-level `nodes:` list. `PipelineConfig` has `nodes: Vec<Spanned<PipelineNode>>`, and comments say legacy top-level `inputs:` / `outputs:` / `transformations:` are rejected by serde.
- The executable workload is finite batch-style pipeline execution. `RecordSource::next_record` is explicitly finite by contract, `clinker-net` describes REST as a finite-pull source with `max_pages` / `max_records`, and `PipelineExecutor` says no async runtime is required.
- CXL is the per-record expression language layer. The `cxl` crate exposes parser, resolver, typechecker, analyzer, aggregate extraction, and evaluator modules; plan and exec compile and evaluate CXL-bearing nodes.
- Clinker is not currently an editor application in this repository. Tooling-facing surfaces appear to be data/API outputs such as `ExplainFormat::Json`, `CompiledPlan::provenance`, `CompiledPlan::bound_schemas`, OpenLineage NDJSON from `clinker-lineage`, and `clinker-schema`.

Current description:

- Clinker is a bounded-memory, single-process DAG executor for finite ETL jobs, with YAML configuration, CXL expression programs, streaming readers/writers, and an explicit plan/runtime boundary. Locked production wording and target deltas are tracked in the [production-contract register](15_PRODUCTION_CONTRACTS.md).

## Major Subsystems

Verified facts:

- **Record model:** `clinker-record` owns `Value`, `Record`, `Schema`, `RecordStorage`, `RecordView`, provenance, document context, grouping keys, counters, and accumulator state. `Record` stores positional `OwnedValues` with a `SharedStorage<Schema>` handle.
- **Expression engine:** `cxl` owns AST, lexing/parsing, module evaluation, resolution, typechecking, static analysis, aggregate planning, and runtime evaluation. Public symbols used downstream include `Parser`, `resolve_program`, `type_check`, `ProgramEvaluator`, and aggregate extraction/planning APIs.
- **Format layer:** `clinker-format` owns streaming `FormatReader` / `FormatWriter` traits plus CSV, JSON/NDJSON, XML, fixed-width, HL7, X12, EDIFACT, SWIFT, multi-record, envelope, document index, source reopening, writer counting, and splitting modules.
- **Planning layer:** `clinker-plan` parses YAML, validates topology and paths, resolves schemas and the workspace catalog, enumerates every CXL-bearing field through `PipelineNode::visit_cxl_fields`, admits and typechecks the bounded transitive module/declaration closure, lowers unified nodes into `ExecutionPlanDag`, and returns `CompiledPlan`. After all structural rewrites, the finalized DAG retains a `CompiledConsumerRegistry` keyed by `ProducerPortKey` and an immutable `ExecutionOrderContract` containing typed source orders, edge/consumer requirements, terminal promises, and physical-writer boundaries. Each compiled Sink also retains the exact output-facing names derived from reachable `multiple: true` schema columns after Sink mapping and exclusion; CSV/XML writers reject arrays outside that set. `CompiledPlan::cxl_modules()` retains the parsed registry needed by execution. Its workspace observability config owns only strict secret-free raw endpoint/auth intent and numeric telemetry/lineage bounds; it does not parse a URI or hold network-auth state.
- **Runtime layer:** `clinker-exec` owns `PipelineExecutor`, executor dispatch arms, the unified `SourceAttemptEvent` stream and `AttemptPopulationDelta` accounting, `SourceRowId`, per-physical-file source-order verification/repair, shared-port replay, node buffers, streaming handoff, DLQ, metrics, memory arbitration, spill handling, joins/combines, aggregation, merge, reshape, cull, envelope, ordered physical-writer boundaries, output, and shutdown. It also owns the fixed-memory producers for real logs, metrics, and traces; it does not own OTLP transport.
- **Network source and OTLP layer:** `clinker-net` exposes finite REST sources plus the sole structured `http::Uri` admission/normalization boundary for one OTLP origin. The crate is split by whether a piece needs an HTTP client: endpoint admission and the public OTLP vocabulary compile unconditionally, while the request loops and the `rest` reader live behind its `transport` feature, which is what carries the `ureq` and `rustls-graviola` edges. `clinker-net` installs the graviola crypto provider on each agent it builds rather than through rustls's process-global default. Its admitted proof has private fields, derives only `/v1/logs`, `/v1/metrics`, and `/v1/traces`, and feeds finite synchronous transport with a post-admission borrowed authentication applicator.
- **Channel/deployment layer:** `clinker-channel` owns catalog-backed channel target discovery, explicit group target sets, selector/forced-group admission, typed overlay resolution, dotted paths, and source staging copies. Every applied layer is canonicalized and contained beneath its admitted root; parsing and identity hashing consume one bounded buffer from the same open file. `CompiledPlan::channel_identity()` records the complete ordered pipeline/group/channel/per-target layer stack, not merely a channel name or one overlay hash.
- **Schema workspace layer:** `clinker-schema` parses `.schema.yaml`, discovers schema files, builds `SchemaIndex`, and validates pipeline schema references.
- **Authoring lineage** uses `clinker_lineage::variable_lineage` on the selected compiled plan. It keeps lexical pipeline-variable reads separate from possible field and step impacts. Recompute when selection or draft changes and honor the incomplete-node set. Reshape guards control rule selection and conditional assignments contribute possible field values. Both authoring and OpenLineage column mapping use the unique Envelope body input. The variable query checks original consumer references and ordered output maps before forwarding the first distinct composition output to a plain input.
- **Lineage layer:** `clinker-lineage` walks a `CompiledPlan` to compute OpenLineage column-level lineage (DIRECT value derivation plus dataset-level INDIRECT influence, traced through composition bodies), owns canonical/catalog collection identity with standard subset and symlinks facets, and emits run events as NDJSON. Cull and Reshape share partition and order attribution, resolving keys to upstream columns as INDIRECT grouping and sorting influences. External delivery has its own capped nonblocking queue, sink-owned worker, deadline, counters, and typed outcome; explicit `local_diagnostic_paths` remains a synchronous local-only compatibility mode.
- **CLI layer:** `crates/clinker/src/main.rs` exposes `run`, `guess`, `metrics`, `attempts`, `explain`, `channels`, `refactor`, and `config` commands through Clap and calls into plan/exec/channel/net/format/lineage code. At the observability edge it composes the admitted endpoint with plan-owned bounds before effects, owns one immutable `RunLifecycleFacts` source, and keeps OTLP and lineage workers and outcomes separate.
- **Benchmark/test layer:** `clinker-bench-support` and `clinker-benchmarks` own generators, cached data, benchmark runners, and optional allocation instrumentation.

## Data Flow

Verified end-to-end shape:

1. A user-facing pipeline YAML looks like `examples/pipelines/customer_etl.yaml`: `pipeline:` metadata, a `nodes:` list with `type: source`, `type: transform`, `type: sink`, and optional `error_handling:`.
2. Config loading goes through `clinker-plan`. `load_config` / `load_config_with_vars` parse YAML into `PipelineConfig`, and `clinker_plan::yaml::from_str` is the parser chokepoint over `serde-saphyr` with a 32 MiB input cap and depth/node/alias budgets.
3. `PipelineNode` deserialization is hand-written around the `type:` discriminator. It intentionally preserves per-node spans and per-variant `deny_unknown_fields` behavior.
4. `PipelineConfig::compile_topology_only` checks duplicate names, self-loops, general cycles, undeclared input references, path validation, dotted-name restrictions, and log directive sanity.
5. `PipelineConfig::compile` / `compile_with_diagnostics` use the variant-exhaustive `PipelineNode::visit_cxl_fields` traversal to find direct CXL roots, load only their admitted bounded module/declaration closure, bind schemas, typecheck CXL, lower nodes to `PlanNode`, and apply all structural rewrites. The finalized `ExecutionPlanDag` freezes its complete producer-port consumer registry and ordering/writer contract before `CompiledPlan` is returned.
6. Source inputs enter runtime as `SourceInput::Files(Vec<FileSlot>)` or `SourceInput::Records(Box<dyn RecordSource>)`. File transports reach `RecordSource` through a blanket impl for `Box<dyn FormatReader>`; REST uses `build_rest_source`.
7. Source ingest runs per declared source, resolves schemas with `schema(&mut self)`, calls finite `next_record`, assigns an attempt-local monotonic `SourceRowId`, attaches document/provenance context, and emits both successful records and recoverable type failures through one bounded `SourceAttemptEvent` stream. `AttemptPopulationDelta` carries the same attempt population into success, DLQ, and accounting paths. A retained `CompiledSourceOrder` supplies stable source identity, typed key positions/types, event shape, and unsorted policy to the memory-arbitrated barrier; the barrier verifies or stably repairs each physical file before release and never asserts global order across files.
8. Runtime dispatch walks the plan DAG, executing `PlanNode` variants through focused dispatch modules such as `transform_dispatch`, `aggregate_dispatch`, `combine_dispatch`, `route_dispatch`, `merge_dispatch`, `reshape_dispatch`, `cull_dispatch`, `envelope_dispatch`, and `sink_dispatch`. Fan-out consults the planning-owned `CompiledConsumerRegistry`; a shared producer port is materialized once and replayed independently to every compiled consumer, including spill-backed replay when memory pressure requires it.
9. Records are schema-indexed. Transform and aggregate CXL programs use typechecked artifacts from planning; runtime writes only fields already present in the widened output schema.
10. Sinks consume `FormatWriter` implementations through the planning-owned `PhysicalWriterBoundary`. `OrderedWriterBoundary` performs terminal sorting with the shared `MemoryArbitrator`, `SortBuffer`, and `SortedRunMerger`, preserves the authored keys as the whole ordering guarantee, and owns finish/error/temporary-spill cleanup. Writers may also provide envelope begin/end document hooks, byte counting, splitting, and metrics.
11. Dead-lettered rows stream at failure time through the caller-supplied `DlqSink` (`WriterRegistry.dlq_sink`), each encoded under its bucket's plan-time header; the CLI supplies `StagedDlqSink`, which writes staged files published with the run. A dead letter with a destination and no sink fails the run. `ExecutionReport` returns counters, DLQ counts (per source, and per stage, category and bucket in `DlqReport`), execution summary, peak RSS, CPU/IO totals, stage metrics, watermarks, rollback cursors, per-source counts, spill totals, streaming charge peaks, and interrupted status.

Important nuance:

- Public executor APIs take `&CompiledPlan`, and `PipelineExecutor::run_plan_with_readers_writers` executes the plan's stored `dag()`, `composition_bodies()`, `statistics()`, `dlq_layout()`, and `cxl_modules()` directly via `run_admitted_plan_with_readers_writers` without calling `PipelineConfig::compile` again. Admitted module source files are not reopened.

### Execution correctness authority map

The compile/runtime division is deliberate: planning proves and freezes
author-authored meaning; execution consumes those proofs while enforcing finite,
bounded operation.

| Surface | Planning authority retained by `CompiledPlan` | Runtime enforcement | Invariant |
|---|---|---|---|
| CXL in any node variant | `PipelineNode::visit_cxl_fields`, typed direct roots, bounded module/declaration closure, parsed `CompiledModuleRegistry` | Evaluator registry built from retained modules; admitted files are not reopened | No hidden CXL-bearing field or runtime filesystem admission |
| Channel/group overlays | Catalog target admission plus complete ordered `ChannelIdentity::layers` with exact-byte hashes | The resolved config enters the ordinary compile/run boundary | Every layer is contained, parsed, and identified from the same single-open buffer |
| DAG fan-out | `CompiledConsumerRegistry` keyed by `(PlanNodeId, producer port)` after structural rewrites | One shared resident or spill-backed replay source supplies independent consumers | No node-kind heuristic may omit a consumer or make one consumer drain another |
| Source typing, fan-out, and ordering | `CompiledSourceOrder`, typed key positions/types, per-file scope, unsorted policy, and the typed `max_output_rows_per_input` source config | Lazy JSON/XML mixed-radix cursors, structured N+1 source rejection, unified attempt stream, population accounting, and `SourceFileOrderBarrier` | Fan-out retains no output product; records and recoverable failures share one attempt order; separate files never imply a global sort |
| Downstream and terminal order | Edge requirements, output promises, and `PhysicalWriterBoundary` in `ExecutionOrderContract` | Strategy assertions and `OrderedWriterBoundary` using shared sort/spill machinery | Authored fields are the entire order key; no hidden source-identity tie-breaker |

These enforcement paths remain under the one run-scoped `MemoryArbitrator`.
Source repair, shared-port replay, and writer sorting can spill and merge, but do
not create private memory budgets, native helpers, async runtimes, or a second
ordering implementation.

Allocation ownership is core vocabulary in
`clinker_record::owned_storage`. Its finite allocation capability is separate
from format preparation's temporary-storage capability; executor providers
admit both through the existing run ledger. Governed text and containers carry
their own leases through aliases, detached values and consuming iteration.
They reserve complete backing layouts before allocation and release only after
physical destruction. Legacy copies retain their existing allocation policy.
Release state can outlive a closed run without retaining its admission or
telemetry capability. See [allocation-owned record storage](../engine/src/memory-arbitration.md#allocation-owned-record-storage)
for ownership and accounting boundaries; the production-contract register
tracks the remaining decoder integration.

CSV, JSON, XML, fixed-width and SWIFT writers use finite prepared output:
each complete operation is validated and sealed before destination delivery,
and encoder state commits only after successful delivery and stage cleanup.
Fixed-width retains every committed truncation warning under allocation
ownership; SWIFT retains the first successful record's document trailer.
Preparation failure leaves committed state unchanged; failed delivery can
leave an accepted prefix and poisons continuation without a drop-time retry.
Direct callers use the admitted encoders and `PreparedWriter`, with explicit
finite `WriterResources`; raw fixed-width and SWIFT writer APIs are retired.
See [physical-text ownership](../engine/src/memory-arbitration.md#physical-text-configuration-truncation-tallies-and-trailers)
and [prepared storage](../engine/src/storage-internals.md#prepared-output-storage).

Fixed-width input validates selected UTF-8 cells at physical byte offsets,
leaving ignored ranges undecoded. SWIFT preserves continuation bytes and
discards partial fields and service blocks on terminal initialization failure.
These reader corrections do not admit their existing materialization or parser
allocations. EDIFACT, X12 and HL7 still use legacy writer paths; the all-format
encoding and allocation contract (AUTH-06) remains partial.

### Current execution path and locked target

The current execution path consumes the supplied `CompiledPlan` directly:

```text
PipelineConfig::compile -> CompiledPlan
                             |
PipelineExecutor::run_plan_with_readers_writers(&CompiledPlan)
                             |
          run_admitted_plan_with_readers_writers
                             |
  stored plan.dag() / composition_bodies() / statistics() / dlq_layout()
                             |
                          dispatch
```

The supplied `CompiledPlan` is the execution boundary: direct in-process
execution of its stored DAG, composition bodies, schemas, compiled artifacts,
and statistics (with sequential reuse) has landed under D-01, D-02, D-05, and
D-06. Persistent on-disk compiled-plan caching (D-07 through D-11) remains
deferred to Phase 5 / PERF-01. See
[stored-plan execution and cache identity](15_PRODUCTION_CONTRACTS.md#stored-plan-execution-and-cache-identity).

### Current terminal node

The terminal writer is authored only as `type: sink`, deserializes to
`PipelineNode::Sink` with `SinkConfig` from `config/sink.rs`, lowers to
`PlanNode::Sink`, and runs through `executor/sink_dispatch.rs`. The retired
`type: output` spelling is rejected with E376 and the paste-ready correction
`type: sink`. Output-port maps, produced artifacts and paths, serialization
formats, stdout, command and machine output, writer results, and OpenLineage
output datasets remain valid output vocabulary.

Sink work uses bounded streaming handoffs or the shared memory-arbitrated
physical-writer sort/spill boundary; it has no private unbounded accumulator.
Real synchronous, streaming, and correlation-deferred work units record the
closed `Sink*` metric set and one complete `SpanName::Sink` outcome without
making telemetry admission part of execution. Lineage handles
`PlanNode::Sink` explicitly, retaining direct mapping edges and indirect
filter/order influence while publishing the terminal role as an OpenLineage
output dataset. See [Sink Nodes](../user/src/nodes/sink.md), [Sink
Internals](../engine/src/sink-internals.md), and [terminal destination
vocabulary](15_PRODUCTION_CONTRACTS.md#terminal-destination-vocabulary).

## Architectural Boundaries

Verified boundaries:

- `clinker-record` and `clinker-core-types` are lower-level vocabulary crates. They should not depend on planning or execution.
- `cxl` depends on records but does not depend on plan or exec.
- `clinker-plan` sits below execution. Its crate docs say it turns YAML and CXL into a typed, validated `ExecutionPlanDag` "without depending on any runtime operator." Its public `resources` module owns workspace catalog identity, rules-root selection, bounded module loading, and `CompiledModuleRegistry`.
- `clinker-exec` consumes plan/config artifacts and owns runtime operator behavior. Executor public docs include a `compile_fail` doctest showing `&PipelineConfig` is not accepted by `run_plan_with_readers_writers`.
- `clinker-format` is the streaming IO layer. Its current dependency on `cxl` is the reviewed D-20 exception for logical types and document path/index behavior, not general permission to move expression evaluation into formats.
- `clinker-net` is not a low-level HTTP-only crate; it depends on `clinker-exec` because REST readers implement executor `RecordSource`, and it separately owns the opaque OTLP endpoint-admission proof and synchronous transport.
- The shared failure edge is deliberately exact: only `clinker-net` and
  `clinker-lineage` add normal dependencies on `clinker-core-types`, and they
  consume only `FailureClassification`, `FailureCategory`, and `RetryAdvice`.
  They do not re-export the taxonomy or move identity and serialization policy
  into the shared crate.
- `clinker-channel`, `clinker-net`, `clinker-schema`, `clinker`, and `cxl-cli` are edge/integration crates.
- Benchmark helpers must remain outside default runtime paths. The `clinker-exec -> clinker-bench-support` edge is optional and feature-gated for `bench-alloc`.

Practical guidance:

- Do not move raw YAML parsing into executor code.
- Do not let executor APIs casually accept unvalidated config when a `CompiledPlan` or typed plan artifact is the established boundary.
- Do not special-case transports inside operator dispatch. `SourceInput::Files` and `SourceInput::Records` are intentionally normalized before dispatch.
- Keep path security APIs proof-oriented. `ValidatedPath` has private internals and should remain the handoff type for trusted filesystem paths.
- Keep channel and composition overrides at declared boundaries. `clinker-channel` docs explicitly forbid mid-graph patching and sealed composition internals access.

### Optional machine process boundary

The ordinary architecture is still `clinker run <CONFIG>` as one finite
synchronous process. `--machine ndjson-v1 --batch-id <ID>` is an opt-in CLI-edge
serializer in `crates/clinker/src/machine.rs`, not a worker runtime. One owner
assigns sequence, bounds advisory progress, and emits terminal truth only after
the existing cancellation/publication decision is known.

An external parent owns concurrent bounded stdout/stderr drains, the overall
deadline, independent heartbeat, platform process-tree policy, fresh-process
retry, and direct-child reaping. Cancellation delivers the real platform
graceful signal while both drains remain active, waits a distinct bounded grace
interval, forces once only after expiry, reaps the direct child, and only then
joins the drains. It accepts success only when the supported terminal, actual
process status, and current-attempt artifact truth reconcile. Progress is not a
heartbeat or resume cursor, and individually atomic artifacts do not imply
set-wide atomic publication. The Linux direct-child proof covers cooperative
SIGTERM and uncooperative forced fallback; process groups and descendants
remain adapter-owned and outside that proof. The executable contract is
covered by `crates/clinker/tests/machine_protocol_cli.rs` and
`crates/clinker/tests/machine_supervision.rs`.

### Optional observability and lineage boundary

Deployment observability is disabled when the workspace policy is absent. The
enabled capability crosses a single chain: `clinker-plan` retains exact raw
secret-free endpoint/auth intent and finite bounds; `clinker-net` alone admits
and normalizes the endpoint into its opaque proof; the CLI composes that proof
with the bounds before source, output, worker, or network effects; and
`clinker-exec` supplies the real log, metric, and trace producers. There is no
second URI parser or admitted-endpoint type.

Credential-free HTTPS with no headers is production-reachable. A
provider-neutral referenced mode is accepted as secret-free intent but fails
before exporter effects until D-13/D-15 and AUTH-01 supply the run-local
credential handle and applicator. That later applicator cannot change the
admitted origin or fixed signal routes.

Machine, OTLP, and OpenLineage correlation copies batch ID, execution ID,
semantic plan fingerprint, and terminal facts from one CLI-owned immutable
lifecycle source. OTLP and OpenLineage retain independent capacities,
deadlines, workers, counters, and typed outcomes. Privacy policy is applied
before telemetry queue admission; optional delivery outcomes never redefine
output/DLQ bytes, process status, machine truth, publication inventory, visible
finals, or retained failed-attempt evidence.

## Public API Surfaces

The following are reachable surfaces future agents should recognize. Rust
visibility does not by itself make each one a supported integration API. Apply
the D-18/D-19 classification in
[the crate map](20_CRATE_MAP.md#rust-reachability-and-compatibility) before
making a compatibility claim or changing a re-export:

- `clinker_plan::config::PipelineConfig::{compile, compile_with_diagnostics, compile_topology_only, source_configs, sink_configs}`.
- `clinker_plan::config::{load_config, load_config_with_vars}` and `clinker_plan::yaml::{from_str, to_string, Spanned, CxlSource}`.
- `clinker_plan::plan::CompiledPlan::{dag, config, composition_bodies, statistics, body_of, provenance, provenance_mut, channel_identity, pipeline_hash, bound_schemas, schema_provenance, cxl_modules}` and planning-owned module resources under `clinker_plan::resources`.
- `clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode, PlanEdge, NodeExecutionReqs}`.
- `clinker_exec::executor::{PipelineExecutor, PipelineRunParams, ExecutionReport, WriterRegistry, SourceReaders, SourceInput, RecordSource, single_file_reader}`.
- `clinker_exec::source::{RecordSource, SourceInput}` for non-file source integration.
- `clinker_format::{FormatReader, FormatWriter, FormatError, EnvelopeConfig, EnvelopeEvent, EnvelopeFramer, ReopenableSource}`.
- `clinker_record::{Record, RecordPayload, Value, Schema, SchemaBuilder, RecordStorage, RecordView, DocumentContext, PipelineCounters}`.
- `clinker_channel::{resolve, OverlayResolution, resolve_channel_overlay, scan_channels, scan_groups, DottedPath, ChannelManifest, OverlayFile, Group, GroupTargetSet, ValidatedGroupTargets, ChannelOverlayResult, ResolvedChannelConfig, SourceStager}`.
- `clinker_net::build_rest_source`.
- `clinker_schema::{parse_schema, parse_schema_file, build_workspace_schema_index, validate_pipeline}`.
- `clinker_lineage::{column_lineage, dataset_identity, run_events, LiveRunEmitter, write_ndjson}`.
- CLI commands in `crates/clinker/src/main.rs`: `run`, `guess`, `metrics collect`, `attempts`, `explain`, `channels`, `refactor`, and `config`.

## Ownership And Lifetime Patterns

Verified patterns:

- Records own their values but share schema and document context: `Record { schema: SharedStorage<Schema>, values: OwnedValues, doc_ctx: SharedStorage<DocumentContext> }`. Shared handles preserve backing identity; their storage representation does not enter serialized data.
- `SourceRowId` lives in executor stream vocabulary because it combines a planning-owned `PlanNodeId` with an attempt-local source ordinal. It is minted once at ingest and preserved through resident/spilled handoffs, fan-out, structural carriers, DLQ/commit state, and terminal accounting; `clinker-record` does not acquire a planner dependency.
- `RecordStorage` returns borrowed `&Value` and requires `Send + Sync`, allowing zero-copy field resolution in window/evaluator paths.
- `Value::String(FieldStr)` optimizes short strings inline and longer strings through shared or unique storage hints; serialization intentionally loses the storage hint and preserves content.
- `RecordPayload` is the spill wire form. It omits schema and full document context; spill files write schema/context side tables and records carry positional values plus a document id.
- Runtime resources are grouped by ownership. `DagExecInputs<'a>` borrows config, transforms, plan, artifacts, and params; `DagExecResources` owns source receivers, writers, routes, spill dir guard, watermarks, and `Arc<MemoryArbitrator>`.
- `FormatReader::schema(&mut self)` and `RecordSource::schema(&mut self)` take `&mut self` because some readers discover schema only after peeking or querying.
- Traits passed across worker threads are `Send` but generally not `Sync` (`FormatReader`, `FormatWriter`, `RecordSource`). Each source or writer is single-thread-owned once execution starts.
- `MemoryArbitrator` is shared as `Arc<MemoryArbitrator>` with interior mutability through atomics, mutexes for cold-path maps, and an `ArcSwap` copy-on-write consumer registry.

## Async And Concurrency

Verified facts:

- The core runtime is synchronous. `PipelineExecutor` docs say it uses `std::thread` workers, bounded `crossbeam_channel`s, and a shared Rayon pool; no async runtime is required.
- Source ingestion uses one OS thread per declared source. Non-file network readers are still driven synchronously by the source ingest thread.
- CPU-heavy kernels such as sort, grace-hash, IEJoin, and sort-merge run under one run-scoped Rayon `ThreadPool`, sized by `pipeline.concurrency.threads` when configured.
- Streaming output and some streaming producer/consumer paths use bounded crossbeam channels plus `std::thread::JoinHandle`s.
- Shutdown uses per-run `ShutdownToken` values backed by `Arc<AtomicBool>`. A process-wide `ctrlc` handler broadcasts to registered live tokens through a `Weak` registry.
- Memory arbitration is concurrent but centralized. Registered consumers expose usage/pause/spill hooks; operators poll `should_spill` at chunk boundaries, every hard-limit backstop goes through the one check `MemoryArbitrator::check_hard_limit` (which reclaims on the walk before it refuses), and the resume controller un-pauses paused producers once usage falls back below the configured `resume_threshold` fraction of the budget.

Current guidance:

- Workspace dependencies carry no async runtime (`tokio` is absent); core pipeline execution and network transports are synchronous, and adding an async runtime requires architectural approval.

## Serialization, Configuration, And Resource Loading

Verified facts:

- Pipeline and composition configuration is YAML via `serde-saphyr`, routed through `clinker_plan::yaml`.
- User-facing config structs commonly use `#[serde(deny_unknown_fields)]`; `PipelineConfig`, `PipelineMeta`, `MemoryConfig`, `MetricsConfig`, and many node bodies participate in this strict config style.
- `PipelineNode` uses a custom serde visitor instead of a `serde_json::Value` intermediate to keep spans and variant-specific validation.
- `CxlSource` carries source string plus YAML span metadata for diagnostics.
- `PipelineConfig.source_hash` and `CompiledPlan.pipeline_hash` store BLAKE3 of post-env-var-interpolated YAML when loaded from file.
- `Value` implements custom serde for postcard-compatible spill encoding and textual tagged output; production JSON output uses format/executor conversion helpers rather than relying on the raw enum shape.
- File readers and writers stream through `FormatReader` / `FormatWriter`. Envelope-aware readers and writers add document hooks without buffering whole documents.
- Workspace storage configuration uses TOML (`clinker.toml` / storage config in `clinker-plan`), not the YAML parser chokepoint.
- Channels load `channel.cfg.yaml` plus one catalog-selected per-target `.channel.yaml`, content-hash their raw files with BLAKE3, and apply bounded provenance layers.
- Planning owns CXL module filesystem admission. It resolves the bounded transitive import closure into a `CompiledModuleRegistry`, records direct program roots and exports, and stores that immutable registry on `CompiledPlan`; runtime evaluation consumes the compiled registry rather than reopening admitted module files. The `cxl_module_resolution` integration gate removes those files after planning and verifies that the run still succeeds.
- Groups declare explicit pipeline/composition targets. Catalog validation produces `ValidatedGroupTargets`; selector-derived groups are restricted to the already admitted target-intersected subset, and forcing a group bypasses label selection but not target admission. Channel overlay resolution then runs per target and its resolved composition closure.
- Source staging uses `clinker-channel::SourceStager` and path matching/resource reuse logic; filesystem path validation lives in `clinker-plan::security`.

## Extension, Plugin, And Scripting Boundaries

Verified facts:

- CXL is the scripting boundary for row expressions, filters, emits, aggregates, route predicates, and related computed behavior. It is compiled/typechecked before runtime evaluation.
- Pipeline extension is by node variants in `PipelineNode` / `PlanNode` plus corresponding plan lowering, schema binding, executor dispatch, docs, examples, and tests.
- Format extension is by implementing `FormatReader` and/or `FormatWriter` and wiring it through format config and executor reader/writer construction.
- Transport extension is by implementing `RecordSource` and registering `SourceInput::Records`; REST is the current concrete non-file example.
- Composition extension is declarative through `.comp.yaml`, signatures, ports, params, resources, and bound bodies. Composition internals are sealed from channel overlays except through declared surfaces.
- Channel extension is declarative through `.channel.yaml`, explicit group target sets, `DottedPath`, config/resource overrides, and source staging. New channel behavior must preserve catalog-backed target admission and per-target composition-closure confinement.

No verified general-purpose plugin system was found in this repository. Treat "plugin" as unsupported unless maintainers identify a specific extension mechanism.

## Error Handling Strategy

Verified facts:

- Compile-time structured diagnostics live in `clinker-core-types` (`Diagnostic`, `Severity`, spans, payloads). `PipelineConfig::compile` returns `Result<CompiledPlan, Vec<Diagnostic>>`.
- Runtime and subsystem failures aggregate through `clinker_plan::error::PipelineError`, which has variants for config, schema, format, eval, compilation, I/O, spill, thread pool, multiple writer errors, internal invariant violations, accumulator failures, schema mismatch, composition, memory, combine, envelope, and other runtime cases.
- `PipelineError::Internal` is explicitly for plan-time invariant violations found at runtime and should abort regardless of `ErrorStrategy::Continue`.
- The twelve production-reachable specialized dispatcher entry boundaries
  return a bounded `DispatchMismatch` instead of unwinding. It classifies
  directly as `runtime.invariant.dispatch_mismatch`,
  `FailureCategory::InternalInvariant`, and `RetryAdvice::PolicyRequired`
  before mutable operator or publication effects. This SECU-03 boundary is a
  Phase 3 runtime-invariant decision, not a numbered production-contract row;
  locally proven internal algorithm and Sink assertions remain assertions.
- `FormatError` is `#[non_exhaustive]`, returned per record or setup operation, and wraps format-specific errors plus structural count, invalid record, schema inference, undeclared field, and unserializable map cases.
- Some runtime data failures can route to DLQ depending on error strategy; other classes always abort. Examples called out in source comments include memory budget errors, unsatisfiable memory budgets, sort-order violations, internal invariant failures, and specific envelope conflicts.
- CLI exit codes distinguish success, config/schema/CXL errors, partial DLQ completion, fatal data/eval errors, I/O/format errors, and interrupted runs.

Practical guidance:

- Prefer subsystem error enums and `PipelineError` conversions over panics in runtime paths.
- Use `PipelineError::Internal` for "should never happen after planning" cases.
- If an error should be recoverable into DLQ under `continue`, verify the relevant dispatch/commit path already handles that class.

## Testing Strategy

Verified facts:

- CI runs `cargo fmt --all --check`, two Clippy passes, `cargo test --workspace`, bench compile/smoke checks, native Windows/macOS tests, selected cross-target checks, and `cargo deny`.
- Planner tests live under `crates/clinker-plan/src/plan/tests/` and cover DAGs, CK lattice/aligned partitions, deferred regions, route ports, cull/reshape validation, doc paths, watermark validation, envelope synthesis, and explain output.
- Executor integration tests dominate runtime coverage under `crates/clinker-exec/tests/`, covering aggregates, combine strategies, channels/compositions, retraction/correlation, DLQ, memory arbitration, spill/storage, streaming, formats, document context, REST transport validation, provenance, scheduling, and user docs.
- Executor white-box tests live under `crates/clinker-exec/src/executor/tests/` for scheduling, overshoot, deferred dispatch, spill-dir behavior, aggregation internals, and multi-output.
- Format integration tests cover streaming document indexes for JSON/XML; many format pipelines are covered through executor tests.
- `cxl` has unit tests and property tests, including compiled evaluator proptests.
- Snapshot tests use `insta` for explain/diagnostic output such as `pre_lift_baselines`, cull explain, retraction explain, and state-node diagnostics.
- Benchmarks are first-class for hot paths: record ops, CXL parse/eval, format IO, executor sort/arena/window/parallel/provenance/combine/memory/spill, and end-to-end benchmark matrices.

Practical gates:

- For docs-only architecture edits, run `git diff --check`.
- For Rust behavior changes, follow `docs/ai/50_TESTING_AND_COMMANDS.md` and match tests to the touched boundary: plan/config in `clinker-plan`, runtime in `clinker-exec`, format in `clinker-format`, language in `cxl`, channels in `clinker-channel`, CLI in `clinker`.

## Architectural Invariants

These are supported by current code structure or source comments:

- Pipelines compile before they execute. Planning/config validation belongs in `clinker-plan`; runtime operator execution belongs in `clinker-exec`.
- Executor public entry points should consume `CompiledPlan`, not raw YAML config.
- The runtime is finite and synchronous. Do not introduce unbounded streams, daemon/service loops, distributed execution, or async-runtime assumptions without architecture review.
- All declared source transports must normalize into `RecordSource` / `SourceInput` and feed the same ingest path.
- Memory arbitration is shared per run. Spill-capable operators and node buffers should poll the same `MemoryArbitrator` instead of inventing independent budget decisions.
- Records are schema-indexed. Runtime field writes should target fields already widened/bound by plan/schema compilation.
- YAML parsing goes through `clinker_plan::yaml`; span-aware config parsing and `Spanned<T>` diagnostics are load-bearing.
- User-facing config should remain strict where `deny_unknown_fields` is already established.
- Channels and compositions are explicit-boundary mechanisms. Channel overlays cannot patch arbitrary internals.
- Path trust should flow through validation/proof types such as `ValidatedPath`, not raw strings or unchecked `PathBuf`s.
- Benchmark/test support should not leak into default runtime paths.
- Public behavior changes need matching docs/examples/tests at the boundary they affect.

## Open Question Routing

Unresolved or explicitly deferred architecture questions are tracked in
`docs/ai/80_OPEN_QUESTIONS.md`. Locked decisions about the `clinker-format ->
cxl` edge, plan reuse, public API compatibility, unused Tokio declaration, and
terminal Sink migration are in the
[production-contract register](15_PRODUCTION_CONTRACTS.md); do not reopen them
as implementation-local choices. `clinker-net` layering and any genuinely new
async-runtime proposal still require source review and architecture approval.

### Debugger discovery

The optional `debugger` library feature exposes authored locations and port discovery on `CompiledPlan`. Resolve a structured selector against the supplied plan. An invocation path consists of the enclosing call names in order. The address uses the same pointer-segment codec as config provenance. The node ID and span belong to the current compilation. Port rows borrow the compiled schemas where available. The observation guard pairs the effective plan fingerprint with the ordered names of compiled multi-output ports across all scopes. This preserves first-match routing when canonical object keys sort identically. Neither discovery nor an observation identity authorizes execution, input reuse or external access. See the [debugger contract](../engine/src/preview-replay.md).

Each boundary reports a local replay requirement derived from the compiled operator, typed statements, resolved bindings, runtime phase, effect declarations, input dependencies and schema availability. Inspect all Route predicates even for a single port. Exact record scope still requires independent admission of the upstream closure and proof of complete inputs and outcomes.

The debugger-only planner cut borrows typed operators from the supplied plan. Its ordered steps describe virtual inputs and admitted dispatches. Separate typed terminals represent observation points outside the authored node namespace. Resolve synthetic composition ingress through the enclosing call bindings. Reject upstream composition dispatch until the body can be admitted as a whole. Selection cannot execute a plan.

The planner derives target and ingress fingerprints through the same canonical semantic projection as the whole plan. Record comparisons require newly admitted cuts. Compare the immutable snapshot separately. Nested targets retain the full observation guard. The executor's optional debugger admission accepts bounded preview policy only and shares scan, retained row and encoded byte limits across all virtual inputs. A charge failure is terminal. Selection and admission leave production dispatch unchanged.

The executor's debugger display projection uses caller-owned scratch space and holds no record after returning. Only authorized scalars on a visible terminal are eligible. Keep the scratch buffer private and expose just the returned JSON slice. The host must verify the record's origin. This display format has no conversion to executable replay evidence.

The debugger's direct display batch API accepts one host-owned snapshot per distinct visible terminal in compiled order. Each read, including an end check, consumes allowance. A cap can leave coverage partial even when all available rows fit. The manifest and complete JSON lines are checksummed together. This borrowed view requires no runtime retention or spill, and cannot be used as an executable transcript.

The optional executor debugger forwards the record feature for a borrowed scoped-variable iterator. Private event frames project record and punctuation semantics independently of spill payloads. Scratch slots are caller-owned. The decoder validates the complete frame before exposing borrowed views. Frame integrity and artifact authorization are separate checks.

Private debugger frames can be staged on the walk thread under the run arbitrator. The `$debugger` output staging consumer charges each linked page before allocation and reserves live spill bytes before writing. The walk can reclaim unread pages during a drain. Keep the single-pass reader inside the run. Its verified digest conveys no authority to replay or retain data beyond the run.

The optional executor ingress API reads one authorized virtual snapshot directly before an admitted target. It stages unframed rows under the run consumer and returns evidence only after a charged EOF probe. The host validates the supplied schema, ordering and origin. Keep the stream private and scoped to the run. Input traversal alone cannot attest to a target's behavior.

The opt-in debugger session consumes verified direct ingress before run teardown and keeps a single anonymous file under a host-reserved byte and time lease. The run consumer drains before the handle is returned. Only fixed metadata survives in memory. The host authenticates scope, reserves aggregate quota, supplies private scratch space and sweeps idle handles. Treat visit callbacks as provisional until successful return. This path performs no target execution and grants no replay authority.

The planner's private record cut walks typed expressions to collect required static reads, including hidden route branches and pre-dispatch target reads. Resolve effective overrides first, then declared defaults and null for missing values, following the runtime evaluator. Display selections collect no static inputs. The executor seals typed static bindings into ingress version 2. Keep them out of telemetry, lineage and browser responses. Older ingress evidence requires recapture.

The debugger's private outcome recorder groups a direct virtual input frame and the supplied terminal outcomes by sequence and source ordinal. All event frames share the same admission and run consumer. Compiled schemas and ordered port counts survive even for empty branches. A charged EOF and completed groups are prerequisites for session handoff. This validates the producer's supplied observations only. Dispatch fidelity and authorization to replay require independent proof.

A debugger session keeps a fixed-size binding to the scoped source and snapshot revision from its verified manifest. Input comparison re-encodes host rows against the original parentless frames using two caller-budgeted slots. Whole observation comparison verifies both private files and includes the original budgets, manifest, seal and ordered outcomes. These tests of identity are separate from plan eligibility, production execution and replay authorization.

Production and debugger Route walks bind a fresh private `RouteDispatch` from the typed node. This is the common decision point for branch matching, default and error strategy. Production buffers connected successors and handles dead letters. A direct virtual cut hands every selected and hidden match to its private recorder before proceeding to the next input. The optional executor accepts only planner-admitted paths of Routes and Transforms from unframed top-level inputs here. It cannot open authored resources or evaluate arbitrary YAML. Full DAG scheduling and other operator kinds remain outside this entry point.

The fused, materialized and direct virtual Transform paths share the private `bind_transform` constructor and `evaluate_single_transform` for ordinary row evaluation. Virtual execution requires the planner’s stateless subset. It preserves the original input ordinal across fan-out and rejects a changed output layout before sealing. Keep diagnostic payloads in private capture storage.

Only an executor-issued `Execution` can create a `RetainedExecution`. The private session stores the verified stream under the original lease. Its inspection path binds fresh record cuts to the original plan, upstream, target, selector and snapshot revision. It reads the whole artifact for integrity even when only a display prefix fits. Public display bytes have no replay authority. Preserve this separation when adapting the executor to the host.

The gated executor checks a retained baseline against a fresh original cut and byte-identical virtual inputs before dispatch. A second private lease holds the new result until full observation comparison. The check returns no reusable grant and accepts no caller-provided outcome frames.

For multi-stage virtual dispatch, the executor follows a single planner-selected path. It uses an explicit stack of pending production emissions and records each stage under disjoint private port indices after the target range. Every frame keeps its source ordinal and immediate parent. Intermediate matches share the capture budget. Display inspection omits intermediate frames and source ordinals for these paths. The host budgets temporary evaluation memory for active expansions separately.

A before-stage record cut excludes the selected operator. The gated executor appends a private input terminal to the planner-provided path. Each arrival is charged and linked to the exact producing frame. Retention binds the phase for inspection and baseline verification. Generic recorder submissions are still limited to direct after-stage observations.

A debugger step or before-stage terminal borrows the compiled layouts of the composition input ports crossed from its producer, in caller-to-callee order. The executor checks those layouts with the production schema check. The full invocation selector binds inspection and baseline verification. Keep authored body readers and paths through upstream composition outputs outside this dispatch scope.

The debugger Snapshot requires an explicit terminal read result. Direct display sampling, ingress and execution share the charged read protocol. Only a successful final read can count as EOF. A failed read invalidates the entire result. Matching a retained snapshot also requires confirmed EOF.

Debugger session handoff retains private run storage counters outside the semantic digest. Sample the capture consumer at verified end of stream so late spill is accounted for. The host must authorize the entire capture before reading these totals. Baseline verification reports its fresh run independently of the retained original.

An executor-issued retained handle can reproduce the original selection without a second snapshot. Only parentless source frames are reconstructed. The decoder checks the compiled shared schema, roles and synthetic context and bounds value counts before allocation. Both paths share the production walk and the full observation comparison. Caller-owned scratch and the host’s per-input token ceiling bound reconstruction independently of frame storage.

With the optional debugger feature, `Cut::replay_fragment` admits an edited after-stage Transform or Route on a single virtual path against an independently selected original. `RetainedExecution::replay_edit` verifies the complete baseline on every request and dispatches the edited fragment from authenticated inputs with a separate run budget. It returns private evidence bound to the edited selection under the original access lifetime.

In both passes of an edit, intermediate operators supply compiled layouts only. The first pass reruns the original target and compares the complete observation. Explicit full-path verification remains separate. The transcript provides their private events and the selected terminal input. One mapping per active depth translates parent positions when output counts change. A pending row preserves the production order of Route siblings.

The optional `clinker_exec::preview` entry point composes canonical compilation, discovery and finite execution for trusted hosts. Each negotiated session binds its own programs and private capsules. Each run receives fresh memory and spill accounting. The host isolates configuration parsing and compilation, grants access, enforces deadlines and sweeps private storage.

The editor variable query validates direct Route output references against compiled branch names, including the default. The executor collects a bare terminal and cannot obtain a named Route branch directly. Preserve the valid alias impact locally and mark the immediate consumer incomplete. A missing selector also withholds local alias evidence. Preserve unavailable aliases in the output map so a neighboring port never becomes the sole fallback. A transform reading a declared branch has its own collectable result.

Nested Route conditions retain typed filter programs. The editor variable query uses them to record upstream dependencies as controls on the qualified step. Field values still follow the input columns. Missing programs, unexpected statements and direct variable accesses without verifiable source offsets leave incomplete coverage. The query emits no new read from a generated filter span.

Cull and Reshape share the variable query’s projection of grouping and output ordering keys to step controls. A composition Cull also uses PredicateSupport::CullDrop to recover original columns from extracted aggregate arguments and residual support. Top-level rules retain their own lexical slots. Neither a control key nor a rule input supplies an unrelated copied column. This is plan-time editor analysis with no change to event serialization, execution or memory arbitration.

The variable query reads aggregate group keys from compiled.group_by_fields. It scans the typed composition program before accumulator extraction to preserve filter controls, expression selectors and branch roles. Top-level CXL retains its authored offsets. A wildcard contributes no column dependency.

For single-source debugging, Selection::inspect_input requires an InputDisplay grant from a trusted host. The grant authorizes linking one snapshot ordinal to the requested terminal. Ordinary field access alone does not authorize this association. The host must check the snapshot, scope, path and port on each request. The executor scans the authenticated frames with the same cancellation and memory limits as inspection. Only the selected descendants count toward the returned prefix. No per-row index is retained.

The debugger-only Selection::inspect_with_origins projection is for hosts authorized to associate every displayed event with its input in a single virtual source. It uses the same verified transcript and output limits as inspect. A repeated ordinal does not imply a one-to-one transformation. Hosts must bind ordinals to the exact source snapshot. Ordinary inspection and filtering by one input keep their previous visibility rules.

Multi-source debug input binding starts with Preview::multi_inputs on a negotiated program. The selected top-level data ancestors define the virtual sources. Merge uses its declaration order, Combine its qualifiers and producer ports, and shared ancestors contribute their records once. Only deterministic concat Merge is admitted. Composition boundaries and ordering-only dependencies are not admitted. MultiSelection::bind checks a host grant and revision per source, EOF, exact compiled schema ownership, synthetic document context and shared source, read, row and encoded input byte limits. The host validates scalar values and file digests. InputSet borrows immutable records. The binding alone never establishes an executed baseline or grants access to output rows.

With the debugger feature, InputSet::capture evaluates a finite in-memory graph through row-local transforms, named routes, concat merges and binary hash equijoins using first or all matches. A Route target retains every dispatched event in a single bounded stream with a terminal index in its frame. MultiCapture::terminals returns the compiled output names for a fresh access check. Bind display grants to the matching terminal independently for each revision. Inspection filters the terminal and driver before display limits and verifies the entire stream. The executor shares merge canonicalization, key extraction and the probe kernel with live runs. Errors abort the preview without publication. InputSet retains borrowed sources for the lease. MultiCapture::replay first verifies an ordered baseline including branch membership, checks the same target and exact source revisions and records, and evaluates the edited graph from its inputs. It does not resume from an intermediate snapshot. Hosts must reauthorize all sources, bound retained captures and drop them on expiry. Join admission includes the process memory check. The optional driving source and input ordinal together identify the driving record only. They cannot uniquely identify a joined output or establish which lookup row matched.

MultiCapture retains target frames through the private debugger transcript consumer. It shares one memory arbitrator, walk reclaim set and spill quota across the original output, verification and edited outputs derived from it. Verification authenticates retained frames and computes a fresh digest without storing another output. Repeat reads reserve a frame slot before borrowing pages, consume the spilled prefix then resident pages in order, and verify the complete digest even for a partial display. Failed inspection clears the caller buffer. Each intermediate stream drops its grant after its last compiled reader. Private storage_report returns output page usage and shared charges. Intermediate streams use the same spillable consumer and reconstruct records one at a time from typed frames under the atom limit. The join build side moves into the live hash table with its existing reservation. The driver is read one record at a time. The in-memory hash working set still needs to fit or the preview refuses the request. Separate capture calls have separate budgets. This facility is not a portable archive.

With the debugger feature, InputSet::driving_arms traverses the compiled dependency order, excluding Combine lookup edges. These edges describe possible propagation only. MultiCapture::inspect_origin selects a validated source address and its one-based ordinal before display limits. Hosts must authorize source associations, retain the same grants and treat all matching events as a group. An absent event does not establish a drop or a matching lookup record.

MultiCapture::inspect_parents opts into direct matched lookup evidence in addition to driving origins. The live kernel passes the selected build row identity at successful first or all match emission. Only the debugger sink retains this association. An appended private Joined tag stores the two source origins inline in a checked frame with the existing byte limits and spill accounting. No separate relationship index is retained. Intermediate readers carry the driver onward and leave the lookup at the join. The older inspection methods omit lookup metadata.

Reshape shares stable ordering and rule evaluation across the live executor and a private debugger specialization. Live rows carry SourceRowId. The debugger specialization additionally carries an optional input event sequence. Only the live dispatcher handles a conflict through the DLQ. The private batch evaluator uses this specialization. Record selection still rejects Reshape. A host must opt into complete partitions.

The debugger batch meter records each immediate driving event in Position.parent. Stream reads use the decoded sequence, including after spill. Combine forwards the probe sequence across every emitted match or miss. Private frame version 3 stores the immediate build sequence in Row.lookup_parent for each direct match, alongside the lookup source and ordinal. One source row can produce several events. The probe kernel preserves the matched build index through residual and body evaluation. The optional debugger charges the sequence vector and the wider candidate slots. Ordinary execution uses a zero-sized index.

MultiCapture::retained_join_links requires permission to associate both complete original input pages and the original output. It resolves each immediate parent by sequence within its compiled arm. It returns one-based input positions in output order, with zero for a lookup miss. Each stream must contain at most 100 events. Never apply these positions to a filtered, partial, reordered or edited page. Private event sequences stay inside the worker.

The private debugger batch partitions verified input frames in first-seen key order. Each partition owns a repeatable page store. The directory reservation covers embedded page state once and adds indirect storage separately. A group reserves estimated evaluation space before reload. Only simple comparisons and literal assignments enter this path. These are estimates. Full deployment qualification still requires workload-specific measurements.

The private ordered debugger binds rule evaluators once per batch and retains resolved sort keys across groups. This relies on admission rejecting stateful expressions. The grant owned by the evaluator includes estimated closure, cache and sort storage. The collection pass reserves the maximum restored row scratch before materialization. Its grant remains live while each group reloads under its own reservation for input, sorting, mutations, synthesized rows and output. Existing page consumers own the reclaimable bytes. These extra reservations are synchronous scratch and drop on exit. The change preserves existing lineage and execution telemetry because it changes neither production dispatch nor event semantics.

Private ordered debugger batches now pass sealed groups to either Reshape or Cull. Cull uses its own production partition key conversion, decision aggregate constructor and stable comparator. It folds arrival order before sorting. A private count threshold may send all rows of a group to main or to the configured removal port. Each emission points to its immediate incoming event. A bare main reference and an explicitly named main output share a reader count. The aggregate is local to one group and shares the batch budget with the directory, scratch, active group and existing spillable pages. Missing decisions and incompatible keys fail the batch. Live routing, telemetry and plan-time lineage are unchanged. Record preview still refuses this boundary.

The debugger-only `Preview::partition_inputs` selector walks the actual compiled graph with the existing observation identity, edge, source and variable checks. Only Reshape and Cull may satisfy the specific complete-partition requirement after checking the operator subset. The `multi_inputs` selector still refuses grouped nodes. An exact terminal and field grant can expose one of the three declared, nameable Reshape audit columns on a grouped boundary only when the frame bears the matching engine role. Ordinary scalar projections continue to omit system columns.

A registration can own up to 64 partition stores. Each retains its separate walk cell, seal and cursor. All groups in a single Reshape or Cull dispatch share one lazily opened anonymous file across registrations. A 16-byte header per extent stores the next offset and payload length. Readers follow forward links and recheck the logical stream digest. The last owner unregisters the shared page consumer. Page charges are per registration. The complete file, including headers and any partial writes, remains charged until its final stream closes. This can require more live spill quota than releasing one group at a time. Ordinary retained outputs keep dedicated registrations. This avoids publishing an arbitrator registry snapshot for every key. The existing output-staging spill priority and no-backpressure policy are unchanged.

The optional debugger keeps downstream recapture within the retained batch pool. MultiCapture::capture_downstream accepts the same Program and an exact node prefix extended by unary stages. Both downstream recapture and same-target replay require unchanged input revisions and frame digests. Each output uses its own existing output-staging consumer, sharing the original reclaim set, memory and disk budgets, scope, revision and absolute expiry. The caller remains responsible for step selection and display grants.

Sealed, repeatable debugger batches reserve spill capacity for every resident page before reclaim can rewind an active cursor. A quota refusal leaves the previous capture readable. Capacity includes visited pages and excludes the prefix already on disk. Actual writes count toward lifetime spill metrics, and a failed write releases unused capacity. Cancellation or an I/O failure during transfer still invalidates the affected stream. Ordinary unsealed and shared partition streams retain their existing admission rules.

Debugger input selection for a direct Combine uses the aliases in the compiled input map only if every data edge agrees in order, producer and output port. The match happens inside the invocation before the cut follows synthetic composition inputs to caller bindings. Selecting one input narrows visible terminals. The cut still checks grants and limits across all inputs. The observation identity includes Combine alias order because the implicit driver may depend on it.

A debugger batch resolves the full authored call path and follows each compiled input binding back to its producer. `debug_batch_steps` orders those dependencies and carries the physical layout and visible row of every crossed input. The executor keys intermediate streams by plan node ID within a plan. Replay across plans compares scoped addresses, ordered arms, output ports and every crossed input contract. The consumer's row limits which fields can appear during inspection even when an authorized parent stream is wider. Use `target_arms` for terminal positions and scoped arm accessors for other consumers. An input crossing does not grant replay through arbitrary composition outputs or grouped stages.

The debugger exposes finite batch support separately from the original record capabilities. `CompiledPlan::debug_batch_setup` checks selected dependencies, including Combine expressions, before the executor admits layouts or requests rows. `MultiSelection::required_capabilities` describes capture classes only. Retention and subsequent operations are independent. Discovery uses the existing ordered steps and fixed flags. It creates no record state, changes no row or route, opens no resource and emits no telemetry or OpenLineage data.

The gated batch debugger keeps two fixed meter totals at successful completion. Summary and driver destination reads verify the target through the existing charged frame reader. No per-row index or second row buffer is retained. These read-only queries neither dispatch operators nor change a value or route, so they add no lifecycle signals or OpenLineage edges. Counts include hidden work and must remain private.

The debugger can follow one source ordinal at the selected Combine. The execution kernel signals a confirmed miss when applying its miss policy. The preview adapter combines that signal with the existing filter counter for each probe from that driver. The watch stores three checked totals and a driver key for this capture. It creates no event list, reads no input twice and changes no OpenLineage or static plan semantics.

`clinker_plan::plan::predicate_support::inline_filter_support` returns the sorted record columns controlling inline filters in resolved Transform and Combine bodies. It walks typed statements backward, expanding only referenced local bindings and isolating nested scopes. The OpenLineage builder resolves each filter in its expression environment and adds indirect FILTER influence to the dataset. Existing WHERE key classification and direct value terminals remain separate. This is a read-only query over plan-sized data with no row buffering, I/O, operator lifecycle or network dependency. Exact per-record decisions belong to the optional debugger.

For Aggregate, the same plan query reads the combined pre-aggregation filter after local substitution. The exporter maps record fields to upstream sources and envelope reads to declaring inputs. FILTER, GROUP_BY and AGGREGATION are independent roles, even when a document field both controls admission and contributes to a value. This consumes retained expressions and leaves aggregate execution, telemetry and spill unchanged.

For a direct finite Combine retained with both inputs, the debugger can report the exact pairs suppressed by a matched body filter. Authorize this separately from counts and ordinary value display. The two positions refer to immediate driver and lookup events in original input order. A fixed 1,600-byte bitmap fits the complete 100-by-100 input window. Larger inputs have no mapping. Existing transcript consumers still own and spill the input pages. This adds no execution stage, runtime metrics, field dependency or change in which rows flow. It projects an existing filter decision only in the debugger build.

Unmatched driver events reuse the unused high bits of the same fixed map. Only a successful miss path sets them. The debugger differentiates a skip from either result of running the body on a null-filled lookup. There is no lookup parent or inferred failure cause.
