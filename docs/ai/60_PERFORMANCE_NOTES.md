# AI Onboarding: Performance Notes

Verified against the working tree on 2026-07-29.

Purpose: Preserve verified performance assumptions, benchmark entry points, and memory-model notes for future AI agents.

Use the labels below carefully:

- **Verified hot path** means code comments, benchmark targets, or executor structure explicitly identify the path as per-record/per-stage/hot.
- **Likely hot path** means the path is on core ETL execution, IO, memory, or serialization surfaces, but this session did not find a direct "hot path" claim or run profiling.
- **Resource-sensitive** means correctness and throughput depend on memory, disk, cache, or synchronization behavior, but the path may not be CPU-hot.

## Evidence Boundaries

### The blake3 `pure` figures are a one-off, not a gate

Content hashing runs blake3 with the `pure` feature, which costs throughput. The
figures below were taken once, by hand, on a developer machine, and cannot be
reproduced in CI — the comparison arm needs a C toolchain, which the
`Build portability` job exists to refuse. Treat them as a dated observation, not a
baseline anything is checked against.

Measured 2026-08-14 on an AMD Ryzen 9 7950X3D, rustc 1.96.0, single-threaded,
streaming 1 MiB chunks to match `COPY_CHUNK_BYTES` in
`crates/clinker-channel/src/staging_copy.rs`, best of three passes over 2 GiB:

| build | dispatch | MiB/s | vs default |
|---|---|---:|---:|
| default | assembly + AVX-512 | 7933 | 1.00 |
| default, `no_avx512` | assembly + AVX2 | 5284 | 0.67 |
| **`pure`** (shipped) | Rust intrinsics + AVX2 | **4516** | **0.57** |
| `pure`, `no_avx2` | Rust intrinsics + SSE4.1 | 2414 | 0.30 |

Roughly 15% of the cost is assembly-versus-intrinsics at the same instruction set
and is paid on every x86_64 CPU; the rest is AVX-512, which `pure` has no equivalent
for and which is only paid where the hardware offers it. The last row is a control:
it confirms `pure` dispatches SIMD at runtime rather than falling back to scalar.

This measures hashing in isolation, on one CPU. It is not an end-to-end figure for
the staged-copy path, and `verify: blake3` versus `none` would not produce one —
`copy_into` hashes unconditionally, so that delta is a second full read of the
source plus a second hash, and is I/O-dominated. An end-to-end envelope at
0.5–2 GB belongs with the large-file qualification work. Method and interpretation:
[65_PURE_RUST_BUILD_FINDINGS.md](65_PURE_RUST_BUILD_FINDINGS.md).

### Allocation instrumentation is untrusted

The optional `clinker-exec -> clinker-bench-support` edge and the
`stage_metrics` heap fields exist behind `bench-alloc`, but their presence and
successful compilation do not validate the measurements. Under D-21, all
current allocation measurements are **untrusted** until the complete contract
is repaired and verified:

- the feature is forwarded through the benchmark entry point that owns the
  executable;
- the process-global allocator used for the measurement is proven to be the
  accounting allocator;
- end-to-end allocation counts and byte deltas are nonzero and plausible for a
  known allocating workload; and
- the timing and concurrency distortion introduced by allocator atomics is
  documented with the result.

Default and release dependency graphs must continue to exclude benchmark
support. `cargo check --features bench-alloc -p clinker-benchmarks` is useful
compile coverage, but it does not satisfy the identity, plausibility, or
distortion checks above. Phase 5 / PERF-07 owns the repair and evidence. See
[D-21 in the production-contract register](15_PRODUCTION_CONTRACTS.md).

### Compiled-plan reuse is a locked target, not a current optimization

`CompiledPlan` currently retains an `ExecutionPlanDag`, bound composition
bodies, statistics, provenance, hashes, and resolved schemas, and public
executor methods accept `&CompiledPlan` and execute those stored artifacts
directly without recompiling (D-01, D-02, D-05, D-06), supporting sequential
in-process reuse.

No versioned persistent compiled-plan cache, pre-effect lookup, integrity
envelope, or source-map refresh path exists yet (D-07 through D-11 remain
deferred to Phase 5 / PERF-01). Missing, stale, incompatible, or corrupt
persistent entries must eventually safe-miss rather than execute.

The in-memory CXL, benchmark-data, staging, and window caches described below
are current local caches. None is evidence that the D-01 through D-11
persistent semantic-plan cache or reuse contract has landed. See
[stored-plan execution and cache identity](15_PRODUCTION_CONTRACTS.md#stored-plan-execution-and-cache-identity).

## Source Evidence

Primary source evidence used:

- `Cargo.toml`
- `crates/clinker-record/src/field_str.rs`
- `crates/clinker-record/src/value.rs`
- `crates/cxl/src/eval/mod.rs`
- `crates/cxl/src/eval/compiled.rs`
- `crates/clinker-format/src/source.rs`
- `crates/clinker-format/src/csv/reader.rs`
- `crates/clinker-format/src/json/reader.rs`
- `crates/clinker-exec/src/executor/*`
- `crates/clinker-exec/src/pipeline/*`
- `crates/clinker-exec/src/aggregation/*`
- `crates/clinker-net/src/*`
- `crates/clinker-channel/src/staging_copy.rs`
- `crates/clinker-bench-support/src/{alloc,cache}.rs`
- `crates/*/benches/*.rs`
- `benches/pipelines/**/*.yaml`

## Verified Hot Paths

### Transform Dispatch And CXL Evaluation

1. **Area/module:** `clinker-exec::executor::transform_dispatch`, `cxl::eval`.
2. **Why performance-sensitive:** Transform dispatch executes CXL per record. The dispatch code calls the compiled program the "per-record evaluator for the transform hot loop" and iterates every input record.
3. **Existing optimization choices:** `ProgramEvaluator` compiles a typed program into closures on first use and caches one compiled program per `RecordStorage` `TypeId`. Scalar expressions used by aggregation are lowered once so regex cache and literal baking are paid once. Transform output uses `Vec::with_capacity(input_records.len())`, and shutdown is polled every 1024 records instead of every row.
4. **Avoid:** Do not reintroduce recursive AST walks, per-record regex compilation, per-record evaluator construction inside the loop, or per-row shutdown atomics without benchmark evidence.
5. **Benchmarks/tests available:** `cargo bench -p cxl --bench eval`, `cargo bench -p cxl --bench parse`, `cargo bench -p clinker-exec --bench pipeline`, `crates/clinker-exec/tests/transform_stream_fusion.rs`.
6. **Confidence:** High.
7. **Evidence:** `crates/clinker-exec/src/executor/transform_dispatch.rs:29`, `:106`, `:159`, `:161`; `crates/cxl/src/eval/mod.rs:5`, `:102`, `:172`, `:184`; `crates/cxl/benches/eval.rs:59`; `crates/cxl/benches/parse.rs:8`.

### Record And Value Storage

1. **Area/module:** `clinker-record::FieldStr`, `clinker-record::Value`, `Record` operations.
2. **Why performance-sensitive:** `FieldStr` width controls every `Value` slot's footprint, including non-string variants. Long strings and nested containers also add backing allocations; workload frequency cannot be inferred from fixtures.
3. **Existing optimization choices:** `FieldStr` uses a 24-byte union with inline strings up to 23 bytes, legacy shared/unique backing, and governed shared/unique owners carrying allocation leases. Shared clones alias the original allocation; unique clones remain independent legacy copies. `Value` custom serialization keeps wire form as string bytes and does not serialize the storage arm. Size assertions pin `FieldStr` at 24 bytes and `Value` at the expected footprint. Governed container growth reserves old and new capacity together; actual allocator tests cover holder and backing layouts.
4. **Avoid:** Do not widen `FieldStr`/`Value`, remove inline storage, make long shared clones deep-copy by default, or serialize the in-memory storage arm unless all memory/spill assumptions and record benchmarks are updated.
5. **Benchmarks/tests available:** `cargo bench -p clinker-record --bench record_ops`; size/clone/serde tests in `clinker-record`.
6. **Confidence:** High.
7. **Evidence:** `Cargo.toml` (`smol_str` dependency comment); `crates/clinker-record/src/field_str.rs:1`, `:27`, `:111`, `:300`; `crates/clinker-record/src/value.rs:13`, `:36`, `:126`; `crates/clinker-record/benches/record_ops.rs:27`, `:88`, `:130`.

### Memory Arbitration, Node Buffers, And Spill

1. **Area/module:** `clinker-exec::pipeline::memory`, `executor::node_buffer`, `pipeline::spill`.
2. **Why performance-sensitive:** A single `MemoryArbitrator` governs spill/abort decisions across Aggregate, sort, grace-hash, sort-merge join, IEJoin, and inter-stage `node_buffers`. `should_spill` is the shared poll point.
3. **Existing optimization choices:** Consumer bytes are mirrored through atomics; pause fast path is lock-free; consumer registry reads use `ArcSwap<Vec<_>>` snapshots; rare register/unregister operations clone-and-swap. RSS backstop sampling in `MemoryArbitrator` is throttled on poll ticks (always sampling on the first poll, when charged bytes exceed the soft limit, or every 64th poll) and reads `/proc/self/statm` into a stack buffer using a cached `sysconf(_SC_PAGESIZE)`. Node buffers can be memory, spilled, or mixed, and spilled drains stream from disk; buffer drains are metered and admission is gated under pressure. Shared slots declare O(1) per-key reader counts when published; the single-reader path removes directly, while multi-reader dispatch holds one original plus at most one reservation-backed clone rather than pre-forking N copies. Paused producers are un-paused by the resume controller once usage drops below the `resume_threshold` fraction of the limit (default `DEFAULT_RESUME_THRESHOLD` in `clinker-plan::config::utils`, configurable as `pipeline.memory.resume_threshold`). Spill files use a JSON schema header plus postcard frames, optional LZ4, document-context interning, and a max frame-size cap before allocation; one spill-disk-cap accounting path covers aggregate, sort, sort-merge, and grace-hash spill writers, with `record_spill_bytes` recording post-compression sizes and `try_reserve_spill_bytes` available when a writer knows the byte count before writing. Wide multi-run spill merges use a loser-tree with a bounded k-way fan-in, cascading into multiple passes instead of opening every run at once.
4. **Avoid:** Do not add locks to arbitration hot reads, clone spill-backed buffers for fan-out, remove spill frame caps, let each operator create its own independent memory budget, or bypass the shared spill-disk-cap accounting when adding a new spill writer.
5. **Benchmarks/tests available:** `cargo bench -p clinker-exec --bench arbitration_poll`, `arena`, `spill_compression`; `cargo bench -p clinker-exec --bench pipeline -- e2e_direct_fan_out` compares one, two, and three direct materialized readers; spill/memory tests such as `memory_backpressure.rs`, `storage_spill_dir.rs`, `route_fanout_soft_spill.rs`, `post_aggregate_window_spilled.rs`; `cargo bench -p clinker-exec --features test-utils --bench sort -- sort_buffer` times a field-ordered sort buffer resident (`sort_buffer_in_memory`) and spilled then merged (`sort_buffer_spilled`, built only with `test-utils`).
6. **Confidence:** High.
7. **Evidence:** `crates/clinker-exec/src/pipeline/memory.rs:17`, `:293`, `:358`, `:708`; `crates/clinker-exec/benches/arbitration_poll.rs:1`, `:12`; `crates/clinker-exec/src/executor/node_buffer.rs:1`, `:34`, `:173`, `:263`; `crates/clinker-exec/src/pipeline/spill.rs:1`, `:27`, `:82`, `:152`; `crates/clinker-exec/src/pipeline/loser_tree.rs`; `crates/clinker-exec/src/pipeline/spill_merge.rs`; `crates/clinker-exec/src/executor/util.rs` (resume threshold); `crates/clinker-exec/src/executor/tests/source_pause_liveness.rs`.

### Sort Comparators

1. **Area/module:** `clinker-exec::pipeline::{sort_key, sort_buffer, spill_merge, sort}`, the Reshape and Cull group order in `executor::{reshape_dispatch, cull_dispatch}`, and the group-key encoders in `aggregation`: `SortKeyEncoder` in the streaming Aggregate, and `ResolvedSortKeys::encode_columns` in the hash Aggregate, for both its key-order output and its spill.
2. **Why performance-sensitive:** Every field-ordered sort compares records O(n log n) times: a Sink `sort_order`, a Sort node, a Source's declared order, a sort-merge join's input sort, the spilled-run merge, an analytic window's partition sort, and Reshape and Cull `order_by`. A per-field cost inside the comparator is paid on every comparison. The group-key encoder runs once per record in a streaming Aggregate and once per group each time a hash Aggregate writes its groups or spills them.
3. **Existing optimization choices:** Sort-field positions are resolved once per sort buffer, spilled-run merge, window, Cull node, Reshape node or key encoder (`ResolvedSortKeys`), never per partition, group or row, and each comparison reads a field at its column position. A record whose schema handle is not the resolved one falls back to the by-name lookup, so mixed-schema input orders exactly as before and only its cost differs; a holder whose input changes handle at a boundary (the group-key encoder, a Cull or Reshape group reloaded from a spill file) re-binds the resolution in place, without allocating, so the records behind the new handle read by position too. A sort buffer refuses, in every build, to spill a row whose columns are not its own (`SpillError::InvalidSchema`), because a spilled run reattaches the buffer's schema to each row's values by position; a resident sort keeps each row's own schema and needs no check. Both group-key encoders read by position through the comparator's per-field loop and write the same bytes as the by-name encoder; the hash Aggregate's reads the group's key values directly, without building a record.
4. **Avoid:** Do not look a sort field up by name inside a comparator or a per-record key encoder, and do not resolve positions per row, per partition or per group. Do not let a sort buffer spill rows of other columns.
5. **Benchmarks/tests available:** `cargo bench -p clinker-exec --features test-utils --bench sort`: `sort_buffer_in_memory`, `sort_buffer_sort_only` (the sort alone, without the push and the drop), `sort_buffer_spilled` (built only with `test-utils`), the cardinality sweep (`card_64`, `card_1000` and `card_16000` in the first two groups), and the window partition groups (`sort_single_field`, `sort_multi_field`, `sort_with_nulls`, `sort_presorted`, `sort_reverse`), and `sort_key_encode` (the group-key encoder alone over 100,000 records: `str16`, `int`, `mixed3`, and `mixed3_other_handle`, where every record after the first is behind another schema handle). Equivalence tests `resolved_comparator_agrees_with_the_by_name_comparator`, `sort_key_encoder_agrees_with_the_by_name_encoder`, `window_partition_sort_matches_the_by_name_order`, the in-memory-against-spilled property `sort_output_is_identical_in_memory_and_spilled`, and the fast-path counter tests `an_authored_sort_compares_every_row_by_position`, `a_streaming_aggregate_encodes_every_group_key_by_position` and `an_aggregate_spill_encodes_every_group_key_by_position`.
6. **Confidence:** High.
7. **Evidence:** `crates/clinker-exec/src/pipeline/sort_key.rs:161`, `:244`, `:274`, `:292`, `:575`, `:605`, `:1291`, `:1348`, `:1592`; `crates/clinker-exec/src/aggregation/mod.rs:1315`; `crates/clinker-exec/src/aggregation/hash.rs:1406`, `:2610`; `crates/clinker-exec/src/executor/tests/aggregation.rs:415`; `crates/clinker-exec/src/pipeline/sort_buffer.rs:117`, `:229`, `:286`, `:316`, `:744`; `crates/clinker-exec/src/pipeline/spill_merge.rs:303`; `crates/clinker-exec/src/pipeline/sort.rs:28`, `:38`, `:379`; `crates/clinker-exec/src/executor/dispatch/fused.rs:376`; `crates/clinker-exec/src/executor/reshape_dispatch.rs:457`; `crates/clinker-exec/src/executor/cull_dispatch.rs:433`; `crates/clinker-exec/src/executor/tests/sort_fast_path.rs:75`; `crates/clinker-exec/benches/sort.rs:76`, `:365`, `:383`, `:431`, `:475`, `:534`, `:576`.

Measured once, on 2026-10-08, on an AMD Ryzen 9 7950X3D: a dated observation on this machine, not a baseline. One interleaved session compared the column-position comparator with the by-name one it replaced, both binaries built beforehand, in three blocks of reference, change, change, reference, pinned with `taskset -c 8-15` (eight cores sharing one 32 MiB L3; governor `powersave`). Free memory was 9–11 GiB of 61 GiB, with 12–13 GiB of 19 GiB swap in use. The session's noise floor was 9.84%, the largest reference-against-reference difference in any block. All 78 IDs were faster, with all six ratios beyond the floor; none was slower. Median time ratios, new to old:

| group | median ratio range |
|---|---:|
| `sort_buffer_in_memory`, sequential | 0.33–0.55 |
| `sort_buffer_in_memory`, eight-thread pool | 0.53–0.77 |
| `sort_buffer_sort_only` | 0.28–0.62 |
| `sort_buffer_spilled` | 0.64–0.82 |
| cardinality sweep (64, 1,000 and 16,000 distinct keys) | 0.36–0.65 |
| window partition groups | 0.20–0.29 |

The group-key encoder was measured once, on 2026-10-09, on the same machine and pin (`taskset -c 8-15`, 32 MiB L3, governor `powersave`), in one interleaved session of the `sort_key_encode` group against the by-name encoder it replaced, both binaries built beforehand. Free memory was 13 GiB of 61 GiB, with all 19 GiB of swap in use. The session's noise floor was 2.00%: each benchmark's median reference-against-reference difference over the three blocks was at most 1.72%, so the 2% minimum applied (the largest single difference was 28.06%, one slow reference run of `int`). Median time ratios, new to old: `int` 0.567, `str16` 0.687 and `mixed3` 0.692, each faster on all six ratios; `mixed3_other_handle` 1.004, within noise, since at that time every record after the first took the name lookup. That shape has since changed: the encoder now re-binds to a record's handle when it differs from the resolved one, so the shape pays one re-bind at its second record and reads every record by position. The re-binding encoder was timed on the same day, machine and pin in one interleaved session against the encoder it replaced, which resolved against its first record and never re-bound. Free memory was 11 GiB of 61 GiB, with 17 GiB of 19 GiB swap in use. The noise floor was 3.30%, the median reference-against-reference difference of `str16`, the largest of the four. Median time ratios, re-binding to never re-binding: `mixed3_other_handle` 0.686, `str16` 0.932 and `int` 0.942, each faster on all six ratios; `mixed3` 0.984, within noise. An earlier form that checked each record's handle twice, once to decide the re-bind and again to choose the read, was 5.5% slower on `int` than the never-re-binding encoder; the encoder now checks once per record and reads by position after it. These figures time the encoder alone. An Aggregate's spill encodes every key against its own spill schema, so it always reads by position; a streaming Aggregate reads every record by position, paying one re-bind at the first record behind each schema handle its producer sends, and no pipeline-level timing was taken for either.

### Combine, Grace Hash, And IEJoin

1. **Area/module:** `clinker-exec::pipeline::{combine,grace_hash,iejoin}` and `executor::combine_dispatch`.
2. **Why performance-sensitive:** Combine materializes build-side records, hashes or range-joins against probe-side records, can spill, and has dedicated Criterion targets and test guards.
3. **Existing optimization choices:** Build-side hash table is immutable after construction and index-separated; hash keys are canonicalized; probe accepts pre-extracted keys so callers can reuse a `Vec<Value>` buffer, documented as eliminating one per-row heap allocation at 100K driver rows. IEJoin implements the VLDB Union Arrays variant with coarse bit-array skipping to avoid nested-loop blow-up, and the block-band variant (`pipeline/iejoin/block/`) bounds both the input and output axes so pure-range joins stay within the memory budget via spill-backed blocks. The external sort-merge join sorts each side with multi-run external sort and merges runs through the bounded loser-tree cascade. Match-collect has a cap of 10,000 matches per driver.
4. **Avoid:** Do not replace IEJoin with nested loops, remove NULL short-circuits, allocate probe key vectors per driver row, skip full-key collision verification, or change collect caps without combine benches and tests.
5. **Benchmarks/tests available:** `cargo bench -p clinker-exec --bench combine`, `combine_grace_hash`, `combine_iejoin`, `combine_nary_3input`; `crates/clinker-exec/tests/combine_test.rs` includes bench-scaffold and strategy/correctness gates.
6. **Confidence:** High.
7. **Evidence:** `crates/clinker-exec/src/pipeline/combine.rs:13`, `:44`, `:675`, `:715`; `crates/clinker-exec/src/pipeline/grace_hash/probe.rs:1`, `:59`, `:83`; `crates/clinker-exec/src/pipeline/iejoin.rs:1`, `:33`, `:69`, `:82`; `crates/clinker-exec/src/pipeline/iejoin/block/`; `crates/clinker-exec/src/pipeline/sort_merge_join.rs`; `crates/clinker-exec/tests/combine_test.rs:44`, `:4531`.

### Hash Aggregation And Window Runtime

1. **Area/module:** `clinker-exec::aggregation`, `pipeline::arena`, `executor::window_runtime`, `pipeline::window_context`.
2. **Why performance-sensitive:** Aggregation keeps per-group hash tables and spill state; windows use projected arenas and secondary indexes that are evaluated from transform loops.
3. **Existing optimization choices:** Aggregation clones accumulator prototypes for new groups instead of dispatching factories per key. The group table's spill check reads the table's real allocation after each record, not a precomputed count. Pre-aggregation filters and binding args are compiled once. The group table (`GroupTable`) keeps each group's hash beside its key: a new key or a lookup costs one hash, growth moves the stored hashes without reading a key, and a lookup compares hashes before keys. The table grows only when a new key arrives, at the same points the previous map did, so its bucket count at every size is unchanged. The stored hash is counted in every bucket through the table's real allocation. Window runtimes share `Arc<Arena>` and `Arc<SecondaryIndex>` across per-record eval and recompute paths instead of rebuilding.
4. **Avoid:** Do not allocate accumulator factories per group, rebuild window indexes during per-record evaluation, or route strict pipelines through relaxed/buffer-mode overhead. Do not re-hash keys on growth when the key sits behind a pointer, and do not look a group up through a call that reserves room before it searches, which grows a full table on a lookup of a key it already holds.
5. **Benchmarks/tests available:** `cargo bench -p clinker-exec --bench window`; benchmark pipeline YAML under `benches/pipelines/execution_mode/*aggregate*` and `*window*`; aggregation/window integration tests under `crates/clinker-exec/tests/`; `cargo bench -p clinker-exec --bench aggregate_table` (`group_table_insert`, `group_table_probe`) times the hash Aggregate's group table alone, selecting the table variant with `CLINKER_GROUP_TABLE_VARIANT`; `cargo bench -p clinker-benchmarks --bench e2e_matrix -- hash_aggregate` times the whole pipelines. The counting test `group_table_hashes_each_key_once_per_lookup_across_growth` pins the hash count exactly; `group_table_grows_only_when_a_new_key_arrives` pins the growth points; `group_table_size_counts_the_stored_hash_and_each_groups_heap` pins the stored hash in the real allocation and each group's heap; `a_full_group_table_grows_into_at_most_twice_its_allocation` pins the doubling check's one assumption against the library; `the_doubling_check_counts_both_arrays_and_the_arriving_group` and `the_resident_check_counts_the_real_allocation_and_the_arriving_group` pin each check one byte either side of its boundary; `the_group_table_and_its_growth_peak_stay_within_the_share` and `buffer_mode_checks_its_own_table` pin the spill trigger on every documented shape, growth peak included.
6. **Confidence:** High for aggregation/window memory sensitivity; medium for exact CPU hotness without fresh profiles.
7. **Evidence:** `crates/clinker-exec/src/aggregation/mod.rs:1`, `:20`; `crates/clinker-exec/src/aggregation/hash.rs:43`, `:91`, `:116`, `:137`, `:161`, `:227`, `:234`, `:275`, `:365`, `:403`, `:711`, `:2021`, `:2318`, `:2422`, `:4186`, `:4236`, `:4317`, `:4390`, `:4424`, `:4453`; `crates/clinker-exec/src/pipeline/arena.rs:44`, `:143`, `:191`; `crates/clinker-exec/src/executor/window_runtime.rs:4`, `:26`; `crates/clinker-exec/benches/window.rs:29`; `crates/clinker-exec/benches/aggregate_table.rs:1`.

The group table keeps each hash, measured 2026-10-09 on an AMD Ryzen 9 7950X3D. This paragraph is a dated observation on this machine, not a baseline, and its magnitudes are this machine's, not a portable number.

- **Why.** Growing a hash table re-hashes every key it holds. A group key is a heap buffer, with a second allocation for text, so each re-hash is a dependent load. The table now moves the stored hash instead.
- **Exact counts.** Under the table's growth rule (the bucket count is a power of two, filled to at most 7/8), building 10,000, 100,000 and 1,000,000 distinct groups from empty re-hashes 1.43, 1.15 and 1.84 keys per group. That is 2.43, 2.15 and 2.84 hash computations per group before, against 1 now: 58.9%, 53.4% and 64.7% of the build's hash computations removed. The counting test pins it: 20,000 distinct inserts across 14 growths cost exactly 20,000 hash computations, against the previous table's 48,668, and each later lookup costs one.
- **Cost.** The stored hash adds 8 bytes per bucket: 10.5 B per group at 100,000 groups and 16.8 B at 1,000,000, because the bucket count rounds up to a power of two. A slot is 136 B instead of 128 B, so about 6% more bytes move per resize.
- **The counted table.** The spill trigger and Cull's decision check count the bucket array the table really allocates, read from the table (`allocation_size`, `capacity`), so the stored hash is counted in every bucket and no sizing rule of the library is copied. The per-group key and accumulator heap carries no allowance for table load. After each record the trigger checks whether the table's next group fits 60% of the budget. Doubling, when the table is full (its group count equals its capacity): the real allocation, a new array at most twice it (the library allocates the new array before freeing the old), and the heap of every group the table would then hold. Resident, when the table has room: the real allocation plus that heap. The table spills as soon as its next group fails the check, with its array full when the growth would not fit, and before its array is full when the resident check refuses a group the array still has room for. Worked examples with hashbrown 0.15.5 on x86_64, at the 512 MiB default: 458,752 groups for one group-by field and two aggregates, against 672,489 under the previous flat 1.15 allowance; 458,752 for three fields (529,806 before); 917,504 for `count(*)` alone (920,350); and 458,752 for one field and four aggregates (437,072), which now holds more. Each of these is a full array that declines its growth. One field and two aggregates in buffer mode, whose 112-byte slot is smaller, stops on the resident check instead, at 727,262 groups (672,489 before) of the 917,504 its array holds, so it spills later than before. A test showed these checks spill every documented shape at exactly the group count of the earlier precomputed cap on that release.
- **Direction and size.** The direction is hardware-independent: strictly fewer hash computations and key reads. How much time that saves depends on the table's size relative to the cache and on memory latency.
- **Why no gain gate.** Adoption rested on the design and the counting test. Timing guarded only against a regression: one interleaved session per cache domain on the same binary, the previous map against the stored-hash table (that binary's stored-hash model used the table's combined find-or-insert call; the benchmark now uses the operator's separate find and insert calls, which grow the table at the same points on these shapes), and one end-to-end session, each stopping the change if any ID were slower. None was.

Median time ratios, stored-hash table to previous map, from one interleaved session per domain, each pinned to eight cores: `taskset -c 8-15` (32 MiB L3) and `taskset -c 0-7` (96 MiB L3). Each session's noise floor is the largest per-benchmark median of its reference-against-reference differences, at least 2%: 5.35% on 8-15 and 2.66% on 0-7. "Faster" means all six ratios beyond the floor; "within noise" means not classified either way.

| shape | groups | 8-15 (32 MiB) | 0-7 (96 MiB) |
|---|---:|---:|---:|
| `decimal` | 10,000 | 0.49 | 0.48 |
| `decimal` | 100,000 | 0.65 | 0.53 |
| `decimal` | 1,000,000 | 0.65 | 0.70 |
| `int` | 10,000 | 0.86 | 0.85 |
| `int` | 100,000 | 0.95 (within noise) | 0.85 |
| `int` | 1,000,000 | 0.85 | 0.92 |
| `mixed3` | 10,000 | 0.70 | 0.69 |
| `mixed3` | 100,000 | 0.81 | 0.74 |
| `mixed3` | 1,000,000 | 0.78 | 0.81 |
| `str16` | 10,000 | 0.82 | 0.81 |
| `str16` | 100,000 | 0.98 (within noise) | 1.00 (within noise) |
| `str16` | 1,000,000 | 0.84 | 0.89 |
| `group_table_probe`, `mixed3` | 1,000 groups, 1,000,000 records | 1.00 (within noise) | 1.00 (within noise) |
| `group_table_probe`, `str16` | 1,000 groups, 1,000,000 records | 1.01 (within noise) | 1.00 (within noise) |

- The probe shape has no growth, so it shows only the 8 extra bytes per slot: within 1.1% on either domain.
- At 100,000 groups the table's peak sits near the 32 MiB cache, and the saving is larger on the 96 MiB domain for the decimal, integer and three-field keys (text keys were within noise on both). At 1,000,000 groups the table exceeds both caches and the order reverses. The 100,000-group IDs on 8-15 also carried the session's largest reference noise.
- End to end, the `hash_aggregate_*` pipelines (1,000, 10,000 and 100,000 rows, with nearly one group per row) ran on 0-7 with a 2% floor, comparing two binaries built from the previous and the new source. All six IDs were within noise. The two 100,000-row IDs leaned slower without reaching the floor, at median ratios of 1.016 and 1.014, with five or six of their six ratios above 1.0. The lean is reported as within noise, not as a result: the two arms are different binaries, so code layout is not held fixed as it is in the one-binary table bench, and the run's default 512 MiB budget held every group, so spill timing played no part. `hash_aggregate_low_cardinality` groups on `f0`, which has nearly a distinct value per row in the generated data, so the pipeline is not low-cardinality despite its name.
- Machine state: governor `powersave`; free memory 15–16 GiB of 61 GiB, with 13 GiB of 19 GiB swap in use, throughout all three sessions.

## Likely Hot Or Resource-Sensitive Paths

### Source Ingest, Streaming Fusion, And Output

1. **Area/module:** `clinker-exec::executor::{ingest,streaming,dispatch,output_dispatch}`.
2. **Why performance-sensitive:** Every source feeds the same crossbeam ingest channel; streaming fusion bypasses full `node_buffers` for eligible producer-to-output paths and preserves back-pressure.
3. **Existing optimization choices:** Executor is synchronous: one `std::thread` per declared source, bounded crossbeam channels, and Rayon for CPU kernels. Streaming output drains a bounded channel on a writer thread and charges/discharges per batch/record. Output writer construction is lazy on first projected schema. A Source with one eligible reader streams into it (`certify_streaming_edge`) instead of filling a node buffer. Threads hand each other runs of 64 events, not single events, because a channel wakeup costs more than moving a row; the queues hold as many events as before. Column positions are resolved once per schema handle (`SourceCanonicalizer`, `EmittedLayout`, `ProjectionCache`, the CSV reader's `CsvInputLayout`), not per row. Delivered rows are held as compressed bitmaps (`source_rows.rs`), about one bit a row.
4. **Avoid:** Do not let rows a stage may hold up to the budget keep a backing that another thread allocated. glibc returns freed memory to the allocating thread's arena, so the holding thread's later stages cannot reuse it: handing the reader's row vectors straight to a Sort raised a 1,000,000-row sort from 610 MiB to 1,114 MiB resident with the same charged peak. Do not keep per-row lists or hash sets for a whole run, and do not compare per-record name handles by pointer: each record carries its own copy. Do not add an async runtime to the executor path, unbound channels, materialize full streaming outputs, or remove drain-on-fatal behavior that prevents bounded send deadlock.
5. **Benchmarks/tests available:** `cargo bench -p clinker-exec --bench parallel`, `pipeline`; tests `streaming_output.rs`, `streaming_ingest_fixes.rs`, `transform_stream_fusion.rs`, `merge_interleave.rs`.
6. **Confidence:** High for resource sensitivity and back-pressure; medium for CPU hotness.
7. **Evidence:** `crates/clinker-exec/src/executor/mod.rs:283`, `:779`, `:1284`, `:1300`; `crates/clinker-exec/src/executor/streaming.rs:28`, `:239`, `:307`; `crates/clinker-exec/src/executor/dispatch/`.

Measured on 2026-12-25 against `1f8f14b99`, both built with the release profile, pinned with `taskset -c 8-15`, best of two interleaved runs, 1,000,000 rows of eight columns (300,000 driver rows and 200,000 build rows for the join, whose base refuses the larger input under the default limit with E310). Resident is the peak `VmHWM`. Output was byte-identical, or identical once sorted for the hash Aggregates.

| Pipeline | Wall, before | Wall, after | Resident, before | Resident, after |
|---|---|---|---|---|
| CSV Source → Sink | 7.82 s | 2.54 s | 648 MiB | 22 MiB |
| CSV Source → Transform → Sink | 6.99 s | 3.17 s | 193 MiB | 23 MiB |
| NDJSON Source → Transform → Sink | 10.35 s | 4.64 s | 192 MiB | 23 MiB |
| Aggregate, few groups | 4.60 s | 1.80 s | 551 MiB | 21 MiB |
| Aggregate, many groups | 6.51 s | 2.19 s | 606 MiB | 233 MiB |
| Transform → Route → two Sinks | 11.11 s | 6.00 s | 2,527 MiB | 636 MiB |
| Hash Combine | 3.32 s | 1.75 s | 293 MiB | 208 MiB |
| Sink `sort_order` | 8.37 s | 4.83 s | 648 MiB | 684 MiB |

A Sort fills its budget by design, so its resident size follows `memory.limit`. A multi-branch Route still holds its input and each branch's rows. To compare resident sizes, read `VmHWM` from `/proc/<pid>/status`: `ru_maxrss` also counts the pages of the process that forked the run.

### Format Readers, Writers, And Resource Loading

1. **Area/module:** `clinker-format::{source,csv,json,xml,...}`, executor reader/writer registry.
2. **Why performance-sensitive:** Format IO is on all pipeline edges. JSON/XML envelope paths can require multiple passes and document indexing.
3. **Existing optimization choices:** `ReopenableSource` reopens paths without whole-file buffering; one-shot pathless readers are consumed lazily for one-pass formats and buffered only when a multi-pass reader needs it. CSV reuses `csv::StringRecord` and strips BOM via a wrapper. JSON arrays/NDJSON stream record-by-record; envelope pre-scan retains only declared `$doc.*` sections and caps retained index bytes. Writer hot paths across JSON, XML, CSV, and fixed-width were de-allocated to avoid per-record buffer churn — keep new writer code allocation-free per record where the sibling writers are.
4. **Avoid:** Do not buffer file-backed inputs whole, collect JSON arrays into `Vec`, remove source-identity checks between passes, or make one-pass formats force `into_reopenable`.
5. **Benchmarks/tests available:** `cargo bench -p clinker-format --bench io_throughput`; format pipeline benchmarks under `benches/pipelines/format/`; tests under `crates/clinker-format/tests/` and many executor format tests.
6. **Confidence:** High for resource sensitivity; medium for exact hotness.
7. **Evidence:** `crates/clinker-format/src/source.rs:1`, `:9`, `:68`, `:99`, `:149`; `crates/clinker-format/src/csv/reader.rs:27`, `:42`, `:98`; `crates/clinker-format/src/json/reader.rs:1`, `:11`, `:86`, `:245`; `crates/clinker-format/benches/io_throughput.rs:13`, `:47`, `:77`, `:112`, `:147`.

### Serialization And Deserialization

1. **Area/module:** `clinker-record::Value`, `clinker-record::DocumentContext`, `clinker-exec::pipeline::spill`, metrics/reporting.
2. **Why performance-sensitive:** Serialization is used for spill, metrics, DLQ, benchmark reports, and tests. Spill serialization sits on memory-pressure paths.
3. **Existing optimization choices:** `Value` uses tagged serde compatible with postcard; production JSON output bypasses serde `Value` dispatch through format helpers. Spill record bodies use postcard, while the schema header stays JSON for inspectability. Document contexts are interned once per spill file and reloaded through shared storage handles; decoded copies have their own legacy allocations.
4. **Avoid:** Do not replace postcard spill frames with verbose JSON rows, inline document context per record, or remove deserialize frame-size caps.
5. **Benchmarks/tests available:** `spill_compression` bench, `record_ops` value heap-size/string benches, spill/storage tests.
6. **Confidence:** High for spill serialization; medium for other reporting paths.
7. **Evidence:** `crates/clinker-record/src/value.rs:36`, `:62`, `:95`; `crates/clinker-exec/src/pipeline/spill.rs:16`, `:27`, `:48`, `:82`, `:141`.

### Caches

1. **Area/module:** CXL compiled-program/regex caches, benchmark data cache, channel staging cache, schema/window runtime caches. These are local current caches, not a persistent `CompiledPlan` cache.
2. **Why performance-sensitive:** These caches prevent repeated compile, generation, copy, or rebuild work on loops and repeated runs.
3. **Existing optimization choices:** `ProgramEvaluator` caches compiled programs by storage `TypeId`; compiled CXL captures regexes once at lowering; benchmark data cache uses BLAKE3 hash sidecars and atomic temp-file rename; channel staging uses stable content-addressed `.staged`/manifest pairs and per-source OS locks; window runtime shares `Arc` arena/index handles.
4. **Avoid:** Do not compile regexes per record, regenerate benchmark data unconditionally, copy staged sources when reuse-if-fresh is valid, remove manifest/lock semantics around staged files, or describe these caches as D-01 through D-11 plan reuse.
5. **Benchmarks/tests available:** CXL eval/parse benches; `crates/clinker-bench-support/src/cache.rs` tests; `crates/clinker-channel/tests/staging_reuse_concurrent.rs`; `cargo bench -p clinker-channel --bench channel_merge`.
6. **Confidence:** High for cache existence and purpose; medium for runtime impact except where comments identify hot use.
7. **Evidence:** `crates/cxl/src/eval/mod.rs:115`, `:184`; `crates/cxl/src/eval/compiled.rs:33`, `:1129`; `crates/clinker-bench-support/src/cache.rs:1`, `:84`, `:197`; `crates/clinker-channel/src/staging_copy.rs:28`, `:55`, `:101`; `crates/clinker-exec/src/executor/window_runtime.rs:4`.

### Async Boundaries And Threading

1. **Area/module:** workspace runtime model, `clinker-net`.
2. **Why performance-sensitive:** Changing sync/async boundaries can alter back-pressure, blocking behavior, and scheduler assumptions.
3. **Existing optimization choices:** Executor is explicitly synchronous: source ingest uses `std::thread`, CPU kernels use Rayon, and back-pressure uses bounded crossbeam channels. REST source transport is finite-pull and blocking via `ureq` on the source ingest thread. `tokio` is a workspace dependency, but `rg` found no `async fn`, `.await`, or Tokio usage in Rust sources in this session.
4. **Avoid:** Do not introduce async into executor/REST paths without redesigning back-pressure, lock, and shutdown behavior.
5. **Benchmarks/tests available:** REST tests under `crates/clinker-net/tests/`; executor streaming/back-pressure tests; `parallel` bench.
6. **Confidence:** High.
7. **Evidence:** `Cargo.toml` (`tokio` workspace dependency); `crates/clinker-exec/src/executor/mod.rs:283`; `crates/clinker-net/src/lib.rs:1`; `crates/clinker-net/src/rest.rs:1`, `:36`.

### Profiling Hooks And Metrics

1. **Area/module:** `clinker-exec::executor::stage_metrics`, `clinker-bench-support::alloc`, benchmark harnesses.
2. **Why performance-sensitive:** These are the supported observability hooks for timing, RSS, CPU, IO, heap deltas, and spill bytes.
3. **Existing optimization choices:** Stage timers collect elapsed time, RSS, CPU, IO, optional heap deltas, and per-stage spill bytes. RSS capture is documented as low overhead at stage granularity. `bench-alloc` wraps a global allocator with relaxed atomic counters and is explicitly feature-gated because it distorts parallel timings.
4. **Avoid:** Do not treat current `bench-alloc` counts, bytes, or timings as trusted evidence; increase stage metrics to per-row sampling without overhead measurements; or remove per-stage spill attribution.
5. **Benchmarks/tests available:** `cargo check --features bench-alloc -p clinker-benchmarks`; `crates/clinker-bench-support/tests/bench_alloc.rs`; all Criterion targets. These are inputs to the D-21 repair, not proof that its end-to-end contract passes.
6. **Confidence:** High for the feature edge and instrumentation code being present; untrusted for allocation measurement validity.
7. **Evidence:** `crates/clinker-exec/src/executor/stage_metrics.rs:1`, `:13`, `:39`, `:147`, `:199`; `crates/clinker-bench-support/src/alloc.rs:1`, `:16`, `:27`, `:77`.

## Benchmark Suites

Criterion benchmark targets currently found:

- `cargo bench -p clinker-record --bench record_ops`
- `cargo bench -p cxl --bench eval`
- `cargo bench -p cxl --bench parse`
- `cargo bench -p clinker-format --bench io_throughput`
- `cargo bench -p clinker-exec --bench aggregate_table`
- `cargo bench -p clinker-exec --bench arbitration_poll`
- `cargo bench -p clinker-exec --bench arena`
- `cargo bench -p clinker-exec --bench combine`
- `cargo bench -p clinker-exec --bench combine_grace_hash`
- `cargo bench -p clinker-exec --bench combine_iejoin`
- `cargo bench -p clinker-exec --bench combine_nary_3input`
- `cargo bench -p clinker-exec --bench composition`
- `cargo bench -p clinker-exec --bench deferred_buffer_pruning`
- `cargo bench -p clinker-exec --bench parallel`
- `cargo bench -p clinker-exec --bench pipeline`
- `cargo bench -p clinker-exec --bench provenance`
- `cargo bench -p clinker-exec --bench sort`
- `cargo bench -p clinker-exec --bench spill_compression`
- `cargo bench -p clinker-exec --bench window`
- `cargo bench -p clinker-channel --bench channel_merge`
- `cargo bench -p clinker-benchmarks --bench e2e_matrix`
- `cargo bench -p clinker-benchmarks --features bench-xlarge --bench e2e_xlarge`

Benchmark pipeline configs live under `benches/pipelines/` and cover scale, realistic ETL, formats, CXL operations, combine, execution modes, and feature behavior.

### Measuring retained debugger replay

Check the distribution of first-frame sizes when measuring high cardinality. A short first frame can use a 256-byte allocation on 64-bit hosts. If a frame crosses the 232-byte boundary, a remainder up to 744 bytes can use one intermediate 768-byte allocation. Further growth uses 4 KiB pages. Compare singleton keys with groups that cross both boundaries. Keep process sampling enabled because the directory, plan and caller-owned records can dominate the resident peak.

Build the test binary with `cargo test --release --offline --locked -p clinker-exec --features debugger --lib --no-run`. Run the printed binary directly under a process memory meter. Use `--exact preview::multi::run::partition_tests::profile::retained_replay_profile --ignored --nocapture --test-threads=1` and one fresh process per sample. Set `CLINKER_PROFILE_SHAPE` to `single`, `balanced`, `skewed`, `unique`, `pairs`, `wide_pairs`, `wide_balanced` or `combine`. Set `CLINKER_PROFILE_MIB` between 1 and 512. Set `CLINKER_PROFILE_EXPECT_BUDGET=1` only when testing refusal.

The fixture uses 16,384 logical input rows. Capture, downstream verification and edited replay have separate timers. Setup, validation and cleanup are outside these intervals. Process high water includes those steps. The grouped fixture checks each output against first-seen partition order, the two sort orders, parent sequence, source ordinal, state, key, total and port. It generates expected events lazily to avoid retaining a second set of groups. Compare both output digests across builds and limits. Verify the original again after replay. Report charged peak, resident high water and spill separately. The fixture retains two caller-owned inputs, and process memory varies across hosts.

The pairs fixture interleaves 8,192 groups of two. Wide fixtures add a distinct 512-byte string to each input and check the full value on every output, including synthesized children. Their transcript allowance is 64 MiB for four encoded events per input. Other fixtures keep 16 MiB. The reported minimum and maximum widths describe edited Cull output frames.

To test spill independently of the process backstop, use `CLINKER_PROFILE_MIB=512` and `CLINKER_PROFILE_HELD_MIB=448`. The ignored test reserves 448 MiB on the shared ledger without allocating a competing payload. This leaves 64 MiB of managed headroom while the process cap remains 512 MiB. Check positive spill writes and compare both digests against a run with no held reservation. Peak charged bytes include the held amount. For process refusals, omit the reservation and use a smaller process limit. Check the reported failure and sampled process peak separately.

## Unsafe Code Notes

Unsafe code found during this inspection:

- `clinker-record::field_str::FieldStr` uses a private union, raw `Arc`/`Box` pointer round-trips, unchecked UTF-8, and unsafe `Send`/`Sync` impls to preserve the 24-byte string layout. This is performance/memory motivated and heavily documented.
- `clinker-record::owned_storage` uses unsafe allocation/ownership helpers for governed backing storage.
- `clinker-format::reserved` uses raw `std::alloc` buffers and unchecked UTF-8 over already-validated slices for finite reserved writer storage.
- `clinker-exec` uses platform FFI/syscalls for RSS and process stats (`pipeline::memory`, `pipeline::sysstats`), handle closing (`executor::preparation`), and directory/rename/sync containment (`output::containment`).
- `clinker-channel::discovery` and `clinker-plan::config::fs_type` use platform FFI/syscalls for filesystem identity and volume-type checks.
- `clinker-bench-support::alloc::AccountingAlloc` uses unsafe `GlobalAlloc` forwarding for benchmark allocation accounting, and `clinker-bench-support` generators use `from_utf8_unchecked` for deterministic generated bytes.
- Remaining unsafe `std::env::set_var` / `remove_var` calls are test- or benchmark-only (required by Rust 2024); `crates/clinker` has zero production `std::env::set_var` calls (`--env` passes `CLINKER_ENV` via `extra_vars`).

Do not edit unsafe performance code without reading the local safety comments, size assertions, and relevant benches first.

## Review Notes

- This page did not run Criterion measurements; it documents available benchmark entry points and source-level performance assumptions.
- Existing allocation measurements remain untrusted under D-21, and direct or
  persistent compiled-plan caching (D-07 through D-11) remains Phase 5 work
  (direct in-process execution under D-01, D-02, D-05, and D-06 has landed).
- Existing docs under `docs/user` and `docs/engine` contain useful context, but source comments, manifests, benches, and tests were treated as primary evidence.
- Future agents should profile before changing algorithms or memory models, especially in transform/CXL eval, record/value storage, combine joins, memory arbitration, spill, and format IO.

### Private grouped debugger allocation probes

Run the following in isolation. The test allocator is global to the library test process when both features are enabled. Ordinary runtime builds retain their allocator.

```sh
cargo test --offline --locked -p clinker-exec --lib --features debugger,bench-alloc -- \
  --ignored retained_and_temporary_allocations_fit_the_group_grant \
  measured_restoration_fits_the_frame_reservation --test-threads=1 --nocapture
```

The frame probe measures allocations during decode, grant estimation and restoration with nested maps, arrays and up to 64 record variables. The evaluator probe measures cold and reused Reshape on unsorted data, including row copies, mutations and synthetic children, followed by a descending Cull over the same rows. It checks the post-drop cache and the additional Cull allocation while the earlier grants are held. This deliberately stresses overlapping reservations. The production operators also exchange sealed pages between stages.

The allocator sums allocation sizes and positive growth deltas during an interval. It ignores frees in that sum and records net outstanding bytes separately. It cannot measure allocator overhead or overlap inside realloc. Keep process sampling, spill, pressure and throughput checks separate.
