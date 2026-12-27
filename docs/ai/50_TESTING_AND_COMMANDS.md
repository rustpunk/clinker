# AI Onboarding: Testing And Commands

Verified against origin/main cf6609b9 (2026-07-24).

Purpose: Give future Codex sessions a practical, current command guide for building, testing, linting, documenting, and validating Clinker changes.

Status labels:

- **Verified** means this Codex session ran the command successfully in this workspace.
- **Inferred** means the command is supported by repository config, CI, manifests, or docs, but this session did not run it successfully end to end.
- **Environment-dependent** means the command is valid but needs permissions, host tools, OS support, or higher resource limits than a restricted sandbox may provide.

## 1. Required Tools

- **Verified:** `rust-toolchain.toml` pins Rust `1.91` with `clippy` and `rustfmt`.
- **Verified:** `cargo`, `rustc`, and `rustfmt` were available from `~/.cargo/bin`.
- **Verified:** `cargo-deny` was available and `cargo deny check` passed outside the filesystem sandbox.
- **Verified:** `mdbook` was available and both mdBook projects built successfully.
- **Inferred:** There is no root `Makefile`, `justfile`, `package.json`, `trunk.toml`, Vite config, Netlify config, or Vercel config in the discovered workspace.

## 2. Basic Build Command

```bash
cargo build --workspace --locked --offline
```

Status: **Verified.**

Use `cargo build --workspace` when online dependency resolution is acceptable. The locked/offline variant is better for Codex sessions when `Cargo.lock` and the local cargo cache are already present.

## 3. Fast Check Command

```bash
cargo check --workspace --locked --offline
```

Status: **Verified.**

This is the best first compile signal after ordinary code edits. It does not compile benches or run tests.

For bench call-site compile coverage:

```bash
cargo check --benches --workspace --locked --offline
```

Status: **Verified.**

CI runs the non-locked online form:

```bash
cargo check --benches --workspace
```

Status: **Inferred from CI.**

## 4. Full Test Command

```bash
# Raise the file-descriptor soft limit to the 65536 floor the spill tests
# need. Raise-only by construction: the body runs only when the current
# soft limit is below the floor, and both targets are >= the current soft
# limit — so an already-sufficient limit is never lowered. `-S` is
# load-bearing: a bare `ulimit -n N` sets the soft AND the hard limit, and
# an unprivileged process can never raise a hard limit back.
if [ "$(ulimit -Sn)" != unlimited ] && [ "$(ulimit -Sn)" -lt 65536 ]; then
  ulimit -S -n 65536 2>/dev/null || ulimit -S -n "$(ulimit -Hn)"
fi

cargo test --workspace --locked --offline
```

Status: **Verified outside the sandbox.**

Why the fd floor matters: the spill path opens up to `MERGE_FAN_IN` = 64
readers per active k-way merge pass
(`crates/clinker-exec/src/pipeline/spill_merge.rs`), and grace-hash holds
one open probe-spill writer per on-disk partition
(`crates/clinker-exec/src/pipeline/grace_hash/mod.rs`, `PartitionState::OnDisk`).
`cargo test` multiplies that by the libtest thread count, which defaults to
the core count — so the process-wide peak scales with `nproc`, not with any
single test. Below the floor, spill tests fail with
`Too many open files (os error 24)`, and *which* tests fail varies run to
run: the victim is whichever test opens a file while the process is at the
ceiling.

Measured on a 32-core host (`nproc` = 32), sampling `/proc/<pid>/fd` of the
`clinker-exec` lib test binary about 16 000 times per run across five runs:
the peak concurrent descriptor count is **4165–4222**. Any floor at or below
`4096` is therefore below what the suite actually needs on a host this size.
The floor of `65536` gives roughly 15x headroom over the measured peak,
which absorbs higher core counts — demand scales with
`available_parallelism()`, so a 128-core host lands near ~17 000 and still
fits.

End-to-end confirmation on the same host, running
`cargo test -p clinker-exec --lib --locked --offline`:

| soft `ulimit -n` | result |
|---|---|
| 4096 | FAILED — 868 passed, 2 failed, both `Too many open files (os error 24)` |
| 4096 with `-- --test-threads=4` | FAILED — 868 passed, 2 failed |
| 65536 | ok — 870 passed, 0 failed |

Cutting the thread count does not rescue 4096: a single grace-hash or
cascaded-merge test can sit near the per-operator bound on its own.

On a host that is already at or above the floor the `if` is a no-op, not a
failure: it changes nothing and succeeds, so the block is safe to lift into
a setup script or chain with `&&` without stranding the command after it.

Never write a bare `ulimit -n <n>` before the suite. On a host whose soft
limit already exceeds `<n>` that command *lowers* the limit into the failing
range — following the instruction becomes the cause of the failure it was
meant to prevent.

The `clinker-net` REST e2e tests separately need permission to bind local
sockets; they fail inside the restricted sandbox with
`Operation not permitted` and pass outside it.

CI runs:

```bash
cargo test --workspace
```

Status: **Inferred from CI.**

### Test artifact storage

Cargo compiles every file-level integration-test target as a separate linked
executable. That multiplies full debug information and incremental object
caches across Clinker's large integration matrix. The workspace therefore
uses this repository-wide test profile:

```toml
[profile.test]
debug = "line-tables-only"
incremental = false
```

`line-tables-only` preserves filenames and line numbers in backtraces while
omitting variable and parameter debug data. The setting changes only test
builds; ordinary development and release profiles keep their existing
behavior. When a targeted test needs an interactive debugger, opt back into
full debug information and incremental compilation for that invocation:

```bash
CARGO_PROFILE_TEST_DEBUG=full \
CARGO_PROFILE_TEST_INCREMENTAL=true \
cargo test -p <package> --test <test-target>
```

Keep the override targeted. Applying it to the full workspace recreates the
large artifact footprint the default profile avoids.

Related format-pipeline cases in `clinker-exec` share the `format_pipelines`
integration target instead of relinking the executor graph once per source
file. This reduced that package's Cargo integration targets from 136 to 124
while preserving all 103 format behavior cases as separately named Rust
modules. A topology test fails if a case file is not declared. Run
the complete suite or one case module with:

```bash
cargo test -p clinker-exec --test format_pipelines --locked --offline
cargo test -p clinker-exec --test format_pipelines --locked --offline \
  csv_charset::
```

Files directly under `crates/clinker-exec/tests/` remain automatically
discovered standalone targets. Cases intentionally grouped into the shared
harness live under `crates/clinker-exec/tests/format_pipelines/`; adding a new
file there also requires declaring its module in `format_pipelines.rs`.

In isolated cold targets on one Linux host, compiling only these thirteen
cases with `--no-run` used 2,319,033,679 bytes as separate targets and
944,084,479 bytes as the shared target, a 59.3% reduction for this slice. The
measurement includes the common dependency graph in both targets; it is disk
evidence, not a cross-host timing guarantee.

Package-only and workspace-wide commands can resolve different feature graphs,
so running both into one target directory may retain two hash families for the
same tests. In the same measurement session, a package-only `clinker-exec`
gate followed by the workspace gate left 125 superseded executables totaling
13,118,563,912 bytes. On a space-constrained machine, keep narrow iteration in
a disposable target and clean that target before starting the workspace gate:

```bash
CARGO_TARGET_DIR=target/package-iteration \
  cargo test -p clinker-exec --test format_pipelines --locked --offline
CARGO_TARGET_DIR=target/package-iteration cargo clean
cargo test --workspace --locked --offline
```

Use a task-specific target path and clean only that generated directory; do
not clean a shared target that another worktree or process is using.

There is at least one intentionally ignored slow test:

```bash
cargo test -p clinker-bench-support -- --ignored
```

Status: **Inferred.** The ignored XML generator test says it generates about 600 MB.

## 5. Per-Crate Test Commands

Workspace packages from `cargo metadata --no-deps`:

```bash
cargo test -p clinker-record
cargo test -p clinker-bench-support
cargo test -p cxl
cargo test -p cxl-cli
cargo test -p clinker-format
cargo test -p clinker-core-types
cargo test -p clinker-plan
cargo test -p clinker-exec --features test-utils
cargo test -p clinker-channel
cargo test -p clinker-net
cargo test -p clinker
cargo test -p clinker-schema
cargo test -p clinker-lineage
cargo test -p clinker-benchmarks
cargo test -p clinker-scenarios
```

The scenario corpus gate is a `clinker` integration test, because
`CARGO_BIN_EXE_clinker` is only defined for that package:

```bash
cargo test -p clinker --test scenarios
```

It generates each scenario's input into a temporary directory, runs the real
CLI, and byte-compares every output against the committed goldens under
`examples/scenarios/*/expected/`. To re-bless after an intended change:

```bash
UPDATE_SCENARIO_GOLDENS=1 cargo test -p clinker --test scenarios -- --nocapture
```

`--nocapture` is required — libtest swallows stdout on a passing test, and a
re-bless run passes, so without it the input digest to paste back into the
harness's `GATES` table is never printed.

Status: **Inferred for the exact per-crate commands.** The full workspace test command above covered these packages successfully outside the sandbox at a soft fd limit of 65536 or higher.

`clinker-exec`'s integration tests use items that exist only with its
`test-utils` feature (the memory test levers below, the dispatch fault
guards). Those tests are compiled out without the feature, so a per-crate
gate without it passes while skipping them. Every `clinker-exec` gate
therefore names the feature:

```bash
cargo test --locked --offline -p clinker-exec --features test-utils
```

The workspace command already enables it: `clinker` and `clinker-net`
dev-depend on `clinker-exec` with `test-utils`, and Cargo unifies the
feature across the workspace build. A test that uses a `test-utils` item
carries `#[cfg(feature = "test-utils")]` on that item, or on its file when
every test in the file needs the feature.

### Deferred composition outputs and windows

Run these with the descriptor setup in section 4.

```bash
cargo test --locked --offline -p clinker-plan --lib deferred_region
cargo test --locked --offline -p clinker-plan --lib plan_time_window_root
cargo test --locked --offline -p clinker-exec --features test-utils \
  --test composition_outputs --test window_input_rows --test cull_pipeline \
  --test correlated_dlq_retract -- --test-threads=1
```

Check the deferred Aggregate's projected columns with a caller window that
uses its keys only in `group_by` and `sort_by`. An intervening Cull requires
every column and can hide missing window demand. Test its kept and removed
ports separately, including an empty port forwarded by a nested call.
Check the commit iteration count and the rows indexed after a rejection.
Independent reruns alone do not exercise a second commit iteration.
Use `per_stage_spill_bytes_written` to distinguish a spill at the Cull from
one elsewhere in the pipeline.

### Memory test levers

A test that needs memory pressure does not lower `memory.limit` below what
a real process can run in; the startup check (E312) refuses such a limit.
It keeps `memory.limit` ample and uses the test levers on
`PipelineRunParams::memory_test`, a `MemoryTestOverrides`:

- `MemoryTestOverrides::default().with_ledger_capacity(bytes)` holds the
  run's ledger to `bytes`. The run enforces the smaller of that and
  `memory.limit`: spill and resume thresholds, operator budgets and the
  bytes `reserve` grants against all follow it, while E312 still judges
  `memory.limit`. It never raises the limit. The report's
  `memory_limit_bytes` states the limit the run enforced, and the shared
  pressure helper (`tests/common/memory_pressure.rs`) checks a test's
  claimed limit against it.
- In-process runs judge `memory.limit` against an injected baseline of
  16 MiB (`IN_PROCESS_BASELINE_BYTES`) rather than the resident memory of a
  process shared with every sibling test. That is the `Default` whenever
  `clinker-exec` is built for tests or with `test-utils`.
  `with_baseline_rss(bytes)` injects another figure; `with_process_memory()`
  measures instead. Without those builds `Default` is
  `MemoryTestOverrides::process()`, which measures and overrides nothing.
- `with_no_process_memory()` makes the run read no process memory, as on a
  target where the resident reading is unavailable, so only the charged
  total can trip a limit (`MemoryArbitrator::read_no_process_memory` sets
  the same on an arbitrator a test builds). Use it to test what a charged
  hard-limit check does under a small ledger capacity: an in-process test's
  resident memory, shared with the harness and sibling tests, otherwise
  trips the process reading first. It exists only in the builds above.
- `MemoryArbitrator::force_shortfall_once(matcher, nth)` on an arbitrator a
  test builds itself makes the `nth` (from 1) charge by a requester whose
  label `matcher` accepts fall short, as a real shortage would, and marks
  the refusal forced (`Shortfall::forced`). On such an arbitrator every
  checked charge path counts: `reserve`, `Grant::try_grow` and a handle's
  `try_grow` / `try_resize`. A due firing waits for a charge whose requester
  holds resident bytes. `.times(n)` and `.every(k)` repeat it `n` times, `k`
  matching charges apart (`MemoryArbitrator::arm_forced_shortfall` arms such
  a value directly), and `.fired()` is a shared counter of its firings.
  Every other charge takes the real path. This is the supported use in this
  build.
- `with_forced_shortfall(...)` arms the same lever for a whole run, but in a
  run node state charges its handles through the unchecked forms, so the arm
  reaches only a Source's record allocations. Nothing answers that refusal,
  and the run fails with a budget error rather than spilling. The run-level
  uses (a test that spills a whole unit and then reloads it, where no
  capacity both forces the spill and admits the reload; and a
  spill-path-equivalence test run twice at one ample limit) need a run whose
  requester can answer a forced refusal, which arrives with the waiting
  work for requesters off the walk
  ([#1247](https://github.com/rustpunk/clinker/issues/1247)).
- Pick the lever by what the test proves:
  - a pressure pair is a derived ledger capacity and an input several
    times larger than it;
  - a run-level path test (an ample limit and a targeted forced spill,
    checked per node) waits for the same off-walk waiting work
    ([#1247](https://github.com/rustpunk/clinker/issues/1247)); until then
    a path is forced on an arbitrator the test builds itself.
- `CLINKER_TEST_LEDGER_CAPACITY=<bytes>` (a plain byte count) is the same
  capacity for a subprocess test of the debug `clinker` binary. Set it on
  the child `Command`, never on the test process. Release builds do not
  read it.

CLI tests run the real binary, which always measures its own process
memory: the CLI passes `MemoryTestOverrides::process()` explicitly, so the
in-process default never reaches it even though `cargo test` builds the
executor with `test-utils`. The product bench harness does the same.

Targeted examples:

```bash
cargo test -p cxl --locked --offline
cargo test -p clinker-exec --lib --locked --offline executor::tests::spill_dir_unavailable_midrun::unarmed_seam_lets_a_real_spilling_run_complete -- --exact
```

Status: **Verified.** The second command needs the section 4 fd floor: it
failed at `ulimit -n 1024` and passes at 65536. Apply the raise-only
snippet from section 4 first rather than prefixing a fixed `ulimit -n`.

The optional machine protocol and external child-process boundary have two
focused real-binary gates:

```bash
cargo test --locked --offline -p clinker --test machine_supervision
cargo test --locked --offline -p clinker --test machine_protocol_cli
```

Status: **Verified.** The first gate proves concurrent bounded pipe drains,
explicit deadline escalation, direct-child reaping, fail-closed terminal/status
reconciliation, unchanged finals after control loss, and fresh-process retry.
The second pins the schema, identity, lifecycle, typed failure, cancellation,
DLQ, and publication-event contract.

## 6. Formatting Command

```bash
cargo fmt --all --check
```

Status: **Verified.**

To fix formatting locally:

```bash
cargo fmt --all
```

Status: **Inferred.** Do not run the fixing form unless formatting edits are in scope.

## 7. Linting Command

CI intentionally runs both clippy passes:

```bash
cargo clippy --workspace --locked --offline -- -D warnings
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
```

Status: **Verified.**

The first pass omits `--all-targets` so dead code referenced only from tests still fails. The second pass adds tests, benches, and examples.

CI runs the online forms:

```bash
cargo clippy --workspace -- -D warnings
cargo clippy --workspace --all-targets -- -D warnings
```

Status: **Inferred from CI.**

Dependency/license/advisory audit:

```bash
cargo deny check
```

Status: **Verified outside the filesystem sandbox.** In the sandbox it failed to acquire `~/.cargo/advisory-dbs/db.lock` because that path was read-only. The successful run emitted warnings about duplicate allowed dependencies and stale ignore/allow config, but exited 0 with `advisories ok, bans ok, licenses ok, sources ok`.

## 7.1. Dependency Policy

The shared-failure dependency gate is a detached Rust tool with its own locked
manifest under `tools/dependency-policy`. It is excluded from workspace membership
and does not add a runtime dependency to Clinker.

```bash
cargo fmt --manifest-path tools/dependency-policy/Cargo.toml --all -- --check
cargo clippy --manifest-path tools/dependency-policy/Cargo.toml --all-targets --locked --offline -- -D warnings
cargo test --manifest-path tools/dependency-policy/Cargo.toml --locked --offline
cargo run --manifest-path tools/dependency-policy/Cargo.toml --locked --offline -- --scope final --root .
```

Status: **Verified.** The checker uses `syn` and fails closed on unresolved or
unsupported production Rust rather than falling back to text parsing.

## 7.2. Release Policy

Release, workflow, filesystem, repository-control, and evidence policy live in
the detached Rust tool under `tools/release-policy`. The repository has no Python
implementation or fallback for these gates.

```bash
cargo fmt --manifest-path tools/release-policy/Cargo.toml --all -- --check
cargo clippy --manifest-path tools/release-policy/Cargo.toml --all-targets --locked --offline -- -D warnings
cargo test --manifest-path tools/release-policy/Cargo.toml --locked --offline
cargo test -p clinker --test attempt_publication --locked --offline
cargo test -p clinker --test output_containment --locked --offline
cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- workflow verify
cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- boundary audit --scope rust-only --root .
cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- filesystem self-test
cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- ci change-scope --event pull_request
```

Status: **Verified.** The Rust-only audit checks the real repository as well as
negative fixtures, and the compatibility scripts perform one unchanged Rust
delegation without carrying policy semantics.

`filesystem self-test` validates the direct two-profile hosted-runner topology,
including unconditional teardown followed by unconditional bounded evidence
upload. Local tests validate the strict
`clinker.filesystem-matrix-evidence/3` parser and reject legacy, unknown,
missing, or truncated lifecycle, stage, capacity, operator, recovery,
persistence, production admission-lock, and teardown proof. Actual
NFSv4.1/SMB3.1.1 interruption, independent-process count/byte contention, and
mounted `ENOSPC` certification run only in the privileged `filesystem-matrix`
job; an ordinary local run cannot create positive support evidence. Injected
`EDQUOT` remains non-qualifying seam coverage.

The tag workflow builds and smoke-tests `clinker` and `cxl` on each native
runner, then transfers only those exact executables to the Ubuntu assembly
job. The assembly job runs the detached policy tool to create and verify all
four deterministic archives, attest the final archive subjects, and stage the
private candidate. The policy tool is therefore not a Windows build
dependency; platform-specific release jobs do not duplicate its Unix process,
locking, or filesystem controls.

Candidate authorization deliberately precedes the build and contains only
values knowable before the protected tag exists. Validate that record, create
the tag, and reread the protected ref with the same immutable authorization:

```bash
cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- \
  decision validate \
  --authorization-schema scripts/release/release-candidate-authorization.schema.json \
  --authorization-record path/to/authorization.json \
  --require-authorization-id release-candidate-authorization \
  --require-authorized

cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- \
  publication create-candidate-tag \
  --repo rustpunk/clinker \
  --authorization-record path/to/authorization.json \
  --authorization-schema scripts/release/release-candidate-authorization.schema.json \
  --deadline-seconds 120

cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- \
  publication resolve-protected-ref \
  --repo rustpunk/clinker \
  --authorization-record path/to/authorization.json \
  --authorization-schema scripts/release/release-candidate-authorization.schema.json \
  --deadline-seconds 120
```

After the tag workflow has staged and freshly reread the private draft, derive
candidate evidence from the observed release ID, workflow run, checksums, and
archive bytes. A maintainer can then accept that exact evidence in the
candidate decision; neither the release ID nor artifact digests are guessed in
the pre-build authorization.

```bash
cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- \
  release verify \
  --repo rustpunk/clinker \
  --authorization-record path/to/authorization.json \
  --authorization-schema scripts/release/release-candidate-authorization.schema.json \
  --require-private \
  --fresh-download \
  --evidence-kind candidate \
  --evidence-schema scripts/release/release-evidence.schema.json \
  --evidence-manifest target/release-policy/candidate-evidence.json

cargo run --quiet --manifest-path tools/release-policy/Cargo.toml --locked --offline -- \
  decision validate \
  --schema scripts/release/release-decision.schema.json \
  --record path/to/candidate-decision.json \
  --authorization-schema scripts/release/release-candidate-authorization.schema.json \
  --authorization-record path/to/authorization.json \
  --candidate-evidence target/release-policy/candidate-evidence.json \
  --require-accepted
```

## 7.3. Phase 3 Recovery Matrix

Run the following commands separately, in order, and stop on the first nonzero
result. The command tokens are the recovery evidence contract; do not replace a
focused target with an alias, a broader suite, or a merged command. Before the
executor-heavy targets, apply the raise-only file-descriptor setup from section
4. The OTLP integration target binds local sockets and may require ordinary host
permissions outside a restricted sandbox.

1. Semantic plan identity is versioned separately from the byte-oriented
   pipeline hash and changes with effective typed semantics and admitted
   dependency content:

   ```bash
   cargo test --locked --offline -p clinker-plan semantic_fingerprint
   ```

2. Shared typed failures expose exact category and retry advice without parsing
   rendered diagnostics or exit status:

   ```bash
   cargo test --locked --offline -p clinker-core-types --test failure_classification
   ```

3. One explicitly selected machine protocol owns stdout, preserves standalone
   behavior, bounds its records, and reports typed lifecycle and publication
   truth:

   ```bash
   cargo test --locked --offline -p clinker --test machine_protocol_cli
   ```

4. The approved Linux direct-child capability delivers actual SIGTERM, keeps
   both pipes draining through a distinct grace interval, forces only after
   expiry, reaps the child, and retries in a fresh process:

   ```bash
   cargo test --locked --offline -p clinker --test machine_supervision
   ```

5. Attempt publication remains coupled to cancellation arbitration and the
   current attempt ledger, including retained failed-attempt and visible-final
   truth:

   ```bash
   cargo test --locked --offline -p clinker --test attempt_publication
   ```

6. The ordinary standalone `run` command remains the default surface and does
   not require machine supervision:

   ```bash
   cargo run --locked --offline -p clinker -- run --help
   ```

7. All twelve production-reachable dispatcher boundaries return the exact
   typed status before effects and retain D-15 failed-attempt evidence without
   changing intended finals:

   ```bash
   cargo test --locked -p clinker-exec --features test-utils --test invariant_errors -- --nocapture
   ```

8. Workspace observability accepts only strict secret-free raw configuration
   and finite telemetry and independent-lineage bounds; structured endpoint
   admission remains outside the planner:

   ```bash
   cargo test --locked -p clinker-plan --test observability_config
   ```

9. Transform-authored logs, metrics, and traces use bounded static event
   declarations, explicit requested fields, and no retired routing or message
   interpolation surface:

   ```bash
   cargo test --locked -p clinker-plan --test transform_observability
   ```

10. The sole structured endpoint boundary admits one HTTPS origin, derives only
    the fixed logs, metrics, and traces routes, and enforces finite OTLP/HTTP
    request, response, retry, and shutdown bounds:

    ```bash
    cargo test --locked -p clinker-net --test otlp_http
    ```

11. Phase 1 D-42 external lineage uses canonical or catalog collection identity
    with standard input/output subset and authorized symlinks facets, never an
    implicit worker path:

    ```bash
    cargo test --locked -p clinker-lineage --test logical_identity
    ```

12. Phase 1 D-41 lifecycle facts and external lineage delivery remain shared in
    identity but independent in byte capacity, worker, deadline, counters, and
    bounded or hung-sink outcome:

    ```bash
    cargo test --locked -p clinker-lineage --test lifecycle_delivery
    ```

13. Fixed executor telemetry produces real privacy-gated logs, metrics, and
    traces without changing ETL, DLQ, or publication authority:

    ```bash
    cargo test --locked -p clinker-exec --test observability_isolation
    ```

14. The CLI preserves Phase 1 D-42 identity and facet policy through preflight,
    correlation, static output, and bounded external lineage delivery:

    ```bash
    cargo test --locked -p clinker --test lineage_cli
    ```

15. The CLI cross-signal matrix keeps OTLP and OpenLineage failures independent
    while authoritative outputs, DLQ, status, machine truth, publication, and
    retained attempt evidence remain unchanged:

    ```bash
    cargo test --locked -p clinker --test observability_isolation
    ```

16. The final dependency policy permits only the approved shared-failure edges
    and consumer use of `FailureClassification`, `FailureCategory`, and
    `RetryAdvice`, with no product orchestrator runtime:

    ```bash
    cargo run --manifest-path tools/dependency-policy/Cargo.toml --locked --offline -- --scope final --root .
    ```

17. The repository-owned AI documentation structure, links, contract tables,
    and ownership references remain valid:

    ```bash
    bash scripts/check-ai-docs.sh
    ```

18. The user-facing operator and pipeline contract renders successfully:

    ```bash
    mdbook build docs/user
    ```

19. The engine contract renders successfully:

    ```bash
    mdbook build docs/engine
    ```

20. All tracked Rust remains formatted:

    ```bash
    cargo fmt --all --check
    ```

21. The complete working-tree diff has no whitespace errors:

    ```bash
    git diff --check
    ```

## 8. Docs Generation Command

Rust API docs:

```bash
cargo doc --workspace --no-deps --locked --offline
```

Status: **Verified.**

This generated docs successfully but emitted rustdoc warnings for broken/private intra-doc links, invalid HTML tags, and bare URLs. Treat warnings as cleanup work if touching nearby docs, but this command currently exits 0.

User guide mdBook:

```bash
mdbook build docs/user -d target/mdbook/user
```

Status: **Verified.**

Engine internals mdBook:

```bash
mdbook build docs/engine -d target/mdbook/engine
```

Status: **Verified.**

After building either book, validate every chapter-page local `href` target and
fragment in the generated HTML:

```bash
bash scripts/check-ai-docs.sh --check-rendered-links \
  target/mdbook/user target/mdbook/engine
```

Status: **Verified.** External URLs remain outside this offline post-build
check; they follow the scheduled, cached policy described in section 12. The
derived `print.html` concatenation is excluded because mdBook rewrites all
chapter links into one document, where duplicate heading IDs do not preserve
the chapter-local fragment model.

## 9. Example/Demo Commands

CLI help:

```bash
cargo run --locked --offline -p clinker -- --help
cargo run --locked --offline -p cxl-cli -- --help
```

Status: **Verified.**

Common pipeline commands from `CLAUDE.md` and user docs:

```bash
cargo run -p clinker -- run examples/pipelines/customer_etl.yaml --explain
# Lineage commands require an explicit [observability.lineage] identity policy
# in the workspace clinker.toml; see docs/user/src/ops/lineage.md.
cargo run -p clinker -- run examples/pipelines/customer_etl.yaml --lineage -
cargo run -p clinker -- run examples/pipelines/customer_etl.yaml --dry-run -n 10
cargo run -p clinker -- run examples/pipelines/tumbling_clicks.yaml
cargo run -p clinker -- run examples/pipelines/hopping_sliding_5m_1h.yaml
cargo run -p clinker -- run examples/pipelines/scd_type2.yaml
cargo run -p clinker -- explain --code E103
cargo run -p cxl-cli -- check transform.cxl
cargo run -p cxl-cli -- eval -e 'emit result = 1 + 2'
cargo run -p cxl-cli -- fmt transform.cxl
```

Status: **Inferred.** This session did not execute pipeline examples because many write outputs or depend on specific fixture context. Prefer `--explain` or `--dry-run` first when validating examples.

## 10. Website/Docs Commands

The repo has two mdBook configs:

- `docs/user/book.toml`
- `docs/engine/book.toml`

Build commands are listed in section 8 and are **Verified**.

No website deployment config was discovered for Netlify, Vercel, Vite, Trunk, npm, or pnpm. A generated `docs/book/index.html` exists, but no deployment command was found in CI.

Status: **Inferred from file discovery.**

## 11. Benchmark/Performance Commands

CI bench gates (local `--locked --offline` variants; CI runs the plain online
forms shown in section 12):

```bash
cargo check --benches --workspace --locked --offline
cargo check --features bench-alloc -p clinker-benchmarks --locked --offline
cargo test --benches -p clinker-benchmarks --locked --offline
```

Status: **Verified.**

The `cargo test --benches -p clinker-benchmarks` command is not just a compile
check. It executes every discovered benchmark pipeline once at Small scale and
fails on planning or runtime errors. Real `cargo bench` invocations retain the
Small, Medium, and Large Criterion timing matrix.

Benchmark targets from `cargo metadata`:

```bash
cargo bench -p clinker-record --bench record_ops
cargo bench -p cxl --bench eval
cargo bench -p cxl --bench parse
cargo bench -p clinker-format --bench io_throughput
cargo bench -p clinker-exec --bench aggregate_table
cargo bench -p clinker-exec --bench arbitration_poll
cargo bench -p clinker-exec --bench arena
cargo bench -p clinker-exec --bench combine
cargo bench -p clinker-exec --bench combine_grace_hash
cargo bench -p clinker-exec --bench combine_iejoin
cargo bench -p clinker-exec --bench combine_nary_3input
cargo bench -p clinker-exec --bench composition
cargo bench -p clinker-exec --bench deferred_buffer_pruning
cargo bench -p clinker-exec --bench parallel
cargo bench -p clinker-exec --bench pipeline
cargo bench -p clinker-exec --bench provenance
cargo bench -p clinker-exec --bench sort
cargo bench -p clinker-exec --bench spill_compression
cargo bench -p clinker-exec --bench window
cargo bench -p clinker-channel --bench channel_merge
cargo bench -p clinker-benchmarks --bench e2e_matrix
cargo bench -p clinker-benchmarks --features bench-xlarge --bench e2e_xlarge
```

Status: **Inferred.** This session did not run Criterion benchmark measurements.

### When a change needs measured performance evidence

Most changes need only the CI bench gates above. They make no speed claim, and
the gates already prove every benchmark pipeline still plans and runs.

Measure timings only when a change claims a speed-up, or when it touches a hot
path where a slowdown is the risk: sort, spill, join, aggregation, record
encoding, or the walk. Then size the measurement to the claim. Time only the
bench IDs the change touches. Prefer a group that times the changed step alone
over an end-to-end group, which dilutes a step-level change with setup work.

Measure on the shared development host as it is. Production hosts are not
quiet either, and a gain that appears only on an idle machine does not reach
users. Noise does mean that results from different sessions cannot be
compared:

- Build the reference binary and the change binary once each. Give each
  session its own `CRITERION_HOME` and a fixed CPU pin: on a
  multi-cache-domain CPU, one L3 domain, and the same domain for every run of
  a session.
- Interleave the arms in one session, as three blocks of reference, change,
  change, reference. Each block saves a unique baseline name.
- Set the noise floor from the same session's reference-against-reference
  pairs: take each benchmark's median across the three blocks, then the
  largest of those medians, and never go below 2%. A single stray process run
  then cannot inflate it. Call an ID faster or slower only when all six
  change-against-reference ratios agree beyond that floor.
- Never compare against a baseline saved in an earlier session. On the
  development host the same code has drifted 24–92% within a day under memory
  pressure. Criterion's own confidence interval is computed within a run and
  cannot see that drift.
- Record the CPU pin, its L3 size, the governor, and `free -g` in each log
  header.

When the direction of a change's effect follows from its design — it does
strictly less of a countable kind of work, such as fewer hash computations,
fewer comparisons or fewer bytes copied — decide it on the design and an exact
counting test, not on a timing. The test counts that work through a seam the
code already has, such as a counting hasher, asserts the exact figure, and is
shown to fail on the previous code. Timing then serves only as a
no-regression guard in more than one cache regime: on a CPU with several cache
domains, one interleaved session pinned to each. The change stops if any
benchmark is classified slower. Magnitudes measured on one machine are
reported, never used as an adoption gate, because how much time removed work
saves depends on cache size and memory latency relative to the working set,
and differs between machines even when the direction does not.

## 12. Commands Codex Should Run Before Claiming Success

For AI onboarding docs-only changes under `docs/ai/`, run the pinned
repository-owned offline gate and scope the whitespace check to the files the
change owns:

```bash
bash scripts/check-ai-docs.sh
git diff --check -- docs/ai/<changed-file>.md docs/ai/<other-changed-file>.md
```

Status: **Verified.** The same `bash scripts/check-ai-docs.sh` command blocks
CI. It recursively checks `docs/ai/**/*.md` offline for the selected GitHub
Flavored Markdown structure, local targets, GitHub heading fragments, and the
production-contract schema and coverage. It installs no package and makes no
network request. D-52's authoritative status and ownership are in the
[production-contract register](15_PRODUCTION_CONTRACTS.md). The scoped
`git diff --check -- ...` remains required for the exact owned files; avoid an
unscoped check when unrelated working-tree edits are present.

External URLs are intentionally outside the blocking offline gate. D-52 assigns
them to a scheduled, cached, non-blocking check so network availability cannot
become a merge requirement. No external-link package, third-party action, or
specific implementation is pre-approved by that boundary.

For user or engine mdBook documentation changes, run the relevant book build:

```bash
mdbook build docs/user -d target/mdbook/user
mdbook build docs/engine -d target/mdbook/engine
bash scripts/check-ai-docs.sh --check-rendered-links \
  target/mdbook/user target/mdbook/engine
```

Status: **Verified.** Run the mdBook command relevant to the docs changed; run
both if shared docs/theme or cross-book docs changed. `cargo fmt --all --check`
is not required for pure Markdown edits unless Rust source or generated Rust
docs are touched. Rust tests are likewise reserved for executable, generated,
or code-coupled documentation; ordinary prose-only AI or book edits use the
documentation gates above.

For Rust code changes:

```bash
cargo fmt --all --check
cargo check --workspace --locked --offline
cargo clippy --workspace --locked --offline -- -D warnings
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo test --workspace --locked --offline
```

Status: **Verified outside the sandbox for the full test command.** Apply
the raise-only fd snippet from section 4 before the test command; the
spill tests need a soft `ulimit -n` of at least the 65536 floor. If REST e2e tests
are involved, the full test command may need unsandboxed localhost socket
access.

For sprint-closing / CI parity:

```bash
cargo fmt --all --check
cargo clippy --workspace -- -D warnings
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo check --benches --workspace
cargo check --features bench-alloc -p clinker-benchmarks
cargo test --benches -p clinker-benchmarks
cargo deny check
```

CI's `check` job additionally smoke-checks every example pipeline: it builds
the CLI (`cargo build --locked -p clinker`) and runs each
`examples/pipelines/*.yaml` through `clinker ... --explain`
(`.github/workflows/ci.yml`, "Smoke-check example pipelines" step). If a change
touches example pipelines, plan/config validation, or CLI explain behavior,
run that smoke pass locally before pushing.

A pull request or push that changes only files under `docs/` takes a shorter
path. The `changes` job runs `ci change-scope` from `tools/release-policy`,
which reports two flags:

- `docs_only=true` (every path under `docs/`) skips `test-windows`,
  `test-macos`, `cross-platform`, `deny`, `Build portability`, and the `check`
  job's rustfmt, clippy, example-smoke, scenario, and bench steps. The Linux
  `cargo test --workspace` still runs, because Rust code reads `docs/explain/`
  (compiled into the binary) and `docs/ai/` (the crate map and architecture
  pages).
- `book_only=true` (every path under `docs/user/`, `docs/engine/`, or
  `docs/theme/`, which no Rust code reads) also skips the Rust toolchain and the
  Linux test suite.

Every docs-only change still runs the AI documentation check (it validates
links into the books), both policy jobs, and the filesystem matrix, whose
evidence a release of that exact commit requires. Any other path, including
root Markdown files and `examples/`, runs the full workflow, as does a manual
dispatch or any case the classifier cannot establish. The workflow trust gate
pins the guard expressions and which jobs and steps may skip.

Two lints read book pages and do not run for a book-only change:
`sink_surface` scans all of `docs/` for retired sink spellings, and
`mdbook_navigation` checks the book's `SUMMARY.md` and the Sink and Output
pages. A book change that breaks either, or that only Windows or macOS would
reject, is caught by the next full run, not its own. Run
`cargo test -p clinker --test sink_surface --test mdbook_navigation` locally
before pushing a change to those pages.

Status: **Inferred from CI for the exact online forms.** Locked/offline variants of all Rust compile/test/bench commands above were verified where practical; `cargo deny check` was verified outside the filesystem sandbox.

## 13. Expensive, Flaky, Or Environment-Dependent Commands

- **Environment-dependent:** `cargo test --workspace` needs local socket permission for `clinker-net` REST e2e tests. The restricted sandbox produced `Operation not permitted`; the unsandboxed run passed.
- **Environment-dependent:** spill-heavy tests need a soft `ulimit -n` of at least 65536; demand scales with the libtest thread count, which defaults to the core count. At 1024 a `clinker-exec` spill test fails with `Too many open files (os error 24)`; at 4096 on a 32-core host two do, because the measured peak there is 4165-4222 descriptors. Raise the limit with the raise-only snippet in section 4 — a bare `ulimit -n <n>` lowers an already-higher limit into the failing range. CI is unaffected: `.github/workflows/ci.yml` sets no `ulimit`, so every job inherits the runner default.
- **Broader than a compile check:** `cargo test --benches -p clinker-benchmarks`
  executes one Small-scale e2e preflight for every discovered benchmark
  pipeline. Real Criterion measurements remain substantially more expensive.
- **Expensive:** `cargo bench ...` runs real Criterion measurements and should be reserved for performance-sensitive changes.
- **Expensive:** `cargo test -- --ignored` includes at least one XML generator test that reports generating about 600 MB.
- **Environment-dependent:** cross-target checks in CI require Rust targets `x86_64-pc-windows-msvc` and `aarch64-apple-darwin`; native Windows/macOS CI runs `cargo test --workspace`.

## 14. Troubleshooting Common Failures

- `Too many open files (os error 24)` in spill tests: check `ulimit -Sn`. It must be at least the 65536 floor (see section 4 for the measurement behind it and the headroom it carries); raise it with the raise-only snippet there. Do not prefix a fixed `ulimit -n <n>` — that lowers an already-sufficient limit. If the hard limit (`ulimit -Hn`) is itself below the floor, raise the hard limit at the OS level or cut the parallelism with `cargo test -- --test-threads=<n>`; fewer threads reduces the demand but does not remove it, because a single grace-hash or cascaded-merge test can be near the per-operator bound on its own.
- A `proptest` failure caused by fd exhaustion writes a regression seed under `crates/clinker-exec/proptest-regressions/` and asks you to commit it. **Do not.** Replayed at a healthy fd limit those seeds pass — they are environment artifacts, not counterexamples, and committing one adds permanent noise implying a bug that does not exist. Delete the file, fix the fd limit, and re-run. The tracked regression files are `pipeline/iejoin.txt`, `pipeline/sort_key.txt`, and `pipeline/sort_merge_join.txt`; anything else appearing after a `Too many open files` run is an artifact.
- `Operation not permitted` in `crates/clinker-net/tests/rest_executor_e2e.rs`: the test likely cannot bind a local socket in the sandbox. Rerun outside the sandbox or in normal CI.
- `cargo deny check` cannot acquire `~/.cargo/advisory-dbs/db.lock`: the filesystem sandbox is read-only for that cargo advisory DB path. Rerun with permission to write/read the cargo advisory database.
- `cargo test --workspace` can run for a long time: the workspace has a large test suite with many integration tests. Use `cargo test -p <package>` or an exact test filter while iterating.
- `cargo test --benches -p clinker-benchmarks` prints one preflight line per
  discovered pipeline: this is expected. It is CI's executable benchmark
  smoke gate, not a compile-only check; it does not run the Medium or Large
  timing tiers.
- Rustdoc warnings from `cargo doc --workspace --no-deps`: current docs build exits 0 with warnings for broken/private intra-doc links, invalid HTML tags, and bare URLs. Do not treat these warnings as a new failure unless your change introduced them or the command becomes warning-denied.
- A root `README.md` exists (project overview and pillars). For command evidence, still prefer `CLAUDE.md`, `Cargo.toml`, CI, crate manifests, `docs/user`, `docs/engine`, examples, tests, and benches over README prose.

### Debugger build boundary

With dependencies cached, run the following from the workspace root.

```bash
cargo test --offline --locked -p clinker-plan --no-default-features --lib
cargo test --offline --locked -p clinker-plan --features debugger --lib
cargo test --offline --locked -p clinker-plan --features debugger --test debugger_boundaries
cargo test --offline --locked -p clinker-plan --features debugger --test debugger_eligibility
cargo check --offline --locked -p clinker-exec --features debugger
cargo build --offline --locked -p clinker --no-default-features --features lineage
cargo tree --offline --locked -p clinker --no-default-features --features lineage -e normal,features
```

Check that the last tree excludes the debugger feature and network transports. A standalone consumer importing `clinker_plan::plan::debugger::Selector` and `clinker_plan::config::composition::AuthoredNodeAddress` must compile only with the feature enabled. Use separate Cargo invocations so feature unification does not hide a missing gate.

The debugger boundary suite includes preview cuts. Filter with `cargo test --offline --locked -p clinker-plan --features debugger --test debugger_boundaries cuts::` to exercise selection without executing a pipeline.

Check the optional executor and lineage integrations independently.

```sh
cargo test --offline --locked -p clinker-exec --features debugger --test debugger_admission
cargo test --offline --locked -p clinker --no-default-features --features lineage,clinker-plan/debugger --test debugger_isolation
```

A standalone executor consumer importing `executor::debugger` and referencing `RunPolicy::admit_debug_cut` must fail with the feature disabled and compile with it enabled. These checks establish API exclusion and logical admission only.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test debugger_admission batches::` for multi-input display coverage, byte and read limits, integrity checks, cancellation and invalid bindings.

Check the private event format and bounded typed-value traversal separately from execution.

```sh
cargo test --locked --offline -p clinker-exec --features debugger --test debugger_transcript
cargo test --locked --offline -p clinker-exec --features debugger --lib executor::debugger
```

A standalone consumer of `clinker_record::Record::debug_record_vars` must fail to compile without the optional record debugger feature. Check the executor transcript module the same way.

Run the optional private store tests with the existing run arbitrator.

```sh
cargo test --locked --offline -p clinker-exec --features debugger --lib debugger::store
cargo test --locked --offline -p clinker-exec --features debugger --test debugger_store --test memory_consumer_inventory
```

Check identical frame order under pressure and ample memory, zero live spill charges after release, walk reclaim during drain, invalidation on damage, cancellation and quota refusal.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test debugger_store ingress::` to check direct pre-dispatch traversal, the final EOF probe, metadata accounting, version and revision binding and refusal of unsupported inputs. The standalone executor API probe also checks that `RunPolicy::capture_virtual_input` is absent with default features.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test debugger_store sessions::` for private handoff, repeated reads, denied scopes, quota and cancellation. Run `cargo test --offline --locked -p clinker-exec --features debugger --lib debugger::session` for damaged files, idle expiry, revocation and callback unwinding.

Use `cargo test --offline --locked -p clinker-exec --features test-utils --test direct_compiled_plan --test ledger_capacity_override` to check sequential reuse of the supplied plan across an interrupted source read and alternating memory budgets. The direct plan suite also runs without test features. The capacity fixture needs the test-only ledger override.

Run `cargo test --offline --locked -p clinker-plan --features debugger --test debugger_boundaries private_bindings` for the upstream closure and unselected route branches. Run `cargo test --offline --locked -p clinker-exec --features debugger --test debugger_store sealed_manifest` for override precedence, omitted keys, null defaults, float bits, revision rejection and seal invalidation.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test debugger_outcomes` for private observation storage. Fixtures supply recorded results and exercise causal links, unselected branches, empty schemas and counts, invalid routing, terminal limits, spill and private session readback. The empty expansion test also runs the compiled pipeline with in-memory I/O to compare drop rules with executor counters.

Run `cargo test --offline --locked -p clinker-exec --features debugger --lib --test debugger_store --test debugger_outcomes` for private capture comparison. Exercise unchanged revisions with changed rows, hidden routing differences, spilled observations, cancellation, revoked access and damaged storage.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test debugger_dispatch` to compare direct Route and Transform capture with ordinary compiled execution using in-memory CSV readers and writers. Check cancellation, event ceilings, mismatched field roles, forced spill and fail-fast cleanup. Also run `cargo test --locked --offline -p clinker-exec --features test-utils --lib route` and `cargo test --locked --offline -p clinker-exec --test branching` for the ordinary dispatcher.

For Transform dispatch, compare derived values, static inputs, filtered ordinals, fan-out order and expansion failures against the in-memory CSV run. Exercise a limit reached on the final spilled sibling and an empty expansion that leaves a compiled column absent. Run `cargo test --locked --offline -p clinker-exec --features test-utils --lib transform` for the production paths.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test debugger_dispatch inspection::` for display inspection. The tests cover production Route and Transform captures, hidden matches, withheld diagnostics, changed grants, stale identities, spill, limits, precision, containers and revocation.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test debugger_dispatch inspection::baseline` for original execution verification, including recompiled routes, empty snapshots, spilled expansions, policy changes, authorization, cancellation and quota cleanup.

The same baseline tests compare a Transform → inclusive Route → Transform path with an ordinary in-memory run, check exact parents across spill, deny incomplete captures and exercise continuing and fail-fast intermediate errors.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test debugger_dispatch inspection::baseline::before` for before-stage capture. Verify that the target cannot fail the capture, upstream failures still abort it, and a before-stage handle cannot substitute for an after-stage one.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test debugger_dispatch before::composition` for repeated nested calls. The tests compare captured rows with ordinary in-memory execution, reject sibling handle reuse with identical rows and verify refusal of an unsupported upstream composition output.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test debugger_admission --test debugger_dispatch --test debugger_store` for terminal read failures. Cases include empty inputs, multi-arm display cleanup, retry checksums, exact budget boundaries, failed reads after spill and baseline refusal.

Run `cargo test -p clinker-exec --locked --offline --features debugger --test debugger_dispatch equivalent_multi_stage_outcomes` to compare resident and spilled baselines in both directions. The debugger library tests also cover late spill during handoff and damaged session files.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test debugger_dispatch inspection::baseline` for private reconstruction, including empty inputs, logical limits, exact nested values, spill, cancellation, before-stage capture and repeated composition calls. The library test `reconstruction_requires_exact_layout_and_synthetic_context` checks invalid field names, metadata and document context.

The debugger admission, store and dispatch integration tests pin the display, ingress and observation seals. Each fixture checks the actual seal independently before fixing the package version for the golden comparison. Investigate a changed digest against the format and plan identity before updating fixtures. Run `cargo test --locked --offline -p clinker-exec --features debugger --doc debugger::sample` for the display type boundary and `cargo test --locked --offline -p clinker --no-default-features --features lineage,clinker-plan/debugger --test debugger_isolation` for lineage invariance.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test debugger_dispatch inspection::baseline::edit` for edited Transform and Route evidence, baseline precedence, fresh output order, grant boundaries, cancellation and quota refusal.

The edited replay cases also compare full multi-stage evidence with fresh runs after expansion and Route port changes. They exercise zero target inputs, preserved intermediate drops and rejections, changed ancestor refusal and a late event limit after spill.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test preview` and `cargo test --locked --offline -p clinker-exec --features debugger --doc` for the public integration contract and runnable example. Rustdoc needs an executable temporary directory.

### Preview qualification

Run `cargo test --locked --offline -p clinker-exec --features debugger --test preview` from the workspace. The external consumer in `tests/preview/qualification.rs` imports the public preview API through its parent. It captures the same ordered virtual input before and after the target, verifies each original, runs an independently compiled edit twice and compares all displayed terminals to fresh dispatch. It also checks unchanged original evidence, empty branches, variable and schema drift, unsupported effects, source completion and late failures. Display equality alone cannot establish reproducibility. Each comparison uses the executor's private verification as well.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib executor::debugger` for corruption, accounting and cleanup including disk quota failure after one page was written. Keep the debugger integration targets and lineage isolation test in the broader gate. The external API deliberately offers no event injection, progress observer, production output or telemetry transport.

Some resident order-barrier fixtures use a one GiB run budget and consult process RSS. If they unexpectedly spill during a parallel suite, preserve the failure and check `cargo test --locked --offline -p clinker-exec --lib source::order_barrier` followed by `RUST_TEST_THREADS=4 cargo test --workspace --locked --offline`. Keep the original assertions and budget.

Run `cargo test --locked --offline -p clinker-plan -p clinker-exec --features debugger --test debugger_eligibility --test preview formatted_` for scalar conversion and fixed padding. Keep default workspace tests and reduced-feature CLI builds sequential when using one target directory. The observability tests invoke the built CLI and require its default OTLP capability.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test preview multi::` to check compiled arm order, named branches, source sharing, required revisions, incomplete snapshots, cancellation, schema ownership and cumulative limits including EOF reads.

The multi:: tests also compare ordered replay against the ordinary executor using in-memory readers and writers. Exercise shared dispatch separately with `cargo test --locked --offline -p clinker-exec --test combine_match_first_body_skip --test combine_test --test merge_interleave`.

The debugger preview test shared_pages_spill_on_pressure_and_survive_repeated_reads uses the same 80 wide intermediate and final rows at 96 KiB and 2 MiB with the common pressure assertions. Check both original and edited outputs, repeated inspection, release and quota failure. The executor debugger store unit test repeatable_pages_reject_modified_spill_and_release_all_charges checks corruption after sealing.

The active_input_can_spill_during_downstream_growth test forces reclaim inside a reader callback after crossing a page boundary. Both scans must produce every frame in order. The wide pressure case also changes the intermediate expression and checks the edited values against the untouched original.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib preview::multi::run::pressure` for the hash workspace. The constrained case isolates ledger charges from the test harness RSS with the arbitrator's test-only control. The ample case keeps process sampling enabled. Both hash and route probes run in isolated test processes so other executor tests cannot consume their RSS allowance. Compare all 2,048 joined rows and origins, then move more of the same input into the build arm to check refusal and cleanup. This test does not establish a production RSS ceiling.

The debugger preview test verified_merge_join_replay checks driving edges, source reordering, overlapping ordinals, per-driver display limits, masked fan-out, unknown source and invalid per-source ordinal refusal, and buffer clearing.

The gated preview test terminal_route_separates_grants_and_filters_drivers_before_paging checks branch-specific field grants, empty outputs, ordinal scoping, row limits and invalid terminal rejection.

The preview integration test verified_merge_join_replay covers lookup evidence for first and all, repeated keys, missing matches, hidden associations, restricted fields, invalid ordinals and edited driver order. Include the debugger pressure test and live combine and merge suites when changing probe emission.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib reshape_dispatch` to check trigger identity, missing links, audit stamps and rollback through the shared evaluator. Run `cargo test --locked --offline -p clinker-exec --features test-utils --test reshape_pipeline` separately for live execution. Omitting test-utils selects zero integration tests in that target.

The debugger pressure tests in preview::multi::run::pressure verify parent sequences through Merge, named Route gaps, Transform, duplicate join matches and spilled output. The Reshape frame test forces the sealed output to disk and checks restored business values, audit roles, withheld links and charge release. It does not qualify interactive group admission.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib partition_tests::` for private grouped input spill. The fixture checks that bytes written before verification exceed the combined source size and spilled output. It also checks refusal and cleanup under memory and disk limits. This exercises the test ledger and does not measure process RSS.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib partition_pressure_profile -- --ignored --nocapture --test-threads=1` for a separate 4,096-row diagnostic. Shapes include one group, 64 evenly interleaved groups, one hot group with 512 singleton groups, and all unique keys. The timed region starts after binding the input and ends at capture, before verification and inspection. The test checks every result against independently ordered identities and values. Compare matching profiles. For process RSS, time the test executable directly, excluding Cargo and compilation. The process peak includes the test fixture, compiled plan and subsequent verification. It is distinct from the capture ledger high water mark.

Use `cargo test --offline --locked -p clinker-exec --features debugger --lib partition_tests::cull` to check private Reshape to Cull routing, spill, edited thresholds and port-specific downstream links. Run `cargo test --offline --locked -p clinker-exec --features test-utils --test cull_pipeline --test reshape_pipeline` to cover both production paths.

The partition tests now select from compiled graphs. The retained Cull test compares inclusive and strict Reshape predicates, verifies port-scoped audit visibility, rejects changed input with an unchanged revision and checks release and revocation. The debugger store tests exercise sibling page reclamation and unregistering the final owner after the first has left.

The preview integration target exercises the opt-in partition selector with a group spanning two virtual sources, including a missing EOF. The ordinary selector still refuses that target. Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview partition_selection`.

Run the executor debugger library tests with the two filters `many_spilled_groups_share_one_file` and `interleaved_groups_keep_ties`. On Linux repeat the compiled test binary in a subshell with `ulimit -n 16` and `--test-threads=1`. Apply the descriptor limit only to the binary. The larger case exercises 512 keys across eight registrations with 1,024 inputs. Both cases assert order, spill, cancellation and cleanup. The store test `interleaved_streams_keep_quota_and_reject_corrupt_links` exercises interleaved file extents, header damage and quota lifetime.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview shared_pages_spill`. This compares a 96 KiB ledger with 2 MiB using the same inputs. A 400 KiB spill cap refuses the downstream step. A 768 KiB cap permits the step and verification but refuses the edit. Both cases inspect every retained result again and check live charges. A 1 MiB spill cap permits the pause, downstream result and edit together. The test rejects altered contents under an unchanged revision and a downstream request using another program.

The resident interleaved partition case and four Cull tests sample process memory. Each runs in its own test process through `run_isolated` so concurrent library tests cannot exhaust its limit. Keep the exact test paths in sync when renaming them. A child that matches no test fails the parent's completion check.

Run the allocation probes separately with `cargo test --offline --locked -p clinker-exec --lib --features debugger,bench-alloc -- --ignored --test-threads=1 --nocapture measured_restoration_fits_the_frame_reservation retained_and_temporary_allocations_fit_the_group_grant`. These measure allocation requests. Use the separate release profile for throughput and resident memory.

Run `cargo test --offline --locked -p clinker-exec --features debugger --lib refused_join_edit` to check recovery on a retained join. The isolated test occupies all remaining memory under a one-byte spill quota, checks refusal and scratch cleanup, reads the paused join and saved transform again, then retries the same edit after releasing the competing grant. The store tests cover refusal during an active read and failed spill-file creation.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview retained_ingress` to check the exact input handed to a captured operator. The tests cover direct source rows, expansion, inclusive route siblings, upstream drops and rejections, independent input masking, limits, ownership, revision and release. A host must authorize input values and their source associations separately from output grants. Inspecting a before-stage capture, an edited capsule or a selection restricted to one output as a whole-stage input is denied.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview multi::` for multi-input capture. With `InputSet::capture_with_ingress`, select an original input by indexing the ordered list from `target_arms()`. Consumer names can repeat across invocations. Authorize its producer fields and all driving and lookup associations before calling `MultiCapture::inspect_ingress`. The terminal number is local to that list. The pressure fixture compares repeated reads of wide intermediate rows under constrained and ample budgets.

With the debugger feature, run the debugger_transcript, debugger_store, debugger_dispatch and preview integration tests together when updating private frames. The frame version participates in both ingress and outcome manifest seals. The outcome_codes_require_explicit_inspection_and_never_include_diagnostics test checks exact display bytes, stale access, masking, budget exhaustion and ordinary-reader compatibility.

For retained comparisons, run the debugger_boundaries and debugger_eligibility integration tests on clinker-plan with the debugger feature. Run edits_use_the_retained_boundary_without_dispatching_ancestors on the clinker-exec library with the same feature. The latter counts evaluator entries for unchanged targets, checks a downstream-only edit, rejects an upstream edit and a changed snapshot revision, and confirms the edit-only method still refuses an unchanged target.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test preview merged_transform_stops` to check continued and fail-fast transforms after a concatenating merge. The test verifies the original digest, overlapping source ordinals, reason-only stopped events, row-only readers, retained input and descendant isolation, display truncation and event exhaustion. Do not infer a filtered record from an empty output or assign a route failure to its first port.

Run `cargo test --locked --offline -p clinker-exec --features debugger --test preview route_failures`. The inclusive route fails after an earlier match. Check that no destination sees the rejected input and that the separate authorized page preserves source and ordinal. These cases cover digest verification, fail-fast, byte and row truncation, duplicate ordinals across sources, descendant isolation and event exhaustion.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib restoration_counts_map_keys_and_private_variables_before_allocation` for the retained input allocation boundary. Verify the same row fails at six atoms and succeeds at seven. Compare the release retained replay fixture with unchanged input, original and edited digests for builds using the same frame version. Include competing reservations, external peak RSS and bytes written.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib refused_edit_keeps_rejections_and_inputs` for replay after memory refusal. To exercise spill with continued errors, build the release library tests with the debugger feature and run the ignored `retained_replay_profile` in a fresh process with `CLINKER_PROFILE_SHAPE=rejections`, `CLINKER_PROFILE_INGRESS=1`, `CLINKER_PROFILE_MIB=128` and `CLINKER_PROFILE_HELD_MIB` set to 0, 124 or 127. Compare input, original and edited hashes across all limits. Half the input fails before the edit and the complementary half fails afterward. The fixture checks classified reasons, both drivers at overlapping ordinals, parent positions, cancellation before replay and cleanup.

Run `cargo test --locked --offline -p clinker-exec --features debugger --lib cancelled_spilling_edit_keeps_saved_outcomes_and_inputs` to exercise cooperative cancellation after live spill grows by more than 1 MiB during the edited execution. The test-only trigger excludes digest verification. After cancellation both saved captures must be readable, a new request must succeed on the same baseline and teardown must release memory and disk.

For direct join parents run the debugger library pressure tests, debugger_transcript, debugger_store, debugger_dispatch and preview integration suites. Check first and all matches, lookup misses, repeated upstream emissions with one source identity, shared aliases, restricted inspection, stale and cancelled leases, limits and spill. Version 3 changes the private header and both manifest seals. Run the live Combine arrival-order, residual, body-skip, composition and synthetic correlation tests without default features as well.

Run `cargo test --offline --locked -p clinker-plan --features debugger --test debugger_boundaries join_aliases` for two route ports, repeated producers, nested caller bindings, visibility, authorization of hidden inputs and reordered aliases.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview multi::nested` for scoped batches. Compare both swapped calls with ordinary execution, then check same-name stages, shared producers, a changed target expression and edits that change only the visible fields at an outer port. The last case must require recapture even when the innermost schema is unchanged.

Run `cargo test --offline --locked -p clinker-lineage --test composition_lineage repeated_nested_join` for the corresponding OpenLineage case. Both columns are called amount. Check each sink independently. Only the driving side supplies the value, while both sides supply indirect Join influence.

For a matched comparison across composition boundaries, build the retained replay profile once with `cargo test --release --offline --locked -p clinker-exec --lib --features debugger --no-run`. Run `preview::multi::run::partition_tests::profile::retained_replay_profile` in fresh processes with `--exact`, `--ignored`, `--nocapture` and `--test-threads=1`. Pair `CLINKER_PROFILE_SHAPE=combine` with `nested_combine`, then `rejections` with `nested_rejections`. Set `CLINKER_PROFILE_INGRESS=1`, `CLINKER_PROFILE_MIB=128` and use `CLINKER_PROFILE_HELD_MIB` of 0, 124 and 127. Match all three transcript digests within each pair before comparing execution and reread times. Run `nested_replay_recovers_after_refusal` separately for retry after a competing memory reservation.

Run `cargo test --offline --locked -p clinker-plan --features debugger --test debugger_boundaries` and `cargo test --offline --locked -p clinker-exec --features debugger --test preview` to check finite batch discovery, clock-dependent join refusal, scoped calls, partition requirements, version refusal and grants. Check each crate again with `cargo check --offline --locked -p <crate> --no-default-features`.

The external preview tests cover an empty batch, inclusive destinations, explicit drops, pre-branch rejections, hidden output totals and spills. The gated executor library tests also expire a retained pause before querying it. Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview --lib` with the descriptor floor above.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview` for nested join decisions across first and all matches, skipped and null-filled misses, repeated calls, source and ordinal checks, cancellation and late failures. Also run `cargo test --offline --locked -p clinker-exec --no-default-features --lib combine` for ordinary join semantics without the debugger.

Run `cargo test --offline --locked -p clinker-lineage --test composition_lineage` to compare compiled inline filter reads with exported dataset control dependencies. The cases cover aliases with a shared field name, Transform locals, array comprehensions and closure parameter scope. Keep direct output lineage and both JOIN keys under assertion.

Run `cargo test --offline --locked -p clinker-lineage pre_aggregation_filters` and `cargo test --offline --locked -p clinker-lineage aggregate_emit_doc_read_inside_agg_arg` to check independent filter, grouping and aggregation roles, including the same envelope field in two roles.

Use `cargo test --offline --locked -p clinker-exec --features debugger --lib filtered_pairs_at_page_limit` to check 10,000 filtered matches before and after arbitrated spill, cleanup and absence beyond either input bound. The nested preview tests cover repeated driver and lookup origins, skipped and null-filled misses, first-match behavior, withheld relationships without retained input, cancellation, wrong revision, wrong session and release.

Run `cargo test --offline --locked -p clinker-exec --features debugger --test preview retained_misses_separate_siblings_and_survive_edits` for repeated driver origins, all three miss decisions, edited replay and access checks. The page-limit test also checks 9,900 filtered pairs alongside an unmatched final driver under spill.
