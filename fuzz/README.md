# Clinker Detached Fuzzing Harness

This directory is intentionally excluded from the root `Cargo.toml` workspace
so that `libfuzzer-sys` (and its C++ runtime) never enters Clinker's pure-Rust
dependency graph, root `Cargo.lock`, or `no-c-toolchain` gate.

## Layout

- `Cargo.toml` / `src/lib.rs` — Offline-buildable library exposing four
  reusable `fn(&[u8])` targets:
  - `fuzz_yaml_config` — `clinker_plan::yaml::from_str` and `clinker_plan::config::parse_config_without_env`
  - `fuzz_cxl_pipeline` — `cxl` lexer, parser (transform + module), resolver, and type checker
  - `fuzz_edi_readers` — HL7, X12, EDIFACT, and SWIFT streaming readers (bounded row drain)
  - `fuzz_tabular_structured_readers` — CSV, fixed-width, JSON, and XML streaming readers (bounded row drain)
- `corpus/{yaml,cxl,edi,tabular}/` — Shared seed corpus for both offline smoke
  tests and online libFuzzer runs.
- `tests/corpus_and_mutation_smoke.rs` — Deterministic PRNG byte-mutation and
  corpus replay smoke test requiring only cached/workspace crates.
- `cargo-fuzz/` — Standalone `cargo-fuzz` package wrapping the four shared
  targets with `libfuzzer-sys`.

## Running Offline (Rust 1.91, No Network After Fetch)

```sh
cargo +1.91 fetch --manifest-path fuzz/Cargo.toml --locked
cargo +1.91 test --manifest-path fuzz/Cargo.toml --locked --offline
cargo +1.91 fmt --manifest-path fuzz/Cargo.toml --all -- --check
```

## Running Online with `cargo-fuzz` (Nightly)

Requires `cargo-fuzz` and a nightly Rust toolchain with sanitizer/libFuzzer
support:

```sh
cargo +nightly-2026-12-01 install cargo-fuzz --version 0.13.2 --locked
cargo +nightly-2026-12-01 fetch --manifest-path fuzz/cargo-fuzz/Cargo.toml --locked
cargo +nightly-2026-12-01 fuzz run --fuzz-dir fuzz/cargo-fuzz yaml_config fuzz/corpus/yaml -- -max_total_time=30
cargo +nightly-2026-12-01 fuzz run --fuzz-dir fuzz/cargo-fuzz cxl_pipeline fuzz/corpus/cxl -- -max_total_time=30
cargo +nightly-2026-12-01 fuzz run --fuzz-dir fuzz/cargo-fuzz edi_readers fuzz/corpus/edi -- -max_total_time=30
cargo +nightly-2026-12-01 fuzz run --fuzz-dir fuzz/cargo-fuzz tabular_readers fuzz/corpus/tabular -- -max_total_time=30
```

The scheduled `.github/workflows/hardening.yml` workflow runs both the offline
smoke tests and bounded 30-second libFuzzer runs alongside Miri and coverage.
