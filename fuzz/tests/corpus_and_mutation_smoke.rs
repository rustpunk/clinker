//! Offline corpus replay and deterministic byte-mutation smoke test.
//!
//! Runs completely offline under `cargo +stable test --offline` so regressions
//! in YAML/config loading, the CXL compiler pipeline, EDI readers, and
//! tabular/structured readers are caught even without `cargo-fuzz` or nightly.

use std::fs;
use std::path::{Path, PathBuf};

use clinker_fuzz::{
    fuzz_cxl_pipeline, fuzz_edi_readers, fuzz_tabular_structured_readers, fuzz_yaml_config,
};

/// Minimal deterministic xorshift64* PRNG so mutations are reproducible with
/// zero extra dependencies.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn next_usize(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    fn next_u8(&mut self) -> u8 {
        self.next_u64() as u8
    }
}

const INTERESTING_BYTES: &[u8] = &[
    0x00, 0x01, 0x09, 0x0a, 0x0d, 0x1b, 0x20, b'"', b'\'', b'&', b'*', b'+', b',', b'-', b':',
    b';', b'<', b'=', b'>', b'?', b'@', b'\\', b'^', b'`', b'{', b'|', b'}', b'~', 0x7f, 0x80,
    0xc0, 0xef, 0xfe, 0xff,
];

fn mutate(seed: &[u8], rng: &mut Rng, out: &mut Vec<u8>) {
    out.clear();
    out.extend_from_slice(seed);

    let steps = 1 + rng.next_usize(6);
    for _ in 0..steps {
        match rng.next_usize(7) {
            // Flip a single bit.
            0 if !out.is_empty() => {
                let idx = rng.next_usize(out.len());
                let bit = 1u8 << rng.next_usize(8);
                out[idx] ^= bit;
            }
            // Replace with an arbitrary byte.
            1 if !out.is_empty() => {
                let idx = rng.next_usize(out.len());
                out[idx] = rng.next_u8();
            }
            // Replace with a delimiter/control/non-UTF-8 byte.
            2 if !out.is_empty() => {
                let idx = rng.next_usize(out.len());
                out[idx] = INTERESTING_BYTES[rng.next_usize(INTERESTING_BYTES.len())];
            }
            // Insert a byte (bounded so inputs stay compact and fast).
            3 if out.len() < 1024 => {
                let idx = rng.next_usize(out.len() + 1);
                let byte = if rng.next_u8() & 1 == 0 {
                    INTERESTING_BYTES[rng.next_usize(INTERESTING_BYTES.len())]
                } else {
                    rng.next_u8()
                };
                out.insert(idx, byte);
            }
            // Delete a byte or short slice.
            4 if !out.is_empty() => {
                let start = rng.next_usize(out.len());
                let count = 1 + rng.next_usize((out.len() - start).min(8));
                out.drain(start..start + count);
            }
            // Truncate.
            5 if !out.is_empty() => {
                let new_len = rng.next_usize(out.len());
                out.truncate(new_len);
            }
            // Duplicate a short slice (exercises nesting/envelope repetition).
            6 if !out.is_empty() && out.len() < 1024 => {
                let start = rng.next_usize(out.len());
                let len = 1 + rng.next_usize((out.len() - start).min(16));
                let chunk = out[start..start + len].to_vec();
                let dst = rng.next_usize(out.len() + 1);
                out.splice(dst..dst, chunk);
            }
            _ => {
                out.push(rng.next_u8());
            }
        }
    }
}

fn load_corpus(dir_name: &str) -> Vec<(PathBuf, Vec<u8>)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("corpus")
        .join(dir_name);
    let mut entries: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("failed to read corpus dir {}: {e}", dir.display()))
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| path.is_file())
        .collect();
    entries.sort();
    assert!(
        !entries.is_empty(),
        "corpus dir {} must contain at least one seed",
        dir.display()
    );
    entries
        .into_iter()
        .map(|path| {
            let bytes = fs::read(&path)
                .unwrap_or_else(|e| panic!("failed to read seed {}: {e}", path.display()));
            (path, bytes)
        })
        .collect()
}

fn run_target_smoke(dir_name: &str, seed_init: u64, mutations: usize, target: fn(&[u8])) {
    let corpus = load_corpus(dir_name);

    // Replay empty input and every committed seed verbatim.
    target(&[]);
    for (_path, bytes) in &corpus {
        target(bytes);
    }

    // Run deterministic byte-level mutations seeded from the corpus.
    let mut rng = Rng(seed_init);
    let mut buf = Vec::with_capacity(1024);
    for i in 0..mutations {
        let (_, base) = &corpus[i % corpus.len()];
        mutate(base, &mut rng, &mut buf);
        target(&buf);
    }
}

#[test]
fn yaml_config_corpus_and_mutations() {
    fuzz_yaml_config(b"pipeline:\n  name: \0bad\n$$x\0");
    run_target_smoke("yaml", 0x5941_4d4c_0001_0001, 2000, fuzz_yaml_config);
}

#[test]
fn cxl_pipeline_corpus_and_mutations() {
    run_target_smoke("cxl", 0x4358_4c5f_0002_0002, 2000, fuzz_cxl_pipeline);
}

#[test]
fn edi_readers_corpus_and_mutations() {
    run_target_smoke("edi", 0x4544_495f_0003_0003, 2000, fuzz_edi_readers);
}

#[test]
fn tabular_structured_readers_corpus_and_mutations() {
    run_target_smoke(
        "tabular",
        0x5441_425f_0004_0004,
        2000,
        fuzz_tabular_structured_readers,
    );
}

#[test]
fn positive_yaml_seeds_parse_without_env() {
    let corpus_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("corpus")
        .join("yaml");
    for name in ["minimal_pipeline.yaml", "anchors_and_merge.yaml"] {
        let path = corpus_dir.join(name);
        let text = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let config = clinker_plan::config::parse_config_without_env(&text)
            .unwrap_or_else(|e| panic!("positive YAML seed {name} failed to parse/validate: {e}"));
        assert!(
            !config.nodes.is_empty(),
            "positive YAML seed {name} must define at least one node"
        );
    }
}

#[test]
fn positive_cxl_seeds_parse_and_resolve() {
    use cxl::parser::Parser;
    use cxl::resolve::pass::resolve_program;

    const SAMPLE_FIELDS: &[&str] = &["id", "name", "amount", "flag", "date", "items"];
    let corpus_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("corpus")
        .join("cxl");

    let module_src =
        fs::read_to_string(corpus_dir.join("module_fn.cxl")).expect("read module_fn.cxl");
    let module_parsed = Parser::parse_module(&module_src);
    assert!(
        module_parsed.errors.is_empty(),
        "module_fn.cxl parse errors: {:?}",
        module_parsed.errors
    );
    assert_eq!(module_parsed.module.functions.len(), 1);
    assert_eq!(module_parsed.module.constants.len(), 1);

    for name in ["simple_transform.cxl", "nested_exprs.cxl"] {
        let path = corpus_dir.join(name);
        let src = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let parsed = Parser::parse(&src);
        assert!(
            parsed.errors.is_empty(),
            "positive CXL seed {name} parse errors: {:?}",
            parsed.errors
        );
        resolve_program(parsed.ast, SAMPLE_FIELDS, parsed.node_count)
            .unwrap_or_else(|e| panic!("positive CXL seed {name} failed to resolve: {e:?}"));
    }
}
