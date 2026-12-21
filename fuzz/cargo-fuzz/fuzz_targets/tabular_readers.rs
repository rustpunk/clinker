#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    clinker_fuzz::fuzz_tabular_structured_readers(data);
});
