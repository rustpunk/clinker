//! The TLS configuration every agent in this crate is built with.
//!
//! One definition rather than one per transport: the provider choice below is
//! load-bearing, and a second copy of it is a copy that can be edited alone.

/// Build the TLS configuration for a `ureq` agent.
///
/// The crypto provider is set on the agent rather than through
/// `CryptoProvider::install_default`, which writes a process-global that
/// refuses every call after the first — a library deciding TLS for the whole
/// process, including code that never asked it to.
///
/// ureq falls back to ring when no provider is configured. The workspace
/// builds ureq with ring's feature off, which turns that fallback into a
/// panic, so this is what stops it being reached — not a preference between
/// two working providers.
///
/// Root certificates are left at ureq's default, the compiled-in Mozilla
/// webpki set, which is what these transports verified against before the
/// provider was named explicitly.
pub(crate) fn config() -> ureq::tls::TlsConfig {
    ureq::tls::TlsConfig::builder()
        .provider(ureq::tls::TlsProvider::Rustls)
        .unversioned_rustls_crypto_provider(
            std::sync::Arc::new(rustls_graviola::default_provider()),
        )
        .build()
}

/// Error returned when the current CPU lacks instructions required by the
/// bundled `rustls-graviola` TLS provider.
///
/// On `x86_64`, `graviola` runtime-asserts `aes`, `pclmulqdq`, `bmi1`, `adx`
/// (unless built with `VALGRIND_BUG_494162`), `avx`, and `avx2` (roughly
/// Intel Broadwell / AMD Zen, ~2015). Because release builds use
/// `panic = "abort"`, transports call [`check_cpu_support`] or
/// [`unsupported_cpu_static_reason`] before initiating a TLS handshake so
/// unsupported hosts return a structured TLS error instead of aborting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct UnsupportedTlsCpuError {
    reason: &'static str,
}

impl std::fmt::Display for UnsupportedTlsCpuError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.reason)
    }
}

impl std::error::Error for UnsupportedTlsCpuError {}

#[cfg(target_arch = "x86_64")]
fn detect_unsupported_cpu_reason() -> Option<&'static str> {
    use std::sync::OnceLock;
    static REASON: OnceLock<Option<&'static str>> = OnceLock::new();
    *REASON.get_or_init(|| {
        if !std::arch::is_x86_feature_detected!("aes") {
            Some("TLS provider (rustls-graviola) requires x86_64 CPU feature `aes`")
        } else if !std::arch::is_x86_feature_detected!("pclmulqdq") {
            Some("TLS provider (rustls-graviola) requires x86_64 CPU feature `pclmulqdq`")
        } else if !std::arch::is_x86_feature_detected!("bmi1") {
            Some("TLS provider (rustls-graviola) requires x86_64 CPU feature `bmi1`")
        } else if !std::arch::is_x86_feature_detected!("adx")
            && option_env!("VALGRIND_BUG_494162").is_none()
        {
            Some("TLS provider (rustls-graviola) requires x86_64 CPU feature `adx`")
        } else if !std::arch::is_x86_feature_detected!("avx") {
            Some("TLS provider (rustls-graviola) requires x86_64 CPU feature `avx`")
        } else if !std::arch::is_x86_feature_detected!("avx2") {
            Some("TLS provider (rustls-graviola) requires x86_64 CPU feature `avx2`")
        } else {
            None
        }
    })
}

#[cfg(not(target_arch = "x86_64"))]
fn detect_unsupported_cpu_reason() -> Option<&'static str> {
    None
}

/// Return a static error message if this CPU cannot run `rustls-graviola`.
#[allow(dead_code)]
pub(crate) fn unsupported_cpu_static_reason() -> Result<(), &'static str> {
    match detect_unsupported_cpu_reason() {
        Some(reason) => Err(reason),
        None => Ok(()),
    }
}

/// Verify that this CPU supports the instructions required by
/// `rustls-graviola` before attempting a TLS handshake.
#[allow(dead_code)]
pub(crate) fn check_cpu_support() -> Result<(), UnsupportedTlsCpuError> {
    match detect_unsupported_cpu_reason() {
        Some(reason) => Err(UnsupportedTlsCpuError { reason }),
        None => Ok(()),
    }
}
