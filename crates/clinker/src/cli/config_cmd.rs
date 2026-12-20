use super::args::ConfigArgs;

/// `clinker config` — inspect / canonicalize a pipeline config.
///
/// The only mode today is `--resolved`, which expands the multi-value shorthand
/// in place. The config is loaded and validated first so a malformed file fails
/// with a real config error rather than emitting a half-canonicalized document;
/// the raw text is then rewritten surgically (only the shorthand sequences
/// change) and printed to stdout.
pub(crate) fn run_config(args: &ConfigArgs) -> Result<u8, Box<dyn std::error::Error>> {
    if !args.resolved {
        return Err(
            "nothing to do: pass --resolved to print the canonical, fully-expanded config".into(),
        );
    }

    // Read the source once and reuse it for both validation and the rewrite.
    // A second read would reopen the file after validation, leaving a TOCTOU
    // window in which the resolved output could reflect different bytes than the
    // ones just validated.
    let raw = clinker_plan::yaml::read_bounded_to_string(&args.config)
        .map_err(|e| format!("{}: {e}", args.config.display()))?;

    // Validate before rewriting: a parse or schema error surfaces here rather
    // than producing a document that no longer matches a loadable plan.
    clinker_plan::config::load_config_from_str(&raw)
        .map_err(|e| format!("{}: {e}", args.config.display()))?;

    let resolved = clinker_plan::config::expand_multi_value_shorthand(&raw)
        .map_err(|e| format!("{}: {e}", args.config.display()))?;
    print!("{resolved}");
    Ok(0)
}
