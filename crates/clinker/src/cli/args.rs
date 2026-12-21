use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use clinker_plan::config::utils::parse_memory_limit_bytes_strict;

/// Bounded-memory batch ETL engine for CXL pipelines.
#[derive(Parser, Debug)]
#[command(
    name = "clinker",
    version,
    about = "Bounded-memory batch ETL engine for CXL pipelines",
    long_about = "\
Clinker is a bounded-memory, single-process batch ETL engine. It reads finite \
tabular inputs (CSV, NDJSON), applies CXL transformation expressions to each \
record, and writes the results to output files. A run is a finite job: sources \
read until EOF, the DAG drains, and the process exits — it is not a \
long-running stream processor. Records are evaluated one at a time within that \
bounded run, so memory stays capped regardless of input size.\n\n\
Pipelines are defined in YAML configuration files that specify inputs, outputs, \
field mappings with CXL expressions, and optional channel overrides for \
multi-tenant customization.",
    after_long_help = "\
QUICK START:
  clinker run pipeline.yaml
  clinker run pipeline.yaml --dry-run -n 10
  clinker run pipeline.yaml --explain
  clinker run pipeline.yaml --channel acme-corp
  clinker attempts list pipeline.yaml

ENVIRONMENT VARIABLES:
  CLINKER_ENV                   Value for ${CLINKER_ENV} YAML interpolation
  CLINKER_METRICS_SPOOL_DIR     Default metrics spool directory

EXIT CODES:
  0  Success
  1  Configuration, schema, or CXL compilation error
  2  Pipeline completed but DLQ entries were produced
  3  CXL evaluation error
  4  Infrastructure failure or retained-attempt cleanup debt
  130  Cancelled (SIGINT or SIGTERM won before publication)"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum Commands {
    /// Run a pipeline from a YAML config file
    #[command(
        long_about = "\
Run a pipeline from a YAML configuration file. The pipeline reads input \
files, applies CXL transformation expressions to each record, and writes \
results to the configured outputs. Records that fail evaluation are routed \
to a dead-letter queue (DLQ).",
        after_long_help = "\
EXAMPLES:
  # Run a pipeline
  clinker run pipeline.yaml

  # Preview the execution plan without reading data
  clinker run pipeline.yaml --explain

  # Validate config and process 10 records as a dry run
  clinker run pipeline.yaml --dry-run -n 10

  # Run with a channel override for multi-tenant customization
  clinker run pipeline.yaml --channel acme-corp

  # Run with custom memory budget and thread count
  clinker run pipeline.yaml --memory-limit 512M --threads 4

  # Spool execution metrics for later collection
  clinker run pipeline.yaml --metrics-spool-dir /var/spool/clinker"
    )]
    Run(RunArgs),
    /// Preview, check, or safely write concrete numeric source types.
    #[command(
        long_about = "\
Inspect the source bytes selected by one effective pipeline configuration and \
preview exact `int` or `float` replacements for source columns declared \
`numeric`. Preview and check are read-only. `--write` exhausts evidence and \
edits only one directly-authored owner after fail-closed revalidation.",
        after_long_help = "\
EXAMPLES:
  clinker guess pipeline.yaml
  clinker guess pipeline.yaml --field orders.amount
  clinker guess pipeline.yaml --field orders.amount --write
  clinker guess pipeline.yaml --channel acme
  clinker guess pipeline.yaml --group enterprise"
    )]
    Guess(GuessArgs),
    /// Metrics utilities
    #[command(long_about = "\
Utilities for collecting and managing pipeline execution metrics. Clinker \
can spool per-execution metrics as JSON files during pipeline runs. Use \
these subcommands to sweep spool directories and consolidate metrics into \
NDJSON archives.")]
    Metrics {
        #[command(subcommand)]
        subcommand: MetricsCommands,
    },
    /// Inspect and purge retained publication attempts.
    #[command(
        long_about = "\
Inspect retained publication attempts owned by a freshly compiled pipeline. \
List and inspect never mutate attempt state. Purge is a preview unless \
--execute is supplied, and every operation remains bounded by \
[storage.publication].",
        after_long_help = "\
EXAMPLES:
  clinker attempts list pipelines/orders.yaml
  clinker attempts inspect pipelines/orders.yaml --execution-id 018f47a2-9a41-7a27-b4d6-4f7137e3c159
  clinker attempts purge pipelines/orders.yaml --expired
  clinker attempts purge pipelines/orders.yaml --expired --execute"
    )]
    Attempts {
        #[command(subcommand)]
        subcommand: AttemptsCommands,
    },
    /// Explain pipeline field provenance or error codes
    #[command(
        long_about = "\
Inspect field-level provenance chains or look up error/warning code documentation.\n\n\
Use --field to trace where a resolved value comes from across all configuration \
layers. An exact `/v1/config/...` or `/v1/schema/...` address is unambiguous. \
A two-part `node.param` shorthand traces a composition config value when the \
authored name is unique \
(composition defaults, channel defaults, channel fixed); a three-part \
`source.column.attribute` path traces a source-schema attribute across the \
Base < Pipeline < Group < Channel schema layers. \
Use --list to enumerate every registered diagnostic descriptor and discover \
the exact codes accepted by --code, optionally filtered by lifecycle status \
or category. Use --code to render one registry descriptor and its optional \
longer detail page.",
        after_long_help = "\
EXAMPLES:
  # Show provenance for a composition config field
  clinker explain pipeline.yaml --field enrich1.fuzzy_threshold

  # Show provenance with a channel overlay applied
  clinker explain pipeline.yaml --field enrich1.fuzzy_threshold --channel acme_prod

  # Trace a source-schema attribute across the Base/Pipeline/Group/Channel layers
  clinker explain pipeline.yaml --field orders.amount.scale --channel acme_prod

  # Look up error code documentation
  clinker explain --code E103

  # List retired diagnostic identifiers that remain reserved
  clinker explain --list --status retired-reserved"
    )]
    Explain(ExplainArgs),
    /// Channel/group overlay tooling: resolve one effective plan, or lint the
    /// whole workspace.
    #[command(
        long_about = "\
Inspect and validate the channel/group multi-tenant overlay system.\n\n\
`resolve` renders the effective post-overlay DAG for one target under a chosen \
channel and/or groups, with per-value provenance — which layer supplied each \
value and which group injected which node. `lint` compiles every \
(target × overlay) combination across the workspace and reports failures, the \
CI safety net for base-change blast radius.",
        after_long_help = "\
EXAMPLES:
  # What does tenant `globex` actually run for this pipeline?
  clinker channels resolve pipeline/order_fulfillment.yaml --channel globex

  # Preview a group overlay standalone (no channel)
  clinker channels resolve pipeline/order_fulfillment.yaml --group enterprise

  # Compile every channel/group overlay in the workspace and report failures
  clinker channels lint"
    )]
    Channels {
        #[command(subcommand)]
        subcommand: ChannelsCommands,
    },
    /// Workspace-wide refactors over pipelines and their channel/group overlays.
    #[command(
        long_about = "\
Structural refactors that span a base pipeline and every channel/group overlay \
that references it.\n\n\
`rename-node` renames a base node and propagates the rename to every overlay \
reference — op `target`, splice anchors, `rewire` paths, injected `alias`, \
`config` dotted-paths, and CXL input-alias references in Combine `where:`/`cxl:` \
bodies — with a `--dry-run` preview and a `channels lint` re-check afterward.",
        after_long_help = "\
EXAMPLES:
  # Preview a rename across the base pipeline and every overlay
  clinker refactor rename-node pipeline/order_fulfillment.yaml orders purchases --dry-run

  # Apply it, then re-lint the workspace
  clinker refactor rename-node pipeline/order_fulfillment.yaml orders purchases"
    )]
    Refactor {
        #[command(subcommand)]
        subcommand: RefactorCommands,
    },
    /// Inspect and canonicalize a pipeline config file.
    #[command(
        long_about = "\
Inspect a pipeline configuration file.\n\n\
`--resolved` prints the config with the multi-value shorthand expanded to its \
canonical, fully-materialized form: the bare-field forms of `split_to_rows:`, \
`split_values:`, and `join_values:` are rewritten to full mappings with every \
default spelled out (`keep_empty`, `mode`, `delimiter`, `on_conflict`, …). The \
rewrite is surgical — only those shorthand blocks change; comments, key order, \
indentation, and every other surface are preserved byte-for-byte, so the output \
parses to the same plan and re-resolving it is a no-op. This is config \
canonicalization, distinct from `channels resolve`, which renders the effective \
post-overlay plan for a tenant.",
        after_long_help = "\
EXAMPLES:
  # Show the fully-expanded canonical form of a pipeline's shorthand
  clinker config --resolved pipeline.yaml

  # Overwrite a file in place with its canonical form
  clinker config --resolved pipeline.yaml > pipeline.canonical.yaml"
    )]
    Config(ConfigArgs),
}

/// Subcommands for `clinker attempts`.
#[derive(Subcommand, Debug)]
pub enum AttemptsCommands {
    /// List retained attempts owned by the compiled pipeline.
    List(AttemptsListArgs),
    /// Inspect one execution across every owned destination root.
    Inspect(AttemptsInspectArgs),
    /// Preview or execute bounded metadata-last cleanup.
    Purge(AttemptsPurgeArgs),
}

/// Output format for retained-attempt operations.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum AttemptsFormat {
    /// Deterministic human-readable records.
    Text,
    /// Compact JSON for tooling consumption.
    Json,
}

/// Arguments for `clinker attempts list`.
#[derive(Parser, Debug)]
pub struct AttemptsListArgs {
    /// Workspace-relative pipeline YAML used to derive owned roots.
    pub pipeline: PathBuf,
    #[command(flatten)]
    pub identity: AttemptIdentityArgs,
    /// Resume one bounded page using the exact opaque token previously emitted.
    #[arg(long)]
    pub continuation: Option<String>,
    /// Include sanitized workspace-relative attempt paths.
    #[arg(long)]
    pub show_paths: bool,
    /// Render deterministic text or compact JSON.
    #[arg(long, value_enum, default_value_t = AttemptsFormat::Text)]
    pub format: AttemptsFormat,
}

/// Arguments for `clinker attempts inspect`.
#[derive(Parser, Debug)]
pub struct AttemptsInspectArgs {
    /// Workspace-relative pipeline YAML used to derive owned roots.
    pub pipeline: PathBuf,
    /// Canonical execution identity to inspect.
    #[arg(long)]
    pub execution_id: String,
    #[command(flatten)]
    pub identity: AttemptIdentityArgs,
    /// Include sanitized workspace-relative attempt paths.
    #[arg(long)]
    pub show_paths: bool,
    /// Render deterministic text or compact JSON.
    #[arg(long, value_enum, default_value_t = AttemptsFormat::Text)]
    pub format: AttemptsFormat,
}

/// Arguments for `clinker attempts purge`.
#[derive(Parser, Debug)]
pub struct AttemptsPurgeArgs {
    /// Workspace-relative pipeline YAML used to derive owned roots.
    pub pipeline: PathBuf,
    /// Purge one canonical execution identity.
    #[arg(long)]
    pub execution_id: Option<String>,
    #[command(flatten)]
    pub identity: AttemptIdentityArgs,
    /// Purge every policy-expired attempt admitted by this bounded page.
    #[arg(long)]
    pub expired: bool,
    /// Perform cleanup. Without this flag, purge is always a preview.
    #[arg(long)]
    pub execute: bool,
    /// Resume one bounded page using the exact opaque token previously emitted.
    #[arg(long)]
    pub continuation: Option<String>,
    /// Include sanitized workspace-relative attempt paths in preview evidence.
    #[arg(long)]
    pub show_paths: bool,
    /// Render deterministic text or compact JSON.
    #[arg(long, value_enum, default_value_t = AttemptsFormat::Text)]
    pub format: AttemptsFormat,
}

/// Run identity inputs needed to recompile the exact set of owned attempt
/// roots. These mirror the path- and overlay-affecting `run` options; no raw
/// destination path is accepted as cleanup authority.
#[derive(Args, Debug)]
pub struct AttemptIdentityArgs {
    /// Workspace root used by the original run.
    #[arg(long, help_heading = "Paths")]
    pub base_dir: Option<PathBuf>,
    /// Permit absolute paths in YAML config, matching `clinker run`.
    #[arg(long, help_heading = "Paths")]
    pub allow_absolute_paths: bool,
    /// CXL module search path used by the original run.
    #[arg(long, help_heading = "Paths")]
    pub rules_path: Option<PathBuf>,
    /// Channel overlay applied by the original run.
    #[arg(long, help_heading = "Configuration")]
    pub channel: Option<String>,
    /// Explicit group overlay applied by the original run (repeatable).
    #[arg(long = "group", value_name = "NAME", help_heading = "Configuration")]
    pub groups: Vec<String>,
    /// Suppress selector-derived groups, matching `clinker run`.
    #[arg(long = "no-auto-groups", help_heading = "Configuration")]
    pub no_auto_groups: bool,
    /// Execution identity used only to reconstruct run-scoped output paths.
    /// This is distinct from an inspect or purge selector.
    #[arg(long, help_heading = "Configuration")]
    pub path_execution_id: Option<String>,
    /// Batch identity used by an output path template in the original run.
    #[arg(long, help_heading = "Configuration")]
    pub batch_id: Option<String>,
    /// Timestamp token used by an output path template in the original run.
    #[arg(
        long,
        value_name = "YYYY-MM-DDTHH-MM-SSZ",
        help_heading = "Configuration"
    )]
    pub timestamp: Option<String>,
}

/// Subcommands for `clinker channels`.
#[derive(Subcommand, Debug)]
pub enum ChannelsCommands {
    /// Render the effective post-overlay plan for one target with provenance.
    Resolve(ResolveArgs),
    /// Compile every (target × overlay) combination and report failures.
    Lint(LintArgs),
    /// Group membership queries (which channels a group's selector matches).
    Group {
        #[command(subcommand)]
        subcommand: GroupCommands,
    },
    /// Bulk channel-label editing.
    Label {
        #[command(subcommand)]
        subcommand: LabelCommands,
    },
}

/// Subcommands for `clinker channels group`.
#[derive(Subcommand, Debug)]
pub enum GroupCommands {
    /// List the channels a group's selector currently matches.
    Members(GroupMembersArgs),
}

/// Subcommands for `clinker channels label`.
#[derive(Subcommand, Debug)]
pub enum LabelCommands {
    /// Stamp/overwrite a label across the named channels (idempotent).
    Set(LabelSetArgs),
}

/// Subcommands for `clinker refactor`.
#[derive(Subcommand, Debug)]
pub enum RefactorCommands {
    /// Rename a base node and propagate the rename to every overlay reference.
    RenameNode(RenameNodeArgs),
}

/// Arguments for `clinker config`.
#[derive(Parser, Debug)]
pub struct ConfigArgs {
    /// Path to the pipeline YAML configuration file.
    pub config: PathBuf,

    /// Print the config with the multi-value shorthand (`split_to_rows`,
    /// `split_values`, `join_values`) expanded to canonical full-mapping form
    /// with every default materialized. Everything outside those blocks is
    /// preserved byte-for-byte.
    #[arg(long)]
    pub resolved: bool,
}

/// Arguments for `clinker channels group members`.
#[derive(Parser, Debug)]
pub struct GroupMembersArgs {
    /// Group name (the `group.name` of a `*.group.yaml`).
    pub group: String,

    /// Workspace root (holds `clinker.toml` and the channel/group roots).
    #[arg(long, default_value = ".")]
    pub base_dir: PathBuf,
}

/// Arguments for `clinker channels label set`.
#[derive(Parser, Debug)]
pub struct LabelSetArgs {
    /// Label assignment as `key=value`. The value is typed by YAML scalar
    /// inference (`true`/`false` → bool, integers → int, decimals → float,
    /// everything else → string) so numeric/boolean labels match selectors.
    #[arg(value_name = "KEY=VALUE")]
    pub assignment: String,

    /// One or more channel ids (tenant folder names) to stamp the label on.
    #[arg(required = true, value_name = "CHANNEL_ID")]
    pub ids: Vec<String>,

    /// Workspace root (holds `clinker.toml` and the channel root).
    #[arg(long, default_value = ".")]
    pub base_dir: PathBuf,
}

/// Arguments for `clinker refactor rename-node`.
#[derive(Parser, Debug)]
pub struct RenameNodeArgs {
    /// Path to the base pipeline (or composition) YAML that declares the node.
    pub target: PathBuf,

    /// Current node name.
    pub old: String,

    /// New node name (letters, digits, and `_` only).
    pub new: String,

    /// Print the diff of every file that would change without writing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Workspace root (holds `clinker.toml` and the channel/group roots).
    #[arg(long, default_value = ".")]
    pub base_dir: PathBuf,
}

/// Arguments for `clinker channels resolve`.
#[derive(Parser, Debug)]
pub struct ResolveArgs {
    /// Path to the base pipeline (or composition) YAML to resolve.
    pub target: PathBuf,

    /// Channel id to resolve the overlay stack for (folder under the channel
    /// root). Derives matching groups from the channel's labels.
    #[arg(long)]
    pub channel: Option<String>,

    /// Force-include a group overlay by name (repeatable), with or without a
    /// channel.
    #[arg(long = "group", value_name = "NAME")]
    pub groups: Vec<String>,

    /// Suppress selector-derived group membership; only explicit `--group`
    /// overlays apply.
    #[arg(long = "no-auto-groups")]
    pub no_auto_groups: bool,

    /// Workspace root (holds `clinker.toml` and the channel/group roots).
    #[arg(long, default_value = ".")]
    pub base_dir: PathBuf,
}

/// Arguments for `clinker channels lint`.
#[derive(Parser, Debug)]
pub struct LintArgs {
    /// Workspace root to lint (holds `clinker.toml` and the channel/group
    /// roots).
    #[arg(long, default_value = ".")]
    pub base_dir: PathBuf,
}

/// Output format for --explain.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ExplainFormat {
    /// Human-readable ASCII text with branch/merge indicators.
    Text,
    /// Structured JSON for tooling consumption.
    Json,
    /// Graphviz DOT for static visualization.
    Dot,
}

/// Versioned machine-readable run protocol.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum MachineFormat {
    /// Compact UTF-8 NDJSON using `clinker.run` schema version 1.
    NdjsonV1,
}

/// Closed logging levels accepted by `clinker run`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogLevel {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl From<LogLevel> for tracing_subscriber::filter::LevelFilter {
    fn from(level: LogLevel) -> Self {
        match level {
            LogLevel::Error => Self::ERROR,
            LogLevel::Warn => Self::WARN,
            LogLevel::Info => Self::INFO,
            LogLevel::Debug => Self::DEBUG,
            LogLevel::Trace => Self::TRACE,
        }
    }
}

/// Arguments for `clinker run`.
#[derive(Parser, Debug)]
pub struct RunArgs {
    /// Path to the pipeline YAML configuration file
    pub config: PathBuf,

    /// Memory budget (supports K/M/G suffixes), default 512M
    #[arg(long = "memory-limit", help_heading = "Execution")]
    pub mem_limit: Option<String>,

    /// CPU-kernel and Source-read capacity (independent caps), default CPUs
    #[arg(long, help_heading = "Execution")]
    pub threads: Option<std::num::NonZeroUsize>,

    /// Pipeline batch_id, default generated UUID v7
    #[arg(long, help_heading = "Execution")]
    pub batch_id: Option<String>,

    /// Emit one ordered machine lifecycle on stdout. Consumers must reject
    /// unsupported major schema versions; schema-1 additions are compatible.
    #[arg(long, value_enum, help_heading = "Output")]
    pub machine: Option<MachineFormat>,

    /// Print execution plan and exit (no data read).
    /// Optionally specify format: text (default), json, dot.
    #[arg(
        long,
        help_heading = "Validation",
        num_args(0..=1),
        default_missing_value("text"),
        value_enum
    )]
    pub explain: Option<ExplainFormat>,

    /// Preflight the workspace lineage identity policy, build column lineage,
    /// and write OpenLineage NDJSON, then exit (no data read). Give a file path,
    /// or `-` for stdout. A plan-only export, so it cannot be combined with
    /// --explain, --dry-run, or -n.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = "Validation",
        conflicts_with_all = ["explain", "dry_run", "dry_run_n"]
    )]
    pub lineage: Option<PathBuf>,

    /// Preflight the workspace lineage identity policy, run the pipeline, and
    /// emit live OpenLineage run events (a START at run begin, then a terminal
    /// COMPLETE / FAIL / ABORT with real timing and row counts) as NDJSON to a
    /// file path, or `-` for stdout. Unlike --lineage (a static plan-only export
    /// that exits without reading data), this processes data, so it cannot be
    /// combined with --lineage, --explain, --dry-run, or -n. Prefer a file path
    /// for a clean NDJSON stream: with `-`, the run's own stdout output (e.g. the
    /// spill-volume summary) interleaves with the events.
    #[arg(
        long = "lineage-events",
        value_name = "PATH",
        help_heading = "Metrics",
        conflicts_with_all = ["lineage", "explain", "dry_run", "dry_run_n"]
    )]
    pub lineage_events: Option<PathBuf>,

    /// Validate config and CXL without processing data
    #[arg(
        long,
        help_heading = "Validation",
        conflicts_with_all = ["machine", "explain", "lineage", "lineage_events"]
    )]
    pub dry_run: bool,

    /// Process only first N records per input (requires --dry-run)
    #[arg(
        short = 'n',
        long,
        help_heading = "Validation",
        requires = "dry_run",
        conflicts_with_all = ["machine", "explain", "lineage", "lineage_events"]
    )]
    pub dry_run_n: Option<std::num::NonZeroU64>,

    /// Write dry-run output to file instead of stdout
    #[arg(
        long,
        help_heading = "Validation",
        requires = "dry_run_n",
        conflicts_with_all = ["machine", "explain", "lineage", "lineage_events"]
    )]
    pub dry_run_output: Option<PathBuf>,

    /// CXL module search path
    #[arg(long, help_heading = "Paths")]
    pub rules_path: Option<PathBuf>,

    /// Base directory for relative path resolution
    #[arg(long, help_heading = "Paths")]
    pub base_dir: Option<PathBuf>,

    /// Permit absolute paths in YAML config
    #[arg(long, help_heading = "Paths")]
    pub allow_absolute_paths: bool,

    /// Active environment name (sets CLINKER_ENV).
    #[arg(long, help_heading = "Environment")]
    pub env: Option<String>,

    /// Suppress the applied-overlay summary on stderr
    #[arg(long, help_heading = "Output")]
    pub quiet: bool,

    /// Allow output file overwrite
    #[arg(long, help_heading = "Output")]
    pub force: bool,

    /// Log level: error, warn, info, debug, trace
    #[arg(long, default_value = "info", value_enum, help_heading = "Output")]
    pub log_level: LogLevel,

    /// Directory to spool per-execution JSON metrics files.
    /// Overrides CLINKER_METRICS_SPOOL_DIR env var and pipeline.metrics.spool_dir in YAML.
    #[arg(long, help_heading = "Metrics")]
    pub metrics_spool_dir: Option<PathBuf>,

    /// Channel id (tenant folder under the workspace `[channel]` root) whose
    /// overlay to apply before execution. Resolves the tenant's manifest and
    /// per-target overlay, derives matching groups from its labels, and applies
    /// the layered `config`/`vars` clobber, the structural `overrides:` op
    /// stream, and `sources:` per-source patches. See `clinker channels resolve`.
    #[arg(long, help_heading = "Configuration")]
    pub channel: Option<String>,

    /// Force-include a group overlay by name (repeatable). Applies the group's
    /// `overrides` op stream and `config`/`vars` clobber regardless of its
    /// selector, with or without a channel. See `clinker channels resolve`.
    #[arg(long = "group", value_name = "NAME", help_heading = "Configuration")]
    pub groups: Vec<String>,

    /// Suppress selector-derived group membership; only explicit `--group`
    /// overlays apply.
    #[arg(long = "no-auto-groups", help_heading = "Configuration")]
    pub no_auto_groups: bool,
}

impl RunArgs {
    /// Validate the `--memory-limit` flag and resolve the string to inject into
    /// `pipeline.memory.limit`.
    ///
    /// `Ok(None)` when the flag is absent or its value is empty or
    /// whitespace-only — an ops wrapper that forwards an unset variable expands
    /// to `--memory-limit ""`, and that must fall through to the YAML budget
    /// exactly as an omitted flag would, not abort. `Ok(Some(_))` for a valid
    /// budget the caller injects; the value is the trimmed flag string, which the
    /// executor re-parses through the lenient `memory.limit` grammar. A strictly
    /// accepted value scales identically on that lenient path (held by the
    /// strict/lenient agreement test), so the byte budget is preserved. `Err` —
    /// naming the flag and echoing the value — only for a non-empty but malformed
    /// value (e.g. the decimal `4GB` where the binary `4G` was meant), which must
    /// fail loudly rather than silently collapse to the default and shrink a
    /// larger configured budget.
    pub fn resolved_memory_limit(
        &self,
    ) -> Result<Option<String>, clinker_plan::config::ConfigError> {
        let Some(raw) = self.mem_limit.as_deref() else {
            return Ok(None);
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        parse_memory_limit_bytes_strict(trimmed)
            .map(|_| Some(trimmed.to_string()))
            .map_err(|reason| {
                clinker_plan::config::ConfigError::Validation(format!(
                    "--memory-limit {raw:?} is not a valid memory budget: {reason}"
                ))
            })
    }

    /// Resolve batch_id from CLI flag or generate UUID v7.
    pub fn resolved_batch_id(&self) -> String {
        self.batch_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::now_v7().to_string())
    }
}

/// Arguments for `clinker guess` analysis and guarded concretization.
#[derive(Parser, Debug)]
pub struct GuessArgs {
    /// Path to the pipeline YAML configuration file.
    pub config: PathBuf,

    /// Select one cataloged channel and its derived groups.
    #[arg(long, value_name = "ID")]
    pub channel: Option<String>,

    /// Select one explicit, target-admitted group without a channel.
    #[arg(long, value_name = "NAME")]
    pub group: Option<String>,

    /// Narrow the effective config's numeric leaves (repeatable).
    #[arg(long = "field", value_name = "NODE.COLUMN")]
    pub fields: Vec<String>,

    /// Exhaust the frozen input manifest and exit 3 when any leaf is unresolved.
    #[arg(long)]
    pub check: bool,

    /// Exhaust evidence and atomically edit one safe, directly-authored owner.
    #[arg(long)]
    pub write: bool,

    /// Workspace root holding clinker.toml and channel/group roots.
    #[arg(long, value_name = "DIR")]
    pub base_dir: Option<PathBuf>,
}

/// Subcommands for `clinker metrics`.
#[derive(Subcommand, Debug)]
pub enum MetricsCommands {
    /// Sweep the spool directory and append records to an NDJSON archive
    #[command(
        long_about = "\
Sweep a spool directory for per-execution JSON metrics files and append \
them to a consolidated NDJSON archive. Use --delete-after-collect to clean \
up spool files after successful collection.",
        after_long_help = "\
EXAMPLES:
  # Preview what would be collected
  clinker metrics collect --spool-dir /var/spool/clinker --output-file metrics.ndjson --dry-run

  # Collect and clean up spool files
  clinker metrics collect --spool-dir /var/spool/clinker --output-file metrics.ndjson --delete-after-collect"
    )]
    Collect(CollectArgs),
}

/// Arguments for `clinker metrics collect`.
#[derive(Parser, Debug)]
pub struct CollectArgs {
    /// Spool directory to sweep (required)
    #[arg(long, required = true)]
    pub spool_dir: PathBuf,

    /// NDJSON output file to append collected records to (required)
    #[arg(long, required = true)]
    pub output_file: PathBuf,

    /// Delete spool files after successfully appending them
    #[arg(long)]
    pub delete_after_collect: bool,

    /// Print what would be collected without writing anything
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `clinker explain`.
#[derive(Parser, Debug)]
pub struct ExplainArgs {
    /// Path to the pipeline YAML configuration file.
    /// Not required when using --code alone.
    pub config: Option<PathBuf>,

    /// Exact versioned address or unique dotted shorthand to explain.
    #[arg(long)]
    pub field: Option<String>,

    /// Channel id (tenant folder under the workspace `[channel]` root) whose
    /// overlay to apply before provenance lookup, mirroring `clinker run --channel`.
    #[arg(long)]
    pub channel: Option<String>,

    /// Force-include a group overlay by name (repeatable) before provenance
    /// lookup, mirroring `clinker run --group`.
    #[arg(long = "group", value_name = "NAME")]
    pub groups: Vec<String>,

    /// Suppress selector-derived group membership; only explicit `--group`
    /// overlays apply.
    #[arg(long = "no-auto-groups")]
    pub no_auto_groups: bool,

    /// Error/warning code to look up (e.g. "E103")
    #[arg(long)]
    pub code: Option<String>,

    /// List every registered diagnostic descriptor.
    #[arg(long)]
    pub list: bool,

    /// Limit --list to one exact lifecycle status.
    #[arg(long, value_name = "STATUS")]
    pub status: Option<String>,

    /// Limit --list to one exact diagnostic category.
    #[arg(long, value_name = "CATEGORY")]
    pub category: Option<String>,

    /// Base directory for relative path resolution
    #[arg(long, default_value = ".")]
    pub base_dir: PathBuf,
}
