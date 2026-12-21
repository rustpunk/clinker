use std::path::PathBuf;

use clinker_plan::error::PipelineError;

use crate::lifecycle::RunTerminalOutcome;
#[cfg(feature = "lineage")]
use crate::lineage::is_permanent_sink_refusal;

use super::args::{Cli, Commands, GroupMembersArgs, LogLevel, MetricsCommands};
use super::attempts::quote_windows_argument;
#[cfg(windows)]
use super::attempts::render_attempt_command;
use super::channels::{
    LabelOutcome, parse_label_value, render_label_scalar, run_channels_group_members,
    set_manifest_label, validate_label_key,
};
use super::diagnostics::{
    PublicationFailureKind, classify_pipeline_error, is_cancelled_transport_error, line_byte_range,
    miette_severity, normalize_cancelled_run_error, pipeline_error_exit_code,
    publication_failure_diagnostic, resolve_compile_anchor, run_terminal_outcome,
};
use super::explain::{cap_headroom_explain, staging_plan_explain};

fn resource_failure(kind: clinker_record::owned_storage::ResourceErrorKind) -> PipelineError {
    let mut error =
        clinker_record::owned_storage::ResourceError::new(kind, 987_654_321, 123_456_789);
    error.field = Some(314_159);
    error.offset = Some(271_828);
    PipelineError::Format(clinker_format::FormatError::Resource(error))
}

#[test]
fn resource_failure_classification_preserves_typed_cause_and_registry_text() {
    use clinker_core_types::{FailureCategory, FailureClassification, RetryAdvice};
    use clinker_record::owned_storage::ResourceErrorKind::*;

    let cases = [
        (
            Budget,
            "runtime.resource.memory_budget_exceeded",
            FailureCategory::Infrastructure,
        ),
        (
            Allocation,
            "runtime.resource.allocation_failed",
            FailureCategory::Infrastructure,
        ),
        (
            Layout,
            "runtime.resource.allocation_failed",
            FailureCategory::Infrastructure,
        ),
        (
            DiskQuota,
            "runtime.resource.spill_cap_exceeded",
            FailureCategory::Infrastructure,
        ),
        (
            DescriptorQuota,
            "runtime.resource.descriptor_cap_exceeded",
            FailureCategory::Infrastructure,
        ),
        (
            Storage,
            "runtime.resource.storage_failed",
            FailureCategory::Infrastructure,
        ),
        (
            Readback,
            "runtime.resource.storage_failed",
            FailureCategory::Infrastructure,
        ),
        (
            DeliveryPoisoned,
            "runtime.resource.delivery_poisoned",
            FailureCategory::Infrastructure,
        ),
        (
            Finalized,
            "runtime.invariant.unknown",
            FailureCategory::InternalInvariant,
        ),
        (
            Authority,
            "runtime.invariant.unknown",
            FailureCategory::InternalInvariant,
        ),
    ];
    for (kind, code, category) in cases {
        let error = resource_failure(kind);
        let classification = classify_pipeline_error(&error);
        assert_eq!(classification.code(), code, "{kind:?}");
        assert_eq!(classification.category(), category, "{kind:?}");
        assert_eq!(
            classification.retry_advice(),
            RetryAdvice::PolicyRequired,
            "{kind:?}"
        );
        let registered =
            FailureClassification::for_code(code).expect("resource code is registered");
        assert_eq!(
            classification, registered,
            "{kind:?}: only registry text may leave the host"
        );
        for context in [
            "987654321",
            "123456789",
            "314159",
            "271828",
            "unregistered failure",
        ] {
            assert!(!classification.message().contains(context));
        }

        let shutdown = clinker_exec::pipeline::shutdown::ShutdownToken::new();
        for requested in [false, true] {
            if requested {
                shutdown.request();
            }
            assert_eq!(shutdown.is_requested(), requested);
            assert!(!is_cancelled_transport_error(&error));
            assert_eq!(
                run_terminal_outcome(&error),
                RunTerminalOutcome::Fail(registered.clone())
            );
            assert_eq!(pipeline_error_exit_code(&error), 4);
        }

        let wrapped = PipelineError::CompositionBodyError {
            composition_name: "private/input/customer-9182.csv".to_owned(),
            inner: Box::new(error),
        };
        assert_eq!(classify_pipeline_error(&wrapped), registered);
        assert!(!is_cancelled_transport_error(&wrapped));
        for errors in [
            vec![resource_failure(Cancelled), resource_failure(kind)],
            vec![resource_failure(kind), resource_failure(Cancelled)],
        ] {
            let mixed = PipelineError::Multiple(errors);
            assert!(!is_cancelled_transport_error(&mixed));
            assert_eq!(
                run_terminal_outcome(&mixed),
                RunTerminalOutcome::Fail(registered.clone())
            );
        }
    }
}

#[test]
fn resource_cancellation_is_abort_with_interrupted_exit_without_a_pending_signal() {
    for error in [
        resource_failure(clinker_record::owned_storage::ResourceErrorKind::Cancelled),
        PipelineError::Interrupted,
    ] {
        assert_eq!(run_terminal_outcome(&error), RunTerminalOutcome::Abort);
        assert_eq!(pipeline_error_exit_code(&error), 130);
    }
    assert!(matches!(
        run_terminal_outcome(&PipelineError::Multiple(vec![])),
        RunTerminalOutcome::Fail(_)
    ));
}

#[test]
fn resource_classification_preserves_existing_format_failure_contracts() {
    use clinker_core_types::FailureClassification;

    for (format_error, code) in [
        (
            clinker_format::FormatError::Json("private/row-9182.json: customer 7314".to_owned()),
            "source.data.invalid",
        ),
        (
            clinker_format::FormatError::Io(std::io::Error::other("private/input.csv")),
            "infrastructure.runtime.transient",
        ),
        (
            clinker_format::FormatError::Classified {
                code: "rest.http.client_error",
                message: "private/request: account 9182".to_owned(),
            },
            "rest.http.client_error",
        ),
    ] {
        let error = PipelineError::Format(format_error);
        let registered = FailureClassification::for_code(code).unwrap();
        assert_eq!(classify_pipeline_error(&error), registered);
        assert_eq!(
            run_terminal_outcome(&error),
            RunTerminalOutcome::Fail(registered)
        );
    }
}

/// A signal arriving mid-failure must not erase the failure.
///
/// Only a source cancelled inside a transport read is normalized to a
/// cancellation. A run already unwinding a data or resource defect keeps
/// it, because reporting that as a clean stop would have an orchestrator
/// re-queue a batch that will fail again the same way.
#[test]
fn a_signal_racing_a_real_failure_does_not_rewrite_it() {
    let transport = PipelineError::Io(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "peer reset",
    ));
    assert!(
        is_cancelled_transport_error(&transport),
        "a cancelled socket read unwinds as the transport's own error"
    );

    assert!(
        !is_cancelled_transport_error(&PipelineError::Io(std::io::Error::other(
            "spill run decode failed during k-way merge"
        ))),
        "the engine stamps Other on its own wrapped defects; a pending signal does not absolve them"
    );

    for defect in [
        PipelineError::SortOrderViolation {
            message: "sort order violation at node `by_date`: row 41 precedes row 40".to_owned(),
        },
        PipelineError::Interrupted,
        PipelineError::Io(std::io::Error::from(std::io::ErrorKind::StorageFull)),
        PipelineError::Io(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
    ] {
        assert!(
            !is_cancelled_transport_error(&defect),
            "{defect} must keep its own identity when a signal races it"
        );
    }
}

/// The run and the preview read a cancelled run's error through one rule.
///
/// While the shutdown is requested, a transport error the cancellation tore
/// down, bare or inside a format error, is the cancellation and exits 130.
/// Without a requested shutdown the same error keeps its identity, and so
/// does every error of another shape, including a REST reply cut off after
/// the server answered, which the REST source reports as its own failure.
#[test]
fn a_transport_error_the_cancellation_tore_down_is_the_cancellation() {
    use clinker_exec::pipeline::shutdown::ShutdownToken;

    let torn_down = || {
        [
            PipelineError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "peer reset",
            )),
            PipelineError::Format(clinker_format::FormatError::Io(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof,
            ))),
            PipelineError::Format(clinker_format::FormatError::Io(std::io::Error::from(
                std::io::ErrorKind::BrokenPipe,
            ))),
        ]
    };

    let idle = ShutdownToken::new();
    for error in torn_down() {
        let shown = error.to_string();
        let kept = normalize_cancelled_run_error(error, &idle);
        assert!(
            !matches!(kept, PipelineError::Interrupted),
            "{shown} without a requested shutdown is a failure"
        );
        assert_eq!(pipeline_error_exit_code(&kept), 4, "{shown}");
    }

    let requested = ShutdownToken::new();
    requested.request();
    for error in torn_down() {
        let shown = error.to_string();
        let normalized = normalize_cancelled_run_error(error, &requested);
        assert!(
            matches!(normalized, PipelineError::Interrupted),
            "{shown} under a requested shutdown is the cancellation"
        );
        assert_eq!(pipeline_error_exit_code(&normalized), 130, "{shown}");
        assert_eq!(
            run_terminal_outcome(&normalized),
            RunTerminalOutcome::Abort,
            "{shown}"
        );
    }

    for error in [
        PipelineError::Format(clinker_format::FormatError::Classified {
            code: "infrastructure.runtime.source_unavailable",
            message: "rest source \"api\": request_failed class=response_io_unexpectedeof"
                .to_owned(),
        }),
        PipelineError::Io(std::io::Error::other(
            "spill run decode failed during k-way merge",
        )),
        PipelineError::SortOrderViolation {
            message: "sort order violation at node `by_date`: row 41 precedes row 40".to_owned(),
        },
    ] {
        let shown = error.to_string();
        let code = pipeline_error_exit_code(&error);
        let kept = normalize_cancelled_run_error(error, &requested);
        assert!(
            !matches!(kept, PipelineError::Interrupted),
            "{shown} keeps its identity when a signal races it"
        );
        assert_eq!(pipeline_error_exit_code(&kept), code, "{shown}");
    }
}

/// The registered message is what leaves the host, so it must never be the
/// error's own text: two rounds of shape-matching sanitizers let a record
/// value and then a relative path through.
#[test]
fn an_exported_classification_never_carries_the_run_error_text() {
    let leaky = PipelineError::Config(clinker_plan::config::ConfigError::Validation(
        "output destination collision: producer \"a\" resolves to out/data.json".to_owned(),
    ));
    let classification = classify_pipeline_error(&leaky);
    assert!(
        !classification.message().contains("out/data.json"),
        "an internal path must not reach the machine terminal or the lineage facet"
    );
    assert_eq!(
        classification.message(),
        clinker_core_types::FailureClassification::for_code(classification.code())
            .expect("the arm selected a registered code")
            .message(),
        "the exported message is the registry's, not the run's"
    );
}

/// The retry advice and the printed correction have to agree.
#[cfg(feature = "lineage")]
#[test]
fn a_destination_that_will_refuse_every_retry_is_not_retryable() {
    for permanent in [
        std::io::ErrorKind::PermissionDenied,
        std::io::ErrorKind::ReadOnlyFilesystem,
        std::io::ErrorKind::NotFound,
        std::io::ErrorKind::IsADirectory,
    ] {
        assert!(
            is_permanent_sink_refusal(permanent),
            "{permanent:?} refuses the identical retry"
        );
    }
    for transient in [
        std::io::ErrorKind::BrokenPipe,
        std::io::ErrorKind::TimedOut,
        std::io::ErrorKind::Interrupted,
        // A volume that filled up is usually emptied again; sending the
        // operator to pick another destination is advice about the wrong
        // thing.
        std::io::ErrorKind::StorageFull,
    ] {
        assert!(
            !is_permanent_sink_refusal(transient),
            "{transient:?} may not recur, so a retry is not wasted work"
        );
    }
}

#[test]
fn aggregate_spill_storage_failures_use_infrastructure_exit_code() {
    use clinker_plan::SpillError;

    for kind in [
        std::io::ErrorKind::StorageFull,
        std::io::ErrorKind::PermissionDenied,
    ] {
        let error = PipelineError::Spill(SpillError::from_spill_dir_io(
            std::path::Path::new("spill"),
            std::io::Error::from(kind),
        ));
        assert_eq!(pipeline_error_exit_code(&error), 4);
        assert_eq!(
            classify_pipeline_error(&error).code(),
            "runtime.resource.spill_failed"
        );
    }
}

#[test]
fn classify_dispatch_mismatch() {
    use clinker_core_types::{FailureCategory, RetryAdvice};

    let error = PipelineError::DispatchMismatch {
        dispatcher: "dispatch_route",
        expected_kind: "route",
        actual_kind: "transform",
        node: "normalize_orders".to_owned(),
    };

    let classification = classify_pipeline_error(&error);
    assert_eq!(classification, error.failure_classification().unwrap());
    assert_eq!(classification.code(), "runtime.invariant.dispatch_mismatch");
    assert_eq!(
        classification.category(),
        FailureCategory::InternalInvariant
    );
    assert_eq!(classification.retry_advice(), RetryAdvice::PolicyRequired);
}

#[test]
fn classify_internal_invariants_distinguish_plan_poison_and_unknown() {
    use clinker_core_types::{FailureCategory, RetryAdvice};
    use clinker_record::SchemaBuilder;

    let schema = SchemaBuilder::new().with_field("id").build();
    let cases = [
        (
            PipelineError::Internal {
                op: "executor",
                node: "stage".to_owned(),
                detail: "worker thread panicked".to_owned(),
            },
            "runtime.invariant.unknown",
            "internal execution invariant failed",
            "internal error in executor 'stage': worker thread panicked",
        ),
        (
            PipelineError::MergeSortOrderViolation {
                message: "out of order merge key".to_owned(),
            },
            "runtime.invariant.unknown",
            "internal execution invariant failed",
            "spill-merge sort-order violation: out of order merge key",
        ),
        (
            PipelineError::PlanMismatch {
                op: "order_contract",
                node: "src".to_owned(),
                detail: "missing compiled source order proof".to_owned(),
            },
            "runtime.invariant.plan_mismatch",
            "compiled plan and runtime state disagree",
            "internal plan mismatch in order_contract 'src': missing compiled source order proof",
        ),
        (
            PipelineError::SchemaMismatch {
                expected: schema.clone(),
                actual: schema,
                operator_name: "norm".to_owned(),
                operator_kind: "transform",
                upstream_name: "src".to_owned(),
            },
            "runtime.invariant.plan_mismatch",
            "compiled plan and runtime state disagree",
            "E314 Schema mismatch",
        ),
        (
            PipelineError::CompositionBodyMissing {
                composition_name: "comp".to_owned(),
            },
            "runtime.invariant.plan_mismatch",
            "compiled plan and runtime state disagree",
            "body handle resolves to no entry in composition_bodies",
        ),
        (
            PipelineError::CompositionUnknownPort {
                composition_name: "comp".to_owned(),
                port_name: "in".to_owned(),
            },
            "runtime.invariant.plan_mismatch",
            "compiled plan and runtime state disagree",
            "input port 'in' has no body-side consumer",
        ),
        (
            PipelineError::CompositionDepthExceeded {
                composition_name: "comp".to_owned(),
                depth: 17,
            },
            "runtime.invariant.plan_mismatch",
            "compiled plan and runtime state disagree",
            "E112 runtime composition recursion depth exceeded",
        ),
        (
            PipelineError::PoisonedState {
                op: "executor",
                node: "src".to_owned(),
                detail: "stable source_vars RwLock poisoned".to_owned(),
            },
            "runtime.invariant.poisoned_state",
            "shared runtime state is unavailable",
            "internal poisoned state in executor 'src': stable source_vars RwLock poisoned",
        ),
    ];

    for (error, expected_code, expected_msg, expected_display) in cases {
        let classification = classify_pipeline_error(&error);
        assert_eq!(
            Some(classification.clone()),
            error.failure_classification(),
            "CLI and PipelineError classifications must match for {error:?}"
        );
        assert_eq!(classification.code(), expected_code, "{error:?}");
        assert_eq!(classification.message(), expected_msg, "{error:?}");
        assert_eq!(
            classification.category(),
            FailureCategory::InternalInvariant,
            "{error:?}"
        );
        assert_eq!(
            classification.retry_advice(),
            RetryAdvice::PolicyRequired,
            "{error:?}"
        );
        assert_eq!(pipeline_error_exit_code(&error), 1, "{error:?}");
        assert!(
            error.to_string().contains(expected_display),
            "expected Display to contain {expected_display:?}, got {}",
            error
        );
    }
}

#[test]
fn runtime_failure_classification_distinguishes_policy_from_transience() {
    use clinker_core_types::RetryAdvice;
    use clinker_plan::runtime_error::{
        ConsumerLabel, EnforcedLimit, LimitReading, MemoryShortfallReport, MemorySurface,
        SpillError, suggested_limit_floor,
    };

    let cases = [
        (
            PipelineError::MemoryBudgetExceeded {
                report: Box::new(MemoryShortfallReport {
                    requester: Some(ConsumerLabel {
                        node: "aggregate".to_owned(),
                        surface: MemorySurface::GroupState,
                    }),
                    group_first_row: None,
                    join_partition_distinct_keys: None,
                    reading: LimitReading::Charged,
                    requested_bytes: 1,
                    limit: EnforcedLimit::MemoryLimit(1),
                    charged_bytes: 1,
                    private_bytes: None,
                    holders: Vec::new(),
                    other_holders_count: 0,
                    other_holders_bytes: 0,
                    unattributed_bytes: 1,
                    unspillable_bytes: 1,
                    reclaim: None,
                    suggested_limit_bytes: suggested_limit_floor(1, 1),
                    oversized: false,
                }),
            },
            "runtime.resource.memory_budget_exceeded",
            RetryAdvice::PolicyRequired,
        ),
        (
            PipelineError::UnsatisfiableMemoryBudget {
                limit: 1,
                baseline_rss: 2,
            },
            "admission.configuration.memory_budget_unsatisfiable",
            RetryAdvice::DoNotRetry,
        ),
        (
            PipelineError::SpillCapExceeded {
                node: "sort".to_owned(),
                cap: 1,
                attempted: 2,
                current: 2,
            },
            "runtime.resource.spill_cap_exceeded",
            RetryAdvice::PolicyRequired,
        ),
        (
            PipelineError::Spill(SpillError::Io(std::io::Error::other("closed"))),
            "runtime.resource.spill_failed",
            RetryAdvice::RetryWithBackoff,
        ),
    ];

    for (error, expected_code, expected_retry) in cases {
        let classification = classify_pipeline_error(&error);
        assert_eq!(classification.code(), expected_code);
        assert_eq!(classification.retry_advice(), expected_retry);
    }
}

#[test]
fn multiple_failure_classification_is_order_independent_and_fail_closed() {
    let classify = |errors| classify_pipeline_error(&PipelineError::Multiple(errors));
    let first = classify(vec![
        PipelineError::Io(std::io::Error::other("temporary")),
        PipelineError::SpillCapExceeded {
            node: "sort".to_owned(),
            cap: 1,
            attempted: 2,
            current: 2,
        },
        PipelineError::SortOrderViolation {
            message: "out of order".to_owned(),
        },
    ]);
    let reversed = classify(vec![
        PipelineError::SortOrderViolation {
            message: "out of order".to_owned(),
        },
        PipelineError::SpillCapExceeded {
            node: "sort".to_owned(),
            cap: 1,
            attempted: 2,
            current: 2,
        },
        PipelineError::Io(std::io::Error::other("temporary")),
    ]);

    assert_eq!(first.code(), "source.data.invalid");
    assert_eq!(first, reversed);
}

#[test]
fn publication_failure_diagnostics_are_path_safe_and_actionable() {
    let execution_id = "018f47a2-9a41-7a27-b4d6-4f7137e3c273";
    for failure in [
        PublicationFailureKind::Readiness,
        PublicationFailureKind::ReadinessAndAbandonment,
        PublicationFailureKind::CleanupDebt(2),
        PublicationFailureKind::Incomplete(1),
        PublicationFailureKind::Publish("I/O operation".to_owned()),
    ] {
        let rendered = publication_failure_diagnostic(execution_id, failure);
        assert!(rendered.contains(execution_id), "{rendered}");
        assert!(rendered.contains("clinker attempts inspect"), "{rendered}");
        assert!(!rendered.contains("/tmp/"), "{rendered}");
        assert!(!rendered.contains("\\Users\\"), "{rendered}");
    }
}

#[cfg(windows)]
#[test]
fn windows_argument_quoting_round_trips_through_cmd() {
    use std::os::windows::process::CommandExt;

    let expected = [
        "argument with spaces",
        r#"say "hello""#,
        r"C:\",
        r"C:\Program Files\",
        "",
    ];
    let output_dir = tempfile::tempdir().expect("temporary output directory");
    let output_path = output_dir.path().join("argv.json");
    let probe_name = format!(
        "{}::windows_argument_probe",
        module_path!()
            .strip_prefix("clinker::")
            .unwrap_or(module_path!())
    );
    let mut argv = vec![
        std::env::current_exe()
            .expect("current test executable")
            .into_os_string()
            .into_string()
            .expect("test executable path should be Unicode"),
        "--exact".to_owned(),
        probe_name.clone(),
        "--ignored".to_owned(),
        "--".to_owned(),
    ];
    argv.extend(expected.iter().map(|value| (*value).to_owned()));

    let command = render_attempt_command(&argv);
    let mut process = std::process::Command::new("cmd.exe");
    process.args(["/D", "/S", "/C"]);
    // cmd.exe requires one additional pair of quotes around the complete
    // raw command after `/C`; `raw_arg` avoids Command::arg quoting that
    // wrapper a second time.
    process.raw_arg(format!("\"{command}\""));
    let output = process
        .env("CLINKER_ARGV_PROBE_OUTPUT", &output_path)
        .output()
        .expect("cmd.exe should launch the argv probe");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "argv probe failed: {stderr}");
    assert!(
        stdout.contains("1 passed"),
        "expected exact filter `{probe_name}` to run 1 test, stdout was: {stdout}"
    );
    let actual: Vec<String> = serde_json::from_slice(
        &std::fs::read(output_path).expect("argv probe should write its captured arguments"),
    )
    .expect("argv probe output should be JSON");
    assert_eq!(actual, expected);
}

#[cfg(windows)]
#[test]
#[ignore = "launched by windows_argument_quoting_round_trips_through_cmd"]
fn windows_argument_probe() {
    let output_path = std::env::var_os("CLINKER_ARGV_PROBE_OUTPUT")
        .expect("argv probe output path should be provided");
    let actual = std::env::args()
        .skip_while(|argument| argument != "--")
        .skip(1)
        .collect::<Vec<_>>();
    std::fs::write(
        output_path,
        serde_json::to_vec(&actual).expect("captured arguments should serialize"),
    )
    .expect("captured arguments should be written");
}

#[test]
fn windows_argument_quoting_preserves_quotes_and_trailing_backslashes() {
    assert_eq!(quote_windows_argument(""), "\"\"");
    assert_eq!(
        quote_windows_argument(r#"C:\Program Files\"#),
        "\"C:\\Program Files\\\\\""
    );
    assert_eq!(
        quote_windows_argument(r#"say "hello"\"#),
        "\"say \\\"hello\\\"\\\\\""
    );
}

#[test]
fn line_byte_range_handles_lf_crlf_and_lone_cr() {
    for text in ["one\ntwo\nthree", "one\r\ntwo\r\nthree", "one\rtwo\rthree"] {
        assert_eq!(line_byte_range(text, 1), Some((0, 3)));
        assert_eq!(&text[line_byte_range(text, 2).unwrap().0..][..3], "two");
        assert_eq!(&text[line_byte_range(text, 3).unwrap().0..][..5], "three");
        assert_eq!(line_byte_range(text, 4), None);
    }
}
use clap::Parser;

#[test]
fn declared_type_threshold_uses_the_data_quality_exit_code() {
    let declared_type_threshold = PipelineError::TypeErrorThresholdExceeded {
        observed_rate: 0.25,
        max_rate: 0.20,
        observed_count: 1,
        total_count: 4,
    };
    let dlq_rate_threshold = PipelineError::DlqRateExceeded {
        source: Some(std::sync::Arc::from("input")),
        observed_rate: 0.25,
        max_rate: 0.20,
        observed_count: 1,
        total_count: 4,
    };

    assert_eq!(pipeline_error_exit_code(&declared_type_threshold), 3);
    assert_eq!(
        pipeline_error_exit_code(&declared_type_threshold),
        pipeline_error_exit_code(&dlq_rate_threshold),
    );
}

// ── Plan-diagnostic rendering ───────────────────────────────────────

#[test]
fn line_byte_range_excludes_the_line_terminator() {
    let lf = "alpha\nbravo\ncharlie\n";
    assert_eq!(line_byte_range(lf, 1), Some((0, 5)));
    assert_eq!(line_byte_range(lf, 2), Some((6, 5)));
    assert_eq!(line_byte_range(lf, 3), Some((12, 7)));
    // Past the last line there is nothing to underline.
    assert_eq!(line_byte_range(lf, 9), None);
}

#[test]
fn line_byte_range_excludes_a_carriage_return() {
    // A YAML saved on Windows ends every line with CRLF. Counting the
    // `\r` would run the underline one column past the last visible
    // character of the line.
    let crlf = "alpha\r\nbravo\r\ncharlie\r\n";
    assert_eq!(line_byte_range(crlf, 1), Some((0, 5)));
    assert_eq!(line_byte_range(crlf, 2), Some((7, 5)));
    assert_eq!(line_byte_range(crlf, 3), Some((14, 7)));
    // A final line with no terminator at all still measures correctly.
    assert_eq!(line_byte_range("only", 1), Some((0, 4)));
    assert_eq!(line_byte_range("only\r", 1), Some((0, 4)));
}

#[test]
fn severity_maps_through_rather_than_flattening_to_error() {
    use clinker_core_types::Severity;
    assert!(matches!(
        miette_severity(Severity::Error),
        miette::Severity::Error
    ));
    assert!(matches!(
        miette_severity(Severity::Warning),
        miette::Severity::Warning
    ));
    assert!(matches!(
        miette_severity(Severity::Note),
        miette::Severity::Advice
    ));
}

// ── CH-15: label-value inference / rendering ────────────────────────

#[test]
fn label_value_inference_typing() {
    assert_eq!(parse_label_value("true"), serde_json::Value::Bool(true));
    assert_eq!(parse_label_value("false"), serde_json::Value::Bool(false));
    assert_eq!(parse_label_value("3"), serde_json::Value::from(3i64));
    assert_eq!(
        parse_label_value("enterprise"),
        serde_json::Value::from("enterprise")
    );
    assert!(parse_label_value("0.9").is_number());
    // Non-numeric leading char stays a string even if f64 could parse it.
    assert_eq!(parse_label_value("inf"), serde_json::Value::from("inf"));
}

#[test]
fn label_scalar_rendering_quotes_only_when_needed() {
    assert_eq!(
        render_label_scalar(&serde_json::Value::from("west")),
        "west"
    );
    assert_eq!(render_label_scalar(&serde_json::Value::from(3i64)), "3");
    assert_eq!(render_label_scalar(&serde_json::Value::Bool(true)), "true");
    // A string that would otherwise be read as a bool/number must be quoted.
    assert_eq!(
        render_label_scalar(&serde_json::Value::from("true")),
        "\"true\""
    );
    assert_eq!(render_label_scalar(&serde_json::Value::from("3")), "\"3\"");
    assert_eq!(
        render_label_scalar(&serde_json::Value::from("a: b")),
        "\"a: b\""
    );
    // YAML 1.1 booleans/nulls the reader resolves case-insensitively, and the
    // single-letter forms, must be quoted so they stay strings on reload.
    for s in [
        "True", "TRUE", "Yes", "No", "OFF", "Null", "y", "Y", "n", "N", "~",
    ] {
        let q = render_label_scalar(&serde_json::Value::from(s));
        assert!(q.starts_with('"'), "{s} must be quoted, got {q}");
    }
    // YAML numeric forms Rust's parser misses (hex/oct/bin/underscore) must
    // also quote so they are not re-read as ints/floats.
    for s in ["0x1f", "0o17", "0b101", "1_000", ".inf"] {
        let q = render_label_scalar(&serde_json::Value::from(s));
        assert!(q.starts_with('"'), "{s} must be quoted, got {q}");
    }
    // Leading/trailing whitespace would be trimmed by a bare scalar.
    assert_eq!(
        render_label_scalar(&serde_json::Value::from(" west")),
        "\" west\""
    );
    // Ordinary string labels stay bare, including interior punctuation.
    assert_eq!(
        render_label_scalar(&serde_json::Value::from("west-coast")),
        "west-coast"
    );
}

#[test]
fn label_key_validation() {
    assert!(validate_label_key("tier").is_ok());
    assert!(validate_label_key("region_west").is_ok());
    assert!(validate_label_key("").is_err());
    assert!(validate_label_key("has space").is_err());
    assert!(validate_label_key("dotted.key").is_err());
}

// ── CH-15: label set is idempotent and format-preserving ─────────────

fn write_channel_manifest(root: &std::path::Path, id: &str, body: &str) -> std::path::PathBuf {
    let dir = root.join("channel").join(id);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(clinker_channel::CHANNEL_MANIFEST_FILE);
    std::fs::write(&path, body).unwrap();
    path
}

#[test]
fn label_set_inserts_updates_and_is_idempotent() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    // Manifest with a comment and existing config that must survive.
    let path = write_channel_manifest(
        root,
        "acme",
        "channel:\n  name: acme\n  targets: [sales.orders]\n# keep me\nlabels:\n  region: west\nconfig:\n  fraud.threshold: { value: 0.9 }\n",
    );

    // Insert a new label.
    let out = set_manifest_label(
        &path,
        "acme",
        "tier",
        &serde_json::Value::from("enterprise"),
    )
    .unwrap();
    assert!(matches!(out, LabelOutcome::Updated));
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.contains("# keep me"), "comment preserved:\n{text}");
    assert!(
        text.contains("fraud.threshold: { value: 0.9 }"),
        "config preserved:\n{text}"
    );
    assert!(
        text.contains("region: west") && text.contains("tier: enterprise"),
        "{text}"
    );

    // Re-running with the same value is a no-op.
    let out = set_manifest_label(
        &path,
        "acme",
        "tier",
        &serde_json::Value::from("enterprise"),
    )
    .unwrap();
    assert!(matches!(out, LabelOutcome::Unchanged));
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        text,
        "idempotent write"
    );

    // Overwriting an existing label value updates it.
    let out =
        set_manifest_label(&path, "acme", "region", &serde_json::Value::from("east")).unwrap();
    assert!(matches!(out, LabelOutcome::Updated));
    let m = clinker_channel::ChannelManifest::load(&path).unwrap();
    assert_eq!(
        m.labels.get("region"),
        Some(&serde_json::Value::from("east"))
    );
}

#[test]
fn label_set_with_interleaved_comment_stays_valid_yaml() {
    // A column-0 comment sitting *between* indented label lines must not
    // orphan the labels after it — the rebuilt block absorbs the region and
    // the result re-parses with every label present and `config:` intact.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let path = write_channel_manifest(
        root,
        "acme",
        "channel:\n  name: acme\n  targets: [sales.orders]\nlabels:\n  region: west\n# note\n  region2: east\nconfig:\n  k.v: { value: 1 }\n",
    );
    set_manifest_label(
        &path,
        "acme",
        "tier",
        &serde_json::Value::from("enterprise"),
    )
    .unwrap();
    let m = clinker_channel::ChannelManifest::load(&path).unwrap();
    assert_eq!(
        m.labels.get("region"),
        Some(&serde_json::Value::from("west"))
    );
    assert_eq!(
        m.labels.get("region2"),
        Some(&serde_json::Value::from("east"))
    );
    assert_eq!(
        m.labels.get("tier"),
        Some(&serde_json::Value::from("enterprise"))
    );
    assert!(m.config.contains_key("k.v"), "config survives");
}

#[test]
fn label_set_rejects_absent_manifest_without_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join("channel").join("globex");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(clinker_channel::CHANNEL_MANIFEST_FILE);

    let error = set_manifest_label(
        &path,
        "globex",
        "tier",
        &serde_json::Value::from("enterprise"),
    )
    .expect_err("targetless manifests must not be created");
    assert!(error.contains("channel.targets"), "{error}");
    assert!(!path.exists(), "an invalid manifest must not be written");
}

// ── CH-15: group members via the full command ───────────────────────

#[test]
fn group_members_lists_selector_matches() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    std::fs::write(
        root.join("clinker.toml"),
        "[channel]\nroot=\"channel\"\n[group]\nroot=\"group\"\n",
    )
    .unwrap();
    std::fs::create_dir_all(root.join("group")).unwrap();
    std::fs::write(
        root.join("group/enterprise.group.yaml"),
        "group:\n  name: enterprise\n  targets: { pipelines: [sales.orders] }\n  match: 'tier == \"enterprise\"'\n",
    )
    .unwrap();
    write_channel_manifest(
        root,
        "acme",
        "channel:\n  name: acme\n  targets: [sales.orders]\nlabels:\n  tier: enterprise\n",
    );
    write_channel_manifest(
        root,
        "beta",
        "channel:\n  name: beta\n  targets: [sales.orders]\nlabels:\n  tier: basic\n",
    );

    let code = run_channels_group_members(&GroupMembersArgs {
        group: "enterprise".to_string(),
        base_dir: root.to_path_buf(),
    })
    .unwrap();
    assert_eq!(code, 0, "acme matches, beta does not, no selector errors");
}

/// The compile anchor must reconstruct the pipeline file's directory —
/// the same directory the runtime source-discovery layer anchors on — and
/// must NOT collapse to the process CWD. Here the pipeline lives in a temp
/// directory that is not the CWD, so an anchor equal to the CWD would mean
/// compile-time source-size estimates name different files than the run
/// reads.
#[test]
fn compile_anchor_reconstructs_pipeline_dir_not_cwd() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let pdir = tmp.path().canonicalize().expect("canonicalize tmp");
    let pipeline = pdir.join("pipeline.yaml");
    std::fs::write(&pipeline, "pipeline:\n  name: x\n").expect("write pipeline");

    let (workspace_root, pipeline_dir) = resolve_compile_anchor(&pipeline, None);
    assert_eq!(
        workspace_root.join(&pipeline_dir),
        pdir,
        "anchor must reconstruct the pipeline file's directory"
    );
    let cwd = std::env::current_dir()
        .ok()
        .and_then(|c| c.canonicalize().ok());
    assert_ne!(
        Some(workspace_root.join(&pipeline_dir)),
        cwd,
        "the temp pipeline dir is not the CWD; the anchor must not collapse to the CWD"
    );
    assert_eq!(
        pipeline_dir,
        PathBuf::new(),
        "with no --base-dir the pipeline lives at the workspace root"
    );
}

/// With `--base-dir` set to an ancestor of the pipeline file, the join of
/// workspace_root + pipeline_dir must still reconstruct the pipeline
/// file's directory (the runtime discovery anchor), with pipeline_dir the
/// relative offset.
#[test]
fn compile_anchor_honors_base_dir_ancestor() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().canonicalize().expect("canonicalize tmp");
    let sub = root.join("sub").join("nested");
    std::fs::create_dir_all(&sub).expect("mkdir nested");
    let pipeline = sub.join("pipeline.yaml");
    std::fs::write(&pipeline, "pipeline:\n  name: x\n").expect("write pipeline");

    let (workspace_root, pipeline_dir) = resolve_compile_anchor(&pipeline, Some(&root));
    assert_eq!(workspace_root, root, "workspace root is the --base-dir");
    assert_eq!(
        pipeline_dir,
        PathBuf::from("sub").join("nested"),
        "pipeline_dir is the offset from base-dir to the pipeline directory"
    );
    assert_eq!(
        workspace_root.join(&pipeline_dir),
        sub,
        "join must reconstruct the pipeline file's directory"
    );
}

#[test]
fn test_cli_run_positional_config_path() {
    let cli = Cli::try_parse_from(["clinker", "run", "pipeline.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => assert_eq!(args.config, PathBuf::from("pipeline.yaml")),
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_dry_run_flag() {
    let cli = Cli::try_parse_from(["clinker", "run", "--dry-run", "pipeline.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => assert!(args.dry_run),
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_log_level_default() {
    let cli = Cli::try_parse_from(["clinker", "run", "pipeline.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => assert_eq!(args.log_level, LogLevel::Info),
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_memory_limit_suffix_k() {
    let cli = Cli::try_parse_from(["clinker", "run", "--memory-limit", "512K", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert_eq!(
                args.resolved_memory_limit().unwrap(),
                Some("512K".to_string())
            )
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_memory_limit_suffix_m() {
    let cli = Cli::try_parse_from(["clinker", "run", "--memory-limit", "256M", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert_eq!(
                args.resolved_memory_limit().unwrap(),
                Some("256M".to_string())
            )
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_memory_limit_suffix_g() {
    let cli = Cli::try_parse_from(["clinker", "run", "--memory-limit", "2G", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert_eq!(
                args.resolved_memory_limit().unwrap(),
                Some("2G".to_string())
            )
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_memory_limit_bare_bytes() {
    let cli =
        Cli::try_parse_from(["clinker", "run", "--memory-limit", "1000000", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert_eq!(
                args.resolved_memory_limit().unwrap(),
                Some("1000000".to_string())
            )
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_memory_limit_absent_resolves_to_none() {
    // An omitted flag resolves to `None`, so the caller leaves the YAML
    // budget (and the arbitrator's own default) untouched.
    let cli = Cli::try_parse_from(["clinker", "run", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => assert_eq!(args.resolved_memory_limit().unwrap(), None),
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_memory_limit_empty_treated_as_absent() {
    // An ops wrapper like `clinker run --memory-limit "$CLINKER_MEM" ...`
    // expands an unset variable to `--memory-limit ""`. An empty or
    // whitespace-only value must resolve to `None` — falling back to the YAML
    // budget exactly as an omitted flag would — never a hard abort.
    for empty in ["", "   "] {
        let cli =
            Cli::try_parse_from(["clinker", "run", "--memory-limit", empty, "p.yaml"]).unwrap();
        match cli.command {
            Commands::Run(args) => assert_eq!(
                args.resolved_memory_limit().unwrap(),
                None,
                "empty flag value {empty:?} must resolve to None"
            ),
            _ => panic!("expected Run command"),
        }
    }
}

#[test]
fn test_cli_run_memory_limit_malformed_fails_naming_flag() {
    // A malformed value (the decimal `4GB` where the binary `4G` is meant,
    // or plain garbage) must be rejected at the boundary — naming the flag
    // and echoing the value — never coerced to the default, which would
    // silently shrink a larger configured budget.
    for bad in ["4GB", "notanumber"] {
        let cli = Cli::try_parse_from(["clinker", "run", "--memory-limit", bad, "p.yaml"]).unwrap();
        match cli.command {
            Commands::Run(args) => match args.resolved_memory_limit() {
                Err(clinker_plan::config::ConfigError::Validation(msg)) => {
                    assert!(
                        msg.contains("--memory-limit") && msg.contains(bad),
                        "diagnostic must name the flag and echo {bad:?}; got: {msg}"
                    );
                }
                other => panic!("expected a validation error for {bad:?}, got: {other:?}"),
            },
            _ => panic!("expected Run command"),
        }
    }
}

#[test]
fn test_cli_run_memory_limit_overflow_fails_naming_flag() {
    // A well-formed but oversized value (numeric part fits, suffix multiply
    // overflows `u64`) must also fail naming the flag the operator passed,
    // not the YAML `memory.limit` key.
    let cli = Cli::try_parse_from(["clinker", "run", "--memory-limit", "17179869184G", "p.yaml"])
        .unwrap();
    match cli.command {
        Commands::Run(args) => match args.resolved_memory_limit() {
            Err(clinker_plan::config::ConfigError::Validation(msg)) => {
                assert!(
                    msg.contains("--memory-limit") && msg.contains("overflow"),
                    "diagnostic must name the flag and the overflow; got: {msg}"
                );
            }
            other => panic!("expected a validation error, got: {other:?}"),
        },
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_error_threshold_is_retired() {
    let error = Cli::try_parse_from(["clinker", "run", "p.yaml", "--error-threshold", "10"])
        .expect_err("the retired flag must not parse");
    assert!(error.to_string().contains("--error-threshold"));
}

#[test]
fn test_cli_run_batch_id_default_uuid() {
    let cli = Cli::try_parse_from(["clinker", "run", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert!(args.batch_id.is_none());
            let id = args.resolved_batch_id();
            uuid::Uuid::parse_str(&id).expect("default batch_id should be valid UUID");
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_quiet_flag() {
    let cli = Cli::try_parse_from(["clinker", "run", "--quiet", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => assert!(args.quiet),
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_force_flag() {
    let cli = Cli::try_parse_from(["clinker", "run", "--force", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => assert!(args.force),
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_run_metrics_spool_dir_flag() {
    let cli = Cli::try_parse_from([
        "clinker",
        "run",
        "--metrics-spool-dir",
        "/var/spool/clinker",
        "p.yaml",
    ])
    .unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert_eq!(
                args.metrics_spool_dir,
                Some(PathBuf::from("/var/spool/clinker"))
            );
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_cli_metrics_collect_parses() {
    let cli = Cli::try_parse_from([
        "clinker",
        "metrics",
        "collect",
        "--spool-dir",
        "/var/spool/clinker",
        "--output-file",
        "/data/metrics.ndjson",
        "--delete-after-collect",
    ])
    .unwrap();
    match cli.command {
        Commands::Metrics {
            subcommand: MetricsCommands::Collect(args),
        } => {
            assert_eq!(args.spool_dir, PathBuf::from("/var/spool/clinker"));
            assert_eq!(args.output_file, PathBuf::from("/data/metrics.ndjson"));
            assert!(args.delete_after_collect);
            assert!(!args.dry_run);
        }
        _ => panic!("expected Metrics::Collect command"),
    }
}

#[test]
fn test_cli_metrics_collect_dry_run() {
    let cli = Cli::try_parse_from([
        "clinker",
        "metrics",
        "collect",
        "--spool-dir",
        "/spool",
        "--output-file",
        "/out.ndjson",
        "--dry-run",
    ])
    .unwrap();
    match cli.command {
        Commands::Metrics {
            subcommand: MetricsCommands::Collect(args),
        } => {
            assert!(args.dry_run);
        }
        _ => panic!("expected Metrics::Collect command"),
    }
}

#[test]
fn test_cli_run_env_flag() {
    let cli = Cli::try_parse_from(["clinker", "run", "--env", "prod", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => assert_eq!(args.env, Some("prod".into())),
        _ => panic!("expected Run command"),
    }
}

// ── Dry-run -n CLI tests ──────────────────────────────────────

#[test]
fn test_dry_run_n_flag() {
    let cli = Cli::try_parse_from(["clinker", "run", "--dry-run", "-n", "10", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert!(args.dry_run);
            assert_eq!(args.dry_run_n.map(std::num::NonZeroU64::get), Some(10));
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_dry_run_output_flag() {
    let cli = Cli::try_parse_from([
        "clinker",
        "run",
        "--dry-run",
        "-n",
        "5",
        "--dry-run-output",
        "out.csv",
        "p.yaml",
    ])
    .unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert!(args.dry_run);
            assert_eq!(args.dry_run_n.map(std::num::NonZeroU64::get), Some(5));
            assert_eq!(args.dry_run_output, Some(PathBuf::from("out.csv")));
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_dry_run_without_n_config_only() {
    let cli = Cli::try_parse_from(["clinker", "run", "--dry-run", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert!(args.dry_run);
            assert!(args.dry_run_n.is_none());
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn test_dry_run_default_stdout() {
    let cli = Cli::try_parse_from(["clinker", "run", "--dry-run", "-n", "3", "p.yaml"]).unwrap();
    match cli.command {
        Commands::Run(args) => {
            assert!(args.dry_run_output.is_none()); // default to stdout
        }
        _ => panic!("expected Run command"),
    }
}

#[test]
fn cap_headroom_explain_states_per_invocation_and_warns_over_threshold() {
    // 9 GB estimate vs a 10 GB cap is 90%, over the 80% threshold → warning
    // line, plus the per-invocation disclaimer (#311).
    let out = cap_headroom_explain(Some(10_000_000_000), 9_000_000_000);
    assert!(
        out.contains("Cap headroom:"),
        "must render headroom line: {out}"
    );
    assert!(
        out.contains("per invocation") && out.contains("sibling invocations"),
        "must disclaim sibling invocations sharing the volume: {out}"
    );
    assert!(
        out.contains("WARNING"),
        "90% of cap must emit a warning: {out}"
    );

    // 50% of the cap is under threshold → headroom line, no WARNING.
    let ok = cap_headroom_explain(Some(10_000_000_000), 5_000_000_000);
    assert!(ok.contains("Cap headroom:"));
    assert!(!ok.contains("WARNING"), "50% of cap must not warn: {ok}");

    // No cap configured → nothing rendered (unlimited spill has no headroom).
    assert!(cap_headroom_explain(None, 5_000_000_000).is_empty());
}

#[test]
fn staging_plan_explain_reports_disabled_in_place() {
    let config: clinker_plan::config::PipelineConfig = clinker_plan::config::parse_config(
        r#"
pipeline:
  name: x
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: a, type: string }
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: out.csv
"#,
    )
    .expect("parse");
    let policy = clinker_plan::config::StagingPolicy::default();
    let out = staging_plan_explain(&config, &policy, std::path::Path::new("."));
    assert!(out.contains("=== Staging Plan ==="));
    assert!(
        out.contains("Source staging is disabled"),
        "disabled policy must say every source reads in place: {out}"
    );
}

#[test]
fn staging_plan_explain_reports_staged_path_for_matched_source() {
    let tmp = tempfile::tempdir().expect("tempdir");
    std::fs::write(tmp.path().join("orders.csv"), b"a\n1\n").expect("write source");
    let stage_dir = tempfile::tempdir().expect("stage dir");
    let config: clinker_plan::config::PipelineConfig = clinker_plan::config::parse_config(
        r#"
pipeline:
  name: x
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: a, type: string }
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: out.csv
"#,
    )
    .expect("parse");
    let policy = clinker_plan::config::StagingPolicy {
        enabled: true,
        dir: Some(stage_dir.path().to_path_buf()),
        patterns: vec!["*.csv".into()],
        ..Default::default()
    };
    let out = staging_plan_explain(&config, &policy, tmp.path());
    assert!(out.contains("=== Staging Plan ==="));
    assert!(
        out.contains("Source 'orders':") && out.contains("staged: yes"),
        "a matched source must report staged: yes with its path: {out}"
    );
    assert!(
        out.contains(".staged"),
        "the resolved staged path must appear: {out}"
    );
}
