//! Runtime consumption of sealed composition-body Source activation groups.

use std::collections::BTreeMap;
use std::sync::Arc;

use clinker_plan::error::PipelineError;
use clinker_plan::plan::composition_body::BodyScopeId;
use clinker_plan::plan::execution::{
    CompiledSourceInstanceId, CompiledSourceScope, ExecutionPlanDag, PlanNode,
    SourceActivationGroupId, SourceActivationPlan,
};

use super::capabilities::{ActiveActivationGroup, AdmittedRunCapabilities, RunCapabilityError};
use super::context::SourceRuntimePolicy;
use super::ingest::{IngestTaskOutcome, ingest_source_body};
use super::source_stream::{SourceConsumer, SourceIngestChannel, SourceStreamEvent};
use crate::pipeline::memory::ledger::Requester;
use crate::pipeline::memory::{ConsumerHandle, ConsumerId, MemoryArbitrator};
use crate::telemetry::{
    MetricKey, SpanFact, SpanName, SpanStatus, TelemetryProducer, unix_nanos_now,
};

type SourceReceiver = crossbeam_channel::Receiver<SourceStreamEvent>;
type SourceConsumerRegistration = (ConsumerId, Arc<ConsumerHandle>);
const SOURCE_LIFECYCLE_SCOPE: &str = "source";

struct ActiveGroupRuntime {
    scope: BodyScopeId,
    group: ActiveActivationGroup,
    workers: Vec<super::ingest::SourceWorker>,
}

/// Receivers and memory registrations produced by one atomic group activation.
pub(crate) struct ActivatedSourceGroup {
    pub(crate) receivers: Vec<(String, SourceReceiver)>,
    pub(crate) consumers: Vec<(String, SourceConsumerRegistration)>,
}

/// Run-local controller for the planner's sealed activation inventory.
///
/// The controller indexes only immutable configuration-derived identities. It
/// never resolves a catalog entry, physical path, profile, or credential. Live
/// input-growing state resides in the bounded Source channels registered with
/// the run's [`MemoryArbitrator`].
pub(crate) struct SourceActivationController {
    plan: SourceActivationPlan,
    capabilities: AdmittedRunCapabilities,
    active: BTreeMap<SourceActivationGroupId, ActiveGroupRuntime>,
    source_runtime: SourceRuntimePolicy,
}

impl SourceActivationController {
    pub(crate) fn new(
        plan: SourceActivationPlan,
        capabilities: AdmittedRunCapabilities,
        source_runtime: SourceRuntimePolicy,
    ) -> Self {
        Self {
            plan,
            capabilities,
            active: BTreeMap::new(),
            source_runtime,
        }
    }

    pub(crate) fn source_runtime(&self) -> SourceRuntimePolicy {
        self.source_runtime.clone()
    }

    /// Activate the complete group containing `instance`, exactly once.
    ///
    /// The pre-admitted group lease transfers before any opener runs. Every
    /// opener completes before a Source channel is registered or a worker is
    /// spawned, so partial open failure cannot start downstream work.
    // The run capabilities remain explicit at this activation boundary.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn activate(
        &mut self,
        instance: CompiledSourceInstanceId,
        dag: &ExecutionPlanDag,
        logical_prefix: &str,
        memory: &Arc<MemoryArbitrator>,
        shutdown: Option<crate::pipeline::shutdown::ShutdownToken>,
        failure_stop: crate::pipeline::shutdown::FailureStop,
        telemetry: Option<&TelemetryProducer>,
        allocation: &crate::executor::preparation::AllocationAttribution,
    ) -> Result<Option<ActivatedSourceGroup>, PipelineError> {
        let CompiledSourceScope::CompositionBody(scope) = instance.scope else {
            return Ok(None);
        };
        let group = self
            .plan
            .groups()
            .iter()
            .find(|group| group.members().contains(&instance))
            .ok_or_else(|| PipelineError::PlanMismatch {
                op: "source-activation",
                node: String::new(),
                detail: "compiled body Source has no sealed activation group".to_string(),
            })?;
        let group_id = group.id();
        if self.active.contains_key(&group_id) {
            return Ok(None);
        }
        let members: Box<[_]> = group.members().into();

        let mut active = self
            .capabilities
            .take_group(group_id)
            .map_err(capability_error)?;
        for member in members.iter().copied() {
            let source_name = source_name_for(dag, member)?;
            let logical_node = if logical_prefix.is_empty() {
                source_name.to_string()
            } else {
                format!("{logical_prefix}.{source_name}")
            };
            observe_open(telemetry, &logical_node, || active.open(member))?;
        }

        let mut prepared = Vec::with_capacity(members.len());
        for member in members.iter().copied() {
            let body = source_body_for(dag, member)?.clone();
            let input = active.take_source_input(member).map_err(capability_error)?;
            prepared.push((member, body, input));
        }

        let mut activated = ActivatedSourceGroup {
            receivers: Vec::with_capacity(prepared.len()),
            consumers: Vec::with_capacity(prepared.len()),
        };
        let mut workers = Vec::with_capacity(prepared.len());
        for (member, body, input) in prepared {
            let source_name = body.source.name.clone();
            let logical_source_name = if logical_prefix.is_empty() {
                source_name.clone()
            } else {
                format!("{logical_prefix}.{source_name}")
            };
            let handle = ConsumerHandle::new();
            // Registered before its stream exists so every record the stream
            // allocates is charged in this Source's name.
            let consumer_id = memory.register_node_consumer(
                Arc::new(SourceConsumer::new(Arc::clone(&handle))),
                Arc::clone(&handle),
                clinker_plan::runtime_error::ConsumerLabel {
                    node: source_name.clone(),
                    surface: clinker_plan::runtime_error::MemorySurface::RowsRead,
                },
            )?;
            let (stream, receiver) = SourceIngestChannel::new(
                SourceIngestChannel::DEFAULT_CAPACITY,
                Arc::clone(&handle),
                member.source_node,
                allocation.attributed_allocation(Requester::for_consumer(consumer_id)),
            );
            #[cfg(test)]
            stream.assert_allocation_domain(&allocation.shared());
            activated.receivers.push((source_name.clone(), receiver));
            activated
                .consumers
                .push((source_name.clone(), (consumer_id, handle)));
            let worker_shutdown = shutdown.clone();
            let worker_failure_stop = failure_stop.clone();
            let lifecycle_telemetry = telemetry.cloned();
            let source_runtime = self.source_runtime.clone();
            let stream_end = stream.end(&logical_source_name);
            let worker_name = logical_source_name.clone();
            let spawn = std::thread::Builder::new()
                .name(format!("clinker-body-source-{source_name}"))
                .spawn(move || {
                    let reader_name = logical_source_name.clone();
                    run_source_reader(
                        &reader_name,
                        lifecycle_telemetry.as_ref(),
                        stream_end,
                        || {
                            // A governed allocation this Source was refused
                            // ends its ingest here, on the thread that
                            // recorded the refusal's report.
                            let mut outcome =
                                crate::pipeline::memory::ledger::convert_governed_refusal(
                                    ingest_source_body(
                                        body,
                                        input,
                                        stream,
                                        worker_shutdown,
                                        worker_failure_stop,
                                        None,
                                        source_runtime,
                                    ),
                                    &logical_source_name,
                                    clinker_plan::runtime_error::MemorySurface::RowsRead,
                                )?;
                            outcome.source_name = logical_source_name;
                            Ok(outcome)
                        },
                    )
                });
            match spawn {
                Ok(worker) => workers.push(super::ingest::SourceWorker::new(&worker_name, worker)),
                Err(error) => {
                    drop(activated.receivers);
                    for (_, (id, handle)) in activated.consumers {
                        handle.resume();
                        handle.set_bytes(0);
                        memory.unregister_consumer(id);
                    }
                    super::ingest::join_source_workers_after_failure(workers);
                    return Err(PipelineError::Internal {
                        op: "body-source-spawn",
                        node: String::new(),
                        detail: format!("failed to spawn body Source worker: {error}"),
                    });
                }
            }
        }

        self.active.insert(
            group_id,
            ActiveGroupRuntime {
                scope,
                group: active,
                workers,
            },
        );
        Ok(Some(activated))
    }

    /// Join and close every active group in `scope` after its receivers drop.
    ///
    /// `walk_end` says how the body's walk ended. After it failed, its error
    /// stands as the run's; after the run's cancellation stopped it, the
    /// cancellation stands. Either way a reader failure the walk never
    /// reached is logged rather than returned. Only after a walk that ran to
    /// its end is such a failure the error returned here.
    pub(super) fn finish_scope(
        &mut self,
        scope: BodyScopeId,
        walk_end: super::ingest::WalkEnd,
    ) -> Result<Vec<IngestTaskOutcome>, PipelineError> {
        let group_ids: Vec<_> = self
            .active
            .iter()
            .filter_map(|(id, runtime)| (runtime.scope == scope).then_some(*id))
            .collect();
        let mut outcomes = Vec::new();
        let mut first_error = None;
        for id in group_ids.into_iter().rev() {
            let mut runtime = self
                .active
                .remove(&id)
                .expect("active group id was collected from the same map");
            match walk_end
                .join_source_workers(runtime.workers.drain(..).rev(), "body-source-thread")
            {
                Ok(group_outcomes) => outcomes.extend(group_outcomes),
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
            drop(runtime.group);
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(outcomes),
        }
    }
}

impl Drop for SourceActivationController {
    fn drop(&mut self) {
        while let Some((_, mut runtime)) = self.active.pop_last() {
            super::ingest::join_source_workers_after_failure(runtime.workers.drain(..).rev());
            drop(runtime.group);
        }
    }
}

fn source_name_for(
    dag: &ExecutionPlanDag,
    instance: CompiledSourceInstanceId,
) -> Result<&str, PipelineError> {
    dag.graph
        .node_weights()
        .find(|node| node.id() == instance.source_node)
        .map(PlanNode::name)
        .ok_or_else(|| PipelineError::PlanMismatch {
            op: "source-activation",
            node: String::new(),
            detail: "sealed Source identity is absent from the active body DAG".to_string(),
        })
}

fn source_body_for(
    dag: &ExecutionPlanDag,
    instance: CompiledSourceInstanceId,
) -> Result<&clinker_plan::config::pipeline_node::SourceBody, PipelineError> {
    dag.graph
        .node_weights()
        .find_map(|node| match node {
            PlanNode::Source {
                id,
                resolved: Some(payload),
                ..
            } if *id == instance.source_node => Some(&payload.body),
            _ => None,
        })
        .ok_or_else(|| PipelineError::PlanMismatch {
            op: "source-activation",
            node: String::new(),
            detail: "sealed body Source has no retained reader contract".to_string(),
        })
}

fn observe_open<T>(
    producer: Option<&TelemetryProducer>,
    logical_node: &str,
    operation: impl FnOnce() -> Result<T, RunCapabilityError>,
) -> Result<T, PipelineError> {
    let Some(producer) = producer else {
        return operation().map_err(capability_error);
    };
    let started_at_unix_nanos = unix_nanos_now();
    producer.record_metric(MetricKey::ResourceOpenStarted, 1);
    let result = operation();
    let ended_at_unix_nanos = unix_nanos_now().max(started_at_unix_nanos);
    let (metric, status) = if result.is_ok() {
        (MetricKey::ResourceOpenCompleted, SpanStatus::Ok)
    } else {
        (MetricKey::ResourceOpenFailed, SpanStatus::Error)
    };
    producer.record_metric(metric, 1);
    producer.emit_span(SpanFact {
        name: SpanName::ResourceOpen,
        status,
        logical_node,
        started_at_unix_nanos,
        ended_at_unix_nanos,
    });
    result.map_err(capability_error)
}

/// The body of a Source reader's thread, at the top level and in a
/// composition body alike.
///
/// Runs `read` under the Source's lifecycle telemetry and ends the Source's
/// stream through `end` with exactly one terminal event, after `read` has
/// returned and released everything it held. A panic inside `read` is caught
/// here, on the reader's thread, and becomes the read's failure, naming
/// `source` and carrying the panic's message: the lifecycle records a failed
/// Source and the stream ends with `Failed`, so the walk reports the panic
/// where it meets it in the Source's data. A build that aborts on panic never
/// reaches this; an unwinding one (tests, debug builds, embedders) does.
pub(super) fn run_source_reader(
    source: &str,
    telemetry: Option<&TelemetryProducer>,
    end: super::source_stream::SourceStreamEnd,
    read: impl FnOnce() -> Result<IngestTaskOutcome, PipelineError>,
) -> Result<IngestTaskOutcome, super::source_stream::SourceReadFailure> {
    end.finish(observe_source(telemetry, || {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)).unwrap_or_else(|payload| {
            Err(PipelineError::Internal {
                op: "source-read",
                node: source.to_string(),
                detail: format!(
                    "the Source's reader panicked: {}",
                    super::ingest::panic_message(payload.as_ref())
                ),
            })
        })
    }))
}

/// Run `operation`, a Source's read, recording its lifecycle: started, then
/// failed (an error), interrupted (a read that stopped short, on the run's
/// cancellation or because the walk stopped listening) or completed (a read
/// that reached the end of its input).
pub(super) fn observe_source(
    producer: Option<&TelemetryProducer>,
    operation: impl FnOnce() -> Result<IngestTaskOutcome, PipelineError>,
) -> Result<IngestTaskOutcome, PipelineError> {
    let Some(producer) = producer else {
        return operation();
    };
    let started_at_unix_nanos = unix_nanos_now();
    producer.record_metric(MetricKey::SourceStarted, 1);
    let result = operation();
    let (metric, status) = match &result {
        Err(_) => (MetricKey::SourceFailed, SpanStatus::Error),
        Ok(outcome) if outcome.stopped_short() => (MetricKey::SourceInterrupted, SpanStatus::Unset),
        Ok(_) => (MetricKey::SourceCompleted, SpanStatus::Ok),
    };
    producer.record_metric(metric, 1);
    let ended_at_unix_nanos = unix_nanos_now().max(started_at_unix_nanos);
    let _ = producer.emit_span(SpanFact {
        name: SpanName::Source,
        status,
        logical_node: SOURCE_LIFECYCLE_SCOPE,
        started_at_unix_nanos,
        ended_at_unix_nanos,
    });
    result
}

fn capability_error(error: RunCapabilityError) -> PipelineError {
    PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
        "body Source activation failed: {error}"
    )))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::path::PathBuf;
    use std::sync::Arc;

    use clinker_bench_support::io::SharedBuffer;
    use clinker_plan::config::{CompileContext, parse_config};
    use clinker_plan::error::PipelineError;

    use super::super::capabilities::{
        AdmittedActivationGroup, AdmittedRunCapabilities, AdmittedSourceOpener,
        CapabilityOpenError, CapabilityOpener, CapabilitySession,
    };
    use super::super::{PipelineExecutor, PipelineRunParams, SourceInput};
    use crate::pipeline::memory::MemoryArbitrator;
    use crate::pipeline::shutdown::ShutdownToken;
    use crate::source::multi_file::FileSlot;

    const BODY: &str = r#"_compose:
  name: memory_reader
  inputs: {}
  outputs: { out: read }
  config_schema: {}
  resources_schema:
    input: { kind: file, required: true }
nodes:
  - type: source
    name: read
    config:
      name: read
      type: csv
      resource: input
      on_unmapped: { mode: drop }
      schema: [{ name: id, type: int }]
"#;

    const PIPELINE: &str = r#"pipeline: { name: body_source_memory }
nodes:
  - type: source
    name: driver
    config:
      name: driver
      type: csv
      path: driver.csv
      schema: [{ name: seed, type: string }]
  - type: composition
    name: call
    use: ../compositions/memory_reader.comp.yaml
    inputs: {}
    resources: { input: shared_input }
  - type: sink
    name: out
    input: call
    config: { name: out, type: csv, path: out.csv }
"#;

    struct InputOpener {
        body: Vec<u8>,
        shutdown: Option<ShutdownToken>,
    }

    impl CapabilityOpener for InputOpener {
        fn open(self: Box<Self>) -> Result<Box<dyn CapabilitySession>, CapabilityOpenError> {
            if let Some(token) = &self.shutdown {
                token.request();
            }
            Ok(Box::new(InputSession {
                input: Some(SourceInput::Files(vec![FileSlot::new(
                    "logical.csv",
                    Box::new(Cursor::new(self.body)),
                )])),
            }))
        }
    }

    struct InputSession {
        input: Option<SourceInput>,
    }

    impl CapabilitySession for InputSession {
        fn take_source_input(&mut self) -> Result<SourceInput, CapabilityOpenError> {
            self.input.take().ok_or(CapabilityOpenError::Unavailable)
        }
    }

    fn fixture() -> (tempfile::TempDir, clinker_plan::plan::CompiledPlan) {
        fixture_with(BODY, PIPELINE)
    }

    fn fixture_with(
        body: &str,
        pipeline: &str,
    ) -> (tempfile::TempDir, clinker_plan::plan::CompiledPlan) {
        let workspace = tempfile::tempdir().expect("workspace");
        std::fs::create_dir_all(workspace.path().join("compositions"))
            .expect("composition directory");
        std::fs::create_dir_all(workspace.path().join("pipelines")).expect("pipeline directory");
        std::fs::create_dir_all(workspace.path().join("data")).expect("data directory");
        std::fs::write(workspace.path().join("data/input.csv"), "id\n1\n")
            .expect("catalog resource");
        std::fs::write(
            workspace
                .path()
                .join("compositions/memory_reader.comp.yaml"),
            body,
        )
        .expect("composition body");
        std::fs::write(
            workspace.path().join("clinker.toml"),
            r#"[catalog.resources.shared_input]
kind = "file"
path = "data/input.csv"
access = "read"
"#,
        )
        .expect("catalog");
        let config = parse_config(pipeline).expect("pipeline parses");
        let plan = config
            .compile(&CompileContext::with_pipeline_dir(
                workspace.path(),
                PathBuf::from("pipelines"),
            ))
            .unwrap_or_else(|diagnostics| panic!("pipeline compiles: {diagnostics:?}"));
        (workspace, plan)
    }

    fn capabilities(
        plan: &clinker_plan::plan::CompiledPlan,
        body: &[u8],
        shutdown: Option<ShutdownToken>,
    ) -> AdmittedRunCapabilities {
        let activation = plan.dag().source_activation();
        let groups = activation
            .groups()
            .iter()
            .map(|group| {
                let sources = group
                    .members()
                    .iter()
                    .copied()
                    .map(|member| {
                        let opener: Box<dyn CapabilityOpener> = match member.scope {
                            clinker_plan::plan::execution::CompiledSourceScope::TopLevel => {
                                return AdmittedSourceOpener::caller_supplied(member);
                            }
                            clinker_plan::plan::execution::CompiledSourceScope::CompositionBody(
                                _,
                            ) => Box::new(InputOpener {
                                body: body.to_vec(),
                                shutdown: shutdown.clone(),
                            }),
                        };
                        AdmittedSourceOpener::new(member, opener)
                    })
                    .collect();
                AdmittedActivationGroup::uncredentialed(group.id(), group.capacity(), sources)
            })
            .collect();
        AdmittedRunCapabilities::admit(activation, groups).expect("capabilities admit")
    }

    fn run(
        workspace: &std::path::Path,
        plan: &clinker_plan::plan::CompiledPlan,
        capabilities: AdmittedRunCapabilities,
        params: &PipelineRunParams,
        memory: Arc<MemoryArbitrator>,
    ) -> Result<super::super::ExecutionReport, PipelineError> {
        let readers = HashMap::from([(
            "driver".to_string(),
            SourceInput::Files(vec![FileSlot::new(
                "driver.csv",
                Box::new(Cursor::new(b"seed\ngo\n".to_vec())),
            )]),
        )]);
        let writers: HashMap<String, Box<dyn std::io::Write + Send>> =
            HashMap::from([("out".to_string(), Box::new(SharedBuffer::new()) as _)]);
        PipelineExecutor::run_admitted_plan_with_readers_writers_and_arbitrator(
            plan,
            capabilities,
            readers,
            writers.into(),
            params,
            CompileContext::with_pipeline_dir(workspace, PathBuf::from("pipelines")),
            memory,
        )
    }

    fn memory() -> Arc<MemoryArbitrator> {
        Arc::new(MemoryArbitrator::with_policy(
            100 * 1024 * 1024 * 1024,
            0.80,
            0.70,
            MemoryArbitrator::default_policy(),
        ))
    }

    #[test]
    fn body_reader_cancellation_unwinds_and_real_failure_wins_over_shutdown() {
        struct Reader {
            schema: clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
            row: bool,
            failure: bool,
            shutdown: ShutdownToken,
            dropped: Arc<std::sync::atomic::AtomicBool>,
        }
        impl crate::source::RecordSource for Reader {
            fn schema(
                &mut self,
            ) -> Result<
                clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
                clinker_format::FormatError,
            > {
                Ok(self.schema.clone())
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                if !std::mem::replace(&mut self.row, true) {
                    return Ok(Some(clinker_record::Record::new(
                        self.schema.clone(),
                        vec![clinker_record::Value::Integer(1)],
                    )));
                }
                if self.failure {
                    self.shutdown.request();
                }
                Err(clinker_format::FormatError::Resource(
                    clinker_record::owned_storage::ResourceError::new(
                        if self.failure {
                            clinker_record::owned_storage::ResourceErrorKind::Budget
                        } else {
                            clinker_record::owned_storage::ResourceErrorKind::Cancelled
                        },
                        42,
                        7,
                    ),
                ))
            }
        }
        impl Drop for Reader {
            fn drop(&mut self) {
                self.dropped
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        struct Opener(Option<SourceInput>);
        impl CapabilityOpener for Opener {
            fn open(
                mut self: Box<Self>,
            ) -> Result<Box<dyn CapabilitySession>, CapabilityOpenError> {
                Ok(Box::new(InputSession {
                    input: self.0.take(),
                }))
            }
        }
        let (workspace, plan) = fixture();
        for failure in [false, true] {
            let shutdown = ShutdownToken::detached();
            let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut input = Some(SourceInput::Records(Box::new(Reader {
                schema: clinker_record::SchemaBuilder::new()
                    .with_field("id")
                    .build(),
                row: false,
                failure,
                shutdown: shutdown.clone(),
                dropped: dropped.clone(),
            })));
            let activation = plan.dag().source_activation();
            let groups = activation
                .groups()
                .iter()
                .map(|group| {
                    let members = group
                        .members()
                        .iter()
                        .copied()
                        .map(|member| {
                            if matches!(
                                member.scope,
                                clinker_plan::plan::execution::CompiledSourceScope::TopLevel
                            ) {
                                AdmittedSourceOpener::caller_supplied(member)
                            } else {
                                AdmittedSourceOpener::new(member, Box::new(Opener(input.take())))
                            }
                        })
                        .collect();
                    AdmittedActivationGroup::uncredentialed(group.id(), group.capacity(), members)
                })
                .collect();
            let resources = AdmittedRunCapabilities::admit(activation, groups).unwrap();
            let memory = memory();
            let result = run(
                workspace.path(),
                &plan,
                resources,
                &PipelineRunParams {
                    shutdown_token: Some(shutdown.clone()),
                    ..Default::default()
                },
                memory.clone(),
            );
            if failure {
                assert!(shutdown.is_requested());
                // The body walk reaches the reader's failure, so the error is
                // wrapped like any other failure inside the body.
                assert!(
                    matches!(
                        &result,
                        Err(PipelineError::CompositionBodyError { composition_name, inner })
                            if composition_name == "call"
                                && matches!(
                                    inner.as_ref(),
                                    PipelineError::Format(clinker_format::FormatError::Resource(error))
                                        if error.kind == clinker_record::owned_storage::ResourceErrorKind::Budget
                                            && error.requested == 42
                                            && error.available == 7
                                )
                    ),
                    "{result:?}"
                );
            } else {
                assert!(
                    !shutdown.is_requested(),
                    "reader cancellation is independent of the token"
                );
                let report = result.expect("body interruption remains graceful");
                assert!(report.interrupted);
                assert_eq!(
                    report.counters.total_count, 2,
                    "driver plus the one actually read body row"
                );
                assert_eq!(
                    report.counters.ok_count, 0,
                    "interrupted body cannot reach the parent sink"
                );
            }
            assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(memory.consumer_count(), 0);
            assert_eq!(memory.sum_consumer_usage(), 0);
        }
    }

    /// A body Source whose reader is cancelled after one row feeds a body
    /// Aggregate. The body walk stops at the Source: its count is never
    /// finalized and the Aggregate never finishes on the cut-off row.
    #[test]
    fn an_interrupted_body_read_stops_the_body_walk_before_a_step_finishes() {
        const AGGREGATE_BODY: &str = r#"_compose:
  name: memory_reader
  inputs: {}
  outputs: { out: totals }
  config_schema: {}
  resources_schema:
    input: { kind: file, required: true }
nodes:
  - type: source
    name: read
    config:
      name: read
      type: csv
      resource: input
      on_unmapped: { mode: drop }
      schema: [{ name: id, type: int }]
  - type: aggregate
    name: totals
    input: read
    config:
      group_by: []
      cxl: |
        emit n = count(*)
"#;
        const AGGREGATE_PIPELINE: &str = r#"pipeline: { name: body_source_interrupted }
nodes:
  - type: source
    name: driver
    config:
      name: driver
      type: csv
      path: driver.csv
      schema: [{ name: seed, type: string }]
  - type: composition
    name: call
    use: ../compositions/memory_reader.comp.yaml
    inputs: {}
    resources: { input: shared_input }
  - type: sink
    name: out
    input: call
    config: { name: out, type: csv, path: out.csv }
"#;
        struct Reader {
            schema: clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
            row: bool,
        }
        impl crate::source::RecordSource for Reader {
            fn schema(
                &mut self,
            ) -> Result<
                clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
                clinker_format::FormatError,
            > {
                Ok(self.schema.clone())
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                if !std::mem::replace(&mut self.row, true) {
                    return Ok(Some(clinker_record::Record::new(
                        self.schema.clone(),
                        vec![clinker_record::Value::Integer(1)],
                    )));
                }
                Err(clinker_format::FormatError::Resource(
                    clinker_record::owned_storage::ResourceError::new(
                        clinker_record::owned_storage::ResourceErrorKind::Cancelled,
                        0,
                        0,
                    ),
                ))
            }
        }
        struct Opener(Option<SourceInput>);
        impl CapabilityOpener for Opener {
            fn open(
                mut self: Box<Self>,
            ) -> Result<Box<dyn CapabilitySession>, CapabilityOpenError> {
                Ok(Box::new(InputSession {
                    input: self.0.take(),
                }))
            }
        }
        let (workspace, plan) = fixture_with(AGGREGATE_BODY, AGGREGATE_PIPELINE);
        let mut input = Some(SourceInput::Records(Box::new(Reader {
            schema: clinker_record::SchemaBuilder::new()
                .with_field("id")
                .build(),
            row: false,
        })));
        let activation = plan.dag().source_activation();
        let groups = activation
            .groups()
            .iter()
            .map(|group| {
                let members = group
                    .members()
                    .iter()
                    .copied()
                    .map(|member| {
                        if matches!(
                            member.scope,
                            clinker_plan::plan::execution::CompiledSourceScope::TopLevel
                        ) {
                            AdmittedSourceOpener::caller_supplied(member)
                        } else {
                            AdmittedSourceOpener::new(member, Box::new(Opener(input.take())))
                        }
                    })
                    .collect();
                AdmittedActivationGroup::uncredentialed(group.id(), group.capacity(), members)
            })
            .collect();
        let resources = AdmittedRunCapabilities::admit(activation, groups).unwrap();
        let memory = memory();
        let result = run(
            workspace.path(),
            &plan,
            resources,
            &PipelineRunParams {
                shutdown_token: Some(ShutdownToken::detached()),
                ..Default::default()
            },
            memory.clone(),
        );
        let report = result.expect("an interrupted body read ends the run as an interruption");
        assert!(report.interrupted);
        assert_eq!(
            report.per_source_record_counts.get("call.read"),
            None,
            "an interrupted read never finalizes the body Source's count"
        );
        assert!(
            report
                .stages
                .iter()
                .all(|stage| stage.name != crate::executor::stage_metrics::StageName::Sort),
            "the body Aggregate never finishes on the cut-off row: {:?}",
            report.stages
        );
        assert_eq!(
            report.counters.ok_count, 0,
            "nothing read before the interruption reaches the parent Sink"
        );
        assert_eq!(memory.consumer_count(), 0);
        assert_eq!(memory.sum_consumer_usage(), 0);
    }

    /// Two body Sources feed an interleave, so they start together. The run
    /// is cancelled as they open, and the body walk stops before it reads
    /// either; `read`'s reader then fails. The run is cancelled, as the
    /// operator asked; the failure is logged once, naming `read` as the run
    /// knows it (inside `call`), not reported in place of the cancellation.
    #[test]
    fn a_cancelled_body_stays_cancelled_when_a_body_source_it_never_read_fails() {
        const UNREACHED_FAILURE: &str = "bad byte in a body file the run never reached";
        const TWO_SOURCE_BODY: &str = r#"_compose:
  name: memory_reader
  inputs: {}
  outputs: { out: both }
  config_schema: {}
  resources_schema:
    input: { kind: file, required: true }
    other_input: { kind: file, required: true }
nodes:
  - type: source
    name: read
    config:
      name: read
      type: csv
      resource: input
      on_unmapped: { mode: drop }
      schema: [{ name: id, type: int }]
  - type: source
    name: other
    config:
      name: other
      type: csv
      resource: other_input
      on_unmapped: { mode: drop }
      schema: [{ name: id, type: int }]
  - type: merge
    name: both
    inputs: [read, other]
    config: { mode: interleave }
"#;
        const TWO_SOURCE_PIPELINE: &str = r#"pipeline: { name: body_sources_cancelled }
nodes:
  - type: source
    name: driver
    config:
      name: driver
      type: csv
      path: driver.csv
      schema: [{ name: seed, type: string }]
  - type: composition
    name: call
    use: ../compositions/memory_reader.comp.yaml
    inputs: {}
    resources: { input: shared_input, other_input: shared_input }
  - type: sink
    name: out
    input: call
    config: { name: out, type: csv, path: out.csv }
"#;
        fn schema() -> clinker_record::owned_storage::SharedStorage<clinker_record::Schema> {
            clinker_record::SchemaBuilder::new()
                .with_field("id")
                .build()
        }
        /// Fails with a genuine read error before its first row, whether
        /// or not the run is cancelled, and records that it did.
        struct Fails(Arc<std::sync::atomic::AtomicBool>);
        impl crate::source::RecordSource for Fails {
            fn schema(
                &mut self,
            ) -> Result<
                clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
                clinker_format::FormatError,
            > {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
                Err(clinker_format::FormatError::Io(std::io::Error::other(
                    UNREACHED_FAILURE,
                )))
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                panic!("a failed schema cannot produce rows");
            }
        }
        /// An input with no rows.
        struct Empty;
        impl crate::source::RecordSource for Empty {
            fn schema(
                &mut self,
            ) -> Result<
                clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
                clinker_format::FormatError,
            > {
                Ok(schema())
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                Ok(None)
            }
        }
        /// Cancels the run as it opens its Source.
        struct CancellingOpener {
            input: Option<SourceInput>,
            shutdown: ShutdownToken,
        }
        impl CapabilityOpener for CancellingOpener {
            fn open(
                mut self: Box<Self>,
            ) -> Result<Box<dyn CapabilitySession>, CapabilityOpenError> {
                self.shutdown.request();
                Ok(Box::new(InputSession {
                    input: self.input.take(),
                }))
            }
        }
        let (workspace, plan) = fixture_with(TWO_SOURCE_BODY, TWO_SOURCE_PIPELINE);
        let shutdown = ShutdownToken::detached();
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut inputs = vec![
            SourceInput::Records(Box::new(Fails(failed.clone()))),
            SourceInput::Records(Box::new(Empty)),
        ]
        .into_iter();
        let activation = plan.dag().source_activation();
        let groups = activation
            .groups()
            .iter()
            .map(|group| {
                let members = group
                    .members()
                    .iter()
                    .copied()
                    .map(|member| {
                        if matches!(
                            member.scope,
                            clinker_plan::plan::execution::CompiledSourceScope::TopLevel
                        ) {
                            AdmittedSourceOpener::caller_supplied(member)
                        } else {
                            AdmittedSourceOpener::new(
                                member,
                                Box::new(CancellingOpener {
                                    input: inputs.next(),
                                    shutdown: shutdown.clone(),
                                }),
                            )
                        }
                    })
                    .collect();
                AdmittedActivationGroup::uncredentialed(group.id(), group.capacity(), members)
            })
            .collect();
        let resources = AdmittedRunCapabilities::admit(activation, groups).unwrap();
        let memory = memory();
        let (result, warnings) = crate::executor::tests::capture_warnings(|| {
            run(
                workspace.path(),
                &plan,
                resources,
                &PipelineRunParams {
                    shutdown_token: Some(shutdown.clone()),
                    ..Default::default()
                },
                memory.clone(),
            )
        });
        let report = result.expect("a cancelled run stays cancelled");
        assert!(report.interrupted, "the run reports the cancellation");
        assert!(
            failed.load(std::sync::atomic::Ordering::SeqCst),
            "the unread body Source's reader failed"
        );
        let lines: Vec<&String> = warnings
            .iter()
            .filter(|line| line.contains(UNREACHED_FAILURE))
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "the failure the run never reached is logged once: {warnings:?}"
        );
        assert!(
            lines[0].contains(r#"source="call.read""#),
            "the log line names the failed body Source by its name in the run: {warnings:?}"
        );
        assert_eq!(memory.consumer_count(), 0);
        assert_eq!(memory.sum_consumer_usage(), 0);
    }

    #[test]
    fn source_lifecycle_uses_its_outcome_not_a_late_shutdown_request() {
        use crate::telemetry::{MetricKey, TelemetryArena};
        let config = clinker_plan::config::ClinkerToml::parse(
            r#"
[observability]
arena_bytes = "768KB"
ordinary_lane_bytes = "512KB"
high_severity_lane_bytes = "256KB"
max_batch_bytes = "8KB"
[observability.otlp]
endpoint = "https://collector.invalid"
[observability.otlp.auth]
mode = "none"
"#,
        )
        .unwrap();
        let (producer, receiver) =
            TelemetryArena::reserve(&config.resolve_observability(None).unwrap()).unwrap();
        let shutdown = ShutdownToken::detached();
        let outcome = super::observe_source(Some(&producer), || {
            shutdown.request();
            Ok(super::IngestTaskOutcome {
                source_name: "finished".into(),
                total_count: 1,
                watermark_observations: Vec::new(),
                interrupted: false,
                abandoned: false,
            })
        })
        .unwrap();
        assert!(!outcome.interrupted);
        let batch = receiver.try_recv_batch().unwrap();
        assert_eq!(batch.metric(MetricKey::SourceCompleted), 1);
        assert_eq!(batch.metric(MetricKey::SourceInterrupted), 0);
    }

    #[test]
    fn body_source_consumers_leave_the_memory_registry_on_every_exit() {
        let (workspace, plan) = fixture();

        let success_memory = memory();
        let success = run(
            workspace.path(),
            &plan,
            capabilities(&plan, b"id\n1\n2\n", None),
            &PipelineRunParams::default(),
            Arc::clone(&success_memory),
        )
        .expect("successful body Source run");
        assert_eq!(success.counters.ok_count, 2);
        assert_eq!(success_memory.consumer_count(), 0);
        assert_eq!(success_memory.sum_consumer_usage(), 0);

        let error_memory = memory();
        run(
            workspace.path(),
            &plan,
            capabilities(&plan, b"id\nnot-an-int\n", None),
            &PipelineRunParams::default(),
            Arc::clone(&error_memory),
        )
        .expect_err("reader failure propagates");
        assert_eq!(error_memory.consumer_count(), 0);
        assert_eq!(error_memory.sum_consumer_usage(), 0);

        let shutdown = ShutdownToken::detached();
        let cancel_memory = memory();
        let cancelled = run(
            workspace.path(),
            &plan,
            capabilities(&plan, b"id\n1\n2\n", Some(shutdown.clone())),
            &PipelineRunParams {
                shutdown_token: Some(shutdown),
                ..Default::default()
            },
            Arc::clone(&cancel_memory),
        )
        .expect("cancellation unwinds cleanly");
        assert!(cancelled.interrupted);
        assert_eq!(cancel_memory.consumer_count(), 0);
        assert_eq!(cancel_memory.sum_consumer_usage(), 0);
    }
}
