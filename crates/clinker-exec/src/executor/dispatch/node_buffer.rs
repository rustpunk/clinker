//! Node-buffer admission, reader accounting, and spill servicing.

use super::context::ExecutorContext;
use super::context::NodeBufferKey;
use crate::executor::node_buffer::NodeBuffer;
use crate::executor::node_buffer::TransientNodeBufferReservation;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::ExecutionPlanDag;
use clinker_plan::plan::execution::PlanNode;
use clinker_record::Record;
use clinker_record::SchemaBuilder;
use clinker_record::Value;
use clinker_record::owned_storage::SharedStorage;
use petgraph::Direction;
use petgraph::graph::NodeIndex;
use std::collections::HashMap;
use std::sync::Arc;

/// project the post-retract finalize output onto the same buffer
/// schema before re-seeding the producer's `node_buffers` slot for
/// the deferred dispatcher to consume.
pub(crate) fn project_rows_to_buffer_schema(
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    buffer_schema: &[String],
) -> Vec<(Record, crate::executor::stream_event::SourceRowId)> {
    // Reuse the wide schema's field metadata for every narrow column;
    // dropping it would silently strip `FieldMetadata::SourceCorrelation`
    // / `AggregateGroupIndex` markers the downstream Output's
    // `buffer_key_for_record` keys on, collapsing every narrow record
    // into a per-row `null` group.
    let narrow_schema: SharedStorage<clinker_record::Schema> = match rows.first() {
        Some((rec, _)) => {
            let wide_schema = rec.schema();
            let mut builder = SchemaBuilder::with_capacity(buffer_schema.len());
            for col in buffer_schema {
                let metadata = wide_schema
                    .index(col)
                    .and_then(|i| wide_schema.field_metadata(i).cloned());
                builder = match metadata {
                    Some(meta) => builder.with_field_meta(col.as_str(), meta),
                    None => builder.with_field(col.as_str()),
                };
            }
            builder.build()
        }
        None => buffer_schema
            .iter()
            .map(|s| Box::<str>::from(s.as_str()))
            .collect::<SchemaBuilder>()
            .build(),
    };
    rows.into_iter()
        .map(|(record, rn)| {
            let wide_schema = record.schema();
            let mut values = Vec::with_capacity(buffer_schema.len());
            for col in buffer_schema {
                let v = wide_schema
                    .index(col)
                    .and_then(|i| record.values().get(i).cloned())
                    .unwrap_or(Value::Null);
                values.push(v);
            }
            let narrow = Record::new(narrow_schema.clone(), values);
            (narrow, rn)
        })
        .collect()
}

/// Park `emit_rows` for every outgoing edge from `producer_idx` whose target
/// is a deferred-region member or output AND whose source (`producer_idx`)
/// is NOT in the same region ([`park_cross_region`]). Internal-region edges
/// are skipped — they live in node-buffer slots already. Edges leaving the
/// region's producer toward a member are also skipped because the
/// producer's own slot (in the walk reclaim set's slots for the running
/// scope) is the canonical entry point the commit-time deferred dispatcher
/// reads from.
pub(crate) fn tee_emit_to_region_input_buffers(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    producer_idx: NodeIndex,
    emit_rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    use petgraph::visit::EdgeRef;
    crate::executor::step_observer::report(ctx, &current_dag.graph[producer_idx], None, emit_rows);
    let mut crossing_edges: Vec<petgraph::graph::EdgeIndex> = Vec::new();
    for edge_ref in current_dag
        .graph
        .edges_directed(producer_idx, petgraph::Direction::Outgoing)
    {
        let target = edge_ref.target();
        if crosses_into_deferred_consumer(current_dag, producer_idx, target) {
            crossing_edges.push(edge_ref.id());
        }
    }
    for edge_id in crossing_edges {
        park_cross_region(ctx, current_dag, producer_idx, edge_id, emit_rows)?;
    }
    Ok(())
}

/// Park a copy of `rows` on the crossing edge `edge_id` out of
/// `producer_idx`, in the active composition body's edge namespace, until
/// the commit reads them ([`ParkedGenerations::park`]).
///
/// The rows' resident size is charged before they are kept: on the walk
/// that growth reclaims other state first, and rows that still do not fit
/// spill. Never refused for memory; past the spill cap it fails with E320.
///
/// [`ParkedGenerations::park`]: crate::executor::parked_generations::ParkedGenerations::park
pub(crate) fn park_cross_region(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    producer_idx: NodeIndex,
    edge_id: petgraph::graph::EdgeIndex,
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    let active_body = ctx.window_runtime.active_stack.last().copied();
    let Some((_, target)) = current_dag.graph.edge_endpoints(edge_id) else {
        return Err(PipelineError::PlanMismatch {
            op: "executor",
            node: current_dag.graph[producer_idx].name().to_string(),
            detail: format!(
                "crossing edge {} is not in the current DAG",
                edge_id.index()
            ),
        });
    };
    // Rows a region member parks during the commit pass belong to that
    // iteration; the forward pass's are read by every iteration.
    let generation = if ctx.in_deferred_dispatch {
        crate::executor::parked_generations::Generation::CommitPass
    } else {
        crate::executor::parked_generations::Generation::Forward
    };
    crate::executor::parked_generations::ParkedGenerations::park(
        &ctx.parked_generations,
        generation,
        (active_body, edge_id),
        rows,
        current_dag.graph[producer_idx].name(),
        current_dag.graph[target].name(),
    )
}

/// Publish `view`, a cursor over rows another owner holds and charges, as
/// the slot at `key` for `readers` readers.
///
/// The slot is registered like any other, under `reader`, with nothing
/// charged: a materializing reader charges its own copy to it, as it would
/// to a slot it took over. A spill of the slot frees nothing while the view
/// shares its owner's backing, so it ranks with no reclaimable bytes.
pub(crate) fn publish_node_buffer_view(
    ctx: &mut ExecutorContext<'_>,
    producer: &str,
    reader: &str,
    key: NodeBufferKey,
    view: NodeBuffer,
    readers: usize,
) -> Result<(), PipelineError> {
    let occupied = {
        let set = ctx.walk_reclaim.borrow();
        set.slots().contains_buffer(&key) || set.slots().is_registered(&key)
    };
    if occupied {
        return Err(PipelineError::Internal {
            op: "executor",
            node: producer.to_string(),
            detail: format!(
                "node-buffer slot {key:?} was republished without first discarding the previous slot"
            ),
        });
    }
    let slot_spill = ctx
        .planned_node_buffer_readers
        .slot_spill(&key, true, producer)?;
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(key.clone(), readers, producer)?;
    let handle = crate::pipeline::memory::ConsumerHandle::new();
    let consumer = ctx.memory_budget.register_node_consumer(
        Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
            Arc::clone(&handle),
        )),
        Arc::clone(&handle),
        clinker_plan::runtime_error::ConsumerLabel {
            node: reader.to_string(),
            surface: clinker_plan::runtime_error::MemorySurface::ScanMaterialization,
        },
    )?;
    let mut set = ctx.walk_reclaim.borrow_mut();
    let slots = set.slots_mut();
    slots.register(key.clone(), (consumer, Arc::clone(&handle)), slot_spill);
    slots.insert_buffer(key, view);
    handle.set_reclaimable(0);
    Ok(())
}

/// Whether an edge must be parked for commit-time deferred dispatch.
///
/// Region producers still execute on the forward pass, even though
/// [`ExecutionPlanDag::deferred_region_at`] reports that they participate in a
/// region. Only members and outputs skipped by the forward dispatcher consume
/// a parked generation.
pub(crate) fn crosses_into_deferred_consumer(
    current_dag: &ExecutionPlanDag,
    producer: NodeIndex,
    target: NodeIndex,
) -> bool {
    if !current_dag.is_deferred_consumer(target) {
        return false;
    }
    let producer_region = current_dag
        .deferred_region_at(producer)
        .map(|region| region.producer);
    let target_region = current_dag
        .deferred_region_at(target)
        .map(|region| region.producer);
    matches!((producer_region, target_region), (None, Some(_)))
        || matches!((producer_region, target_region), (Some(source), Some(target)) if source != target)
}

/// Per-row heuristic byte cost. Returns `0` for an empty slice. The
/// formula matches `NodeBuffer::estimated_memory_bytes` so the
/// admission surfaces agree on the same per-row size.
#[cfg(test)]
pub(crate) fn estimate_node_buffer_bytes(
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> u64 {
    rows.iter().fold(0u64, |bytes, (record, _)| {
        bytes.saturating_add(crate::executor::node_buffer::record_byte_cost(
            record.schema().column_count(),
        ))
    })
}

/// Resident fixed-row attribution excluding slots already charged by this authority.
pub(crate) fn estimate_node_buffer_unaccounted_bytes(
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
    resources: &clinker_record::owned_storage::AllocationResources,
) -> u64 {
    rows.iter().fold(0u64, |bytes, (record, _)| {
        bytes.saturating_add(crate::executor::node_buffer::unaccounted_record_byte_cost(
            record, resources,
        ))
    })
}

/// Predicate: may this materialized slot spill, at its admission or when a
/// reclaim pass elects it?
///
/// Every materialized slot is eligible. Fan-out readers use sequential
/// re-readable cursors over immutable memory/spill backing, and producer-port
/// identity remains part of [`NodeBufferKey`], so neither multiple outgoing
/// edges nor port-scoped edges require a memory-only clone.
/// Pair a producer's streaming sender with its slot's charge handle. No
/// sender is no hop; a sender without a charge is an invariant violation
/// naming `node_name`, reported rather than unwrapped.
pub(crate) fn pair_streaming_hop<C>(
    sender: Option<crate::executor::stream_hop::HopSender>,
    charge: Option<C>,
    node_name: &str,
) -> Result<Option<(crate::executor::stream_hop::HopSender, C)>, PipelineError> {
    match (sender, charge) {
        (None, _) => Ok(None),
        (Some(sender), Some(charge)) => Ok(Some((sender, charge))),
        (Some(_), None) => Err(PipelineError::Internal {
            op: "executor",
            node: node_name.to_string(),
            detail: "the step holds its streaming hop's sender but no streaming charge \
                     consumer is registered for it"
                .to_string(),
        }),
    }
}

pub(crate) fn node_buffer_spill_allowed(
    _current_dag: &ExecutionPlanDag,
    _slot_key: NodeIndex,
) -> bool {
    true
}

/// Discard a `node_buffers` slot and all paired accounting state.
///
/// This is a cleanup/replacement primitive, not a logical read: semantic
/// consumers must use [`require_node_buffer_input`] so shared slots scan or
/// transfer according to their producer-declared reader count. Replacement
/// callers recover the ordinary owned representation when every synchronous
/// shared scan has completed, avoiding a clone from otherwise-stale backing.
pub(crate) fn drain_node_buffer_slot(
    ctx: &mut ExecutorContext<'_>,
    key: impl Into<NodeBufferKey>,
) -> Option<NodeBuffer> {
    let key = key.into();
    let (registration, buffer) = {
        let mut set = ctx.walk_reclaim.borrow_mut();
        let slots = set.slots_mut();
        slots.readers_mut().discard(&key);
        (slots.remove_registration(&key), slots.remove_buffer(&key))
    };
    if let Some((id, _)) = registration {
        ctx.memory_budget.unregister_consumer(id);
    }
    buffer.map(NodeBuffer::into_authoritative)
}

/// Build the cold-path invariant error for a required materialized input that
/// was not present after every intentional input alternative was exhausted.
#[cold]
pub(crate) fn missing_node_buffer_input_error(
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> PipelineError {
    let port_detail = producer_port
        .map(|port| format!(" on port '{port}'"))
        .unwrap_or_default();
    PipelineError::Internal {
        op: "executor",
        node: consumer_name.to_string(),
        detail: format!(
            "planned input from producer '{producer_name}'{port_detail} was unavailable; the run stopped instead of treating it as empty"
        ),
    }
}

/// One materialized slot read plus the optional reservation for its resident
/// scan materialization. The guard must remain live through the consumer's
/// complete synchronous operation.
///
/// A read of a slot that later readers still need is pending until the
/// consumer says how it reads: until then it has no cursor on the slot and is
/// not counted as a read.
#[must_use = "a materialized input must retain its scan reservation"]
pub(crate) struct NodeBufferInput {
    read: NodeBufferRead,
}

enum NodeBufferRead {
    /// The slot's last read: the slot itself, and its registration as a
    /// reservation when it had one.
    Last {
        allocation_resources: clinker_record::owned_storage::AllocationResources,
        buffer: NodeBuffer,
        reservation: Option<TransientNodeBufferReservation>,
    },
    /// A read of a slot later readers still need.
    Shared(PendingSharedRead),
}

impl NodeBufferInput {
    /// Split the input from its optional materialization/transfer lifetime
    /// guard, for a consumer that streams the input rather than collecting
    /// it. A read of a shared slot takes its cursor here and is counted.
    pub(crate) fn into_parts(
        self,
    ) -> Result<(NodeBuffer, Option<TransientNodeBufferReservation>), PipelineError> {
        match self.read {
            NodeBufferRead::Last {
                buffer,
                reservation,
                ..
            } => Ok((buffer, reservation)),
            NodeBufferRead::Shared(pending) => Ok((pending.take_cursor()?, None)),
        }
    }

    /// Prepare a consumer that will collect the sequential scan into a full
    /// resident vector. A standalone reservation covers the materialized
    /// footprint when ownership was not transferred; a transferred
    /// registration charges only the representation overlap.
    ///
    /// A read of a shared slot reserves its copy first, while the slot is
    /// still in the walk reclaim set with no cursor on it, so the reclaim
    /// pass that reservation may start can spill the shared slot like any
    /// other. It takes its cursor (from disk, if the slot spilled) and is
    /// counted as a read only once the reservation is granted; a refused
    /// reservation leaves the slot and its reader count as they were.
    pub(crate) fn into_materialized_parts(
        self,
        budget: &Arc<crate::pipeline::memory::MemoryArbitrator>,
        node: &str,
    ) -> Result<(NodeBuffer, Option<TransientNodeBufferReservation>), PipelineError> {
        match self.read {
            NodeBufferRead::Last {
                allocation_resources,
                buffer,
                reservation,
            } => {
                let reservation = match reservation {
                    Some(reservation) => {
                        reservation.reserve_additional(
                            buffer.transferred_materialization_overlap_bytes(),
                            node,
                            clinker_plan::runtime_error::MemorySurface::ScanMaterialization,
                        )?;
                        reservation
                    }
                    None => crate::executor::node_buffer::reserve_node_buffer_materialization(
                        buffer.materialization_bytes_without_transfer(&allocation_resources),
                        budget,
                        node,
                    )?,
                };
                Ok((buffer, Some(reservation)))
            }
            NodeBufferRead::Shared(pending) => {
                let reservation =
                    crate::executor::node_buffer::reserve_node_buffer_materialization(
                        pending.copy_bytes()?,
                        budget,
                        node,
                    )?;
                Ok((pending.take_cursor()?, Some(reservation)))
            }
        }
    }
}

/// A read of a slot that later readers still need, not yet taken: the slot
/// stays in the walk reclaim set, uncounted and with no cursor on it, so a
/// reclaim pass may still spill it.
///
/// Holds the walk's reclaim set handle, so it is walk-only (`!Send`), like
/// the set. It borrows the set only briefly and never across a reservation.
struct PendingSharedRead {
    reclaim: std::rc::Rc<std::cell::RefCell<crate::pipeline::memory::walk::WalkReclaimSet>>,
    key: NodeBufferKey,
    reader: Box<str>,
}

impl PendingSharedRead {
    /// The bytes this reader's collected copy of the slot will hold. The
    /// estimate counts every row at its decoded size, so it is the same
    /// whether the slot is resident or on disk, and so whether or not a pass
    /// spills the slot before the copy is made.
    fn copy_bytes(&self) -> Result<u64, PipelineError> {
        let set = self.reclaim.borrow();
        let buffer = set
            .slots()
            .buffer(&self.key)
            .ok_or_else(|| self.slot_missing())?;
        Ok(buffer.estimated_materialized_bytes())
    }

    /// Take this reader's cursor on the slot, which stays published for the
    /// readers after it, and count the read.
    fn take_cursor(self) -> Result<NodeBuffer, PipelineError> {
        // Making a slot re-readable can fold spilled runs, which allocates
        // under the run's budget, so the slot leaves the walk reclaim set for
        // the conversion and goes back whatever its outcome.
        let taken = self
            .reclaim
            .borrow_mut()
            .slots_mut()
            .remove_buffer(&self.key);
        let mut shared = taken.ok_or_else(|| self.slot_missing())?;
        let cursor = shared.reread();
        self.reclaim
            .borrow_mut()
            .slots_mut()
            .insert_buffer(self.key.clone(), shared);
        let cursor = cursor?;
        self.reclaim
            .borrow_mut()
            .slots_mut()
            .readers_mut()
            .complete_clone(&self.key, &self.reader)?;
        Ok(cursor)
    }

    #[cold]
    fn slot_missing(&self) -> PipelineError {
        node_buffer_reader_mismatch_error(
            &self.reader,
            &self.key,
            "slot disappeared after reader-ledger validation",
        )
    }
}

/// Open a read of the slot at `key` of the walk reclaim set `reclaim` for
/// `reader`, when more readers than this one still need it.
///
/// The read stays pending: the slot is neither re-read nor counted until the
/// consumer resolves the input through [`NodeBufferInput::into_parts`] or
/// [`NodeBufferInput::into_materialized_parts`]. Fails when the slot is not
/// published in `reclaim`.
pub(crate) fn shared_node_buffer_read(
    reclaim: &std::rc::Rc<std::cell::RefCell<crate::pipeline::memory::walk::WalkReclaimSet>>,
    key: NodeBufferKey,
    reader: &str,
) -> Result<NodeBufferInput, PipelineError> {
    let published = reclaim.borrow().slots().contains_buffer(&key);
    let pending = PendingSharedRead {
        reclaim: std::rc::Rc::clone(reclaim),
        key,
        reader: reader.into(),
    };
    if !published {
        return Err(pending.slot_missing());
    }
    Ok(NodeBufferInput {
        read: NodeBufferRead::Shared(pending),
    })
}

#[cold]
pub(super) fn node_buffer_reader_mismatch_error(
    consumer_name: &str,
    key: &NodeBufferKey,
    detail: &str,
) -> PipelineError {
    PipelineError::Internal {
        op: "executor",
        node: consumer_name.to_string(),
        detail: format!("node-buffer reader ledger mismatch for slot {key:?}: {detail}"),
    }
}

/// Verify that a successfully completed dispatch scope consumed every
/// published slot and released every paired registration. Error and interrupt
/// unwinds skip this check and use cleanup-only discard so the original cause
/// remains authoritative.
pub(crate) fn validate_completed_node_buffer_scope(
    ctx: &ExecutorContext<'_>,
    scope_name: &str,
) -> Result<(), PipelineError> {
    let set = ctx.walk_reclaim.borrow();
    let slots = set.slots();
    if slots.buffers().is_empty() && slots.readers().is_empty() && slots.registrations().is_empty()
    {
        return Ok(());
    }

    Err(PipelineError::Internal {
        op: "executor",
        node: scope_name.to_string(),
        detail: format!(
            "completed node-buffer scope retained {} slot(s), {} reader-count entry/entries, and {} memory registration(s)",
            slots.buffers().len(),
            slots.readers().remaining.len(),
            slots.registrations().len(),
        ),
    })
}

/// Read one published materialized slot according to its producer-declared
/// remaining-reader count.
///
/// Earlier readers receive a pending read ([`shared_node_buffer_read`]) that
/// takes its sequential scan, and decrements the count, only when the
/// consumer resolves it; a materializing consumer reserves its copy first.
/// The last reader removes the authoritative slot and
/// transfers its ordinary node-buffer registration. A present empty buffer is a
/// valid zero-row input; missing, zero, or inconsistent ledger state fails as
/// an internal executor invariant instead of becoming an empty stream.
pub(crate) fn require_node_buffer_input(
    ctx: &mut ExecutorContext<'_>,
    key: impl Into<NodeBufferKey>,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> Result<NodeBufferInput, PipelineError> {
    require_node_buffer_input_inner(
        ctx,
        key.into(),
        consumer_name,
        producer_name,
        producer_port,
        false,
    )
}

/// Composition-boundary variant of [`require_node_buffer_input`]. On the last
/// reader, ownership of the original slot's existing registration moves into
/// the returned RAII guard instead of being unregistered. This keeps the
/// allocation continuously charged while it is re-seeded into a body scope.
pub(crate) fn require_node_buffer_input_transferred(
    ctx: &mut ExecutorContext<'_>,
    key: impl Into<NodeBufferKey>,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> Result<NodeBufferInput, PipelineError> {
    require_node_buffer_input_inner(
        ctx,
        key.into(),
        consumer_name,
        producer_name,
        producer_port,
        true,
    )
}

fn require_node_buffer_input_inner(
    ctx: &mut ExecutorContext<'_>,
    key: NodeBufferKey,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
    _transfer_last_registration: bool,
) -> Result<NodeBufferInput, PipelineError> {
    let remaining = {
        let set = ctx.walk_reclaim.borrow();
        let slots = set.slots();
        slots.readers().remaining_for_slot(
            &key,
            slots.contains_buffer(&key),
            slots.is_registered(&key),
            consumer_name,
        )?
    };
    let Some(remaining) = remaining else {
        return Err(missing_node_buffer_input_error(
            consumer_name,
            producer_name,
            producer_port,
        ));
    };
    if remaining > 1 {
        return shared_node_buffer_read(&ctx.walk_reclaim, key, consumer_name);
    }

    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .complete_last(&key, consumer_name)?;
    // The authoritative last reader takes the slot's existing registration as
    // a RAII guard for the complete synchronous read. This preserves the
    // original resident charge while a consuming drain moves memory out, and
    // gives spill-backed materialization a handle to charge its overlap.
    let taken = ctx
        .walk_reclaim
        .borrow_mut()
        .slots_mut()
        .remove_buffer(&key);
    let buffer = taken.ok_or_else(|| {
        node_buffer_reader_mismatch_error(
            consumer_name,
            &key,
            "last-reader slot disappeared during synchronous transfer",
        )
    })?;
    let buffer = buffer.into_authoritative();
    let registration = ctx
        .walk_reclaim
        .borrow_mut()
        .slots_mut()
        .remove_registration(&key);
    let reservation = registration.map(|(id, handle)| {
        TransientNodeBufferReservation::from_registration(
            Arc::clone(&ctx.memory_budget),
            id,
            handle,
        )
    });
    Ok(NodeBufferInput {
        read: NodeBufferRead::Last {
            allocation_resources: ctx.allocation_resources.clone(),
            buffer,
            reservation,
        },
    })
}

/// Drain a single-input consumer's materialized input using the executor's
/// uniform slot-addressing rule.
///
/// Route and Cull publish directly into a single-input successor's own
/// `(consumer, None)` slot. Other producers publish into their own
/// `(producer, producer_port)` slot. Prefer the successor-local slot when it
/// exists, including when it is explicitly empty, then require the incoming
/// predecessor slot so absence still fails closed.
pub(crate) fn require_single_input_node_buffer_slot(
    ctx: &mut ExecutorContext<'_>,
    consumer_idx: NodeIndex,
    producer_idx: NodeIndex,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> Result<NodeBufferInput, PipelineError> {
    let key = single_input_node_buffer_key(
        ctx.walk_reclaim.borrow().slots().buffers(),
        consumer_idx,
        producer_idx,
        producer_port,
    );
    require_node_buffer_input(ctx, key, consumer_name, producer_name, producer_port)
}

/// Resolve the materialized slot key for a single-input consumer without
/// changing either slot. Kept separate from the draining helper so the
/// successor-local precedence can be tested for planner-synthesized nodes.
pub(crate) fn single_input_node_buffer_key(
    node_buffers: &HashMap<NodeBufferKey, NodeBuffer>,
    consumer_idx: NodeIndex,
    producer_idx: NodeIndex,
    producer_port: Option<&str>,
) -> NodeBufferKey {
    let own_key = NodeBufferKey::from(consumer_idx);
    if node_buffers.contains_key(&own_key) {
        own_key
    } else {
        NodeBufferKey::with_port(producer_idx, producer_port)
    }
}

#[cfg(test)]
mod required_node_buffer_tests {
    use super::super::{NodeBufferKey, NodeBufferReaderLedger, missing_node_buffer_input_error};
    use super::PlannedNodeBufferReaders;
    use clinker_plan::error::PipelineError;
    use clinker_plan::runtime_error::MemorySurface;
    use petgraph::graph::NodeIndex;

    /// A slot several nodes read is reported with every reader named on its
    /// own, once each, in the order the plan reads the slot: joined into one
    /// name, two readers would print like a single node whose name contains a
    /// comma.
    #[test]
    fn slot_label_lists_every_reader_of_a_shared_slot() {
        let split = NodeIndex::new(0);
        let key = NodeBufferKey::from(split);
        let mut planned = PlannedNodeBufferReaders::default();
        planned.node_names.insert(split, Box::from("split"));
        // One entry per reading edge: "b" reads the slot over two edges.
        planned.readers.insert(
            key.clone(),
            vec![Box::from("b"), Box::from("a"), Box::from("b")],
        );

        let label = planned.slot_label("split", &key, &[]);

        assert_eq!(label.node, "split");
        assert_eq!(
            label.surface,
            MemorySurface::BufferedRows {
                from: "split".to_string(),
                to: clinker_plan::runtime_error::NonEmptyReaders::from_vec(vec![
                    "b".to_string(),
                    "a".to_string()
                ])
                .expect("at least one reader"),
            },
            "every distinct reader, in planned order"
        );
        assert_eq!(
            label.surface.to_string(),
            "rows buffered between \"split\" and \"b\", \"a\"",
            "each reader is quoted on its own"
        );
    }

    fn internal_detail(error: PipelineError) -> String {
        let PipelineError::Internal { op, detail, .. } = error else {
            panic!("reader-ledger invariants must use the typed internal error");
        };
        assert_eq!(op, "executor");
        detail
    }

    #[test]
    fn missing_input_error_names_consumer_producer_and_port() {
        let error =
            missing_node_buffer_input_error("aggregate_orders", "route_orders", Some("matched"));

        let PipelineError::Internal { op, node, detail } = error else {
            panic!("missing node-buffer input must be an internal executor error");
        };
        assert_eq!(op, "executor");
        assert_eq!(node, "aggregate_orders");
        assert!(detail.contains("producer 'route_orders' on port 'matched'"));
        assert!(detail.contains("run stopped instead of treating it as empty"));
    }

    #[test]
    fn reader_ledger_rejects_slot_count_and_registration_mismatches() {
        let key = NodeBufferKey::from(NodeIndex::new(7));
        let mut ledger = NodeBufferReaderLedger::default();

        let detail = internal_detail(
            ledger
                .remaining_for_slot(&key, true, true, "consumer")
                .expect_err("a slot without its count must fail"),
        );
        assert!(detail.contains("without a remaining-reader count"));

        ledger
            .publish(key.clone(), 2, "producer")
            .expect("first publication is valid");
        let detail = internal_detail(
            ledger
                .remaining_for_slot(&key, false, true, "consumer")
                .expect_err("a count without its slot must fail"),
        );
        assert!(detail.contains("without its slot"));

        let detail = internal_detail(
            ledger
                .remaining_for_slot(&key, true, false, "consumer")
                .expect_err("a slot without its registration must fail"),
        );
        assert!(detail.contains("without its memory registration"));
    }

    #[test]
    fn reader_ledger_keeps_ports_and_publications_exact() {
        let main = NodeBufferKey::with_port(NodeIndex::new(4), Some("main"));
        let removed = NodeBufferKey::with_port(NodeIndex::new(4), Some("removed"));
        let mut ledger = NodeBufferReaderLedger::default();
        ledger
            .publish(main.clone(), 3, "producer")
            .expect("main port publication");
        ledger
            .publish(removed.clone(), 1, "producer")
            .expect("removed port publication");

        assert_eq!(
            ledger
                .remaining_for_slot(&main, true, true, "consumer")
                .expect("main ledger state"),
            Some(3)
        );
        assert_eq!(
            ledger
                .remaining_for_slot(&removed, true, true, "consumer")
                .expect("removed ledger state"),
            Some(1)
        );
        let detail = internal_detail(
            ledger
                .publish(main.clone(), 4, "producer")
                .expect_err("a live slot cannot be republished"),
        );
        assert!(detail.contains("earlier reader count was still live"));
        assert_eq!(
            ledger
                .remaining_for_slot(&main, true, true, "consumer")
                .expect("duplicate rejection preserves original count"),
            Some(3)
        );
    }

    #[test]
    fn reader_ledger_decrements_clones_then_removes_the_last_reader() {
        let key = NodeBufferKey::from(NodeIndex::new(9));
        let mut ledger = NodeBufferReaderLedger::default();
        ledger
            .publish(key.clone(), 3, "producer")
            .expect("three-reader publication");

        ledger
            .complete_clone(&key, "first")
            .expect("first shared scan completes");
        assert_eq!(
            ledger
                .remaining_for_slot(&key, true, true, "second")
                .expect("second reader sees the live slot"),
            Some(2)
        );
        ledger
            .complete_clone(&key, "second")
            .expect("second shared scan completes");
        assert_eq!(
            ledger
                .remaining_for_slot(&key, true, true, "last")
                .expect("last reader sees the original"),
            Some(1)
        );
        ledger
            .complete_last(&key, "last")
            .expect("last reader removes the generation");
        assert_eq!(
            ledger
                .remaining_for_slot(&key, false, false, "after")
                .expect("completed generation has no residue"),
            None
        );
    }
}

pub(crate) fn admit_node_buffer(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    spill_allowed: bool,
) -> Result<(), PipelineError> {
    let slot_key = key.into();
    let readers = published_reader_count(ctx, current_dag, &slot_key)?;
    admit_node_buffer_with_readers(
        ctx,
        node_name,
        slot_key,
        rows,
        puncts,
        spill_allowed,
        readers,
    )
}

/// Declare the structural readers for a producer slot that was materialized by
/// a specialized admission path (for example, adopted spill runs).
pub(crate) fn declare_node_buffer_readers(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
) -> Result<(), PipelineError> {
    let key = key.into();
    let readers = published_reader_count(ctx, current_dag, &key)?;
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(key, readers, node_name)
}

/// Admit a slot whose reader set is established by a scope-local publication
/// rather than by all outgoing edges in the DAG. Route/Cull successor-local
/// slots and commit-time single-edge re-seeds use this path with one reader.
pub(crate) fn admit_node_buffer_with_readers(
    ctx: &mut ExecutorContext<'_>,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    spill_allowed: bool,
    readers: usize,
) -> Result<(), PipelineError> {
    admit_owned_node_buffer_with_readers(
        ctx,
        node_name,
        key,
        NodeBufferAdmission {
            rows,
            puncts,
            prior: None,
        },
        spill_allowed,
        readers,
    )
}

/// Data precedes its prior charge so error and unused-output drops release
/// storage first. The token owns only its portion of the producer counter.
pub(crate) struct NodeBufferAdmission {
    pub(super) rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    pub(super) puncts: Vec<crate::executor::stream_event::Punctuation>,
    prior: Option<crate::executor::batch_handoff::StreamingReservation>,
}
impl NodeBufferAdmission {
    pub(crate) fn with_prior_owner(
        rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
        puncts: Vec<crate::executor::stream_event::Punctuation>,
        prior: Option<crate::executor::batch_handoff::StreamingReservation>,
    ) -> Self {
        Self {
            rows,
            puncts,
            prior,
        }
    }
    pub(super) fn release_prior(&mut self) {
        drop(self.prior.take());
    }
    /// Charge `bytes` to `handle`, the slot that now owns these rows, taking
    /// them over from the prior owner in one step when there is one. Rows
    /// with no prior owner are new resident bytes: their charge grows the
    /// handle through the ledger, which on the walk reclaims first, and
    /// `false` means it still did not fit and nothing was charged.
    pub(super) fn charge_to(
        &mut self,
        handle: &crate::pipeline::memory::ConsumerHandle,
        bytes: u64,
    ) -> bool {
        match self.prior.take() {
            Some(prior) => {
                prior.hand_over(handle, bytes);
                true
            }
            None => handle.try_grow(bytes).is_ok(),
        }
    }
}

pub(crate) fn admit_node_buffer_with_prior_owner(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    owned: NodeBufferAdmission,
    spill_allowed: bool,
) -> Result<(), PipelineError> {
    let key = key.into();
    let readers = published_reader_count(ctx, current_dag, &key)?;
    admit_owned_node_buffer_with_readers(ctx, node_name, key, owned, spill_allowed, readers)
}

fn admit_owned_node_buffer_with_readers(
    ctx: &mut ExecutorContext<'_>,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    owned: NodeBufferAdmission,
    spill_allowed: bool,
    readers: usize,
) -> Result<(), PipelineError> {
    let slot_key = key.into();
    if readers == 0 {
        return Ok(());
    }
    let occupied = {
        let set = ctx.walk_reclaim.borrow();
        set.slots().contains_buffer(&slot_key) || set.slots().is_registered(&slot_key)
    };
    if occupied {
        return Err(PipelineError::Internal {
            op: "executor",
            node: node_name.to_string(),
            detail: format!(
                "node-buffer slot {slot_key:?} was republished without first discarding the previous slot"
            ),
        });
    }
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(slot_key.clone(), readers, node_name)?;
    match admit_node_buffer_inner(ctx, node_name, slot_key.clone(), owned, spill_allowed, None) {
        Ok(buffer) => {
            let replaced = ctx
                .walk_reclaim
                .borrow_mut()
                .slots_mut()
                .insert_buffer(slot_key.clone(), buffer)
                .is_some();
            if replaced {
                ctx.walk_reclaim
                    .borrow_mut()
                    .slots_mut()
                    .readers_mut()
                    .discard(&slot_key);
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: node_name.to_string(),
                    detail: format!(
                        "node-buffer slot {slot_key:?} changed during synchronous publication"
                    ),
                });
            }
            Ok(())
        }
        Err(error) => {
            let registration = {
                let mut set = ctx.walk_reclaim.borrow_mut();
                let slots = set.slots_mut();
                slots.readers_mut().discard(&slot_key);
                slots.remove_registration(&slot_key)
            };
            if let Some((id, handle)) = registration {
                handle.shrink(handle.bytes());
                ctx.memory_budget.unregister_consumer(id);
            }
            Err(error)
        }
    }
}

/// Admit a composition port Source's canonicalized rows while transferring
/// the materialization reservation already registered for the seeded body slot.
///
/// The registration keeps the same id and handle. Only its consumer wrapper
/// changes atomically from the transient, non-reclaimable form to the ordinary
/// spill-aware node-buffer form, so policy readers never observe an accounting
/// gap or a duplicate charge.
pub(crate) fn admit_node_buffer_transferred(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    reservation: TransientNodeBufferReservation,
) -> Result<(), PipelineError> {
    let slot_key = key.into();
    let spill_allowed = node_buffer_spill_allowed(current_dag, slot_key.node);
    let readers = published_reader_count(ctx, current_dag, &slot_key)?;
    if readers == 0 {
        return Ok(());
    }
    let occupied = {
        let set = ctx.walk_reclaim.borrow();
        set.slots().contains_buffer(&slot_key) || set.slots().is_registered(&slot_key)
    };
    if occupied {
        return Err(PipelineError::Internal {
            op: "executor",
            node: node_name.to_string(),
            detail: format!(
                "node-buffer slot {slot_key:?} was republished without first discarding the previous slot"
            ),
        });
    }
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(slot_key.clone(), readers, node_name)?;
    match admit_node_buffer_inner(
        ctx,
        node_name,
        slot_key.clone(),
        NodeBufferAdmission {
            rows,
            puncts,
            prior: None,
        },
        spill_allowed,
        Some(reservation),
    ) {
        Ok(buffer) => {
            let replaced = ctx
                .walk_reclaim
                .borrow_mut()
                .slots_mut()
                .insert_buffer(slot_key.clone(), buffer)
                .is_some();
            if replaced {
                ctx.walk_reclaim
                    .borrow_mut()
                    .slots_mut()
                    .readers_mut()
                    .discard(&slot_key);
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: node_name.to_string(),
                    detail: format!(
                        "node-buffer slot {slot_key:?} changed during synchronous publication"
                    ),
                });
            }
            Ok(())
        }
        Err(error) => {
            let registration = {
                let mut set = ctx.walk_reclaim.borrow_mut();
                let slots = set.slots_mut();
                slots.readers_mut().discard(&slot_key);
                slots.remove_registration(&slot_key)
            };
            if let Some((id, handle)) = registration {
                handle.shrink(handle.bytes());
                ctx.memory_budget.unregister_consumer(id);
            }
            Err(error)
        }
    }
}

/// The planned readers of every producer-owned materialized slot in one DAG
/// scope, and the name of every node in it, built once per scope.
#[derive(Default)]
pub(crate) struct PlannedNodeBufferReaders {
    /// One entry per reading edge, so the length is the slot's reader count.
    readers: HashMap<NodeBufferKey, Vec<Box<str>>>,
    node_names: HashMap<NodeIndex, Box<str>>,
    /// The slot the running composition call collects its output from, when
    /// the call is among that slot's `readers`.
    harvest: Option<NodeBufferKey>,
}

impl PlannedNodeBufferReaders {
    fn count(&self, key: &NodeBufferKey) -> usize {
        self.readers.get(key).map_or(0, Vec::len)
    }

    /// Add the composition call `call` to the readers of the slot its output
    /// comes from. No edge of the body's DAG stands for that read, so without
    /// it the last reader inside the body takes the slot away.
    pub(crate) fn add_harvest(&mut self, key: NodeBufferKey, call: &str) {
        self.readers
            .entry(key.clone())
            .or_default()
            .push(Box::from(call));
        self.harvest = Some(key);
    }

    /// The output port of `node` that [`Self::add_harvest`] named, `None`
    /// inside for the node's main output.
    pub(crate) fn harvested_port(&self, node: NodeIndex) -> Option<Option<Box<str>>> {
        self.harvest
            .as_ref()
            .filter(|key| key.node == node)
            .map(|key| key.producer_port.clone())
    }

    /// What a spill of `key`'s slot needs from this scope's DAG: whether it
    /// may spill, and the keyed node's name its file bytes are reported
    /// under. `producer` names the node for the error when `key` is not in
    /// this scope.
    pub(crate) fn slot_spill(
        &self,
        key: &NodeBufferKey,
        spill_allowed: bool,
        producer: &str,
    ) -> Result<crate::pipeline::memory::walk::SlotSpill, PipelineError> {
        let node_name = self
            .node_names
            .get(&key.node)
            .ok_or_else(|| PipelineError::Internal {
                op: "executor",
                node: producer.to_string(),
                detail: format!(
                    "node-buffer slot {key:?} does not belong to the current DAG scope"
                ),
            })?;
        Ok(crate::pipeline::memory::walk::SlotSpill {
            spill_allowed,
            node_name: node_name.clone(),
        })
    }

    /// The label a slot's charge is reported under: the rows `producer`
    /// buffered for the nodes that read the slot, every distinct planned
    /// reader named on its own in planned order. A successor-local slot is
    /// read by the node it is keyed on; a slot with no planned reader (a
    /// composition body's terminal output) is read by the composition.
    pub(crate) fn slot_label(
        &self,
        producer: &str,
        key: &NodeBufferKey,
        composition_call_sites: &[String],
    ) -> clinker_plan::runtime_error::ConsumerLabel {
        // One entry per reading edge, so a node reading the slot over two
        // edges appears twice; the report names it once.
        let mut readers: Vec<String> = Vec::new();
        for name in self.readers.get(key).into_iter().flatten() {
            if !readers.iter().any(|reader| reader.as_str() == &**name) {
                readers.push(name.to_string());
            }
        }
        let to =
            clinker_plan::runtime_error::NonEmptyReaders::from_vec(readers).unwrap_or_else(|| {
                let reader = if let Some(keyed) = self.node_names.get(&key.node)
                    && &**keyed != producer
                {
                    keyed.to_string()
                } else if let Some(call_site) = composition_call_sites.last() {
                    call_site.clone()
                } else {
                    producer.to_string()
                };
                clinker_plan::runtime_error::NonEmptyReaders::one(reader)
            });
        clinker_plan::runtime_error::ConsumerLabel {
            node: producer.to_string(),
            surface: clinker_plan::runtime_error::MemorySurface::BufferedRows {
                from: producer.to_string(),
                to,
            },
        }
    }
}

/// Build the exact structural reader cardinality for every producer-owned
/// materialized slot in one O(V + E) pass per DAG scope.
///
/// Cross-region edges consume the separately parked/re-seeded generation, not
/// the producer's forward slot. Route and Cull also pre-fork simple
/// single-input consumers into successor-local slots, so only their
/// multi-input predecessor-slot readers contribute here.
pub(crate) fn planned_materialized_reader_counts(
    current_dag: &ExecutionPlanDag,
) -> PlannedNodeBufferReaders {
    use petgraph::visit::EdgeRef;

    let mut planned = PlannedNodeBufferReaders::default();
    for producer in current_dag.graph.node_indices() {
        planned
            .node_names
            .insert(producer, Box::from(current_dag.graph[producer].name()));
        let producer_preforks = matches!(
            current_dag.graph[producer],
            PlanNode::Route { .. } | PlanNode::Cull { .. }
        );
        for edge in current_dag
            .graph
            .edges_directed(producer, Direction::Outgoing)
        {
            let target = edge.target();
            if crosses_into_deferred_consumer(current_dag, producer, target)
                || (producer_preforks
                    && !crate::executor::cull_dispatch::reads_predecessor_slot(
                        &current_dag.graph[target],
                    ))
            {
                continue;
            }
            let key = NodeBufferKey::with_port(producer, edge.weight().producer_port.as_deref());
            planned
                .readers
                .entry(key)
                .or_default()
                .push(Box::from(current_dag.graph[target].name()));
        }
    }
    planned
}

/// The slot a call of `body` collects the body's output from, or `None` when
/// the body has no output port. Only the first output port carries rows.
pub(crate) fn harvested_slot(
    body: &clinker_plan::plan::composition_body::BoundBody,
    body_dag: &ExecutionPlanDag,
) -> Option<NodeBufferKey> {
    let (port, &node) = body.output_port_to_node_idx.first()?;
    // A Cull's main output is named by the node alone, or as `<cull>.main`. A
    // name it has no rows for stays, so that the call finds none.
    let cull_port = match &body_dag.graph[node] {
        PlanNode::Cull { config, .. } => body
            .output_port_refs
            .get(port)
            .and_then(|reference| reference.split_once('.'))
            .map(|(_, port)| port)
            .filter(|port| *port != "main" || config.removed_to == "main"),
        _ => None,
    };
    Some(NodeBufferKey::with_port(node, cull_port))
}

/// [`planned_materialized_reader_counts`] for the body of the call `call`,
/// with the read of the call itself when `harvests`.
///
/// Of a body with several output ports only the first carries rows, to the
/// readers of every port alike. Its call is not counted, so that a node which
/// another one reads too still fails such a run instead of handing the wrong
/// rows on.
pub(crate) fn planned_body_reader_counts(
    body: &clinker_plan::plan::composition_body::BoundBody,
    body_dag: &ExecutionPlanDag,
    call: &str,
    harvests: bool,
) -> PlannedNodeBufferReaders {
    let mut planned = planned_materialized_reader_counts(body_dag);
    if harvests
        && body.output_port_to_node_idx.len() == 1
        && let Some(slot) = harvested_slot(body, body_dag)
    {
        planned.add_harvest(slot, call);
    }
    planned
}

/// How many reads a slot at `key` published in `current_dag` gets: its
/// planned readers, and for an output node of the running composition body
/// with none, the one harvest read of the scope driver, which no graph edge
/// represents. A body node whose every edge crosses into a deferred region
/// has no planned reader and is no output: its rows are parked for the
/// commit, and a slot published for it would never be read.
fn published_reader_count(
    ctx: &ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    key: &NodeBufferKey,
) -> Result<usize, PipelineError> {
    let readers = planned_materialized_reader_count(ctx, current_dag, key)?;
    let harvested = ctx.current_body_node_input_refs.is_some()
        && ctx
            .window_runtime
            .active_stack
            .last()
            .and_then(|body| ctx.composition_bodies.get(body))
            .is_some_and(|body| {
                body.output_port_to_node_idx
                    .values()
                    .any(|output| *output == key.node)
            });
    Ok(if readers == 0 && harvested {
        1
    } else {
        readers
    })
}

/// Read the precomputed publication cardinality in O(1), while failing loudly
/// if a slot key belongs to a different DAG scope.
fn planned_materialized_reader_count(
    ctx: &ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    key: &NodeBufferKey,
) -> Result<usize, PipelineError> {
    if current_dag.graph.node_weight(key.node).is_none() {
        return Err(PipelineError::Internal {
            op: "executor",
            node: format!("node-{}", key.node.index()),
            detail: format!("node-buffer slot {key:?} does not belong to the current DAG scope"),
        });
    }
    Ok(ctx.planned_node_buffer_readers.count(key))
}

/// Admit `rows` into a node-buffer slot of the walk reclaim set: in memory
/// when its charge fits and the arbitrator's soft threshold is not crossed,
/// on disk otherwise.
///
/// A fresh `NodeBufferConsumer` registers for the slot (or a composition
/// port's transferred reservation becomes one) and the slot's charge (the
/// rows' residue; their values are charged where they were allocated) is
/// grown through its handle. On the walk that growth first runs a reclaim
/// pass, which may spill other resident slots; the admitted slot is the
/// requester, so it is elected last and holds nothing yet.
///
/// The rows are spilled here, at their admission, when even then the charge
/// does not fit, or while the soft threshold is crossed
/// (`MemoryArbitrator::should_spill`, whose tripped branch also pauses and
/// resumes Sources on the charged total). They go to one `SpillFile`
/// through [`node_buffer_spill::spill_node_buffer`], releasing the values
/// they hold, and the file is charged to the disk quota; an over-quota total
/// surfaces `PipelineError::SpillCapExceeded` (E320), a disk-cap error kept
/// distinct from the memory E310. A slot is never refused for memory: every
/// published slot may spill.
fn admit_node_buffer_inner(
    ctx: &mut ExecutorContext<'_>,
    node_name: &str,
    slot_key: NodeBufferKey,
    mut owned: NodeBufferAdmission,
    spill_allowed: bool,
    transferred_reservation: Option<TransientNodeBufferReservation>,
) -> Result<NodeBuffer, PipelineError> {
    let slot_spill =
        ctx.planned_node_buffer_readers
            .slot_spill(&slot_key, spill_allowed, node_name)?;
    let bytes = transferred_reservation
        .as_ref()
        .map(TransientNodeBufferReservation::bytes)
        .unwrap_or_else(|| {
            estimate_node_buffer_unaccounted_bytes(&owned.rows, &ctx.allocation_resources)
        });
    // Register a NodeBufferConsumer with the pipeline-scoped
    // arbitrator for every slot admission. The handle's `bytes`
    // counter seeds to the admitted byte estimate so the consumer's
    // current_usage immediately reflects the slot's footprint at
    // policy-poll time. `can_back_pressure` is a by-design constant
    // false: the slot is materialized synchronously on this walk
    // thread, so there is no separate producer thread to park, and
    // spill is the only lever that relieves its memory — see
    // `NodeBufferConsumer` for the full rationale. Streaming the
    // inter-stage edges that stay materialized today (#301) is where a
    // producer thread — and any pause-based back-pressure — would
    // eventually come from. The Priority policy ranks node_buffer
    // consumers first among spill candidates (priority 0).
    //
    // A prior registration at the same slot (re-admit after partial
    // discharge — e.g. the post-recompute aggregate emit path)
    // unregisters first so the arbitrator's registry holds exactly
    // one wrapper per live slot.
    let (consumer_id, handle, admitted) = if let Some(reservation) = transferred_reservation {
        let (consumer_id, handle) = reservation.into_registration();
        let replacement = Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
            handle.clone(),
        ));
        if ctx
            .memory_budget
            .replace_consumer(consumer_id, replacement)
            .is_none()
        {
            // The RAII owner was consumed above, so explicitly zero and remove
            // the id on this invariant failure. `unregister_consumer` is safe
            // even when the missing-id result reflects a concurrently removed
            // final snapshot.
            handle.shrink(handle.bytes());
            ctx.memory_budget.unregister_consumer(consumer_id);
            return Err(PipelineError::Internal {
                op: "executor",
                node: node_name.to_string(),
                detail: "composition port node-buffer reservation was not registered during ownership transfer"
                    .to_string(),
            });
        }
        // The reservation already holds the slot's bytes charged.
        (consumer_id, handle, true)
    } else {
        let previous = ctx
            .walk_reclaim
            .borrow_mut()
            .slots_mut()
            .remove_registration(&slot_key);
        if let Some((prev_id, _)) = previous {
            ctx.memory_budget.unregister_consumer(prev_id);
        }
        // Registered empty: the slot's bytes are charged below, taken over
        // from the rows' prior owner in one step when they have one.
        let handle = crate::pipeline::memory::ConsumerHandle::new();
        let label = ctx.planned_node_buffer_readers.slot_label(
            node_name,
            &slot_key,
            &ctx.composition_call_sites,
        );
        let consumer_id = ctx.memory_budget.register_node_consumer(
            Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
                handle.clone(),
            )),
            handle.clone(),
            label,
        )?;
        let admitted = owned.charge_to(&handle, bytes);
        (consumer_id, handle, admitted)
    };
    ctx.walk_reclaim.borrow_mut().slots_mut().register(
        slot_key,
        (consumer_id, handle.clone()),
        slot_spill,
    );
    // Establish the NodeBuffer owner first, then release any prior producer
    // portion still held before the pressure poll.
    owned.release_prior();
    let NodeBufferAdmission { rows, puncts, .. } = owned;
    debug_assert!(
        spill_allowed,
        "every published materialized node-buffer slot must be spill-eligible"
    );
    // Polled whether or not the charge fit: its tripped branch is also where
    // Sources pause and resume on the charged total.
    let soft_threshold_crossed = ctx.memory_budget.should_spill();
    if admitted && !soft_threshold_crossed {
        return Ok(NodeBuffer::memory_from_records_and_puncts(rows, puncts));
    }
    // Resolve the spill compression mode against this slot's schema width and
    // the run's batch size, so the file's on-disk format matches what
    // `--explain` projects. `auto` skips LZ4 on narrow/short batches where the
    // per-frame fixed cost outweighs the savings.
    let column_count = rows
        .first()
        .map(|(r, _)| r.schema().column_count())
        .unwrap_or(0);
    let compress = ctx
        .spill_compress
        .resolve_for_schema(column_count, ctx.batch_size as u64);
    match crate::executor::node_buffer_spill::spill_node_buffer(
        rows,
        Some(ctx.spill_root_path.as_ref()),
        compress,
    )? {
        Some((file, count)) => {
            // Rows are now on disk; the in-memory portion of this slot
            // is zero. The handle reflects the operator's live state
            // for the arbitrator's pull-mode `current_usage` —
            // Velox's "reclaimable ≠ held" point.
            handle.shrink(handle.bytes());
            let file_bytes = std::fs::metadata(file.path()).map(|m| m.len()).unwrap_or(0);
            if ctx.memory_budget.record_spill_bytes(node_name, file_bytes) {
                return Err(PipelineError::spill_cap_exceeded(
                    node_name,
                    ctx.memory_budget.max_spill_bytes(),
                    file_bytes,
                    ctx.memory_budget.cumulative_spill_bytes(),
                ));
            }
            Ok(NodeBuffer::Spilled {
                chunks: vec![(file, count)],
                pending_puncts: puncts,
            })
        }
        None => Ok(NodeBuffer::memory_from_records_and_puncts(
            Vec::new(),
            puncts,
        )),
    }
}

/// Service any pending node-buffer spill requests before dispatching the
/// next node.
///
/// A spill request reaches a slot when an operator's `should_spill` poll
/// elects it (`try_spill`), or when a reclaim pass (a request's, or the
/// round `spill_reclaimable` runs before a paused Source resumes) finds the
/// slot held by the running arm; each only flips the slot's
/// [`ConsumerHandle`] spill-request flag and performs no I/O. This sweep is
/// the servicing half: it
/// reads each live slot's flag via `take_spill_request` and, for a resident
/// resident `NodeBuffer::Memory` slot whose compiled classification permits
/// spilling ([`node_buffer_spill_allowed`]), flushes it to
/// disk through [`NodeBuffer::spill_resident_memory`], discharges the slot's
/// in-memory charge, and records the file against the arbitrator's disk
/// quota (surfacing the `SpillCapExceeded` (E320) disk-cap error on an
/// over-quota total, exactly as the admission and streaming spill paths do).
///
/// Thin `ExecutorContext` adapter over [`service_pending_node_buffer_spills`],
/// which holds the testable core (the full context is impractical to build
/// for a unit test, and whether a live run raises a request between two
/// admissions depends on the other operators' polls).
pub(super) fn service_node_buffer_spill_requests(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
) -> Result<(), PipelineError> {
    let is_spill_allowed = |idx: NodeIndex| node_buffer_spill_allowed(current_dag, idx);
    let node_name = |idx: NodeIndex| current_dag.graph[idx].name().to_string();
    // The sweep only writes spill files and charges the disk quota; it makes
    // no governed allocation, so it holds the set for its whole pass.
    let mut set = ctx.walk_reclaim.borrow_mut();
    // What each slot captured at registration is what this DAG answers, so a
    // reclaim that has no DAG decides every slot the same way.
    debug_assert!(
        set.slots().registrations().keys().all(|key| {
            set.slots().slot_spill(key).is_some_and(|captured| {
                captured.spill_allowed == is_spill_allowed(key.node)
                    && current_dag
                        .graph
                        .node_weight(key.node)
                        .is_some_and(|node| *captured.node_name == *node.name())
            })
        }),
        "a node-buffer slot's captured spill facts disagree with its DAG"
    );
    let (node_buffers, consumer_ids, settings) = set.spill_sweep_parts();
    service_pending_node_buffer_spills(
        node_buffers,
        &NodeBufferSpillSweep {
            consumer_ids,
            arbitrator: &ctx.memory_budget,
            spill_root: settings.spill_root.as_ref(),
            spill_compress: settings.spill_compress,
            batch_size: settings.batch_size,
            is_spill_allowed: &is_spill_allowed,
            node_name: &node_name,
        },
    )
}

/// Non-buffer inputs to [`service_pending_node_buffer_spills`]: the per-slot
/// consumer registry, the arbitrator, the run's spill settings, and the
/// `is_spill_allowed` / `node_name` resolvers the caller derives from the live
/// DAG. Bundling them keeps the sweep's signature within clippy's argument
/// budget and gives the thin [`service_node_buffer_spill_requests`] adapter
/// and the white-box test one shape to construct.
pub(crate) struct NodeBufferSpillSweep<'a> {
    pub(crate) consumer_ids: &'a HashMap<
        NodeBufferKey,
        (
            crate::pipeline::memory::ConsumerId,
            Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    pub(crate) arbitrator: &'a crate::pipeline::memory::MemoryArbitrator,
    pub(crate) spill_root: &'a std::path::Path,
    pub(crate) spill_compress: clinker_plan::config::CompressMode,
    pub(crate) batch_size: usize,
    pub(crate) is_spill_allowed: &'a dyn Fn(NodeIndex) -> bool,
    pub(crate) node_name: &'a dyn Fn(NodeIndex) -> String,
}

/// Spill every resident `node_buffers` slot whose consumer flagged a
/// spill request, discharging its in-memory charge and recording the
/// file against the arbitrator's disk quota.
///
/// The `ExecutorContext`-free core of [`service_node_buffer_spill_requests`]:
/// it takes the slot map plus a [`NodeBufferSpillSweep`] carrying the per-slot
/// consumer registry, the arbitrator, the run's spill settings, and the
/// `is_spill_allowed` / `node_name` resolvers the caller derives from the live
/// DAG. Splitting it out lets a white-box test drive the resident-slot spill
/// path deterministically, raising the request itself rather than depending
/// on another operator's poll to raise it between two admissions.
pub(crate) fn service_pending_node_buffer_spills(
    node_buffers: &mut HashMap<NodeBufferKey, NodeBuffer>,
    sweep: &NodeBufferSpillSweep<'_>,
) -> Result<(), PipelineError> {
    let spill = ResidentSlotSpill {
        arbitrator: sweep.arbitrator,
        spill_root: sweep.spill_root,
        spill_compress: sweep.spill_compress,
        batch_size: sweep.batch_size,
    };
    // Phase 1: collect the slots whose consumer flagged a spill request and
    // that are eligible to spill (resident `Memory` or re-readable resident
    // memory). `take_spill_request` read-and-clears every observed flag.
    let mut to_spill: Vec<NodeBufferKey> = Vec::new();
    for (key, (_id, handle)) in sweep.consumer_ids {
        if handle.take_spill_request()
            && node_buffers
                .get(key)
                .is_some_and(NodeBuffer::is_resident_memory)
            && (sweep.is_spill_allowed)(key.node)
        {
            to_spill.push(key.clone());
        }
    }
    // Phase 2: flush each elected slot. Single-threaded dispatch means
    // nothing mutated the slot between the two phases, so it is still the
    // `Memory` variant Phase 1 saw.
    for key in to_spill {
        let Some(handle) = sweep
            .consumer_ids
            .get(&key)
            .map(|(_id, handle)| Arc::clone(handle))
        else {
            continue;
        };
        let name = (sweep.node_name)(key.node);
        spill.spill_slot(node_buffers, &key, &handle, &name)?;
    }
    Ok(())
}

/// What spilling one resident node-buffer slot needs besides the slot: the
/// arbitrator its file bytes are charged to and the run's spill settings.
pub(crate) struct ResidentSlotSpill<'a> {
    pub(crate) arbitrator: &'a crate::pipeline::memory::MemoryArbitrator,
    pub(crate) spill_root: &'a std::path::Path,
    pub(crate) spill_compress: clinker_plan::config::CompressMode,
    pub(crate) batch_size: usize,
}

/// What spilling one node-buffer slot did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SlotSpillResult {
    /// The slot's rows went to one spill file of this many bytes.
    Written(u64),
    /// Nothing was written and the slot's rows stay in memory: a live
    /// cursor or view shares their backing, so they stay where its reader
    /// holds them and a spill could free none of them.
    StillShared,
    /// Nothing was written because the slot holds no rows in memory: it is
    /// absent, already on disk, or holds only document boundaries.
    NothingResident,
}

impl ResidentSlotSpill<'_> {
    /// Spill the slot at `key` to one file now, if it is resident, and
    /// release its in-memory charge: the slot's residue through `handle`,
    /// and its records' own allocations as they drop once written. Charges
    /// the file to `node_name` against the disk quota, failing with the
    /// spill-cap error (E320) past it. A slot that is not resident, or is
    /// absent, is left as it is.
    ///
    /// Reports what it did. A slot whose rows a live cursor or view still
    /// shares writes nothing and keeps them; its handle's reclaimable figure
    /// and its charge are left exactly as they were, so a view published
    /// with nothing reclaimable still reports nothing reclaimable after a
    /// sweep. Otherwise the figure is re-set to what the slot still holds in
    /// memory.
    ///
    /// Blocks on the file write. Never reserves memory, so a reclaim may call
    /// it while it holds the reclaim set.
    pub(crate) fn spill_slot(
        &self,
        node_buffers: &mut HashMap<NodeBufferKey, NodeBuffer>,
        key: &NodeBufferKey,
        handle: &crate::pipeline::memory::ConsumerHandle,
        node_name: &str,
    ) -> Result<SlotSpillResult, PipelineError> {
        let Some(buffer) = node_buffers.remove(key) else {
            return Ok(SlotSpillResult::NothingResident);
        };
        // Resolve the compression mode against this slot's schema width and
        // the run's batch size, matching the admission path so the on-disk
        // format agrees with what `--explain` projects.
        let column_count = buffer.first_record_column_count();
        let compress = self
            .spill_compress
            .resolve_for_schema(column_count, self.batch_size as u64);
        let (spilled, file_bytes) =
            buffer.spill_resident_memory(Some(self.spill_root), compress)?;
        let still_resident = spilled.reclaimable_bytes();
        if file_bytes == 0 && still_resident > 0 {
            node_buffers.insert(key.clone(), spilled);
            return Ok(SlotSpillResult::StillShared);
        }
        handle.set_reclaimable(still_resident);
        node_buffers.insert(key.clone(), spilled);
        if file_bytes == 0 {
            return Ok(SlotSpillResult::NothingResident);
        }
        // Rows are on disk now; the slot's in-memory charge is zero.
        handle.shrink(handle.bytes());
        if self.arbitrator.record_spill_bytes(node_name, file_bytes) {
            return Err(PipelineError::spill_cap_exceeded(
                node_name,
                self.arbitrator.max_spill_bytes(),
                file_bytes,
                self.arbitrator.cumulative_spill_bytes(),
            ));
        }
        Ok(SlotSpillResult::Written(file_bytes))
    }
}
