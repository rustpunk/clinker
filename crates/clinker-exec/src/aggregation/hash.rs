//! Hash aggregation engine — the default `AggregateStrategy::Hash` path.
//!
//! Holds the per-group hash table ([`HashAggregator`]), the prototype
//! clone factory ([`AccumulatorFactory`]), the checks on the group table's
//! real size behind the spill trigger, the arbitrator-facing
//! [`AggregateConsumer`],
//! and the shared group-finalize helpers ([`finalize_group_inner`],
//! [`empty_global_fold_row`], [`group_by_sort_fields`]) that the
//! streaming path reuses to guarantee byte-identical output.

#[cfg(test)]
use clinker_record::owned_storage::OwnedKey;
use clinker_record::owned_storage::SharedStorage;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::Arc;

use clinker_record::accumulator::{AccumulatorEnum, AccumulatorRow};
use clinker_record::group_key::value_to_group_key;
use clinker_record::schema::Schema;
use clinker_record::{GroupByKey, Record, Value};
use cxl::eval::{CompiledScalar, EvalContext, ProgramEvaluator};
use cxl::plan::{AggregateBinding, BindingArg, CompiledAggregate};

use crate::pipeline::loser_tree::LoserTree;
use clinker_plan::config::{NullOrder, SortField, SortOrder};

use super::error::HashAggError;
use super::spill::{
    AggMergeEntry, AggSpillEntryRef, AggSpillFile, AggSpillReader, AggSpillWriter, SpillState,
    SpillStateRef,
};
use super::{
    AggregateEvalScope, AggregatorGroupState, BufferedGroupState, CompiledBindingArg, SortRow,
    compile_binding_args, dispatch_binding, eval_binding_arg_value, eval_expr_in_agg_scope,
    fold_buffered_state, merge_buffered_sidecars, merge_group_sidecars,
};

/// Per-group prototype clone factory.
///
/// Holds an `Arc<CompiledAggregate>` for the bindings vector and a
/// pre-built prototype `AccumulatorRow` produced once at construction.
/// Each new group clones the prototype rather than re-running the
/// `AccumulatorEnum::for_type` factory.
pub struct AccumulatorFactory {
    compiled: Arc<CompiledAggregate>,
    prototype: AccumulatorRow,
}

impl AccumulatorFactory {
    pub fn new(compiled: Arc<CompiledAggregate>) -> Self {
        let prototype: AccumulatorRow = compiled
            .bindings
            .iter()
            .map(|b| AccumulatorEnum::for_type(&b.acc_type))
            .collect();
        Self {
            compiled,
            prototype,
        }
    }

    /// Build a fresh accumulator row for a newly seen group key.
    pub fn create_accumulators(&self) -> AccumulatorRow {
        self.prototype.clone()
    }

    /// Borrow the binding list authored by the extractor.
    pub fn bindings(&self) -> &[AggregateBinding] {
        &self.compiled.bindings
    }

    /// Borrow the underlying `CompiledAggregate` for paths that need
    /// the group-by metadata or pre-aggregation filter.
    pub fn compiled(&self) -> &Arc<CompiledAggregate> {
        &self.compiled
    }
}

// ---------------------------------------------------------------------------
// Per-group heap and the spill checks
// ---------------------------------------------------------------------------

/// The heap one group holds outside the group table: its key's field values
/// and its accumulator row.
///
/// The table's own bytes, the bucket array its slots live in, are read from
/// the table's real allocation rather than from a per-group figure, so this
/// carries no allowance for table load. It assumes 32 bytes of string heap
/// per group-by field (typical 10-50 byte keys). In buffer mode it still
/// counts one accumulator row per binding, which a buffered group holds only
/// from finalize: an overcount on the safe side.
fn heap_bytes_per_group(factory: &AccumulatorFactory, gb_count: usize) -> usize {
    // Vec<GroupByKey> heap: one GroupByKey enum per group-by column, plus an
    // average 32 bytes of string heap per field.
    let key_heap = gb_count * (std::mem::size_of::<GroupByKey>() + 32);

    // AccumulatorRow heap: the Vec header sits in the group's slot, its
    // elements on the heap.
    let acc_heap = factory.compiled().bindings.len() * std::mem::size_of::<AccumulatorEnum>();

    key_heap + acc_heap
}

/// Conservative per-`SourceRowId` slot overhead in `retract_row_keys`
/// (hashbrown control byte + key + `Vec` header).
const RETRACT_ROW_KEY_ENTRY_OVERHEAD: usize = std::mem::size_of::<
    crate::executor::stream_event::SourceRowId,
>() + std::mem::size_of::<Vec<Vec<GroupByKey>>>()
    + 16;

fn retract_key_vec_bytes(key: &[GroupByKey]) -> usize {
    let mut bytes = std::mem::size_of::<Vec<GroupByKey>>() + std::mem::size_of_val(key);
    for k in key {
        if let GroupByKey::Str(s) = k {
            bytes = bytes.saturating_add(s.len());
        }
    }
    bytes
}

fn retract_keys_entry_bytes(keys: &[Vec<GroupByKey>]) -> usize {
    let mut bytes = RETRACT_ROW_KEY_ENTRY_OVERHEAD;
    for k in keys {
        bytes = bytes.saturating_add(retract_key_vec_bytes(k));
    }
    bytes
}

/// Whether a group table holding `len` groups in `allocation` bytes would
/// pass `share` on admitting its next group, counting `heap_per_group` bytes
/// outside the table for every group it would then hold. Saturates rather
/// than overflows.
///
/// `doubles` says the next group grows the table, which happens when the
/// table is full. The library allocates the new array before it moves the
/// groups and frees the old one, and the new array is at most twice the old
/// one's size, so a growth is counted as the old array plus twice it. Without
/// a growth the next group lands in the array the table already holds.
///
/// The check looks one group ahead: a table that passes it can take its next
/// group, growth included, within the share.
fn next_group_exceeds_share(
    allocation: usize,
    doubles: bool,
    len: usize,
    heap_per_group: usize,
    share: usize,
) -> bool {
    let arrays = if doubles {
        allocation.saturating_mul(3)
    } else {
        allocation
    };
    arrays.saturating_add(len.saturating_add(1).saturating_mul(heap_per_group)) > share
}

// ---------------------------------------------------------------------------
// Group table
// ---------------------------------------------------------------------------

/// One group: its key, its state, and the key's hash, kept beside them so the
/// table never hashes a key it already holds.
struct GroupSlot<S> {
    hash: u64,
    key: Vec<GroupByKey>,
    state: S,
}

/// The hash Aggregate's in-memory group table: one state per distinct group
/// key, each slot keeping its key's hash.
///
/// A key is hashed once per call that takes one: once when it arrives as a new
/// group and once per later lookup. Growth moves the stored hashes and never
/// reads a key, so a table that grows while it fills hashes each distinct key
/// exactly once. A lookup compares the stored hash before the key, so keys
/// whose hashes collide stay separate groups.
///
/// The table grows only when a new key arrives at a full table. A lookup of a
/// key it already holds never grows it, so its bucket count at every length is
/// that of a map holding the same keys. Each slot holds 8 bytes more than the
/// key and state alone; the spill checks count them through the table's real
/// allocation.
///
/// Iteration and drain order is unspecified and differs from run to run with
/// the hasher's seed; the compiled plan declares the hash Aggregate's output
/// unordered. An empty table allocates nothing.
pub struct GroupTable<S, H = hashbrown::DefaultHashBuilder> {
    slots: hashbrown::HashTable<GroupSlot<S>>,
    hasher: H,
}

impl<S, H: Default> GroupTable<S, H> {
    /// An empty table. Allocates nothing until the first group arrives.
    pub(crate) fn new() -> Self {
        Self::with_hasher(H::default())
    }
}

impl<S, H> GroupTable<S, H> {
    /// An empty table hashing keys with `hasher`. Allocates nothing until the
    /// first group arrives.
    pub(crate) fn with_hasher(hasher: H) -> Self {
        Self {
            slots: hashbrown::HashTable::new(),
            hasher,
        }
    }

    /// Number of groups held.
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Whether the table holds no group.
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Every group's state, in unspecified order. Hashes nothing.
    pub fn values(&self) -> impl Iterator<Item = &S> {
        self.slots.iter().map(|slot| &slot.state)
    }

    /// Every group's key and state, in unspecified order. Hashes nothing.
    pub fn iter(&self) -> GroupTableIter<'_, S> {
        GroupTableIter {
            inner: self.slots.iter(),
        }
    }

    /// Every group's state, mutably, in unspecified order. Hashes nothing.
    pub(crate) fn values_mut(&mut self) -> GroupTableValuesMut<'_, S> {
        GroupTableValuesMut {
            inner: self.slots.iter_mut(),
        }
    }

    /// Remove every group, yielding each key and state once, in unspecified
    /// order. Hashes nothing. The table keeps its allocation for the groups
    /// that follow.
    pub(crate) fn drain(&mut self) -> impl Iterator<Item = (Vec<GroupByKey>, S)> {
        self.slots.drain().map(|slot| (slot.key, slot.state))
    }

    /// Groups the table holds before its next growth, as the library
    /// reports it.
    fn capacity(&self) -> usize {
        self.slots.capacity()
    }

    /// Whether the next new group grows the table: it holds as many groups
    /// as its array has room for. Read from the library's own figures.
    pub(crate) fn next_group_doubles(&self) -> bool {
        self.len() == self.capacity()
    }

    /// Whether this table's next new group would take it past `share`
    /// ([`next_group_exceeds_share`] on its real allocation). An empty table
    /// never refuses: one group always lands before the table spills.
    fn next_group_exceeds(&self, heap_per_group: usize, share: usize) -> bool {
        !self.is_empty()
            && next_group_exceeds_share(
                self.allocation_bytes(),
                self.next_group_doubles(),
                self.len(),
                heap_per_group,
                share,
            )
    }

    /// Bytes the table has allocated now: its bucket array with the control
    /// bytes, including the array a drained table keeps for the groups that
    /// follow. 0 before the first group.
    pub(crate) fn allocation_bytes(&self) -> usize {
        self.slots.allocation_size()
    }
}

impl<S, H: std::hash::BuildHasher> GroupTable<S, H> {
    /// The key's hash. A `Vec` hashes as its slice, so a lookup by slice and
    /// the insert of the owned key agree.
    fn hash_key(&self, key: &[GroupByKey]) -> u64 {
        self.hasher.hash_one(key)
    }

    /// The state of the group `key`, if the table holds it. Hashes `key` once.
    pub fn get(&self, key: &[GroupByKey]) -> Option<&S> {
        let hash = self.hash_key(key);
        self.slots
            .find(hash, |slot| slot.hash == hash && slot.key[..] == *key)
            .map(|slot| &slot.state)
    }

    /// Mutable state of the group `key`, if the table holds it. Hashes `key` once.
    pub(crate) fn get_mut(&mut self, key: &[GroupByKey]) -> Option<&mut S> {
        let hash = self.hash_key(key);
        self.slots
            .find_mut(hash, |slot| slot.hash == hash && slot.key[..] == *key)
            .map(|slot| &mut slot.state)
    }

    /// Whether the table holds the group `key`. Hashes `key` once.
    pub fn contains_key(&self, key: &[GroupByKey]) -> bool {
        self.get(key).is_some()
    }

    /// The state of the group `key`, created by `make` when the table does not
    /// hold it yet. Hashes `key` once; grows the table only for a new key.
    pub(crate) fn entry_or_insert_with(
        &mut self,
        key: Vec<GroupByKey>,
        make: impl FnOnce() -> S,
    ) -> &mut S {
        let hash = self.hash_key(&key);
        // `find_entry` searches without reserving room; `HashTable::entry`
        // reserves first, so a lookup of a held key in a full table would
        // grow it where the map never did.
        match self
            .slots
            .find_entry(hash, |slot| slot.hash == hash && slot.key == key)
        {
            Ok(held) => &mut held.into_mut().state,
            Err(absent) => {
                let slot = GroupSlot {
                    hash,
                    key,
                    state: make(),
                };
                &mut absent
                    .into_table()
                    .insert_unique(hash, slot, |slot| slot.hash)
                    .into_mut()
                    .state
            }
        }
    }
}

impl<'a, S, H> IntoIterator for &'a GroupTable<S, H> {
    type Item = (&'a Vec<GroupByKey>, &'a S);
    type IntoIter = GroupTableIter<'a, S>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over a [`GroupTable`]'s keys and states, in unspecified order.
pub struct GroupTableIter<'a, S> {
    inner: hashbrown::hash_table::Iter<'a, GroupSlot<S>>,
}

impl<'a, S> Iterator for GroupTableIter<'a, S> {
    type Item = (&'a Vec<GroupByKey>, &'a S);

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|slot| (&slot.key, &slot.state))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Mutable iterator over a [`GroupTable`]'s states, in unspecified order.
/// Named rather than opaque so a loop over it can end early and still update
/// the aggregator's other fields: the borrow checker can see it runs no
/// destructor.
pub(crate) struct GroupTableValuesMut<'a, S> {
    inner: hashbrown::hash_table::IterMut<'a, GroupSlot<S>>,
}

impl<'a, S> Iterator for GroupTableValuesMut<'a, S> {
    type Item = &'a mut S;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|slot| &mut slot.state)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Hash aggregation engine, the default Aggregate strategy.
///
/// Holds its groups in a [`GroupTable`] that keeps each group's hash beside
/// its key, so the table hashes every distinct key once however often it
/// grows. Beside the table it holds the prototype accumulator factory, the
/// pre-aggregation row filter, the lowered binding arguments, and the
/// bookkeeping for the spill trigger, the resident memory estimate and spill,
/// which writes resident groups to sorted runs and merges them at finalize.
///
/// The group table spills when its next group would not fit its share of the
/// memory budget, read after each record from the table's real figures: a
/// full table's next group grows it, so its allocation, a new array at most
/// twice that, and the heap of every group it would then hold must fit; a
/// table with room must fit its allocation and that heap.
pub struct HashAggregator {
    groups: GroupTable<AggregatorGroupState>,
    factory: AccumulatorFactory,
    group_by_indices: Vec<u32>,
    group_by_fields: Vec<String>,
    /// Pre-aggregation row filter, lowered once at construction.
    /// `None` when the aggregate CXL has no `Statement::Filter`.
    pre_agg_filter: Option<CompiledScalar>,
    /// Per-slot binding arguments lowered once at construction, in
    /// `CompiledAggregate.bindings[]` order. Folded per record by the
    /// `dispatch_binding` hot loop.
    compiled_bindings: Vec<CompiledBindingArg>,
    value_heap_bytes: usize,
    memory_budget: usize,
    spill_files: Vec<AggSpillFile>,
    spill_schema: SharedStorage<Schema>,
    spill_dir: Option<Arc<Path>>,
    /// Whether spill files are LZ4-compressed. Resolved by the dispatcher
    /// from the workspace `[storage.spill] compress` knob against this
    /// aggregate's output-schema width and the run's batch size, so the
    /// on-disk format matches what `--explain` reports for the operator.
    spill_compress: bool,
    output_schema: SharedStorage<Schema>,
    transform_name: Arc<str>,
    /// Source-row counter — incremented after the pre-agg filter accepts
    /// a record. Used by the global-fold empty-input special case in
    /// `finalize` (D12, D44).
    rows_seen: u64,
    /// Whether a later step rejected a row this aggregate wrote, reported by
    /// the correlation commit through [`Self::note_row_rejected`]. Read only
    /// by [`Self::finalize_in_place`] for a total over all rows.
    row_rejected: bool,
    /// Heap one live group holds outside the group table, its key and
    /// accumulator row. With the tables' allocations it makes up the resident
    /// footprint that callers budgeting an in-memory-only aggregate read.
    heap_bytes_per_group: usize,
    /// The bytes the group table of this aggregator's mode may hold with its
    /// groups' heap, its growth included: 60% of `memory_budget`, checked at
    /// each record against the table's real allocation
    /// ([`next_group_exceeds_share`]). The remaining 40% is left for
    /// `value_heap_bytes` growth (Collect accumulators, meta tracker
    /// observations). Unused when the budget is 0.
    table_share: usize,
    /// Counter for periodic RSS backstop polling. Checked every 4096
    /// records to limit /proc/self/statm read overhead.
    records_since_rss_check: u32,
    /// Flat `(input_row_id, group_index)` lineage map, allocated only
    /// when `compiled.requires_lineage` is true. Append-only on the hot
    /// path; the per-entry footprint (8 bytes) is charged into
    /// `value_heap_bytes` so the existing spill-trigger thresholds gate
    /// it without a separate budget knob. Drained on every `spill()`
    /// call: post-spill the per-group `AggregatorGroupState.input_rows`
    /// holds the canonical lineage shape, and the flat vec is rebuilt
    /// from there during finalize when callers need the dense form.
    lineage: Option<Vec<(crate::executor::stream_event::SourceRowId, u32)>>,
    /// Buffer-mode per-group state, populated only when
    /// `compiled.requires_buffer_mode` is true. Mutually exclusive with
    /// `groups` at the dispatch level — `add_record` consults
    /// `buffer_mode` once and routes to exactly one of the two tables.
    /// Both tables start empty, and an empty [`GroupTable`] allocates
    /// nothing, so the strict path observes zero overhead.
    buffered_groups: GroupTable<BufferedGroupState>,
    /// Optional `SourceRowId -> group keys` index populated only while
    /// `keep_for_retraction()` is active (relaxed-CK aggregates). Turns
    /// `retract_row` from `O(groups * rows)` into `O(1)` lookup per retracted
    /// row and ensures a row fanned out into multiple groups retracts from all
    /// of them. `None` on strict pipelines (zero allocation/overhead).
    retract_row_keys: Option<
        hashbrown::HashMap<crate::executor::stream_event::SourceRowId, Vec<Vec<GroupByKey>>>,
    >,
    /// Mirror of `compiled.requires_buffer_mode`. Hoisted to a per-
    /// aggregator field so the hot loop dispatches without an
    /// `Arc<CompiledAggregate>` deref on every record.
    buffer_mode: bool,
    /// Shared `ConsumerHandle` for the pipeline-scoped arbitrator's
    /// `AggregateConsumer` wrapper. Every `value_heap_bytes` mutation
    /// goes through `add_value_heap_bytes` / `sub_value_heap_bytes`
    /// / `reset_value_heap_bytes`, which mirror the running total into
    /// `handle.bytes`. The arbitrator's pull-mode `current_usage`
    /// reads this counter and ranks the aggregator in policy
    /// decisions; the consumer wrapper's `try_spill` flips
    /// `handle.spill_requested`, which the hot loop is expected to
    /// read at batch boundaries once that integration lands.
    consumer_handle: std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
    /// Whether a spill a reclaim pass asks for could free this table's
    /// charge now: it has a spill directory, no finalize has taken it, and
    /// it is not kept for retraction ([`Self::keep_for_retraction`]).
    /// Every charge mirror records the reclaimable figure from it (the
    /// charge when true, 0 when false), so the figure is never more than a
    /// spill would free.
    reclaim_by_spill: bool,
    /// Shared arbitrator for disk-spill-cap accounting. Each `spill()`
    /// charges the committed spill file's on-disk byte size against it via
    /// `record_spill_bytes`; crossing `storage.spill.disk_cap_bytes` surfaces
    /// [`HashAggError::SpillCapExceeded`] (E320), the same accounting the
    /// reshape and cull spill paths perform.
    arbitrator: std::sync::Arc<crate::pipeline::memory::MemoryArbitrator>,
}

/// Construction parameters shared by [`HashAggregator::new`] and
/// [`AggregateStream::for_node`].
///
/// Groups the compiled plan, its evaluator, the output and spill
/// schemas, the memory budget, the spill directory, the node's
/// transform name, and the arbitrator-facing consumer handle into one
/// value so neither constructor carries a long positional argument list.
/// `spill_schema` and `spill_dir` feed the spill path; the hot loop
/// only consults them through the `value_heap_bytes` budget check.
///
/// [`AggregateStream::for_node`]: super::AggregateStream::for_node
pub struct AggregatorConfig {
    /// Compiled aggregate plan — bindings, group-by projection, and
    /// retraction-strategy flags.
    pub compiled: Arc<CompiledAggregate>,
    /// Evaluator for pre-aggregation filters and expression bindings.
    pub evaluator: ProgramEvaluator,
    /// Schema of finalized output rows.
    pub output_schema: SharedStorage<Schema>,
    /// Schema of spilled partition rows (group-by columns ++
    /// `__acc_state`).
    pub spill_schema: SharedStorage<Schema>,
    /// RSS budget in bytes that gates the spill triggers. Zero disables the
    /// group table's insert-time checks, the value-heap check and the RSS
    /// backstop; a spill the arbitrator requests still runs.
    pub memory_budget: usize,
    /// Directory for spill files; `None` keeps the aggregator
    /// in-memory-only.
    pub spill_dir: Option<Arc<Path>>,
    /// Whether spill files are LZ4-compressed, resolved from the workspace
    /// `[storage.spill] compress` knob (see
    /// [`clinker_plan::config::CompressMode`]) against this aggregate's
    /// output-schema width and the run's batch size. Recorded in each spill
    /// file's leading format tag so the on-disk format matches what
    /// `--explain` reports for the operator.
    pub spill_compress: bool,
    /// Node name, used for diagnostics and the synthetic
    /// `$ck.aggregate.<name>` lineage column.
    pub transform_name: Arc<str>,
    /// Shared handle mirroring `value_heap_bytes` into the
    /// pipeline-scoped arbitrator's pull-mode accounting.
    pub consumer_handle: Arc<crate::pipeline::memory::ConsumerHandle>,
    /// Shared arbitrator the spill path charges each spill file's on-disk
    /// byte size against, so aggregate spill volume counts toward the
    /// pipeline-wide disk-spill cap (E320) and the per-stage `--explain`
    /// calibration — the same accounting the reshape and cull spill paths
    /// perform.
    pub arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>,
}

impl HashAggregator {
    /// Construct a new aggregator from an [`AggregatorConfig`].
    ///
    /// `spill_schema` and `spill_dir` are wired for the spill path; the
    /// hot loop only touches them through the `value_heap_bytes` budget
    /// check.
    pub fn new(config: AggregatorConfig) -> Self {
        let AggregatorConfig {
            compiled,
            evaluator,
            output_schema,
            spill_schema,
            memory_budget,
            spill_dir,
            spill_compress,
            transform_name,
            consumer_handle,
            arbitrator,
        } = config;
        let group_by_indices = compiled.group_by_indices.clone();
        let group_by_fields = compiled.group_by_fields.clone();
        let pre_agg_filter = compiled
            .pre_agg_filter
            .as_ref()
            .map(|f| evaluator.compile_scalar(f));
        let compiled_bindings = compile_binding_args(&compiled.bindings, &evaluator);
        let requires_lineage = compiled.requires_lineage;
        let buffer_mode = compiled.requires_buffer_mode;
        debug_assert!(
            !(requires_lineage && buffer_mode),
            "lineage and buffer-mode are mutually exclusive retraction strategies"
        );
        let factory = AccumulatorFactory::new(compiled);
        let heap_per_group = heap_bytes_per_group(&factory, group_by_indices.len());
        // The empty-vec form `Some(Vec::new())` does not allocate until
        // the first push, so the lineage-disabled path observes
        // `lineage = None` and pays exactly zero per-record overhead;
        // the lineage-enabled path eats one branch and an inline
        // `Some` discriminator on every `add_record`.
        let lineage = if requires_lineage {
            Some(Vec::new())
        } else {
            None
        };
        // A table with no spill directory never spills for a pass, so it
        // never ranks as reclaimable.
        let reclaim_by_spill = spill_dir.is_some();
        Self {
            groups: GroupTable::new(),
            factory,
            group_by_indices,
            group_by_fields,
            pre_agg_filter,
            compiled_bindings,
            value_heap_bytes: 0,
            memory_budget,
            spill_files: Vec::new(),
            spill_schema,
            spill_dir,
            spill_compress,
            output_schema,
            transform_name,
            rows_seen: 0,
            row_rejected: false,
            heap_bytes_per_group: heap_per_group,
            table_share: memory_budget.saturating_mul(60) / 100,
            records_since_rss_check: 0,
            lineage,
            buffered_groups: GroupTable::new(),
            retract_row_keys: None,
            buffer_mode,
            consumer_handle,
            reclaim_by_spill,
            arbitrator,
        }
    }

    /// Add `n` to `value_heap_bytes` with saturating arithmetic and
    /// mirror the new total into the pipeline-scoped arbitrator's
    /// `ConsumerHandle`. Every site that previously inlined
    /// `self.value_heap_bytes = self.value_heap_bytes.saturating_add(n)`
    /// routes through this method so the arbitrator's pull-mode
    /// `current_usage` stays aligned with the operator's internal
    /// counter at every batch boundary.
    fn add_value_heap_bytes(&mut self, n: usize) {
        self.value_heap_bytes = self.value_heap_bytes.saturating_add(n);
        mirror_charge(
            &self.consumer_handle,
            self.value_heap_bytes,
            self.reclaim_by_spill,
        );
    }

    /// Subtract `n` from `value_heap_bytes` with saturating arithmetic
    /// and mirror the new total into the consumer handle. Pairs with
    /// `add_value_heap_bytes`; saturating-sub prevents the counter
    /// from wrapping below zero when retraction or buffer-mode
    /// discharge over-counts.
    fn sub_value_heap_bytes(&mut self, n: usize) {
        self.value_heap_bytes = self.value_heap_bytes.saturating_sub(n);
        mirror_charge(
            &self.consumer_handle,
            self.value_heap_bytes,
            self.reclaim_by_spill,
        );
    }

    /// Reset `value_heap_bytes` to zero on spill drain and mirror to
    /// the consumer handle. The arbitrator's `current_usage` drops to
    /// zero in lockstep with the in-memory drain.
    fn reset_value_heap_bytes(&mut self) {
        self.value_heap_bytes = 0;
        mirror_charge(&self.consumer_handle, 0, self.reclaim_by_spill);
    }

    /// Mark the table as taken for its finalize: from here on no spill a
    /// reclaim pass could ask for frees anything, so it ranks by 0 while its
    /// charge stays until the table drops. Idempotent; every finalize calls
    /// it first, and a walk arm calls it as the table leaves its cell.
    pub(crate) fn begin_finalize(&mut self) {
        self.leave_reclaim();
    }

    /// Mark the table as kept for the correlation commit's retraction, for
    /// its whole life: it ranks by 0 while it ingests, after its in-place
    /// finalize and while the commit keeps it, so no reclaim pass and no
    /// soft-threshold poll elects it, and a refused request's report lists
    /// it as unable to spill. Neither [`Self::finalize_in_place`] nor
    /// [`Self::retract_row`] can read groups a spill wrote, so a spill of
    /// this table ends the run with an internal error or loses its groups
    /// at the commit; it never frees memory the run can go on without
    /// (#1288). The table's own spill triggers are unchanged. Its charge
    /// stays until it drops.
    pub(crate) fn keep_for_retraction(&mut self) {
        self.leave_reclaim();
        if self.retract_row_keys.is_none() {
            let mut idx: hashbrown::HashMap<
                crate::executor::stream_event::SourceRowId,
                Vec<Vec<GroupByKey>>,
            > = hashbrown::HashMap::new();
            let mut charged = 0usize;
            for (k, state) in self.groups.iter() {
                for &(row_id, _) in &state.input_rows {
                    let entry = idx.entry(row_id).or_insert_with(|| {
                        charged = charged.saturating_add(RETRACT_ROW_KEY_ENTRY_OVERHEAD);
                        Vec::new()
                    });
                    charged = charged.saturating_add(retract_key_vec_bytes(k));
                    entry.push(k.clone());
                }
            }
            for (k, state) in self.buffered_groups.iter() {
                for &(row_id, _) in &state.input_rows {
                    let entry = idx.entry(row_id).or_insert_with(|| {
                        charged = charged.saturating_add(RETRACT_ROW_KEY_ENTRY_OVERHEAD);
                        Vec::new()
                    });
                    charged = charged.saturating_add(retract_key_vec_bytes(k));
                    entry.push(k.clone());
                }
            }
            if charged > 0 {
                self.add_value_heap_bytes(charged);
            }
            self.retract_row_keys = Some(idx);
        }
    }

    /// From here on no spill a reclaim pass could ask for frees anything:
    /// record 0 and keep every later charge mirror at 0.
    fn leave_reclaim(&mut self) {
        self.reclaim_by_spill = false;
        self.consumer_handle.set_reclaimable(0);
    }

    /// Borrow the in-memory group table. Public for finalize and tests.
    pub fn groups(&self) -> &GroupTable<AggregatorGroupState> {
        &self.groups
    }

    /// Resolve a group's `input_rows` slice from its stable in-memory
    /// `group_index`, walking whichever table (`groups` for the lineage
    /// path, `buffered_groups` for the buffer path) is populated for
    /// this aggregator. The two tables are mutually exclusive at runtime
    /// because `buffer_mode` is fixed by `compiled.requires_buffer_mode`
    /// at construction.
    ///
    /// Returns `None` when no group with `group_index` exists in the
    /// in-memory state — typically because the aggregate has spilled
    /// (post-merge index space is reassigned by the recovery loop) or
    /// because the index pre-dates a merge step that compacted the
    /// table. The retraction orchestrator's detect phase treats `None`
    /// as a degrade-fallback signal: the wide-net union over each
    /// trigger cell's `error_rows` continues to cover the affected
    /// aggregate group through the strict-collateral path.
    ///
    /// O(groups) — typical aggregate workloads carry hundreds of
    /// groups in memory at most. A cached `HashMap<u32, &Vec<u32>>`
    /// is an obvious future optimization but not warranted at current
    /// call frequencies (one walk per detect-phase synthetic-CK
    /// trigger column).
    pub(crate) fn input_rows_by_group_index(
        &self,
        group_index: u32,
    ) -> Option<&[(crate::executor::stream_event::SourceRowId, Arc<str>)]> {
        if self.buffer_mode {
            self.buffered_groups
                .values()
                .find(|s| s.group_index == group_index)
                .map(|s| s.input_rows.as_slice())
        } else {
            self.groups
                .values()
                .find(|s| s.group_index == group_index)
                .map(|s| s.input_rows.as_slice())
        }
    }

    /// Record that a later step rejected a row this aggregate wrote.
    ///
    /// The commit takes the records behind such a row back out. For a total
    /// over all rows that leaves none, and the total was already written to the
    /// dead letters, so [`Self::finalize_in_place`] must not write another one
    /// over no rows in its place.
    pub(crate) fn note_row_rejected(&mut self) {
        self.row_rejected = true;
    }

    /// Group-by column indices in the input record schema. Mirrors the
    /// `CompiledAggregate.group_by_indices` projection the orchestrator's
    /// recompute phase needs to align pre-/post-retract output rows by
    /// group key.
    pub fn group_by_indices(&self) -> &[u32] {
        &self.group_by_indices
    }

    /// Total bytes currently charged into the per-group value heap. Used
    /// by the spill trigger and by tests verifying memory accounting.
    pub fn value_heap_bytes(&self) -> usize {
        self.value_heap_bytes
    }

    /// Resident footprint of the live in-memory group state: the arrays the
    /// group tables hold now, including the array a drained table keeps, plus
    /// each live group's key and accumulator heap and the value heap.
    ///
    /// Unlike [`Self::value_heap_bytes`], this includes the fixed table, key
    /// and accumulator-row cost of aggregates such as `count(*)` whose
    /// accumulator holds no variable heap. Spilled groups are excluded because
    /// they are no longer resident. It reports the state between inserts: an
    /// insert that doubles a table holds the old and new arrays together
    /// while it runs.
    pub(crate) fn estimated_memory_bytes(&self) -> u64 {
        let groups = self.groups.len().saturating_add(self.buffered_groups.len());
        let bytes = self
            .groups
            .allocation_bytes()
            .saturating_add(self.buffered_groups.allocation_bytes())
            .saturating_add(groups.saturating_mul(self.heap_bytes_per_group))
            .saturating_add(self.value_heap_bytes);
        u64::try_from(bytes).unwrap_or(u64::MAX)
    }

    /// Number of input records that have passed the pre-aggregation
    /// filter (D44). Drives the global-fold empty-input special case.
    pub fn rows_seen(&self) -> u64 {
        self.rows_seen
    }

    /// Borrow the spill file vector. Empty until 16.3.10 wires the
    /// spill writer.
    pub fn spill_files(&self) -> &[AggSpillFile] {
        &self.spill_files
    }

    /// The handle this table's charge is mirrored onto, shared with its
    /// [`AggregateConsumer`]: what a walk arm registers the table under.
    pub(crate) fn consumer_handle(&self) -> &Arc<crate::pipeline::memory::ConsumerHandle> {
        &self.consumer_handle
    }

    /// Borrow the disk-spill-cap arbitrator so a test can seed a finite
    /// `max_spill_bytes` and drive the aggregate's own spill-cap path in
    /// isolation, without an upstream node-buffer racing it to a shared cap.
    #[cfg(test)]
    fn arbitrator_for_test(&self) -> &std::sync::Arc<crate::pipeline::memory::MemoryArbitrator> {
        &self.arbitrator
    }

    #[cfg(test)]
    pub(crate) fn spill_dir_arc_for_test(&self) -> Option<&Arc<Path>> {
        self.spill_dir.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn transform_name_arc_for_test(&self) -> &Arc<str> {
        &self.transform_name
    }

    /// True when the aggregator's output schema carries a synthetic
    /// `$ck.aggregate.<transform_name>` column — the relaxed-aggregate
    /// shadow lineage finalize stamps with the per-group index. Strict
    /// aggregates have no such column and the predicate is constant
    /// `false` for them, so the runtime counter increment short-circuits
    /// at the call site without paying the per-record schema lookup.
    pub(crate) fn emits_synthetic_ck(&self) -> bool {
        self.output_schema
            .index(&format!("$ck.aggregate.{}", self.transform_name))
            .is_some()
    }

    /// Drive one input record through the aggregator (D1, D9, D10, D11
    /// revised, D44). Order:
    ///
    /// 1. Pre-aggregation filter — skip on `false`.
    /// 2. `rows_seen += 1` (post-filter, per D44).
    /// 3. Extract the group-key tuple.
    /// 4. Look up / insert per-group state via the prototype factory.
    /// 5. Dispatch each `BindingArg` to its accumulator slot.
    /// 6. Resize-aware spill trigger.
    pub fn add_record<R>(
        &mut self,
        record: &Record,
        row_num: R,
        ctx: &EvalContext,
    ) -> Result<(), HashAggError>
    where
        R: Into<crate::executor::stream_event::SourceRowId>,
    {
        let row_num = row_num.into();
        if self.buffer_mode {
            return self.add_record_buffered(record, row_num, ctx);
        }
        // 1. Pre-aggregation filter (D9).
        if let Some(filter) = &self.pre_agg_filter
            && filter.eval(ctx, record)? != Value::Bool(true)
        {
            return Ok(());
        }

        // 2. Post-filter row counter (D44).
        self.rows_seen = self.rows_seen.saturating_add(1);

        // 3. Group key extraction (D10 — no schema pin).
        let mut key: Vec<GroupByKey> = Vec::with_capacity(self.group_by_indices.len());
        for (i, idx) in self.group_by_indices.iter().enumerate() {
            let field_name = self
                .group_by_fields
                .get(i)
                .map(String::as_str)
                .unwrap_or("");
            let val = record
                .values()
                .get(*idx as usize)
                .cloned()
                .unwrap_or(Value::Null);
            match value_to_group_key(&val, field_name, ctx.source_row) {
                Ok(Some(gk)) => key.push(gk),
                Ok(None) => key.push(GroupByKey::Null),
                Err(e) => {
                    return Err(HashAggError::GroupKey {
                        field: field_name.to_string(),
                        row: ctx.source_row,
                        message: e.to_string(),
                    });
                }
            }
        }

        // 4. Look up / insert per-group state. On the lineage path the
        //    insertion-order index is stamped on each new group so
        //    `add_record` can append `(row_num, group_index)` to the
        //    flat lineage vec without a parallel HashMap; the closure
        //    only fires for new groups, so existing keys keep their
        //    original index.
        if let Some(retract_key) = self.retract_row_keys.is_some().then(|| key.clone()) {
            let mut retract_charge = 0usize;
            if let Some(idx_map) = self.retract_row_keys.as_mut() {
                let entry = idx_map.entry(row_num).or_insert_with(|| {
                    retract_charge = retract_charge.saturating_add(RETRACT_ROW_KEY_ENTRY_OVERHEAD);
                    Vec::new()
                });
                retract_charge = retract_charge.saturating_add(retract_key_vec_bytes(&retract_key));
                entry.push(retract_key);
            }
            if retract_charge > 0 {
                self.add_value_heap_bytes(retract_charge);
            }
        }
        let next_group_idx = self.groups.len() as u32;
        let group_state = self.groups.entry_or_insert_with(key, || {
            let mut state = AggregatorGroupState::new(self.factory.create_accumulators());
            state.group_index = next_group_idx;
            state
        });

        // Track the minimum typed identity across every input record folded
        // into this group. `None` is the only empty-state representation.
        if group_state
            .representative_row
            .is_none_or(|representative| row_num < representative)
        {
            group_state.representative_row = Some(row_num);
        }

        // Lineage recording. Cost: one branch + two appends per record.
        // The 8-byte flat-vec entry plus the 4-byte per-group input_rows
        // entry are charged into `value_heap_bytes` so the existing 40%
        // value-heap spill threshold gates lineage memory without a
        // separate budget knob.
        let lineage_active = self.lineage.is_some();
        if let Some(lin) = self.lineage.as_mut() {
            let source_row = row_num;
            let group_idx = group_state.group_index;
            lin.push((source_row, group_idx));
            // The source label is retained alongside the authoritative typed
            // identity for cursor-rewind attribution.
            let source_name = crate::executor::dispatch::source_name_arc_of(record);
            group_state.input_rows.push((source_row, source_name));
            // Lineage memory: flat `(source_row, group_idx)` plus the
            // per-group `(u64, Arc<str>)` entry. The Arc fat pointer is
            // 16 bytes and shares the underlying source-name allocation
            // across every row's entry, so per-row charge is dominated
            // by the inline tuple bytes; the source-name allocation
            // itself is charged once per distinct source (small,
            // bounded) and folded into the flat-vec accounting below.
            // Inlined add: a live `group_state` borrow into `self.groups`
            // prevents going through `add_value_heap_bytes(&mut self)`.
            // Field-level borrows of `value_heap_bytes`, `reclaim_by_spill`
            // and `consumer_handle` are non-overlapping borrows the borrow
            // checker can split.
            self.value_heap_bytes = self.value_heap_bytes.saturating_add(
                std::mem::size_of::<(u64, u32)>()
                    + std::mem::size_of::<(crate::executor::stream_event::SourceRowId, Arc<str>)>(),
            );
            mirror_charge(
                &self.consumer_handle,
                self.value_heap_bytes,
                self.reclaim_by_spill,
            );
        }

        // 5. BindingArg dispatch hot loop (D1).
        //
        // Lineage path evaluates each binding's argument to a Value
        // first, caches it on the per-group `retract_values`, and then
        // folds it through the accumulator. Caching the Value lets the
        // commit-step `retract_row` walk back exactly the same
        // contribution; the alternative — re-evaluating the binding
        // expression against the original record at retract time —
        // would either need the original record retained (memory cost
        // outpaces this Vec) or be impossible for bindings that close
        // over now-expired Transform locals. The non-lineage strict
        // path keeps the original tight per-binding dispatch.
        let mut delta: usize = 0;
        if lineage_active {
            let mut row_values: Vec<Value> = Vec::with_capacity(self.compiled_bindings.len());
            let mut row_heap_bytes: usize = 0;
            for (arg, acc) in self
                .compiled_bindings
                .iter()
                .zip(group_state.row.iter_mut())
            {
                match arg {
                    CompiledBindingArg::Pair(a, b) => {
                        let va = eval_binding_arg_value(a, record, ctx)?;
                        let vb = eval_binding_arg_value(b, record, ctx)?;
                        // A WeightedAvg binding is reversible, so a
                        // relaxed aggregate retracts it on this path: cache
                        // both operands for `retract_row`'s `sub_weighted`,
                        // and count the heap the add allocates, which the
                        // retraction gives back.
                        row_heap_bytes = row_heap_bytes
                            .saturating_add(va.heap_size())
                            .saturating_add(vb.heap_size());
                        row_values.push(va.clone());
                        row_values.push(vb.clone());
                        delta += acc.add_weighted(&va, &vb);
                    }
                    CompiledBindingArg::Field(idx) => {
                        let v = record
                            .values()
                            .get(*idx as usize)
                            .cloned()
                            .unwrap_or(Value::Null);
                        row_heap_bytes = row_heap_bytes.saturating_add(v.heap_size());
                        delta += acc.add(&v);
                        row_values.push(v);
                    }
                    CompiledBindingArg::Wildcard => {
                        delta += acc.add(&Value::Null);
                        row_values.push(Value::Null);
                    }
                    CompiledBindingArg::Expr(e) => {
                        let v = e.eval(ctx, record)?;
                        row_heap_bytes = row_heap_bytes.saturating_add(v.heap_size());
                        delta += acc.add(&v);
                        row_values.push(v);
                    }
                }
            }
            // Charge the per-row retract-values cache: enum-tag bytes
            // for each Value slot plus recursive heap plus the inner
            // Vec's header.
            let row_charge = std::mem::size_of::<Value>().saturating_mul(row_values.len())
                + row_heap_bytes
                + std::mem::size_of::<Vec<Value>>();
            // Inlined add — same `group_state` split-borrow as the
            // lineage path above.
            self.value_heap_bytes = self.value_heap_bytes.saturating_add(row_charge);
            mirror_charge(
                &self.consumer_handle,
                self.value_heap_bytes,
                self.reclaim_by_spill,
            );
            group_state.retract_values.push(row_values);
        } else {
            for (arg, acc) in self
                .compiled_bindings
                .iter()
                .zip(group_state.row.iter_mut())
            {
                delta += dispatch_binding(arg, acc, record, ctx)?;
            }
        }
        self.add_value_heap_bytes(delta);

        // 7. Two spill triggers. Primary: the table's next group would not
        // fit its share, read from the table's real allocation (its growth
        // counted when the table is full). Decided from the table's state, so
        // a record that ended early after creating its group is caught at the
        // next record. Secondary: value_heap_bytes exceeds 40% of budget
        // (catches Collect accumulators that grow unbounded per group).
        if (self.memory_budget > 0
            && (self
                .groups
                .next_group_exceeds(self.heap_bytes_per_group, self.table_share)
                || self.value_heap_bytes > self.memory_budget * 40 / 100))
            || self.consumer_handle.take_spill_request()
        {
            self.spill()?;
        }

        // 8. RSS backstop — periodic process-wide memory check. Catches
        //    cases where the resident estimate underestimates or Collect
        //    accumulators grow beyond what value_heap_bytes tracks.
        self.records_since_rss_check += 1;
        if self.records_since_rss_check >= 4096 {
            self.records_since_rss_check = 0;
            if self.memory_budget > 0
                && let Some(rss) = crate::pipeline::memory::rss_bytes()
            {
                let backstop = (self.memory_budget as u64) * 85 / 100;
                if rss > backstop {
                    tracing::warn!(
                        transform = %self.transform_name,
                        rss_mb = rss / (1024 * 1024),
                        budget_mb = self.memory_budget / (1024 * 1024),
                        groups = self.groups.len(),
                        "RSS backstop triggered — force-spilling"
                    );
                    self.spill()?;
                }
            }
        }
        Ok(())
    }

    /// Buffer-mode ingest path. Steps 1–4 mirror `add_record` (filter,
    /// row counter, group key, per-group state lookup); steps 5–8
    /// diverge:
    ///
    /// 5. Evaluate every binding's argument into a `Vec<Value>` and
    ///    apply the hard-limit guard before mutating per-group state:
    ///    a single record whose contribution exceeds the entire memory
    ///    budget cannot be held or spilled, so it returns
    ///    `HashAggError::OversizedRow` for the dispatch arm to route by
    ///    error strategy.
    /// 6. Push the per-row values onto `BufferedGroupState.contributions`
    ///    and charge `O(n_bindings × value_size)` into `value_heap_bytes`.
    /// 7. Same dual-threshold spill trigger as fold-mode.
    /// 8. RSS backstop, same shape as fold-mode.
    fn add_record_buffered(
        &mut self,
        record: &Record,
        row_num: crate::executor::stream_event::SourceRowId,
        ctx: &EvalContext,
    ) -> Result<(), HashAggError> {
        // 1. Pre-aggregation filter (same as fold-mode).
        if let Some(filter) = &self.pre_agg_filter
            && filter.eval(ctx, record)? != Value::Bool(true)
        {
            return Ok(());
        }

        // 2. Post-filter row counter.
        self.rows_seen = self.rows_seen.saturating_add(1);

        // 3. Group key extraction (same as fold-mode).
        let mut key: Vec<GroupByKey> = Vec::with_capacity(self.group_by_indices.len());
        for (i, idx) in self.group_by_indices.iter().enumerate() {
            let field_name = self
                .group_by_fields
                .get(i)
                .map(String::as_str)
                .unwrap_or("");
            let val = record
                .values()
                .get(*idx as usize)
                .cloned()
                .unwrap_or(Value::Null);
            match value_to_group_key(&val, field_name, ctx.source_row) {
                Ok(Some(gk)) => key.push(gk),
                Ok(None) => key.push(GroupByKey::Null),
                Err(e) => {
                    return Err(HashAggError::GroupKey {
                        field: field_name.to_string(),
                        row: ctx.source_row,
                        message: e.to_string(),
                    });
                }
            }
        }

        // 4. Look up / insert per-group buffered state. Insertion-order
        //    index stamping mirrors the fold-mode lineage path so the
        //    rollback step can address groups by index without a parallel
        //    HashMap lookup.
        if let Some(retract_key) = self.retract_row_keys.is_some().then(|| key.clone()) {
            let mut retract_charge = 0usize;
            if let Some(idx_map) = self.retract_row_keys.as_mut() {
                let entry = idx_map.entry(row_num).or_insert_with(|| {
                    retract_charge = retract_charge.saturating_add(RETRACT_ROW_KEY_ENTRY_OVERHEAD);
                    Vec::new()
                });
                retract_charge = retract_charge.saturating_add(retract_key_vec_bytes(&retract_key));
                entry.push(retract_key);
            }
            if retract_charge > 0 {
                self.add_value_heap_bytes(retract_charge);
            }
        }
        let next_group_idx = self.buffered_groups.len() as u32;
        let group_state = self.buffered_groups.entry_or_insert_with(key, || {
            let mut state = BufferedGroupState::new();
            state.group_index = next_group_idx;
            state
        });

        if group_state
            .representative_row
            .is_none_or(|representative| row_num < representative)
        {
            group_state.representative_row = Some(row_num);
        }

        // 5. Evaluate each binding's argument and push the row's
        //    per-binding `Vec<Value>` onto `contributions`. `Pair`
        //    bindings (`weighted_avg(value, weight)`) collapse into a
        //    two-Value inner vec so the rollback step can replay the
        //    exact same `(value, weight)` pair through `add_weighted`.
        let source_row = row_num;
        let mut row_values: Vec<Value> = Vec::with_capacity(self.compiled_bindings.len());
        let mut row_heap_bytes: usize = 0;
        for arg in self.compiled_bindings.iter() {
            match arg {
                CompiledBindingArg::Pair(a, b) => {
                    let va = eval_binding_arg_value(a, record, ctx)?;
                    let vb = eval_binding_arg_value(b, record, ctx)?;
                    row_heap_bytes = row_heap_bytes
                        .saturating_add(va.heap_size())
                        .saturating_add(vb.heap_size());
                    // `Pair` bindings widen the row to two slots: the
                    // rollback path replays them through `add_weighted`.
                    row_values.push(va);
                    row_values.push(vb);
                }
                _ => {
                    let v = eval_binding_arg_value(arg, record, ctx)?;
                    row_heap_bytes = row_heap_bytes.saturating_add(v.heap_size());
                    row_values.push(v);
                }
            }
        }
        // Memory cost for this row: enum-tag bytes for every Value slot
        // plus the recursive heap of each Value plus the outer `Vec`'s
        // capacity (one inner Vec per row) plus the per-row
        // `(u64, Arc<str>)` lineage tuple.
        let row_value_count = row_values.len();
        let row_charge = std::mem::size_of::<Value>().saturating_mul(row_value_count)
            + row_heap_bytes
            + std::mem::size_of::<Vec<Value>>()
            + std::mem::size_of::<(crate::executor::stream_event::SourceRowId, Arc<str>)>();
        // Hard-limit guard. A single record whose contributions alone
        // exceed the entire memory budget cannot be held in memory and
        // cannot be salvaged by spilling — the very next add of the same
        // shape would repeat the overflow. Surface a typed error the
        // dispatch arm routes by error strategy (FailFast aborts with E310;
        // Continue routes the offending record to the DLQ) rather than
        // admitting an unaffordable contribution.
        if self.memory_budget > 0 && row_charge > self.memory_budget {
            return Err(HashAggError::OversizedRow {
                row_charge,
                budget: self.memory_budget,
            });
        }
        // Source identity is extracted at ingest so the buffer path's
        // retract walk can scope rewinds per source, matching the
        // lineage path's per-source narrowing semantics.
        let source_name = crate::executor::dispatch::source_name_arc_of(record);
        group_state.contributions.push(row_values);
        group_state.input_rows.push((source_row, source_name));
        self.add_value_heap_bytes(row_charge);

        // 7. Spill trigger — same dual-threshold check as fold-mode, on
        //    the buffered table: `groups` stays empty in buffer mode.
        if (self.memory_budget > 0
            && (self
                .buffered_groups
                .next_group_exceeds(self.heap_bytes_per_group, self.table_share)
                || self.value_heap_bytes > self.memory_budget * 40 / 100))
            || self.consumer_handle.take_spill_request()
        {
            self.spill()?;
        }

        // 8. RSS backstop — same shape as fold-mode.
        self.records_since_rss_check += 1;
        if self.records_since_rss_check >= 4096 {
            self.records_since_rss_check = 0;
            if self.memory_budget > 0
                && let Some(rss) = crate::pipeline::memory::rss_bytes()
            {
                let backstop = (self.memory_budget as u64) * 85 / 100;
                if rss > backstop {
                    tracing::warn!(
                        transform = %self.transform_name,
                        rss_mb = rss / (1024 * 1024),
                        budget_mb = self.memory_budget / (1024 * 1024),
                        groups = self.buffered_groups.len(),
                        "RSS backstop triggered — force-spilling"
                    );
                    self.spill()?;
                }
            }
        }
        Ok(())
    }

    /// Retract one previously-ingested row's contribution to its group.
    ///
    /// Looks up the group containing `input_row_id` via `self.lineage`
    /// (fold-mode) or by linear scan over `BufferedGroupState.input_rows`
    /// (buffer-mode), then walks back the row's contribution:
    ///
    /// * **Lineage / fold path** — for each binding's accumulator in the
    ///   group, calls `acc.sub(&stored_value)` (`sub_weighted` for a
    ///   `weighted_avg` pair) against the corresponding slot in
    ///   `AggregatorGroupState.retract_values`. Reversible-only
    ///   bindings are guaranteed by `set_retraction_flags`.
    /// * **Buffer path** — removes the matching entry from
    ///   `BufferedGroupState.contributions`/`input_rows`. The next
    ///   `finalize` call re-folds the surviving contributions through a
    ///   fresh accumulator row, so `BufferRequired` bindings (`Min` and
    ///   `Max`) recompute byte-identically to a feed-from-scratch over the
    ///   surviving rows.
    ///
    /// Both paths return [`HashAggError::RowNotFound`] when the row id is not
    /// found in any in-memory group; spilled groups cannot be retracted
    /// in-place because the on-disk encoding is finalized accumulator
    /// state. The orchestrator's degrade-fallback surface catches that
    /// case and routes the affected groups through strict-collateral DLQ
    /// per the relaxed-CK fallback contract.
    pub(crate) fn retract_row<R>(&mut self, input_row_id: R) -> Result<(), HashAggError>
    where
        R: Into<crate::executor::stream_event::SourceRowId>,
    {
        let input_row_id = input_row_id.into();
        if !self.spill_files.is_empty() {
            return Err(HashAggError::Spill(format!(
                "retract_row {input_row_id} called on aggregator with spilled groups; \
                 in-place retraction is only available against in-memory state"
            )));
        }

        if self.buffer_mode {
            let mut charges: Vec<usize> = Vec::new();
            let mut retract_release = 0usize;
            if let Some(ref mut idx_map) = self.retract_row_keys {
                let Some(group_keys) = idx_map.remove(&input_row_id) else {
                    return Err(HashAggError::RowNotFound(input_row_id));
                };
                retract_release = retract_keys_entry_bytes(&group_keys);
                for gkey in group_keys {
                    if let Some(state) = self.buffered_groups.get_mut(&gkey)
                        && let Some(charge) = retract_buffered_from_group(state, input_row_id)
                    {
                        charges.push(charge);
                    }
                }
            } else {
                for state in self.buffered_groups.values_mut() {
                    if let Some(charge) = retract_buffered_from_group(state, input_row_id) {
                        charges.push(charge);
                    }
                }
            }
            if retract_release > 0 {
                self.sub_value_heap_bytes(retract_release);
            }
            if charges.is_empty() {
                return Err(HashAggError::RowNotFound(input_row_id));
            }
            for row_charge in charges {
                self.sub_value_heap_bytes(row_charge);
            }
            return Ok(());
        }

        // Lineage path: look up matching group(s) via the retraction index
        // when active (O(1)), or fall back to scanning all groups, and
        // subtract each binding's accumulator using the cached retract Value.
        let bindings = self.factory.compiled().bindings.clone();
        let mut deltas: Vec<(usize, isize)> = Vec::new();
        let mut retract_release = 0usize;
        if let Some(ref mut idx_map) = self.retract_row_keys {
            let Some(group_keys) = idx_map.remove(&input_row_id) else {
                return Err(HashAggError::RowNotFound(input_row_id));
            };
            retract_release = retract_keys_entry_bytes(&group_keys);
            for gkey in group_keys {
                if let Some(state) = self.groups.get_mut(&gkey)
                    && let Some(delta) = retract_lineage_from_group(state, &bindings, input_row_id)
                {
                    deltas.push(delta);
                }
            }
        } else {
            for state in self.groups.values_mut() {
                if let Some(delta) = retract_lineage_from_group(state, &bindings, input_row_id) {
                    deltas.push(delta);
                }
            }
        }
        if retract_release > 0 {
            self.sub_value_heap_bytes(retract_release);
        }
        if deltas.is_empty() {
            return Err(HashAggError::RowNotFound(input_row_id));
        }
        for (removed_row_charge, total_delta) in deltas {
            self.sub_value_heap_bytes(removed_row_charge);
            if total_delta < 0 {
                self.sub_value_heap_bytes((-total_delta) as usize);
            } else {
                self.add_value_heap_bytes(total_delta as usize);
            }
        }
        Ok(())
    }

    /// Drive the aggregator to completion without consuming it. Used by
    /// the relaxed-CK commit path so the orchestrator can call `retract_row`
    /// against the same instance that produced the original output, then
    /// re-finalize and produce updated rows.
    ///
    /// Cannot fold the spill-recovery path through this entry because
    /// `finalize_with_spill` consumes spill files; the relaxed-CK path
    /// rejects retract on a spilled aggregator (see [`Self::retract_row`])
    /// so this routine only runs on in-memory state.
    pub(crate) fn finalize_in_place(
        &mut self,
        ctx: &EvalContext,
        out: &mut Vec<SortRow>,
    ) -> Result<(), HashAggError> {
        // The table finalized in place is kept for retraction and is never
        // spilled again, so it ranks by nothing from here on.
        self.begin_finalize();
        if !self.spill_files.is_empty() {
            return Err(HashAggError::Spill(
                "finalize_in_place called on aggregator with spilled groups".to_string(),
            ));
        }
        // Both arms skip a group whose lineage was fully retracted: under the
        // relaxed-CK protocol every contributing source row can be removed
        // via `retract_row`, leaving the group at its identity element.
        // Emitting that identity row leaks a "phantom" group into the output
        // (e.g. `total=0, n=0`) that the user never produced; skipping aligns
        // with a strict-path baseline that never saw the failing source rows.
        let emitted_before = out.len();
        if self.buffer_mode {
            self.emit_in_key_order(
                self.buffered_groups.len(),
                self.buffered_groups.iter(),
                |key, buffered| {
                    if buffered.input_rows.is_empty() {
                        return Ok(None);
                    }
                    let folded = fold_buffered_state(&self.factory, buffered.clone())?;
                    self.finalized_row(key, &folded, ctx).map(Some)
                },
                out,
            )?;
        } else {
            self.emit_in_key_order(
                self.groups.len(),
                self.groups.iter(),
                |key, state| {
                    if state.input_rows.is_empty() {
                        return Ok(None);
                    }
                    self.finalized_row(key, state, ctx).map(Some)
                },
                out,
            )?;
        }
        // A total over all rows has one row also when no row is left, as in
        // [`Self::finalize`]: its group is not named by any value of the input,
        // so leaving it out would hide the total instead of a phantom. Not when
        // the total itself was rejected: that one is in the dead letters.
        if self.group_by_indices.is_empty() && out.len() == emitted_before && !self.row_rejected {
            let record =
                empty_global_fold_row(&self.factory, &self.output_schema, &self.transform_name)?;
            out.push((
                record,
                crate::executor::stream_event::SourceRowId::synthetic(),
            ));
        }
        Ok(())
    }

    /// Spill the groups resident now to one new run, as the table's own
    /// triggers do, for the owner a reclaim pass elected: the table's charge
    /// falls to 0 and the run is recorded under the node. Writes nothing and
    /// returns `false` when no group is resident (every group is already on
    /// disk, or none was added); returns `true` when it wrote. Blocks on the
    /// spill's I/O; never reserves memory.
    ///
    /// # Errors
    ///
    /// As the table's own spill: a failed write, or E320 past the spill cap.
    pub(crate) fn spill_resident(&mut self) -> Result<bool, HashAggError> {
        if self.groups.is_empty() && self.buffered_groups.is_empty() {
            return Ok(false);
        }
        self.spill()?;
        Ok(true)
    }

    /// Spill the in-memory groups to disk as postcard, optionally LZ4.
    ///
    /// 1. Borrow `self.groups` (fold-mode) or `self.buffered_groups`
    ///    (buffer-mode) until the spill file is committed.
    /// 2. Encode sort keys and sort by memcmp bytes so the k-way merge
    ///    can walk entries in group-key order.
    /// 3. Write each `AggSpillEntry` (sort_key + group_key + state) as a
    ///    length-prefixed postcard record into a temp file — raw or inside
    ///    an LZ4 frame per the resolved `[storage.spill] compress` decision.
    ///    Postcard is a compact binary format with no self-describing
    ///    framing of its own; the explicit length prefix delimits records
    ///    inside the (optionally framed) record stream.
    /// 4. Charge the committed spill file's on-disk byte size against the
    ///    arbitrator's disk-spill accounting; a cap breach returns
    ///    [`HashAggError::SpillCapExceeded`] (E320). Otherwise push the
    ///    `AggSpillFile` onto `self.spill_files`.
    /// 5. Clear the committed groups, lineage, and value-heap tally.
    fn spill(&mut self) -> Result<(), HashAggError> {
        // Keep the authoritative table intact until every write and the
        // final flush succeed. These references do not clone group state.
        let entries: Vec<(_, SpillStateRef<'_>)> = if self.buffer_mode {
            self.buffered_groups
                .iter()
                .map(|(k, s)| (k, SpillStateRef::Buffered(s)))
                .collect()
        } else {
            self.groups
                .iter()
                .map(|(k, s)| (k, SpillStateRef::Folded(s)))
                .collect()
        };

        // 2. Encode and sort the keys (same encoding the streaming merge path
        //    uses).
        let mut keys = GroupKeys::new(self, entries.len());
        for (key, _) in &entries {
            keys.push(key);
        }
        let (key_bytes, prepared) = keys.sorted();

        // 3. Write sorted entries as postcard, raw or LZ4-framed per the
        //    resolved `[storage.spill] compress` decision.
        let mut writer = AggSpillWriter::new(self.spill_dir.as_deref(), self.spill_compress)?;
        for sorted in prepared {
            let (key, state) = &entries[sorted.entry];
            let entry = AggSpillEntryRef {
                sort_key: &key_bytes[sorted.start..sorted.end],
                group_key: key,
                state,
            };
            writer.write_entry(&entry)?;
        }

        let (spill_file, spilled_bytes) = writer.finish()?;
        // Charge the spill file's on-disk size against the arbitrator's
        // per-stage and pipeline-wide totals so `--explain` calibration and
        // the disk-spill cap both see aggregate spill volume. A cap breach is
        // resource exhaustion: surface E320 rather than keep writing. The
        // just-committed file drops here (auto-deleted via `TempPath`) since
        // the run is aborting — mirrors the reshape/cull spill paths.
        if self
            .arbitrator
            .record_spill_bytes(&self.transform_name, spilled_bytes)
        {
            return Err(HashAggError::SpillCapExceeded {
                node: self.transform_name.to_string(),
                cap: self.arbitrator.max_spill_bytes(),
                attempted: spilled_bytes,
                current: self.arbitrator.cumulative_spill_bytes(),
            });
        }
        self.spill_files.push(spill_file);
        drop(entries);
        self.groups.drain().for_each(drop);
        self.buffered_groups.drain().for_each(drop);

        // 5. All per-group value heap bytes are now off-process.
        self.reset_value_heap_bytes();
        // The flat lineage vec mirrored the in-memory groups; once the
        // groups have been drained, the per-group `input_rows` vectors
        // (already serialized inside each `AggSpillEntry.state`) are the
        // canonical lineage shape. The flat representation is rebuilt at
        // finalize time when a downstream caller asks for it.
        if let Some(lin) = self.lineage.as_mut() {
            lin.clear();
        }
        if let Some(idx_map) = self.retract_row_keys.as_mut() {
            // Drop the backing table allocation so capacity is released on spill
            // alongside `reset_value_heap_bytes()`.
            *idx_map = hashbrown::HashMap::new();
        }
        Ok(())
    }

    /// Finish `count` groups in the order given and append their rows to `out`
    /// in ascending key order, as a spilled table's merge does. `finish`
    /// returns no row for a group that owes none.
    ///
    /// The groups are finished where they lie and only their rows are moved:
    /// visiting the groups themselves in key order costs several cache misses
    /// each. When groups fail, `out` gets the rows whose keys come before the
    /// first failing key and that group's error is returned, again as the
    /// merge does.
    fn emit_in_key_order<K: AsRef<[GroupByKey]>, S>(
        &self,
        count: usize,
        groups: impl Iterator<Item = (K, S)>,
        finish: impl Fn(&K, S) -> Result<Option<SortRow>, HashAggError>,
        out: &mut Vec<SortRow>,
    ) -> Result<(), HashAggError> {
        let first = out.len();
        out.reserve(count);
        let mut keys = GroupKeys::new(self, count);
        let mut failure: Option<(Vec<u8>, HashAggError)> = None;
        for (key, state) in groups {
            match finish(&key, state) {
                Ok(None) => {}
                Ok(Some(row)) => {
                    keys.push(key.as_ref());
                    out.push(row);
                }
                Err(error) => {
                    let failing = keys.encode(key.as_ref());
                    if failure.as_ref().is_none_or(|(held, _)| *failing < **held) {
                        failure = Some((failing.to_vec(), error));
                    }
                }
            }
        }
        let held = keys.held_bytes();
        self.consumer_handle.add_bytes(held);
        let (key_bytes, sorted) = keys.sorted();
        // Where each row goes, then follow each cycle of moves once.
        let mut target = vec![0usize; sorted.len()];
        for (position, key) in sorted.iter().enumerate() {
            target[key.entry] = position;
        }
        let rows = &mut out[first..];
        for index in 0..target.len() {
            while target[index] != index {
                let to = target[index];
                rows.swap(index, to);
                target.swap(index, to);
            }
        }
        let result = match failure {
            None => Ok(()),
            Some((failing, error)) => {
                let before =
                    sorted.partition_point(|key| key_bytes[key.start..key.end] < failing[..]);
                out.truncate(first + before);
                Err(error)
            }
        };
        drop((key_bytes, sorted, target));
        self.consumer_handle.sub_bytes(held);
        result
    }

    /// Drive the aggregator to completion. Groups come out in ascending
    /// group-key order, nulls first, on every path.
    ///
    /// Dispatches across three paths (D2, D11 revised, D12, D13):
    ///
    /// 1. **Global-fold empty-input special case** (D12): no rows
    ///    passed the pre-agg filter, no group-by columns, no spill
    ///    files — emit a single defaulted row via the factory
    ///    prototype so SQL-standard global aggregates over empty
    ///    inputs still produce a result.
    /// 2. **In-memory fast path**: no spill files — drain `self.groups`
    ///    and finalize each group through `finalize_group`.
    /// 3. **Spill recovery path**: flush remaining in-memory state as
    ///    one final spill file, then k-way merge every spill file
    ///    through a `LoserTree`, merging `AccumulatorRow` partials at
    ///    each key boundary, and route each finalized group through the
    ///    same `finalize_group` helper so both paths agree byte-for-byte.
    pub fn finalize(
        mut self,
        ctx: &EvalContext,
        out: &mut Vec<SortRow>,
    ) -> Result<(), HashAggError> {
        self.begin_finalize();
        // Global-fold empty-input special case. Delegated to the shared
        // `empty_global_fold_row` helper so the streaming path produces
        // a byte-identical record.
        if self.rows_seen == 0 && self.group_by_indices.is_empty() && self.spill_files.is_empty() {
            let record =
                empty_global_fold_row(&self.factory, &self.output_schema, &self.transform_name)?;
            out.push((
                record,
                crate::executor::stream_event::SourceRowId::synthetic(),
            ));
            return Ok(());
        }

        if self.spill_files.is_empty() {
            if self.buffer_mode {
                // Buffer-mode in-memory fast path: fold each per-group
                // contribution buffer into a fresh accumulator row,
                // then emit through the shared `finalize_group_inner`
                // so the byte-identical guarantee with the fold path
                // holds for the no-retraction baseline.
                let mut groups = std::mem::replace(&mut self.buffered_groups, GroupTable::new());
                self.emit_in_key_order(
                    groups.len(),
                    groups.drain(),
                    |key, buffered| {
                        let state = fold_buffered_state(&self.factory, buffered)?;
                        self.finalized_row(key, &state, ctx).map(Some)
                    },
                    out,
                )
            } else {
                let mut groups = std::mem::replace(&mut self.groups, GroupTable::new());
                self.emit_in_key_order(
                    groups.len(),
                    groups.drain(),
                    |key, state| self.finalized_row(key, &state, ctx).map(Some),
                    out,
                )
            }
        } else {
            self.finalize_with_spill(ctx, out)
        }
    }

    /// One finished group's row and the row identity it is emitted under.
    fn finalized_row(
        &self,
        key: &[GroupByKey],
        state: &AggregatorGroupState,
        ctx: &EvalContext,
    ) -> Result<SortRow, HashAggError> {
        let record = self.finalize_group(key, state, ctx)?;
        let row_num = state
            .representative_row
            .unwrap_or_else(crate::executor::stream_event::SourceRowId::synthetic);
        Ok((record, row_num))
    }

    /// Finalize one group into an output [`Record`]. Thin wrapper that
    /// delegates to the free [`finalize_group_inner`] so the streaming
    /// aggregator can share byte-identical emission logic.
    fn finalize_group(
        &self,
        key: &[GroupByKey],
        state: &AggregatorGroupState,
        _ctx: &EvalContext,
    ) -> Result<Record, HashAggError> {
        finalize_group_inner(
            &self.factory,
            &self.output_schema,
            &self.transform_name,
            key,
            state,
        )
    }

    /// Spill-recovery finalize path. Flushes remaining in-memory state
    /// as a final spill file, then k-way merges every spill file via a
    /// `LoserTree` keyed on the group-by columns.
    ///
    /// Fold-mode: at every group-key boundary, merges `AccumulatorRow`
    /// partials associatively (commutative and associative across spill
    /// files).
    ///
    /// Buffer-mode: at every group-key boundary, concatenates raw
    /// per-row contributions and sidecars; at boundary close, folds the
    /// accumulated contributions into a fresh accumulator row through
    /// `fold_buffered_state` so emission goes through the same
    /// `finalize_group_inner` as fold-mode (byte-identical output for
    /// the no-retraction baseline).
    fn finalize_with_spill(
        mut self,
        ctx: &EvalContext,
        out: &mut Vec<SortRow>,
    ) -> Result<(), HashAggError> {
        if !self.groups.is_empty() || !self.buffered_groups.is_empty() {
            self.spill()?;
        }

        // Open binary readers over every spill file.
        let mut readers: Vec<AggSpillReader> = self
            .spill_files
            .iter()
            .map(|f| f.reader())
            .collect::<Result<Vec<_>, _>>()?;

        // Prime the loser tree with one entry per reader.
        let mut initial: Vec<Option<AggMergeEntry>> = Vec::with_capacity(readers.len());
        for reader in &mut readers {
            initial.push(reader.next_entry()?);
        }
        let mut tree = LoserTree::new(initial);

        // Direct merge loop: detect group boundaries via sort key bytes,
        // merge accumulator rows + sidecars within each boundary, and
        // finalize when the key changes.
        let factory = &self.factory;
        let output_schema = &self.output_schema;
        let transform_name = &self.transform_name;

        let mut current_key: Option<Vec<u8>> = None;
        let mut current_group_key: Option<Vec<GroupByKey>> = None;
        let mut current_state: Option<SpillState> = None;

        while tree.winner().is_some() {
            let stream_idx = tree.winner_index();
            let winner = tree.winner().unwrap();
            let same_group = current_key.as_ref().is_some_and(|k| k == &winner.sort_key);

            if same_group {
                // Merge into current group, branching on the variant.
                // Cross-variant merges are a planner bug — every spill
                // file from a single aggregator carries one variant
                // exclusively because `buffer_mode` is fixed at
                // construction time.
                match (current_state.as_mut().unwrap(), winner.state.clone()) {
                    (SpillState::Folded(cur), SpillState::Folded(src)) => {
                        for (a, b) in cur.row.iter_mut().zip(src.row.iter()) {
                            AccumulatorEnum::merge(a, b);
                        }
                        let mut src_no_row = src;
                        src_no_row.row.clear();
                        merge_group_sidecars(cur, src_no_row);
                    }
                    (SpillState::Buffered(cur), SpillState::Buffered(src)) => {
                        merge_buffered_sidecars(cur, src);
                    }
                    _ => {
                        return Err(HashAggError::Spill(
                            "spill-merge encountered mixed Folded/Buffered partials \
                             for a single group key — every aggregator emits one \
                             variant exclusively"
                                .to_string(),
                        ));
                    }
                }
            } else {
                // Finalize previous group (if any).
                if let (Some(gk), Some(state)) = (current_group_key.take(), current_state.take()) {
                    let folded = match state {
                        SpillState::Folded(s) => s,
                        SpillState::Buffered(b) => fold_buffered_state(factory, b)?,
                    };
                    let record =
                        finalize_group_inner(factory, output_schema, transform_name, &gk, &folded)?;
                    let row_num = folded
                        .representative_row
                        .unwrap_or_else(crate::executor::stream_event::SourceRowId::synthetic);
                    out.push((record, row_num));
                }
                // Start new group from the winner.
                current_key = Some(winner.sort_key.clone());
                current_group_key = Some(winner.group_key.clone());
                current_state = Some(winner.state.clone());
            }

            // Advance the winning stream.
            let next = readers[stream_idx].next_entry()?;
            tree.replace_winner(next);
        }

        // Finalize the last group.
        if let (Some(gk), Some(state)) = (current_group_key.take(), current_state.take()) {
            let folded = match state {
                SpillState::Folded(s) => s,
                SpillState::Buffered(b) => fold_buffered_state(factory, b)?,
            };
            let record =
                finalize_group_inner(factory, output_schema, transform_name, &gk, &folded)?;
            let row_num = folded
                .representative_row
                .unwrap_or_else(crate::executor::stream_event::SourceRowId::synthetic);
            out.push((record, row_num));
        }

        let _ = ctx; // reserved for future per-group eval scope
        Ok(())
    }
}

/// Group keys encoded one after another into one buffer, in the encoding the
/// spill merge orders by.
struct GroupKeys {
    resolved: crate::pipeline::sort_key::ResolvedSortKeys,
    bytes: Vec<u8>,
    keys: Vec<SortedKey>,
    values: Vec<Value>,
    scratch: Vec<u8>,
}

impl GroupKeys {
    fn new(table: &HashAggregator, count: usize) -> Self {
        Self {
            resolved: crate::pipeline::sort_key::ResolvedSortKeys::for_sort_fields(
                &group_by_sort_fields(&table.group_by_fields, &table.spill_schema),
                Some(&table.spill_schema),
            ),
            bytes: Vec::new(),
            keys: Vec::with_capacity(count),
            values: Vec::with_capacity(table.group_by_indices.len()),
            scratch: Vec::new(),
        }
    }

    /// `key`'s encoding, valid until the next call.
    fn encode(&mut self, key: &[GroupByKey]) -> &[u8] {
        // The spill schema opens with the group-by columns, in key order.
        self.values.clear();
        self.values.extend(key.iter().map(GroupByKey::to_value));
        self.resolved
            .encode_columns(&self.values, &mut self.scratch);
        &self.scratch
    }

    fn push(&mut self, key: &[GroupByKey]) {
        self.encode(key);
        let start = self.bytes.len();
        self.bytes.extend_from_slice(&self.scratch);
        self.keys.push(SortedKey {
            prefix: key_prefix(&self.scratch),
            start,
            end: self.bytes.len(),
            entry: self.keys.len(),
        });
    }

    /// What the keys hold, and one index a key for moving their rows.
    fn held_bytes(&self) -> u64 {
        let per_key = std::mem::size_of::<SortedKey>() + std::mem::size_of::<usize>();
        (self.bytes.capacity() + self.keys.capacity() * per_key) as u64
    }

    /// The buffer, and where each key is in it, in ascending key order,
    /// nulls first.
    fn sorted(self) -> (Vec<u8>, Vec<SortedKey>) {
        let Self {
            bytes, mut keys, ..
        } = self;
        keys.sort_unstable_by(|a, b| {
            a.prefix
                .cmp(&b.prefix)
                .then_with(|| bytes[a.start..a.end].cmp(&bytes[b.start..b.end]))
        });
        (bytes, keys)
    }
}

/// One group's encoded key in the buffer [`GroupKeys`] fills.
struct SortedKey {
    /// The key's [`key_prefix`], which settles most comparisons without
    /// reading the buffer.
    prefix: u64,
    start: usize,
    end: usize,
    /// The group's position in the caller's list.
    entry: usize,
}

/// The first eight bytes of `key` as a number that orders as they do. A
/// shorter key is padded with zeros, so equal prefixes decide nothing.
fn key_prefix(key: &[u8]) -> u64 {
    let mut head = [0u8; 8];
    let len = key.len().min(head.len());
    head[..len].copy_from_slice(&key[..len]);
    u64::from_be_bytes(head)
}

/// Mirror a table's `charged` value-heap bytes onto its consumer's handle,
/// and record there what a spill would free now: the same bytes while the
/// table can spill for a reclaim pass (`reclaim_by_spill`), else 0.
fn mirror_charge(
    handle: &crate::pipeline::memory::ConsumerHandle,
    charged: usize,
    reclaim_by_spill: bool,
) {
    let charged = charged as u64;
    handle.set_bytes(charged);
    handle.set_reclaimable(if reclaim_by_spill { charged } else { 0 });
}

/// `MemoryConsumer` wrapper for a `HashAggregator`. Holds an
/// `Arc<ConsumerHandle>` shared with the aggregator: the aggregator
/// updates `handle.bytes` as it admits records and drains on spill;
/// the consumer reads the value when the arbitrator polls. `try_spill`
/// flips the handle's spill-request flag, which the aggregator's hot
/// loop reads at the next batch boundary and reacts to by invoking
/// its existing in-thread spill path.
///
/// `spill_priority = 30`: hash-aggregation spill is the most
/// expensive to drive — sort-by-encoded-key, write every group,
/// rebuild via `LoserTree` k-way merge on finalize. Last-resort
/// victim. `can_back_pressure = false`: an in-flight aggregate has
/// no upstream channel to gate; pausing mid-aggregation would either
/// lose accumulation or require additional buffering with no payoff.
///
/// It ranks by the figure the table records on the handle at every charge
/// change: what spilling its resident groups frees now. That is the table's
/// charge while it can spill, and 0 once a spill wrote its groups, from the
/// moment a finalize takes the table (in place or consuming), and always for
/// a table with no spill directory or kept for retraction (the relaxed-key
/// arm's, which no pass can spill until retraction can read spilled groups).
/// A table on the strict per-document or
/// time-windowed arm is walk-owned state any reclaim pass on the walk can
/// spill while the table is in its arm's cell; the streaming-ingest
/// worker's tables are reached only once lent to the walk, and a pass that
/// elects one before then skips it.
pub struct AggregateConsumer {
    handle: std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
}

impl AggregateConsumer {
    pub fn new(handle: std::sync::Arc<crate::pipeline::memory::ConsumerHandle>) -> Self {
        Self { handle }
    }
}

impl crate::pipeline::memory::MemoryConsumer for AggregateConsumer {
    fn current_usage(&self) -> u64 {
        self.handle.bytes()
    }

    /// What a spill of the table's resident groups frees now, as the table
    /// last recorded it.
    fn reclaimable_bytes(&self) -> u64 {
        self.handle.reclaimable()
    }

    fn peak_charged_bytes(&self) -> Option<u64> {
        Some(self.handle.peak_bytes())
    }

    fn spill_priority(&self) -> i32 {
        30
    }

    fn try_spill(
        &self,
        target_bytes: u64,
    ) -> Result<u64, crate::pipeline::memory::ConsumerSpillError> {
        self.handle.request_spill();
        let bytes = self.handle.bytes();
        if bytes >= target_bytes {
            Ok(bytes)
        } else {
            Err(crate::pipeline::memory::ConsumerSpillError::BelowTarget {
                target: target_bytes,
                freed: bytes,
            })
        }
    }

    fn can_back_pressure(&self) -> bool {
        false
    }
}

/// Finalize one group into an output [`Record`]. Shared by the in-memory
/// fast path, the spill-recovery path, and `StreamingAggregator<AddRaw>`
/// so all three produce byte-identical results.
///
/// 1. Finalize each accumulator in `state.row` into a slot vector.
/// 2. Evaluate every compiled emit residual in an [`AggregateEvalScope`]
///    and populate `values` by output-schema column name.
/// 3. Build the output `Record`.
pub(crate) fn finalize_group_inner(
    factory: &AccumulatorFactory,
    output_schema: &SharedStorage<Schema>,
    transform_name: &str,
    key: &[GroupByKey],
    state: &AggregatorGroupState,
) -> Result<Record, HashAggError> {
    let mut slots: Vec<Value> = Vec::with_capacity(state.row.len());
    for (i, acc) in state.row.iter().enumerate() {
        // The failure names the author's `emit`, which a dead-letter reason
        // and a run error show the author; the binding's own label is engine
        // vocabulary.
        let v = acc.finalize().map_err(|e| HashAggError::Accumulator {
            transform: transform_name.to_string(),
            binding: factory.compiled().author_name_of_binding(i).to_string(),
            source: e,
        })?;
        slots.push(v);
    }

    let scope = AggregateEvalScope { key, slots: &slots };
    let compiled = factory.compiled();
    let mut values: Vec<Value> = vec![Value::Null; output_schema.column_count()];
    // Stamp every group-by column from the group key tuple. The CXL
    // parser blocks `emit $ck.* = ...` so engine-stamped group-by
    // columns (`$ck.<field>` shadow columns) have no covering emit
    // and would otherwise leave the slot at `Value::Null`. User-emit
    // statements still run after this loop and override the slot for
    // any group-by column they cover, so explicit `emit X = X` writes
    // win on collision.
    for (key_idx, gb_name) in compiled.group_by_fields.iter().enumerate() {
        if let Some(out_idx) = output_schema.index(gb_name)
            && let Some(gk) = key.get(key_idx)
        {
            values[out_idx] = gk.to_value();
        }
    }
    for emit in &compiled.emits {
        let v = eval_expr_in_agg_scope(&emit.residual, &scope).map_err(HashAggError::Residual)?;
        if let Some(idx) = output_schema.index(&emit.output_name) {
            values[idx] = v;
        }
    }
    // Stamp the synthetic aggregate-group-index column for relaxed
    // aggregates. Strict aggregates have no such column on their
    // `output_schema` (the schema-widening pass only appends one for
    // relaxed aggregates), so the lookup short-circuits and the strict
    // path pays zero overhead. The CXL parser blocks `emit $ck.* = ...`
    // so no user-emit collides for the slot; the write order is still
    // chosen so any future engine emit cannot overwrite the synthetic
    // value silently.
    let synthetic_ck = format!("$ck.aggregate.{transform_name}");
    if let Some(idx) = output_schema.index(&synthetic_ck) {
        values[idx] = Value::Integer(state.group_index as i64);
    }

    let record = Record::new(output_schema.clone(), values);
    Ok(record)
}

/// Single source of truth for the `Vec<SortField>` configuration used
/// to encode group-by columns for the streaming aggregator and the
/// spill write/read paths.
///
/// Returns one ASC nulls-first `SortField` per group-by column. The
/// schema parameter is currently unused but is plumbed so a future
/// type-aware encoding (e.g. dict/binary) can read column types
/// without changing the call sites.
pub(crate) fn group_by_sort_fields(group_by_fields: &[String], _schema: &Schema) -> Vec<SortField> {
    group_by_fields
        .iter()
        .map(|name| SortField {
            field: name.clone(),
            order: SortOrder::Asc,
            null_order: Some(NullOrder::First),
        })
        .collect()
}

/// Single source of truth for the empty-input global-fold record.
///
/// Both the hash path (`HashAggregator::finalize`) and the streaming
/// path (`StreamingAggregator::flush`) call this to produce one
/// defaulted output record when an empty stream and an empty group-by
/// would otherwise yield zero rows. Mirrors DataFusion's
/// `AggregateStream` empty-input branch.
pub(crate) fn empty_global_fold_row(
    factory: &AccumulatorFactory,
    output_schema: &SharedStorage<Schema>,
    transform_name: &str,
) -> Result<Record, HashAggError> {
    let empty_key: Vec<GroupByKey> = Vec::new();
    let state = AggregatorGroupState::new(factory.create_accumulators());
    finalize_group_inner(factory, output_schema, transform_name, &empty_key, &state)
}

fn retract_buffered_from_group(
    state: &mut BufferedGroupState,
    input_row_id: crate::executor::stream_event::SourceRowId,
) -> Option<usize> {
    let idx = state
        .input_rows
        .iter()
        .position(|(row_id, _)| *row_id == input_row_id)?;
    let removed = state.contributions.remove(idx);
    state.input_rows.remove(idx);
    state.representative_row = state.input_rows.iter().map(|(row_id, _)| *row_id).min();
    let row_charge = std::mem::size_of::<Value>().saturating_mul(removed.len())
        + removed.iter().map(Value::heap_size).sum::<usize>()
        + std::mem::size_of::<Vec<Value>>()
        + std::mem::size_of::<(crate::executor::stream_event::SourceRowId, Arc<str>)>();
    Some(row_charge)
}

fn retract_lineage_from_group(
    state: &mut AggregatorGroupState,
    bindings: &[AggregateBinding],
    input_row_id: crate::executor::stream_event::SourceRowId,
) -> Option<(usize, isize)> {
    let idx = state
        .input_rows
        .iter()
        .position(|(row_id, _)| *row_id == input_row_id)?;
    let values = state.retract_values.remove(idx);
    state.input_rows.remove(idx);
    state.representative_row = state.input_rows.iter().map(|(row_id, _)| *row_id).min();
    let mut value_cursor = 0usize;
    let mut total_delta: isize = 0;
    for (binding, acc) in bindings.iter().zip(state.row.iter_mut()) {
        match &binding.arg {
            BindingArg::Pair(_, _) => {
                let v = values.get(value_cursor).cloned().unwrap_or(Value::Null);
                let w = values.get(value_cursor + 1).cloned().unwrap_or(Value::Null);
                total_delta += acc.sub_weighted(&v, &w);
                value_cursor += 2;
            }
            _ => {
                let v = values.get(value_cursor).cloned().unwrap_or(Value::Null);
                total_delta += acc.sub(&v);
                value_cursor += 1;
            }
        }
    }
    let removed_row_charge = std::mem::size_of::<Value>().saturating_mul(values.len())
        + values.iter().map(Value::heap_size).sum::<usize>()
        + std::mem::size_of::<Vec<Value>>()
        + std::mem::size_of::<(crate::executor::stream_event::SourceRowId, Arc<str>)>();
    Some((removed_row_charge, total_delta))
}

#[cfg(test)]
mod spill_trigger_tests {
    use super::*;
    use cxl::eval::{EvalContext, ProgramEvaluator, StableEvalContext};
    use cxl::parser::Parser;
    use cxl::plan::extract_aggregates;
    use cxl::resolve::pass::resolve_program;
    use cxl::typecheck::Row;
    use cxl::typecheck::pass::{AggregateMode, type_check_with_mode};
    use cxl::typecheck::types::Type;
    use indexmap::IndexMap;

    fn make_schema(cols: &[&str]) -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(
            cols.iter().map(|c| (*c).into()).collect(),
        )))
    }

    fn make_record(schema: &SharedStorage<Schema>, vals: Vec<Value>) -> Record {
        Record::new(schema.clone(), vals)
    }

    /// Compile a CXL aggregate snippet against input_fields, returning a
    /// fully initialized HashAggregator ready for `add_record` calls.
    /// An arbitrator with an unlimited disk-spill cap (`max_spill_bytes`
    /// defaults to `u64::MAX`), so aggregators these builders produce spill
    /// freely without tripping E320. Tests that exercise the cap seed a
    /// finite quota through the full pipeline path instead.
    fn unlimited_test_arbitrator() -> Arc<crate::pipeline::memory::MemoryArbitrator> {
        Arc::new(crate::pipeline::memory::MemoryArbitrator::with_policy(
            0,
            0.8,
            0.70,
            crate::pipeline::memory::MemoryArbitrator::default_policy(),
        ))
    }

    fn build_test_aggregator(
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
        memory_budget: usize,
        spill_dir: Option<std::path::PathBuf>,
    ) -> HashAggregator {
        build_test_aggregator_relaxed(
            input_fields,
            group_by,
            cxl_src,
            memory_budget,
            spill_dir,
            false,
        )
    }

    /// Like `build_test_aggregator` but configures retraction-strategy
    /// flags on the extracted `CompiledAggregate` as if the planner had
    /// classified this aggregate as relaxed (lineage for all-Reversible
    /// bindings, buffer-mode for any BufferRequired binding). Tests
    /// pass `is_relaxed = true` to exercise the retraction paths
    /// directly; the runtime planner makes the same call once it
    /// determines an aggregate's `group_by` omits a correlation-key
    /// field.
    fn build_test_aggregator_relaxed(
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
        memory_budget: usize,
        spill_dir: Option<std::path::PathBuf>,
        is_relaxed: bool,
    ) -> HashAggregator {
        let parsed = Parser::parse(cxl_src);
        assert!(
            parsed.errors.is_empty(),
            "parse errors: {:?}",
            parsed.errors
        );
        let field_names: Vec<&str> = input_fields.iter().map(|(n, _)| *n).collect();
        let resolved =
            resolve_program(parsed.ast, &field_names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<cxl::typecheck::QualifiedField, Type> = input_fields
            .iter()
            .map(|(n, t)| (cxl::typecheck::QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: group_by.iter().map(|s| (*s).to_string()).collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> =
            input_fields.iter().map(|(n, _)| (*n).to_string()).collect();
        let group_by_owned: Vec<String> = group_by.iter().map(|s| (*s).to_string()).collect();
        let mut compiled =
            extract_aggregates(&typed, &group_by_owned, &schema_names).expect("extract_aggregates");
        // Mirror the planner: relaxed aggregates flip exactly one of
        // the two retraction-strategy flags. Tests that want the strict
        // (zero-overhead) path leave `is_relaxed = false` and the
        // constructor sees both flags as `false`.
        compiled.set_retraction_flags(is_relaxed);

        let output_columns: Vec<OwnedKey> = compiled
            .emits
            .iter()
            .map(|e| OwnedKey::from_box(e.output_name.clone()))
            .collect();
        let output_schema = SharedStorage::from_arc(Arc::new(Schema::new(output_columns)));

        let mut spill_cols: Vec<OwnedKey> = group_by_owned
            .iter()
            .map(|s| OwnedKey::from(s.as_str()))
            .collect();
        spill_cols.push("__acc_state".into());
        let spill_schema = SharedStorage::from_arc(Arc::new(Schema::new(spill_cols)));

        let evaluator = ProgramEvaluator::new(Arc::new(typed), false);

        HashAggregator::new(AggregatorConfig {
            compiled: Arc::new(compiled),
            evaluator,
            output_schema,
            spill_schema,
            memory_budget,
            spill_dir: spill_dir.map(Arc::<Path>::from),
            spill_compress: true,
            transform_name: Arc::from("test_agg"),
            consumer_handle: crate::pipeline::memory::ConsumerHandle::new(),
            arbitrator: unlimited_test_arbitrator(),
        })
    }

    fn ctx_for<'a>(stable: &'a StableEvalContext, file: &'a Arc<str>, row: u64) -> EvalContext<'a> {
        EvalContext::test_with_file(stable, file, row)
    }

    // ------------------------------------------------------------------
    // Group-count trigger sanity
    // ------------------------------------------------------------------

    #[test]
    fn group_table_size_counts_the_stored_hash_and_each_groups_heap() {
        let slot = std::mem::size_of::<GroupSlot<AggregatorGroupState>>();
        assert_eq!(
            slot,
            std::mem::size_of::<(Vec<GroupByKey>, AggregatorGroupState)>() + 8,
            "a group's slot holds its key, its state and its 8-byte hash"
        );
        // Grown from empty, the table's real allocation holds a slot, stored
        // hash included, for every group it has room for, whatever the
        // library adds for its control bytes.
        for groups in [1_000i64, 100_000] {
            let mut table: GroupTable<AggregatorGroupState> = GroupTable::new();
            for n in 0..groups {
                let key = value_to_group_key(&Value::Integer(n), "k", 0)
                    .expect("a groupable value")
                    .expect("a non-null key");
                table.entry_or_insert_with(vec![key], || {
                    AggregatorGroupState::new(AccumulatorRow::new())
                });
            }
            assert!(
                table.allocation_bytes() >= table.capacity() * slot,
                "{groups} groups: {} bytes allocated for room for {} slots of {slot} bytes",
                table.allocation_bytes(),
                table.capacity()
            );
        }
        let check = |fields: &[(&str, Type)], group_by: &[&str], cxl_src: &str| {
            let agg = build_test_aggregator(fields, group_by, cxl_src, 512 * 1024 * 1024, None);
            let bindings = agg.factory.compiled().bindings.len();
            let expected = group_by.len() * (std::mem::size_of::<GroupByKey>() + 32)
                + bindings * std::mem::size_of::<AccumulatorEnum>();
            assert_eq!(
                agg.heap_bytes_per_group,
                expected,
                "{} group-by fields: each group's heap is its key fields and its accumulators",
                group_by.len()
            );
        };
        check(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit n = count(*)\nemit total = sum(v)",
        );
        check(
            &[
                ("a", Type::String),
                ("b", Type::Int),
                ("c", Type::String),
                ("v", Type::Int),
            ],
            &["a", "b", "c"],
            "emit a = a\nemit b = b\nemit c = c\nemit n = count(*)\nemit total = sum(v)",
        );
    }

    #[test]
    fn estimated_memory_includes_fixed_state_for_count_groups() {
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            0,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");

        for (row, key) in ["a", "b", "c"].into_iter().enumerate() {
            let record = make_record(&input, vec![Value::String(key.into())]);
            agg.add_record(&record, row as u64, &ctx_for(&stable, &file, row as u64))
                .expect("count group admission");
        }

        assert_eq!(agg.groups.len(), 3);
        assert_eq!(
            agg.value_heap_bytes(),
            0,
            "count(*) has no variable accumulator heap"
        );
        assert_eq!(
            agg.estimated_memory_bytes(),
            (agg.groups.allocation_bytes() + agg.groups.len() * agg.heap_bytes_per_group) as u64,
            "fixed hash, key, and accumulator state must remain budget-visible"
        );

        let mut collect = build_test_aggregator(
            &[("k", Type::String), ("v", Type::String)],
            &["k"],
            "emit k = k\nemit vals = collect(v)",
            0,
            None,
        );
        let collect_schema = make_schema(&["k", "v"]);
        for row in 0..2 {
            let record = make_record(
                &collect_schema,
                vec![
                    Value::String("one-group".into()),
                    Value::String(format!("payload-{row}").into()),
                ],
            );
            collect
                .add_record(&record, row, &ctx_for(&stable, &file, row))
                .expect("collect admission");
        }
        assert!(collect.value_heap_bytes() > 0);
        assert_eq!(
            collect.estimated_memory_bytes(),
            (collect.groups.allocation_bytes()
                + collect.groups.len() * collect.heap_bytes_per_group
                + collect.value_heap_bytes()) as u64,
            "variable accumulator heap must be included exactly once"
        );
    }

    // ------------------------------------------------------------------
    // The group table's counted size
    // ------------------------------------------------------------------

    /// One group-by field with `count(*)` and `sum(v)`.
    fn one_field_aggregator(budget: usize, spill_dir: Option<PathBuf>) -> HashAggregator {
        build_test_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit n = count(*)\nemit total = sum(v)",
            budget,
            spill_dir,
        )
    }

    /// Three group-by fields with the same two aggregates.
    fn three_field_aggregator(budget: usize, spill_dir: Option<PathBuf>) -> HashAggregator {
        build_test_aggregator(
            &[
                ("a", Type::String),
                ("b", Type::Int),
                ("c", Type::String),
                ("v", Type::Int),
            ],
            &["a", "b", "c"],
            "emit a = a\nemit b = b\nemit c = c\nemit n = count(*)\nemit total = sum(v)",
            budget,
            spill_dir,
        )
    }

    /// One group-by field whose relaxed `min` keeps every contribution, so
    /// its groups live in the buffer-mode table.
    fn buffer_mode_aggregator(budget: usize, spill_dir: Option<PathBuf>) -> HashAggregator {
        let agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)\nemit lo = min(v)",
            budget,
            spill_dir,
            true,
        );
        assert!(agg.buffer_mode, "a relaxed min selects buffer mode");
        agg
    }

    fn heap_of(agg: &HashAggregator) -> usize {
        heap_bytes_per_group(&agg.factory, agg.group_by_indices.len())
    }

    /// One documented aggregate shape: its name, its aggregator, and the
    /// record that carries its `i`-th distinct group.
    type Shape = (&'static str, HashAggregator, fn(u64) -> Record);

    /// A `k` key with `v` and `w` values, the input of the one-field shapes.
    fn one_field_record(i: u64) -> Record {
        make_record(
            &make_schema(&["k", "v", "w"]),
            vec![
                Value::String(format!("key_{i}").into()),
                Value::Integer(1),
                Value::Integer(2),
            ],
        )
    }

    /// A `k` key with a `v` value, the input of the buffer-mode fixture.
    fn key_value_record(i: u64) -> Record {
        make_record(
            &make_schema(&["k", "v"]),
            vec![Value::String(format!("key_{i}").into()), Value::Integer(1)],
        )
    }

    fn three_field_record(i: u64) -> Record {
        make_record(
            &make_schema(&["a", "b", "c", "v"]),
            vec![
                Value::String(format!("a_{i}").into()),
                Value::Integer(i as i64),
                Value::String("c".into()),
                Value::Integer(1),
            ],
        )
    }

    /// The shapes the memory docs give spill points for: one group-by field
    /// with `count(*)` and `sum`, three fields with the same two, buffer mode
    /// with one field, `count(*)` alone, and one field with four and with eight
    /// aggregates. Each spills into `spill_dir`.
    fn documented_shapes(budget: usize, spill_dir: &std::path::Path) -> Vec<Shape> {
        let one_field = |cxl_src: &str, bindings: usize| {
            let agg = build_test_aggregator(
                &[("k", Type::String), ("v", Type::Int), ("w", Type::Int)],
                &["k"],
                cxl_src,
                budget,
                Some(spill_dir.to_path_buf()),
            );
            assert_eq!(agg.factory.compiled().bindings.len(), bindings, "{cxl_src}");
            agg
        };
        vec![
            (
                "one field, count+sum",
                one_field_aggregator(budget, Some(spill_dir.to_path_buf())),
                key_value_record,
            ),
            (
                "three fields, count+sum",
                three_field_aggregator(budget, Some(spill_dir.to_path_buf())),
                three_field_record,
            ),
            (
                "buffer mode, one field, sum+min",
                buffer_mode_aggregator(budget, Some(spill_dir.to_path_buf())),
                key_value_record,
            ),
            (
                "one field, count(*)",
                one_field("emit k = k\nemit n = count(*)", 1),
                one_field_record,
            ),
            (
                "one field, 4 bindings",
                one_field(
                    "emit k = k\nemit n = count(*)\nemit total = sum(v)\nemit lo = min(v)\n\
                     emit hi = max(v)",
                    4,
                ),
                one_field_record,
            ),
            (
                "one field, 8 bindings",
                one_field(
                    "emit k = k\nemit n = count(*)\nemit sv = sum(v)\nemit sw = sum(w)\n\
                     emit lv = min(v)\nemit lw = min(w)\nemit hv = max(v)\nemit hw = max(w)\n\
                     emit av = avg(v)",
                    8,
                ),
                one_field_record,
            ),
        ]
    }

    /// The allocation, capacity and group count of the table `agg`'s mode
    /// fills.
    fn table_figures(agg: &HashAggregator) -> (usize, usize, usize) {
        if agg.buffer_mode {
            let table = &agg.buffered_groups;
            (table.allocation_bytes(), table.capacity(), table.len())
        } else {
            (
                agg.groups.allocation_bytes(),
                agg.groups.capacity(),
                agg.groups.len(),
            )
        }
    }

    /// Add `record` to `agg` with the periodic RSS check held back. The test
    /// process holds far more than 85% of these budgets, so that check would
    /// spill every 4,096 records; holding it back leaves the group-count
    /// checks as the only trigger these tests observe.
    fn add_without_rss_check(agg: &mut HashAggregator, record: &Record, row: u64) {
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        agg.records_since_rss_check = 0;
        agg.add_record(record, row, &ctx_for(&stable, &file, row))
            .expect("add_record");
    }

    /// Filled as the operator fills it, every documented shape's table stays
    /// within its share at every insert: each growth holds the array it grows
    /// from beside the new one with the heap of every group then held, and
    /// each resident table holds its groups' heap. At each spill, the next
    /// group would not have fitted: a full table's growth, counted as the old
    /// array plus a new one twice its size, or a table with room's next
    /// resident size, exceeds the share.
    #[test]
    fn the_group_table_and_its_growth_peak_stay_within_the_share() {
        for budget in [64 * 1024, 1024 * 1024, 16 * 1024 * 1024] {
            let share = budget * 60 / 100;
            let tmp = tempfile::tempdir().expect("tempdir");
            for (shape, mut agg, record_of) in documented_shapes(budget, tmp.path()) {
                let heap = heap_of(&agg);
                let mut growths = 0;
                let mut row = 0u64;
                while agg.spill_files().len() < 2 {
                    let (before, _, len) = table_figures(&agg);
                    // Every key is new, so the insert holds one group more
                    // until a spill it triggers drains them.
                    let held = len + 1;
                    let spills = agg.spill_files().len();
                    add_without_rss_check(&mut agg, &record_of(row), row);
                    row += 1;
                    // A spill drains the table and keeps its array, so these
                    // are the figures the insert left.
                    let (after, capacity, _) = table_figures(&agg);
                    if after != before {
                        growths += 1;
                        let peak = before + after + held * heap;
                        assert!(
                            peak <= share,
                            "{shape} at {budget}: growing from {before} to {after} bytes at \
                             {held} groups peaks at {peak} bytes, over the {share}-byte share"
                        );
                    }
                    let resident = after + held * heap;
                    assert!(
                        resident <= share,
                        "{shape} at {budget}: {held} groups in {after} bytes hold {resident} \
                         bytes, over the {share}-byte share"
                    );
                    if agg.spill_files().len() > spills {
                        let tables = if held == capacity { 3 * after } else { after };
                        let next = tables + (held + 1) * heap;
                        assert!(
                            next > share,
                            "{shape} at {budget}: spilled at {held} groups, but the next group's \
                             {next} bytes fit the {share}-byte share"
                        );
                    }
                }
                assert!(
                    growths > 0,
                    "{shape} at {budget}: the table grew while it filled"
                );
            }
        }
    }

    #[test]
    fn estimated_memory_bytes_counts_the_allocated_table() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            0,
            Some(tmp.path().to_path_buf()),
        );
        let heap = heap_of(&agg);
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let mut sizes = Vec::new();
        for i in 0..40u64 {
            let record = make_record(&input, vec![Value::String(format!("key_{i}").into())]);
            agg.add_record(&record, i, &ctx_for(&stable, &file, i))
                .expect("count group admission");
            let allocated = agg.groups.allocation_bytes();
            if sizes.last() != Some(&allocated) {
                sizes.push(allocated);
            }
            assert_eq!(
                agg.estimated_memory_bytes(),
                (allocated + agg.groups.len() * heap + agg.value_heap_bytes()) as u64,
                "{} groups: the estimate is the allocated table plus the per-group heap",
                agg.groups.len()
            );
        }
        assert_eq!(
            sizes.len(),
            5,
            "40 groups grow the table through 4, 8, 16, 32 and 64 buckets: {sizes:?}"
        );

        agg.spill().expect("spill");
        assert!(agg.groups.is_empty());
        let retained = agg.groups.allocation_bytes();
        assert!(retained > 0, "a drained table keeps its array");
        assert_eq!(
            agg.estimated_memory_bytes(),
            (retained + agg.value_heap_bytes()) as u64,
            "a drained table still counts the array it keeps"
        );
    }

    /// Buffer mode fills its own table, whose slot differs in size from the
    /// fold table's, and the checks read that table: filled through
    /// `add_record`, it stays within its share, and at its spill its next
    /// group would not have fitted, while the fold table never allocates.
    #[test]
    fn buffer_mode_checks_its_own_table() {
        for budget in [64 * 1024, 1024 * 1024, 16 * 1024 * 1024] {
            let share = budget * 60 / 100;
            let tmp = tempfile::tempdir().expect("tempdir");
            let mut agg = buffer_mode_aggregator(budget, Some(tmp.path().to_path_buf()));
            let heap = heap_of(&agg);
            let mut row = 0u64;
            while agg.spill_files().is_empty() {
                let held = agg.buffered_groups.len() + 1;
                add_without_rss_check(&mut agg, &key_value_record(row), row);
                row += 1;
                let (allocation, capacity) = (
                    agg.buffered_groups.allocation_bytes(),
                    agg.buffered_groups.capacity(),
                );
                assert!(
                    allocation + held * heap <= share,
                    "at {budget}: {held} buffered groups in {allocation} bytes exceed the \
                     {share}-byte share"
                );
                if !agg.spill_files().is_empty() {
                    let arrays = if held == capacity {
                        3 * allocation
                    } else {
                        allocation
                    };
                    assert!(
                        arrays + (held + 1) * heap > share,
                        "at {budget}: spilled at {held} buffered groups, but the next group \
                         fits the {share}-byte share"
                    );
                }
            }
            assert_eq!(
                agg.groups.allocation_bytes(),
                0,
                "at {budget}: the fold table stays unallocated in buffer mode"
            );
        }
    }

    // ------------------------------------------------------------------
    // Spill trigger fires on group count
    // ------------------------------------------------------------------

    #[test]
    fn test_spill_fires_when_unique_keys_outgrow_a_tiny_budget() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            10_000, // 10KB budget — tiny
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..500u64 {
            let r = make_record(&input, vec![Value::String(format!("key_{i}").into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i))
                .expect("add_record");
        }
        assert!(
            !agg.spill_files().is_empty(),
            "tiny budget + many unique keys must trigger at least one spill"
        );
    }

    // ------------------------------------------------------------------
    // No spill within generous budget
    // ------------------------------------------------------------------

    #[test]
    fn test_no_spill_within_budget() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            10_000_000, // 10MB — plenty for 10 groups
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..10u64 {
            let r = make_record(&input, vec![Value::String(format!("key_{i}").into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            agg.spill_files().is_empty(),
            "generous budget + few keys should not trigger spill"
        );
    }

    // ------------------------------------------------------------------
    // Spill-merge correctness: 4 keys × 16 records
    // ------------------------------------------------------------------

    #[test]
    fn test_spill_merge_correctness() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            1024,
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let keys = ["a", "b", "c", "d"];
        for i in 0..64u64 {
            let k = keys[(i as usize) % keys.len()];
            let r = make_record(&input, vec![Value::String(k.into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            !agg.spill_files().is_empty(),
            "expected at least one spill under tiny budget"
        );

        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out).expect("finalize after spill");
        assert_eq!(out.len(), 4, "four distinct groups after spill-merge");
        for (rec, _row_num) in &out {
            assert_eq!(
                rec.values()[1],
                Value::Integer(16),
                "per-group count(*) preserved through spill merge"
            );
        }
    }

    // ------------------------------------------------------------------
    // Multi-spill merge: 8 keys × 32 records, >= 2 spill files
    // ------------------------------------------------------------------

    #[test]
    fn test_multi_spill_merge() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            512,
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let keys = ["a", "b", "c", "d", "e", "f", "g", "h"];
        for i in 0..256u64 {
            let k = keys[(i as usize) % keys.len()];
            let r = make_record(&input, vec![Value::String(k.into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            agg.spill_files().len() >= 2,
            "expected multiple spill files, got {}",
            agg.spill_files().len()
        );

        let ctx = ctx_for(&stable, &file, 0);
        let mut out: Vec<SortRow> = Vec::new();
        agg.finalize(&ctx, &mut out)
            .expect("multi-spill finalize merges correctly");
        assert_eq!(out.len(), 8, "eight distinct groups after k-way merge");
        for (rec, _) in &out {
            assert_eq!(
                rec.values()[1],
                Value::Integer(32),
                "32 records per group survive multi-round merge"
            );
        }
    }

    // ------------------------------------------------------------------
    // Spilled group keys, read by position
    // ------------------------------------------------------------------

    /// Every group the spill drains is encoded from a record behind the
    /// spill schema's one handle, so its key fields are read by position,
    /// and the spilled run finalizes to the groups an ample budget holds.
    #[test]
    fn an_aggregate_spill_encodes_every_group_key_by_position() {
        use crate::pipeline::sort_key::fast_path_probe;

        let input = make_schema(&["a", "b", "v"]);
        let fields = [("a", Type::String), ("b", Type::Int), ("v", Type::Int)];
        let cxl_src = "emit a = a\nemit b = b\nemit n = count(*)\nemit total = sum(v)";
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let feed = |agg: &mut HashAggregator| {
            for i in 0..600u64 {
                let record = make_record(
                    &input,
                    vec![
                        Value::String(format!("key_{}", i % 150).into()),
                        Value::Integer((i % 3) as i64),
                        Value::Integer(i as i64),
                    ],
                );
                agg.add_record(&record, i, &ctx_for(&stable, &file, i))
                    .expect("add_record");
            }
        };
        let finalized = |agg: HashAggregator| {
            let mut out: Vec<SortRow> = Vec::new();
            agg.finalize(&ctx_for(&stable, &file, 0), &mut out)
                .expect("finalize");
            let mut groups: Vec<String> = out
                .iter()
                .map(|(record, _)| format!("{:?}", record.values()))
                .collect();
            groups.sort();
            groups
        };

        let tmp = tempfile::tempdir().expect("tempdir");
        let installed = fast_path_probe::install();
        let mut spilled =
            build_test_aggregator(&fields, &["a", "b"], cxl_src, 4096, Some(tmp.path().into()));
        feed(&mut spilled);
        assert!(
            spilled.spill_files().len() >= 2,
            "the tiny budget spills at least twice, got {}",
            spilled.spill_files().len()
        );
        let probe = installed.probe();
        assert_eq!(
            probe.reads_by_name(),
            0,
            "no spilled key field is read by name"
        );
        assert!(
            probe.reads_by_position() > 0,
            "the spill reads its key fields by position"
        );
        drop(installed);
        let spilled = finalized(spilled);

        let mut ample = build_test_aggregator(&fields, &["a", "b"], cxl_src, 0, None);
        feed(&mut ample);
        let ample = finalized(ample);
        assert_eq!(ample.len(), 150, "150 distinct keys");
        assert_eq!(spilled, ample, "spilling changes no group");
    }

    /// Groups come out in key order, nulls first, and in the same order
    /// whether they stayed in memory, spilled, or were finalized in place.
    #[test]
    fn groups_come_out_in_key_order_with_or_without_a_spill() {
        let input = make_schema(&["a", "b", "v"]);
        let fields = [("a", Type::String), ("b", Type::Int), ("v", Type::Int)];
        let cxl_src = "emit a = a\nemit b = b\nemit n = count(*)\nemit total = sum(v)";
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let feed = |agg: &mut HashAggregator| {
            for i in 0..900u64 {
                // Visit the keys in a scattered order.
                let k = i * 7919 % 300;
                let a = match k % 10 {
                    0 => Value::Null,
                    tens => Value::String(format!("k{tens}").into()),
                };
                let b = Value::Integer((k / 10) as i64 - 15);
                let record = make_record(&input, vec![a, b, Value::Integer(i as i64)]);
                agg.add_record(&record, i, &ctx_for(&stable, &file, i))
                    .expect("add_record");
            }
        };
        let rows = |out: Vec<SortRow>| -> Vec<Vec<Value>> {
            out.iter().map(|(r, _)| r.values().to_vec()).collect()
        };
        let ctx = ctx_for(&stable, &file, 0);

        let mut ample = build_test_aggregator(&fields, &["a", "b"], cxl_src, 0, None);
        feed(&mut ample);
        let handle = Arc::clone(ample.consumer_handle());
        let charged = handle.bytes();
        let mut out = Vec::new();
        ample.finalize(&ctx, &mut out).expect("finalize in memory");
        assert_eq!(handle.bytes(), charged, "the order's charge is returned");
        assert!(handle.peak_bytes() > charged, "the order is charged");
        let in_memory = rows(out);
        assert_eq!(in_memory.len(), 300);
        let key = |row: &Vec<Value>| {
            let text = match &row[0] {
                Value::Null => None,
                Value::String(text) => Some(text.to_string()),
                other => panic!("unexpected key {other:?}"),
            };
            let Value::Integer(number) = row[1] else {
                panic!("unexpected key {:?}", row[1]);
            };
            (text, number)
        };
        assert!(
            in_memory.is_sorted_by_key(key),
            "ascending by each key in turn, nulls first"
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let mut spilled =
            build_test_aggregator(&fields, &["a", "b"], cxl_src, 4096, Some(tmp.path().into()));
        feed(&mut spilled);
        assert!(spilled.spill_files().len() >= 2, "the tiny budget spills");
        let mut out = Vec::new();
        spilled.finalize(&ctx, &mut out).expect("finalize spilled");
        assert_eq!(rows(out), in_memory);

        // A relaxed `min` keeps each group's rows; a relaxed `sum` folds them.
        let keys = |rows: &[Vec<Value>]| -> Vec<Vec<Value>> {
            rows.iter().map(|row| row[..2].to_vec()).collect()
        };
        for (fold, buffers) in [("sum(v)", false), ("min(v)", true)] {
            let program = format!("emit a = a\nemit b = b\nemit out = {fold}");
            let relaxed =
                || build_test_aggregator_relaxed(&fields, &["a", "b"], &program, 0, None, true);
            let mut kept = relaxed();
            assert_eq!(kept.buffer_mode, buffers, "{fold}");
            feed(&mut kept);
            let mut out = Vec::new();
            kept.finalize_in_place(&ctx, &mut out)
                .expect("finalize in place");
            assert_eq!(keys(&rows(out)), keys(&in_memory), "{fold} in place");

            let mut consumed = relaxed();
            feed(&mut consumed);
            let mut out = Vec::new();
            consumed.finalize(&ctx, &mut out).expect("finalize");
            assert_eq!(keys(&rows(out)), keys(&in_memory), "{fold}");
        }
    }

    /// When groups fail to finish, the rows kept are the ones whose keys come
    /// before the first failing key, whether or not the table spilled.
    #[test]
    fn a_failing_group_keeps_the_same_rows_with_or_without_a_spill() {
        let input = make_schema(&["k", "v"]);
        let fields = [("k", Type::String), ("v", Type::Int)];
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let kept = |budget: usize, spill_dir: Option<PathBuf>| {
            let spills = spill_dir.is_some();
            let mut agg = build_test_aggregator(
                &fields,
                &["k"],
                "emit k = k\nemit total = sum(v)",
                budget,
                spill_dir,
            );
            for i in 0..400u64 {
                let k = i * 77 % 200;
                // Groups 130 and 60 add up past the largest integer.
                let v = if k == 130 || k == 60 { i64::MAX } else { 1 };
                let record = make_record(
                    &input,
                    vec![Value::String(format!("k{k:03}").into()), Value::Integer(v)],
                );
                agg.add_record(&record, i, &ctx_for(&stable, &file, i))
                    .expect("add_record");
            }
            assert_eq!(!agg.spill_files().is_empty(), spills);
            let mut out = Vec::new();
            let failed = agg.finalize(&ctx_for(&stable, &file, 0), &mut out);
            assert!(
                matches!(failed, Err(HashAggError::Accumulator { .. })),
                "the overflow is reported, got {failed:?}"
            );
            out.iter()
                .map(|(record, _)| format!("{:?}", record.values()))
                .collect::<Vec<_>>()
        };
        let in_memory = kept(0, None);
        assert_eq!(in_memory.len(), 60, "k000 to k059");
        assert!(in_memory[59].contains("k059"));
        let tmp = tempfile::tempdir().expect("tempdir");
        assert_eq!(kept(4096, Some(tmp.path().into())), in_memory);
    }

    // ------------------------------------------------------------------
    // RSS backstop fires exclusively — neither the group-count nor
    // value-heap thresholds are reachable under the configured budget
    // and workload, so the only path that can spill is the RSS check.
    // ------------------------------------------------------------------

    #[test]
    fn test_rss_backstop_fires_exclusively() {
        if crate::pipeline::memory::rss_bytes().is_none() {
            return; // Skip on unsupported platforms
        }
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        // 1 MB budget:
        //   - the group table's checks do not fire for the 10 unique keys
        //     below (checked on a twin aggregator first), so the primary
        //     group-count threshold cannot fire.
        //   - value_heap_bytes stays ~0 (count(*) is i64-per-group),
        //     so the 40% value-heap threshold cannot fire.
        //   - RSS of any real test process is tens of MB >> 85% of 1 MB,
        //     so the RSS backstop is the only path that can spill.
        const BUDGET: usize = 1024 * 1024;
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            BUDGET,
            Some(tmp.path().to_path_buf()),
        );
        // Precondition assertions make the test self-documenting about
        // which branch it claims to exercise.
        let twin_dir = tempfile::tempdir().expect("tempdir");
        let mut twin = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            BUDGET,
            Some(twin_dir.path().to_path_buf()),
        );
        for i in 0..10u64 {
            let r = make_record(&input, vec![Value::String(format!("k{i}").into())]);
            add_without_rss_check(&mut twin, &r, i);
        }
        assert!(
            twin.spill_files().is_empty(),
            "precondition: the group table's checks must not fire for the 10-key \
             workload (otherwise the primary group-count threshold fires and this \
             test is not exercising the RSS backstop)"
        );

        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // Feed > 4096 records across only 10 unique keys so the group-count
        // primary threshold stays inert (groups.len() plateaus at 10).
        for i in 0..5_000u64 {
            let key = format!("k{}", i % 10);
            let r = make_record(&input, vec![Value::String(key.into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i))
                .expect("add_record");
        }
        assert!(
            agg.value_heap_bytes() < BUDGET * 40 / 100,
            "precondition: value_heap_bytes={} must stay under 40% of budget \
             (otherwise the secondary value-heap threshold fires and this \
             test is not exercising the RSS backstop)",
            agg.value_heap_bytes()
        );
        assert!(
            !agg.spill_files().is_empty(),
            "RSS backstop should spill when process RSS exceeds 85% of a 1 MB budget"
        );
    }

    // ------------------------------------------------------------------
    // Lineage path: allocation gate, recording correctness, spill round
    // trip. The runtime retract path that consumes lineage is not yet
    // wired; these tests pin the observable shape that retract will
    // depend on (which rows mapped to which groups, byte-exact across
    // a spill round trip).
    // ------------------------------------------------------------------

    #[test]
    fn test_lineage_disabled_is_none() {
        // Strict mode (the default): `requires_lineage` stays `false`,
        // the `lineage` field is `None`, and a few records leave the
        // accumulator with the same memory shape it had before this
        // commit landed.
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            10_000_000,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..5u64 {
            let r = make_record(&input, vec![Value::String(format!("k{}", i % 2).into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            agg.lineage.is_none(),
            "strict aggregates must not allocate the lineage map"
        );
        for state in agg.groups().values() {
            assert!(
                state.input_rows.is_empty(),
                "strict aggregates must not populate per-group input_rows"
            );
        }
    }

    #[test]
    fn test_lineage_recording_pairs_rows_with_groups() {
        // 5 records across 2 groups (alternating); flat lineage must
        // record every row, and the two groups' indices must be
        // distinct. The actual u32 values for `group_index` are an
        // implementation detail (insertion order); the test asserts
        // structural invariants that the retract path will rely on.
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            10_000_000,
            None,
            true,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let keys = ["a", "b", "a", "b", "a"];
        for (i, k) in keys.iter().enumerate() {
            let r = make_record(&input, vec![Value::String((*k).into())]);
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let lineage = agg.lineage.as_ref().expect("lineage allocated");
        assert_eq!(lineage.len(), 5, "every record must produce one entry");
        // Row numbers must be the input order 0..5.
        let rows: Vec<u64> = lineage.iter().map(|(r, _)| r.ordinal()).collect();
        assert_eq!(rows, vec![0, 1, 2, 3, 4]);
        // Two distinct group indices, alternating with the input keys.
        let g0 = lineage[0].1;
        let g1 = lineage[1].1;
        assert_ne!(
            g0, g1,
            "two distinct keys must yield two distinct group indices"
        );
        assert_eq!(lineage[2].1, g0, "key 'a' must route to its first group");
        assert_eq!(lineage[3].1, g1, "key 'b' must route to its first group");
        assert_eq!(lineage[4].1, g0, "key 'a' must route to its first group");

        // Per-group input_rows mirror the flat lineage partition.
        let groups = agg.groups();
        assert_eq!(groups.len(), 2);
        let mut input_row_lists: Vec<Vec<u64>> = groups
            .values()
            .map(|s| s.input_rows.iter().map(|(r, _)| r.ordinal()).collect())
            .collect();
        input_row_lists.sort();
        assert_eq!(input_row_lists, vec![vec![0, 2, 4], vec![1, 3]]);
    }

    #[test]
    fn test_lineage_round_trips_through_spill() {
        // Force at least one spill, then finalize. The spill clears the
        // flat lineage vec but the per-group `input_rows` ride along
        // with each `AggSpillEntry` and survive the merge — both as
        // `merge_group_sidecars` concatenations across spill files and
        // as the original lists for groups that never had to merge.
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            1024,
            Some(tmp.path().to_path_buf()),
            true,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let keys = ["a", "b", "c", "d"];
        for i in 0..32u64 {
            let k = keys[(i as usize) % keys.len()];
            let r = make_record(&input, vec![Value::String(k.into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            !agg.spill_files().is_empty(),
            "tiny budget must trigger at least one spill"
        );

        // Walk every spill file's entries directly, verifying that
        // `input_rows` round-trips byte-for-byte through postcard+LZ4.
        let mut by_key: std::collections::HashMap<String, Vec<u64>> =
            std::collections::HashMap::new();
        for f in agg.spill_files() {
            let mut reader = f.reader().expect("open spill reader");
            while let Some(entry) = reader.next_entry().expect("read entry") {
                let key_str = match &entry.group_key[0] {
                    GroupByKey::Str(s) => s.to_string(),
                    other => panic!("unexpected group key shape: {other:?}"),
                };
                let folded = match &entry.state {
                    SpillState::Folded(s) => s,
                    SpillState::Buffered(_) => panic!(
                        "lineage path must produce SpillState::Folded entries; \
                         buffer-mode is the complementary retraction strategy"
                    ),
                };
                by_key
                    .entry(key_str)
                    .or_default()
                    .extend(folded.input_rows.iter().map(|(r, _)| r.ordinal()));
            }
        }
        // Drain in-memory groups too — anything spill missed.
        for (k, state) in agg.groups() {
            let key_str = match &k[0] {
                GroupByKey::Str(s) => s.to_string(),
                other => panic!("unexpected group key shape: {other:?}"),
            };
            by_key
                .entry(key_str)
                .or_default()
                .extend(state.input_rows.iter().map(|(r, _)| r.ordinal()));
        }

        for (k, mut rows) in by_key.into_iter() {
            rows.sort();
            // Recover the expected row indices for this key from the
            // input pattern: positions where `keys[i % 4] == k`.
            let key_idx = keys.iter().position(|kk| *kk == k).expect("known key");
            let expected: Vec<u64> = (0..32u64)
                .filter(|i| (*i as usize) % 4 == key_idx)
                .collect();
            assert_eq!(
                rows, expected,
                "lineage for key {k:?} must survive spill round-trip exactly"
            );
        }
    }

    // ------------------------------------------------------------------
    // Buffer-mode aggregator path
    //
    // The buffer-mode path is the complement of the lineage path under
    // relaxed-correlation-key semantics: when at least one binding is
    // BufferRequired (Min/Max), the aggregator holds
    // raw per-row contributions instead of folded accumulator state so
    // the rollback step can recompute affected groups from
    // `contributions − retracted_rows`. The fold-mode path stays the
    // default for strict aggregates and pays zero overhead.
    // ------------------------------------------------------------------

    #[test]
    fn test_mode_selection_relaxed_min_only_selects_buffer_mode() {
        // A single BufferRequired binding (`min`) under relaxed-CK opt-in
        // must route the whole aggregate to buffer-mode.
        let agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)",
            10_000_000,
            None,
            true,
        );
        assert!(agg.buffer_mode, "relaxed min(v) must select buffer-mode");
        assert!(
            agg.lineage.is_none(),
            "buffer-mode must not allocate the lineage map"
        );
    }

    #[test]
    fn test_mode_selection_relaxed_sum_only_selects_lineage_mode() {
        // Pure-Reversible bindings under relaxed-CK opt-in stay on the
        // lineage (fold) path.
        let agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)",
            10_000_000,
            None,
            true,
        );
        assert!(
            !agg.buffer_mode,
            "all-Reversible must not select buffer-mode"
        );
        assert!(
            agg.lineage.is_some(),
            "all-Reversible relaxed must allocate lineage"
        );
    }

    #[test]
    fn test_mode_selection_relaxed_mixed_sum_and_min_selects_buffer_mode() {
        // Mixed bindings (Sum + Min): the BufferRequired binding alone
        // is enough to flip the aggregate to buffer-mode.
        let agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)\nemit lo = min(v)",
            10_000_000,
            None,
            true,
        );
        assert!(agg.buffer_mode);
        assert!(agg.lineage.is_none());
    }

    #[test]
    fn test_mode_selection_strict_min_stays_on_fold_path() {
        // Strict (non-relaxed) aggregates pay zero retraction overhead
        // regardless of binding shape.
        let agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)",
            10_000_000,
            None,
            false,
        );
        assert!(!agg.buffer_mode);
        assert!(agg.lineage.is_none());
    }

    #[test]
    fn test_buffer_mode_records_per_row_contributions() {
        // Two BufferRequired bindings (`min(v)` and `max(v)`) — every
        // ingested row appends one entry whose two-Value inner vec
        // matches the binding-slot order.
        let input = make_schema(&["k", "v"]);
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)\nemit hi = max(v)",
            10_000_000,
            None,
            true,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // Two groups, three rows each — interleaved so per-group
        // contributions land in input-row order.
        let inputs: &[(&str, i64)] = &[
            ("a", 10),
            ("b", 100),
            ("a", 20),
            ("b", 200),
            ("a", 30),
            ("b", 300),
        ];
        for (i, (k, v)) in inputs.iter().enumerate() {
            let r = make_record(&input, vec![Value::String((*k).into()), Value::Integer(*v)]);
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        assert!(
            agg.groups.is_empty(),
            "buffer-mode must not populate the fold-path map"
        );
        assert_eq!(agg.buffered_groups.len(), 2, "two distinct keys");
        // Each per-group state must carry exactly three rows of the
        // input pattern, with the inner Vec<Value> matching the
        // binding evaluation order (min(v) at slot 0, max(v) at slot 1
        // — both reading the same column, so each row's inner vec is
        // `[v, v]`).
        let mut by_key: std::collections::HashMap<String, Vec<Vec<Value>>> =
            std::collections::HashMap::new();
        for (k, state) in &agg.buffered_groups {
            let key_str = match &k[0] {
                GroupByKey::Str(s) => s.to_string(),
                other => panic!("unexpected group key shape: {other:?}"),
            };
            by_key.insert(key_str, state.contributions.clone());
        }
        let a = by_key.remove("a").expect("group a");
        let b = by_key.remove("b").expect("group b");
        assert_eq!(
            a,
            vec![
                vec![Value::Integer(10), Value::Integer(10)],
                vec![Value::Integer(20), Value::Integer(20)],
                vec![Value::Integer(30), Value::Integer(30)],
            ]
        );
        assert_eq!(
            b,
            vec![
                vec![Value::Integer(100), Value::Integer(100)],
                vec![Value::Integer(200), Value::Integer(200)],
                vec![Value::Integer(300), Value::Integer(300)],
            ]
        );
        // Per-group input_rows mirror the lineage path's shape so
        // the rollback step indexes into `contributions` by row.
        let mut a_rows: Vec<u64> = agg
            .buffered_groups
            .iter()
            .find(|(k, _)| matches!(&k[0], GroupByKey::Str(s) if s.as_ref() == "a"))
            .map(|(_, s)| s.input_rows.iter().map(|(r, _)| r.ordinal()).collect())
            .unwrap();
        a_rows.sort();
        assert_eq!(a_rows, vec![0, 2, 4]);
    }

    #[test]
    fn test_buffer_mode_value_heap_charges_string_binding() {
        // String-typed binding: every per-row charge folds the String's
        // length into `value_heap_bytes` so the soft-spill threshold
        // sees buffer-mode growth without a separate budget knob.
        let input = make_schema(&["k", "s"]);
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("s", Type::String)],
            &["k"],
            "emit k = k\nemit lo = min(s)",
            10_000_000,
            None,
            true,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let baseline = agg.value_heap_bytes();

        let payload = "abcdefghij"; // 10 bytes of String heap
        let r = make_record(
            &input,
            vec![Value::String("k1".into()), Value::String(payload.into())],
        );
        agg.add_record(&r, 0, &ctx_for(&stable, &file, 0)).unwrap();

        let after = agg.value_heap_bytes();
        let delta = after - baseline;
        // Every charge must include the String's heap bytes; tighter
        // structural sizes (Vec<Value>, enum-tag) ride on top.
        assert!(
            delta >= payload.len(),
            "value_heap_bytes delta {delta} must include the {} bytes of String heap",
            payload.len()
        );
        assert!(
            delta >= payload.len() + std::mem::size_of::<Value>(),
            "value_heap_bytes delta {delta} must include the Value enum tag for the slot"
        );
    }

    #[test]
    fn test_buffer_mode_spill_round_trip_preserves_contributions() {
        // Force at least one spill in buffer mode, then walk every
        // spill file's entries directly — `BufferedGroupState` must
        // round-trip byte-identical through postcard+LZ4.
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k", "v"]);
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)",
            1024,
            Some(tmp.path().to_path_buf()),
            true,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let keys = ["a", "b", "c", "d"];
        for i in 0..32u64 {
            let k = keys[(i as usize) % keys.len()];
            let v = i as i64;
            let r = make_record(&input, vec![Value::String(k.into()), Value::Integer(v)]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            !agg.spill_files().is_empty(),
            "tiny budget must trigger at least one spill"
        );

        // Reassemble per-group contributions from every spill file plus
        // any in-memory remainder, then compare to the deterministic
        // input pattern.
        let mut by_key: std::collections::HashMap<String, Vec<(u64, i64)>> =
            std::collections::HashMap::new();
        for f in agg.spill_files() {
            let mut reader = f.reader().expect("open spill reader");
            while let Some(entry) = reader.next_entry().expect("read entry") {
                let key_str = match &entry.group_key[0] {
                    GroupByKey::Str(s) => s.to_string(),
                    other => panic!("unexpected group key shape: {other:?}"),
                };
                let buffered = match entry.state {
                    SpillState::Buffered(b) => b,
                    SpillState::Folded(_) => {
                        panic!("buffer-mode spill must produce SpillState::Buffered entries")
                    }
                };
                let bucket = by_key.entry(key_str).or_default();
                for ((row, _src), contrib) in buffered
                    .input_rows
                    .iter()
                    .zip(buffered.contributions.iter())
                {
                    let v = match contrib.first().expect("one slot for min(v)") {
                        Value::Integer(n) => *n,
                        other => panic!("expected Integer, got {other:?}"),
                    };
                    bucket.push((row.ordinal(), v));
                }
            }
        }
        for (k, state) in &agg.buffered_groups {
            let key_str = match &k[0] {
                GroupByKey::Str(s) => s.to_string(),
                other => panic!("unexpected group key shape: {other:?}"),
            };
            let bucket = by_key.entry(key_str).or_default();
            for ((row, _src), contrib) in state.input_rows.iter().zip(state.contributions.iter()) {
                let v = match contrib.first().expect("one slot for min(v)") {
                    Value::Integer(n) => *n,
                    other => panic!("expected Integer, got {other:?}"),
                };
                bucket.push((row.ordinal(), v));
            }
        }

        for (k, mut rows) in by_key.into_iter() {
            rows.sort_by_key(|(r, _)| *r);
            let key_idx = keys.iter().position(|kk| *kk == k).expect("known key");
            let expected: Vec<(u64, i64)> = (0..32u64)
                .filter(|i| (*i as usize) % 4 == key_idx)
                .map(|i| (i, i as i64))
                .collect();
            assert_eq!(
                rows, expected,
                "buffer-mode contributions for key {k:?} must survive spill round-trip exactly"
            );
        }
    }

    #[test]
    fn test_buffer_mode_finalize_after_spill_matches_fold_baseline() {
        // Finalize after spill in buffer-mode must produce the same
        // per-group aggregates the fold path produces over identical
        // input — the no-retraction baseline is byte-equivalent.
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k", "v"]);
        let mut buf_agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)",
            1024,
            Some(tmp.path().to_path_buf()),
            true,
        );
        let mut fold_agg = build_test_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)",
            10_000_000,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let keys = ["a", "b", "c", "d"];
        for i in 0..32u64 {
            let k = keys[(i as usize) % keys.len()];
            let v = i as i64;
            let r = make_record(&input, vec![Value::String(k.into()), Value::Integer(v)]);
            buf_agg
                .add_record(&r, i, &ctx_for(&stable, &file, i))
                .unwrap();
            fold_agg
                .add_record(&r, i, &ctx_for(&stable, &file, i))
                .unwrap();
        }
        assert!(
            !buf_agg.spill_files().is_empty(),
            "tiny budget must trigger at least one spill"
        );
        let ctx = ctx_for(&stable, &file, 0);
        let mut buf_out: Vec<SortRow> = Vec::new();
        buf_agg.finalize(&ctx, &mut buf_out).expect("buf finalize");
        let mut fold_out: Vec<SortRow> = Vec::new();
        fold_agg
            .finalize(&ctx, &mut fold_out)
            .expect("fold finalize");
        // Compare key->min(v) maps; row_num ordering through spill is
        // sort-stable but row_num may differ because the fold path
        // never spilled. Aggregate values are what the gate enforces.
        let project = |rows: Vec<SortRow>| -> std::collections::BTreeMap<String, i64> {
            rows.into_iter()
                .map(|(rec, _)| {
                    let vals = rec.values();
                    let k = match &vals[0] {
                        Value::String(s) => s.to_string(),
                        other => panic!("expected key string, got {other:?}"),
                    };
                    let v = match &vals[1] {
                        Value::Integer(n) => *n,
                        other => panic!("expected min Integer, got {other:?}"),
                    };
                    (k, v)
                })
                .collect()
        };
        assert_eq!(project(buf_out), project(fold_out));
    }

    #[test]
    fn test_buffer_mode_oversized_row_returns_typed_error() {
        // Hard-limit guard. A single record's contributions exceeding
        // the entire memory budget is the unaffordable case — spilling
        // cannot help because the just-charged row is already over the
        // hard limit and the next add of the same shape repeats the
        // overflow. The aggregator returns a typed `OversizedRow` the
        // dispatch arm routes by error strategy, never a panic.
        let input = make_schema(&["k", "s"]);
        // Budget intentionally tiny; single record String alone exceeds it.
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("s", Type::String)],
            &["k"],
            "emit k = k\nemit lo = min(s)",
            16,
            None,
            true,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // A 2 KiB string blows past the 16-byte budget.
        let big = "x".repeat(2048);
        let r = make_record(
            &input,
            vec![Value::String("k1".into()), Value::String(big.into())],
        );
        // The guard fires before the row is admitted: `add_record` returns
        // `OversizedRow` carrying the offending footprint and the budget.
        let err = agg
            .add_record(&r, 0, &ctx_for(&stable, &file, 0))
            .expect_err("a 2 KiB row under a 16-byte budget must return OversizedRow");
        match err {
            HashAggError::OversizedRow { row_charge, budget } => {
                assert_eq!(budget, 16, "guard reports the configured 16-byte budget");
                assert!(
                    row_charge > budget,
                    "row_charge {row_charge} must exceed budget {budget}"
                );
            }
            other => panic!("expected OversizedRow, got {other:?}"),
        }
    }

    #[test]
    fn failed_spill_write_preserves_groups_and_allows_retry() {
        for compress in [false, true] {
            for buffered in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let mut agg = build_test_aggregator_relaxed(
                    &[("k", Type::String), ("v", Type::Int)],
                    &["k"],
                    if buffered {
                        "emit k = k\nemit n = min(v)"
                    } else {
                        "emit k = k\nemit n = count(*)"
                    },
                    10_000_000,
                    Some(dir.path().to_path_buf()),
                    true,
                );
                agg.spill_compress = compress;
                let input = make_schema(&["k", "v"]);
                let stable = StableEvalContext::test_default();
                let file: Arc<str> = Arc::from("t.csv");
                for i in 0..32u64 {
                    let r = make_record(
                        &input,
                        vec![
                            Value::String(format!("k{}", i % 8).into()),
                            Value::Integer(i as i64),
                        ],
                    );
                    agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
                }
                let snapshot = |agg: &HashAggregator| {
                    let mut entries: Vec<Vec<u8>> = if buffered {
                        agg.buffered_groups
                            .iter()
                            .map(|entry| postcard::to_stdvec(&entry).unwrap())
                            .collect()
                    } else {
                        agg.groups
                            .iter()
                            .map(|entry| postcard::to_stdvec(&entry).unwrap())
                            .collect()
                    };
                    entries.sort();
                    entries
                };
                let before = snapshot(&agg);
                assert_eq!(before.len(), 8);
                let heap_before = agg.value_heap_bytes();
                let lineage_before = agg.lineage.clone();
                let fault = super::super::fail_next_spill_write_for_test(dir.path().to_path_buf());
                agg.spill()
                    .expect_err("injected write failure must be returned");
                assert!(fault.fired());
                assert_eq!(
                    snapshot(&agg),
                    before,
                    "a failed write must retain every accepted group"
                );
                assert_eq!(agg.value_heap_bytes(), heap_before);
                assert_eq!(agg.lineage, lineage_before);
                assert!(agg.spill_files().is_empty());
                agg.spill()
                    .expect("the one-shot failure permits a subsequent successful spill");
                assert!(agg.groups.is_empty() && agg.buffered_groups.is_empty());
                let mut out = Vec::new();
                agg.finalize(&ctx_for(&stable, &file, 0), &mut out).unwrap();
                assert_eq!(out.len(), 8);
                for (row, _) in out {
                    let key = row.values()[0].to_string();
                    let i: i64 = key.trim_start_matches('k').parse().unwrap();
                    assert_eq!(
                        row.values()[1],
                        Value::Integer(if buffered { i } else { 4 })
                    );
                }
            }
        }
    }

    #[test]
    fn spill_past_disk_cap_returns_spill_cap_exceeded() {
        // Mirrors the reshape/cull disk-cap unit tests: a one-byte disk cap
        // must abort the aggregate's first spill flush with SpillCapExceeded
        // (E320) rather than writing past the quota. Drives the aggregator
        // directly so the assertion targets the aggregate's own spill charge,
        // not an upstream node-buffer that would trip a shared cap first in a
        // full pipeline.
        let spill_dir = tempfile::tempdir().unwrap();
        let mut agg = build_test_aggregator(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)",
            // Tiny budget: the group-count threshold forces a spill within a
            // few distinct keys.
            1024,
            Some(spill_dir.path().to_path_buf()),
        );
        // One-byte disk cap: the first spill's on-disk bytes already cross it.
        agg.arbitrator_for_test().set_max_spill_bytes(1).unwrap();

        let input = make_schema(&["k", "v"]);
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // Many distinct keys drive the group-count spill trigger deterministically.
        let mut caught = None;
        for i in 0..2000u64 {
            let r = make_record(
                &input,
                vec![
                    Value::String(format!("k{i}").into()),
                    Value::Integer(i as i64),
                ],
            );
            if let Err(e) = agg.add_record(&r, i, &ctx_for(&stable, &file, i)) {
                caught = Some(e);
                break;
            }
        }
        match caught.expect("a one-byte disk cap must abort a spill during ingest") {
            HashAggError::SpillCapExceeded {
                node,
                cap,
                attempted,
                current,
            } => {
                assert_eq!(node, "test_agg", "E320 must name the aggregate node");
                assert_eq!(cap, 1, "reported cap must equal the configured quota");
                assert!(attempted > 0, "the overflowing flush must report its size");
                assert!(
                    current > cap,
                    "cumulative spilled ({current}) must exceed the cap ({cap})"
                );
            }
            other => panic!("expected SpillCapExceeded, got {other:?}"),
        }
    }

    // ----------------------------------------------------------------
    // Buffer-mode retract round-trip — feed N, retract M, finalize_in_place
    // equals feed-(N-M)-from-scratch byte-identically. Buffer mode is
    // selected by the BufferRequired variants, Min and Max; avg and
    // weighted_avg retract by subtraction on the lineage path, and run in
    // buffer mode here only because they sit beside a `min` binding.
    // ----------------------------------------------------------------

    fn run_with_retract<F>(
        cxl: &str,
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        rows: &[(Vec<Value>, u64)],
        retract: &[u64],
        feed_subset: F,
    ) -> (Vec<Record>, Vec<Record>)
    where
        F: Fn(&[(Vec<Value>, u64)]) -> Vec<(Vec<Value>, u64)>,
    {
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let input = make_schema(&input_fields.iter().map(|(n, _)| *n).collect::<Vec<_>>());

        let mut full_agg = build_test_aggregator_relaxed(
            input_fields,
            group_by,
            cxl,
            10 * 1024 * 1024,
            None,
            true,
        );
        for (vals, rn) in rows {
            full_agg
                .add_record(
                    &make_record(&input, vals.clone()),
                    *rn,
                    &ctx_for(&stable, &file, *rn),
                )
                .expect("add_record");
        }
        for &row_id in retract {
            full_agg.retract_row(row_id).expect("retract_row");
        }
        let mut out_after_retract = Vec::new();
        full_agg
            .finalize_in_place(&ctx_for(&stable, &file, 0), &mut out_after_retract)
            .expect("finalize_in_place");

        // Baseline: feed only the surviving subset from scratch.
        let surviving = feed_subset(rows);
        let mut baseline_agg = build_test_aggregator_relaxed(
            input_fields,
            group_by,
            cxl,
            10 * 1024 * 1024,
            None,
            true,
        );
        for (vals, rn) in &surviving {
            baseline_agg
                .add_record(
                    &make_record(&input, vals.clone()),
                    *rn,
                    &ctx_for(&stable, &file, *rn),
                )
                .expect("add_record");
        }
        let mut out_baseline = Vec::new();
        baseline_agg
            .finalize_in_place(&ctx_for(&stable, &file, 0), &mut out_baseline)
            .expect("finalize_in_place");

        let after: Vec<Record> = out_after_retract.into_iter().map(|(r, _)| r).collect();
        let baseline: Vec<Record> = out_baseline.into_iter().map(|(r, _)| r).collect();
        (after, baseline)
    }

    fn record_set_eq(a: &[Record], b: &[Record]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        for ra in a {
            let mut matched = false;
            for rb in b {
                if ra.values().len() != rb.values().len() {
                    continue;
                }
                if ra
                    .values()
                    .iter()
                    .zip(rb.values().iter())
                    .all(|(x, y)| match (x, y) {
                        (Value::Float(fx), Value::Float(fy)) => {
                            (fx - fy).abs() < 1e-9 || fx.to_bits() == fy.to_bits()
                        }
                        (Value::Integer(ix), Value::Integer(iy)) => ix == iy,
                        (Value::String(sx), Value::String(sy)) => sx == sy,
                        (Value::Null, Value::Null) => true,
                        _ => false,
                    })
                {
                    matched = true;
                    break;
                }
            }
            if !matched {
                return false;
            }
        }
        true
    }

    #[test]
    fn test_buffer_mode_retract_min_single_group_matches_baseline() {
        let rows = vec![
            (vec![Value::String("g".into()), Value::Integer(10)], 0),
            (vec![Value::String("g".into()), Value::Integer(5)], 1),
            (vec![Value::String("g".into()), Value::Integer(20)], 2),
        ];
        let (after, baseline) = run_with_retract(
            "emit k = k\nemit lo = min(v)",
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            &rows,
            &[1],
            |all| all.iter().filter(|(_, rn)| *rn != 1).cloned().collect(),
        );
        assert!(
            record_set_eq(&after, &baseline),
            "Min retract: {after:?} != {baseline:?}"
        );
    }

    #[test]
    fn test_buffer_mode_retract_max_many_groups_matches_baseline() {
        let rows = vec![
            (vec![Value::String("g1".into()), Value::Integer(10)], 0),
            (vec![Value::String("g1".into()), Value::Integer(5)], 1),
            (vec![Value::String("g2".into()), Value::Integer(20)], 2),
            (vec![Value::String("g2".into()), Value::Integer(30)], 3),
        ];
        let (after, baseline) = run_with_retract(
            "emit k = k\nemit hi = max(v)",
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            &rows,
            &[3],
            |all| all.iter().filter(|(_, rn)| *rn != 3).cloned().collect(),
        );
        assert!(
            record_set_eq(&after, &baseline),
            "Max retract many-groups: {after:?} != {baseline:?}"
        );
    }

    #[test]
    fn test_buffer_mode_retract_avg_recomputes_from_survivors() {
        let rows = vec![
            (vec![Value::String("g".into()), Value::Float(1.0)], 0),
            (vec![Value::String("g".into()), Value::Float(2.0)], 1),
            (vec![Value::String("g".into()), Value::Float(3.0)], 2),
        ];
        let (after, baseline) = run_with_retract(
            "emit k = k\nemit lo = min(v)\nemit a = avg(v)",
            &[("k", Type::String), ("v", Type::Float)],
            &["k"],
            &rows,
            &[2],
            |all| all.iter().filter(|(_, rn)| *rn != 2).cloned().collect(),
        );
        assert!(
            record_set_eq(&after, &baseline),
            "Avg retract: {after:?} != {baseline:?}"
        );
    }

    /// Whether two finalized outputs are identical to the last bit, floats
    /// included: the lineage path subtracts exactly, so a retracted run must
    /// not differ from a fresh fold by even one ulp.
    fn records_bit_identical(a: &[Record], b: &[Record]) -> bool {
        a.len() == b.len()
            && a.iter().zip(b).all(|(ra, rb)| {
                ra.values().len() == rb.values().len()
                    && ra
                        .values()
                        .iter()
                        .zip(rb.values().iter())
                        .all(|(x, y)| match (x, y) {
                            (Value::Float(fx), Value::Float(fy)) => fx.to_bits() == fy.to_bits(),
                            (Value::Integer(ix), Value::Integer(iy)) => ix == iy,
                            (Value::String(sx), Value::String(sy)) => sx == sy,
                            (Value::Null, Value::Null) => true,
                            _ => false,
                        })
            })
    }

    #[test]
    fn test_lineage_retract_avg_matches_refold() {
        let rows = vec![
            (vec![Value::String("g".into()), Value::Float(0.1)], 0),
            (vec![Value::String("g".into()), Value::Float(0.2)], 1),
            (vec![Value::String("g".into()), Value::Float(0.7)], 2),
            (vec![Value::String("g".into()), Value::Float(1e17)], 3),
        ];
        let (after, baseline) = run_with_retract(
            "emit k = k\nemit a = avg(v)",
            &[("k", Type::String), ("v", Type::Float)],
            &["k"],
            &rows,
            &[3],
            |all| all.iter().filter(|(_, rn)| *rn != 3).cloned().collect(),
        );
        assert!(
            records_bit_identical(&after, &baseline),
            "lineage avg retract: {after:?} != {baseline:?}"
        );
    }

    #[test]
    fn test_lineage_retract_weighted_avg_matches_refold() {
        let rows = vec![
            (
                vec![
                    Value::String("g".into()),
                    Value::Float(0.1),
                    Value::Float(0.3),
                ],
                0,
            ),
            (
                vec![
                    Value::String("g".into()),
                    Value::Float(0.2),
                    Value::Float(0.7),
                ],
                1,
            ),
            (
                vec![
                    Value::String("g".into()),
                    Value::Float(1e17),
                    Value::Float(3.0),
                ],
                2,
            ),
        ];
        let (after, baseline) = run_with_retract(
            "emit k = k\nemit wa = weighted_avg(v, w)",
            &[("k", Type::String), ("v", Type::Float), ("w", Type::Float)],
            &["k"],
            &rows,
            &[2],
            |all| all.iter().filter(|(_, rn)| *rn != 2).cloned().collect(),
        );
        assert!(
            records_bit_identical(&after, &baseline),
            "lineage weighted_avg retract: {after:?} != {baseline:?}"
        );
    }

    /// A strict (not relaxed) aggregator folds a `weighted_avg` through
    /// `dispatch_binding`, and its two exact-sum states are charged: a group
    /// held for the table's whole life must not look free to the arbitrator.
    #[test]
    fn test_strict_weighted_avg_charges_both_exact_sum_states() {
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let input = make_schema(&["k", "v", "w"]);
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Float), ("w", Type::Float)],
            &["k"],
            "emit k = k\nemit wa = weighted_avg(v, w)",
            10 * 1024 * 1024,
            None,
            false,
        );
        let before = agg.value_heap_bytes();
        agg.add_record(
            &make_record(
                &input,
                vec![
                    Value::String("g".into()),
                    Value::Float(1.0),
                    Value::Float(2.0),
                ],
            ),
            0,
            &ctx_for(&stable, &file, 0),
        )
        .expect("add_record");
        let one_state = clinker_record::accumulator::ExactSum::new().add_f64(1.0);
        assert!(
            agg.value_heap_bytes() - before >= 2 * one_state,
            "weighted_avg holds a value state and a weight state; charged {} bytes, \
             each exact sum is {one_state}",
            agg.value_heap_bytes() - before
        );
    }

    #[test]
    fn test_buffer_mode_retract_weighted_avg_recomputes_from_survivors() {
        let rows = vec![
            (
                vec![
                    Value::String("g".into()),
                    Value::Float(1.0),
                    Value::Float(2.0),
                ],
                0,
            ),
            (
                vec![
                    Value::String("g".into()),
                    Value::Float(2.0),
                    Value::Float(1.0),
                ],
                1,
            ),
            (
                vec![
                    Value::String("g".into()),
                    Value::Float(4.0),
                    Value::Float(3.0),
                ],
                2,
            ),
        ];
        let (after, baseline) = run_with_retract(
            "emit k = k\nemit lo = min(v)\nemit wa = weighted_avg(v, w)",
            &[("k", Type::String), ("v", Type::Float), ("w", Type::Float)],
            &["k"],
            &rows,
            &[1],
            |all| all.iter().filter(|(_, rn)| *rn != 1).cloned().collect(),
        );
        assert!(
            record_set_eq(&after, &baseline),
            "WeightedAvg retract: {after:?} != {baseline:?}"
        );
    }

    // ----------------------------------------------------------------
    // Per-source lineage narrowing — `retract_row` matches both row
    // and source. Two sources independently number rows starting at 0,
    // so the same `(row_id, group)` can land twice in one group from
    // different upstreams; the `Vec<(crate::executor::stream_event::SourceRowId, Arc<str>)>` lineage tuple
    // must scope each retract to a single source's contribution.
    // ----------------------------------------------------------------

    /// Build a record carrying an engine-stamped `$source.name` column.
    /// Mirrors what the dispatch layer hands the aggregator after
    /// reading from a Source node — `source_name_arc_of` reads from
    /// the `FieldMetadata::SourceName` slot, not from a separate
    /// argument, so add_record must see the stamp on the record itself.
    fn make_record_with_source(
        user_schema_cols: &[&str],
        values: Vec<Value>,
        source_name: &str,
    ) -> Record {
        let mut builder = clinker_record::SchemaBuilder::new();
        for c in user_schema_cols {
            builder = builder.with_field(*c);
        }
        builder =
            builder.with_field_meta("$source.name", clinker_record::FieldMetadata::source_name());
        let schema = builder.build();
        let mut full_values = values;
        full_values.push(Value::String(source_name.into()));
        Record::new(schema, full_values)
    }

    #[test]
    fn test_retract_row_matches_exact_typed_identity_in_lineage_mode() {
        // Lineage path: SUM is Reversible-only, so a relaxed aggregator
        // builds in-memory groups under the lineage strategy and stores
        // each contribution under its exact `SourceRowId`. The adjacent
        // source label is attribution data, not a second identity key.
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)",
            10 * 1024 * 1024,
            None,
            true,
        );

        // Two sources independently emit ordinal 5 into the same group
        // "g". Without per-source narrowing the second add would
        // collide with the first in the lineage vec.
        let row_a = crate::executor::stream_event::SourceRowId::new(
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(11),
            5,
        );
        let row_b = crate::executor::stream_event::SourceRowId::new(
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(12),
            5,
        );
        let r_a = make_record_with_source(
            &["k", "v"],
            vec![Value::String("g".into()), Value::Integer(10)],
            "src_a",
        );
        let r_b = make_record_with_source(
            &["k", "v"],
            vec![Value::String("g".into()), Value::Integer(100)],
            "src_b",
        );
        agg.add_record(&r_a, row_a, &ctx_for(&stable, &file, 5))
            .expect("add src_a");
        agg.add_record(&r_b, row_b, &ctx_for(&stable, &file, 5))
            .expect("add src_b");

        // Sanity: both contributions present in the same group.
        let mut out = Vec::new();
        agg.finalize_in_place(&ctx_for(&stable, &file, 0), &mut out)
            .expect("finalize_in_place initial");
        assert_eq!(out.len(), 1, "single group expected");
        let total_idx = out[0]
            .0
            .schema()
            .index("total")
            .expect("total column on output");
        match out[0].0.values().get(total_idx).expect("total slot") {
            Value::Integer(n) => assert_eq!(*n, 110, "sum of both sources"),
            other => panic!("expected Integer total, got {other:?}"),
        }

        // Retract row 5 scoped to src_a: src_b's contribution at the
        // identical row id must survive.
        agg.retract_row(row_a).expect("retract src_a");
        let mut out = Vec::new();
        agg.finalize_in_place(&ctx_for(&stable, &file, 0), &mut out)
            .expect("finalize_in_place after src_a retract");
        assert_eq!(out.len(), 1, "group still present");
        assert_eq!(
            out[0].1, row_b,
            "removing the prior minimum must select the surviving typed representative"
        );
        match out[0].0.values().get(total_idx).expect("total slot") {
            Value::Integer(n) => assert_eq!(
                *n, 100,
                "src_b's 100 must remain after src_a retract at the same row id"
            ),
            other => panic!("expected Integer total, got {other:?}"),
        }

        // Retract the remaining src_b contribution at row 5 — the
        // lineage tuple still matches because src_b's `(5, "src_b")`
        // entry survived the previous narrowed retract. A successful
        // Ok return here is the load-bearing assertion: a bare-u64
        // lineage would have removed src_b's entry on the first
        // retract above and this call would fail with `not found in
        // any lineage group`.
        agg.retract_row(row_b)
            .expect("retract src_b at the same row id must succeed");
    }

    #[test]
    fn test_retract_row_matches_exact_typed_identity_in_buffer_mode() {
        // Buffer-mode path: MIN is BufferRequired, so the aggregator
        // routes through `add_record_buffered` / `buffered_groups` and
        // stores `(row_id, source_name)` tuples on `input_rows`. The
        // narrowing invariant has to hold for both retract strategies,
        // so this companion test pins the buffer path too.
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let mut agg = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)",
            10 * 1024 * 1024,
            None,
            true,
        );
        assert!(
            agg.buffer_mode,
            "min(v) under relaxed must select buffer-mode"
        );

        // src_a contributes a smaller value at row 5; src_b a larger
        // one at the same row id. Retract src_a — the survivor min
        // is src_b's 100, not src_a's 10.
        let r_a = make_record_with_source(
            &["k", "v"],
            vec![Value::String("g".into()), Value::Integer(10)],
            "src_a",
        );
        let r_b = make_record_with_source(
            &["k", "v"],
            vec![Value::String("g".into()), Value::Integer(100)],
            "src_b",
        );
        let row_a = crate::executor::stream_event::SourceRowId::new(
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(11),
            5,
        );
        let row_b = crate::executor::stream_event::SourceRowId::new(
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(12),
            5,
        );
        agg.add_record(&r_a, row_a, &ctx_for(&stable, &file, 5))
            .expect("add src_a");
        agg.add_record(&r_b, row_b, &ctx_for(&stable, &file, 5))
            .expect("add src_b");

        agg.retract_row(row_a).expect("retract src_a");
        let mut out = Vec::new();
        agg.finalize_in_place(&ctx_for(&stable, &file, 0), &mut out)
            .expect("finalize_in_place");
        assert_eq!(out.len(), 1, "single group expected");
        assert_eq!(
            out[0].1, row_b,
            "buffer-mode retraction must refresh the typed representative"
        );
        let lo_idx = out[0].0.schema().index("lo").expect("lo column on output");
        match out[0].0.values().get(lo_idx).expect("lo slot") {
            Value::Integer(n) => assert_eq!(
                *n, 100,
                "src_b's value must survive a same-row-id retract scoped to src_a"
            ),
            other => panic!("expected Integer lo, got {other:?}"),
        }
    }

    #[test]
    fn test_retract_row_keys_charges_and_releases_value_heap_bytes() {
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("retract_charge.csv");
        let dir = tempfile::tempdir().expect("tempdir");

        // Compare two identical relaxed aggregators: one without keep_for_retraction()
        // and one with it active, isolating the retract_row_keys charge exactly.
        let mut baseline = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)",
            10 * 1024 * 1024,
            None,
            true,
        );
        let mut indexed = build_test_aggregator_relaxed(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)",
            10 * 1024 * 1024,
            Some(dir.path().to_path_buf()),
            true,
        );
        indexed.keep_for_retraction();

        let key_str = "group-key-with-heap-payload-0123456789";
        let row_id = crate::executor::stream_event::SourceRowId::new(
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(1),
            1,
        );
        let rec = make_record_with_source(
            &["k", "v"],
            vec![Value::String(key_str.into()), Value::Integer(42)],
            "src",
        );

        baseline
            .add_record(&rec, row_id, &ctx_for(&stable, &file, 1))
            .expect("baseline add");
        indexed
            .add_record(&rec, row_id, &ctx_for(&stable, &file, 1))
            .expect("indexed add");

        let expected_retract_charge = RETRACT_ROW_KEY_ENTRY_OVERHEAD
            + retract_key_vec_bytes(&[GroupByKey::Str(key_str.into())]);
        assert_eq!(
            indexed.value_heap_bytes(),
            baseline.value_heap_bytes() + expected_retract_charge,
            "relaxed retract_row_keys index must be charged into value_heap_bytes"
        );

        indexed.retract_row(row_id).expect("retract");
        assert!(
            indexed.value_heap_bytes() < baseline.value_heap_bytes() + expected_retract_charge,
            "retract_row must release the removed retract_row_keys charge"
        );

        // Re-insert, confirm a failed spill retains retract_row_keys, then
        // succeed and verify backing capacity is dropped.
        indexed
            .add_record(&rec, row_id, &ctx_for(&stable, &file, 2))
            .expect("re-add");
        let heap_before_fail = indexed.value_heap_bytes();
        let cap_before_fail = indexed
            .retract_row_keys
            .as_ref()
            .expect("index retained as Option")
            .capacity();
        assert!(heap_before_fail >= expected_retract_charge);
        assert!(cap_before_fail > 0);
        let fault = super::super::fail_next_spill_write_for_test(dir.path().to_path_buf());
        indexed.spill().expect_err("injected spill write failure");
        assert!(fault.fired());
        assert_eq!(indexed.value_heap_bytes(), heap_before_fail);
        assert_eq!(
            indexed
                .retract_row_keys
                .as_ref()
                .expect("index retained as Option")
                .capacity(),
            cap_before_fail,
            "failed spill must retain retract_row_keys backing capacity"
        );
        indexed.spill().expect("spill");
        assert_eq!(indexed.value_heap_bytes(), 0);
        assert_eq!(
            indexed
                .retract_row_keys
                .as_ref()
                .expect("index retained as Option")
                .capacity(),
            0,
            "spill must release retract_row_keys backing capacity"
        );
    }

    // ----------------------------------------------------------------
    // Synthetic aggregate-CK column emission
    //
    // Mirrors the planner's schema-widening pass: a relaxed aggregate's
    // output schema gains one trailing `$ck.aggregate.<name>` column
    // tagged `FieldMetadata::AggregateGroupIndex`. The runtime stamps
    // each finalized record's slot with the in-memory group index so
    // downstream detect-phase fan-out can resolve a buffer-cell key
    // back to the contributing source rows via `input_rows`.
    // ----------------------------------------------------------------

    /// Like `build_test_aggregator_relaxed` but appends an explicit
    /// `$ck.aggregate.<transform_name>` column to the output schema,
    /// mimicking what the schema-widening pass does at compile time
    /// for relaxed aggregates.
    fn build_test_aggregator_with_synthetic_ck(
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
        memory_budget: usize,
        spill_dir: Option<std::path::PathBuf>,
    ) -> HashAggregator {
        let parsed = Parser::parse(cxl_src);
        assert!(
            parsed.errors.is_empty(),
            "parse errors: {:?}",
            parsed.errors
        );
        let field_names: Vec<&str> = input_fields.iter().map(|(n, _)| *n).collect();
        let resolved =
            resolve_program(parsed.ast, &field_names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<cxl::typecheck::QualifiedField, Type> = input_fields
            .iter()
            .map(|(n, t)| (cxl::typecheck::QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: group_by.iter().map(|s| (*s).to_string()).collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> =
            input_fields.iter().map(|(n, _)| (*n).to_string()).collect();
        let group_by_owned: Vec<String> = group_by.iter().map(|s| (*s).to_string()).collect();
        let mut compiled =
            extract_aggregates(&typed, &group_by_owned, &schema_names).expect("extract_aggregates");
        compiled.set_retraction_flags(true);

        let transform_name = "test_agg";
        // Build the output schema mirroring the widening pass: user
        // emits first, then the synthetic CK column at the tail.
        let mut builder = clinker_record::SchemaBuilder::new();
        for emit in compiled.emits.iter() {
            builder = builder.with_field(emit.output_name.clone());
        }
        let synthetic_name = format!("$ck.aggregate.{transform_name}");
        builder = builder.with_field_meta(
            synthetic_name,
            clinker_record::FieldMetadata::aggregate_group_index(transform_name),
        );
        let output_schema = builder.build();

        let mut spill_cols: Vec<OwnedKey> = group_by_owned
            .iter()
            .map(|s| OwnedKey::from(s.as_str()))
            .collect();
        spill_cols.push("__acc_state".into());
        let spill_schema = SharedStorage::from_arc(Arc::new(Schema::new(spill_cols)));

        let evaluator = ProgramEvaluator::new(Arc::new(typed), false);

        HashAggregator::new(AggregatorConfig {
            compiled: Arc::new(compiled),
            evaluator,
            output_schema,
            spill_schema,
            memory_budget,
            spill_dir: spill_dir.map(Arc::<Path>::from),
            spill_compress: true,
            transform_name: Arc::from(transform_name),
            consumer_handle: crate::pipeline::memory::ConsumerHandle::new(),
            arbitrator: unlimited_test_arbitrator(),
        })
    }

    #[test]
    fn test_synthetic_ck_lineage_mode_finalize_stamps_group_index() {
        // Lineage path (Reversible-only bindings): finalize must stamp
        // the synthetic column from each group's in-memory group_index.
        let input = make_schema(&["k", "v"]);
        let mut agg = build_test_aggregator_with_synthetic_ck(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit total = sum(v)",
            10_000_000,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        // Two groups; the first inserted gets group_index 0, the
        // second gets 1.
        for (i, (k, v)) in [("a", 1i64), ("b", 10), ("a", 2), ("b", 20)]
            .iter()
            .enumerate()
        {
            let r = make_record(&input, vec![Value::String((*k).into()), Value::Integer(*v)]);
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let mut out = Vec::new();
        agg.finalize_in_place(&ctx_for(&stable, &file, 0), &mut out)
            .expect("finalize_in_place");
        let synthetic_idx = out[0]
            .0
            .schema()
            .index("$ck.aggregate.test_agg")
            .expect("synthetic column on output schema");
        // Each emitted record's synthetic slot must carry an Integer
        // value matching its in-memory group index. With two groups
        // the set of indices is exactly {0, 1}.
        let mut indices: Vec<i64> = Vec::new();
        for (record, _) in &out {
            match record.values().get(synthetic_idx).expect("synthetic slot") {
                Value::Integer(n) => indices.push(*n),
                other => panic!("synthetic CK must be Integer, got {other:?}"),
            }
        }
        indices.sort();
        assert_eq!(indices, vec![0, 1]);
    }

    #[test]
    fn test_synthetic_ck_buffer_mode_finalize_stamps_group_index() {
        // Buffer-mode path (any BufferRequired binding): the same
        // stamp must apply after `fold_buffered_state` reconstructs
        // the AggregatorGroupState. Confirms `fold_buffered_state`
        // preserves `group_index` and the runtime stamp fires for
        // both retraction strategies.
        let input = make_schema(&["k", "v"]);
        let mut agg = build_test_aggregator_with_synthetic_ck(
            &[("k", Type::String), ("v", Type::Int)],
            &["k"],
            "emit k = k\nemit lo = min(v)",
            10_000_000,
            None,
        );
        assert!(
            agg.buffer_mode,
            "min(v) under relaxed must select buffer-mode"
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for (i, (k, v)) in [("a", 5i64), ("b", 50), ("a", 1), ("b", 10)]
            .iter()
            .enumerate()
        {
            let r = make_record(&input, vec![Value::String((*k).into()), Value::Integer(*v)]);
            agg.add_record(&r, i as u64, &ctx_for(&stable, &file, i as u64))
                .unwrap();
        }
        let mut out = Vec::new();
        agg.finalize_in_place(&ctx_for(&stable, &file, 0), &mut out)
            .expect("finalize_in_place");
        let synthetic_idx = out[0]
            .0
            .schema()
            .index("$ck.aggregate.test_agg")
            .expect("synthetic column on output schema");
        let mut indices: Vec<i64> = Vec::new();
        for (record, _) in &out {
            match record.values().get(synthetic_idx).expect("synthetic slot") {
                Value::Integer(n) => indices.push(*n),
                other => panic!("synthetic CK must be Integer, got {other:?}"),
            }
        }
        indices.sort();
        assert_eq!(indices, vec![0, 1]);
    }

    #[test]
    fn test_synthetic_ck_strict_aggregator_pays_zero_overhead() {
        // Strict (non-relaxed) aggregator's output schema does not
        // carry the synthetic column; the finalize lookup short-circuits
        // and the emitted record has no synthetic slot.
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            10_000_000,
            None,
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        for i in 0..4u64 {
            let r = make_record(&input, vec![Value::String("a".into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        let mut out = Vec::new();
        agg.finalize(&ctx_for(&stable, &file, 0), &mut out)
            .expect("finalize");
        for (record, _) in &out {
            assert!(
                record.schema().index("$ck.aggregate.test_agg").is_none(),
                "strict aggregator's output schema must not carry the synthetic column"
            );
        }
    }

    #[test]
    fn test_synthetic_ck_survives_spill_round_trip_via_finalize() {
        // Force at least one spill, then finalize through the
        // spill-recovery path. The synthetic column must survive: each
        // emitted record's synthetic slot is set from the merged
        // `AggregatorGroupState.group_index` reconstructed by the
        // spill-merge loop. `group_index` itself is derive-Serialize on
        // both `AggregatorGroupState` and `BufferedGroupState`, so the
        // postcard round trip preserves the value end-to-end.
        let tmp = tempfile::tempdir().expect("tempdir");
        let input = make_schema(&["k"]);
        let mut agg = build_test_aggregator_with_synthetic_ck(
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
            1024,
            Some(tmp.path().to_path_buf()),
        );
        let stable = StableEvalContext::test_default();
        let file: Arc<str> = Arc::from("t.csv");
        let keys = ["a", "b", "c", "d"];
        for i in 0..32u64 {
            let k = keys[(i as usize) % keys.len()];
            let r = make_record(&input, vec![Value::String(k.into())]);
            agg.add_record(&r, i, &ctx_for(&stable, &file, i)).unwrap();
        }
        assert!(
            !agg.spill_files().is_empty(),
            "tiny budget must trigger at least one spill"
        );

        let mut out = Vec::new();
        agg.finalize(&ctx_for(&stable, &file, 0), &mut out)
            .expect("finalize after spill");
        let synthetic_idx = out[0]
            .0
            .schema()
            .index("$ck.aggregate.test_agg")
            .expect("synthetic column on output schema");
        // Four distinct keys → four distinct group indices reassigned
        // by the spill-recovery loop. Exact ordering is not contracted,
        // but each row must carry a non-negative Integer.
        let mut indices: Vec<i64> = Vec::new();
        for (record, _) in &out {
            match record.values().get(synthetic_idx).expect("synthetic slot") {
                Value::Integer(n) => {
                    assert!(*n >= 0, "synthetic CK must be a non-negative group index");
                    indices.push(*n);
                }
                other => panic!("synthetic CK must be Integer, got {other:?}"),
            }
        }
        assert_eq!(indices.len(), 4, "one row per distinct key");
    }
}

#[cfg(test)]
mod group_table_tests {
    use super::*;
    use clinker_bench_support::group_keys::{GROUP_KEY_SHAPES as SHAPES, group_key_values};
    use std::cell::Cell;
    use std::hash::{BuildHasher, Hasher};
    use std::rc::Rc;

    /// The `n`-th distinct key of `shape`, built through `value_to_group_key`
    /// as the operator builds its keys, from the shape values the group-table
    /// bench times.
    fn shape_key(shape: &str, n: u64) -> Vec<GroupByKey> {
        group_key_values(shape, n)
            .iter()
            .map(|value| {
                value_to_group_key(value, "k", 0)
                    .expect("a groupable value")
                    .unwrap_or(GroupByKey::Null)
            })
            .collect()
    }

    /// The table's default hasher, counting every hash it starts. Each key
    /// hash goes through `BuildHasher::hash_one`, which builds one hasher.
    struct CountingHasher {
        inner: hashbrown::DefaultHashBuilder,
        calls: Rc<Cell<u64>>,
    }

    impl BuildHasher for CountingHasher {
        type Hasher = <hashbrown::DefaultHashBuilder as BuildHasher>::Hasher;

        fn build_hasher(&self) -> Self::Hasher {
            self.calls.set(self.calls.get() + 1);
            self.inner.build_hasher()
        }
    }

    /// Hashes every key to one value, so every lookup meets every group.
    #[derive(Default)]
    struct ConstantHasher;

    struct ConstantState;

    impl Hasher for ConstantState {
        fn finish(&self) -> u64 {
            0x5EED
        }

        fn write(&mut self, _bytes: &[u8]) {}
    }

    impl BuildHasher for ConstantHasher {
        type Hasher = ConstantState;

        fn build_hasher(&self) -> ConstantState {
            ConstantState
        }
    }

    #[test]
    fn group_table_hashes_each_key_once_per_lookup_across_growth() {
        const GROUPS: u64 = 20_000;
        for shape in SHAPES {
            let calls = Rc::new(Cell::new(0u64));
            let mut table: GroupTable<u64, CountingHasher> =
                GroupTable::with_hasher(CountingHasher {
                    inner: hashbrown::DefaultHashBuilder::default(),
                    calls: Rc::clone(&calls),
                });
            let keys: Vec<Vec<GroupByKey>> = (0..GROUPS).map(|n| shape_key(shape, n)).collect();

            let mut growths = 0;
            for (n, key) in keys.iter().enumerate() {
                let before = table.capacity();
                table.entry_or_insert_with(key.clone(), || n as u64);
                if table.capacity() != before {
                    growths += 1;
                }
            }
            assert_eq!(table.len(), GROUPS as usize, "{shape}: one group per key");
            assert!(
                growths >= 10,
                "{shape}: the inserts must cross many growths, saw {growths}"
            );
            assert_eq!(
                calls.get(),
                GROUPS,
                "{shape}: {GROUPS} distinct inserts across {growths} growths must hash each key \
                 exactly once"
            );

            for key in &keys {
                table.entry_or_insert_with(key.clone(), || {
                    panic!("{shape}: a key already held must not create a group")
                });
            }
            assert_eq!(
                calls.get(),
                2 * GROUPS,
                "{shape}: a lookup of a held key hashes it once"
            );
            assert_eq!(table.len(), GROUPS as usize);

            for key in &keys {
                assert!(table.get(key).is_some(), "{shape}: every key is found");
            }
            assert_eq!(calls.get(), 3 * GROUPS, "{shape}: `get` hashes once");
            for key in &keys {
                assert!(table.contains_key(key), "{shape}: every key is held");
            }
            assert_eq!(
                calls.get(),
                4 * GROUPS,
                "{shape}: `contains_key` hashes once"
            );

            assert_eq!(table.len(), GROUPS as usize);
            assert!(!table.is_empty());
            assert_eq!(table.values().count(), GROUPS as usize);
            assert_eq!(table.iter().count(), GROUPS as usize);
            let mut by_reference = 0;
            for _ in &table {
                by_reference += 1;
            }
            assert_eq!(by_reference, GROUPS);
            assert_eq!(table.drain().count(), GROUPS as usize);
            assert_eq!(
                calls.get(),
                4 * GROUPS,
                "{shape}: reading, iterating and draining hash nothing"
            );
        }
    }

    /// The doubling check counts the array a full table grows into as at most
    /// twice the array it grows from. Every growth of a real table, of either
    /// slot type, allocates more than before and no more than twice it, on
    /// whatever control-group width the build has. The first array, grown from
    /// nothing, is not a doubling: the checks run after an insert, when the
    /// table already holds a group.
    #[test]
    fn a_full_group_table_grows_into_at_most_twice_its_allocation() {
        fn growths<S>(mut table: GroupTable<S>, state: impl Fn() -> S, slot: &str) -> usize {
            let mut growths = 0;
            for n in 0..100_000u64 {
                let (capacity, before) = (table.capacity(), table.allocation_bytes());
                let full = table.next_group_doubles();
                table.entry_or_insert_with(shape_key("int", n), &state);
                if table.capacity() == capacity {
                    assert!(!full, "{slot}: a full table grows at its next group");
                    continue;
                }
                assert!(full, "{slot}: a table with room does not grow");
                if before == 0 {
                    continue;
                }
                let after = table.allocation_bytes();
                assert!(
                    after > before && after <= 2 * before,
                    "{slot}: growing at {} groups from {before} bytes allocated {after}, \
                     more than twice the array it grew from",
                    table.len()
                );
                growths += 1;
            }
            growths
        }
        let fold = growths(
            GroupTable::<AggregatorGroupState>::new(),
            || AggregatorGroupState::new(AccumulatorRow::new()),
            "fold slot",
        );
        let buffered = growths(
            GroupTable::<BufferedGroupState>::new(),
            BufferedGroupState::new,
            "buffer-mode slot",
        );
        assert!(
            fold > 0 && buffered > 0,
            "both tables grew while they filled"
        );
    }

    /// Heap per group outside the table, as the one-field, two-aggregate
    /// shape counts it on x86_64. Any figure serves: the checks take it as an
    /// input.
    const HEAP_PER_GROUP: usize = 280;

    /// Fill a table of `S` slots from empty with `groups` distinct keys, and
    /// after each insert hand `check` the table's real figures: its
    /// allocation, its group count and whether its next group grows it.
    fn sweep<S>(groups: u64, state: impl Fn() -> S, mut check: impl FnMut(usize, usize, bool)) {
        let mut table: GroupTable<S> = GroupTable::new();
        for n in 0..groups {
            table.entry_or_insert_with(shape_key("int", n), &state);
            assert_eq!(
                table.next_group_doubles(),
                table.len() == table.capacity(),
                "{} groups: the next group grows the table exactly when it is full",
                table.len()
            );
            check(
                table.allocation_bytes(),
                table.len(),
                table.next_group_doubles(),
            );
        }
    }

    /// A full table's next group grows it. While the table grows the library
    /// holds the array it grows from beside the new one, at most twice its
    /// size, so the next group fits only if three times the real allocation,
    /// plus the heap of every group the table would then hold, fits the share.
    #[test]
    fn the_doubling_check_counts_both_arrays_and_the_arriving_group() {
        let mut full_tables = 0;
        let mut check = |allocation: usize, len: usize, doubles: bool| {
            if !doubles {
                return;
            }
            full_tables += 1;
            let peak = 3 * allocation + (len + 1) * HEAP_PER_GROUP;
            assert!(
                !next_group_exceeds_share(allocation, true, len, HEAP_PER_GROUP, peak),
                "{len} groups in {allocation} bytes: a {peak}-byte share holds the growth"
            );
            assert!(
                next_group_exceeds_share(allocation, true, len, HEAP_PER_GROUP, peak - 1),
                "{len} groups in {allocation} bytes: a {}-byte share cannot hold the growth",
                peak - 1
            );
        };
        sweep(
            20_000,
            || AggregatorGroupState::new(AccumulatorRow::new()),
            &mut check,
        );
        sweep(20_000, BufferedGroupState::new, &mut check);
        assert!(
            full_tables >= 2,
            "{full_tables} full tables checked across both slot types"
        );
    }

    /// A table with room takes its next group in its current array, so the
    /// next group fits if the real allocation plus the heap of every group the
    /// table would then hold fits the share.
    #[test]
    fn the_resident_check_counts_the_real_allocation_and_the_arriving_group() {
        let mut tables_with_room = 0;
        let mut check = |allocation: usize, len: usize, doubles: bool| {
            if doubles {
                return;
            }
            tables_with_room += 1;
            let resident = allocation + (len + 1) * HEAP_PER_GROUP;
            assert!(
                !next_group_exceeds_share(allocation, false, len, HEAP_PER_GROUP, resident),
                "{len} groups in {allocation} bytes: a {resident}-byte share holds the next \
                 group"
            );
            assert!(
                next_group_exceeds_share(allocation, false, len, HEAP_PER_GROUP, resident - 1),
                "{len} groups in {allocation} bytes: a {}-byte share cannot hold the next group",
                resident - 1
            );
        };
        sweep(
            20_000,
            || AggregatorGroupState::new(AccumulatorRow::new()),
            &mut check,
        );
        sweep(20_000, BufferedGroupState::new, &mut check);
        assert!(tables_with_room > 0, "tables with room were checked");
    }

    #[test]
    fn group_table_grows_only_when_a_new_key_arrives() {
        for shape in SHAPES {
            let mut table: GroupTable<u64> = GroupTable::new();
            let mut keys = Vec::new();
            let mut n = 0u64;
            while table.len() < 1_000 || table.len() != table.capacity() {
                assert!(n < 1_000_000, "{shape}: the table never filled");
                let key = shape_key(shape, n);
                table.entry_or_insert_with(key.clone(), || n);
                keys.push(key);
                n += 1;
            }
            let full = table.capacity();
            for key in &keys {
                table.entry_or_insert_with(key.clone(), || {
                    panic!("{shape}: a key already held must not create a group")
                });
                assert!(table.get(key).is_some());
                assert!(table.contains_key(key));
                assert_eq!(
                    table.capacity(),
                    full,
                    "{shape}: a lookup of a held key in a full table must not grow it"
                );
            }
            table.entry_or_insert_with(shape_key(shape, n), || n);
            assert!(
                table.capacity() > full,
                "{shape}: a new key arriving at a full table grows it"
            );
            assert_eq!(table.len(), keys.len() + 1);
        }
    }

    #[test]
    fn group_table_keeps_keys_apart_when_their_hashes_collide() {
        const GROUPS: u64 = 50;
        for shape in SHAPES {
            let mut table: GroupTable<u64, ConstantHasher> = GroupTable::new();
            let keys: Vec<Vec<GroupByKey>> = (0..GROUPS).map(|n| shape_key(shape, n)).collect();
            for (n, key) in keys.iter().enumerate() {
                table.entry_or_insert_with(key.clone(), || n as u64);
            }
            assert_eq!(
                table.len(),
                GROUPS as usize,
                "{shape}: keys sharing one hash stay separate groups"
            );
            for (n, key) in keys.iter().enumerate() {
                assert_eq!(table.get(key), Some(&(n as u64)), "{shape}: key {n}");
                assert!(table.contains_key(key));
                assert_eq!(
                    *table.entry_or_insert_with(key.clone(), || u64::MAX),
                    n as u64,
                    "{shape}: key {n} finds its own group"
                );
            }
            assert_eq!(table.len(), GROUPS as usize);
            assert!(!table.contains_key(&shape_key(shape, GROUPS)));
        }
    }

    #[test]
    fn group_table_finds_every_key_after_growth_and_drains_each_once() {
        const GROUPS: u64 = 20_000;
        for shape in SHAPES {
            let mut table: GroupTable<u64> = GroupTable::new();
            let keys: Vec<Vec<GroupByKey>> = (0..GROUPS).map(|n| shape_key(shape, n)).collect();
            for (n, key) in keys.iter().enumerate() {
                table.entry_or_insert_with(key.clone(), || n as u64);
            }
            assert_eq!(table.len(), GROUPS as usize);
            for (n, key) in keys.iter().enumerate() {
                assert_eq!(table.get(key), Some(&(n as u64)), "{shape}: key {n}");
            }

            let mut drained: Vec<(Vec<GroupByKey>, u64)> = table.drain().collect();
            assert!(table.is_empty(), "{shape}: drain empties the table");
            assert_eq!(drained.len(), GROUPS as usize);
            drained.sort_by_key(|(_, n)| *n);
            for (n, (key, state)) in drained.iter().enumerate() {
                assert_eq!(*state, n as u64, "{shape}: each group drains once");
                assert!(
                    *key == keys[n],
                    "{shape}: group {n} drains with its own key"
                );
            }
        }
    }
}
