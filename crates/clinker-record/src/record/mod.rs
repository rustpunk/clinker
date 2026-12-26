use crate::document_context::{DocumentContext, DocumentId, synthetic_document_context};
use crate::owned_storage::{AllocationResources, OwnedValues, SharedStorage};
use crate::resolver::FieldResolver;
use crate::schema::Schema;
use crate::value::Value;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
#[cfg(test)]
use std::sync::Arc;

/// Maximum number of `$record.<key>` user-declared scoped variables per record.
const MAX_RECORD_VARS: usize = 64;

/// Schema-indexed row record.
///
/// Values live in a positional [`OwnedValues`] whose length equals
/// `schema.column_count()`. Every write lands at a known schema slot;
/// there is no side map for unknown fields. The reader's
/// `OnUnmapped` policy decides at read time whether undeclared input
/// fields widen the source's `SharedStorage<Schema>` (`auto_widen`), are
/// silently dropped (`drop`), or cause the source to fail (`reject`)
/// — by the time a Record exists, its schema already names every
/// value it carries.
///
/// Every record carries a `SharedStorage<DocumentContext>` exposing
/// `$doc.<section>.<field>` envelope data. Records emitted from a
/// source file share that file's handle (one allocation per document,
/// refcount-bump per record); records synthesized in-pipeline
/// (Transform projection, test fixtures) share the process-wide
/// [`synthetic_document_context`] whose section map is empty.
#[derive(Debug, Clone)]
pub struct Record {
    schema: SharedStorage<Schema>,
    values: OwnedValues,
    /// Per-record user-declared `$record.<key>` scoped variables.
    /// Written by Transforms whose `declares:` entries have
    /// `scope: record`. Lazy-initialized on first `set_record_var()`
    /// call.
    record_vars: Option<Box<IndexMap<Box<str>, Value>>>,
    /// Envelope context shared per source file. CXL `$doc.*`
    /// expressions resolve through this shared handle. Source ingest replaces
    /// the default synthetic context via [`Record::set_doc_ctx`]
    /// after assembly; records that pre-date envelope-aware ingest
    /// (synthesized in-pipeline, test fixtures) keep the synthetic
    /// default.
    doc_ctx: SharedStorage<DocumentContext>,
}

/// Wire payload for a [`Record`] in binary spill streams.
///
/// Schema is not embedded — the spill stream writes the schema once in
/// a header line, so each record body carries only positional values,
/// optional per-record `$record.<key>` scoped variables, and the
/// [`DocumentId`] keying its envelope context. The full
/// [`DocumentContext`] is **not** inlined per record: the spill writer
/// interns one context frame per distinct document per file, and
/// [`RecordPayload::into_record`] reattaches the shared handle looked up
/// by this `doc_id`. So the per-record cost is one `u64`, and reload
/// memory is `O(distinct documents)`, never `O(records)`.
#[derive(Debug, Serialize, Deserialize)]
pub struct RecordPayload {
    /// Positional field values in schema column order.
    pub values: Vec<Value>,
    /// Per-record `$record.<key>` user-declared scoped variables, or
    /// `None` if the record has none.
    pub record_vars: Option<Vec<(Box<str>, Value)>>,
    /// Identity of this record's envelope document. Keys the spill file's
    /// per-document interning table on read; [`DocumentId::SYNTHETIC`] maps
    /// to the process-wide synthetic context singleton.
    pub doc_id: DocumentId,
}

impl RecordPayload {
    /// Capture a record's wire payload: its positional values, any
    /// `$record.<key>` scoped variables, and its envelope [`DocumentId`].
    ///
    /// The schema and full document context are dropped here — the spill
    /// stream writes the schema once in its header and interns the context
    /// once per document — so a payload is exactly what each record body
    /// must carry. Both spill encoders (the inter-stage `SpillWriter` and
    /// the grace-hash twin) build their payload through this one place.
    pub fn from_record(record: &Record) -> Self {
        let rv = record.record_var_pairs();
        RecordPayload {
            values: record.values().to_vec(),
            record_vars: if rv.is_empty() { None } else { Some(rv) },
            doc_id: record.doc_ctx().id(),
        }
    }

    /// Reconstruct a [`Record`] from this payload, attaching the
    /// caller-supplied schema and the shared envelope context.
    ///
    /// `doc_ctx` is the single `SharedStorage<DocumentContext>` the spill reader
    /// re-hydrated for this payload's `doc_id`; every record of one
    /// document clones that same handle (refcount bump only, no per-record
    /// context copy).
    pub fn into_record(
        self,
        schema: SharedStorage<Schema>,
        doc_ctx: SharedStorage<DocumentContext>,
    ) -> Record {
        let mut record = Record::new(schema, self.values);
        if let Some(rv_pairs) = self.record_vars {
            for (k, v) in rv_pairs {
                let _ = record.set_record_var(&k, v);
            }
        }
        record.set_doc_ctx(doc_ctx);
        record
    }
}

/// Positional input did not match its schema; rejected values are consumed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordWidthError {
    pub expected: usize,
    pub actual: usize,
}
impl std::fmt::Display for RecordWidthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "record has {} values; schema requires {}",
            self.actual, self.expected
        )
    }
}
impl std::error::Error for RecordWidthError {}

impl Record {
    pub fn values_are_accounted_by(&self, resources: &AllocationResources) -> bool {
        self.values.is_accounted_by(resources)
    }
    /// Excludes shared schema/document, retaining independently foreign children.
    pub fn unaccounted_heap_size(&self, resources: &AllocationResources) -> usize {
        self.values.unaccounted_heap_size(resources)
            + self.record_vars.as_ref().map_or(0, |map| {
                crate::value::indexmap_backing_size::<Box<str>>(map.capacity())
                    + map
                        .iter()
                        .map(|(key, value)| key.len() + value.unaccounted_heap_size(resources))
                        .sum::<usize>()
            })
    }

    /// Move exact-width values without changing their allocation ownership.
    pub fn from_owned_values(
        schema: SharedStorage<Schema>,
        values: OwnedValues,
    ) -> Result<Self, RecordWidthError> {
        if schema.column_count() != values.len() {
            return Err(RecordWidthError {
                expected: schema.column_count(),
                actual: values.len(),
            });
        }
        Ok(Self {
            schema,
            values,
            record_vars: None,
            doc_ctx: synthetic_document_context(),
        })
    }
    pub fn values_are_governed(&self) -> bool {
        self.values.is_governed()
    }
    /// Excludes shared schema/context, whose ancestor owner reports them once.
    pub fn legacy_estimated_heap_size(&self) -> usize {
        self.values.legacy_heap_size()
            + self.record_vars.as_ref().map_or(0, |m| {
                crate::value::indexmap_backing_size::<Box<str>>(m.capacity())
                    + m.iter()
                        .map(|(key, value)| key.len() + value.legacy_heap_size())
                        .sum::<usize>()
            })
    }

    /// Heap bytes a clone of this record allocates, or keeps alive with no
    /// charge in the run whose `resources` are given once the original is
    /// gone: the value slots, counted once, each value by
    /// [`Value::clone_allocation_bytes`], and the record variables' map with
    /// its keys and values by the same rule. Only governed shared text that
    /// run admitted is left out; text another authority admitted counts its
    /// admitted size, since that admission is no charge in this run.
    ///
    /// The shared schema and document context are left out: a clone only
    /// bumps their reference counts and their owners report them. The record
    /// value itself is left out too; whoever holds the copy counts the place
    /// it sits in. Computed from a borrow, so a holder can be charged before
    /// it makes the copy.
    pub fn clone_allocation_bytes(&self, resources: &AllocationResources) -> usize {
        self.values.clone_allocation_bytes(resources)
            + self.record_vars.as_ref().map_or(0, |map| {
                std::mem::size_of::<IndexMap<Box<str>, Value>>()
                    + crate::value::indexmap_backing_size::<Box<str>>(map.capacity())
                    + map
                        .iter()
                        .map(|(key, value)| key.len() + value.clone_allocation_bytes(resources))
                        .sum::<usize>()
            })
    }

    pub fn new(schema: SharedStorage<Schema>, mut values: Vec<Value>) -> Self {
        debug_assert_eq!(
            schema.column_count(),
            values.len(),
            "Record::new: schema has {} columns but got {} values",
            schema.column_count(),
            values.len(),
        );
        // Release-mode safety: pad with Null or truncate
        let expected = schema.column_count();
        match values.len().cmp(&expected) {
            std::cmp::Ordering::Less => values.resize(expected, Value::Null),
            std::cmp::Ordering::Greater => values.truncate(expected),
            std::cmp::Ordering::Equal => {}
        }
        Self {
            schema,
            values: OwnedValues::from_vec(values),
            record_vars: None,
            doc_ctx: synthetic_document_context(),
        }
    }

    /// Replace the per-document envelope context for this record. Used
    /// by Source ingest immediately after `Record::new` to attach the
    /// per-file `SharedStorage<DocumentContext>` produced by the reader's
    /// envelope pre-scan. Subsequent CXL `$doc.<section>.<field>`
    /// evaluation resolves through this context.
    pub fn set_doc_ctx(&mut self, doc_ctx: SharedStorage<DocumentContext>) {
        self.doc_ctx = doc_ctx;
    }

    /// Borrow this record's envelope context. Returns a reference to
    /// the synthetic context for records that don't have a real source
    /// document (Transform synthesis, test fixtures); section lookups
    /// against the synthetic context return `None` (CXL maps to `Value::Null`).
    pub fn doc_ctx(&self) -> &SharedStorage<DocumentContext> {
        &self.doc_ctx
    }

    /// Returns the schema-indexed value for `name`, or `None` when the
    /// name is not declared on this record's schema.
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.schema.index(name).and_then(|i| self.values.get(i))
    }

    /// Writes `value` to the schema-indexed slot for `name`. Plan-time
    /// widening guarantees `name` is in schema at every emit site;
    /// `debug_assert` surfaces widening bugs in debug builds. In release,
    /// writes to unknown fields are silently dropped — this is a
    /// defense-in-depth no-op behind the debug guard, not a recovery
    /// mechanism.
    pub fn set(&mut self, name: &str, value: Value) {
        match self.schema.index(name) {
            Some(idx) => self.values[idx] = value,
            None => {
                debug_assert!(
                    false,
                    "Record::set called with unknown field {name:?}; plan-time widening should have \
                     added it to the operator's output schema",
                );
            }
        }
    }

    pub fn schema(&self) -> &SharedStorage<Schema> {
        &self.schema
    }

    /// Raw access to the schema-indexed values slice (positional).
    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// Replace the value at a schema position. An out-of-range index is
    /// ignored and returns `false`.
    pub fn set_value_at(&mut self, index: usize, value: Value) -> bool {
        match self.values.get_mut(index) {
            Some(slot) => {
                *slot = value;
                true
            }
            None => false,
        }
    }

    /// Take the values out, keeping each value's own allocation.
    pub fn into_values(self) -> Vec<Value> {
        self.values.into_vec()
    }

    /// Take the values with their backing's admission.
    pub fn into_owned_values(self) -> OwnedValues {
        self.values
    }

    /// Move a positional value out, leaving null in its existing schema slot.
    ///
    /// The record keeps its width and allocated slots; the returned value keeps
    /// its actual nested/text allocation owners. An out-of-range index changes
    /// nothing. Callers must establish that null is acceptable in the consumed
    /// slot before publishing the remaining record.
    pub fn take_value_at(&mut self, index: usize) -> Option<Value> {
        self.values
            .get_mut(index)
            .map(|value| std::mem::replace(value, Value::Null))
    }

    // ── Record-scope variables (`$record.<key>`) ────────────────────

    /// Read a `$record.<key>` user-declared scoped variable by key.
    ///
    /// Written only by Transforms whose `declares:` entries have
    /// `scope: record`; capped at 64 keys per record.
    pub fn get_record_var(&self, key: &str) -> Option<&Value> {
        self.record_vars.as_ref().and_then(|m| m.get(key))
    }

    /// Write a `$record.<key>` user-declared scoped variable.
    /// Lazy-inits the map on first call. Returns `Err` if the
    /// per-record record-vars cap (64 keys) would be exceeded.
    pub fn set_record_var(&mut self, key: &str, value: Value) -> Result<(), &'static str> {
        let map = self
            .record_vars
            .get_or_insert_with(|| Box::new(IndexMap::new()));
        if !map.contains_key(key) && map.len() >= MAX_RECORD_VARS {
            return Err("per-record `$record.<key>` cap exceeded (64 keys)");
        }
        map.insert(key.into(), value);
        Ok(())
    }

    /// Borrow the effective scoped variables in insertion order without
    /// cloning nested values into an intermediate capture buffer.
    #[cfg(feature = "debugger")]
    pub fn debug_record_vars(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.record_vars
            .iter()
            .flat_map(|vars| vars.iter().map(|(key, value)| (key.as_ref(), value)))
    }

    /// Collect all `$record.<key>` entries as owned pairs (for binary
    /// spill encoding via [`RecordPayload::record_vars`]).
    pub fn record_var_pairs(&self) -> Vec<(Box<str>, Value)> {
        match &self.record_vars {
            None => Vec::new(),
            Some(m) => m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        }
    }

    /// Pre-seed `$record.<key>` defaults into this record before any
    /// per-record writer fires. Used at materialization to plant
    /// channel-supplied and Transform-declared `scope: record` defaults
    /// so init-phase reads observe the right value when the writer
    /// hasn't run yet. Existing entries are preserved (writers that
    /// fired earlier in the materialization path win).
    pub fn seed_record_vars(&mut self, seed: &IndexMap<String, Value>) {
        if seed.is_empty() {
            return;
        }
        let map = self
            .record_vars
            .get_or_insert_with(|| Box::new(IndexMap::new()));
        for (k, v) in seed {
            if map.len() >= MAX_RECORD_VARS && !map.contains_key(k.as_str()) {
                break;
            }
            map.entry(k.as_str().into()).or_insert_with(|| v.clone());
        }
    }

    // ── Fields ─────────────────────────────────────────────────────

    /// Iterator over every schema field in schema order.
    pub fn iter_all_fields(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.schema
            .columns()
            .iter()
            .enumerate()
            .map(|(i, name)| (name.as_ref(), &self.values[i]))
    }

    /// Iterator over user-declared schema fields in schema order,
    /// skipping every engine-stamped column. The default writer
    /// surface and the default projection fast path consult this
    /// iterator so engine-internal namespaces (`$ck.<field>` source
    /// correlation, `$ck.aggregate.<name>` synthetic correlation, the
    /// `$widened` `auto_widen` sidecar) do not leak into output files
    /// unless the Sink node opts in via a specific flag.
    pub fn iter_user_fields(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.schema
            .columns()
            .iter()
            .enumerate()
            .filter(|(i, _)| !self.schema.is_engine_stamped(*i))
            .map(|(i, name)| (name.as_ref(), &self.values[i]))
    }

    /// Iterator over user-declared schema fields **plus** correlation-
    /// lattice columns (`$ck.<field>` source-CK shadows and
    /// `$ck.aggregate.<name>` synthetic-CK lineage), but skipping the
    /// `auto_widen` sidecar absorber `$widened`. The Sink node's
    /// `include_correlation_keys: true` flag consults this iterator
    /// so a user opting into CK column visibility gets exactly the
    /// CK lattice — not the sidecar's `Value::Map` payload (which
    /// would surface as a JSON-encoded blob in CSV/XML writers and
    /// silently drop in fixed-width).
    ///
    /// `include_unmapped: true` is the **separate** opt-in for sidecar
    /// expansion at the Output projection layer; it routes through
    /// `Record::get(\"$widened\")` directly and expands the
    /// `Value::Map` payload to top-level columns.
    pub fn iter_user_and_correlation_fields(&self) -> impl Iterator<Item = (&str, &Value)> {
        use crate::schema::FieldMetadata;
        self.schema
            .columns()
            .iter()
            .enumerate()
            .filter(|(i, _)| match self.schema.field_metadata(*i) {
                Some(FieldMetadata::WidenedSidecar)
                | Some(FieldMetadata::SourceFile)
                | Some(FieldMetadata::SourceName)
                | Some(FieldMetadata::SourceEventTime)
                | Some(FieldMetadata::ReshapeAudit) => false,
                Some(FieldMetadata::SourceCorrelation { .. })
                | Some(FieldMetadata::AggregateGroupIndex { .. })
                | None => true,
            })
            .map(|(i, name)| (name.as_ref(), &self.values[i]))
    }

    /// Iterator over the correlation-lattice columns alone (`$ck.<field>`
    /// source-CK shadows and `$ck.aggregate.<name>` synthetic-CK lineage),
    /// in schema order.
    ///
    /// The complement of [`Record::iter_user_fields`] within
    /// [`Record::iter_user_and_correlation_fields`]. Selects on
    /// [`crate::schema::FieldMetadata`], never on a name prefix: `$` is not a
    /// reserved namespace on the input side, so a source column legitimately
    /// named `$id` or `$schema` — ordinary in JSON-Schema and MongoDB-shaped
    /// payloads — carries `FieldMetadata::None` and is a user field, not an
    /// engine one.
    pub fn iter_correlation_fields(&self) -> impl Iterator<Item = (&str, &Value)> {
        use crate::schema::FieldMetadata;
        self.schema
            .columns()
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                matches!(
                    self.schema.field_metadata(*i),
                    Some(FieldMetadata::SourceCorrelation { .. })
                        | Some(FieldMetadata::AggregateGroupIndex { .. })
                )
            })
            .map(|(i, name)| (name.as_ref(), &self.values[i]))
    }

    /// Number of schema fields.
    pub fn field_count(&self) -> usize {
        self.schema.column_count()
    }

    /// Total number of fields — identical to [`Record::field_count`]
    /// now that overflow storage no longer exists. Retained as an alias
    /// for call-site readability at heap-accounting sites.
    pub fn total_field_count(&self) -> usize {
        self.schema.column_count()
    }

    /// Estimated heap bytes owned by this record.
    ///
    /// Includes `Vec<Value>` backing store, per-value heap allocations
    /// (strings, arrays), and the `$record.<key>` IndexMap (if
    /// present). Used by `SortBuffer` for self-tracking allocation
    /// counting.
    pub fn estimated_heap_size(&self) -> usize {
        let values_heap = self.values.heap_size();
        // The `$record.<key>` vars map and any `Value::Map` field share one
        // IndexMap-backing estimator so the two accounting paths cannot drift.
        let record_vars_size = self
            .record_vars
            .as_ref()
            .map_or(0, |m| crate::value::indexmap_heap_size(m));
        values_heap + record_vars_size
    }
}

impl FieldResolver for Record {
    fn resolve(&self, name: &str) -> Option<&Value> {
        // `$record.<key>` resolves from the dedicated record-vars
        // channel. Transforms whose `declares:` entries have
        // `scope: record` write here.
        if let Some(record_var) = name.strip_prefix("$record.") {
            return self.get_record_var(record_var);
        }
        self.get(name)
    }

    fn resolve_qualified(&self, _source: &str, field: &str) -> Option<&Value> {
        self.get(field)
    }

    fn available_fields(&self) -> Vec<&str> {
        self.schema().columns().iter().map(|c| &**c).collect()
    }

    fn iter_fields(&self) -> Vec<(&str, &Value)> {
        self.iter_all_fields().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_value_at_preserves_width_and_duplicate_lookup() {
        let schema = crate::SchemaBuilder::new()
            .with_field("same")
            .with_field("same")
            .build();
        let mut record = Record::new(schema.clone(), vec![Value::Integer(1), Value::Integer(2)]);
        assert_eq!(record.take_value_at(2), None);
        assert_eq!(record.values(), &[Value::Integer(1), Value::Integer(2)]);
        assert_eq!(record.take_value_at(0), Some(Value::Integer(1)));
        assert_eq!(record.get("same"), Some(&Value::Integer(2)));
        assert_eq!(record.values(), &[Value::Null, Value::Integer(2)]);
        assert!(SharedStorage::ptr_eq(record.schema(), &schema));
    }

    fn test_schema() -> SharedStorage<Schema> {
        let cols: Vec<crate::owned_storage::OwnedKey> = vec![
            "id".into(),
            "name".into(),
            "age".into(),
            "email".into(),
            "active".into(),
        ];
        crate::owned_storage::SharedStorage::from_arc(Arc::new(Schema::new(cols)))
    }

    #[test]
    fn test_record_get_set_by_name() {
        let schema = test_schema();
        let values = vec![
            Value::Integer(1),
            Value::String("Alice".into()),
            Value::Integer(30),
            Value::String("alice@example.com".into()),
            Value::Bool(true),
        ];
        let mut record = Record::new(schema, values);

        assert_eq!(record.get("name"), Some(&Value::String("Alice".into())));

        record.set("name", Value::String("Bob".into()));
        assert_eq!(record.get("name"), Some(&Value::String("Bob".into())));
    }

    /// Structural assertion: `Record` holds exactly `schema`,
    /// `values`, `record_vars`, and `doc_ctx`. Adding or renaming a
    /// field fails compilation.
    #[test]
    fn test_record_struct_has_exactly_schema_values_record_vars_fields() {
        let schema = test_schema();
        let values = vec![Value::Null; 5];
        let rec = Record::new(schema, values);
        let Record {
            schema: _,
            values: _,
            record_vars: _,
            doc_ctx: _,
        } = rec;
    }

    /// Structural assertion: `RecordPayload` carries exactly `values`,
    /// `record_vars`, and `doc_id` — the wire shape of a spilled record.
    /// `doc_id` (not the full context) keeps the per-record spill cost a
    /// single `u64`; adding or renaming a field fails compilation, so a
    /// silent widening of the per-record payload can't slip in.
    #[test]
    fn test_record_payload_struct_has_exactly_values_record_vars_doc_id() {
        let payload = RecordPayload {
            values: vec![Value::Null; 5],
            record_vars: None,
            doc_id: DocumentId::SYNTHETIC,
        };
        let RecordPayload {
            values: _,
            record_vars: _,
            doc_id: _,
        } = payload;
    }

    #[test]
    fn test_record_set_writes_schema_slot() {
        let schema = test_schema();
        let values = vec![Value::Null; 5];
        let mut record = Record::new(schema, values);
        record.set("name", Value::String("Alice".into()));
        assert_eq!(record.get("name"), Some(&Value::String("Alice".into())),);
        assert_eq!(record.values()[1], Value::String("Alice".into()));
    }

    /// Writing an unknown field in debug panics via `debug_assert`.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "Record::set called with unknown field")]
    fn test_record_set_unknown_field_debug_panics() {
        let schema = test_schema();
        let values = vec![Value::Null; 5];
        let mut record = Record::new(schema, values);
        record.set("nonexistent", Value::Integer(1));
    }

    #[test]
    fn test_record_iter_user_fields_skips_engine_stamped() {
        use crate::schema::FieldMetadata;
        let cols: Vec<crate::owned_storage::OwnedKey> =
            vec!["employee_id".into(), "$ck.employee_id".into()];
        let meta = vec![None, Some(FieldMetadata::source_correlation("employee_id"))];
        let schema = crate::owned_storage::SharedStorage::from_arc(Arc::new(
            Schema::with_metadata(cols, meta),
        ));
        let record = Record::new(schema, vec![Value::Integer(7), Value::Integer(7)]);

        let user_fields: Vec<(&str, &Value)> = record.iter_user_fields().collect();
        assert_eq!(
            user_fields.len(),
            1,
            "engine-stamped column must be skipped"
        );
        assert_eq!(user_fields[0].0, "employee_id");

        let all_fields: Vec<(&str, &Value)> = record.iter_all_fields().collect();
        assert_eq!(all_fields.len(), 2, "iter_all_fields keeps engine-stamped");
    }

    #[test]
    fn test_record_iter_all_fields_is_schema_only() {
        let schema = test_schema();
        let values = vec![
            Value::Integer(1),
            Value::String("Alice".into()),
            Value::Integer(30),
            Value::String("alice@test.com".into()),
            Value::Bool(true),
        ];
        let record = Record::new(schema, values);

        let fields: Vec<(&str, &Value)> = record.iter_all_fields().collect();
        assert_eq!(fields.len(), 5);
        assert_eq!(fields[0].0, "id");
        assert_eq!(fields[1].0, "name");
        assert_eq!(fields[4].0, "active");
    }

    #[test]
    fn test_record_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Record>();
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "debug_assert_eq panics on mismatch")]
    fn test_record_new_length_mismatch_pad() {
        let schema = test_schema();
        let values = vec![Value::Integer(1), Value::String("Alice".into())];
        let record = Record::new(schema, values);
        assert_eq!(record.get("id"), Some(&Value::Integer(1)));
        assert_eq!(record.get("name"), Some(&Value::String("Alice".into())));
        assert_eq!(record.get("age"), Some(&Value::Null));
    }

    #[test]
    fn test_record_values_raw_access() {
        let schema = test_schema();
        let values = vec![Value::Integer(1); 5];
        let record = Record::new(schema, values);
        assert_eq!(record.values().len(), 5);
        assert_eq!(record.values()[0], Value::Integer(1));
    }

    #[test]
    fn test_record_total_field_count() {
        let schema = test_schema();
        let values = vec![Value::Null; 5];
        let record = Record::new(schema, values);
        assert_eq!(record.total_field_count(), 5);
        assert_eq!(record.field_count(), 5);
    }

    #[test]
    fn test_record_implements_field_resolver() {
        use crate::resolver::FieldResolver;

        let schema = crate::owned_storage::SharedStorage::from_arc(Arc::new(Schema::new(vec![
            "name".into(),
            "age".into(),
        ])));
        let record = Record::new(
            schema,
            vec![Value::String("Ada".into()), Value::Integer(30)],
        );
        assert_eq!(record.resolve("name"), Some(&Value::String("Ada".into())));
        assert_eq!(record.resolve("age"), Some(&Value::Integer(30)));
        assert_eq!(record.resolve("unknown"), None);

        // Qualified lookup delegates to unqualified
        assert_eq!(
            record.resolve_qualified("any_source", "name"),
            Some(&Value::String("Ada".into()))
        );

        let mut fields = record.available_fields();
        fields.sort();
        assert_eq!(fields, vec!["age", "name"]);
    }

    #[test]
    fn test_record_default_doc_ctx_is_synthetic() {
        use crate::document_context::{DocumentId, synthetic_document_context};
        let schema = test_schema();
        let record = Record::new(schema, vec![Value::Null; 5]);
        assert!(SharedStorage::ptr_eq(
            record.doc_ctx(),
            &synthetic_document_context()
        ));
        assert_eq!(record.doc_ctx().id(), DocumentId::SYNTHETIC);
    }

    #[test]
    fn test_record_set_doc_ctx_attaches_real_context() {
        use crate::document_context::{DocumentContext, DocumentId, EnvelopeRecord};
        let schema = test_schema();
        let mut record = Record::new(schema, vec![Value::Null; 5]);
        let id = DocumentId::next();
        let mut sections = IndexMap::new();
        sections.insert(
            crate::owned_storage::OwnedKey::from("Head"),
            Value::Map(crate::owned_storage::OwnedMap::from_map({
                let mut m = IndexMap::new();
                m.insert(
                    crate::owned_storage::OwnedKey::from("batch"),
                    Value::String("R-1".into()),
                );
                m
            })),
        );
        let ctx = SharedStorage::from_arc(Arc::new(DocumentContext::new(
            id,
            Arc::from("doc.xml"),
            EnvelopeRecord::from_sections(sections),
        )));
        record.set_doc_ctx(ctx.clone());
        assert!(SharedStorage::ptr_eq(record.doc_ctx(), &ctx));
        assert_eq!(record.doc_ctx().id(), id);
        assert_eq!(
            record.doc_ctx().get_section_field("Head", "batch"),
            Some(Value::String("R-1".into()))
        );
    }

    #[test]
    fn test_record_estimated_heap_size() {
        let schema = crate::owned_storage::SharedStorage::from_arc(Arc::new(Schema::new(vec![
            "name".into(),
            "value".into(),
        ])));
        let record = Record::new(
            schema,
            vec![Value::String("hello".into()), Value::Integer(42)],
        );
        let size = record.estimated_heap_size();
        // Vec backing: capacity(2) * sizeof(Value)
        let expected_backing = 2 * std::mem::size_of::<Value>();
        // Short "hello" lives inline in the FieldStr (0 heap); Integer is 0 too.
        assert_eq!(size, expected_backing);
    }

    #[test]
    fn test_record_estimated_heap_size_heap_backed_string() {
        let schema = crate::owned_storage::SharedStorage::from_arc(Arc::new(Schema::new(vec![
            "name".into(),
            "value".into(),
        ])));
        let long = "a field value that exceeds the 23-byte inline capacity of the field type";
        assert!(long.len() > crate::field_str::INLINE_CAP);
        let record = Record::new(schema, vec![Value::String(long.into()), Value::Integer(42)]);
        let size = record.estimated_heap_size();
        let expected_backing = 2 * std::mem::size_of::<Value>();
        // The heap-backed string charges its byte length on top of the Vec backing.
        assert_eq!(size, expected_backing + long.len());
    }

    /// Admits every reservation: what a clone allocates does not depend on
    /// a limit.
    struct OpenAuthority;

    impl crate::owned_storage::AllocationAuthority for OpenAuthority {
        fn try_reserve(
            self: Arc<Self>,
            owner: crate::owned_storage::OwnerId,
            layout: std::alloc::Layout,
        ) -> Result<crate::owned_storage::AllocationLease, crate::owned_storage::ResourceError>
        {
            crate::owned_storage::AllocationLease::admitted(self, owner, layout.size())
        }

        fn release(&self, _: crate::owned_storage::OwnerId, _: usize) {}

        fn check_cancelled(&self) -> Result<(), crate::owned_storage::ResourceError> {
            Ok(())
        }
    }

    /// A record holding every long-text arm, a list and a map: its clone
    /// figure counts the value slots once and every payload the copy copies
    /// or alone may keep alive, and leaves out only inline text and governed
    /// shared text, whose admission covers every alias.
    #[test]
    fn a_clone_counts_what_it_copies_or_alone_may_keep_alive() {
        use crate::field_str::FieldStr;
        use crate::owned_storage::OwnedKey;

        let run = AllocationResources::new(Arc::new(OpenAuthority));
        let scope = run.scope().expect("an open scope");
        let text = |byte: char, len: usize| byte.to_string().repeat(len);
        let (shared, unique, governed_shared, governed_unique) = (101, 203, 307, 409);
        let (element, region, note, tag) = (53, 71, 89, 37);

        let list = Value::Array(crate::owned_storage::OwnedValues::from_vec(vec![
            Value::String(text('e', element).into()),
            Value::String(text('f', element).into()),
            Value::String(text('g', element).into()),
        ]));
        let map = Value::map([
            ("region", Value::String(text('r', region).into())),
            (
                "note",
                Value::String(FieldStr::try_new(&text('n', note), &scope).expect("admitted")),
            ),
        ]);
        let schema = crate::SchemaBuilder::new()
            .with_field("inline")
            .with_field("governed_shared")
            .with_field("shared")
            .with_field("unique")
            .with_field("governed_unique")
            .with_field("list")
            .with_field("map")
            .build();
        let mut record = Record::new(
            schema,
            vec![
                Value::String("short".into()),
                Value::String(
                    FieldStr::try_new(&text('a', governed_shared), &scope).expect("admitted"),
                ),
                Value::String(text('b', shared).into()),
                Value::string_unique(&text('c', unique)),
                Value::String(
                    FieldStr::try_new_unique(&text('d', governed_unique), &scope)
                        .expect("admitted"),
                ),
                list.clone(),
                map.clone(),
            ],
        );
        record
            .set_record_var("tag", Value::String(text('t', tag).into()))
            .expect("one record variable");

        let value = std::mem::size_of::<Value>();
        let Value::Array(list_copy) = list.clone() else {
            panic!("a list")
        };
        let list_bytes = list_copy.capacity() * value + 3 * element;
        let map_copy = map.clone();
        let map_bytes = std::mem::size_of::<IndexMap<OwnedKey, Value>>()
            + crate::value::indexmap_backing_size::<OwnedKey>(
                map_copy.as_map().expect("a map").capacity(),
            )
            + "region".len()
            + region
            + "note".len();
        let vars_copy = record.clone().record_vars.expect("one record variable");
        let vars_bytes = std::mem::size_of::<IndexMap<Box<str>, Value>>()
            + crate::value::indexmap_backing_size::<Box<str>>(vars_copy.capacity())
            + "tag".len()
            + tag;
        let expected =
            7 * value + shared + unique + governed_unique + list_bytes + map_bytes + vars_bytes;

        assert_eq!(
            record.clone_allocation_bytes(&run),
            expected,
            "the value slots once, the ungoverned shared, ungoverned unique and governed \
             unique text, the list and the map with their contents, and the record \
             variables; no inline and no governed shared text the run admitted"
        );

        // Seen from a run whose ledger did not admit them, the governed
        // shared strings are kept alive by the clone with no charge there,
        // so they count at their admitted size.
        let other_run = AllocationResources::new(Arc::new(OpenAuthority));
        let admitted = |value: &Value| match value {
            Value::String(text) => text.heap_size(),
            _ => panic!("text"),
        };
        let governed_shared_admitted = admitted(&record.values()[1]);
        let note_admitted = admitted(map.as_map().expect("a map").get("note").expect("note"));
        assert!(governed_shared_admitted > governed_shared && note_admitted > note);
        assert_eq!(
            record.clone_allocation_bytes(&other_run),
            expected + governed_shared_admitted + note_admitted,
            "governed shared text another authority admitted is counted at its admitted size"
        );
    }
}
