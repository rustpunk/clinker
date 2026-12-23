//! Repartition sealed private frames, preserving the original event position.
//! No operator sees a partial partition or an unverified upstream prefix.
use super::transcript::{Atom, Row};
use super::{
    Batch, BatchPages, Error, EvalContext, PlanNode, Record, Requester, Rows, SourceRowId,
};
use crate::executor::{cull_dispatch::preview as cull, reshape_dispatch::preview};
use clinker_plan::runtime_error::MemorySurface;
use clinker_record::{GroupByKey, Value};
use indexmap::IndexMap;

struct Group {
    rows: Rows,
    heap: usize,
}

type Groups = IndexMap<Vec<GroupByKey>, Box<Group>>;

// The frame already bounds all copied string and key bytes. Charge slots
// for restored values and the temporary arrays used to build containers.
// Each map or record variable also needs ordered entries and a hash index,
// including the minimum allocation and the old table during growth.
fn restore_bytes(row: &Row<'_>, frame: usize) -> Result<usize, Error> {
    let mut bytes = frame.checked_mul(2).ok_or(Error::Budget)?;
    let entry = size_of::<(Box<str>, Value, u64, usize)>() + 1;
    let mut map_slots = row.variables.clone().count();
    for field in row.fields.clone().chain(row.variables.clone()) {
        for atom in field.atoms {
            bytes = bytes
                .checked_add(2 * size_of::<Value>() + 2 * size_of::<usize>())
                .ok_or(Error::Budget)?;
            if matches!(atom, Atom::Key(_)) {
                map_slots = map_slots.checked_add(1).ok_or(Error::Budget)?;
            }
        }
    }
    bytes
        .checked_add(map_slots.checked_mul(6 * entry).ok_or(Error::Budget)?)
        .ok_or(Error::Budget)
}

enum Operation<'a> {
    Reshape(preview::Evaluator<'a>),
    Cull(cull::Evaluator<'a>),
}

pub(super) fn dispatch(
    node: &PlanNode,
    input: &Rows,
    batch: &Batch<'_>,
    base: &EvalContext<'_>,
    mut emit: impl FnMut(Record, SourceRowId, Option<u64>, bool) -> Result<(), Error>,
) -> Result<(), Error> {
    let (fields, surface, mut op) = match node {
        PlanNode::Reshape { config, .. } => (
            &config.partition_by,
            MemorySurface::ReshapeGroups,
            Operation::Reshape(preview::Evaluator::bind(node, batch.budget)?),
        ),
        PlanNode::Cull { config, .. } => (
            &config.partition_by,
            MemorySurface::CullGroups,
            Operation::Cull(cull::Evaluator::bind(node, batch.budget)?),
        ),
        _ => return Err(Error::Unsupported),
    };
    // Admission accounts for every reservation. The shared process also
    // holds caller-owned snapshots and allocator pages outside the ledger.
    // Sample at phase boundaries and while long collections are growing.
    let check = || {
        batch
            .budget
            .check_hard_limit(node.name(), surface.clone(), Requester::governed(), 0)
            .map_err(|_| Error::Budget)
    };
    check()?;
    const SAMPLE_EVERY: usize = 64;
    let mut ticks = 0usize;
    let mut sample = || {
        ticks = ticks.wrapping_add(1);
        if ticks.is_multiple_of(SAMPLE_EVERY) {
            check()?;
        }
        Ok::<_, Error>(())
    };
    let mut held = batch
        .budget
        .reserve(0, Requester::governed())
        .map_err(|_| Error::Budget)?;
    let mut groups = Groups::new();
    // A single restoration is live during collection. Keep its high-water
    // grant through reload, when the group reservation covers retained rows.
    let mut scratch = batch
        .budget
        .reserve(0, Requester::governed())
        .map_err(|_| Error::Budget)?;
    input.visit_frames(
        batch,
        |row, len| {
            let needed = restore_bytes(row, len)? as u64;
            if needed > scratch.bytes() {
                scratch
                    .try_grow(needed - scratch.bytes())
                    .map_err(|_| Error::Budget)?;
            }
            Ok(())
        },
        |record, _, _, frame| {
            let key_bytes = preview::key_bytes(&record, fields)?;
            let key_charge = batch
                .budget
                .reserve(key_bytes as u64, Requester::governed())
                .map_err(|_| Error::Budget)?;
            let key = match &op {
                Operation::Reshape(_) => preview::key(&record, fields),
                Operation::Cull(cull) => cull.key(&record)?,
            };
            let group = if let Some(existing) = groups.get_mut(&key) {
                drop(key);
                existing
            } else {
                // Reserve the key and directory before insertion. Cover growth
                // of both the ordered entries and the hash index during resize.
                let entry = size_of::<(Vec<GroupByKey>, Box<Group>)>() + 3 * size_of::<usize>();
                let bytes = BatchPages::indirect_bytes(batch.root)
                    .checked_add(size_of::<Group>() + 4 * entry)
                    .and_then(|v| v.checked_add(key_bytes))
                    .ok_or(Error::Budget)?;
                held.try_grow(bytes as u64).map_err(|_| Error::Budget)?;
                groups.try_reserve(1).map_err(|_| Error::Budget)?;
                let pages = if let Some((_, previous)) = groups.last() {
                    previous.rows.pages.sibling_partition(
                        batch.root,
                        groups
                            .len()
                            .is_multiple_of(BatchPages::PARTITIONS_PER_CONSUMER),
                    )?
                } else {
                    held.try_grow(BatchPages::PARTITION_FILE_BYTES as u64)
                        .map_err(|_| Error::Budget)?;
                    BatchPages::first_partition(
                        batch.budget.clone(),
                        batch.root,
                        batch.revoked.clone(),
                    )?
                };
                groups.entry(key).or_insert_with(|| {
                    Box::new(Group {
                        rows: Rows {
                            pages,
                            schema: input.schema.clone(),
                        },
                        heap: 0,
                    })
                })
            };
            drop(key_charge);
            group.heap = group
                .heap
                .checked_add(record.estimated_heap_size())
                .ok_or(Error::Budget)?;
            group.rows.pages.append(frame)?;
            sample()
        },
    )?;
    for group in groups.values() {
        (batch.poll)()?;
        group.rows.pages.seal()?;
    }
    check()?;
    for (key, group) in groups {
        (batch.poll)()?;
        let count = group.rows.pages.len()?;
        let bytes = match &op {
            Operation::Reshape(e) => e.workspace_bytes(count, group.heap)?,
            Operation::Cull(e) => e.workspace_bytes(count, group.heap)?,
        };
        let _workspace = batch
            .budget
            .reserve(bytes as u64, Requester::governed())
            .map_err(|_| Error::Budget)?;
        let mut ordered = Vec::new();
        ordered
            .try_reserve_exact(count)
            .map_err(|_| Error::Budget)?;
        group.rows.visit(batch, |record, id, sequence| {
            ordered.push((record, (id, Some(sequence))));
            sample()
        })?;
        drop(group);
        (batch.poll)()?;
        let (output, removed) = match &mut op {
            Operation::Reshape(e) => (e.evaluate(base, ordered)?, false),
            Operation::Cull(e) => {
                let removed = e.decide(&mut ordered, &key, batch.budget, base, batch.poll)?;
                (ordered, removed)
            }
        };
        // Catch large materialized groups before handing any rows to the
        // next operator. Small groups share the periodic sample above.
        if count >= SAMPLE_EVERY {
            check()?;
        }
        for (record, (id, parent)) in output {
            (batch.poll)()?;
            emit(record, id, parent, removed)?;
            sample()?;
        }
    }
    (batch.poll)()?;
    check()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::debugger::transcript::{self, Event, Origin, Position, View};
    use clinker_record::SchemaBuilder;

    #[test]
    fn restore_estimate_covers_nested_values_and_private_variables() {
        let schema = SchemaBuilder::new().with_field("payload").build();
        let nested = Value::map([("code", Value::from("ABC")), ("amount", Value::Integer(7))]);
        let mut record = Record::new(schema.clone(), vec![Value::map([("nested", nested)])]);
        record
            .set_record_var("private", Value::from("temporary"))
            .unwrap();
        let mut frame = [0; 4096];
        let size = transcript::encode(
            &mut frame,
            Position {
                sequence: 0,
                port: 0,
                parent: None,
            },
            Event::Row(
                Origin {
                    source: 0,
                    ordinal: 1,
                },
                &record,
            ),
        )
        .unwrap();
        let (_, View::Row(_, row)) = transcript::decode(&frame[..size]).unwrap() else {
            panic!()
        };
        assert!(matches!(
            restore_bytes(&row, usize::MAX),
            Err(Error::Budget)
        ));
        let charge = restore_bytes(&row, size).unwrap();
        let restored = transcript::restore_input(row, &schema, 128).unwrap();
        assert!(charge >= restored.estimated_heap_size());
    }

    #[cfg(feature = "bench-alloc")]
    #[test]
    #[ignore = "requires an isolated process with bench-alloc and debugger"]
    fn measured_restoration_fits_the_frame_reservation() {
        use crate::executor::debugger::batch::TEST_HEAP;
        use clinker_bench_support::alloc::Region;
        use clinker_record::owned_storage::OwnedValues;

        let schema = SchemaBuilder::new().with_field("payload").build();
        for count in [1, 4, 17, 128] {
            let entries = (0..count).map(|i| (format!("label_{i}"), Value::from("abc")));
            let nested = Value::Array(OwnedValues::from_vec(vec![
                Value::map(entries),
                Value::from("x".repeat(4096)),
            ]));
            let mut record = Record::new(schema.clone(), vec![nested]);
            for i in 0..count.min(64) {
                record
                    .set_record_var(&format!("private_{i}"), Value::Integer(i))
                    .unwrap();
            }
            let mut frame = vec![0; 65536];
            let size = transcript::encode(
                &mut frame,
                Position {
                    sequence: 0,
                    port: 0,
                    parent: None,
                },
                Event::Row(
                    Origin {
                        source: 0,
                        ordinal: 1,
                    },
                    &record,
                ),
            )
            .unwrap();
            let decoding = Region::new(&TEST_HEAP);
            let (_, View::Row(_, row)) = transcript::decode(&frame[..size]).unwrap() else {
                panic!()
            };
            let grant = restore_bytes(&row, size).unwrap();
            let before = decoding.change().bytes_alloc;
            let restored = transcript::restore_input(row, &schema, 2048).unwrap();
            let requested = decoding.change().bytes_alloc;
            eprintln!("entries={count} before={before} requested={requested} grant={grant}");
            assert_eq!(before, 0);
            assert!(requested <= grant);
            assert_eq!(record.get("payload"), restored.get("payload"));
        }
    }
}
