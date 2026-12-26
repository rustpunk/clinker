//! Compressed sets of the source rows a run has delivered.

use std::collections::BTreeMap;

use clinker_plan::plan::PlanNodeId;
use roaring::RoaringTreemap;

use crate::executor::stream_event::{OutputDeliveryId, SourceRowId};

/// A set of [`SourceRowId`]s, held as one compressed bitmap per Source.
///
/// A Source numbers its rows consecutively, so a delivered row costs about one
/// bit here. A hash set would hold tens of bytes for each one, for the whole
/// run.
#[derive(Debug, Default)]
pub(crate) struct SourceRowSet(BTreeMap<PlanNodeId, RoaringTreemap>);

impl SourceRowSet {
    /// Add `row`, returning whether it was absent.
    pub(crate) fn insert(&mut self, row: SourceRowId) -> bool {
        self.0
            .entry(row.source())
            .or_default()
            .insert(row.ordinal())
    }

    /// Add every row of `other`, returning how many were absent.
    pub(crate) fn absorb(&mut self, other: Self) -> u64 {
        let mut added = 0;
        for (source, rows) in other.0 {
            let held = self.0.entry(source).or_default();
            let before = held.len();
            *held |= rows;
            added += held.len() - before;
        }
        added
    }

    /// Whether `row` is in the set.
    #[cfg(test)]
    pub(crate) fn contains(&self, row: SourceRowId) -> bool {
        self.0
            .get(&row.source())
            .is_some_and(|rows| rows.contains(row.ordinal()))
    }
}

/// A set of [`OutputDeliveryId`]s, held as one [`SourceRowSet`] per Sink.
#[derive(Debug, Default)]
pub(crate) struct OutputDeliverySet(BTreeMap<PlanNodeId, SourceRowSet>);

impl OutputDeliverySet {
    /// Add `delivery`, returning whether it was absent.
    pub(crate) fn insert(&mut self, delivery: OutputDeliveryId) -> bool {
        self.0
            .entry(delivery.consumer())
            .or_default()
            .insert(delivery.row())
    }

    /// Add every delivery of `other`.
    pub(crate) fn absorb(&mut self, other: Self) {
        for (consumer, rows) in other.0 {
            self.0.entry(consumer).or_default().absorb(rows);
        }
    }

    /// Whether `delivery` is in the set.
    #[cfg(test)]
    pub(crate) fn contains(&self, delivery: OutputDeliveryId) -> bool {
        self.0
            .get(&delivery.consumer())
            .is_some_and(|rows| rows.contains(delivery.row()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_plan::plan::EntityRef;

    fn row(source: usize, ordinal: u64) -> SourceRowId {
        SourceRowId::new(PlanNodeId::new(source), ordinal)
    }

    #[test]
    fn rows_are_distinct_by_source_and_ordinal() {
        let mut rows = SourceRowSet::default();
        assert!(rows.insert(row(1, 5)));
        assert!(!rows.insert(row(1, 5)));
        assert!(rows.insert(row(2, 5)));
        assert!(rows.insert(row(1, u64::MAX)));
        assert!(rows.contains(row(1, u64::MAX)));
        assert!(!rows.contains(row(2, u64::MAX)));
    }

    #[test]
    fn absorbing_counts_only_the_rows_not_already_held() {
        let mut held = SourceRowSet::default();
        for ordinal in 1..=100 {
            held.insert(row(1, ordinal));
        }
        let mut other = SourceRowSet::default();
        for ordinal in 91..=120 {
            other.insert(row(1, ordinal));
        }
        other.insert(row(2, 1));
        assert_eq!(held.absorb(other), 21);
        assert!(held.contains(row(1, 120)) && held.contains(row(2, 1)));
    }

    #[test]
    fn deliveries_keep_the_sink_that_received_the_row() {
        let (first, second) = (PlanNodeId::new(8), PlanNodeId::new(9));
        let mut held = OutputDeliverySet::default();
        assert!(held.insert(OutputDeliveryId::new(row(1, 5), first)));
        assert!(!held.insert(OutputDeliveryId::new(row(1, 5), first)));
        let mut other = OutputDeliverySet::default();
        assert!(other.insert(OutputDeliveryId::new(row(1, 5), second)));
        held.absorb(other);
        assert!(held.contains(OutputDeliveryId::new(row(1, 5), second)));
        assert!(!held.contains(OutputDeliveryId::new(row(1, 6), second)));
    }
}
