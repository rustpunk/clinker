//! Keep immutable virtual inputs alive for the finite lease. A fresh run
//! must reproduce the baseline before a newly compiled target may execute.
use super::*;
use crate::executor::debugger::{
    batch::{Batch, Output},
    display,
};
use crate::pipeline::memory::walk::{WalkContextGuard, WalkReclaimSet, WalkSpillSettings};
use std::{cell::RefCell, rc::Rc, time::Instant};

mod evidence;
use crate::executor::{SourceRowId, combine_dispatch::preview::Watch};
pub use evidence::{BatchOperation, JoinStops, MultiSummary};

#[derive(Clone)]
struct Pool {
    #[cfg(test)]
    cancel_after_new_spill: Option<u64>,
    budget: Arc<MemoryArbitrator>,
    reclaim: Rc<RefCell<WalkReclaimSet>>,
}
impl Pool {
    fn enter(&self) -> WalkContextGuard {
        WalkContextGuard::install(&self.budget, self.reclaim.clone())
    }
}

/// Private accounting for an authorized multi-input capture.
pub struct MultiStorageReport {
    /// Hard limit shared by the retained baseline and its replays.
    pub limit_bytes: u64,
    /// This output's currently charged pages.
    pub resident_bytes: u64,
    /// This output's maximum charged pages.
    pub peak_page_bytes: u64,
    /// Private bytes written by this output.
    pub spill_bytes: u64,
    /// Total current ledger charge including other live outputs.
    pub charged_bytes: u64,
    /// Live spill quota in use across this replay family.
    pub live_spill_bytes: u64,
    /// Cumulative private bytes written, including already released streams.
    pub written_bytes: u64,
}

/// Parent positions within the original complete input pages of one direct join.
/// Indices in each pair correspond to compiled input order. Values are one-based,
/// with zero denoting a lookup miss. Never apply these links to edited rows.
pub struct JoinLinks {
    /// Zero-based input arm that drives the join.
    pub driver: usize,
    rows: [[u8; 2]; 100],
    count: usize,
}

impl JoinLinks {
    /// One pair for each original output event, in execution order.
    pub fn rows(&self) -> &[[u8; 2]] {
        &self.rows[..self.count]
    }
}

/// Private finite batch with verified source bindings and a fixed deadline.
pub struct MultiCapture<'a> {
    bound: &'a InputSet<'a>,
    scope: Scope,
    revision: [u8; 32],
    until: Instant,
    operation: BatchOperation,
    output: Option<Output>,
    pool: Pool,
}

impl<'a> InputSet<'a> {
    fn poll(&self, access: &Access<'_>, until: Instant) -> Result<(), Error> {
        if self.selection.host.revoked.0.is_requested() {
            return Err(Error::Denied);
        }
        if access.cancel.0.is_requested() {
            return Err(Error::Cancelled);
        }
        if Instant::now() >= until {
            return Err(Error::Expired);
        }
        Ok(())
    }

    fn execute(
        &self,
        access: &Access<'_>,
        until: Instant,
        pool: &Pool,
        retain: Retention<'_>,
        scratch: &mut [u8],
    ) -> Result<Output, Error> {
        self.poll(access, until)?;
        let s = self.selection;
        let mut vars = s
            .program
            .plan
            .config()
            .pipeline
            .vars
            .as_ref()
            .map(clinker_plan::config::convert_vars)
            .unwrap_or_default();
        vars.extend(s.program.variables.static_vars.clone());
        let _walk = pool.enter();
        // Measure from the edited execution's own entry. Baseline verification
        // can spill too, so it must neither arm nor satisfy this test trigger.
        #[cfg(test)]
        let interrupt = pool
            .cancel_after_new_spill
            .filter(|_| matches!(retain, Retention::Output))
            .map(|extra| pool.budget.cumulative_spill_bytes() + extra);
        let run = Batch {
            strategy: s.program.plan.config().error_handling.strategy,
            steps: &s.steps,
            inputs: &self.inputs,
            vars,
            budget: &pool.budget,
            root: s.host.root,
            revoked: s.host.revoked.0.clone(),
            retain: !matches!(retain, Retention::Digest),
            atoms: s.host.budget.atoms.get(),
            limits: s.host.budget.limits,
            poll: &|| {
                #[cfg(test)]
                if interrupt.is_some_and(|limit| pool.budget.cumulative_spill_bytes() > limit) {
                    access.cancel.request();
                }
                self.poll(access, until)
            },
        }
        .run(
            scratch,
            matches!(retain, Retention::WithInputs),
            match retain {
                Retention::Join(watch) => Some(watch),
                _ => None,
            },
        );
        scratch.fill(0);
        run
    }

    /// Capture an admitted finite batch. The access revision represents the
    /// whole ordered source manifest. Keep the input grants live and recheck
    /// all of them before every subsequent operation.
    pub fn capture(
        &'a self,
        access: &Access<'_>,
        scratch: &mut [u8],
    ) -> Result<MultiCapture<'a>, Error> {
        scratch.fill(0);
        self.capture_with_budget(
            access,
            scratch,
            Instant::now(),
            self.selection.host.resources(access)?.budget,
        )
    }

    /// Capture a direct Combine while observing one authorized source
    /// and one-based ordinal on the driving side. Require permission for
    /// match multiplicity and filter outcomes across both inputs. No
    /// counts are returned on failure. These observations apply only to
    /// this execution and cannot be used to authorize replay.
    pub fn capture_following_join(
        &'a self,
        access: &Access<'_>,
        source: &AuthoredNodeAddress,
        ordinal: NonZeroU64,
        scratch: &mut [u8],
    ) -> Result<(MultiCapture<'a>, JoinStops), Error> {
        scratch.fill(0);
        let started = Instant::now();
        let budget = self.selection.host.resources(access)?.budget;
        let steps = &self.selection.steps;
        if !matches!(steps.last().map(|s| s.node), Some(PlanNode::Combine { .. })) {
            return Err(Error::Unsupported);
        }
        self.driver_key(source, ordinal)?;
        let step = steps
            .iter()
            .find(|s| &s.address == source)
            .ok_or(Error::Denied)?;
        let mut watch = Watch {
            driver: SourceRowId::new(step.node.id(), ordinal.get()),
            stops: JoinStops::default(),
        };
        let capture = self.capture_retained(
            access,
            scratch,
            started,
            budget,
            Retention::Join(&mut watch),
        )?;
        capture.check(access)?;
        Ok((capture, watch.stops))
    }

    fn capture_with_budget(
        &'a self,
        access: &Access<'_>,
        scratch: &mut [u8],
        started: Instant,
        budget: Arc<MemoryArbitrator>,
    ) -> Result<MultiCapture<'a>, Error> {
        self.capture_retained(access, scratch, started, budget, Retention::Output)
    }

    /// Keep the sealed streams consumed by the selected stage for the original
    /// pause only. All retained pages share the capture budget and lease.
    pub fn capture_with_ingress(
        &'a self,
        access: &Access<'_>,
        scratch: &mut [u8],
    ) -> Result<MultiCapture<'a>, Error> {
        scratch.fill(0);
        self.capture_retained(
            access,
            scratch,
            Instant::now(),
            self.selection.host.resources(access)?.budget,
            Retention::WithInputs,
        )
    }

    fn capture_retained(
        &'a self,
        access: &Access<'_>,
        scratch: &mut [u8],
        started: Instant,
        budget: Arc<MemoryArbitrator>,
        retention: Retention<'_>,
    ) -> Result<MultiCapture<'a>, Error> {
        let until = started
            .checked_add(self.selection.host.budget.lifetime)
            .ok_or(Error::Budget)?;
        let pool = Pool {
            #[cfg(test)]
            cancel_after_new_spill: None,
            budget,
            reclaim: Rc::new(RefCell::new(WalkReclaimSet::new(WalkSpillSettings {
                spill_root: Arc::from(self.selection.host.root),
                spill_compress: clinker_plan::config::CompressMode::Auto,
                batch_size: 1,
            }))),
        };
        let output = self.execute(access, until, &pool, retention, scratch)?;
        Ok(MultiCapture {
            bound: self,
            operation: BatchOperation::Capture,
            pool,
            scope: access.scope,
            revision: access.revision,
            until,
            output: Some(output),
        })
    }
}

enum RelatedTarget {
    Edit,
    Downstream,
}

enum Retention<'a> {
    Join(&'a mut Watch),
    Digest,
    Output,
    WithInputs,
}

enum Association<'a> {
    RouteFailures(Option<(&'a AuthoredNodeAddress, NonZeroU64)>),
    Outcomes(Option<(&'a AuthoredNodeAddress, NonZeroU64)>),
    Ingress,
    Hidden,
    All,
    Driver(&'a AuthoredNodeAddress, NonZeroU64),
}

// Fixed scratch for the visible page only. A private input sequence never
// leaves the engine, even when projection stops on a partial row.
struct TriggerIndex {
    // Original event positions are one-based, so zero means no link.
    originals: [Option<u64>; 100],
    links: [u8; 100],
}

impl TriggerIndex {
    fn observe(&mut self, event: usize, parent: Option<u64>, fields: transcript::Entries<'_>) {
        use clinker_plan::config::pipeline_node::RESHAPE_SYNTHETIC_COLUMN;
        let Some(sequence) = parent else { return };
        let Some(mut audit) = fields.into_iter().find(|f| {
            f.name == RESHAPE_SYNTHETIC_COLUMN && matches!(f.role, transcript::Role::ReshapeAudit)
        }) else {
            return;
        };
        match audit.atoms.next() {
            Some(transcript::Atom::Bool(false)) => self.originals[event] = Some(sequence),
            Some(transcript::Atom::Bool(true)) => {
                // Reshape emits the original group before any child. Both
                // carry the identity of the same immediate incoming frame.
                if let Some(i) = self.originals[..event]
                    .iter()
                    .position(|id| *id == Some(sequence))
                {
                    self.links[event] = (i + 1) as u8;
                }
            }
            _ => {}
        }
    }
}

enum Index<'a> {
    Trigger(&'a mut TriggerIndex),
    Group(&'a mut GroupIndex),
}

// Both admitted operators emit each incoming event once, with Reshape
// optionally adding children. Cull partitions that complete set across
// ports. Sorting unique immediate parents recovers the incoming order for
// this driver, even after grouping, without exposing private sequence gaps.
#[derive(Default)]
struct GroupIndex {
    events: [(u64, bool); 8],
    count: usize,
    incomplete: bool,
}

impl GroupIndex {
    fn observe(&mut self, parent: Option<u64>, visible: bool) {
        if let (Some(slot), Some(parent)) = (self.events.get_mut(self.count), parent) {
            *slot = (parent, visible);
            self.count += 1;
        } else {
            self.incomplete = true;
        }
    }

    fn finish(&self, end: End) -> Option<[u8; 8]> {
        if end != End::Complete || self.incomplete || self.count == 0 {
            return None;
        }
        let mut links = [0; 8];
        let mut parents = [0; 8];
        let events = &self.events[..self.count];
        for (slot, event) in parents.iter_mut().zip(events) {
            *slot = event.0;
        }
        let parents = &mut parents[..self.count];
        parents.sort_unstable();
        for (slot, (id, _)) in links.iter_mut().zip(events.iter().filter(|e| e.1)) {
            let mut rank = 1;
            for pair in parents.windows(2) {
                if pair[0] >= *id {
                    break;
                }
                if pair[0] != pair[1] {
                    rank += 1;
                }
            }
            *slot = rank;
        }
        Some(links)
    }
}

impl MultiCapture<'_> {
    /// Drop private output records and return their memory grant.
    pub fn release(&mut self) {
        self.output = None;
    }

    fn check(&self, access: &Access<'_>) -> Result<&Output, Error> {
        if access.scope != self.scope {
            return Err(Error::Denied);
        }
        if access.revision != self.revision {
            return Err(Error::Incompatible);
        }
        self.bound.poll(access, self.until)?;
        self.output.as_ref().ok_or(Error::Released)
    }

    /// Authorize all input and output associations before reading private usage.
    pub fn storage_report(&self, access: &Access<'_>) -> Result<MultiStorageReport, Error> {
        self.check(access)?.usage()
    }

    /// Reproduce all admitted stages against the exact frozen input set.
    pub fn verify(&self, access: &Access<'_>, scratch: &mut [u8]) -> Result<(), Error> {
        scratch.fill(0);
        let original = self.check(access)?;
        {
            let _walk = self.pool.enter();
            original.visit(|_| self.bound.poll(access, self.until))?;
        }
        let fresh =
            self.bound
                .execute(access, self.until, &self.pool, Retention::Digest, scratch)?;
        if fresh.digest != original.digest {
            return Err(Error::Diverged);
        }
        Ok(())
    }

    /// Verify the original and run the edited graph only if its named target,
    /// source identities, revisions and exact input records still agree.
    pub fn replay<'b>(
        &self,
        access: &Access<'_>,
        edited: &'b InputSet<'b>,
        scratch: &mut [u8],
    ) -> Result<MultiCapture<'b>, Error> {
        self.related(access, edited, scratch, RelatedTarget::Edit)
    }

    /// Reproduce the paused capture and inspect a downstream selection in
    /// the same compiled program. Only a chain of unary stages may extend
    /// the original selection. The host must authorize the requested path
    /// and bind the same complete inputs. The deadline, memory arbitrator,
    /// reclaim set and spill quota remain shared with the paused capture.
    pub fn capture_downstream<'b>(
        &self,
        access: &Access<'_>,
        downstream: &'b InputSet<'b>,
        scratch: &mut [u8],
    ) -> Result<MultiCapture<'b>, Error> {
        self.related(access, downstream, scratch, RelatedTarget::Downstream)
    }

    fn related<'b>(
        &self,
        access: &Access<'_>,
        next: &'b InputSet<'b>,
        scratch: &mut [u8],
        target: RelatedTarget,
    ) -> Result<MultiCapture<'b>, Error> {
        scratch.fill(0);
        self.check(access)?;
        let a = self.bound.selection;
        let b = next.selection;
        if !Arc::ptr_eq(&a.host.identity, &b.host.identity) {
            return Err(Error::Denied);
        }
        let compatible = match target {
            RelatedTarget::Edit => a.same_target(b),
            RelatedTarget::Downstream => {
                std::ptr::eq(a.program, b.program)
                    && b.steps.len() > a.steps.len()
                    && a.steps.iter().zip(&b.steps).all(|(old, new)| {
                        std::ptr::eq(old.node, new.node) && old.address == new.address
                    })
                    && b.steps[a.steps.len()..].iter().all(|node| {
                        matches!(
                            node.node,
                            PlanNode::Transform { .. }
                                | PlanNode::Route { .. }
                                | PlanNode::Reshape { .. }
                                | PlanNode::Cull { .. }
                        )
                    })
            }
        };
        if !compatible || a.sources.len() != b.sources.len() {
            return Err(Error::Incompatible);
        }
        for (i, input) in self.bound.inputs.iter().enumerate() {
            let j = next
                .inputs
                .iter()
                .position(|s| s.source == input.source)
                .ok_or(Error::Incompatible)?;
            if input.revision != next.inputs[j].revision || self.bound.digests[i] != next.digests[j]
            {
                return Err(Error::Incompatible);
            }
        }
        self.verify(access, scratch)?;
        let output = next.execute(access, self.until, &self.pool, Retention::Output, scratch)?;
        Ok(MultiCapture {
            bound: next,
            operation: match target {
                RelatedTarget::Edit => BatchOperation::Replay,
                RelatedTarget::Downstream => BatchOperation::Downstream,
            },
            pool: self.pool.clone(),
            scope: self.scope,
            revision: self.revision,
            until: self.until,
            output: Some(output),
        })
    }

    /// Compiled output names in display terminal order. Resolve a name
    /// independently on both sides of an edit before issuing field grants.
    pub fn terminals(&self, access: &Access<'_>) -> Result<&[Option<&str>], Error> {
        self.check(access)?;
        Ok(&self.bound.selection.terminals)
    }

    /// Whether the compiled target is a Reshape or Cull. Use this to choose
    /// group inspection independently of field grants shared by other stages.
    /// This does not authorize any audit fields or record links.
    pub fn is_group_target(&self, access: &Access<'_>) -> Result<bool, Error> {
        self.check(access)?;
        Ok(matches!(
            self.bound
                .selection
                .steps
                .last()
                .ok_or(Error::Incomplete)?
                .node,
            PlanNode::Reshape { .. } | PlanNode::Cull { .. }
        ))
    }

    /// Show only explicitly granted fields on one target output.
    pub fn inspect<'b>(
        &self,
        access: &Access<'_>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(access, display, Association::Hidden, false, None, output)
    }

    /// Also include driving source name and per-source ordinal. Requires
    /// authorization for all source associations. Lookup associations are withheld.
    pub fn inspect_with_origins<'b>(
        &self,
        access: &Access<'_>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(access, display, Association::All, false, None, output)
    }

    /// Show descendants of one authorized driving record. The ordinal is
    /// one-based within the named source. Apply display limits only to those
    /// events and verify the whole sealed stream. An empty projection does
    /// not explain why a row is absent.
    pub fn inspect_origin<'b>(
        &self,
        access: &Access<'_>,
        source: &AuthoredNodeAddress,
        ordinal: NonZeroU64,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(
            access,
            display,
            Association::Driver(source, ordinal),
            false,
            None,
            output,
        )
    }

    /// Include the source and ordinal for each matched lookup alongside
    /// the driving source. Requires authorization for both associations
    /// across every input. Only a direct join emission records its lookup.
    /// A source ordinal can contribute more than once and does not identify
    /// an intermediate row. An absent lookup supplies no rejection reason.
    pub fn inspect_parents<'b>(
        &self,
        access: &Access<'_>,
        driver: Option<(&AuthoredNodeAddress, NonZeroU64)>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        let association = match driver {
            Some((source, ordinal)) => Association::Driver(source, ordinal),
            None => Association::All,
        };
        self.project(access, display, association, true, None, output)
    }

    /// Like inspect_parents, including filtered and rejected transform inputs.
    /// Requires explicit permission for outcome categories as well as every
    /// source and lookup association. Stops never carry cells or diagnostics.
    pub fn inspect_outcomes<'b>(
        &self,
        access: &Access<'_>,
        driver: Option<(&AuthoredNodeAddress, NonZeroU64)>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(
            access,
            display,
            Association::Outcomes(driver),
            true,
            None,
            output,
        )
    }

    /// Inspect only rejected route evaluations. Requires permission for the
    /// entire route, reason categories and all driving source associations.
    /// Failure events have no terminal, lookup, cells or diagnostic text.
    pub fn inspect_route_failures<'b>(
        &self,
        access: &Access<'_>,
        driver: Option<(&AuthoredNodeAddress, NonZeroU64)>,
        limit: NonZeroU64,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(
            access,
            Display {
                terminal: 0,
                grants: &[],
                limit,
            },
            Association::RouteFailures(driver),
            false,
            None,
            output,
        )
    }

    /// Project up to 100 events with the same authorization requirements as
    /// `inspect_parents`, plus explicit host permission for trigger links.
    /// Only a direct Reshape and a grant for its synthetic flag can supply
    /// links. Entry i is the one-based original event on this page for child
    /// i (zero-based), or zero when no link is established. Never reuse the
    /// array for another page, capture or terminal.
    pub fn inspect_with_triggers<'b>(
        &self,
        access: &Access<'_>,
        driver: Option<(&AuthoredNodeAddress, NonZeroU64)>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<(Page<'b>, [u8; 100]), Error> {
        if display.limit.get() > 100 {
            output.fill(0);
            return Err(Error::Budget);
        }
        let association = match driver {
            Some((source, ordinal)) => Association::Driver(source, ordinal),
            None => Association::All,
        };
        let mut index = TriggerIndex {
            originals: [None; 100],
            links: [0; 100],
        };
        let page = self.project(
            access,
            display,
            association,
            true,
            Some(Index::Trigger(&mut index)),
            output,
        )?;
        Ok((page, index.links))
    }

    /// Inspect a direct Reshape or Cull for one driver with permission to
    /// link events across all its ports. Requires the grants of inspect_parents
    /// and the synthetic audit grant for every output. The optional array maps
    /// displayed events to one-based incoming positions for this driver only.
    /// Discard all links unless all output pages and the input are complete
    /// for the same frozen execution. At most eight events across all ports.
    pub fn inspect_group_history<'b>(
        &self,
        access: &Access<'_>,
        driver: (&AuthoredNodeAddress, NonZeroU64),
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<(Page<'b>, Option<[u8; 8]>), Error> {
        let mut index = GroupIndex::default();
        let page = self.project(
            access,
            display,
            Association::Driver(driver.0, driver.1),
            true,
            Some(Index::Group(&mut index)),
            output,
        )?;
        let links = index.finish(page.end);
        Ok((page, links))
    }

    /// Stream proven misses in original one-based driver page order. The
    /// caller must authorize both input associations and the miss decisions.
    /// Use only on the paused original, never on edited rows. The same fixed
    /// map as filtered matches is absent outside direct joins and when an
    /// input exceeds 100 events. An empty iterator means no confirmed miss.
    pub fn retained_join_misses(
        &self,
        access: &Access<'_>,
    ) -> Result<Option<impl Iterator<Item = (u8, JoinMiss)> + '_>, Error> {
        let output = self.check(access)?;
        Ok(output.join_decisions()?.map(|rows| {
            rows.iter()
                .enumerate()
                .filter_map(|(driver, row)| row.miss().map(|decision| (driver as u8 + 1, decision)))
        }))
    }

    /// List the matched pairs filtered by the original paused Combine.
    /// Authorize filter decisions and both input relationships separately.
    /// Each pair is (driver, lookup) in one-based input page positions,
    /// ordered by driver then lookup. These are not source ordinals.
    /// No field values are included. Returns None outside a direct join or
    /// if either input exceeds 100 rows. Never use this for edited outputs.
    pub fn retained_filtered_matches(
        &self,
        access: &Access<'_>,
    ) -> Result<Option<impl Iterator<Item = (u8, u8)> + '_>, Error> {
        let output = self.check(access)?;
        Ok(output.join_decisions()?.map(|rows| {
            rows.iter().enumerate().flat_map(|(driver, &bits)| {
                let mut remaining = bits.filtered_pairs();
                std::iter::from_fn(move || {
                    if remaining == 0 {
                        return None;
                    }
                    let lookup = remaining.trailing_zeros();
                    remaining &= remaining - 1;
                    Some((driver as u8 + 1, lookup as u8 + 1))
                })
            })
        }))
    }

    /// Link a direct join's original outputs to both retained inputs. The host
    /// must authorize both source associations and their event relationships.
    /// Use only with complete, unfiltered pages from this same paused capture.
    /// Return no links for other operators or if any stream exceeds 100 rows.
    pub fn retained_join_links(&self, access: &Access<'_>) -> Result<Option<JoinLinks>, Error> {
        let output = self.check(access)?;
        let selection = self.bound.selection;
        let Some(PlanNode::Combine {
            driving_input,
            combine_inputs: Some(inputs),
            ..
        }) = selection.steps.last().map(|s| s.node)
        else {
            return Ok(None);
        };
        let (sizes, count) = output.join_sizes()?;
        if count > 100 || sizes.iter().any(|&n| n > 100) {
            return Ok(None);
        }
        let driver = inputs
            .get_index_of(driving_input)
            .filter(|&i| i < 2)
            .ok_or(Error::Incompatible)?;
        let mut result = JoinLinks {
            driver,
            rows: [[0; 2]; 100],
            count,
        };
        let _walk = self.pool.enter();
        let mut sequences = [[0; 100]; 2];
        for i in 0..2 {
            let mut seen = 0;
            output.visit_input(i, |bytes| {
                self.bound.poll(access, self.until)?;
                let (pos, transcript::View::Row(..)) =
                    transcript::decode(bytes).map_err(|_| Error::Incompatible)?
                else {
                    return Err(Error::Incompatible);
                };
                if seen >= sizes[i] || (seen > 0 && sequences[i][seen - 1] >= pos.sequence) {
                    return Err(Error::Incompatible);
                }
                sequences[i][seen] = pos.sequence;
                seen += 1;
                Ok(())
            })?;
            if seen != sizes[i] {
                return Err(Error::Incomplete);
            }
        }
        let find = |arm: usize, seq: u64| {
            sequences[arm][..sizes[arm]]
                .binary_search(&seq)
                .map(|i| (i + 1) as u8)
                .map_err(|_| Error::Incompatible)
        };
        let mut seen = 0;
        output.visit(|bytes| {
            self.bound.poll(access, self.until)?;
            let (pos, transcript::View::Row(_, row)) =
                transcript::decode(bytes).map_err(|_| Error::Incompatible)?
            else {
                return Err(Error::Incompatible);
            };
            if seen >= count {
                return Err(Error::Incompatible);
            }
            let pair = &mut result.rows[seen];
            pair[driver] = find(driver, pos.parent.ok_or(Error::Incompatible)?)?;
            if let Some(seq) = row.lookup_parent {
                pair[1 - driver] = find(1 - driver, seq)?;
            }
            seen += 1;
            Ok(())
        })?;
        if seen != count {
            return Err(Error::Incomplete);
        }
        self.bound.poll(access, self.until)?;
        Ok(Some(result))
    }

    /// Inspect one original input in compiled arm order, filtered to the
    /// selected consumer. Display and grants use this zero-based input index.
    /// Authorize the producer fields and all driving and lookup associations
    /// separately from output access before calling.
    pub fn inspect_ingress<'b>(
        &self,
        access: &Access<'_>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(access, display, Association::Ingress, true, None, output)
    }

    fn project<'b>(
        &self,
        access: &Access<'_>,
        display: Display<'_>,
        association: Association<'_>,
        include_lookup: bool,
        index: Option<Index<'_>>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        output.fill(0);
        let batch = self.check(access)?;
        let ingress = matches!(association, Association::Ingress);
        if !ingress && display.terminal >= self.bound.selection.terminals.len() {
            return Err(Error::Denied);
        }
        let driver = match association {
            Association::Driver(source, ordinal)
            | Association::Outcomes(Some((source, ordinal)))
            | Association::RouteFailures(Some((source, ordinal))) => {
                Some(self.bound.driver_key(source, ordinal)?)
            }
            _ => None,
        };
        let selection = self.bound.selection;
        let last = selection.steps.last().ok_or(Error::Incomplete)?;
        // A body port can hide fields that are visible on its caller.
        // Apply the consuming scope's row even if the host grants more.
        let (target, row) = if ingress {
            let arm = last.inputs.get(display.terminal).ok_or(Error::Denied)?;
            (arm.producer, arm.row)
        } else {
            (last.node, last.row)
        };
        let failures = matches!(association, Association::RouteFailures(_));
        let route = !ingress && matches!(target, PlanNode::Route { .. });
        if failures && !route {
            return Err(Error::Denied);
        }
        let reshape_audit = matches!(target, PlanNode::Reshape { .. } | PlanNode::Cull { .. });
        let row = row.ok_or(Error::Incomplete)?;
        let mut index = index.filter(|kind| {
            use clinker_plan::config::pipeline_node::RESHAPE_SYNTHETIC_COLUMN;
            let granted = |terminal| {
                display
                    .grants
                    .iter()
                    .any(|g| g.terminal == terminal && g.field == RESHAPE_SYNTHETIC_COLUMN)
            };
            let eligible = match kind {
                Index::Trigger(_) => {
                    matches!(target, PlanNode::Reshape { .. }) && granted(display.terminal)
                }
                Index::Group(_) => reshape_audit && (0..selection.terminals.len()).all(granted),
            };
            eligible
                && row.field_names().any(|f| {
                    f.qualifier.is_none()
                        && f.name.as_ref() == RESHAPE_SYNTHETIC_COLUMN
                        && row.is_nameable(f)
                })
        });
        let mut events = 0;
        let mut used = 0;
        let mut restricted = false;
        let mut end = End::Complete;
        let _walk = self.pool.enter();
        let project = |frame: &[u8]| {
            self.bound.poll(access, self.until)?;
            if end != End::Complete {
                return Ok(());
            }
            let (position, view) = transcript::decode(frame).map_err(|_| Error::Incompatible)?;
            let transform_stop = !ingress
                && matches!(target, PlanNode::Transform { .. })
                && position.port == 0
                && position.parent.is_some();
            let (id, record) = match view {
                transcript::View::Row(..) if failures => return Ok(()),
                transcript::View::Row(id, row) => (id, Ok(row)),
                transcript::View::Rejected(id, cause, _)
                    if route && position.port == 0 && position.parent.is_some() =>
                {
                    if !failures {
                        return Ok(());
                    }
                    (id, Err(Some(cause)))
                }
                transcript::View::Dropped(id) if transform_stop => (id, Err(None)),
                transcript::View::Rejected(id, cause, _) if transform_stop => {
                    (id, Err(Some(cause)))
                }
                _ => return Err(Error::Incompatible),
            };
            if record.is_err() && !failures && !matches!(association, Association::Outcomes(_)) {
                return Ok(());
            }
            if driver.is_some_and(|key| key != (id.source as usize, id.ordinal)) {
                return Ok(());
            }
            let visible = ingress || position.port as usize == display.terminal;
            if let Some(Index::Group(group)) = &mut index {
                group.observe(position.parent, visible);
            }
            if !visible {
                return Ok(());
            }
            if events == display.limit.get() {
                end = End::RowLimit;
                return Ok(());
            }
            let origin = if !matches!(association, Association::Hidden) {
                let source = self
                    .bound
                    .inputs
                    .get(id.source as usize)
                    .ok_or(Error::Incomplete)?;
                Some((source.source.node_name(), id.ordinal))
            } else {
                None
            };
            let projected = match record {
                Err(cause) => inspection::batch_stop(
                    (!failures).then_some(display.terminal),
                    origin.ok_or(Error::Incomplete)?,
                    cause,
                    &mut output[used..],
                ),
                Ok(record) => {
                    let lookup = match (origin, record.lookup.filter(|_| include_lookup)) {
                        (Some(_), Some(parent)) => {
                            let input = self
                                .bound
                                .inputs
                                .get(parent.source as usize)
                                .ok_or(Error::Incomplete)?;
                            if parent.ordinal > input.rows.len() as u64 {
                                return Err(Error::Incomplete);
                            }
                            Some((input.source.node_name(), parent.ordinal))
                        }
                        _ => None,
                    };
                    let result = inspection::batch_row(
                        row,
                        record.fields.clone(),
                        inspection::BatchDisplay {
                            terminal: display.terminal,
                            grants: display.grants,
                            reshape_audit,
                        },
                        origin,
                        lookup,
                        &mut output[used..],
                    );
                    if result.is_ok()
                        && let Some(Index::Trigger(index)) = &mut index
                    {
                        index.observe(events as usize, position.parent, record.fields);
                    }
                    result
                }
            };
            match projected {
                Ok((size, masked)) => {
                    used += size;
                    events += 1;
                    restricted |= masked;
                }
                Err(display::DisplayError::Buffer) => {
                    output[used..].fill(0);
                    end = End::ByteLimit;
                    return Ok(());
                }
                Err(_) => {
                    output.fill(0);
                    return Err(Error::Execution);
                }
            }
            Ok(())
        };
        let result = if ingress {
            batch.visit_input(display.terminal, project)
        } else {
            batch.visit(project)
        };
        if let Err(e) = result.and_then(|()| self.check(access)) {
            output.fill(0);
            return Err(e);
        }
        Ok(Page {
            json: &output[..used],
            events,
            restricted,
            end,
        })
    }
}

#[cfg(test)]
mod pressure;

#[cfg(test)]
mod partition_tests;

#[cfg(test)]
#[test]
fn grouped_history_ranks_only_private_immediate_parents() {
    let mut group = GroupIndex::default();
    for entry in [(54, true), (12, false), (9, true), (54, true)] {
        group.observe(Some(entry.0), entry.1);
    }
    assert_eq!(group.finish(End::Complete), Some([3, 1, 3, 0, 0, 0, 0, 0]));
    assert_eq!(group.finish(End::ByteLimit), None);
    for i in 0..5 {
        group.observe(Some(i), false);
    }
    assert_eq!(group.finish(End::Complete), None);
}
