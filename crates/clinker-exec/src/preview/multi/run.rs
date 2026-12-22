//! Keep immutable virtual inputs alive for the finite lease. A fresh run
//! must reproduce the baseline before a newly compiled target may execute.
use super::*;
use crate::executor::debugger::{
    batch::{Batch, Output},
    display,
};
use crate::pipeline::memory::walk::{WalkContextGuard, WalkReclaimSet, WalkSpillSettings};
use std::{cell::RefCell, rc::Rc, time::Instant};

#[derive(Clone)]
struct Pool {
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

/// Private finite batch with verified source bindings and a fixed deadline.
pub struct MultiCapture<'a> {
    bound: &'a InputSet<'a>,
    scope: Scope,
    revision: [u8; 32],
    until: Instant,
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
        retain: bool,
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
        let run = Batch {
            nodes: &s.nodes,
            arms: &s.arms,
            inputs: &self.inputs,
            vars,
            budget: &pool.budget,
            root: s.host.root,
            revoked: s.host.revoked.0.clone(),
            retain,
            atoms: s.host.budget.atoms.get(),
            limits: s.host.budget.limits,
            poll: &|| self.poll(access, until),
        }
        .run(scratch);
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

    fn capture_with_budget(
        &'a self,
        access: &Access<'_>,
        scratch: &mut [u8],
        started: Instant,
        budget: Arc<MemoryArbitrator>,
    ) -> Result<MultiCapture<'a>, Error> {
        let until = started
            .checked_add(self.selection.host.budget.lifetime)
            .ok_or(Error::Budget)?;
        let pool = Pool {
            budget,
            reclaim: Rc::new(RefCell::new(WalkReclaimSet::new(WalkSpillSettings {
                spill_root: Arc::from(self.selection.host.root),
                spill_compress: clinker_plan::config::CompressMode::Auto,
                batch_size: 1,
            }))),
        };
        let output = self.execute(access, until, &pool, true, scratch)?;
        Ok(MultiCapture {
            bound: self,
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

enum Association<'a> {
    Hidden,
    All,
    Driver(&'a AuthoredNodeAddress, NonZeroU64),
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
        let fresh = self
            .bound
            .execute(access, self.until, &self.pool, false, scratch)?;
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
            RelatedTarget::Edit => a
                .nodes
                .last()
                .zip(b.nodes.last())
                .is_some_and(|(old, new)| {
                    old.name() == new.name() && old.kind_name() == new.kind_name()
                }),
            RelatedTarget::Downstream => {
                std::ptr::eq(a.program, b.program)
                    && b.nodes.len() > a.nodes.len()
                    && a.nodes
                        .iter()
                        .zip(&b.nodes)
                        .all(|(old, new)| std::ptr::eq(*old, *new))
                    && b.nodes[a.nodes.len()..].iter().all(|node| {
                        matches!(
                            node,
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
        let output = next.execute(access, self.until, &self.pool, true, scratch)?;
        Ok(MultiCapture {
            bound: next,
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

    /// Show only explicitly granted fields on one target output.
    pub fn inspect<'b>(
        &self,
        access: &Access<'_>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(access, display, Association::Hidden, false, output)
    }

    /// Also include driving source name and per-source ordinal. Requires
    /// authorization for all source associations. Lookup associations are withheld.
    pub fn inspect_with_origins<'b>(
        &self,
        access: &Access<'_>,
        display: Display<'_>,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.project(access, display, Association::All, false, output)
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
        self.project(access, display, association, true, output)
    }

    fn project<'b>(
        &self,
        access: &Access<'_>,
        display: Display<'_>,
        association: Association<'_>,
        include_lookup: bool,
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        output.fill(0);
        let batch = self.check(access)?;
        if display.terminal >= self.bound.selection.terminals.len() {
            return Err(Error::Denied);
        }
        let driver = match association {
            Association::Driver(source, ordinal) => {
                let index = self
                    .bound
                    .inputs
                    .iter()
                    .position(|s| s.source == source)
                    .ok_or(Error::Denied)?;
                if ordinal.get() > self.bound.inputs[index].rows.len() as u64 {
                    return Err(Error::Denied);
                }
                Some((index, ordinal.get()))
            }
            _ => None,
        };
        let selection = self.bound.selection;
        let target = selection.nodes.last().ok_or(Error::Incomplete)?;
        let name = target.name();
        let reshape_audit = matches!(target, PlanNode::Reshape { .. } | PlanNode::Cull { .. });
        let row = selection
            .program
            .plan
            .output_row(name)
            .ok_or(Error::Incomplete)?;
        let mut events = 0;
        let mut used = 0;
        let mut restricted = false;
        let mut end = End::Complete;
        let _walk = self.pool.enter();
        let result = batch.visit(|frame| {
            self.bound.poll(access, self.until)?;
            if end != End::Complete {
                return Ok(());
            }
            let (position, transcript::View::Row(id, record)) =
                transcript::decode(frame).map_err(|_| Error::Incompatible)?
            else {
                return Err(Error::Incompatible);
            };
            if position.port as usize != display.terminal {
                return Ok(());
            }
            if driver.is_some_and(|key| key != (id.source as usize, id.ordinal)) {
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
            match inspection::batch_row(
                row,
                record.fields,
                inspection::BatchDisplay {
                    terminal: display.terminal,
                    grants: display.grants,
                    reshape_audit,
                },
                origin,
                lookup,
                &mut output[used..],
            ) {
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
        });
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
