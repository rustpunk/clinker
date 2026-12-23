//! Copy authenticated ancestor evidence without running an ancestor. A
//! depth-first walk needs only one selected parent per stage and one
//! pending target row while sibling Route copies pass through.
use super::super::transcript::{Position, View, restore_input};
use super::{Error, Event, Operator, Record, Recorder, Walk};

#[derive(Clone, Copy)]
struct Link {
    original: u64,
    current: u64,
}

pub(super) struct Ancestors {
    outputs: usize,
    parents: Vec<Option<Link>>,
    pending: Option<Record>,
}

impl Ancestors {
    pub(super) fn new(outputs: usize, stages: usize) -> Self {
        Self {
            outputs,
            parents: vec![None; stages + 1],
            pending: None,
        }
    }

    pub(super) fn complete(&self) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::Coverage);
        }
        Ok(())
    }

    pub(super) fn source(&mut self, original: u64, current: u64) -> Result<(), Error> {
        self.complete()?;
        self.parents.fill(None);
        self.parents[0] = Some(Link { original, current });
        Ok(())
    }

    pub(super) fn forward<'a>(
        &mut self,
        recorder: &mut Recorder<'a, '_>,
        walk: &mut Walk<'a>,
        pos: Position,
        event: View<'_>,
        atoms: usize,
        scratch: &mut [u8],
    ) -> Result<(), Error> {
        let port = pos.port as usize;
        let Some(relative) = port.checked_sub(self.outputs) else {
            // The first original outcome follows all sibling Route copies.
            // Replace the whole outcome group at that exact boundary.
            if let Some(row) = self.pending.take() {
                let index = recorder.manifest.stages.len();
                let link = self.parents[index]
                    .filter(|p| Some(p.original) == pos.parent)
                    .ok_or(Error::Coverage)?;
                recorder.apply_at(
                    walk,
                    recorder.origin().ordinal,
                    &row,
                    scratch,
                    index,
                    link.current,
                )?;
            }
            return Ok(());
        };
        let port = relative
            .checked_add(recorder.manifest.ports.len())
            .ok_or(Error::Port)?;
        let stages = &recorder.manifest.stages;
        let index = stages
            .partition_point(|s| s.offset <= port)
            .checked_sub(1)
            .ok_or(Error::Port)?;
        let stage = &stages[index];
        let port = port - stage.offset;
        let forward = stage.forward == port;
        let last = index + 1 == stages.len();
        let parent = self.parents[index]
            .filter(|p| Some(p.original) == pos.parent)
            .ok_or(Error::Coverage)?
            .current;
        let Some(Operator::Captured(schema)) = walk.operators.get(index) else {
            return Err(Error::Unsupported);
        };
        let origin = recorder.origin();
        let row = match event {
            View::Row(id, data) if id == origin => {
                restore_input(data, schema, atoms).map_err(Error::Encoding)?
            }
            View::Rejected(id, cause, message) if id == origin => {
                recorder.record_event(
                    index,
                    parent,
                    port,
                    Event::Rejected(id, cause, message),
                    scratch,
                )?;
                return Ok(());
            }
            View::Dropped(id) if id == origin => {
                recorder.record_event(index, parent, port, Event::Dropped(id), scratch)?;
                return Ok(());
            }
            _ => return Err(Error::Coverage),
        };
        let current =
            recorder.record_event(index, parent, port, Event::Row(origin, &row), scratch)?;
        if forward {
            self.parents[index + 1] = Some(Link {
                original: pos.sequence,
                current,
            });
            if last && self.pending.replace(row).is_some() {
                return Err(Error::Coverage);
            }
        }
        Ok(())
    }
}
