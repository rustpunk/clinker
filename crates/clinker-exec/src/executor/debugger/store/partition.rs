//! Group streams share one anonymous file per dispatch. Forward links live
//! on disk so reclaim needs neither a new descriptor nor an in-memory index
//! per spilled group. A header contains the next absolute offset and length.
use super::*;

const END: u64 = u64::MAX;
const HEADER: u64 = 16;

struct Shared {
    file: Option<File>,
    budget: Arc<MemoryArbitrator>,
    charged: u64,
}

impl Drop for Shared {
    fn drop(&mut self) {
        drop(self.file.take());
        self.budget.release_spill_bytes(LABEL, self.charged);
    }
}

pub(super) struct Stream {
    shared: Rc<RefCell<Shared>>,
    first: u64,
    last: u64,
}

impl Stream {
    pub(super) const INDIRECT: usize = size_of::<Shared>() + 3 * size_of::<usize>();

    pub(super) fn new(budget: Arc<MemoryArbitrator>) -> Self {
        Self {
            shared: Rc::new(RefCell::new(Shared {
                file: None,
                budget,
                charged: 0,
            })),
            first: END,
            last: END,
        }
    }

    pub(super) fn sibling(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            first: END,
            last: END,
        }
    }

    pub(super) fn append(&mut self, root: &Path, data: &[u8]) -> Result<(), PipelineError> {
        let mut shared = self.shared.borrow_mut();
        let Shared {
            budget,
            charged,
            file,
        } = &mut *shared;
        if file.is_none() {
            *file = Some(tempfile::tempfile_in(root).map_err(PipelineError::Io)?);
        }
        let file = file
            .as_mut()
            .ok_or_else(|| PipelineError::Io(std::io::Error::other("missing partition spill")))?;
        let start = *charged;
        let len = data.len() as u64;
        let bytes = HEADER + len;
        let end = start
            .checked_add(bytes)
            .ok_or_else(|| PipelineError::Io(std::io::Error::other("partition spill overflow")))?;
        if budget.try_reserve_spill_bytes(LABEL, bytes) {
            return Err(PipelineError::spill_cap_exceeded(
                LABEL,
                budget.max_spill_bytes(),
                bytes,
                budget.cumulative_spill_bytes(),
            ));
        }
        // Keep even a partially written extent charged until the file closes.
        *charged = end;
        if self.last != END {
            file.seek(SeekFrom::Start(self.last))
                .map_err(PipelineError::Io)?;
            file.write_all(&start.to_le_bytes())
                .map_err(PipelineError::Io)?;
        }
        file.seek(SeekFrom::Start(start))
            .map_err(PipelineError::Io)?;
        let mut header = [0; HEADER as usize];
        header[..8].copy_from_slice(&END.to_le_bytes());
        header[8..].copy_from_slice(&len.to_le_bytes());
        file.write_all(&header).map_err(PipelineError::Io)?;
        file.write_all(data).map_err(PipelineError::Io)?;
        if self.first == END {
            self.first = start;
        }
        self.last = start;
        Ok(())
    }

    pub(super) fn check_size(&self) -> Result<(), Error> {
        let shared = self.shared.borrow();
        if let Some(file) = &shared.file
            && file.metadata().map_err(|_| Error::Io)?.len() != shared.charged
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Reader {
    header: Option<u64>,
    begin: u64,
    end: u64,
}

impl Reader {
    pub(super) fn read(
        &mut self,
        stream: &Stream,
        mut offset: u64,
        mut dst: &mut [u8],
    ) -> Result<(), Error> {
        if offset < self.begin {
            return Err(Error::Invalid);
        }
        let mut shared = stream.shared.borrow_mut();
        let size = shared.charged;
        let file = shared.file.as_mut().ok_or(Error::Invalid)?;
        while !dst.is_empty() {
            if offset >= self.end {
                // Re-read the previous link: the walk may have spilled a
                // resident tail since this cursor last visited the file.
                let mut at = stream.first;
                if let Some(previous) = self.header {
                    let mut link = [0; 8];
                    file.seek(SeekFrom::Start(previous))
                        .map_err(|_| Error::Io)?;
                    file.read_exact(&mut link).map_err(|_| Error::Io)?;
                    at = u64::from_le_bytes(link);
                    if at < previous + HEADER + (self.end - self.begin) {
                        return Err(Error::Invalid);
                    }
                }
                if at >= size || size - at < HEADER {
                    return Err(Error::Invalid);
                }
                file.seek(SeekFrom::Start(at + 8)).map_err(|_| Error::Io)?;
                let mut length = [0; 8];
                file.read_exact(&mut length).map_err(|_| Error::Io)?;
                let len = u64::from_le_bytes(length);
                if !(1..=BLOCK as u64).contains(&len) || len > size - at - HEADER {
                    return Err(Error::Invalid);
                }
                self.header = Some(at);
                self.begin = self.end;
                self.end = self.begin.checked_add(len).ok_or(Error::Invalid)?;
                if offset >= self.end {
                    continue;
                }
            }
            let pos = self.header.ok_or(Error::Invalid)? + HEADER + (offset - self.begin);
            file.seek(SeekFrom::Start(pos)).map_err(|_| Error::Io)?;
            let n = dst.len().min((self.end - offset) as usize);
            file.read_exact(&mut dst[..n]).map_err(|_| Error::Io)?;
            offset += n as u64;
            dst = &mut dst[n..];
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interleaved_streams_keep_quota_and_reject_corrupt_links() {
        let root = tempfile::tempdir().unwrap();
        let budget = super::super::tests::budget();
        let mut a = Stream::new(budget.clone());
        let mut b = a.sibling();
        a.append(root.path(), b"abc").unwrap();
        b.append(root.path(), b"other").unwrap();
        let mut cursor = Reader::default();
        let mut prefix = [0; 3];
        cursor.read(&a, 0, &mut prefix).unwrap();
        assert_eq!(prefix, *b"abc");
        a.append(root.path(), b"defg").unwrap();
        let mut tail = [0; 4];
        cursor.read(&a, 3, &mut tail).unwrap();
        assert_eq!(tail, *b"defg");
        let mut all = [0; 7];
        Reader::default().read(&a, 0, &mut all).unwrap();
        assert_eq!(all, *b"abcdefg");
        drop(b);
        assert_eq!(budget.cumulative_spill_bytes(), 3 * HEADER + 12);
        for (at, value) in [(0, 0), (0, END), (0, a.last), (8, 0), (8, u64::MAX)] {
            {
                let mut shared = a.shared.borrow_mut();
                let file = shared.file.as_mut().unwrap();
                file.seek(SeekFrom::Start(at)).unwrap();
                file.write_all(&value.to_le_bytes()).unwrap();
            }
            let result = Reader::default().read(&a, 0, &mut all);
            if at == 0 && value == a.last {
                result.unwrap();
            } else {
                assert_eq!(result, Err(Error::Invalid));
            }
        }
        a.shared.borrow().file.as_ref().unwrap().set_len(1).unwrap();
        assert_eq!(a.check_size(), Err(Error::Invalid));
        drop(a);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert!(root.path().read_dir().unwrap().next().is_none());
    }
}
