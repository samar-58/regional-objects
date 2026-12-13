//! One private inode. Immutable parts can be shared with the worker cache.
//! Only a write detaches the touched buffers and invalidates their digests.
use super::*;
use std::{borrow::Cow, ops::Range};

#[derive(Default)]
struct Part {
    // Empty only for a private part that must be staged.
    id: String,
    bytes: Option<Arc<Vec<u8>>>,
}

#[derive(Default)]
pub(super) struct File {
    // New files, legacy blobs and explicit whole-file reads are contiguous.
    // Once materialized, retain part IDs but release their individual buffers.
    pub(super) whole: Option<Arc<Vec<u8>>>,
    parts: Vec<Part>,
}

impl File {
    pub(super) fn empty() -> Self {
        Self {
            whole: Some(Arc::default()),
            parts: Vec::new(),
        }
    }

    fn resident(&self) -> usize {
        if let Some(bytes) = &self.whole {
            return bytes.len();
        }
        self.parts
            .iter()
            .filter_map(|p| p.bytes.as_ref())
            .map(|b| b.len())
            .sum()
    }

    fn slice(&self, i: usize) -> &[u8] {
        if let Some(data) = &self.whole {
            &data[i * CHUNK..data.len().min((i + 1) * CHUNK)]
        } else {
            self.parts[i].bytes.as_ref().unwrap()
        }
    }

    // Apply only after every affected old part has passed verification
    // and the edit fits the attempt's resident budget.
    fn apply(&mut self, touched: Range<usize>, off: usize, bytes: &[u8], size: usize) {
        let end = off + bytes.len();
        if let Some(data) = &mut self.whole {
            let data = Arc::make_mut(data);
            data.resize(size, 0);
            data[off..end].copy_from_slice(bytes);
        }
        if self.parts.is_empty() {
            return;
        }
        self.parts.resize_with(size.div_ceil(CHUNK), Part::default);
        for index in touched {
            let part = &mut self.parts[index];
            part.id.clear();
            if self.whole.is_some() {
                continue;
            }
            let offset = index * CHUNK;
            let data = Arc::make_mut(part.bytes.get_or_insert_with(Arc::default));
            data.resize((size - offset).min(CHUNK), 0);
            let start = off.max(offset);
            let stop = end.min(offset + data.len());
            if start < stop {
                data[start - offset..stop - offset]
                    .copy_from_slice(&bytes[start - off..stop - off]);
            }
        }
    }

    pub(super) fn stage(&self, store: &Store, stats: &mut Stats) -> Result<String> {
        if self.parts.is_empty() {
            return store.put_file(self.whole.as_ref().ok_or("EIO")?, stats);
        }
        let mut ids = Vec::with_capacity(self.parts.len());
        for (i, part) in self.parts.iter().enumerate() {
            ids.push(if part.id.is_empty() {
                store.put(Kind::File, self.slice(i), stats)?
            } else {
                part.id.clone()
            });
        }
        store.put_parts(ids, stats)
    }
}

impl Tree {
    pub(super) fn file_size(&self, i: usize) -> Result<usize> {
        let e = &self.nodes.get(i).ok_or("EBADF")?.entry;
        if e.kind != Kind::File {
            return Err("EISDIR");
        }
        if e.size > MAX_FILE {
            return Err("EIO");
        }
        Ok(e.size)
    }

    // Load only existing parts. A later edit can extend beyond the old EOF.
    fn load(&mut self, i: usize, parts: Range<usize>) -> Result<()> {
        let n = &mut self.nodes[i];
        let file = &mut n.file;
        if file.whole.is_some() {
            return Ok(());
        }
        let size = n.entry.size;
        if file.parts.is_empty() {
            let Some(hash) = n.entry.id.strip_prefix("chunks:") else {
                if self.resident + size > MAX_RESIDENT {
                    return Err("ENOSPC");
                }
                file.whole = Some(self.store.blob(&n.entry.id, size, &mut self.stats)?);
                self.resident += size;
                return Ok(());
            };
            file.parts = self
                .store
                .file_parts(hash, size, &mut self.stats)?
                .into_iter()
                .map(|id| Part { id, bytes: None })
                .collect();
        }
        for index in parts.start..parts.end.min(file.parts.len()) {
            let part = &mut file.parts[index];
            if part.bytes.is_none() {
                let len = (size - index * CHUNK).min(CHUNK);
                if self.resident + len > MAX_RESIDENT {
                    return Err("ENOSPC");
                }
                part.bytes = Some(self.store.blob(&part.id, len, &mut self.stats)?);
                self.resident += len;
            }
        }
        Ok(())
    }

    // Most guest reads fit in one buffer. Only assemble a temporary copy
    // when a request crosses part boundaries.
    pub(super) fn read(&mut self, i: usize, start: usize, end: usize) -> Result<Cow<'_, [u8]>> {
        if start == end && self.nodes[i].entry.size != 0 {
            return Ok(Cow::Borrowed(&[]));
        }
        let parts = start / CHUNK..end.div_ceil(CHUNK);
        self.load(i, parts.clone())?;
        let file = &self.nodes[i].file;
        if let Some(bytes) = &file.whole {
            return Ok(Cow::Borrowed(&bytes[start..end]));
        }
        if parts.len() == 1 {
            let offset = parts.start * CHUNK;
            return Ok(Cow::Borrowed(
                &file.slice(parts.start)[start - offset..end - offset],
            ));
        }
        let mut bytes = Vec::with_capacity(end - start);
        for index in parts {
            let offset = index * CHUNK;
            bytes.extend_from_slice(
                &file.slice(index)[start.saturating_sub(offset)..(end - offset).min(CHUNK)],
            );
        }
        Ok(Cow::Owned(bytes))
    }

    /// End is exclusive. Reads include any edits in the current attempt.
    pub fn read_range(&mut self, path: &str, start: usize, end: usize) -> Result<Vec<u8>> {
        let i = self.lookup(path)?;
        let size = self.file_size(i)?;
        if start > end || start > size {
            return Err("ERANGE");
        }
        self.read(i, start, end.min(size)).map(Cow::into_owned)
    }

    pub fn read_file(&mut self, path: &str) -> Result<&[u8]> {
        let i = self.lookup(path)?;
        let size = self.file_size(i)?;
        self.load(i, 0..size.div_ceil(CHUNK))?;
        let file = &mut self.nodes[i].file;
        if file.whole.is_none() {
            let mut data = Vec::with_capacity(size);
            for part in &mut file.parts {
                data.extend_from_slice(&part.bytes.take().unwrap());
            }
            file.whole = Some(Arc::new(data));
        }
        Ok(file.whole.as_ref().unwrap())
    }

    pub(super) fn resize(&mut self, i: usize, size: usize) -> Result<()> {
        self.edit(i, size, &[], size)
    }

    pub(super) fn write(&mut self, i: usize, off: usize, bytes: &[u8]) -> Result<()> {
        let end = off.checked_add(bytes.len()).ok_or("EFBIG")?;
        let size = self.file_size(i)?.max(end);
        self.edit(i, off, bytes, size)
    }

    fn edit(&mut self, i: usize, off: usize, bytes: &[u8], size: usize) -> Result<()> {
        if size > MAX_FILE {
            return Err("EFBIG");
        }
        let old = self.file_size(i)?;
        if size == 0 {
            self.resident -= self.nodes[i].file.resident();
            self.nodes[i].file = File::empty();
        } else {
            if size == old && bytes.is_empty() {
                return Ok(());
            }
            // A hole starts at the old EOF. A shrink needs only the surviving
            // partial tail, and no existing part at an exact chunk boundary.
            let end = off + bytes.len();
            let touched = off.min(old) / CHUNK..end.div_ceil(CHUNK);
            self.load(i, touched.clone())?;
            if self.resident + size.saturating_sub(old) > MAX_RESIDENT {
                return Err("ENOSPC");
            }
            let file = &mut self.nodes[i].file;
            self.resident -= file.resident();
            file.apply(touched, off, bytes, size);
            self.resident += file.resident();
        }
        let n = &mut self.nodes[i];
        n.entry.id.clear();
        n.entry.size = size;
        n.changed();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_charges_only_loaded_parts_and_releases_them_on_shrink() {
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("store");
        let store = || Store::open(&db, "agent/demo/a").unwrap();
        let mut tree = Tree::empty(store());
        tree.write_file("file", &vec![1; 3 * CHUNK]).unwrap();
        let (root, _) = tree.finish().unwrap();
        let mut tree = Tree::open(store(), &root).unwrap();
        // Simulate the rest of this attempt already occupying all but one part.
        tree.resident = MAX_RESIDENT - CHUNK;
        let i = tree.lookup("file").unwrap();
        tree.write(i, CHUNK, b"x").unwrap();
        assert_eq!(tree.resident, MAX_RESIDENT);
        assert_eq!(tree.read_range("file", 0, 1), Err("ENOSPC"));
        assert_eq!(tree.write(i, CHUNK - 1, b"ab"), Err("ENOSPC"));
        assert_eq!(tree.read_range("file", CHUNK, CHUNK + 1).unwrap(), b"x");
        tree.resize(i, CHUNK).unwrap();
        assert_eq!(tree.resident, MAX_RESIDENT - CHUNK);
        assert_eq!(tree.read_file("file").unwrap().len(), CHUNK);
        assert_eq!(tree.resident, MAX_RESIDENT);
        tree.resize(i, 0).unwrap();
        assert_eq!(tree.resident, MAX_RESIDENT - CHUNK);
    }
}
