//! Rebuilding a database image from page deltas.

use std::fs::File;
use std::io;

use crate::entry::{Base, CodecError, Entry, PageDelta, Stored};

/// Apply `delta` to an in-memory database image.
pub fn apply_delta(db: &mut Vec<u8>, delta: &PageDelta) -> Result<(), CodecError> {
    delta.validate()?;
    let size = delta.page_size as usize;
    if !db.is_empty() && !db.len().is_multiple_of(size) {
        return Err(CodecError(format!(
            "image of {} bytes is not a multiple of page size {size}",
            db.len()
        )));
    }
    db.resize(delta.db_pages as usize * size, 0);
    for (pgno, image) in &delta.pages {
        let at = (*pgno as usize - 1) * size;
        db[at..at + size].copy_from_slice(image);
    }
    Ok(())
}

/// Apply `delta` to a database file in place, then truncate or extend it to
/// the delta's size. The caller syncs the file if it needs durability.
pub fn apply_to_file(file: &mut File, delta: &PageDelta) -> io::Result<()> {
    delta
        .validate()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let size = delta.page_size as u64;
    for (pgno, image) in &delta.pages {
        write_at(file, image, (*pgno as u64 - 1) * size)?;
    }
    file.set_len(delta.db_pages as u64 * size)
}

#[cfg(unix)]
fn write_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(not(unix))]
fn write_at(mut file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(buf)
}

/// Database image after applying every turn in `entries` in order.
pub fn materialize<'a>(
    entries: impl IntoIterator<Item = &'a Entry>,
) -> Result<Vec<u8>, CodecError> {
    let mut db = Vec::new();
    let mut page_size = None;
    for e in entries {
        if let Some(delta) = e.payload.delta() {
            if *page_size.get_or_insert(delta.page_size) != delta.page_size {
                return Err(CodecError(format!(
                    "seq {} changes the page size to {}",
                    e.seq, delta.page_size
                )));
            }
            apply_delta(&mut db, delta)?;
        }
    }
    Ok(db)
}

/// Fold a non-empty contiguous slice of entries immediately following `base`
/// into a new [`Base`] at the last entry's position.
pub fn fold_base(base: Option<&Base>, entries: &[Stored]) -> Result<Base, CodecError> {
    let first = entries
        .first()
        .ok_or_else(|| CodecError("cannot fold empty entry slice".into()))?;
    if let Some(b) = base {
        b.verify()?;
    }
    let base_seq = base.map_or(0, |b| b.pos.seq);
    if first.entry.seq != base_seq + 1 {
        return Err(CodecError(format!(
            "fold start seq {} does not follow base seq {base_seq}",
            first.entry.seq
        )));
    }
    let mut image = base.map_or_else(Vec::new, |b| b.image.clone());
    let mut turns = base.map_or(0, |b| b.turns);
    let mut due = base.and_then(|b| b.due);
    for (expected, stored) in (base_seq + 1..).zip(entries) {
        if stored.entry.seq != expected {
            return Err(CodecError(format!(
                "fold gap: expected seq {expected}, got {}",
                stored.entry.seq
            )));
        }
        if let Some(delta) = stored.entry.payload.delta() {
            apply_delta(&mut image, delta)?;
            turns += stored.entry.payload.turn_count();
            if let Some(d) = stored.entry.payload.due_opt() {
                due = d;
            }
        }
    }
    let pos = entries.last().unwrap().pos();
    Ok(Base::new(pos, turns, due, image))
}
