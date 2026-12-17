//! Log entries, their binary encoding and the hash chain.

use std::collections::BTreeMap;
use std::fmt;

use ring::digest::{Context, SHA256};

pub type Epoch = u64;
pub type Seq = u64;

const ENTRY_MAGIC: &[u8; 4] = b"RLE1";
const CHAIN_DOMAIN: &[u8] = b"regional-log/entry/v1";
const BASE_DIGEST_DOMAIN: &[u8] = b"regional-log/base/v1";
const TAG_EPOCH_START: u8 = 0;
const TAG_TURN: u8 = 1;
const TAG_TURN_BATCH: u8 = 2;

/// SHA-256 chain hash. `GENESIS` stands for the empty log before seq 1.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Hash(pub [u8; 32]);

impl Hash {
    pub const GENESIS: Hash = Hash([0; 32]);

    pub fn hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl fmt::Debug for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hash({})", &self.hex()[..12])
    }
}

/// Position of an entry: its seq, the epoch that created it and its chain hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogPos {
    pub seq: Seq,
    pub epoch: Epoch,
    pub hash: Hash,
}

impl LogPos {
    /// Raft's "at least as up to date" order: last entry epoch, then length.
    /// The empty log orders lowest.
    pub fn order(pos: Option<&LogPos>) -> (Epoch, Seq) {
        pos.map_or((0, 0), |p| (p.epoch, p.seq))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecError(pub String);

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "codec: {}", self.0)
    }
}

impl std::error::Error for CodecError {}

fn bad<T>(msg: impl Into<String>) -> Result<T, CodecError> {
    Err(CodecError(msg.into()))
}

/// Pages written by one committed SQLite transaction. Applying the pages at
/// `(pgno - 1) * page_size` and truncating the file to `db_pages * page_size`
/// reproduces the database exactly as a WAL checkpoint would.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageDelta {
    pub page_size: u32,
    /// Database size in pages after the transaction.
    pub db_pages: u32,
    /// `(pgno, page image)`, strictly increasing pgno, `1 <= pgno <= db_pages`.
    pub pages: Vec<(u32, Vec<u8>)>,
}

impl PageDelta {
    pub fn validate(&self) -> Result<(), CodecError> {
        if !(512..=65536).contains(&self.page_size) || !self.page_size.is_power_of_two() {
            return bad(format!("invalid page size {}", self.page_size));
        }
        let mut last = 0u32;
        for (pgno, image) in &self.pages {
            if *pgno <= last {
                return bad("page numbers must be strictly increasing");
            }
            if *pgno == 0 || *pgno > self.db_pages {
                return bad(format!("page {pgno} outside 1..={}", self.db_pages));
            }
            if image.len() != self.page_size as usize {
                return bad(format!("page {pgno} has {} bytes", image.len()));
            }
            last = *pgno;
        }
        Ok(())
    }

    /// Bytes of page content carried.
    pub fn content_bytes(&self) -> usize {
        self.pages.len() * self.page_size as usize
    }

    /// Coalesce a non-empty sequence of consecutive page deltas from one atomic
    /// commit group into a single delta (latest image per page, final `db_pages`).
    pub fn coalesce<'a>(
        deltas: impl IntoIterator<Item = &'a PageDelta>,
    ) -> Result<Self, CodecError> {
        let mut iter = deltas.into_iter();
        let first = iter
            .next()
            .ok_or_else(|| CodecError("cannot coalesce empty deltas".into()))?;
        first.validate()?;
        let page_size = first.page_size;
        let mut db_pages = first.db_pages;
        let mut map: BTreeMap<u32, Vec<u8>> = first.pages.iter().cloned().collect();
        for delta in iter {
            delta.validate()?;
            if delta.page_size != page_size {
                return bad(format!(
                    "coalesce page size mismatch: {} vs {page_size}",
                    delta.page_size
                ));
            }
            if delta.db_pages < db_pages {
                map.retain(|&pg, _| pg <= delta.db_pages);
            }
            db_pages = delta.db_pages;
            for (pg, bytes) in &delta.pages {
                map.insert(*pg, bytes.clone());
            }
        }
        Ok(PageDelta {
            page_size,
            db_pages,
            pages: map.into_iter().collect(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Payload {
    /// Written by a new owner after recovery. Committing it commits every
    /// earlier entry it inherited.
    EpochStart,
    /// One object turn: its page changes and the object's next wake time.
    Turn { due: Option<i64>, delta: PageDelta },
    /// Multiple consecutive turns from one atomic commit group, coalesced into
    /// a single page delta (`turns >= 2`).
    TurnBatch {
        turns: u32,
        due: Option<i64>,
        delta: PageDelta,
    },
}

impl Payload {
    /// Number of object revisions advanced by this entry (`0` for `EpochStart`).
    pub fn turn_count(&self) -> u64 {
        match self {
            Payload::EpochStart => 0,
            Payload::Turn { .. } => 1,
            Payload::TurnBatch { turns, .. } => u64::from(*turns),
        }
    }

    /// Page delta carried by this entry, if any.
    pub fn delta(&self) -> Option<&PageDelta> {
        match self {
            Payload::EpochStart => None,
            Payload::Turn { delta, .. } | Payload::TurnBatch { delta, .. } => Some(delta),
        }
    }

    /// Wake hint set by this entry (`None` for `EpochStart`, `Some(due)` for turns).
    pub fn due_opt(&self) -> Option<Option<i64>> {
        match self {
            Payload::EpochStart => None,
            Payload::Turn { due, .. } | Payload::TurnBatch { due, .. } => Some(*due),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub seq: Seq,
    /// Epoch of the owner that created the entry. Recovery keeps it unchanged.
    pub epoch: Epoch,
    pub payload: Payload,
}

impl Entry {
    /// Feed the exact encoded bytes of `self` into `ctx` without allocating.
    fn update_hash(&self, ctx: &mut Context) {
        ctx.update(ENTRY_MAGIC);
        ctx.update(&self.seq.to_be_bytes());
        ctx.update(&self.epoch.to_be_bytes());
        match &self.payload {
            Payload::EpochStart => ctx.update(&[TAG_EPOCH_START]),
            Payload::Turn { due, delta } => {
                ctx.update(&[TAG_TURN]);
                hash_turn_body(ctx, *due, delta);
            }
            Payload::TurnBatch { turns, due, delta } => {
                ctx.update(&[TAG_TURN_BATCH]);
                ctx.update(&turns.to_be_bytes());
                hash_turn_body(ctx, *due, delta);
            }
        }
    }

    /// Exact encoded byte length of `self`.
    pub fn encoded_len(&self) -> usize {
        21 + match &self.payload {
            Payload::EpochStart => 0,
            Payload::Turn { due, delta } => {
                (if due.is_some() { 9 } else { 1 })
                    + 12
                    + delta.pages.len() * (4 + delta.page_size as usize)
            }
            Payload::TurnBatch { due, delta, .. } => {
                4 + (if due.is_some() { 9 } else { 1 })
                    + 12
                    + delta.pages.len() * (4 + delta.page_size as usize)
            }
        }
    }

    /// Append the encoded representation of `self` directly into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.reserve(self.encoded_len());
        out.extend_from_slice(ENTRY_MAGIC);
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.epoch.to_be_bytes());
        match &self.payload {
            Payload::EpochStart => out.push(TAG_EPOCH_START),
            Payload::Turn { due, delta } => {
                out.push(TAG_TURN);
                encode_turn_body(out, *due, delta);
            }
            Payload::TurnBatch { turns, due, delta } => {
                out.push(TAG_TURN_BATCH);
                out.extend_from_slice(&turns.to_be_bytes());
                encode_turn_body(out, *due, delta);
            }
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        self.encode_into(&mut out);
        out
    }

    /// Decode exactly one entry. Rejects trailing bytes and invalid deltas.
    pub fn decode(bytes: &[u8]) -> Result<Entry, CodecError> {
        let mut r = Reader { bytes, at: 0 };
        if r.take(4)? != ENTRY_MAGIC {
            return bad("bad entry magic");
        }
        let seq = r.u64()?;
        let epoch = r.u64()?;
        if seq == 0 || epoch == 0 {
            return bad("seq and epoch start at 1");
        }
        let payload = match r.u8()? {
            TAG_EPOCH_START => Payload::EpochStart,
            TAG_TURN => {
                let (due, delta) = decode_turn_body(&mut r)?;
                Payload::Turn { due, delta }
            }
            TAG_TURN_BATCH => {
                let turns = r.u32()?;
                if turns < 2 {
                    return bad(format!(
                        "turn batch must cover at least 2 turns, got {turns}"
                    ));
                }
                let (due, delta) = decode_turn_body(&mut r)?;
                Payload::TurnBatch { turns, due, delta }
            }
            t => return bad(format!("bad payload tag {t}")),
        };
        if r.remaining() != 0 {
            return bad("trailing bytes after entry");
        }
        Ok(Entry {
            seq,
            epoch,
            payload,
        })
    }
}

fn hash_turn_body(ctx: &mut Context, due: Option<i64>, delta: &PageDelta) {
    match due {
        None => ctx.update(&[0]),
        Some(d) => {
            ctx.update(&[1]);
            ctx.update(&d.to_be_bytes());
        }
    }
    ctx.update(&delta.page_size.to_be_bytes());
    ctx.update(&delta.db_pages.to_be_bytes());
    ctx.update(&(delta.pages.len() as u32).to_be_bytes());
    for (pgno, image) in &delta.pages {
        ctx.update(&pgno.to_be_bytes());
        ctx.update(image);
    }
}

fn encode_turn_body(out: &mut Vec<u8>, due: Option<i64>, delta: &PageDelta) {
    match due {
        None => out.push(0),
        Some(d) => {
            out.push(1);
            out.extend_from_slice(&d.to_be_bytes());
        }
    }
    out.extend_from_slice(&delta.page_size.to_be_bytes());
    out.extend_from_slice(&delta.db_pages.to_be_bytes());
    out.extend_from_slice(&(delta.pages.len() as u32).to_be_bytes());
    for (pgno, image) in &delta.pages {
        out.extend_from_slice(&pgno.to_be_bytes());
        out.extend_from_slice(image);
    }
}

fn decode_turn_body(r: &mut Reader<'_>) -> Result<(Option<i64>, PageDelta), CodecError> {
    let due = match r.u8()? {
        0 => None,
        1 => Some(r.u64()? as i64),
        f => return bad(format!("bad due flag {f}")),
    };
    let page_size = r.u32()?;
    let db_pages = r.u32()?;
    let count = r.u32()? as usize;
    let stride = 4usize.saturating_add(page_size as usize);
    if count.saturating_mul(stride) > r.remaining() {
        return bad("page count exceeds entry length");
    }
    let mut pages = Vec::with_capacity(count);
    for _ in 0..count {
        let pgno = r.u32()?;
        pages.push((pgno, r.take(page_size as usize)?.to_vec()));
    }
    let delta = PageDelta {
        page_size,
        db_pages,
        pages,
    };
    delta.validate()?;
    Ok((due, delta))
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.bytes.len() - self.at
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], CodecError> {
        if n > self.remaining() {
            return bad("truncated entry");
        }
        let s = &self.bytes[self.at..self.at + n];
        self.at += n;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, CodecError> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, CodecError> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
}

/// Chain hash of `entry` following an entry with hash `prev`.
pub fn chain(prev: &Hash, entry: &Entry) -> Hash {
    let mut h = Context::new(&SHA256);
    h.update(CHAIN_DOMAIN);
    h.update(&prev.0);
    entry.update_hash(&mut h);
    Hash(h.finish().as_ref().try_into().unwrap())
}

/// Chain hash of an already-encoded entry following an entry with hash `prev`.
pub fn chain_encoded(prev: &Hash, encoded: &[u8]) -> Hash {
    let mut h = Context::new(&SHA256);
    h.update(CHAIN_DOMAIN);
    h.update(&prev.0);
    h.update(encoded);
    Hash(h.finish().as_ref().try_into().unwrap())
}

/// SHA-256 digest of a base database image, with domain separation.
pub fn base_digest(image: &[u8]) -> Hash {
    let mut h = Context::new(&SHA256);
    h.update(BASE_DIGEST_DOMAIN);
    h.update(image);
    Hash(h.finish().as_ref().try_into().unwrap())
}

/// Compacted state after applying every log entry with `seq <= pos.seq`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Base {
    pub pos: LogPos,
    /// Number of `Payload::Turn` entries with `seq <= pos.seq`.
    pub turns: u64,
    /// Due time of the last `Payload::Turn` entry with `seq <= pos.seq`.
    pub due: Option<i64>,
    /// Materialized database image after all turns `<= pos.seq` (may be empty).
    pub image: Vec<u8>,
    /// Domain-separated SHA-256 of `image` (see [`base_digest`]).
    pub digest: Hash,
}

impl Base {
    /// Construct a [`Base`] with a freshly computed digest.
    pub fn new(pos: LogPos, turns: u64, due: Option<i64>, image: Vec<u8>) -> Self {
        let digest = base_digest(&image);
        Self {
            pos,
            turns,
            due,
            image,
            digest,
        }
    }

    /// Verify metadata bounds and that `digest` matches `image`.
    pub fn verify(&self) -> Result<(), CodecError> {
        if self.pos.seq == 0 || self.pos.epoch == 0 {
            return bad("base seq and epoch start at 1");
        }
        if base_digest(&self.image) != self.digest {
            return bad("base digest mismatch");
        }
        Ok(())
    }
}

/// An entry as stored by a replica, with its chain hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub entry: Entry,
    pub hash: Hash,
}

impl Stored {
    pub fn pos(&self) -> LogPos {
        LogPos {
            seq: self.entry.seq,
            epoch: self.entry.epoch,
            hash: self.hash,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(seq: u64) -> Entry {
        Entry {
            seq,
            epoch: 3,
            payload: Payload::Turn {
                due: Some(-7),
                delta: PageDelta {
                    page_size: 512,
                    db_pages: 4,
                    pages: vec![(1, vec![1; 512]), (4, vec![4; 512])],
                },
            },
        }
    }

    #[test]
    fn round_trip() {
        for e in [
            turn(9),
            Entry {
                seq: 1,
                epoch: 1,
                payload: Payload::EpochStart,
            },
        ] {
            assert_eq!(Entry::decode(&e.encode()).unwrap(), e);
        }
    }

    #[test]
    fn rejects_malformed() {
        let good = turn(2).encode();
        assert!(Entry::decode(&good[..good.len() - 1]).is_err());
        let mut long = good.clone();
        long.push(0);
        assert!(Entry::decode(&long).is_err());
        let mut bad_pg = turn(2);
        if let Payload::Turn { delta, .. } = &mut bad_pg.payload {
            delta.pages.swap(0, 1);
        }
        assert!(Entry::decode(&bad_pg.encode()).is_err());
        // A huge page count must not allocate before failing.
        let mut huge = good.clone();
        let count_at = 4 + 8 + 8 + 1 + 1 + 8 + 4 + 4;
        huge[count_at..count_at + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(Entry::decode(&huge).is_err());
    }

    #[test]
    fn chain_depends_on_prefix() {
        let e = turn(2);
        let a = chain(&Hash::GENESIS, &e);
        let b = chain(&a, &e);
        assert_ne!(a, b);
        assert_eq!(a, chain(&Hash::GENESIS, &e));
    }

    #[test]
    fn base_digest_verification() {
        let pos = LogPos {
            seq: 3,
            epoch: 2,
            hash: Hash([0xAA; 32]),
        };
        let b = Base::new(pos, 2, Some(100), vec![1, 2, 3, 4]);
        assert!(b.verify().is_ok());

        // Digest is domain-separated from raw SHA-256.
        let raw = Hash(
            ring::digest::digest(&SHA256, &b.image)
                .as_ref()
                .try_into()
                .unwrap(),
        );
        assert_ne!(b.digest, raw);

        // Tampered image fails verification.
        let mut tampered = b.clone();
        tampered.image[0] ^= 1;
        assert!(tampered.verify().is_err());

        // Tampered digest fails verification.
        let mut bad_digest = b.clone();
        bad_digest.digest.0[0] ^= 1;
        assert!(bad_digest.verify().is_err());

        // Zero seq or epoch fail verification; turns may exceed seq when
        // coalesced turn batches are present.
        let mut bad_seq = b.clone();
        bad_seq.pos.seq = 0;
        assert!(bad_seq.verify().is_err());
        let mut bad_epoch = b.clone();
        bad_epoch.pos.epoch = 0;
        assert!(bad_epoch.verify().is_err());
        let batch_base = Base::new(pos, 16, Some(100), vec![1, 2, 3, 4]);
        assert!(batch_base.verify().is_ok());

        // TurnBatch round-trip and coalesce checks.
        let d1 = PageDelta {
            page_size: 512,
            db_pages: 4,
            pages: vec![(1, vec![1; 512]), (3, vec![3; 512]), (4, vec![4; 512])],
        };
        let d2 = PageDelta {
            page_size: 512,
            db_pages: 3,
            pages: vec![(1, vec![9; 512]), (2, vec![2; 512])],
        };
        let merged = PageDelta::coalesce([&d1, &d2]).unwrap();
        assert_eq!(merged.db_pages, 3);
        assert_eq!(
            merged.pages,
            vec![(1, vec![9; 512]), (2, vec![2; 512]), (3, vec![3; 512])]
        );
        let batch_entry = Entry {
            seq: 2,
            epoch: 3,
            payload: Payload::TurnBatch {
                turns: 2,
                due: Some(55),
                delta: merged,
            },
        };
        let encoded = batch_entry.encode();
        assert_eq!(Entry::decode(&encoded).unwrap(), batch_entry);
        assert_eq!(
            chain(&Hash::GENESIS, &batch_entry),
            chain_encoded(&Hash::GENESIS, &encoded)
        );
        let bad_batch = Entry {
            seq: 2,
            epoch: 3,
            payload: Payload::TurnBatch {
                turns: 1,
                due: None,
                delta: d1,
            },
        };
        assert!(Entry::decode(&bad_batch.encode()).is_err());

        // Empty image is valid.
        let empty = Base::new(pos, 0, None, Vec::new());
        assert!(empty.verify().is_ok());
    }
}
