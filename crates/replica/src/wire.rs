//! Compact binary wire format for replica HTTP RPCs.
//!
//! Every payload begins with the 4-byte magic `RLW1`. All integers are
//! big-endian. Strings and encoded [`Entry`] blobs are prefixed with a `u32`
//! byte length. Decoders reject truncated payloads, impossible counts, invalid
//! UTF-8, invalid entries, and trailing bytes.

use std::fmt;

use regional_log::{
    AppendReply, AppendRequest, Entry, Epoch, Hash, LogPos, SealReply, Seq, Stored,
};

const WIRE_MAGIC: &[u8; 4] = b"RLW1";

const TAG_SEAL_SEALED: u8 = 0;
const TAG_SEAL_FENCED: u8 = 1;

const TAG_APPEND_OK: u8 = 0;
const TAG_APPEND_FENCED: u8 = 1;
const TAG_APPEND_MISMATCH: u8 = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireError(pub String);

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "wire: {}", self.0)
    }
}

impl std::error::Error for WireError {}

fn bad<T>(msg: impl Into<String>) -> Result<T, WireError> {
    Err(WireError(msg.into()))
}

fn push_len(out: &mut Vec<u8>, len: usize, what: &str) -> Result<(), WireError> {
    let len = u32::try_from(len).map_err(|_| WireError(format!("{what} length exceeds u32")))?;
    out.extend_from_slice(&len.to_be_bytes());
    Ok(())
}

fn push_str(out: &mut Vec<u8>, s: &str, what: &str) -> Result<(), WireError> {
    push_len(out, s.len(), what)?;
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn push_opt_pos(out: &mut Vec<u8>, pos: Option<LogPos>) {
    match pos {
        None => out.push(0),
        Some(p) => {
            out.push(1);
            out.extend_from_slice(&p.seq.to_be_bytes());
            out.extend_from_slice(&p.epoch.to_be_bytes());
            out.extend_from_slice(&p.hash.0);
        }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self, WireError> {
        let mut r = Self { bytes, at: 0 };
        if r.take(4)? != WIRE_MAGIC {
            return bad("bad wire magic");
        }
        Ok(r)
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.at
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        if n > self.remaining() {
            return bad("truncated payload");
        }
        let s = &self.bytes[self.at..self.at + n];
        self.at += n;
        Ok(s)
    }

    fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> Result<i64, WireError> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn hash(&mut self) -> Result<Hash, WireError> {
        let raw: [u8; 32] = self.take(32)?.try_into().unwrap();
        Ok(Hash(raw))
    }

    fn string(&mut self) -> Result<String, WireError> {
        let len = self.u32()? as usize;
        let raw = self.take(len)?;
        std::str::from_utf8(raw)
            .map(str::to_owned)
            .map_err(|_| WireError("invalid utf-8 string".into()))
    }

    fn opt_pos(&mut self) -> Result<Option<LogPos>, WireError> {
        match self.u8()? {
            0 => Ok(None),
            1 => {
                let seq = self.u64()?;
                let epoch = self.u64()?;
                let hash = self.hash()?;
                Ok(Some(LogPos { seq, epoch, hash }))
            }
            tag => bad(format!("bad optional LogPos tag {tag}")),
        }
    }

    fn finish(self) -> Result<(), WireError> {
        if self.remaining() != 0 {
            return bad("trailing bytes in payload");
        }
        Ok(())
    }
}

pub fn encode_seal_req(key: &str, epoch: Epoch) -> Result<Vec<u8>, WireError> {
    let mut out = Vec::with_capacity(4 + 4 + key.len() + 8);
    out.extend_from_slice(WIRE_MAGIC);
    push_str(&mut out, key, "key")?;
    out.extend_from_slice(&epoch.to_be_bytes());
    Ok(out)
}

pub fn decode_seal_req(bytes: &[u8]) -> Result<(String, Epoch), WireError> {
    let mut r = Reader::new(bytes)?;
    let key = r.string()?;
    let epoch = r.u64()?;
    r.finish()?;
    Ok((key, epoch))
}

pub fn encode_seal_reply(reply: &SealReply) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(WIRE_MAGIC);
    match reply {
        SealReply::Sealed { promised, last } => {
            out.push(TAG_SEAL_SEALED);
            out.extend_from_slice(&promised.to_be_bytes());
            push_opt_pos(&mut out, *last);
        }
        SealReply::Fenced { promised } => {
            out.push(TAG_SEAL_FENCED);
            out.extend_from_slice(&promised.to_be_bytes());
        }
    }
    out
}

pub fn decode_seal_reply(bytes: &[u8]) -> Result<SealReply, WireError> {
    let mut r = Reader::new(bytes)?;
    let reply = match r.u8()? {
        TAG_SEAL_SEALED => {
            let promised = r.u64()?;
            let last = r.opt_pos()?;
            SealReply::Sealed { promised, last }
        }
        TAG_SEAL_FENCED => {
            let promised = r.u64()?;
            SealReply::Fenced { promised }
        }
        tag => return bad(format!("bad seal reply tag {tag}")),
    };
    r.finish()?;
    Ok(reply)
}

pub fn encode_append_req(key: &str, req: &AppendRequest) -> Result<Vec<u8>, WireError> {
    let mut out = Vec::with_capacity(4 + 4 + key.len() + 8 + 8 + 32 + 4);
    out.extend_from_slice(WIRE_MAGIC);
    push_str(&mut out, key, "key")?;
    out.extend_from_slice(&req.leader_epoch.to_be_bytes());
    out.extend_from_slice(&req.prev_seq.to_be_bytes());
    out.extend_from_slice(&req.prev_hash.0);
    push_len(&mut out, req.entries.len(), "entry count")?;
    for entry in &req.entries {
        let encoded = entry.encode();
        push_len(&mut out, encoded.len(), "entry")?;
        out.extend_from_slice(&encoded);
    }
    Ok(out)
}

pub fn decode_append_req(bytes: &[u8]) -> Result<(String, AppendRequest), WireError> {
    let mut r = Reader::new(bytes)?;
    let key = r.string()?;
    let leader_epoch = r.u64()?;
    let prev_seq = r.u64()?;
    let prev_hash = r.hash()?;
    let count = r.u32()? as usize;
    // Each encoded entry has at least a 4-byte length prefix plus 21 bytes of header.
    if count > r.remaining() / 25 {
        return bad("entry count exceeds payload length");
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let len = r.u32()? as usize;
        let raw = r.take(len)?;
        let entry = Entry::decode(raw).map_err(|e| WireError(e.to_string()))?;
        entries.push(entry);
    }
    r.finish()?;
    Ok((
        key,
        AppendRequest {
            leader_epoch,
            prev_seq,
            prev_hash,
            entries,
        },
    ))
}

pub fn encode_append_reply(reply: &AppendReply) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(WIRE_MAGIC);
    match reply {
        AppendReply::Ok { matched } => {
            out.push(TAG_APPEND_OK);
            out.extend_from_slice(&matched.to_be_bytes());
        }
        AppendReply::Fenced { promised } => {
            out.push(TAG_APPEND_FENCED);
            out.extend_from_slice(&promised.to_be_bytes());
        }
        AppendReply::Mismatch { last } => {
            out.push(TAG_APPEND_MISMATCH);
            push_opt_pos(&mut out, *last);
        }
    }
    out
}

pub fn decode_append_reply(bytes: &[u8]) -> Result<AppendReply, WireError> {
    let mut r = Reader::new(bytes)?;
    let reply = match r.u8()? {
        TAG_APPEND_OK => AppendReply::Ok { matched: r.u64()? },
        TAG_APPEND_FENCED => AppendReply::Fenced { promised: r.u64()? },
        TAG_APPEND_MISMATCH => AppendReply::Mismatch { last: r.opt_pos()? },
        tag => return bad(format!("bad append reply tag {tag}")),
    };
    r.finish()?;
    Ok(reply)
}

pub fn encode_read_req(key: &str, from: Seq, max: usize) -> Result<Vec<u8>, WireError> {
    let mut out = Vec::with_capacity(4 + 4 + key.len() + 8 + 8);
    out.extend_from_slice(WIRE_MAGIC);
    push_str(&mut out, key, "key")?;
    out.extend_from_slice(&from.to_be_bytes());
    out.extend_from_slice(&(max as u64).to_be_bytes());
    Ok(out)
}

pub fn decode_read_req(bytes: &[u8]) -> Result<(String, Seq, usize), WireError> {
    let mut r = Reader::new(bytes)?;
    let key = r.string()?;
    let from = r.u64()?;
    let max = usize::try_from(r.u64()?).unwrap_or(usize::MAX);
    r.finish()?;
    Ok((key, from, max))
}

pub fn encode_read_reply(entries: &[Stored]) -> Result<Vec<u8>, WireError> {
    let mut out = Vec::with_capacity(8 + entries.len() * 64);
    out.extend_from_slice(WIRE_MAGIC);
    push_len(&mut out, entries.len(), "stored count")?;
    for stored in entries {
        out.extend_from_slice(&stored.hash.0);
        let encoded = stored.entry.encode();
        push_len(&mut out, encoded.len(), "entry")?;
        out.extend_from_slice(&encoded);
    }
    Ok(out)
}

pub fn decode_read_reply(bytes: &[u8]) -> Result<Vec<Stored>, WireError> {
    let mut r = Reader::new(bytes)?;
    let count = r.u32()? as usize;
    // Each item has a 32-byte hash, 4-byte length, and >=21-byte entry.
    if count > r.remaining() / 57 {
        return bad("stored count exceeds payload length");
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let hash = r.hash()?;
        let len = r.u32()? as usize;
        let raw = r.take(len)?;
        let entry = Entry::decode(raw).map_err(|e| WireError(e.to_string()))?;
        entries.push(Stored { entry, hash });
    }
    r.finish()?;
    Ok(entries)
}

pub fn encode_due_req(now: i64, limit: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 8 + 8);
    out.extend_from_slice(WIRE_MAGIC);
    out.extend_from_slice(&now.to_be_bytes());
    out.extend_from_slice(&(limit as u64).to_be_bytes());
    out
}

pub fn decode_due_req(bytes: &[u8]) -> Result<(i64, usize), WireError> {
    let mut r = Reader::new(bytes)?;
    let now = r.i64()?;
    let limit = usize::try_from(r.u64()?).unwrap_or(usize::MAX);
    r.finish()?;
    Ok((now, limit))
}

pub fn encode_due_reply(items: &[(String, i64)]) -> Result<Vec<u8>, WireError> {
    let mut out = Vec::with_capacity(8 + items.len() * 24);
    out.extend_from_slice(WIRE_MAGIC);
    push_len(&mut out, items.len(), "due count")?;
    for (key, due) in items {
        push_str(&mut out, key, "key")?;
        out.extend_from_slice(&due.to_be_bytes());
    }
    Ok(out)
}

pub fn decode_due_reply(bytes: &[u8]) -> Result<Vec<(String, i64)>, WireError> {
    let mut r = Reader::new(bytes)?;
    let count = r.u32()? as usize;
    // Each item has at least a 4-byte key length plus an 8-byte timestamp.
    if count > r.remaining() / 12 {
        return bad("due count exceeds payload length");
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let key = r.string()?;
        let due = r.i64()?;
        items.push((key, due));
    }
    r.finish()?;
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;
    use regional_log::{PageDelta, Payload};

    #[test]
    fn round_trip_all_messages() {
        let pos = LogPos {
            seq: 7,
            epoch: 3,
            hash: Hash([0xAB; 32]),
        };

        let buf = encode_seal_req("obj/1", 42).unwrap();
        assert_eq!(decode_seal_req(&buf).unwrap(), ("obj/1".into(), 42));

        for reply in [
            SealReply::Sealed {
                promised: 42,
                last: None,
            },
            SealReply::Sealed {
                promised: 42,
                last: Some(pos),
            },
            SealReply::Fenced { promised: 99 },
        ] {
            assert_eq!(
                decode_seal_reply(&encode_seal_reply(&reply)).unwrap(),
                reply
            );
        }

        let entry = Entry {
            seq: 1,
            epoch: 3,
            payload: Payload::Turn {
                due: Some(-5),
                delta: PageDelta {
                    page_size: 512,
                    db_pages: 2,
                    pages: vec![(1, vec![7; 512])],
                },
            },
        };
        let append_req = AppendRequest {
            leader_epoch: 3,
            prev_seq: 0,
            prev_hash: Hash::GENESIS,
            entries: vec![entry.clone()],
        };
        let buf = encode_append_req("k", &append_req).unwrap();
        assert_eq!(decode_append_req(&buf).unwrap(), ("k".into(), append_req));

        for reply in [
            AppendReply::Ok { matched: 5 },
            AppendReply::Fenced { promised: 9 },
            AppendReply::Mismatch { last: None },
            AppendReply::Mismatch { last: Some(pos) },
        ] {
            assert_eq!(
                decode_append_reply(&encode_append_reply(&reply)).unwrap(),
                reply
            );
        }

        let buf = encode_read_req("k", 1, 256).unwrap();
        assert_eq!(decode_read_req(&buf).unwrap(), ("k".into(), 1, 256));

        let stored = vec![Stored {
            entry,
            hash: Hash([0x55; 32]),
        }];
        let buf = encode_read_reply(&stored).unwrap();
        assert_eq!(decode_read_reply(&buf).unwrap(), stored);

        let buf = encode_due_req(12345, 100);
        assert_eq!(decode_due_req(&buf).unwrap(), (12345, 100));

        let due = vec![("a".into(), -10), ("b".into(), 0)];
        let buf = encode_due_reply(&due).unwrap();
        assert_eq!(decode_due_reply(&buf).unwrap(), due);
    }

    #[test]
    fn rejects_trailing_and_huge_counts() {
        let mut buf = encode_seal_req("k", 1).unwrap();
        buf.push(0);
        assert!(decode_seal_req(&buf).is_err());

        // Huge due count must fail without allocating.
        let mut bad_due = Vec::new();
        bad_due.extend_from_slice(WIRE_MAGIC);
        bad_due.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_due_reply(&bad_due).is_err());
    }
}
