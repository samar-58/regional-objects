//! Compact binary wire format for replica HTTP RPCs.
//!
//! Every payload begins with the 4-byte magic `RLW2`. Payloads carrying the
//! previous format magic (`RLW1`) are rejected cleanly. All integers are
//! big-endian. Strings and encoded [`Entry`] blobs are prefixed with a `u32`
//! byte length. Decoders reject truncated payloads, impossible counts, invalid
//! UTF-8, invalid entries, oversized base images, and trailing bytes.

use std::fmt;

use regional_log::{
    AppendReply, AppendRequest, Base, Entry, Epoch, Hash, InstallReply, InstallRequest, KeyHint,
    LogPos, SealReply, Seq, Stored,
};

const WIRE_MAGIC: &[u8; 4] = b"RLW2";

/// Maximum number of keys allowed in a single `/v1/hints` request or reply.
pub const MAX_HINTS_KEYS: usize = 8192;
/// Maximum allowed base database image size in bytes (16 MiB).
pub const MAX_BASE_IMAGE_BYTES: usize = 16 * 1024 * 1024;

const TAG_SEAL_SEALED: u8 = 0;
const TAG_SEAL_FENCED: u8 = 1;

const TAG_APPEND_OK: u8 = 0;
const TAG_APPEND_FENCED: u8 = 1;
const TAG_APPEND_MISMATCH: u8 = 2;

const TAG_INSTALL_OK: u8 = 0;
const TAG_INSTALL_FENCED: u8 = 1;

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

fn push_opt_i64(out: &mut Vec<u8>, val: Option<i64>) {
    match val {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_be_bytes());
        }
    }
}

fn push_opt_hint(out: &mut Vec<u8>, hint: Option<&KeyHint>) {
    match hint {
        None => out.push(0),
        Some(h) => {
            out.push(1);
            out.extend_from_slice(&h.last.seq.to_be_bytes());
            out.extend_from_slice(&h.last.epoch.to_be_bytes());
            out.extend_from_slice(&h.last.hash.0);
            push_opt_i64(out, h.due);
        }
    }
}

fn push_base(out: &mut Vec<u8>, base: &Base) -> Result<(), WireError> {
    if base.image.len() > MAX_BASE_IMAGE_BYTES {
        return bad(format!(
            "base image size {} exceeds maximum {MAX_BASE_IMAGE_BYTES}",
            base.image.len()
        ));
    }
    out.extend_from_slice(&base.pos.seq.to_be_bytes());
    out.extend_from_slice(&base.pos.epoch.to_be_bytes());
    out.extend_from_slice(&base.pos.hash.0);
    out.extend_from_slice(&base.turns.to_be_bytes());
    push_opt_i64(out, base.due);
    out.extend_from_slice(&base.digest.0);
    push_len(out, base.image.len(), "base image")?;
    out.extend_from_slice(&base.image);
    Ok(())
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

    fn opt_i64(&mut self) -> Result<Option<i64>, WireError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.i64()?)),
            tag => bad(format!("bad optional i64 tag {tag}")),
        }
    }

    fn opt_hint(&mut self) -> Result<Option<KeyHint>, WireError> {
        match self.u8()? {
            0 => Ok(None),
            1 => {
                let seq = self.u64()?;
                let epoch = self.u64()?;
                let hash = self.hash()?;
                let due = self.opt_i64()?;
                Ok(Some(KeyHint {
                    last: LogPos { seq, epoch, hash },
                    due,
                }))
            }
            tag => bad(format!("bad optional KeyHint tag {tag}")),
        }
    }

    fn base(&mut self) -> Result<Base, WireError> {
        let seq = self.u64()?;
        let epoch = self.u64()?;
        let hash = self.hash()?;
        let turns = self.u64()?;
        let due = self.opt_i64()?;
        let digest = self.hash()?;
        let image_len = self.u32()? as usize;
        if image_len > MAX_BASE_IMAGE_BYTES {
            return bad(format!(
                "base image size {image_len} exceeds maximum {MAX_BASE_IMAGE_BYTES}"
            ));
        }
        let image = self.take(image_len)?.to_vec();
        Ok(Base {
            pos: LogPos { seq, epoch, hash },
            turns,
            due,
            image,
            digest,
        })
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
    let mut out = Vec::with_capacity(112);
    out.extend_from_slice(WIRE_MAGIC);
    match reply {
        SealReply::Sealed {
            promised,
            last,
            base,
        } => {
            out.push(TAG_SEAL_SEALED);
            out.extend_from_slice(&promised.to_be_bytes());
            push_opt_pos(&mut out, *last);
            push_opt_pos(&mut out, *base);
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
            let base = r.opt_pos()?;
            SealReply::Sealed {
                promised,
                last,
                base,
            }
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
    let entries_bytes: usize = req.entries.iter().map(|e| 4 + e.encoded_len()).sum();
    let mut out = Vec::with_capacity(4 + 4 + key.len() + 8 + 8 + 32 + 8 + 4 + entries_bytes);
    out.extend_from_slice(WIRE_MAGIC);
    push_str(&mut out, key, "key")?;
    out.extend_from_slice(&req.leader_epoch.to_be_bytes());
    out.extend_from_slice(&req.prev_seq.to_be_bytes());
    out.extend_from_slice(&req.prev_hash.0);
    out.extend_from_slice(&req.commit.to_be_bytes());
    push_len(&mut out, req.entries.len(), "entry count")?;
    for entry in &req.entries {
        push_len(&mut out, entry.encoded_len(), "entry")?;
        entry.encode_into(&mut out);
    }
    Ok(out)
}

pub fn decode_append_req(bytes: &[u8]) -> Result<(String, AppendRequest), WireError> {
    let mut r = Reader::new(bytes)?;
    let key = r.string()?;
    let leader_epoch = r.u64()?;
    let prev_seq = r.u64()?;
    let prev_hash = r.hash()?;
    let commit = r.u64()?;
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
            commit,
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

pub fn encode_install_req(key: &str, req: &InstallRequest) -> Result<Vec<u8>, WireError> {
    let mut out = Vec::with_capacity(4 + 4 + key.len() + 8 + 101 + req.base.image.len());
    out.extend_from_slice(WIRE_MAGIC);
    push_str(&mut out, key, "key")?;
    out.extend_from_slice(&req.leader_epoch.to_be_bytes());
    push_base(&mut out, &req.base)?;
    Ok(out)
}

pub fn decode_install_req(bytes: &[u8]) -> Result<(String, InstallRequest), WireError> {
    let mut r = Reader::new(bytes)?;
    let key = r.string()?;
    let leader_epoch = r.u64()?;
    let base = r.base()?;
    r.finish()?;
    Ok((key, InstallRequest { leader_epoch, base }))
}

pub fn encode_install_reply(reply: &InstallReply) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(WIRE_MAGIC);
    match reply {
        InstallReply::Ok { matched } => {
            out.push(TAG_INSTALL_OK);
            out.extend_from_slice(&matched.to_be_bytes());
        }
        InstallReply::Fenced { promised } => {
            out.push(TAG_INSTALL_FENCED);
            out.extend_from_slice(&promised.to_be_bytes());
        }
    }
    out
}

pub fn decode_install_reply(bytes: &[u8]) -> Result<InstallReply, WireError> {
    let mut r = Reader::new(bytes)?;
    let reply = match r.u8()? {
        TAG_INSTALL_OK => InstallReply::Ok { matched: r.u64()? },
        TAG_INSTALL_FENCED => InstallReply::Fenced { promised: r.u64()? },
        tag => return bad(format!("bad install reply tag {tag}")),
    };
    r.finish()?;
    Ok(reply)
}

pub fn encode_base_req(key: &str) -> Result<Vec<u8>, WireError> {
    let mut out = Vec::with_capacity(4 + 4 + key.len());
    out.extend_from_slice(WIRE_MAGIC);
    push_str(&mut out, key, "key")?;
    Ok(out)
}

pub fn decode_base_req(bytes: &[u8]) -> Result<String, WireError> {
    let mut r = Reader::new(bytes)?;
    let key = r.string()?;
    r.finish()?;
    Ok(key)
}

pub fn encode_base_reply(base: Option<&Base>) -> Result<Vec<u8>, WireError> {
    let cap = 5 + base.map_or(0, |b| 101 + b.image.len());
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(WIRE_MAGIC);
    match base {
        None => out.push(0),
        Some(b) => {
            out.push(1);
            push_base(&mut out, b)?;
        }
    }
    Ok(out)
}

pub fn decode_base_reply(bytes: &[u8]) -> Result<Option<Base>, WireError> {
    let mut r = Reader::new(bytes)?;
    let base = match r.u8()? {
        0 => None,
        1 => Some(r.base()?),
        tag => return bad(format!("bad optional Base tag {tag}")),
    };
    r.finish()?;
    Ok(base)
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

pub fn encode_hints_req(keys: &[String]) -> Result<Vec<u8>, WireError> {
    if keys.len() > MAX_HINTS_KEYS {
        return bad(format!(
            "hints key count {} exceeds maximum {MAX_HINTS_KEYS}",
            keys.len()
        ));
    }
    let body_bytes: usize = keys.iter().map(|k| 4 + k.len()).sum();
    let mut out = Vec::with_capacity(8 + body_bytes);
    out.extend_from_slice(WIRE_MAGIC);
    push_len(&mut out, keys.len(), "hints key count")?;
    for key in keys {
        push_str(&mut out, key, "key")?;
    }
    Ok(out)
}

pub fn decode_hints_req(bytes: &[u8]) -> Result<Vec<String>, WireError> {
    let mut r = Reader::new(bytes)?;
    let count = r.u32()? as usize;
    if count > MAX_HINTS_KEYS {
        return bad(format!(
            "hints key count {count} exceeds maximum {MAX_HINTS_KEYS}"
        ));
    }
    // Each key string has at least a 4-byte length prefix.
    if count > r.remaining() / 4 {
        return bad("hints key count exceeds payload length");
    }
    let mut keys = Vec::with_capacity(count);
    for _ in 0..count {
        keys.push(r.string()?);
    }
    r.finish()?;
    Ok(keys)
}

pub fn encode_hints_reply(hints: &[Option<KeyHint>]) -> Result<Vec<u8>, WireError> {
    if hints.len() > MAX_HINTS_KEYS {
        return bad(format!(
            "hints reply count {} exceeds maximum {MAX_HINTS_KEYS}",
            hints.len()
        ));
    }
    let mut out = Vec::with_capacity(8 + hints.len() * 58);
    out.extend_from_slice(WIRE_MAGIC);
    push_len(&mut out, hints.len(), "hints reply count")?;
    for hint in hints {
        push_opt_hint(&mut out, hint.as_ref());
    }
    Ok(out)
}

pub fn decode_hints_reply(bytes: &[u8]) -> Result<Vec<Option<KeyHint>>, WireError> {
    let mut r = Reader::new(bytes)?;
    let count = r.u32()? as usize;
    if count > MAX_HINTS_KEYS {
        return bad(format!(
            "hints reply count {count} exceeds maximum {MAX_HINTS_KEYS}"
        ));
    }
    // Each optional KeyHint occupies at least 1 tag byte.
    if count > r.remaining() {
        return bad("hints reply count exceeds payload length");
    }
    let mut hints = Vec::with_capacity(count);
    for _ in 0..count {
        hints.push(r.opt_hint()?);
    }
    r.finish()?;
    Ok(hints)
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
        let base_pos = LogPos {
            seq: 4,
            epoch: 2,
            hash: Hash([0xCD; 32]),
        };

        let buf = encode_seal_req("obj/1", 42).unwrap();
        assert_eq!(decode_seal_req(&buf).unwrap(), ("obj/1".into(), 42));

        for reply in [
            SealReply::Sealed {
                promised: 42,
                last: None,
                base: None,
            },
            SealReply::Sealed {
                promised: 42,
                last: Some(pos),
                base: None,
            },
            SealReply::Sealed {
                promised: 42,
                last: Some(pos),
                base: Some(base_pos),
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
            commit: 42,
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

        let base = Base::new(base_pos, 3, Some(-77), vec![0x42; 1024]);
        let install_req = InstallRequest {
            leader_epoch: 5,
            base: base.clone(),
        };
        let buf = encode_install_req("k", &install_req).unwrap();
        assert_eq!(decode_install_req(&buf).unwrap(), ("k".into(), install_req));

        for reply in [
            InstallReply::Ok { matched: 4 },
            InstallReply::Fenced { promised: 11 },
        ] {
            assert_eq!(
                decode_install_reply(&encode_install_reply(&reply)).unwrap(),
                reply
            );
        }

        let buf = encode_base_req("k/base").unwrap();
        assert_eq!(decode_base_req(&buf).unwrap(), "k/base");

        let buf_none = encode_base_reply(None).unwrap();
        assert_eq!(decode_base_reply(&buf_none).unwrap(), None);

        let buf_some = encode_base_reply(Some(&base)).unwrap();
        assert_eq!(decode_base_reply(&buf_some).unwrap(), Some(base));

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

        let keys: Vec<String> = vec!["a".into(), "".into(), "obj/ünicode/42".into()];
        let buf = encode_hints_req(&keys).unwrap();
        assert_eq!(decode_hints_req(&buf).unwrap(), keys);

        let empty_keys: Vec<String> = Vec::new();
        let buf = encode_hints_req(&empty_keys).unwrap();
        assert_eq!(decode_hints_req(&buf).unwrap(), empty_keys);

        let hints = vec![
            None,
            Some(KeyHint {
                last: pos,
                due: None,
            }),
            Some(KeyHint {
                last: LogPos {
                    seq: 1,
                    epoch: 1,
                    hash: Hash([0x11; 32]),
                },
                due: Some(i64::MIN),
            }),
            Some(KeyHint {
                last: LogPos {
                    seq: u64::MAX,
                    epoch: 9,
                    hash: Hash([0xFF; 32]),
                },
                due: Some(i64::MAX),
            }),
        ];
        let buf = encode_hints_reply(&hints).unwrap();
        assert_eq!(decode_hints_reply(&buf).unwrap(), hints);

        let buf = encode_hints_reply(&[]).unwrap();
        assert_eq!(decode_hints_reply(&buf).unwrap(), vec![]);
    }

    #[test]
    fn rejects_old_rlw1_magic_cleanly() {
        let mut seal_v1 = encode_seal_req("k", 1).unwrap();
        seal_v1[..4].copy_from_slice(b"RLW1");
        assert!(decode_seal_req(&seal_v1).is_err());

        let mut base_v1 = encode_base_req("k").unwrap();
        base_v1[..4].copy_from_slice(b"RLW1");
        assert!(decode_base_req(&base_v1).is_err());

        let mut due_v1 = encode_due_req(0, 10);
        due_v1[..4].copy_from_slice(b"RLW1");
        assert!(decode_due_req(&due_v1).is_err());
    }

    #[test]
    fn rejects_oversized_base_image_and_trailing_bytes() {
        let pos = LogPos {
            seq: 1,
            epoch: 1,
            hash: Hash([1; 32]),
        };
        let oversized = Base::new(pos, 1, None, vec![0u8; MAX_BASE_IMAGE_BYTES + 1]);
        assert!(encode_base_reply(Some(&oversized)).is_err());
        assert!(encode_install_req(
            "k",
            &InstallRequest {
                leader_epoch: 1,
                base: oversized,
            }
        )
        .is_err());

        // Oversized image_len on wire fails without allocating.
        let mut forged = Vec::new();
        forged.extend_from_slice(WIRE_MAGIC);
        forged.push(1); // Some(Base)
        forged.extend_from_slice(&1u64.to_be_bytes());
        forged.extend_from_slice(&1u64.to_be_bytes());
        forged.extend_from_slice(&[0u8; 32]);
        forged.extend_from_slice(&1u64.to_be_bytes());
        forged.push(0); // due = None
        forged.extend_from_slice(&[0u8; 32]);
        forged.extend_from_slice(&((MAX_BASE_IMAGE_BYTES as u32) + 1).to_be_bytes());
        assert!(decode_base_reply(&forged).is_err());

        let mut buf = encode_seal_req("k", 1).unwrap();
        buf.push(0);
        assert!(decode_seal_req(&buf).is_err());

        // Huge due count must fail without allocating.
        let mut bad_due = Vec::new();
        bad_due.extend_from_slice(WIRE_MAGIC);
        bad_due.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_due_reply(&bad_due).is_err());
    }

    #[test]
    fn hints_rejects_malformed_and_oversized_inputs() {
        // Bad magic (including old RLW1).
        assert!(decode_hints_req(b"NOPE\x00\x00\x00\x00").is_err());
        assert!(decode_hints_reply(b"NOPE\x00\x00\x00\x00").is_err());
        assert!(decode_hints_req(b"RLW1\x00\x00\x00\x00").is_err());
        assert!(decode_hints_reply(b"RLW1\x00\x00\x00\x00").is_err());

        // Truncated request header / key body.
        assert!(decode_hints_req(b"RLW2\x00\x00").is_err());
        let valid_req = encode_hints_req(&["alpha".into(), "beta".into()]).unwrap();
        for cut in 0..valid_req.len() {
            assert!(
                decode_hints_req(&valid_req[..cut]).is_err(),
                "expected truncated hints req at len {cut} to fail"
            );
        }

        // Trailing bytes on request.
        let mut trailing_req = valid_req.clone();
        trailing_req.push(0);
        assert!(decode_hints_req(&trailing_req).is_err());

        // Invalid UTF-8 in key.
        let mut bad_utf8 = Vec::new();
        bad_utf8.extend_from_slice(WIRE_MAGIC);
        bad_utf8.extend_from_slice(&1u32.to_be_bytes());
        bad_utf8.extend_from_slice(&2u32.to_be_bytes());
        bad_utf8.extend_from_slice(&[0xFF, 0xFE]);
        assert!(decode_hints_req(&bad_utf8).is_err());

        // Count exceeding MAX_HINTS_KEYS (both encode and decode).
        let too_many_keys: Vec<String> = (0..=MAX_HINTS_KEYS).map(|i| format!("k{i}")).collect();
        assert!(encode_hints_req(&too_many_keys).is_err());
        let mut over_limit_req = Vec::new();
        over_limit_req.extend_from_slice(WIRE_MAGIC);
        over_limit_req.extend_from_slice(&((MAX_HINTS_KEYS as u32) + 1).to_be_bytes());
        for _ in 0..=MAX_HINTS_KEYS {
            over_limit_req.extend_from_slice(&0u32.to_be_bytes());
        }
        assert!(decode_hints_req(&over_limit_req).is_err());

        // Huge count (u32::MAX) must fail without allocating.
        let mut huge_req = Vec::new();
        huge_req.extend_from_slice(WIRE_MAGIC);
        huge_req.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_hints_req(&huge_req).is_err());
        assert!(decode_hints_reply(&huge_req).is_err());

        // Truncated hints reply at every byte boundary.
        let valid_reply = encode_hints_reply(&[
            None,
            Some(KeyHint {
                last: LogPos {
                    seq: 2,
                    epoch: 1,
                    hash: Hash([0x22; 32]),
                },
                due: Some(1234),
            }),
        ])
        .unwrap();
        for cut in 0..valid_reply.len() {
            assert!(
                decode_hints_reply(&valid_reply[..cut]).is_err(),
                "expected truncated hints reply at len {cut} to fail"
            );
        }

        // Trailing bytes on reply.
        let mut trailing_reply = valid_reply.clone();
        trailing_reply.push(0);
        assert!(decode_hints_reply(&trailing_reply).is_err());

        // Invalid outer KeyHint tag (2).
        let mut bad_hint_tag = Vec::new();
        bad_hint_tag.extend_from_slice(WIRE_MAGIC);
        bad_hint_tag.extend_from_slice(&1u32.to_be_bytes());
        bad_hint_tag.push(2);
        assert!(decode_hints_reply(&bad_hint_tag).is_err());

        // Invalid inner due Option tag (2).
        let mut bad_due_tag = Vec::new();
        bad_due_tag.extend_from_slice(WIRE_MAGIC);
        bad_due_tag.extend_from_slice(&1u32.to_be_bytes());
        bad_due_tag.push(1); // Some(KeyHint)
        bad_due_tag.extend_from_slice(&1u64.to_be_bytes());
        bad_due_tag.extend_from_slice(&1u64.to_be_bytes());
        bad_due_tag.extend_from_slice(&[0u8; 32]);
        bad_due_tag.push(2); // bad opt_i64 tag
        assert!(decode_hints_reply(&bad_due_tag).is_err());

        // Reply count exceeding MAX_HINTS_KEYS.
        let too_many_hints = vec![None; MAX_HINTS_KEYS + 1];
        assert!(encode_hints_reply(&too_many_hints).is_err());
        let mut over_limit_reply = Vec::new();
        over_limit_reply.extend_from_slice(WIRE_MAGIC);
        over_limit_reply.extend_from_slice(&((MAX_HINTS_KEYS as u32) + 1).to_be_bytes());
        over_limit_reply.resize(over_limit_reply.len() + MAX_HINTS_KEYS + 1, 0);
        assert!(decode_hints_reply(&over_limit_reply).is_err());
    }
}
