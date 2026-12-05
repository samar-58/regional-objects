use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use regional_log::{
    apply_delta, chain, materialize, quorum, Entry, Epoch, Hash, Leader, LeaderError, LogPos,
    PageDelta, Payload, Seq, Stored,
};

use super::network::Cluster;

pub fn turn(tag: i64) -> Payload {
    let pgno = ((tag.unsigned_abs() % 3) as u32) + 1;
    let fill = (tag.unsigned_abs() & 0xFF) as u8;
    Payload::Turn {
        due: Some(tag),
        delta: PageDelta {
            page_size: 512,
            db_pages: 3,
            pages: vec![(pgno, vec![fill; 512])],
        },
    }
}

pub fn tick(clock: &AtomicU64) -> u64 {
    clock.fetch_add(1, Ordering::SeqCst)
}

pub struct Attempt {
    tag: i64,
    assigned: Option<(Entry, LogPos)>,
    pub started: u64,
    pub result: Result<LogPos, LeaderError>,
}

pub fn append(owner: &mut Leader, tag: i64, clock: &AtomicU64) -> Attempt {
    // Compute the position before sending. A poisoned owner's subsequent calls
    // return its cached error and never assign a position to the new tag.
    let payload = turn(tag);
    let assigned = owner.poisoned().is_none().then(|| {
        let prev = owner.last().unwrap();
        let entry = Entry {
            seq: prev.seq + 1,
            epoch: owner.epoch(),
            payload: payload.clone(),
        };
        let pos = LogPos {
            seq: entry.seq,
            epoch: entry.epoch,
            hash: chain(&prev.hash, &entry),
        };
        (entry, pos)
    });
    let started = tick(clock);
    let result = owner.append(payload);
    Attempt {
        tag,
        assigned,
        started,
        result,
    }
}

#[derive(Default)]
pub struct Oracle {
    // This also includes inherited uncertain turns once EpochStart commits them.
    committed: BTreeMap<Seq, LogPos>,
    committed_entries: BTreeMap<Seq, Entry>,
    assigned: HashMap<i64, LogPos>,
    observed: HashMap<(Seq, Epoch), Hash>,
    pub recovered_epoch: Epoch,
}

impl Oracle {
    pub fn attempt(&mut self, attempt: Attempt, fence_at_start: Epoch) {
        if let Some((_, pos)) = &attempt.assigned {
            assert!(self.assigned.insert(attempt.tag, *pos).is_none());
        }
        match attempt.result {
            Ok(pos) => {
                let (entry, assigned_pos) = attempt
                    .assigned
                    .expect("unpoisoned attempt must have assigned position");
                assert_eq!(
                    pos, assigned_pos,
                    "acknowledged wrong position for tag {}",
                    attempt.tag
                );
                assert!(
                    pos.epoch >= fence_at_start,
                    "fenced epoch {} acknowledged tag {} after recovery at {fence_at_start}",
                    pos.epoch,
                    attempt.tag
                );
                self.commit(pos, Some(entry));
            }
            Err(LeaderError::NoQuorum(_) | LeaderError::Fenced { .. }) => {}
            Err(e) => panic!("append of valid tag {}: {e}", attempt.tag),
        }
    }

    fn commit(&mut self, pos: LogPos, entry: Option<Entry>) {
        if let Some(known) = self.committed.insert(pos.seq, pos) {
            assert_eq!(pos, known, "two commits at seq {}", pos.seq);
        }
        if let Some(e) = entry {
            if let Some(known) = self.committed_entries.insert(pos.seq, e.clone()) {
                assert_eq!(e, known, "two committed entries at seq {}", pos.seq);
            }
        }
    }

    fn expected_prefix_stats(&self, up_to: Seq) -> (u64, Option<i64>, Vec<u8>) {
        let mut turns = 0u64;
        let mut due = None;
        let entries: Vec<&Entry> = (1..=up_to)
            .map(|seq| {
                self.committed_entries
                    .get(&seq)
                    .unwrap_or_else(|| panic!("missing committed entry at seq {seq}"))
            })
            .collect();
        for e in &entries {
            if let Payload::Turn { due: d, .. } = e.payload {
                turns += 1;
                due = d;
            }
        }
        let img = materialize(entries).expect("materialize committed prefix");
        (turns, due, img)
    }

    fn check_base_meta(&self, pos: LogPos, turns: u64, due: Option<i64>, image: Option<&[u8]>) {
        assert_eq!(
            self.committed.get(&pos.seq),
            Some(&pos),
            "base at {:?} is not a committed position",
            pos
        );
        let (exp_turns, exp_due, exp_img) = self.expected_prefix_stats(pos.seq);
        assert_eq!(turns, exp_turns, "base turns mismatch at seq {}", pos.seq);
        assert_eq!(due, exp_due, "base due mismatch at seq {}", pos.seq);
        if let Some(img) = image {
            assert_eq!(
                img,
                exp_img.as_slice(),
                "base image mismatch at seq {}",
                pos.seq
            );
        }
    }

    fn check_chain(&mut self, base: Option<LogPos>, log: &[Stored]) {
        let base_seq = base.map_or(0, |b| b.seq);
        let mut prev = base.map_or(Hash::GENESIS, |b| b.hash);
        let mut epoch = base.map_or(0, |b| b.epoch);
        for (i, s) in log.iter().enumerate() {
            assert_eq!(s.entry.seq, base_seq + i as u64 + 1);
            assert!(s.entry.epoch > 0 && s.entry.epoch >= epoch);
            assert_eq!(chain(&prev, &s.entry), s.hash, "chain at {:?}", s.pos());
            let identity = (s.entry.seq, s.entry.epoch);
            if let Some(hash) = self.observed.insert(identity, s.hash) {
                assert_eq!(hash, s.hash, "log matching at {identity:?}");
            }
            if let Payload::Turn { due, .. } = &s.entry.payload {
                let tag = due.expect("untagged turn");
                assert_eq!(
                    self.assigned.get(&tag),
                    Some(&s.pos()),
                    "wrong position for tag {tag}"
                );
            }
            prev = s.hash;
            epoch = s.entry.epoch;
        }
    }

    pub fn recovered(&mut self, owner: &Leader) {
        assert!(owner.epoch() > self.recovered_epoch);
        let base_pos = owner.base().map(|(pos, turns, due)| {
            self.check_base_meta(pos, turns, due, None);
            pos
        });
        self.check_chain(base_pos, owner.log());
        let base_seq = base_pos.map_or(0, |b| b.seq);
        for (&seq, &pos) in &self.committed {
            if seq < base_seq {
                // `base_pos` was already verified to be in `self.committed`.
                continue;
            }
            if seq == base_seq {
                assert_eq!(base_pos, Some(pos));
                continue;
            }
            let idx = (seq - base_seq - 1) as usize;
            assert_eq!(
                owner.log().get(idx).map(Stored::pos),
                Some(pos),
                "recovery at epoch {} lost a committed position at seq {seq}",
                owner.epoch()
            );
        }
        let last = owner.log().last().unwrap();
        assert_eq!(last.entry.epoch, owner.epoch());
        assert_eq!(last.entry.payload, Payload::EpochStart);
        for s in owner.log() {
            self.commit(s.pos(), Some(s.entry.clone()));
        }
        self.recovered_epoch = owner.epoch();
    }

    pub fn check_recovered_image(&self, owner: &mut Leader) {
        let mut img = owner.take_base_image().unwrap_or_default();
        for s in owner.log() {
            if let Payload::Turn { delta, .. } = &s.entry.payload {
                apply_delta(&mut img, delta).unwrap();
            }
        }
        let last_seq = owner.last().unwrap().seq;
        let (_, _, expected_img) = self.expected_prefix_stats(last_seq);
        assert_eq!(
            img,
            expected_img,
            "recovered materialized image mismatch at epoch {} seq {last_seq}",
            owner.epoch()
        );
    }

    pub fn replicas(&mut self, cluster: &Cluster) {
        let max_committed = self
            .committed
            .last_key_value()
            .map_or(0, |(&seq, _)| seq as usize);
        let mut copies = vec![0usize; max_committed];
        for node in &cluster.nodes {
            let (base, log) = node.snapshot(&cluster.key);
            if let Some(b) = &base {
                b.verify().expect("replica base digest valid");
                self.check_base_meta(b.pos, b.turns, b.due, Some(&b.image));
                let covered = (b.pos.seq as usize).min(copies.len());
                for c in &mut copies[..covered] {
                    *c += 1;
                }
            }
            self.check_chain(base.as_ref().map(|b| b.pos), &log);
            for stored in &log {
                let seq = stored.entry.seq;
                if self.committed.get(&seq) == Some(&stored.pos()) {
                    if let Some(slot) = copies.get_mut(seq as usize - 1) {
                        *slot += 1;
                    }
                }
            }
        }
        for &seq in self.committed.keys() {
            assert!(
                copies[seq as usize - 1] >= quorum(cluster.nodes.len()),
                "seq {seq} missing from durable majority"
            );
        }
    }
}
