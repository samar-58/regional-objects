use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use regional_log::{
    chain, quorum, Entry, Epoch, Hash, Leader, LeaderError, LogPos, PageDelta, Payload, Seq, Stored,
};

use super::network::Cluster;

pub fn turn(tag: i64) -> Payload {
    Payload::Turn {
        due: Some(tag),
        delta: PageDelta {
            page_size: 512,
            db_pages: 1,
            pages: vec![],
        },
    }
}

pub fn tick(clock: &AtomicU64) -> u64 {
    clock.fetch_add(1, Ordering::SeqCst)
}

pub struct Attempt {
    tag: i64,
    assigned: Option<LogPos>,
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
        LogPos {
            seq: entry.seq,
            epoch: entry.epoch,
            hash: chain(&prev.hash, &entry),
        }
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
    assigned: HashMap<i64, LogPos>,
    observed: HashMap<(Seq, Epoch), Hash>,
    pub recovered_epoch: Epoch,
}

impl Oracle {
    pub fn attempt(&mut self, attempt: Attempt, fence_at_start: Epoch) {
        if let Some(pos) = attempt.assigned {
            assert!(self.assigned.insert(attempt.tag, pos).is_none());
        }
        match attempt.result {
            Ok(pos) => {
                assert_eq!(
                    Some(pos),
                    attempt.assigned,
                    "acknowledged wrong position for tag {}",
                    attempt.tag
                );
                assert!(
                    pos.epoch >= fence_at_start,
                    "fenced epoch {} acknowledged tag {} after recovery at {fence_at_start}",
                    pos.epoch,
                    attempt.tag
                );
                self.commit(pos);
            }
            Err(LeaderError::NoQuorum(_) | LeaderError::Fenced { .. }) => {}
            Err(e) => panic!("append of valid tag {}: {e}", attempt.tag),
        }
    }

    fn commit(&mut self, pos: LogPos) {
        if let Some(known) = self.committed.insert(pos.seq, pos) {
            assert_eq!(pos, known, "two commits at seq {}", pos.seq);
        }
    }

    fn check_chain(&mut self, log: &[Stored]) {
        let mut prev = Hash::GENESIS;
        let mut epoch = 0;
        for (i, s) in log.iter().enumerate() {
            assert_eq!(s.entry.seq, i as u64 + 1);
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
        self.check_chain(owner.log());
        for (&seq, &pos) in &self.committed {
            assert_eq!(
                owner.log().get(seq as usize - 1).map(Stored::pos),
                Some(pos),
                "recovery at epoch {} lost a committed position",
                owner.epoch()
            );
        }
        let last = owner.log().last().unwrap();
        assert_eq!(last.entry.epoch, owner.epoch());
        assert_eq!(last.entry.payload, Payload::EpochStart);
        for s in owner.log() {
            self.commit(s.pos());
        }
        self.recovered_epoch = owner.epoch();
    }

    pub fn replicas(&mut self, cluster: &Cluster) {
        let mut copies = vec![
            0;
            self.committed
                .last_key_value()
                .map_or(0, |(&seq, _)| seq as usize)
        ];
        for node in &cluster.nodes {
            let log = node.entries(&cluster.key);
            self.check_chain(&log);
            for (count, stored) in copies.iter_mut().zip(&log) {
                if self.committed.get(&stored.entry.seq) == Some(&stored.pos()) {
                    *count += 1;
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
