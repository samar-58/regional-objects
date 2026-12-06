use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use regional_log::{
    apply_delta, chain, quorum, Entry, Epoch, Hash, Leader, LeaderError, LogPos, PageDelta,
    Payload, Seq, Stored,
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
    pub tags: Vec<i64>,
    /// Precomputed `(Entry, LogPos)` for each tag in batch order, or `None` if
    /// the leader was already poisoned before the call.
    assigned: Option<Vec<(Entry, LogPos)>>,
    pub started: u64,
    pub result: Result<Vec<LogPos>, LeaderError>,
}

fn precompute_assigned(owner: &Leader, payloads: &[Payload]) -> Option<Vec<(Entry, LogPos)>> {
    if owner.poisoned().is_some() {
        return None;
    }
    let mut prev = owner.last().unwrap();
    let epoch = owner.epoch();
    let mut out = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let entry = Entry {
            seq: prev.seq + 1,
            epoch,
            payload: payload.clone(),
        };
        let pos = LogPos {
            seq: entry.seq,
            epoch: entry.epoch,
            hash: chain(&prev.hash, &entry),
        };
        prev = pos;
        out.push((entry, pos));
    }
    Some(out)
}

fn check_owner_after_call(
    owner: &Leader,
    was_poisoned: bool,
    committed_before: &[Stored],
    base_before: Option<(LogPos, u64, Option<i64>)>,
    expected_len: usize,
    result: &Result<Vec<LogPos>, LeaderError>,
) {
    match result {
        Ok(positions) => {
            assert!(!was_poisoned, "poisoned leader succeeded");
            assert!(owner.poisoned().is_none(), "leader poisoned after Ok");
            assert_eq!(positions.len(), expected_len);
            if let Some(&last) = positions.last() {
                assert_eq!(owner.last(), Some(last));
            }
        }
        Err(_) => {
            assert!(
                owner.poisoned().is_some(),
                "failed append must poison leader"
            );
            assert_eq!(
                owner.log(),
                committed_before,
                "failed append did not truncate log() back to committed prefix"
            );
            assert_eq!(
                owner.base(),
                base_before,
                "failed append mutated leader base()"
            );
        }
    }
}

pub fn append(owner: &mut Leader, tag: i64, clock: &AtomicU64) -> Attempt {
    // Compute the position before sending. A poisoned owner's subsequent calls
    // return its cached error and never assign a position to the new tag.
    let payload = turn(tag);
    let was_poisoned = owner.poisoned().is_some();
    let committed_before = owner.log().to_vec();
    let base_before = owner.base();
    let assigned = precompute_assigned(owner, std::slice::from_ref(&payload));
    let started = tick(clock);
    let result = owner.append(payload).map(|p| vec![p]);
    check_owner_after_call(
        owner,
        was_poisoned,
        &committed_before,
        base_before,
        1,
        &result,
    );
    Attempt {
        tags: vec![tag],
        assigned,
        started,
        result,
    }
}

pub fn append_batch(owner: &mut Leader, tags: &[i64], clock: &AtomicU64) -> Attempt {
    let payloads: Vec<Payload> = tags.iter().map(|&t| turn(t)).collect();
    let was_poisoned = owner.poisoned().is_some();
    let committed_before = owner.log().to_vec();
    let base_before = owner.base();
    let assigned = precompute_assigned(owner, &payloads);
    let started = tick(clock);
    let result = owner.append_batch(payloads);
    check_owner_after_call(
        owner,
        was_poisoned,
        &committed_before,
        base_before,
        tags.len(),
        &result,
    );
    Attempt {
        tags: tags.to_vec(),
        assigned,
        started,
        result,
    }
}

struct FailedBatch {
    /// Assigned `(tag, pos)` pairs in batch order.
    entries: Vec<(i64, LogPos)>,
}

#[derive(Default)]
pub struct Oracle {
    // This also includes inherited uncertain turns once EpochStart commits them.
    committed: BTreeMap<Seq, LogPos>,
    committed_entries: BTreeMap<Seq, Entry>,
    /// Cached `(turns, due, materialized_image)` for committed prefixes `1..=seq`.
    prefix_cache: BTreeMap<Seq, (u64, Option<i64>, Vec<u8>)>,
    /// Every tag assigned a position by an unpoisoned owner -> its exact assigned LogPos.
    assigned: HashMap<i64, LogPos>,
    /// Tags attempted on an already-poisoned owner; these must never appear anywhere.
    poisoned_tags: HashSet<i64>,
    /// Positions returned by every acknowledged append or batch, in batch order.
    acked_batches: Vec<Vec<LogPos>>,
    /// Failed attempts from unpoisoned owners; any subset that later appears
    /// must form a contiguous prefix at their assigned positions.
    failed_batches: Vec<FailedBatch>,
    observed: HashMap<(Seq, Epoch), Hash>,
    pub recovered_epoch: Epoch,
}

impl Oracle {
    pub fn attempt(&mut self, attempt: Attempt, fence_at_start: Epoch) {
        if let Some(entries) = &attempt.assigned {
            assert_eq!(attempt.tags.len(), entries.len());
            for (&tag, (_, pos)) in attempt.tags.iter().zip(entries) {
                assert!(
                    self.assigned.insert(tag, *pos).is_none(),
                    "duplicate tag {tag}"
                );
            }
        } else {
            for &tag in &attempt.tags {
                assert!(
                    self.poisoned_tags.insert(tag),
                    "duplicate poisoned tag {tag}"
                );
            }
        }

        match attempt.result {
            Ok(positions) => {
                let assigned_entries = attempt
                    .assigned
                    .expect("unpoisoned attempt must have assigned positions");
                assert_eq!(
                    positions.len(),
                    assigned_entries.len(),
                    "acknowledged wrong batch length for tags {:?}",
                    attempt.tags
                );
                for (k, (&pos, (entry, assigned_pos))) in
                    positions.iter().zip(assigned_entries).enumerate()
                {
                    let tag = attempt.tags[k];
                    assert_eq!(
                        pos, assigned_pos,
                        "acknowledged wrong position at index {k} for tag {tag}"
                    );
                    assert!(
                        pos.epoch >= fence_at_start,
                        "fenced epoch {} acknowledged tag {tag} after recovery at {fence_at_start}",
                        pos.epoch
                    );
                    if k > 0 {
                        assert_eq!(
                            pos.seq,
                            positions[k - 1].seq + 1,
                            "acknowledged batch is not contiguous at index {k}"
                        );
                        assert_eq!(
                            pos.epoch,
                            positions[k - 1].epoch,
                            "acknowledged batch changed epoch at index {k}"
                        );
                    }
                    self.commit(pos, Some(entry));
                }
                if !positions.is_empty() {
                    self.acked_batches.push(positions);
                }
                self.check_committed_ordering();
                self.check_failed_batches_in_committed();
            }
            Err(LeaderError::NoQuorum(_) | LeaderError::Fenced { .. }) => {
                if let Some(assigned_entries) = attempt.assigned {
                    let entries: Vec<(i64, LogPos)> = attempt
                        .tags
                        .into_iter()
                        .zip(assigned_entries.into_iter().map(|(_, pos)| pos))
                        .collect();
                    if !entries.is_empty() {
                        self.failed_batches.push(FailedBatch { entries });
                    }
                }
            }
            Err(e) => panic!("append of valid tags {:?}: {e}", attempt.tags),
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

    fn check_committed_ordering(&self) {
        let mut prev: Option<(Seq, LogPos)> = None;
        for (&seq, &pos) in &self.committed {
            assert_eq!(pos.seq, seq);
            if let Some((prev_seq, prev_pos)) = prev {
                assert!(
                    pos.epoch >= prev_pos.epoch,
                    "committed epoch decreased from {} at seq {prev_seq} to {} at seq {seq}",
                    prev_pos.epoch,
                    pos.epoch
                );
            }
            prev = Some((seq, pos));
        }
        for batch in &self.acked_batches {
            let first = batch[0];
            for (k, &pos) in batch.iter().enumerate() {
                assert_eq!(
                    pos.seq,
                    first.seq + k as u64,
                    "acknowledged batch lost contiguous order at index {k}"
                );
                assert_eq!(
                    pos.epoch, first.epoch,
                    "acknowledged batch epoch mismatch at index {k}"
                );
                assert_eq!(
                    self.committed.get(&pos.seq),
                    Some(&pos),
                    "acknowledged batch entry {k} ({pos:?}) missing or altered in committed log"
                );
            }
        }
    }

    fn check_failed_batches_in_committed(&self) {
        for batch in &self.failed_batches {
            let mut missing_seen = false;
            for (k, &(tag, pos)) in batch.entries.iter().enumerate() {
                let present = self.committed.get(&pos.seq) == Some(&pos);
                if present {
                    assert!(
                        !missing_seen,
                        "committed log contains entry {k} (tag {tag}, {pos:?}) of failed batch without earlier prefix"
                    );
                } else {
                    missing_seen = true;
                }
            }
        }
    }

    fn check_failed_batches_in_view(&self, base: Option<LogPos>, log: &[Stored], context: &str) {
        let base_seq = base.map_or(0, |b| b.seq);
        for batch in &self.failed_batches {
            let mut missing_seen = false;
            for (k, &(tag, pos)) in batch.entries.iter().enumerate() {
                let present = if pos.seq <= base_seq {
                    // `base` has already been verified against `self.committed[1..=base_seq]`.
                    self.committed.get(&pos.seq) == Some(&pos)
                } else {
                    let idx = (pos.seq - base_seq - 1) as usize;
                    log.get(idx).is_some_and(|s| s.pos() == pos)
                };
                if present {
                    assert!(
                        !missing_seen,
                        "{context}: entry {k} (tag {tag}, {pos:?}) of failed batch appeared without earlier prefix"
                    );
                } else {
                    missing_seen = true;
                }
            }
        }
    }

    fn expected_prefix_stats(&mut self, up_to: Seq) -> &(u64, Option<i64>, Vec<u8>) {
        if !self.prefix_cache.contains_key(&up_to) {
            let (start_seq, mut turns, mut due, mut img) = self
                .prefix_cache
                .range(..up_to)
                .next_back()
                .map(|(&s, (t, d, i))| (s, *t, *d, i.clone()))
                .unwrap_or((0, 0, None, Vec::new()));
            for seq in (start_seq + 1)..=up_to {
                let e = self
                    .committed_entries
                    .get(&seq)
                    .unwrap_or_else(|| panic!("missing committed entry at seq {seq}"));
                if let Payload::Turn { due: d, delta } = &e.payload {
                    turns += 1;
                    due = *d;
                    apply_delta(&mut img, delta).expect("apply committed delta");
                }
            }
            self.prefix_cache.insert(up_to, (turns, due, img));
        }
        self.prefix_cache.get(&up_to).unwrap()
    }

    fn check_base_meta(&mut self, pos: LogPos, turns: u64, due: Option<i64>, image: Option<&[u8]>) {
        assert_eq!(
            self.committed.get(&pos.seq),
            Some(&pos),
            "base at {:?} is not a committed position",
            pos
        );
        let (exp_turns, exp_due, exp_img) = self.expected_prefix_stats(pos.seq);
        assert_eq!(turns, *exp_turns, "base turns mismatch at seq {}", pos.seq);
        assert_eq!(due, *exp_due, "base due mismatch at seq {}", pos.seq);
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
                assert!(
                    !self.poisoned_tags.contains(&tag),
                    "payload from poisoned owner (tag {tag}) appeared at {:?}",
                    s.pos()
                );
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
        self.check_committed_ordering();
        self.check_failed_batches_in_committed();
        self.check_failed_batches_in_view(
            base_pos,
            owner.log(),
            &format!("recovered epoch {}", owner.epoch()),
        );
        self.recovered_epoch = owner.epoch();
    }

    pub fn check_recovered_image(&mut self, owner: &mut Leader) {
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
            *expected_img,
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
        for (node_idx, node) in cluster.nodes.iter().enumerate() {
            let (base, log) = node.snapshot(&cluster.key);
            if let Some(b) = &base {
                b.verify().expect("replica base digest valid");
                self.check_base_meta(b.pos, b.turns, b.due, Some(&b.image));
                let covered = (b.pos.seq as usize).min(copies.len());
                for c in &mut copies[..covered] {
                    *c += 1;
                }
            }
            let base_pos = base.as_ref().map(|b| b.pos);
            self.check_chain(base_pos, &log);
            self.check_failed_batches_in_view(base_pos, &log, &format!("replica {node_idx}"));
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
