//! Faults affect transport and availability. The same MemReplica survives every restart.
use std::collections::VecDeque;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use regional_log::{
    AppendReply, AppendRequest, Base, Epoch, InstallReply, InstallRequest, KeyHint, MemReplica,
    Replica, ReplicaError, SealReply, Seq, Stored,
};

pub struct Rng(pub u64);

impl Rng {
    // SplitMix64. Each node has a separate stream from the scenario driver.
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    pub fn pick(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Healthy,
    Noisy,
    DropRequest,
    LoseReply,
    /// On `append`, apply only the first `k` entries of the request and then
    /// fail with `Unavailable` (simulating a partial batch write before crash).
    /// Non-append RPCs behave as `Healthy`.
    PartialPrefix(usize),
}

#[derive(Clone)]
enum Recorded {
    Append(String, AppendRequest),
    Install(String, InstallRequest),
}

struct Link {
    rng: Rng,
    mode: Mode,
    crash_rounds: usize,
    partition_rounds: usize,
    history: VecDeque<Recorded>,
    pause_seal: Option<(Epoch, mpsc::Sender<()>, mpsc::Receiver<()>)>,
}

impl Link {
    fn down(&self) -> bool {
        self.mode == Mode::DropRequest || self.crash_rounds > 0 || self.partition_rounds > 0
    }
}

pub struct Node {
    inner: MemReplica,
    link: Mutex<Link>,
}

fn unavailable() -> ReplicaError {
    ReplicaError::Unavailable("simulated transport failure".into())
}

impl Node {
    pub fn new(seed: u64) -> Self {
        Self::with_replica(seed, MemReplica::new())
    }

    pub fn with_compaction(seed: u64, compact_entries: u64, compact_bytes: usize) -> Self {
        Self::with_replica(
            seed,
            MemReplica::with_compaction(compact_entries, compact_bytes),
        )
    }

    fn with_replica(seed: u64, inner: MemReplica) -> Self {
        Self {
            inner,
            link: Mutex::new(Link {
                rng: Rng(seed),
                mode: Mode::Healthy,
                crash_rounds: 0,
                partition_rounds: 0,
                history: VecDeque::new(),
                pause_seal: None,
            }),
        }
    }

    pub fn set_mode(&self, mode: Mode) {
        let mut link = self.link.lock().unwrap();
        link.mode = mode;
        link.crash_rounds = 0;
        link.partition_rounds = 0;
    }

    /// Pause this epoch’s seal result, including transport failures. Other RPCs
    /// keep running, so the test can choose the exact interleaving.
    pub fn pause_seal_reply(&self, epoch: Epoch) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (reached, wait) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        self.link.lock().unwrap().pause_seal = Some((epoch, reached, paused));
        (wait, resume)
    }

    pub fn partition(&self, rounds: usize) {
        self.link.lock().unwrap().partition_rounds = rounds;
    }

    pub fn advance_round(&self) {
        let mut link = self.link.lock().unwrap();
        link.crash_rounds = link.crash_rounds.saturating_sub(1);
        link.partition_rounds = link.partition_rounds.saturating_sub(1);
    }

    pub fn entries(&self, key: &str) -> Vec<Stored> {
        self.inner.entries(key)
    }

    pub fn snapshot(&self, key: &str) -> (Option<Base>, Vec<Stored>) {
        self.inner.snapshot(key)
    }

    fn call<T>(
        &self,
        record: Option<Recorded>,
        apply: impl FnOnce(&MemReplica) -> Result<T, ReplicaError>,
    ) -> Result<T, ReplicaError> {
        let (delay_request, delay_reply, lose_reply, replay) = {
            let mut link = self.link.lock().unwrap();
            if link.down() {
                return Err(unavailable());
            }
            if link.mode == Mode::Noisy {
                match link.rng.pick(32) {
                    0 => {
                        link.crash_rounds = 1 + link.rng.pick(4);
                        return Err(unavailable());
                    }
                    1..=4 => return Err(unavailable()),
                    _ => {}
                }
                let replay = if !link.history.is_empty() && link.rng.pick(4) == 0 {
                    let count = link.history.len();
                    let index = link.rng.pick(count);
                    Some(link.history[index].clone())
                } else {
                    None
                };
                (
                    link.rng.pick(8) == 0,
                    link.rng.pick(8) == 0,
                    link.rng.pick(7) == 0,
                    replay,
                )
            } else {
                (false, false, link.mode == Mode::LoseReply, None)
            }
        };
        if delay_request {
            thread::sleep(Duration::from_millis(2));
        }
        let result = {
            let mut link = self.link.lock().unwrap();
            // A delayed request can arrive after a partition or after the scenario closed.
            if link.down() {
                return Err(unavailable());
            }
            if let Some(op) = replay {
                match op {
                    Recorded::Append(key, req) => {
                        let _ = self.inner.append(&key, &req)?;
                    }
                    Recorded::Install(key, req) => {
                        let _ = self.inner.install(&key, &req)?;
                    }
                }
            }
            let result = apply(&self.inner);
            if let Some(op) = record {
                if link.history.len() == 8 {
                    link.history.pop_front();
                }
                link.history.push_back(op);
            }
            result
        };
        if delay_reply {
            thread::sleep(Duration::from_millis(2));
        }
        if lose_reply {
            match result {
                Err(e @ ReplicaError::Invalid(_)) => Err(e),
                _ => Err(unavailable()),
            }
        } else {
            result
        }
    }

    fn call_append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        let (delay_request, delay_reply, lose_reply, replay, prefix_len) = {
            let mut link = self.link.lock().unwrap();
            if link.down() {
                return Err(unavailable());
            }
            match link.mode {
                Mode::Noisy => {
                    match link.rng.pick(32) {
                        0 => {
                            link.crash_rounds = 1 + link.rng.pick(4);
                            return Err(unavailable());
                        }
                        1..=4 => return Err(unavailable()),
                        _ => {}
                    }
                    let replay = if !link.history.is_empty() && link.rng.pick(4) == 0 {
                        let count = link.history.len();
                        let index = link.rng.pick(count);
                        Some(link.history[index].clone())
                    } else {
                        None
                    };
                    let partial = if req.entries.len() > 1 && link.rng.pick(8) == 0 {
                        Some(1 + link.rng.pick(req.entries.len() - 1))
                    } else {
                        None
                    };
                    let lose_reply = partial.is_some() || link.rng.pick(7) == 0;
                    (
                        link.rng.pick(8) == 0,
                        link.rng.pick(8) == 0,
                        lose_reply,
                        replay,
                        partial,
                    )
                }
                Mode::PartialPrefix(k) => {
                    (false, false, true, None, Some(k.min(req.entries.len())))
                }
                Mode::LoseReply => (false, false, true, None, None),
                Mode::Healthy | Mode::DropRequest => (false, false, false, None, None),
            }
        };
        if delay_request {
            thread::sleep(Duration::from_millis(2));
        }
        let effective = match prefix_len {
            Some(k) => AppendRequest {
                leader_epoch: req.leader_epoch,
                prev_seq: req.prev_seq,
                prev_hash: req.prev_hash,
                entries: req.entries[..k].to_vec(),
                commit: req.commit,
            },
            None => req.clone(),
        };
        let result = {
            let mut link = self.link.lock().unwrap();
            // A delayed request can arrive after a partition or after the scenario closed.
            if link.down() {
                return Err(unavailable());
            }
            if let Some(op) = replay {
                match op {
                    Recorded::Append(k, r) => {
                        let _ = self.inner.append(&k, &r)?;
                    }
                    Recorded::Install(k, r) => {
                        let _ = self.inner.install(&k, &r)?;
                    }
                }
            }
            let result = self.inner.append(key, &effective);
            if link.history.len() == 8 {
                link.history.pop_front();
            }
            link.history
                .push_back(Recorded::Append(key.into(), effective));
            result
        };
        if delay_reply {
            thread::sleep(Duration::from_millis(2));
        }
        if lose_reply {
            match result {
                Err(e @ ReplicaError::Invalid(_)) => Err(e),
                _ => Err(unavailable()),
            }
        } else {
            result
        }
    }
}

impl Replica for Node {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        let reply = self.call(None, |r| r.seal(key, epoch));
        let pause = self
            .link
            .lock()
            .unwrap()
            .pause_seal
            .take_if(|(e, _, _)| *e == epoch);
        if let Some((_, reached, resume)) = pause {
            reached.send(()).map_err(|_| unavailable())?;
            resume.recv().map_err(|_| unavailable())?;
        }
        reply
    }

    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        self.call_append(key, req)
    }

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        self.call(None, |r| r.read(key, from, max))
    }

    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        self.call(None, |r| r.due(now, limit))
    }

    fn install(&self, key: &str, req: &InstallRequest) -> Result<InstallReply, ReplicaError> {
        self.call(Some(Recorded::Install(key.into(), req.clone())), |r| {
            r.install(key, req)
        })
    }

    fn base(&self, key: &str) -> Result<Option<Base>, ReplicaError> {
        self.call(None, |r| r.base(key))
    }

    fn hints(&self, keys: &[String]) -> Result<Vec<Option<KeyHint>>, ReplicaError> {
        self.call(None, |r| r.hints(keys))
    }
}

pub struct Cluster {
    pub key: String,
    pub nodes: Vec<Arc<Node>>,
}

impl Cluster {
    pub fn new(key: String, n: usize, rng: &mut Rng) -> Self {
        Self {
            key,
            nodes: (0..n).map(|_| Arc::new(Node::new(rng.next()))).collect(),
        }
    }

    pub fn with_compaction(key: String, n: usize, rng: &mut Rng) -> Self {
        let nodes = (0..n)
            .map(|_| {
                let threshold = 3 + rng.pick(5) as u64;
                Arc::new(Node::with_compaction(rng.next(), threshold, 0))
            })
            .collect();
        Self { key, nodes }
    }

    pub fn with_fixed_compaction(
        key: String,
        n: usize,
        compact_entries: u64,
        compact_bytes: usize,
        rng: &mut Rng,
    ) -> Self {
        let nodes = (0..n)
            .map(|_| {
                Arc::new(Node::with_compaction(
                    rng.next(),
                    compact_entries,
                    compact_bytes,
                ))
            })
            .collect();
        Self { key, nodes }
    }

    pub fn replicas(&self) -> Vec<Arc<dyn Replica>> {
        self.nodes
            .iter()
            .map(|n| n.clone() as Arc<dyn Replica>)
            .collect()
    }

    pub fn set_mode(&self, mode: Mode) {
        for node in &self.nodes {
            node.set_mode(mode);
        }
    }
}
