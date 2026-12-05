//! Faults affect transport and availability. The same MemReplica survives every restart.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use regional_log::{
    AppendReply, AppendRequest, Epoch, MemReplica, Replica, ReplicaError, SealReply, Seq, Stored,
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
}

struct Link {
    rng: Rng,
    mode: Mode,
    crash_rounds: usize,
    partition_rounds: usize,
    history: VecDeque<(String, AppendRequest)>,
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
        Self {
            inner: MemReplica::new(),
            link: Mutex::new(Link {
                rng: Rng(seed),
                mode: Mode::Healthy,
                crash_rounds: 0,
                partition_rounds: 0,
                history: VecDeque::new(),
            }),
        }
    }

    pub fn set_mode(&self, mode: Mode) {
        let mut link = self.link.lock().unwrap();
        link.mode = mode;
        link.crash_rounds = 0;
        link.partition_rounds = 0;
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

    fn call<T>(
        &self,
        append: Option<(&str, &AppendRequest)>,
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
            if let Some((key, req)) = replay {
                self.inner.append(&key, &req)?;
            }
            let result = apply(&self.inner);
            if let Some((key, req)) = append {
                if link.history.len() == 8 {
                    link.history.pop_front();
                }
                link.history.push_back((key.into(), req.clone()));
            }
            result
        };
        if delay_reply {
            thread::sleep(Duration::from_millis(2));
        }
        if lose_reply {
            Err(unavailable())
        } else {
            result
        }
    }
}

impl Replica for Node {
    fn seal(&self, key: &str, epoch: Epoch) -> Result<SealReply, ReplicaError> {
        self.call(None, |r| r.seal(key, epoch))
    }

    fn append(&self, key: &str, req: &AppendRequest) -> Result<AppendReply, ReplicaError> {
        self.call(Some((key, req)), |r| r.append(key, req))
    }

    fn read(&self, key: &str, from: Seq, max: usize) -> Result<Vec<Stored>, ReplicaError> {
        self.call(None, |r| r.read(key, from, max))
    }

    fn due(&self, now: i64, limit: usize) -> Result<Vec<(String, i64)>, ReplicaError> {
        self.call(None, |r| r.due(now, limit))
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
