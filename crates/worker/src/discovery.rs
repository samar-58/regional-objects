//! Wakeups are hints only. Every dispatch still starts at the owner's ready index.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) mod wal;

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{
        atomic::AtomicBool,
        mpsc::{self, Receiver, SyncSender, TryRecvError},
        Arc,
    },
    time::{Duration, Instant},
};

const RECONCILE: Duration = Duration::from_millis(500);

// The per-turn reply is sent before the wakeup. Using JoinHandle::is_finished
// here could miss a completion if the scheduler runs before thread teardown.
// Keyed by object, so a tenant can have several turns and an object only one.
pub type Active = HashMap<String, (String, Receiver<bool>)>;

pub struct Discovery {
    notify: SyncSender<()>,
    wake: Receiver<()>,
    next_scan: Instant,
    deferred: HashSet<String>,
}

impl Discovery {
    pub fn new() -> Self {
        // Coalesce bursts, including notifications during a scan.
        let (notify, wake) = mpsc::sync_channel(1);
        Self {
            notify,
            wake,
            next_scan: Instant::now(),
            deferred: HashSet::new(),
        }
    }

    pub fn watch(&self, runtime: &dyn crate::WorkerRuntime, db: &Path, stop: &Arc<AtomicBool>) {
        if let Err(e) = runtime.watch(db, self.notify.clone(), stop.clone()) {
            eprintln!("worker arrival hints unavailable, using periodic scans: {e}");
        }
    }

    pub fn track(&self, active: &mut Active, key: String) -> impl FnOnce(bool) {
        let notify = self.notify.clone();
        let (done, reply) = mpsc::sync_channel(1);
        active.insert(key.clone(), (key, reply));
        move |progress| {
            let _ = done.send(progress);
            let _ = notify.try_send(());
        }
    }

    /// Return true for the regular scan, which also drives local alarms.
    pub fn begin(&mut self, active: &mut Active) -> bool {
        let now = Instant::now();
        let periodic = now >= self.next_scan;
        if periodic {
            self.next_scan = now + RECONCILE;
            self.deferred.clear();
        }
        active.retain(|_, (key, task)| match task.try_recv() {
            Err(TryRecvError::Empty) => true,
            Ok(true) => false,
            // An incompatible image or a missing grant can leave a key ready
            // indefinitely. Release its slot without looping on its own wake.
            Ok(false) | Err(TryRecvError::Disconnected) => {
                self.deferred.insert(key.clone());
                false
            }
        });
        periodic
    }

    pub fn eligible(&self, key: &str) -> bool {
        !self.deferred.contains(key)
    }

    pub fn wait(&self) {
        let _ = self
            .wake
            .recv_timeout(self.next_scan.saturating_duration_since(Instant::now()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_turns_release_slots_even_when_wakeups_coalesce() {
        let mut active = Active::new();
        let mut d = Discovery::new();
        assert!(d.begin(&mut active));
        let a = d.track(&mut active, "agent/a/done".into());
        let b = d.track(&mut active, "agent/b/blocked".into());
        let c = d.track(&mut active, "agent/c/active".into());
        a(true);
        b(false);
        d.wake.try_recv().unwrap();
        assert!(d.wake.try_recv().is_err());
        d.begin(&mut active);
        assert_eq!(active.len(), 1);
        assert!(active.contains_key("agent/c/active"));
        assert!(d.eligible("agent/a/done"));
        assert!(!d.eligible("agent/b/blocked"));
        assert!(d.eligible("agent/b/other"));
        d.next_scan = Instant::now();
        assert!(d.begin(&mut active));
        assert!(d.eligible("agent/b/blocked"));
        drop(c);
        d.begin(&mut active);
        assert!(active.is_empty());
    }
}
