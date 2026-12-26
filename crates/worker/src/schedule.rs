use crate::{guest, routing::Dispatch};
use agent_driver::Result;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    env,
    ffi::OsStr,
};

pub struct Schedule<'a> {
    tenants: VecDeque<Tenant>,
    memory: Option<GuestMemory<'a>>,
    /// Turns one tenant may have running in this process.
    per_tenant: usize,
}

impl Default for Schedule<'_> {
    fn default() -> Self {
        Self {
            tenants: VecDeque::new(),
            memory: None,
            per_tenant: 1,
        }
    }
}

fn tenant(key: &str) -> &str {
    key.split('/').nth(1).unwrap_or_default()
}

#[derive(Clone, Copy)]
struct GuestMemory<'a> {
    dispatch: &'a Dispatch,
    limit_mib: u32,
}

impl GuestMemory<'_> {
    fn cost(&self, key: &str) -> u32 {
        // Match the grant checked by turn(). A granted turn can observe
        // different work by the time it claims, so reserve for its whole life.
        let tenant = tenant(key);
        self.dispatch
            .select(key)
            .and_then(|tools| tools.guest)
            .filter(|config| config.tenants.contains(tenant))
            .map_or(0, guest::Config::memory_mib)
    }
}

struct Tenant {
    name: String,
    objects: VecDeque<String>,
}

impl<'a> Schedule<'a> {
    pub fn load(dispatch: &'a Dispatch, parallel: usize) -> Result<Self> {
        let mut schedule = Self::configured(
            dispatch,
            env::var_os("REGIONAL_GUEST_MEMORY_MIB").as_deref(),
        )?;
        if let Some(value) = env::var_os("REGIONAL_TENANT_WORKERS") {
            schedule.per_tenant = value
                .to_str()
                .and_then(|s| s.parse().ok())
                .filter(|n| (1..=parallel).contains(n))
                .ok_or("REGIONAL_TENANT_WORKERS must be 1..REGIONAL_WORKERS")?;
        }
        Ok(schedule)
    }

    fn configured(dispatch: &'a Dispatch, value: Option<&OsStr>) -> Result<Self> {
        let Some(value) = value else {
            return Ok(Self::default());
        };
        let limit_mib = value
            .to_str()
            .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|n| *n > 0)
            .ok_or("REGIONAL_GUEST_MEMORY_MIB must be an integer from 1 to 4294967295")?;
        let largest = match dispatch {
            Dispatch::Unrouted(config) => config.as_deref(),
            Dispatch::Routed { pools, .. } => {
                pools.values().flatten().max_by_key(|c| c.memory_mib())
            }
        };
        if let Some(config) = largest.filter(|config| config.memory_mib() > limit_mib) {
            return Err(format!(
                "REGIONAL_GUEST_MEMORY_MIB={limit_mib} cannot fit the {} guest, which requires at least {} MiB",
                config.profile(), config.memory_mib()
            ));
        }
        Ok(Self {
            memory: Some(GuestMemory {
                dispatch,
                limit_mib,
            }),
            ..Self::default()
        })
    }

    pub fn available_mib<T>(&self, active: &HashMap<String, (String, T)>) -> Option<u32> {
        // Derive reservations from live turns, even when a key has vanished
        // from discovery. Reaping the turn releases both resources together.
        let memory = self.memory?;
        Some(active.values().fold(memory.limit_mib, |free, (key, _)| {
            free.saturating_sub(memory.cost(key))
        }))
    }

    pub fn dispatch<T>(
        &mut self,
        keys: Vec<String>,
        parallel: usize,
        active: &HashMap<String, (String, T)>,
    ) -> Vec<String> {
        let memory = self.memory;
        let cost = |key: &str| memory.map_or(0, |m| m.cost(key));
        let mut keys = keys;
        keys.retain(|key| !active.contains_key(key));
        let mut turns = HashMap::<String, usize>::new();
        for key in active.keys() {
            *turns.entry(tenant(key).to_owned()).or_default() += 1;
        }
        let limit = self.per_tenant;
        let mut available = self.available_mib(active).unwrap_or(0);
        let mut batch = Vec::new();
        // Each round gives every waiting tenant at most one more turn, so one
        // tenant takes several slots only when others have been offered theirs.
        for _ in 0..self.per_tenant {
            let round = self.round(
                keys.clone(),
                parallel.saturating_sub(active.len() + batch.len()),
                |name| turns.get(name).is_some_and(|n| *n >= limit),
                &mut available,
                cost,
            );
            if round.is_empty() {
                break;
            }
            for key in &round {
                *turns.entry(tenant(key).to_owned()).or_default() += 1;
            }
            keys.retain(|key| !round.contains(key));
            batch.extend(round);
        }
        batch
    }

    #[cfg(test)]
    pub fn batch(
        &mut self,
        keys: Vec<String>,
        limit: usize,
        busy: impl Fn(&str) -> bool,
    ) -> Vec<String> {
        self.admit(keys, limit, busy, 0, |_| 0)
    }

    #[cfg(test)]
    fn admit(
        &mut self,
        keys: Vec<String>,
        limit: usize,
        busy: impl Fn(&str) -> bool,
        mut available: u32,
        cost: impl Fn(&str) -> u32,
    ) -> Vec<String> {
        self.round(keys, limit, busy, &mut available, cost)
    }

    // Preserve the position of every still-ready tenant and object. Sorting
    // breaks ties only on first sight, so arrivals cannot jump the queue.
    fn round(
        &mut self,
        keys: Vec<String>,
        limit: usize,
        busy: impl Fn(&str) -> bool,
        available: &mut u32,
        cost: impl Fn(&str) -> u32,
    ) -> Vec<String> {
        let mut ready = BTreeMap::<String, BTreeSet<String>>::new();
        for key in keys {
            let mut parts = key.split('/');
            let (Some("agent"), Some(tenant), Some(name), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            if !tenant.is_empty() && !name.is_empty() {
                ready.entry(tenant.to_owned()).or_default().insert(key);
            }
        }
        self.tenants.retain_mut(|tenant| {
            let Some(mut objects) = ready.remove(&tenant.name) else {
                return false;
            };
            tenant.objects.retain(|key| objects.remove(key));
            tenant.objects.extend(objects);
            true
        });
        self.tenants
            .extend(ready.into_iter().map(|(name, objects)| Tenant {
                name,
                objects: objects.into_iter().collect(),
            }));

        // Only admitted tenants rotate. A busy tenant keeps its place, and
        // no tenant can take two slots during the same discovery pass.
        let mut batch = Vec::new();
        let mut admitted = VecDeque::new();
        let mut waiting = VecDeque::new();
        while batch.len() < limit {
            let Some(mut tenant) = self.tenants.pop_front() else {
                break;
            };
            if busy(&tenant.name) {
                waiting.push_back(tenant);
                continue;
            }
            let required = cost(tenant.objects.front().unwrap());
            if required > *available {
                // Preserve this tenant's place and drain memory for it. A stream
                // of smaller guests must not starve it. Host work may still fit.
                *available = 0;
                waiting.push_back(tenant);
                continue;
            }
            *available -= required;
            let key = tenant.objects.pop_front().unwrap();
            tenant.objects.push_back(key.clone());
            batch.push(key);
            admitted.push_back(tenant);
        }
        self.tenants.append(&mut admitted);
        if !waiting.is_empty() {
            waiting.append(&mut self.tenants);
            self.tenants = waiting;
        }
        batch
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guest_dispatch() -> Dispatch {
        let config = serde_json::from_value(serde_json::json!({
            "tenants": ["a", "b", "c", "d"],
            "embedded_v8": "/guest",
            "bun_toolchain": "/bun"
        }))
        .unwrap();
        Dispatch::Unrouted(Some(Box::new(config)))
    }

    #[test]
    fn rejects_invalid_or_unusable_limits_before_admission() {
        let dispatch = guest_dispatch();
        for value in ["", "0", "000", "-1", "1.2", " 4096", "+4096", "4294967296"] {
            let result = Schedule::configured(&dispatch, Some(OsStr::new(value)));
            assert!(matches!(result, Err(msg) if msg.contains("REGIONAL_GUEST_MEMORY_MIB")));
        }
        let too_small = Schedule::configured(&dispatch, Some(OsStr::new("191")));
        assert!(matches!(too_small, Err(msg) if msg.contains("bun") && msg.contains("192 MiB")));
        assert!(Schedule::configured(&dispatch, Some(OsStr::new("192"))).is_ok());
    }

    #[test]
    fn counts_live_and_new_grants_and_releases_on_reap() {
        let dispatch = guest_dispatch();
        let mut schedule = Schedule::configured(&dispatch, Some(OsStr::new("384"))).unwrap();
        let mut active = HashMap::from([
            ("agent/a/claimed".into(), ("agent/a/claimed".into(), ())),
            ("agent/host/model".into(), ("agent/host/model".into(), ())),
        ]);
        let keys = || {
            [
                "agent/b/one",
                "agent/c/two",
                "agent/d/three",
                "agent/x/no-grant",
            ]
            .map(String::from)
            .to_vec()
        };
        assert_eq!(schedule.available_mib(&active), Some(192));
        // The claimed object is absent from discovery but still reserves 192.
        // Neither the active host task nor the ungranted tenant uses guest RAM.
        assert_eq!(
            schedule.dispatch(keys(), 5, &active),
            ["agent/b/one", "agent/x/no-grant"]
        );
        active.insert("agent/b/one".into(), ("agent/b/one".into(), ()));
        assert_eq!(schedule.available_mib(&active), Some(0));
        assert_eq!(schedule.dispatch(keys(), 4, &active), ["agent/x/no-grant"]);
        assert!(schedule.dispatch(keys(), 3, &active).is_empty());
        active.clear();
        assert_eq!(schedule.available_mib(&active), Some(384));
        assert_eq!(
            schedule.dispatch(keys(), 5, &active),
            ["agent/c/two", "agent/d/three", "agent/x/no-grant"]
        );
        let mut unlimited = Schedule::configured(&dispatch, None).unwrap();
        assert_eq!(unlimited.available_mib(&active), None);
        assert_eq!(unlimited.dispatch(keys(), 4, &active).len(), 4);
        let host = Dispatch::Unrouted(None);
        let mut host_only = Schedule::configured(&host, Some(OsStr::new("1"))).unwrap();
        assert_eq!(host_only.dispatch(keys(), 2, &active).len(), 2);
    }

    #[test]
    fn one_tenant_fills_spare_slots_only_after_others_get_a_turn() {
        let dispatch = guest_dispatch();
        let mut schedule = Schedule::configured(&dispatch, Some(OsStr::new("768"))).unwrap();
        schedule.per_tenant = 3;
        let keys = |names: &[&str]| names.iter().map(|n| format!("agent/{n}")).collect();
        let ready: Vec<String> = keys(&["a/1", "a/2", "a/3", "a/4", "b/1"]);
        let mut active = HashMap::new();
        let batch = schedule.dispatch(ready.clone(), 8, &active);
        assert_eq!(batch, ["agent/a/1", "agent/b/1", "agent/a/2", "agent/a/3"]);
        for key in batch {
            active.insert(key.clone(), (key, ()));
        }
        // The tenant is at its limit, and a running object is never picked again.
        assert!(schedule.dispatch(ready.clone(), 8, &active).is_empty());
        active.remove("agent/a/2");
        assert_eq!(schedule.dispatch(ready, 8, &active), ["agent/a/4"]);

        // A guest waiting for memory stops later rounds from going around it.
        let mut schedule = Schedule::configured(&dispatch, Some(OsStr::new("192"))).unwrap();
        schedule.per_tenant = 3;
        let batch = schedule.dispatch(
            keys(&["a/1", "a/2", "b/1", "x/1", "x/2"]),
            8,
            &HashMap::<_, (_, ())>::new(),
        );
        assert_eq!(batch, ["agent/a/1", "agent/x/1", "agent/x/2"]);
        let batch = schedule.dispatch(keys(&["a/2", "b/1"]), 8, &HashMap::<_, (_, ())>::new());
        assert_eq!(batch, ["agent/b/1"]);
    }

    #[test]
    fn small_guests_cannot_starve_a_large_waiter_and_host_work_continues() {
        let mut schedule = Schedule::default();
        let cost = |key: &str| match key {
            "agent/b/browser" => 512,
            "agent/z/model" => 0,
            _ => 64,
        };
        let mut keys = [
            "agent/a/shell",
            "agent/b/browser",
            "agent/b/shell",
            "agent/z/model",
        ]
        .map(String::from)
        .to_vec();
        assert_eq!(
            schedule.admit(keys.clone(), 4, |_| false, 512, cost),
            ["agent/a/shell", "agent/z/model"]
        );
        for i in 0..8 {
            keys.push(format!("agent/a{i}/shell"));
            assert_eq!(
                schedule.admit(keys.clone(), 4, |t| t == "a", 448, cost),
                ["agent/z/model"]
            );
        }
        assert_eq!(
            schedule.admit(keys.clone(), 4, |_| false, 512, cost),
            ["agent/b/browser", "agent/z/model"]
        );
        // Smaller guests now have a turn, and the second object for b is
        // still behind tenants that have been waiting longer.
        assert_eq!(
            schedule.admit(keys, 2, |_| false, 512, cost),
            ["agent/a/shell", "agent/a0/shell"]
        );
    }

    #[test]
    fn later_arrivals_cannot_overtake_waiting_tenants_or_objects() {
        for tenants in [true, false] {
            let key = |name: &str| {
                if tenants {
                    format!("agent/{name}/job")
                } else {
                    format!("agent/t/{name}")
                }
            };
            let mut schedule = Schedule::default();
            let mut keys = vec![key("zzz")];
            for i in 0..20 {
                keys.push(key(&format!("m{i:02}")));
                let batch = schedule.batch(keys.clone(), 1, |_| false);
                assert_eq!(batch.len(), 1);
                if i == 1 {
                    assert_eq!(batch, [key("zzz")]);
                }
                keys.retain(|key| key != &batch[0]);
            }
        }
    }

    #[test]
    fn skips_busy_tenants_prunes_missing_names_and_admits_each_once() {
        let mut schedule = Schedule::default();
        let next = || {
            [
                "agent/a/one",
                "agent/a/one",
                "agent/a/two",
                "agent/b/one",
                "agent/c/one",
            ]
            .map(String::from)
            .to_vec()
        };
        assert!(schedule.batch(next(), 0, |_| false).is_empty());
        assert_eq!(
            schedule.batch(next(), 3, |t| t == "a"),
            ["agent/b/one", "agent/c/one"]
        );
        assert_eq!(
            schedule.batch(next(), 4, |_| false),
            ["agent/a/one", "agent/b/one", "agent/c/one"]
        );
        assert_eq!(schedule.batch(next(), 1, |_| false), ["agent/a/two"]);
        assert!(schedule.batch(vec![], 1, |_| false).is_empty());
        assert!(schedule.tenants.is_empty());
        assert_eq!(schedule.batch(next(), 1, |_| false), ["agent/a/one"]);
    }
}
