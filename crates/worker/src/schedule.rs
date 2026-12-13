use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Default)]
pub struct Schedule {
    tenants: VecDeque<Tenant>,
}

struct Tenant {
    name: String,
    objects: VecDeque<String>,
}

impl Schedule {
    // Preserve the position of every still-ready tenant and object. Sorting
    // breaks ties only on first sight, so arrivals cannot jump the queue.
    pub fn batch(
        &mut self,
        keys: Vec<String>,
        limit: usize,
        busy: impl Fn(&str) -> bool,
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
