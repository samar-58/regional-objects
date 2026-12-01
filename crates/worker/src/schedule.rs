use std::collections::{BTreeMap, HashMap};

#[derive(Default)]
pub struct Schedule {
    tenant: String,
    last_object: HashMap<String, String>,
}

impl Schedule {
    // Admit at most one turn per tenant per batch. Rotate both levels even
    // when a tenant or an individual object remains continuously runnable.
    pub fn batch(
        &mut self,
        keys: Vec<String>,
        limit: usize,
        busy: impl Fn(&str) -> bool,
    ) -> Vec<String> {
        let mut tenants = BTreeMap::<String, Vec<String>>::new();
        for key in keys {
            let mut parts = key.split('/');
            if parts.next() != Some("agent") {
                continue;
            }
            let (Some(tenant), Some(name), None) = (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            if tenant.is_empty() || name.is_empty() {
                continue;
            }
            tenants.entry(tenant.to_owned()).or_default().push(key);
        }
        self.last_object
            .retain(|tenant, _| tenants.contains_key(tenant));
        let mut names: Vec<_> = tenants.keys().filter(|t| !busy(t)).cloned().collect();
        let split = names.partition_point(|name| name <= &self.tenant);
        names.rotate_left(split);
        let mut batch = Vec::new();
        for tenant in names.into_iter().take(limit) {
            let objects = tenants.get_mut(&tenant).unwrap();
            objects.sort();
            let idx = self
                .last_object
                .get(&tenant)
                .map_or(0, |last| objects.partition_point(|k| k <= last))
                % objects.len();
            let key = objects[idx].clone();
            self.tenant = tenant.clone();
            self.last_object.insert(tenant, key.clone());
            batch.push(key);
        }
        batch
    }
}
