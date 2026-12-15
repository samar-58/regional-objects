use crate::{valid, Entry};
use regional_runtime::Registry;
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    io,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    tenant: String,
    objects: Vec<Object>,
}

#[derive(Deserialize, Eq, Hash, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Object {
    pub kind: String,
    pub name: String,
}

pub(super) type Grants = HashMap<String, HashSet<Object>>;

fn invalid() -> io::Error {
    io::Error::other("invalid REGIONAL_OBJECT_GRANTS")
}

pub(super) fn parse(json: &str, entries: &[Entry], registry: &Registry) -> io::Result<Grants> {
    let groups: Vec<Group> = serde_json::from_str(json).map_err(|_| invalid())?;
    let tenants: HashSet<_> = entries.iter().map(|e| e.tenant.as_str()).collect();
    let mut grants = Grants::new();
    for group in groups {
        if !tenants.contains(group.tenant.as_str()) || group.objects.len() > 1024 {
            return Err(invalid());
        }
        let mut objects = HashSet::new();
        for object in group.objects {
            if !valid(&object.kind)
                || registry.get(&object.kind).is_none()
                || !(valid(&object.name)
                    || object.kind == "agent" && regional_jobs::is_scratch(&object.name))
                || !objects.insert(object)
            {
                return Err(invalid());
            }
        }
        if grants.insert(group.tenant, objects).is_some() {
            return Err(invalid());
        }
    }
    if grants.len() != tenants.len() {
        return Err(invalid());
    }
    Ok(grants)
}
