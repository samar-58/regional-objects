//! S3 holds immutable packs and a monotonically growing, conditional index per
//! agent or layer. A digest is readable only through the selected scope's index.
//! The owner still controls visibility of roots. Index writes precede publication.
mod migration;
#[cfg(test)]
mod tests;
mod transport;
mod uploads;
use super::*;
use object_store::PutMode;
use ring::digest::{Context, SHA256};
use std::{cell::RefCell, collections::BTreeMap, sync::Arc};
use transport::Transport;

const MAX_OBJECTS: usize = 250_000;
const MAX_BYTES: u64 = 2 << 30;
const RECORD: usize = 72;
const RETRIES: usize = 8;
type Hash = [u8; 32];

fn hash(id: &str) -> Result<Hash> {
    if id.len() != 64
        || !id
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err("EIO");
    }
    let mut out = [0; 32];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&id[2 * i..2 * i + 2], 16).map_err(io)?;
    }
    Ok(out)
}

fn hex(bytes: &Hash) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(64);
    for b in bytes {
        write!(s, "{b:02x}").unwrap();
    }
    s
}

fn tenant(scope: &str) -> Result<&str> {
    let parts: Vec<_> = scope.split('/').collect();
    if parts.iter().any(|s| {
        s.is_empty()
            || s.len() > 64
            || matches!(*s, "." | "..")
            || !s
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
    }) {
        return Err("EINVAL");
    }
    match parts.as_slice() {
        ["agent", t, _] | ["layer", t] => Ok(t),
        _ => Err("EINVAL"),
    }
}

#[derive(Clone, Copy)]
struct Location {
    pack: Hash,
    offset: u32,
    size: u32,
}

#[derive(Default)]
struct Catalog {
    rows: BTreeMap<Hash, Location>,
    bytes: u64,
}

impl Catalog {
    fn add(&mut self, id: Hash, loc: Location) -> Result<()> {
        if let Some(old) = self.rows.get(&id) {
            if loc.size != old.size {
                return Err("EIO");
            }
            return Ok(());
        }
        if loc.offset as usize + loc.size as usize > MAX_FILE {
            return Err("EIO");
        }
        if self.rows.len() >= MAX_OBJECTS || self.bytes + u64::from(loc.size) > MAX_BYTES {
            return Err("ENOSPC");
        }
        self.rows.insert(id, loc);
        self.bytes += u64::from(loc.size);
        Ok(())
    }

    fn checksum(scope: &str, data: &[u8]) -> Hash {
        let mut h = Context::new(&SHA256);
        h.update(b"regional-workspace-index-v1\0");
        h.update(scope.as_bytes());
        h.update(&[0]);
        h.update(data);
        h.finish().as_ref().try_into().unwrap()
    }

    fn encode(&self, scope: &str) -> Vec<u8> {
        let mut data = Vec::with_capacity(self.rows.len() * RECORD + 32);
        for (id, loc) in &self.rows {
            data.extend(id);
            data.extend(loc.pack);
            data.extend(loc.offset.to_be_bytes());
            data.extend(loc.size.to_be_bytes());
        }
        data.extend(Self::checksum(scope, &data));
        data
    }

    fn decode(scope: &str, bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 32 {
            return Err("EIO");
        }
        let (data, checksum) = bytes.split_at(bytes.len() - 32);
        let (rows, remainder) = data.as_chunks::<RECORD>();
        if !remainder.is_empty() || checksum != Self::checksum(scope, data) {
            return Err("EIO");
        }
        let mut catalog = Self::default();
        for row in rows {
            let id = row[..32].try_into().unwrap();
            if catalog
                .rows
                .last_key_value()
                .is_some_and(|(prev, _)| prev >= &id)
            {
                return Err("EIO");
            }
            catalog.add(
                id,
                Location {
                    pack: row[32..64].try_into().unwrap(),
                    offset: u32::from_be_bytes(row[64..68].try_into().unwrap()),
                    size: u32::from_be_bytes(row[68..].try_into().unwrap()),
                },
            )?;
        }
        Ok(catalog)
    }
}

#[derive(Clone)]
pub(crate) struct Remote(Transport);
impl Remote {
    pub(crate) fn s3(bucket: &str, prefix: &str) -> Result<Self> {
        let store = regional_store::RegionalStore::s3_client(bucket)
            .map_err(|_| "invalid workspace S3 configuration")?;
        Ok(Self(Transport::new(store, prefix)?))
    }

    fn catalog(&self, scope: &str) -> Result<(Catalog, PutMode)> {
        tenant(scope)?;
        match self
            .0
            .read(&format!("indexes/{scope}"), RECORD * MAX_OBJECTS + 32, None)?
        {
            None => Ok((Catalog::default(), PutMode::Create)),
            Some((bytes, version)) => {
                Ok((Catalog::decode(scope, &bytes)?, PutMode::Update(version)))
            }
        }
    }

    fn extend(&self, scope: &str, delta: &Catalog) -> Result<()> {
        if delta.rows.is_empty() {
            return Ok(());
        }
        for _ in 0..RETRIES {
            let (mut current, mode) = self.catalog(scope)?;
            let count = current.rows.len();
            for (&id, &loc) in &delta.rows {
                current.add(id, loc)?;
            }
            if count == current.rows.len()
                || self
                    .0
                    .put(&format!("indexes/{scope}"), current.encode(scope), mode)?
            {
                return Ok(());
            }
        }
        Err("EIO")
    }

    fn body(&self, scope: &str, loc: Location) -> Result<Vec<u8>> {
        let key = format!("packs/{}/{}", tenant(scope)?, hex(&loc.pack));
        if loc.size == 0 {
            return Ok(Vec::new());
        }
        let start = u64::from(loc.offset);
        let range = start..start + u64::from(loc.size);
        let (bytes, _) = self
            .0
            .read(&key, loc.size as usize, Some(range))?
            .ok_or("EIO")?;
        Ok(bytes)
    }
}

#[derive(Default)]
struct Staging {
    data: Vec<u8>,
    parts: BTreeMap<Hash, (u32, u32)>,
    delta: Catalog,
}

pub(crate) struct Session {
    backend: Remote,
    scope: String,
    // Lazy, request-local snapshots. Never share negative lookups between turns.
    catalogs: RefCell<BTreeMap<String, Catalog>>,
    staged: RefCell<Staging>,
}

impl Session {
    pub(crate) fn new(backend: Remote, scope: &str) -> Result<Self> {
        tenant(scope)?;
        Ok(Self {
            backend,
            scope: scope.into(),
            catalogs: RefCell::default(),
            staged: RefCell::default(),
        })
    }

    fn locate(&self, scope: &str, id: &Hash) -> Result<Option<Location>> {
        let mut catalogs = self.catalogs.borrow_mut();
        if !catalogs.contains_key(scope) {
            let (catalog, _) = self.backend.catalog(scope)?;
            catalogs.insert(scope.into(), catalog);
        }
        Ok(catalogs[scope].rows.get(id).copied())
    }

    pub(crate) fn fetch(&self, scope: &str, id: &str) -> Result<Option<Vec<u8>>> {
        self.locate(scope, &hash(id)?)?
            .map(|loc| self.backend.body(scope, loc))
            .transpose()
    }

    fn flush(&self, staged: &mut Staging) -> Result<()> {
        if staged.parts.is_empty() {
            return Ok(());
        }
        let bytes = std::mem::take(&mut staged.data);
        let pack: Hash = store::sha256_bytes(&bytes);
        for (id, (offset, size)) in std::mem::take(&mut staged.parts) {
            staged.delta.add(id, Location { pack, offset, size })?;
        }
        let key = format!("packs/{}/{}", tenant(&self.scope)?, hex(&pack));
        self.backend.0.immutable(&key, bytes)
    }

    pub(crate) fn put(&self, id: &str, bytes: &[u8], stats: &mut Stats) -> Result<()> {
        let key = hash(id)?;
        let mut staged = self.staged.borrow_mut();
        if staged.parts.contains_key(&key) || staged.delta.rows.contains_key(&key) {
            return Ok(());
        }
        if let Some(loc) = self.locate(&self.scope, &key)? {
            if self.backend.body(&self.scope, loc)? != bytes {
                return Err("EIO");
            }
            stats.bytes_rechecked += bytes.len();
            return Ok(());
        }
        if staged.data.len() + bytes.len() > MAX_FILE {
            self.flush(&mut staged)?;
        }
        let current = &self.catalogs.borrow()[&self.scope];
        if current.rows.len() + staged.delta.rows.len() + staged.parts.len() >= MAX_OBJECTS
            || current.bytes + staged.delta.bytes + (staged.data.len() + bytes.len()) as u64
                > MAX_BYTES
        {
            return Err("ENOSPC");
        }
        let offset = staged.data.len() as u32;
        staged.parts.insert(key, (offset, bytes.len() as u32));
        staged.data.extend_from_slice(bytes);
        stats.new_objects += 1;
        stats.bytes_stored += bytes.len();
        Ok(())
    }

    pub(crate) fn stage<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let result = (|| {
            let result = f()?;
            let mut staged = self.staged.borrow_mut();
            self.flush(&mut staged)?;
            self.backend.extend(&self.scope, &staged.delta)?;
            Ok(result)
        })();
        self.catalogs.borrow_mut().clear();
        *self.staged.borrow_mut() = Staging::default();
        result
    }

    pub(crate) fn fork(&self, store: &Store, root: &str, dest: &str) -> Result<()> {
        if tenant(&self.scope)? != tenant(dest)? || self.scope == dest {
            return Err("EINVAL");
        }
        let mut queue = vec![(Kind::Dir, root.to_owned())];
        let mut seen = std::collections::HashSet::new();
        let mut delta = Catalog::default();
        while let Some((kind, id)) = queue.pop() {
            if !seen.insert((kind, id.clone())) {
                continue;
            }
            if seen.len() > MAX_OBJECTS {
                return Err("ENOSPC");
            }
            let part = id.strip_prefix("chunks:");
            let key = part.unwrap_or(&id);
            let digest = hash(key)?;
            let mut found = false;
            for scope in std::iter::once(&self.scope).chain(store.layers.iter()) {
                if let Some(loc) = self.locate(scope, &digest)? {
                    delta.add(digest, loc)?;
                    found = true;
                    break;
                }
            }
            if !found {
                return Err("EIO");
            }
            if kind == Kind::Dir || part.is_some() {
                let data = store.get(kind, key, &mut Stats::default())?;
                if kind == Kind::Dir {
                    let children: BTreeMap<String, Entry> =
                        serde_json::from_slice(&data).map_err(io)?;
                    queue.extend(
                        children
                            .into_values()
                            .filter(|e| e.kind != Kind::Symlink)
                            .map(|e| (e.kind, e.id)),
                    );
                } else {
                    let chunks: Vec<String> = serde_json::from_slice(&data).map_err(io)?;
                    queue.extend(chunks.into_iter().map(|id| (Kind::File, id)));
                }
            }
        }
        self.backend.extend(dest, &delta)
    }
}
