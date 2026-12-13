//! A single attempt's private filesystem, backed by immutable directory manifests.
//! No host paths or content hashes are accepted from the guest.
pub mod archive;
mod bridge;
#[cfg(feature = "s3")]
mod remote;
mod store;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
pub use store::{ArtifactCache, Store, Upload, CHUNK};

pub type Result<T> = std::result::Result<T, &'static str>;
pub const MAX_FILE: usize = 8 << 20;
const MAX_RESIDENT: usize = 64 << 20;
const MAX_NODES: usize = 65536;
const MAX_CHILDREN: usize = 4096;
const MAX_PATH: usize = 512;

fn io<T>(_: T) -> &'static str {
    "EIO"
}

#[derive(Default, Debug, Serialize, Clone)]
pub struct Stats {
    pub cache_hits: usize,
    pub manifests_read: usize,
    pub blobs_read: usize,
    pub bytes_read: usize,
    /// Verified artifact bodies fetched on cache misses, including manifests.
    pub bytes_fetched: usize,
    /// Artifact bytes submitted to storage, including deduplication hits.
    pub bytes_staged: usize,
    /// Existing artifact bodies read back for deduplication checks.
    pub bytes_rechecked: usize,
    pub bytes_stored: usize,
    pub new_objects: usize,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Dir,
    File,
    Symlink,
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Entry {
    kind: Kind,
    // Digest for files/directories, validated relative target for symlinks.
    id: String,
    mode: u32,
    // Byte length or longest relative descendant path for a directory.
    size: usize,
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || name.contains('/')
        || name.chars().any(char::is_control)
    {
        return Err("EINVAL");
    }
    Ok(())
}
fn check_path(path: &str) -> Result<()> {
    if path.len() > MAX_PATH {
        return Err("ENAMETOOLONG");
    }
    path.split('/').try_for_each(check_name)
}

impl Entry {
    fn fresh(kind: Kind, mode: u32) -> Self {
        Self {
            kind,
            id: String::new(),
            mode: mode & 0o777,
            size: 0,
        }
    }
    fn link(target: &str) -> Result<Self> {
        check_path(target)?;
        Ok(Self {
            kind: Kind::Symlink,
            id: target.into(),
            mode: 0o777,
            size: target.len(),
        })
    }
}

fn span(entries: &BTreeMap<String, Entry>) -> usize {
    entries
        .iter()
        .map(|(name, e)| {
            name.len()
                + if e.kind == Kind::Dir && e.size > 0 {
                    1 + e.size
                } else {
                    0
                }
        })
        .max()
        .unwrap_or(0)
}

type Children = BTreeMap<String, usize>;
struct Node {
    entry: Entry,
    children: Option<Children>,
    // Reads share verified cache bytes. A write detaches this inode only.
    data: Option<Arc<Vec<u8>>>,
    dirty: bool,
    version: u64,
}
impl Node {
    fn cold(entry: Entry) -> Self {
        Self {
            entry,
            children: None,
            data: None,
            dirty: false,
            version: 1,
        }
    }
    fn changed(&mut self) {
        self.dirty = true;
        self.version += 1;
    }
}

/// One path that differs between two trees.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub path: String,
    pub status: &'static str,
    pub size: usize,
    pub executable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}
fn push(
    out: &mut Vec<Change>,
    limit: usize,
    path: &str,
    status: &'static str,
    e: &Entry,
) -> Result<()> {
    if out.len() >= limit {
        return Err("EFBIG");
    }
    out.push(Change {
        path: path.into(),
        status,
        size: e.size,
        executable: e.kind == Kind::File && e.mode & 0o111 != 0,
        target: (e.kind == Kind::Symlink).then(|| e.id.clone()),
    });
    Ok(())
}

pub struct Tree {
    store: Store,
    nodes: Vec<Node>,
    stats: Stats,
    resident: usize,
}

impl Tree {
    /// The root manifest of a directory with no entries is the JSON object {}.
    pub fn empty_digest() -> String {
        store::digest(Kind::Dir, b"{}")
    }
    pub fn empty(store: Store) -> Self {
        let mut root = Node::cold(Entry::fresh(Kind::Dir, 0o755));
        root.children = Some(BTreeMap::new());
        root.dirty = true;
        Self {
            store,
            nodes: vec![root],
            stats: Stats::default(),
            resident: 0,
        }
    }
    pub fn open(store: Store, root: &str) -> Result<Self> {
        let mut tree = Self::empty(store);
        let mut entry = Entry::fresh(Kind::Dir, 0o755);
        entry.id = root.into();
        tree.nodes[0] = Node::cold(entry);
        tree.directory(0)?;
        Ok(tree)
    }
    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    fn directory(&mut self, i: usize) -> Result<&mut Children> {
        let node = &self.nodes[i];
        if node.entry.kind != Kind::Dir {
            return Err("ENOTDIR");
        }
        if node.children.is_none() {
            let bytes = self.store.get(Kind::Dir, &node.entry.id, &mut self.stats)?;
            let entries: BTreeMap<String, Entry> = serde_json::from_slice(&bytes).map_err(io)?;
            if entries.len() > MAX_CHILDREN || (i != 0 && span(&entries) != node.entry.size) {
                return Err("EIO");
            }
            if self.nodes.len() + entries.len() > MAX_NODES + 1 {
                return Err("ENOSPC");
            }
            self.stats.manifests_read += 1;
            let mut children = Children::new();
            for (name, e) in entries {
                check_name(&name)?;
                children.insert(name, self.nodes.len());
                self.nodes.push(Node::cold(e));
            }
            self.nodes[i].children = Some(children);
        }
        Ok(self.nodes[i].children.as_mut().unwrap())
    }

    fn lookup(&mut self, path: &str) -> Result<usize> {
        if path.is_empty() {
            return Ok(0);
        }
        check_path(path)?;
        let mut i = 0;
        for part in path.split('/') {
            i = *self.directory(i)?.get(part).ok_or("ENOENT")?;
        }
        Ok(i)
    }

    fn parent<'a>(&mut self, path: &'a str) -> Result<(usize, &'a str)> {
        check_path(path)?;
        let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
        let i = self.lookup(dir)?;
        self.directory(i)?;
        Ok((i, name))
    }

    fn create(&mut self, path: &str, entry: Entry) -> Result<usize> {
        let (parent, name) = self.parent(path)?;
        let i = self.nodes.len();
        let children = self.directory(parent)?;
        if children.contains_key(name) {
            return Err("EEXIST");
        }
        if i > MAX_NODES || children.len() >= MAX_CHILDREN {
            return Err("ENOSPC");
        }
        children.insert(name.into(), i);
        let mut node = Node::cold(entry);
        match node.entry.kind {
            Kind::Dir => node.children = Some(Children::new()),
            Kind::File => node.data = Some(Arc::default()),
            Kind::Symlink => {}
        }
        node.changed();
        self.nodes.push(node);
        self.nodes[parent].changed();
        Ok(i)
    }

    fn remove(&mut self, path: &str, dir: bool) -> Result<()> {
        let (p, name) = self.parent(path)?;
        let i = *self.directory(p)?.get(name).ok_or("ENOENT")?;
        if dir {
            if !self.directory(i)?.is_empty() {
                return Err("ENOTEMPTY");
            }
        } else if self.nodes[i].entry.kind == Kind::Dir {
            return Err("EISDIR");
        }
        self.directory(p)?.remove(name);
        self.nodes[p].changed();
        Ok(())
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<()> {
        let (a, src) = self.parent(from)?;
        let (b, dst) = self.parent(to)?;
        let i = *self.directory(a)?.get(src).ok_or("ENOENT")?;
        if from == to {
            return Ok(());
        }
        if to.strip_prefix(from).is_some_and(|s| s.starts_with('/')) {
            return Err("EINVAL");
        }
        if self.directory(b)?.contains_key(dst) {
            self.remove(to, self.nodes[i].entry.kind == Kind::Dir)?;
        } else if a != b && self.directory(b)?.len() >= MAX_CHILDREN {
            return Err("ENOSPC");
        }
        self.directory(a)?.remove(src);
        self.directory(b)?.insert(dst.into(), i);
        self.nodes[a].changed();
        self.nodes[b].changed();
        Ok(())
    }

    fn load_file(&mut self, i: usize) -> Result<()> {
        let n = self.nodes.get_mut(i).ok_or("EBADF")?;
        if n.entry.kind != Kind::File {
            return Err("EISDIR");
        }
        if n.data.is_none() {
            if self.resident + n.entry.size > MAX_RESIDENT {
                return Err("ENOSPC");
            }
            let data =
                self.store
                    .file(&n.entry.id, n.entry.size, 0, n.entry.size, &mut self.stats)?;
            if data.len() != n.entry.size {
                return Err("EIO");
            }
            self.stats.blobs_read += 1;
            self.stats.bytes_read += data.len();
            self.resident += data.len();
            n.data = Some(data);
        }
        Ok(())
    }

    fn resize(&mut self, i: usize, size: usize) -> Result<()> {
        if size > MAX_FILE {
            return Err("EFBIG");
        }
        if size != 0 {
            self.load_file(i)?;
        }
        let n = self.nodes.get_mut(i).ok_or("EBADF")?;
        if n.entry.kind != Kind::File {
            return Err("EISDIR");
        }
        let data = n.data.get_or_insert_with(Arc::default);
        let next = self.resident - data.len() + size;
        if next > MAX_RESIDENT {
            return Err("ENOSPC");
        }
        if size == 0 {
            *data = Arc::default();
        } else {
            Arc::make_mut(data).resize(size, 0);
        }
        self.resident = next;
        n.entry.size = size;
        n.changed();
        Ok(())
    }

    fn write(&mut self, i: usize, off: usize, bytes: &[u8]) -> Result<()> {
        let size = off.checked_add(bytes.len()).ok_or("EFBIG")?;
        let old = self.nodes.get(i).ok_or("EBADF")?.entry.size;
        self.resize(i, size.max(old))?;
        let data = Arc::make_mut(self.nodes[i].data.as_mut().unwrap());
        data[off..size].copy_from_slice(bytes);
        Ok(())
    }

    /// Native tools and the guest use the same inode table.
    pub fn read_file(&mut self, path: &str) -> Result<&[u8]> {
        let i = self.lookup(path)?;
        self.load_file(i)?;
        Ok(self.nodes[i].data.as_ref().unwrap())
    }
    /// Load only intersecting chunks of a persisted file. End is exclusive.
    pub fn read_range(&mut self, path: &str, start: usize, end: usize) -> Result<Vec<u8>> {
        let i = self.lookup(path)?;
        let e = &self.nodes[i].entry;
        if e.kind != Kind::File {
            return Err("EISDIR");
        }
        if start > end || start > e.size {
            return Err("ERANGE");
        }
        let end = end.min(e.size);
        if let Some(bytes) = &self.nodes[i].data {
            return Ok(bytes[start..end].to_vec());
        }
        let bytes = self
            .store
            .file(&e.id, e.size, start, end, &mut self.stats)?;
        Ok(Arc::unwrap_or_clone(bytes))
    }

    pub fn write_file(&mut self, path: &str, bytes: &[u8]) -> Result<()> {
        check_path(path)?;
        if bytes.len() > MAX_FILE {
            return Err("EFBIG");
        }
        for (pos, _) in path.match_indices('/') {
            let parent = &path[..pos];
            match self.lookup(parent) {
                Ok(_) => {}
                Err("ENOENT") => {
                    self.create(parent, Entry::fresh(Kind::Dir, 0o755))?;
                }
                Err(e) => return Err(e),
            }
        }
        let i = match self.lookup(path) {
            Ok(i) => i,
            Err("ENOENT") => self.create(path, Entry::fresh(Kind::File, 0o644))?,
            Err(e) => return Err(e),
        };
        self.resize(i, 0)?;
        self.write(i, 0, bytes)
    }
    /// Write `bytes` at `offset`, creating the file and its parents. With
    /// `truncate`, the file is emptied first so chunks can replace it.
    pub fn write_at(
        &mut self,
        path: &str,
        offset: usize,
        bytes: &[u8],
        truncate: bool,
    ) -> Result<usize> {
        if self.lookup(path) == Err("ENOENT") {
            self.write_file(path, b"")?;
        }
        let i = self.lookup(path)?;
        if truncate {
            self.resize(i, 0)?;
        }
        self.write(i, offset, bytes)?;
        Ok(self.nodes[i].entry.size)
    }
    pub fn delete_file(&mut self, path: &str) -> Result<bool> {
        match self.remove(path, false) {
            Ok(()) => Ok(true),
            Err("ENOENT") => Ok(false),
            Err(e) => Err(e),
        }
    }
    /// Drop every entry so an import can publish a fresh root on this attempt.
    pub fn clear(&mut self) {
        let mut root = Node::cold(Entry::fresh(Kind::Dir, 0o755));
        root.children = Some(Children::new());
        root.dirty = true;
        self.nodes = vec![root];
        self.resident = 0;
    }
    /// Keep the executable bits of an imported file. Other mode bits are ignored.
    pub fn set_executable(&mut self, path: &str, executable: bool) -> Result<()> {
        let i = self.lookup(path)?;
        let node = &mut self.nodes[i];
        if node.entry.kind != Kind::File {
            return Err("EISDIR");
        }
        node.entry.mode = if executable { 0o755 } else { 0o644 };
        node.changed();
        Ok(())
    }
    /// Create a relative symlink, creating parent directories as needed.
    pub fn symlink(&mut self, path: &str, target: &str) -> Result<()> {
        let entry = Entry::link(target)?;
        if let Some((dir, _)) = path.rsplit_once('/') {
            for (pos, _) in path.match_indices('/') {
                if pos <= dir.len() && self.lookup(&path[..pos]) == Err("ENOENT") {
                    self.create(&path[..pos], Entry::fresh(Kind::Dir, 0o755))?;
                }
            }
        }
        self.create(path, entry).map(|_| ())
    }
    /// Size, executable bit and kind of one path without loading its contents.
    pub fn file_info(&mut self, path: &str) -> Result<(usize, bool)> {
        let i = self.lookup(path)?;
        let e = &self.nodes[i].entry;
        if e.kind != Kind::File {
            return Err("EISDIR");
        }
        Ok((e.size, e.mode & 0o111 != 0))
    }
    /// Paths that differ from `base`, sorted. Unchanged subtrees share a digest
    /// and are skipped without loading. Symlinks are reported like files.
    pub fn diff(&mut self, base: &mut Tree, limit: usize) -> Result<Vec<Change>> {
        let mut out = Vec::new();
        self.diff_dir(0, base, 0, "", &mut out, limit)?;
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }
    fn diff_dir(
        &mut self,
        i: usize,
        base: &mut Tree,
        j: usize,
        prefix: &str,
        out: &mut Vec<Change>,
        limit: usize,
    ) -> Result<()> {
        let mine = self.directory(i)?.clone();
        let theirs = base.directory(j)?.clone();
        for (name, &a) in &mine {
            let path = format!("{prefix}{name}");
            let ea = self.nodes[a].entry.clone();
            match theirs.get(name) {
                Some(&b) => {
                    let eb = base.nodes[b].entry.clone();
                    if ea.kind == eb.kind && ea.id == eb.id && ea.mode == eb.mode {
                        continue;
                    }
                    match (ea.kind == Kind::Dir, eb.kind == Kind::Dir) {
                        (true, true) => {
                            self.diff_dir(a, base, b, &format!("{path}/"), out, limit)?
                        }
                        (false, false) => push(out, limit, &path, "modified", &ea)?,
                        (true, false) => {
                            push(out, limit, &path, "deleted", &eb)?;
                            self.walk(a, &format!("{path}/"), "added", out, limit)?;
                        }
                        (false, true) => {
                            base.walk(b, &format!("{path}/"), "deleted", out, limit)?;
                            push(out, limit, &path, "added", &ea)?;
                        }
                    }
                }
                None if ea.kind == Kind::Dir => {
                    self.walk(a, &format!("{path}/"), "added", out, limit)?
                }
                None => push(out, limit, &path, "added", &ea)?,
            }
        }
        for (name, &b) in &theirs {
            if mine.contains_key(name) {
                continue;
            }
            let path = format!("{prefix}{name}");
            let eb = base.nodes[b].entry.clone();
            if eb.kind == Kind::Dir {
                base.walk(b, &format!("{path}/"), "deleted", out, limit)?;
            } else {
                push(out, limit, &path, "deleted", &eb)?;
            }
        }
        Ok(())
    }
    fn walk(
        &mut self,
        i: usize,
        prefix: &str,
        status: &'static str,
        out: &mut Vec<Change>,
        limit: usize,
    ) -> Result<()> {
        if prefix.len() > MAX_PATH + 1 {
            return Err("ENAMETOOLONG");
        }
        for (name, id) in self.directory(i)?.clone() {
            let e = self.nodes[id].entry.clone();
            if e.kind == Kind::Dir {
                self.walk(id, &format!("{prefix}{name}/"), status, out, limit)?;
            } else {
                push(out, limit, &format!("{prefix}{name}"), status, &e)?;
            }
        }
        Ok(())
    }
    pub fn list_files(&mut self, limit: usize) -> Result<Vec<String>> {
        let mut paths = Vec::new();
        self.list(0, "", &mut paths, limit)?;
        paths.sort();
        Ok(paths)
    }
    fn list(
        &mut self,
        i: usize,
        prefix: &str,
        paths: &mut Vec<String>,
        limit: usize,
    ) -> Result<()> {
        if prefix.len() > MAX_PATH + 1 {
            return Err("ENAMETOOLONG");
        }
        for (name, id) in self.directory(i)?.clone() {
            let path = format!("{prefix}{name}");
            if self.nodes[id].entry.kind == Kind::Dir {
                self.list(id, &format!("{path}/"), paths, limit)?;
            } else {
                if paths.len() >= limit {
                    return Err("EFBIG");
                }
                paths.push(path);
            }
        }
        Ok(())
    }

    // Only expanded directories can contain mutations. Unopened subtrees
    // retain their old digest without loading any descendants.
    fn flush(&self, i: usize, prefix: usize, stats: &mut Stats) -> Result<(Entry, bool)> {
        if prefix > MAX_PATH + 1 {
            return Err("ENAMETOOLONG");
        }
        let n = &self.nodes[i];
        let mut e = n.entry.clone();
        let mut changed = n.dirty;
        if let Some(children) = &n.children {
            let mut entries = BTreeMap::new();
            for (name, id) in children {
                let (child, dirty) = self.flush(*id, prefix + name.len() + 1, stats)?;
                changed |= dirty;
                entries.insert(name.clone(), child);
            }
            if changed {
                e = self.store.manifest(entries, e.mode, stats)?;
            }
        } else if let (true, Kind::File, Some(bytes)) = (n.dirty, e.kind, &n.data) {
            e.id = self.store.put_file(bytes, stats)?;
        }
        Ok((e, changed))
    }
    pub fn finish(self) -> Result<(String, Stats)> {
        // A pure read needs neither a writer lock nor a manifest rebuild.
        if !self.nodes.iter().any(|node| node.dirty) {
            return Ok((self.nodes[0].entry.id.clone(), self.stats));
        }
        let mut stats = self.stats.clone();
        let root = self.store.stage(|| self.flush(0, 0, &mut stats))?;
        Ok((root.0.id, stats))
    }
}
