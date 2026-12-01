use super::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_FILES: usize = 64;
pub const MAX_BYTES: usize = 1024 * 1024;
pub type Files = BTreeMap<String, String>;

fn valid(path: &str) -> bool {
    path.len() <= 240
        && path.split('/').all(|p| {
            !p.is_empty()
                && p.len() <= 100
                && !p.starts_with('.')
                && p.chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.'))
        })
}

fn validate<'a>(paths: impl IntoIterator<Item = &'a String>) -> Result<(), Error> {
    let paths: BTreeSet<_> = paths.into_iter().take(MAX_FILES + 1).collect();
    if paths.len() > MAX_FILES {
        return Err(Error::TooLarge);
    }
    for p in &paths {
        if !valid(p)
            || p.match_indices('/')
                .any(|(i, _)| paths.iter().any(|s| s.as_str() == &p[..i]))
        {
            return Err(Error::Invalid);
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Workspace(Files);

impl Workspace {
    pub fn new(files: Files) -> Result<Self, Error> {
        validate(files.keys())?;
        if files.values().map(String::len).sum::<usize>() > MAX_BYTES {
            return Err(Error::TooLarge);
        }
        Ok(Self(files))
    }
    pub fn files(&self) -> &Files {
        &self.0
    }
    pub fn manifest_digest(&self) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(b"regional-workspace-v1\0");
        for (path, value) in &self.0 {
            h.update((path.len() as u32).to_be_bytes());
            h.update(path.as_bytes());
            h.update(content_digest(value));
        }
        h.finalize().into()
    }
}

pub fn content_digest(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

#[derive(Debug, PartialEq)]
pub enum MergeError {
    Invalid(Error),
    Conflicts(Vec<String>),
}

/// Missing entries are undeclared. An explicit None represents a confirmed deletion.
pub fn apply_delta(
    base: &Workspace,
    current: &Workspace,
    outputs: &BTreeMap<String, Option<String>>,
) -> Result<Workspace, MergeError> {
    validate(outputs.keys()).map_err(MergeError::Invalid)?;
    if outputs.values().flatten().map(String::len).sum::<usize>() > MAX_BYTES {
        return Err(MergeError::Invalid(Error::TooLarge));
    }
    let mut merged = current.0.clone();
    let mut conflicts = Vec::new();
    for (path, new) in outputs {
        let old = base.0.get(path);
        let now = current.0.get(path);
        if new.as_ref() == old || new.as_ref() == now {
            continue;
        }
        if old != now
            || (new.is_some()
                && current.0.keys().any(|p| {
                    p.strip_prefix(path).is_some_and(|s| s.starts_with('/'))
                        || path.strip_prefix(p).is_some_and(|s| s.starts_with('/'))
                }))
        {
            conflicts.push(path.clone());
            continue;
        }
        if let Some(value) = new {
            merged.insert(path.clone(), value.clone());
        } else {
            merged.remove(path);
        }
    }
    if !conflicts.is_empty() {
        return Err(MergeError::Conflicts(conflicts));
    }
    Workspace::new(merged).map_err(MergeError::Invalid)
}

impl Daytona {
    /// Single-use, before any untrusted process. Trusted snapshot must have a private,
    /// unmounted /tmp and no background writer. Never retry after an ambiguous response.
    pub fn submit_workspace(
        &self,
        p: Prepared,
        command: &str,
        inputs: &Workspace,
        outputs: &BTreeSet<String>,
    ) -> Result<String, Error> {
        validate(outputs)?;
        if !outputs.is_empty() {
            return Err(Error::Denied);
        }
        if command.is_empty() {
            return Err(Error::Invalid);
        }
        let root = format!("/tmp/{}", p.execution.name);
        let command = format!("cd {root} && (\n{command}\n)");
        if command.len() > 16384 {
            return Err(Error::Invalid);
        }
        let d = self.config(&p.execution)?;
        let fs = format!("{}/{}/files", d.toolbox.trim_end_matches('/'), p.sandbox_id);
        let mut dirs = BTreeSet::from([root.clone()]);
        for path in inputs.0.keys() {
            for (i, _) in path.match_indices('/') {
                dirs.insert(format!("{root}/{}", &path[..i]));
            }
        }
        for dir in dirs {
            let res = self
                .client
                .post(format!("{fs}/folder"))
                .bearer_auth(&d.token)
                .query(&[("path", dir.as_str()), ("mode", "0700")])
                .send()
                .map_err(|_| Error::Unknown)?;
            if res.status() != StatusCode::CREATED {
                return Err(Error::Http(res.status().as_u16()));
            }
        }
        for (path, value) in &inputs.0 {
            let part = reqwest::blocking::multipart::Part::bytes(value.as_bytes().to_vec())
                .file_name("input");
            let res = self
                .client
                .post(format!("{fs}/upload-v2"))
                .bearer_auth(&d.token)
                .query(&[("path", format!("{root}/{path}"))])
                .multipart(reqwest::blocking::multipart::Form::new().part("file", part))
                .send()
                .map_err(|_| Error::Unknown)?;
            if res.status() != StatusCode::OK {
                return Err(Error::Http(res.status().as_u16()));
            }
        }
        self.submit(p, &command)
    }
}
