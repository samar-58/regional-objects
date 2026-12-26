//! Send a mounted workspace's edits to the worker. Runs after every process of
//! the command is gone.
//!
//! The overlay's upper layer says which directories may differ. The merged view
//! at /work and the worker's own tree then decide what changed, so nothing here
//! interprets the overlay's private deletion markers.
use crate::protocol::Failure;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, Metadata, OpenOptions},
    io::{self, BufRead, Read, StdinLock, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
};

const WORK: &str = "/work";
/// One request must fit the worker's 512 KiB frame after base64.
const PIECE: usize = 256 * 1024;

fn failed(step: &str, error: impl std::fmt::Display) -> Failure {
    Failure::run("guest_failure", format!("{step}: {error}"))
}

/// The worker's private view of the attempt, starting from the pinned input.
struct Workspace {
    replies: StdinLock<'static>,
    skip_packages: bool,
}

impl Workspace {
    fn call(&mut self, request: Value) -> Result<Value, Failure> {
        let mut out = io::stdout().lock();
        writeln!(out, "{request}")
            .and_then(|_| out.flush())
            .map_err(|e| failed("send edit", e))?;
        let mut line = String::new();
        self.replies
            .read_line(&mut line)
            .map_err(|e| failed("read edit reply", e))?;
        let mut reply: Value =
            serde_json::from_str(&line).map_err(|e| failed("read edit reply", e))?;
        if let Some(error) = reply["error"].as_str() {
            return Err(Failure::run(
                "unsupported_entry",
                format!("the workspace rejected an edit: {error}"),
            ));
        }
        Ok(reply["value"].take())
    }

    /// Names and kinds the input revision has in one directory.
    fn list(&mut self, path: &str) -> Result<BTreeMap<String, String>, Failure> {
        let entries = self.call(json!({"op":"list","path":path}))?;
        entries
            .as_array()
            .into_iter()
            .flatten()
            .map(|entry| {
                let text = |key: &str| entry[key].as_str().map(str::to_owned);
                text("name")
                    .zip(text("type"))
                    .ok_or_else(|| failed("list workspace", "invalid reply"))
            })
            .collect()
    }

    fn remove(&mut self, path: &str, kind: &str) -> Result<(), Failure> {
        if kind == "dir" {
            for (name, kind) in self.list(path)? {
                self.remove(&format!("{}/{name}", path.trim_end_matches('/')), &kind)?;
            }
        }
        self.call(json!({"op":"remove","path":path,"dir":kind == "dir"}))
            .map(drop)
    }

    /// A checkout adds owner access to directories, so ignore those bits there.
    fn set_mode(&mut self, path: &str, meta: &Metadata) -> Result<(), Failure> {
        let stat = self.call(json!({"op":"stat","path":path}))?;
        let old = stat["mode"].as_u64().unwrap_or(0) as u32;
        let extra = if meta.is_dir() { 0o700 } else { 0 };
        let mode = meta.mode() & 0o777;
        if mode | extra != old | extra {
            self.call(json!({"op":"setattr","path":path,"attr":{"mode":mode}}))?;
        }
        Ok(())
    }

    fn write(&mut self, path: &str, exists: bool, meta: &Metadata) -> Result<(), Failure> {
        let inode = if exists {
            self.call(json!({"op":"open","path":path,"truncate":true}))?
        } else {
            self.call(json!({"op":"create","path":path,"mode":meta.mode() & 0o777}))?
        };
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(format!("{WORK}{path}"))
            .map_err(|e| failed("read output", e))?;
        let mut buffer = vec![0; PIECE];
        let mut offset = 0;
        loop {
            let n = file
                .read(&mut buffer)
                .map_err(|e| failed("read output", e))?;
            if n == 0 {
                break;
            }
            let data = STANDARD.encode(&buffer[..n]);
            self.call(json!({"op":"write","ino":inode,"offset":offset,"data":data}))?;
            offset += n;
        }
        if exists {
            self.set_mode(path, meta)?;
        }
        Ok(())
    }

    /// `edited` is relative to the upper layer, which is the current directory.
    fn sync(&mut self, path: &str, edited: &Path, exists: bool) -> Result<(), Failure> {
        let old = if exists {
            self.list(if path.is_empty() { "/" } else { path })?
        } else {
            BTreeMap::new()
        };
        let merged = names(Path::new(&format!("{WORK}{path}")))?;
        for (name, kind) in &old {
            if !merged.contains(name) {
                self.remove(&format!("{path}/{name}"), kind)?;
            }
        }
        for name in names(edited)?.intersection(&merged) {
            // Rebuilt from the lockfile when needed. A project that already
            // saved its own copy keeps managing it.
            if self.skip_packages && name == "node_modules" && !old.contains_key(name) {
                continue;
            }
            let child = format!("{path}/{name}");
            let meta = fs::symlink_metadata(format!("{WORK}{child}"))
                .map_err(|e| failed("inspect output", e))?;
            let kind = if meta.is_dir() {
                "dir"
            } else if meta.is_file() {
                "file"
            } else if meta.is_symlink() {
                "symlink"
            } else {
                return Err(Failure::run(
                    "unsupported_entry",
                    format!("output {child} is not a file, directory or link"),
                ));
            };
            let mut exists = false;
            if let Some(before) = old.get(name) {
                // A link has no contents to replace in place.
                exists = before == kind && kind != "symlink";
                if !exists {
                    self.remove(&child, before)?;
                }
            }
            match kind {
                "dir" => {
                    if exists {
                        self.set_mode(&child, &meta)?;
                    } else {
                        let mode = meta.mode() & 0o777;
                        self.call(json!({"op":"mkdir","path":child,"mode":mode}))?;
                    }
                    self.sync(&child, &edited.join(name), exists)?;
                }
                "file" => self.write(&child, exists, &meta)?,
                _ => {
                    let target = fs::read_link(format!("{WORK}{child}"))
                        .map_err(|e| failed("read link", e))?;
                    let target = target
                        .to_str()
                        .ok_or_else(|| Failure::run("path", format!("{child} is not UTF-8")))?;
                    self.call(json!({"op":"link","path":child,"target":target}))?;
                }
            }
        }
        Ok(())
    }
}

fn names(dir: &Path) -> Result<BTreeSet<String>, Failure> {
    fs::read_dir(dir)
        .map_err(|e| failed("list output", e))?
        .map(|entry| {
            let entry = entry.map_err(|e| failed("list output", e))?;
            entry
                .file_name()
                .into_string()
                .map_err(|name| Failure::run("path", format!("output name {name:?} is not UTF-8")))
        })
        .collect()
}

pub fn edits(upper: &File, skip_packages: bool) -> Result<(), Failure> {
    // The layer has no path in the guest root. Reach it by descriptor.
    // SAFETY: the descriptor stays open for this call.
    if unsafe { libc::fchdir(upper.as_raw_fd()) } != 0 {
        return Err(failed("open edits", io::Error::last_os_error()));
    }
    let mut workspace = Workspace {
        replies: io::stdin().lock(),
        skip_packages,
    };
    workspace.sync("", Path::new("."), true)
}
