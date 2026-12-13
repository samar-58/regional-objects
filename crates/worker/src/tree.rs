//! Host operations for the private, content-addressed workspace. Only this
//! worker can select the artifact namespace and publish a proposed root.
use super::{event_id, guest, DriverRuntime, Object, Receipt, Result};
use regional_agent::Tool;
use regional_runtime::ObjectKey;
#[cfg(test)]
use regional_workspace::Store;
use regional_workspace::Tree;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    time::Instant,
};

fn check_source(path: &Path, source: &Path) -> Result<()> {
    let source = source.canonicalize().map_err(|e| e.to_string())?;
    let database = if path.exists() {
        path.canonicalize().map_err(|e| e.to_string())?
    } else {
        path.parent()
            .ok_or("missing database directory")?
            .canonicalize()
            .map_err(|e| e.to_string())?
            .join(path.file_name().ok_or("missing database name")?)
    };
    if database.starts_with(source) {
        return Err("artifact database must be outside import directory".into());
    }
    Ok(())
}

pub(super) fn import_layer(config: &guest::Config, tenant: &str, source: &Path) -> Result<()> {
    if !config.tenants.contains(tenant) {
        return Err("layer import requires a guest grant for this tenant".into());
    }
    let artifacts = config.artifacts()?;
    if let Some(path) = config.database() {
        check_source(path, source)?;
    }
    let (digest, stats) = artifacts.open(&format!("layer/{tenant}"))?.import(source)?;
    println!("{}", json!({"digest":digest,"artifacts":stats}));
    Ok(())
}

pub(super) fn import(object: &mut Object, config: &guest::Config, args: &[String]) -> Result<()> {
    let key = ObjectKey::parse(&object.key).map_err(|e| e.to_string())?;
    if key.kind() != "agent" || !config.tenants.contains(key.tenant()) {
        return Err("workspace import requires a guest grant for this agent".into());
    }
    let artifacts = config.artifacts()?;
    let state = object
        .runtime
        .inspect(&object.key)?
        .unwrap_or_else(|| json!({"files":{}}));
    if state["workspace"].is_object() {
        return Err("agent already has a tree".into());
    }
    let files: BTreeMap<String, String> =
        serde_json::from_value(state["files"].clone()).map_err(|_| "invalid inline workspace")?;
    let inline_digest = regional_agent::workspace_digest(&files);
    let (digest, stats) = if let Some((source, flags)) = args.split_first() {
        if !files.is_empty() {
            return Err("directory import requires an empty inline workspace".into());
        }
        let source = Path::new(source);
        if let Some(path) = config.database() {
            check_source(path, source)?;
        }
        let mut layers = Vec::new();
        for flag in flags.chunks(3) {
            match flag {
                [op, name, digest] if op == "--layer" => {
                    layers.push((name.as_str(), digest.as_str()))
                }
                _ => return Err("expected --layer NAME DIGEST after source directory".into()),
            }
        }
        artifacts
            .open(&object.key)?
            .import_with_layers(source, &layers)?
    } else {
        let mut tree = Tree::empty(artifacts.open(&object.key)?);
        for (name, content) in files {
            tree.write_file(&name, content.as_bytes())?;
        }
        tree.finish()?
    };
    let command = json!({"op":"import_tree","inline_digest":inline_digest,"digest":digest});
    match object.send(&event_id()?, command)? {
        Receipt::Fresh(v) if v["accepted"] == true => {
            println!("{}", json!({"workspace":v["workspace"],"artifacts":stats}));
            Ok(())
        }
        Receipt::Replayed => Err("import reply replayed, inspect the agent's workspace".into()),
        _ => Err("workspace changed or agent is busy".into()),
    }
}

// Native file tools operate on the same private view as /work. Preserve the
// existing bounded text and unique-match semantics for reads and edits.
pub(super) fn native(
    tree: &mut Tree,
    tool: &Tool,
    open: &mut dyn FnMut(&str) -> regional_workspace::Result<Tree>,
) -> regional_workspace::Result<Value> {
    Ok(match tool {
        Tool::ImportArchive { .. } => return Err("use_workspace_import"),
        Tool::Changes { base } => {
            let mut old = open(base)?;
            let changes = match tree.diff(&mut old, 5000) {
                Ok(changes) => changes,
                Err("EFBIG") => return Ok(json!({"ok":false,"error":"too_many_changes"})),
                Err(e) => return Err(e),
            };
            let result = json!({"ok":true,"total":changes.len(),"changes":changes});
            if result.to_string().len() > 30 * 1024 {
                return Err("too_many_changes");
            }
            result
        }
        Tool::WriteBlob {
            path,
            offset,
            data,
            truncate,
        } => {
            use base64::Engine;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(data)
                .map_err(|_| "EINVAL")?;
            let size = tree.write_at(path, *offset as usize, &bytes, *truncate)?;
            json!({"ok":true,"size":size})
        }
        Tool::ReadBlob { path, offset } => {
            use base64::Engine;
            let (size, _) = tree.file_info(path)?;
            let start = (*offset as usize).min(size);
            let end = start.saturating_add(BLOB_CHUNK).min(size);
            let data = tree.read_range(path, start, end)?;
            json!({"ok":true,"size":size,"offset":start,"eof":end == size,
                   "data":base64::engine::general_purpose::STANDARD.encode(data)})
        }
        Tool::ListFiles {} => {
            let paths = tree.list_files(1024)?;
            let result = json!({"ok":true,"paths":paths});
            if result.to_string().len() > 32768 {
                return Err("EFBIG");
            }
            result
        }
        Tool::DeleteFile { path } => json!({"ok":true,"removed":tree.delete_file(path)?}),
        Tool::WriteFile { path, content } => {
            tree.write_file(path, content.as_bytes())?;
            json!({"ok":true})
        }
        Tool::ReadFile { path } | Tool::EditFile { path, .. } => {
            if tree.file_info(path)?.0 > 4096 {
                return Err("file_too_large");
            }
            let data = tree.read_file(path)?;
            let text = std::str::from_utf8(data).map_err(|_| "not_utf8")?;
            if let Tool::EditFile {
                old_text, new_text, ..
            } = tool
            {
                let start = text.find(old_text).ok_or("match_not_found")?;
                if text.rfind(old_text) != Some(start) {
                    return Err("ambiguous_match");
                }
                let mut changed = text.to_string();
                changed.replace_range(start..start + old_text.len(), new_text);
                if changed.len() > 4096 {
                    return Err("file_too_large");
                }
                tree.write_file(path, changed.as_bytes())?;
                json!({"ok":true})
            } else {
                json!({"ok":true,"content":text})
            }
        }
        _ => return Err("EINVAL"),
    })
}

// A base64 chunk plus envelope stays under the owner's 32 KiB result bound.
const BLOB_CHUNK: usize = 20 * 1024;

fn invalid() -> std::io::Error {
    std::io::ErrorKind::InvalidData.into()
}

/// Requests and the final result are line-delimited. Only an authorized
/// toolchain can request fixed-size binary image blocks, never a host path.
pub(super) fn serve(
    tree: &mut Tree,
    mut input: impl Write,
    output: impl Read,
    request: &[u8],
    mut images: Option<crate::toolchain_image::Images>,
) -> std::io::Result<(Vec<u8>, Option<Instant>)> {
    input.write_all(request)?;
    input.write_all(b"\n")?;
    let mut output = BufReader::new(output);
    let mut budget = 256 * 1024 * 1024usize;
    let mut frame = Vec::new();
    let mut storage_failed = false;
    let mut first_workspace = None;
    for _ in 0..200_000 {
        frame.clear();
        output
            .by_ref()
            .take(512 * 1024 + 1)
            .read_until(b'\n', &mut frame)?;
        if !frame.ends_with(b"\n") {
            return Err(invalid());
        }
        let msg: Value = serde_json::from_slice(&frame)?;
        if msg["op"] == "image" {
            if frame.len() > 128 || msg.as_object().is_none_or(|m| m.len() != 4) {
                return Err(invalid());
            }
            images
                .as_mut()
                .ok_or_else(invalid)?
                .reply(&msg, &mut input)?;
            continue;
        }
        if msg.get("op").is_none() {
            if storage_failed || !output.fill_buf()?.is_empty() {
                return Err(invalid());
            }
            return Ok((frame, first_workspace));
        }
        first_workspace.get_or_insert_with(Instant::now);
        let reply = match tree.request(&frame) {
            Ok(value) => json!({"value":value}),
            // Return a normal errno so the child can finish the protocol. Even
            // if the shell masks the failure, discard the entire overlay.
            Err("EIO") => {
                storage_failed = true;
                json!({"error":"EIO"})
            }
            Err(error) => json!({"error":error}),
        };
        let bytes = serde_json::to_vec(&reply)?;
        if bytes.len() > 2 * 1024 * 1024 {
            return Err(invalid());
        }
        budget = budget
            .checked_sub(frame.len() + bytes.len())
            .ok_or_else(invalid)?;
        input.write_all(&bytes)?;
        input.write_all(b"\n")?;
    }
    Err(invalid())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_only_guests_cannot_request_image_blocks_or_mask_the_failure() {
        let temp = tempfile::tempdir().unwrap();
        let mut tree = Tree::empty(Store::open(&temp.path().join("db"), "agent/acme/a").unwrap());
        let output = b"{\"op\":\"image\",\"node\":true,\"block\":0,\"length\":131072}\n{}\n";
        let mut input = Vec::new();
        assert!(serve(&mut tree, &mut input, &output[..], b"{}", None).is_err());
        assert_eq!(input, b"{}\n");
    }

    #[test]
    fn native_changes_and_chunked_reads_see_edits_since_the_import() {
        use base64::Engine;
        use regional_agent::Tool;
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("artifacts");
        let store = || Store::open(&db, "agent/acme/a").unwrap();

        let mut tree = Tree::empty(store());
        tree.write_file("README.md", b"# Site\n").unwrap();
        let (base, _) = tree.finish().unwrap();
        let mut tree = Tree::open(store(), &base).unwrap();
        let big: Vec<u8> = (0..2 * regional_workspace::CHUNK + 50_000)
            .map(|i| (i % 251) as u8)
            .collect();
        tree.write_file("src/app/[slug]/page.tsx", &big).unwrap();
        tree.delete_file("README.md").unwrap();
        let (head, _) = tree.finish().unwrap();
        let mut open = |d: &str| Tree::open(store(), d);
        let mut tree = Tree::open(store(), &head).unwrap();
        let changes =
            crate::tree::native(&mut tree, &Tool::Changes { base: base.clone() }, &mut open)
                .unwrap();
        assert_eq!(changes["total"], 2);
        assert_eq!(changes["changes"][0]["path"], "README.md");
        assert_eq!(changes["changes"][0]["status"], "deleted");
        assert_eq!(changes["changes"][1]["size"], big.len());
        let mut read = Vec::new();
        loop {
            let tool = Tool::ReadBlob {
                path: "src/app/[slug]/page.tsx".into(),
                offset: read.len() as u64,
            };
            let chunk = crate::tree::native(&mut tree, &tool, &mut open).unwrap();
            if read.is_empty() {
                assert_eq!(tree.stats().bytes_read, regional_workspace::CHUNK);
            }
            assert!(chunk.to_string().len() < 32 * 1024);
            let data = chunk["data"].as_str().unwrap();
            read.extend(
                base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .unwrap(),
            );
            if chunk["eof"] == true {
                break;
            }
        }
        assert_eq!(read, big);
        let write = |offset: u64, data: &[u8], truncate: bool| Tool::WriteBlob {
            path: "notes/new.md".into(),
            offset,
            data: base64::engine::general_purpose::STANDARD.encode(data),
            truncate,
        };
        crate::tree::native(&mut tree, &write(0, b"hello ", true), &mut open).unwrap();
        let done = crate::tree::native(&mut tree, &write(6, b"world", false), &mut open).unwrap();
        assert_eq!(done["size"], 11);
        assert_eq!(tree.read_file("notes/new.md").unwrap(), b"hello world");
        crate::tree::native(&mut tree, &write(0, b"hi", true), &mut open).unwrap();
        assert_eq!(tree.read_file("notes/new.md").unwrap(), b"hi");
    }
}
