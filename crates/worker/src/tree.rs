//! Host operations for the private, content-addressed workspace. Only this
//! worker can select the artifact namespace and publish a proposed root.
use super::{event_id, guest, DriverRuntime, Object, Receipt, Result};
use regional_agent::Tool;
use regional_runtime::ObjectKey;
use regional_workspace::{Store, Tree};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    path::Path,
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
    let path = config
        .database()
        .ok_or("embedded_v8 and workspace_db required")?;
    check_source(path, source)?;
    let (digest, stats) = Store::open_layers(path, tenant)?.import(source)?;
    println!("{}", json!({"digest":digest,"artifacts":stats}));
    Ok(())
}

pub(super) fn import(object: &mut Object, config: &guest::Config, args: &[String]) -> Result<()> {
    let key = ObjectKey::parse(&object.key).map_err(|e| e.to_string())?;
    if key.kind() != "agent" || !config.tenants.contains(key.tenant()) {
        return Err("workspace import requires a guest grant for this agent".into());
    }
    let path = config
        .database()
        .ok_or("embedded_v8 and workspace_db required")?;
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
        check_source(path, source)?;
        let mut layers = Vec::new();
        for flag in flags.chunks(3) {
            match flag {
                [op, name, digest] if op == "--layer" => {
                    layers.push((name.as_str(), digest.as_str()))
                }
                _ => return Err("expected --layer NAME DIGEST after source directory".into()),
            }
        }
        Store::open(path, &object.key)?.import_with_layers(source, &layers)?
    } else {
        let mut tree = Tree::empty(Store::open(path, &object.key)?);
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
        Tool::ImportArchive { url, sha } => {
            let archive = download(url)?;
            let out = crate::archive::import(tree, &archive[..])?;
            if out.commit.as_deref().is_some_and(|c| c != sha) {
                return Err("archive_commit_mismatch");
            }
            json!({"ok":true,"files":out.files,"bytes":out.bytes,"skipped":out.skipped,
                   "skipped_count":out.skipped_count,"commit":sha})
        }
        Tool::Changes { base } => {
            let mut old = open(base)?;
            let mut changes = match tree.diff(&mut old, 5000) {
                Ok(changes) => changes,
                Err("EFBIG") => return Ok(json!({"ok":false,"error":"too_many_changes"})),
                Err(e) => return Err(e),
            };
            let total = changes.len();
            loop {
                let result = json!({"ok":true,"changes":changes,"total":total});
                if result.to_string().len() <= 30 * 1024 {
                    break result;
                }
                changes.truncate(changes.len() * 3 / 4);
            }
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
            let data = tree.read_file(path)?;
            let start = (*offset as usize).min(data.len());
            let end = (start + BLOB_CHUNK).min(data.len());
            json!({"ok":true,"size":data.len(),"offset":start,"eof":end == data.len(),
                   "data":base64::engine::general_purpose::STANDARD.encode(&data[start..end])})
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
            let data = tree.read_file(path)?;
            if data.len() > 4096 {
                return Err("file_too_large");
            }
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

// Only GitHub's signed archive host is reachable, with no redirects, so a
// submitted URL cannot reach internal services.
fn download(url: &str) -> regional_workspace::Result<Vec<u8>> {
    let parsed = reqwest::Url::parse(url).map_err(|_| "invalid_archive_url")?;
    if parsed.scheme() != "https"
        || parsed.host_str() != Some("codeload.github.com")
        || parsed.port().is_some()
        || !parsed.username().is_empty()
    {
        return Err("invalid_archive_url");
    }
    let client = reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(120))
        .user_agent("regional-worker")
        .build()
        .map_err(|_| "archive_download_failed")?;
    let response = client
        .get(parsed)
        .send()
        .map_err(|_| "archive_download_failed")?;
    if !response.status().is_success() {
        return Err("archive_download_failed");
    }
    let mut body = Vec::new();
    response
        .take(crate::archive::MAX_COMPRESSED + 1)
        .read_to_end(&mut body)
        .map_err(|_| "archive_download_failed")?;
    if body.len() as u64 > crate::archive::MAX_COMPRESSED {
        return Err("archive_too_large");
    }
    Ok(body)
}

fn invalid() -> std::io::Error {
    std::io::ErrorKind::InvalidData.into()
}

/// A child sees only a line-delimited exchange of filesystem operations and
/// the final shell result. The supervisor can kill a stalled child at any time.
pub(super) fn serve(
    tree: &mut Tree,
    mut input: impl Write,
    output: impl Read,
    request: &[u8],
) -> std::io::Result<Vec<u8>> {
    input.write_all(request)?;
    input.write_all(b"\n")?;
    let mut output = BufReader::new(output);
    let mut budget = 256 * 1024 * 1024usize;
    let mut frame = Vec::new();
    let mut storage_failed = false;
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
        if msg.get("op").is_none() {
            if storage_failed || !output.fill_buf()?.is_empty() {
                return Err(invalid());
            }
            return Ok(frame);
        }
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
