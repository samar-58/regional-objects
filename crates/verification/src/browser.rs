//! A dedicated verifier can capture a static tree with its read-only guest
//! harness. Refuse pre-existing evidence, including directories and symlinks.
use super::{Error, Plan};
use regional_workspace::Tree;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const KIND: &str = "chromium-v1";
const OUTPUT: &str = ".regional-preview";
const WIDTHS: [u32; 3] = [375, 768, 1280];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preview {
    pub build_id: String,
    directory: String,
    path: String,
}

impl Preview {
    pub(super) fn plan(
        self,
        tree: &mut Tree,
        id: &str,
        head: &str,
    ) -> Result<Plan<'static>, Error> {
        // All arguments have a closed ASCII grammar. No caller shell fragments.
        if !matches!(
            self.directory.as_str(),
            "dist" | "out" | "build" | "public" | "."
        ) || !self.path.starts_with('/')
            || self.path.starts_with("//")
            || self.path.len() > 180
            || !self
                .path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._~-/%?#=&".contains(&b))
            || id.is_empty()
            || id.len() > 64
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            || head.len() != 64
            || !head.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(Error::Invalid("invalid preview request"));
        }
        let (fork_root, reserved) = if self.directory == "." {
            (head.to_owned(), OUTPUT.to_owned())
        } else {
            let digest = tree
                .directory_digest(&self.directory)
                .map_err(|e| match e {
                    "ENOENT" | "ENOTDIR" => Error::Invalid("missing static output directory"),
                    _ => Error::Workspace(e),
                })?;
            (digest, format!("{}/{OUTPUT}", self.directory))
        };
        match tree.file_info(&reserved) {
            Err("ENOENT") => (),
            Ok(_) | Err("EISDIR") => {
                return Err(Error::Unsupported("reserved preview output already exists"))
            }
            Err(e) => return Err(Error::Workspace(e)),
        }
        Ok(Plan {
            command: format!(
                "exec /opt/tool/bin/preview '.' '{}' '{id}' '{head}'",
                self.path
            ),
            fork_root,
            mount: None,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Captures {
    run_id: String,
    head: String,
    pages: [Page; 3],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Page {
    width: u32,
    title: String,
    overflow: u32,
    clipped: Vec<String>,
    errors: Vec<String>,
    image: String,
    sha256: String,
}

impl Captures {
    pub fn passed(&self) -> bool {
        self.pages
            .iter()
            .all(|page| page.overflow == 0 && page.clipped.is_empty() && page.errors.is_empty())
    }
}

// Re-read the pinned files before certifying a capture. An empty report, an
// interrupted write or a successful process exit alone cannot certify a page.
pub fn read(tree: &mut Tree, id: &str, head: &str) -> Option<Captures> {
    let path = format!("{OUTPUT}/report.json");
    if tree.file_info(&path).ok()?.0 > 64 * 1024 {
        return None;
    }
    let captures: Captures = serde_json::from_slice(tree.read_file(&path).ok()?).ok()?;
    if captures.run_id != id || captures.head != head {
        return None;
    }
    for (page, width) in captures.pages.iter().zip(WIDTHS) {
        if page.width != width
            || page.image != format!("{OUTPUT}/{width}.png")
            || page.errors.len() > 10
            || page.clipped.len() > 10
            || tree.file_info(&page.image).ok()?.0 > 4 << 20
        {
            return None;
        }
        let png = tree.read_file(&page.image).ok()?;
        if format!("{:x}", Sha256::digest(png)) != page.sha256 {
            return None;
        }
        let mut decoder = png::Decoder::new(std::io::Cursor::new(png));
        decoder.set_limits(png::Limits { bytes: 8 << 20 });
        let mut reader = decoder.read_info().ok()?;
        let info = reader.info();
        if info.width != width
            || info.height != 800
            || info.animation_control.is_some()
            || info.bit_depth != png::BitDepth::Eight
        {
            return None;
        }
        while reader.next_row().ok()?.is_some() {}
        reader.finish().ok()?;
    }
    Some(captures)
}
