use super::Error;
use regional_workspace::Tree;
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cache {
    pub(super) layer: String,
    lock_sha256: String,
    package_sha256: String,
}

impl Cache {
    pub(super) fn validate(&self) -> Result<(), &'static str> {
        for hash in [&self.layer, &self.lock_sha256, &self.package_sha256] {
            if hash.len() != 64
                || !hash
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            {
                return Err("invalid verification cache digest");
            }
        }
        Ok(())
    }

    pub(super) fn check(&self, tree: &mut Tree) -> Result<(), Error> {
        for (name, hash) in [
            ("bun.lock", &self.lock_sha256),
            ("package.json", &self.package_sha256),
        ] {
            let bytes = tree.read_file(name).map_err(|e| match e {
                "ENOENT" | "EISDIR" => {
                    Error::Unsupported("regular bun.lock and package.json required")
                }
                _ => Error::Workspace(e),
            })?;
            if format!("{:x}", Sha256::digest(bytes)) != *hash {
                return Err(Error::Unsupported(
                    "no verified cache for this manifest and lockfile",
                ));
            }
        }
        for name in ["node_modules", ".bun-cache", "bunfig.toml", ".npmrc"] {
            match tree.file_info(name) {
                Err("ENOENT") => (),
                Ok(_) | Err("EISDIR") => {
                    return Err(Error::Unsupported(
                        "install requires clean dependency and configuration paths",
                    ))
                }
                Err(e) => return Err(Error::Workspace(e)),
            }
        }
        Ok(())
    }
}

// The install runs first in the same offline guest. Never evaluate any of the
// caller's command if the pinned dependency install fails.
pub(super) const INSTALL: &str = "/opt/tool/bin/bun install --frozen-lockfile --ignore-scripts --backend=copyfile --cache-dir /work/.bun-cache --registry=http://127.0.0.1:1 --silent || exit $?\n";
