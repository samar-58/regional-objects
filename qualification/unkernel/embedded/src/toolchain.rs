//! The worker and guest must agree on the manifest before boot. The eager
//! profile remains available to older supervisors and as a measurement control.
use crate::profile::Profile;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{fs::File, io::Read, path::Path};

pub const KERNEL: &[u8] =
    include_bytes!("../../../../guest-shell/node_modules/unkernel/dist/unkernel.wasm");
pub const CORE: &str =
    include_str!("../../../../guest-shell/node_modules/unkernel/dist/_chunks/core.mjs");

#[derive(Deserialize)]
struct Image {
    size: u64,
    sha256: String,
}

#[derive(Deserialize)]
struct Manifest {
    kernel_sha256: String,
    core_sha256: String,
    #[serde(alias = "node")]
    runtime: Image,
    debian: Image,
    memory_mib: u32,
}

pub struct Toolchain {
    pub source: Source,
    pub profile: Profile,
    pub memory_mib: u32,
}

pub enum Source {
    Eager { node: Vec<u8>, debian: Vec<u8> },
    Blocks { runtime: u64, debian: u64 },
}

fn verify(bytes: &[u8], expected: &str) -> Result<(), &'static str> {
    if format!("{:x}", Sha256::digest(bytes)) != expected {
        return Err("toolchain digest mismatch");
    }
    Ok(())
}

impl Image {
    fn read(&self, path: &Path) -> Result<Vec<u8>, &'static str> {
        let file = File::open(path).map_err(|_| "missing toolchain image")?;
        let meta = file.metadata().map_err(|_| "missing toolchain metadata")?;
        if !meta.is_file() || meta.len() != self.size {
            return Err("invalid toolchain image size");
        }
        let mut bytes = Vec::with_capacity(self.size as usize + 1);
        file.take(self.size + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "failed to read toolchain image")?;
        verify(&bytes, &self.sha256)?;
        Ok(bytes)
    }
}

pub fn block_profile(flag: &str) -> Option<Profile> {
    let name = flag
        .split_once('=')?
        .0
        .strip_prefix("--")?
        .strip_suffix("-blocks")?;
    [Profile::Node, Profile::Python, Profile::Bun]
        .into_iter()
        .find(|profile| profile.name() == name)
}

pub fn load(flag: &str) -> Result<Toolchain, &'static str> {
    let blocks = block_profile(flag);
    let profile = blocks.unwrap_or(Profile::Node);
    let bundled = profile.manifest();
    let manifest: Manifest =
        serde_json::from_str(bundled).map_err(|_| "invalid bundled toolchain manifest")?;
    verify(KERNEL, &manifest.kernel_sha256)?;
    verify(CORE.as_bytes(), &manifest.core_sha256)?;
    let source = if blocks.is_some() {
        let (_, pin) = flag.split_once('=').ok_or("missing manifest digest")?;
        verify(bundled.as_bytes(), pin)?;
        Source::Blocks {
            runtime: manifest.runtime.size,
            debian: manifest.debian.size,
        }
    } else {
        let directory = Path::new(
            flag.strip_prefix("--node-toolchain=")
                .ok_or("invalid profile")?,
        );
        if !directory.is_absolute() {
            return Err("Node requires an absolute toolchain path");
        }
        Source::Eager {
            node: manifest.runtime.read(&directory.join("node"))?,
            debian: manifest.debian.read(&directory.join("debian.erofs"))?,
        }
    };
    Ok(Toolchain {
        source,
        profile,
        memory_mib: manifest.memory_mib,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_mode_requires_the_same_manifest() {
        let profiles = [Profile::Node, Profile::Python, Profile::Bun];
        for profile in profiles {
            for pin in profiles {
                let flag = format!(
                    "--{}-blocks={:x}",
                    profile.name(),
                    Sha256::digest(pin.manifest())
                );
                if profile == pin {
                    let loaded = load(&flag).unwrap();
                    assert!(loaded.profile == profile);
                    assert!(matches!(loaded.source, Source::Blocks { .. }));
                } else {
                    assert!(load(&flag).is_err());
                }
            }
        }
        assert!(load("--unknown-blocks=wrong").is_err());
    }

    #[test]
    fn pinned_sdk_and_kernel_match_the_bundled_bytes() {
        let manifest: Manifest = serde_json::from_str(include_str!("node-toolchain.json")).unwrap();
        verify(KERNEL, &manifest.kernel_sha256).unwrap();
        verify(CORE.as_bytes(), &manifest.core_sha256).unwrap();
    }

    #[test]
    fn image_requires_both_size_and_digest() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/node-toolchain.json");
        let bytes = include_bytes!("node-toolchain.json");
        let mut image = Image {
            size: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        };
        assert_eq!(image.read(&path).unwrap(), bytes);
        image.size -= 1;
        assert_eq!(
            image.read(&path).unwrap_err(),
            "invalid toolchain image size"
        );
        image.size += 1;
        image.sha256 = "0".repeat(64);
        assert_eq!(image.read(&path).unwrap_err(), "toolchain digest mismatch");
    }
}
