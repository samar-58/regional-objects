//! The worker and guest must agree on the manifest before boot. The eager
//! profile remains available to older supervisors and as a measurement control.
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{fs::File, io::Read, path::Path};

pub const KERNEL: &[u8] =
    include_bytes!("../../../../guest-shell/node_modules/unkernel/dist/unkernel.wasm");
pub const CORE: &str =
    include_str!("../../../../guest-shell/node_modules/unkernel/dist/_chunks/core.mjs");
const PYTHON: &str = include_str!("python-toolchain.json");
const MANIFEST: &str = include_str!("node-toolchain.json");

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
    pub python: bool,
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

pub fn load(flag: &str) -> Result<Toolchain, &'static str> {
    let python = flag.strip_prefix("--python-blocks=");
    let bundled = if python.is_some() { PYTHON } else { MANIFEST };
    let manifest: Manifest =
        serde_json::from_str(bundled).map_err(|_| "invalid bundled toolchain manifest")?;
    verify(KERNEL, &manifest.kernel_sha256)?;
    verify(CORE.as_bytes(), &manifest.core_sha256)?;
    let source = if let Some(pin) = python.or_else(|| flag.strip_prefix("--node-blocks=")) {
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
        python: python.is_some(),
        memory_mib: manifest.memory_mib,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_mode_requires_the_same_manifest() {
        assert!(load("--node-blocks=wrong").is_err());
        let pin = format!("--node-blocks={:x}", Sha256::digest(MANIFEST));
        assert!(matches!(load(&pin).unwrap().source, Source::Blocks { .. }));
        assert!(!load(&pin).unwrap().python);
        assert!(load(&pin.replace("node", "python")).is_err());
        let python = format!("--python-blocks={:x}", Sha256::digest(PYTHON));
        assert!(load(&python).unwrap().python);
        assert!(load(&python.replace("python", "node")).is_err());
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
