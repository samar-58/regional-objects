//! Trusted startup only. The worker fingerprints the executable, including
//! this manifest. Never reopen an image or expose its host path to JavaScript.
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
    node: Image,
    debian: Image,
    memory_mib: u32,
}

pub struct Toolchain {
    pub node: Vec<u8>,
    pub debian: Vec<u8>,
    pub memory_mib: u32,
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

pub fn load(directory: &Path) -> Result<Toolchain, &'static str> {
    let manifest: Manifest = serde_json::from_str(include_str!("node-toolchain.json"))
        .map_err(|_| "invalid bundled toolchain manifest")?;
    verify(KERNEL, &manifest.kernel_sha256)?;
    verify(CORE.as_bytes(), &manifest.core_sha256)?;
    Ok(Toolchain {
        node: manifest.node.read(&directory.join("node"))?,
        debian: manifest.debian.read(&directory.join("debian.erofs"))?,
        memory_mib: manifest.memory_mib,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
