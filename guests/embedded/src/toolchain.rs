//! The worker and guest must agree on the manifest before boot. The eager
//! profile remains available to older supervisors and as a measurement control.
use regional_profiles::{Deployment, Mount, Pin, Profile};
use sha2::{Digest, Sha256};
use std::{fs::File, io::Read, path::Path};

pub const KERNEL: &[u8] =
    include_bytes!("../../../guest-shell/node_modules/unkernel/dist/unkernel.wasm");
pub const CORE: &str =
    include_str!("../../../guest-shell/node_modules/unkernel/dist/_chunks/core.mjs");

pub struct Toolchain {
    pub source: Source,
    pub mount: Mount,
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

fn read_image(pin: &Pin, path: &Path) -> Result<Vec<u8>, &'static str> {
    let file = File::open(path).map_err(|_| "missing toolchain image")?;
    let meta = file.metadata().map_err(|_| "missing toolchain metadata")?;
    if !meta.is_file() || meta.len() != pin.size {
        return Err("invalid toolchain image size");
    }
    let mut bytes = Vec::with_capacity(pin.size as usize + 1);
    file.take(pin.size + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "failed to read toolchain image")?;
    verify(&bytes, &pin.sha256)?;
    Ok(bytes)
}

pub fn load(flag: &str) -> Result<Toolchain, &'static str> {
    let eager = flag.strip_prefix("--node-toolchain=");
    let deployment = if eager.is_some() {
        Profile::Node.bind(None)?
    } else {
        Deployment::from_block_flag(flag)?
    };
    verify(KERNEL, &deployment.kernel_sha256)?;
    verify(CORE.as_bytes(), &deployment.core_sha256)?;
    let images = deployment.images;
    let source = if let Some(path) = eager {
        let directory = Path::new(path);
        if !directory.is_absolute() {
            return Err("Node requires an absolute toolchain path");
        }
        Source::Eager {
            node: read_image(&images.runtime, &directory.join("node"))?,
            debian: read_image(&images.debian, &directory.join("debian.erofs"))?,
        }
    } else {
        Source::Blocks {
            runtime: images.runtime.size,
            debian: images.debian.size,
        }
    };
    Ok(Toolchain {
        source,
        mount: deployment.mount,
        memory_mib: deployment.memory_mib,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_mode_requires_matching_profiles_and_embedded_bytes() {
        for profile in Profile::ALL {
            let pin = (profile == Profile::Chromium).then(|| Pin {
                size: 2 << 20,
                sha256: "ab".repeat(32),
            });
            let deployment = profile.bind(pin).unwrap();
            let loaded = load(&deployment.block_flag()).unwrap();
            assert_eq!(loaded.mount.profile, profile);
            assert!(matches!(loaded.source, Source::Blocks { .. }));
            assert!(load(&format!("--{}-blocks=wrong", profile.name())).is_err());
        }
        assert!(load("--unknown-blocks=wrong").is_err());
    }

    #[test]
    fn image_requires_both_size_and_digest() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../profiles/node/toolchain.json");
        let bytes = include_bytes!("../../../profiles/node/toolchain.json");
        let mut image = Pin {
            size: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        };
        assert_eq!(read_image(&image, &path).unwrap(), bytes);
        image.size -= 1;
        assert_eq!(
            read_image(&image, &path).unwrap_err(),
            "invalid toolchain image size"
        );
        image.size += 1;
        image.sha256 = "0".repeat(64);
        assert_eq!(
            read_image(&image, &path).unwrap_err(),
            "toolchain digest mismatch"
        );
    }
}
