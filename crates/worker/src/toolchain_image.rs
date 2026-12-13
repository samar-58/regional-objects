//! A shared, immutable index of the two pinned Linux images. Only the index
//! survives a call. The kernel's file cache supplies the data, and each reader
//! verifies its private copy of a block before writing it to the guest pipe.
use regional_profiles::{Deployment, Images as Manifest, Pin, Profile};
use ring::digest::{digest, Context, SHA256};
use serde::Deserialize;
use std::{
    fs::{File, Metadata},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

const BLOCK: usize = 128 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimePin {
    size: u64,
    sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestedProfile {
    name: Profile,
    directory: PathBuf,
    runtime: Option<RuntimePin>,
}

// Translate legacy settings once. All launch, routing and identity decisions
// use the same resolved deployment, regardless of configuration syntax.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileInput {
    #[serde(default, deserialize_with = "explicit_profile")]
    execution_profile: Option<RequestedProfile>,
    node_toolchain: Option<PathBuf>,
    python_toolchain: Option<PathBuf>,
    bun_toolchain: Option<PathBuf>,
}

// Only an omitted selection may default to the BusyBox guest.
fn explicit_profile<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<RequestedProfile>, D::Error> {
    RequestedProfile::deserialize(input).map(Some)
}

#[derive(Clone, Deserialize)]
#[serde(try_from = "ProfileInput")]
pub struct Selection(pub Option<Arc<Installed>>);

pub struct Installed {
    pub directory: PathBuf,
    pub deployment: Deployment,
}

impl TryFrom<ProfileInput> for Selection {
    type Error = &'static str;

    fn try_from(input: ProfileInput) -> Result<Self, Self::Error> {
        let mut requested = input.execution_profile;
        for (name, directory) in [
            (Profile::Node, input.node_toolchain),
            (Profile::Python, input.python_toolchain),
            (Profile::Bun, input.bun_toolchain),
        ] {
            if let Some(directory) = directory {
                if requested.is_some() {
                    return Err("choose one offline toolchain");
                }
                requested = Some(RequestedProfile {
                    name,
                    directory,
                    runtime: None,
                });
            }
        }
        let Some(profile) = requested else {
            return Ok(Self(None));
        };
        let runtime = profile.runtime.map(|pin| Pin {
            size: pin.size,
            sha256: pin.sha256,
        });
        let deployment = profile.name.bind(runtime)?;
        Ok(Self(Some(Arc::new(Installed {
            directory: profile.directory,
            deployment,
        }))))
    }
}

struct Index {
    meta: Metadata,
    sha256: String,
    hashes: Vec<[u8; 32]>,
}

// This is an invalidation hint only. No block, even on a cache hit, can
// reach the guest based on timestamps or inode identity alone.
#[cfg(unix)]
fn unchanged(a: &Metadata, b: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.len() == b.len()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
}

#[cfg(not(unix))]
fn unchanged(_: &Metadata, _: &Metadata) -> bool {
    false
}

fn invalid() -> io::Error {
    io::Error::other("invalid toolchain image")
}

struct Image {
    file: File,
    index: Arc<Index>,
    indexed_bytes: u64,
}

impl Image {
    fn open(
        path: &Path,
        pin: &Pin,
        cache: &mut Option<Arc<Index>>,
        expired: &dyn Fn() -> bool,
    ) -> io::Result<Self> {
        let mut options = File::options();
        options.read(true);
        #[cfg(unix)]
        {
            // A replaced path must not leave the supervisor waiting on a FIFO.
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NONBLOCK);
        }
        let mut file = options.open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() != pin.size {
            return Err(invalid());
        }
        if let Some(index) = cache
            .as_ref()
            .filter(|i| i.sha256 == pin.sha256 && unchanged(&i.meta, &meta))
        {
            return Ok(Self {
                file,
                index: index.clone(),
                indexed_bytes: 0,
            });
        }
        *cache = None;
        // Hash exactly the same bytes for the full-image and block digests.
        // Install the index only after the manifest pin has matched.
        let mut sha = Context::new(&SHA256);
        let mut hashes = Vec::new();
        let mut buffer = vec![0; BLOCK];
        let mut remaining = pin.size;
        while remaining > 0 {
            if expired() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let bytes = &mut buffer[..remaining.min(BLOCK as u64) as usize];
            file.read_exact(bytes)?;
            sha.update(bytes);
            hashes.push(hash(bytes));
            remaining -= bytes.len() as u64;
        }
        let actual: String = sha
            .finish()
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        if actual != pin.sha256 || file.metadata()?.len() != pin.size {
            return Err(invalid());
        }
        let index = Arc::new(Index {
            meta,
            hashes,
            sha256: actual,
        });
        *cache = Some(index.clone());
        Ok(Self {
            file,
            index,
            indexed_bytes: pin.size,
        })
    }

    fn read(&mut self, block: usize, bytes: &mut [u8]) -> io::Result<()> {
        let expected = self.index.hashes.get(block).ok_or_else(invalid)?;
        let offset = (block * BLOCK) as u64;
        let size = (self.index.meta.len() - offset).min(BLOCK as u64) as usize;
        if bytes.len() != size {
            return Err(invalid());
        }
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.read_exact(bytes)?;
        if &hash(bytes) != expected {
            return Err(invalid());
        }
        Ok(())
    }
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    digest(&SHA256, bytes).as_ref().try_into().unwrap()
}

#[derive(Default)]
pub struct Cache(Mutex<[Option<Arc<Index>>; 2]>);

pub struct Images {
    runtime: Image,
    debian: Image,
    buffer: Vec<u8>,
    remaining: usize,
}

impl Cache {
    pub fn open(&self, tool: &Installed, expired: &dyn Fn() -> bool) -> io::Result<Images> {
        let deployment = &tool.deployment;
        self.open_images(
            &tool.directory,
            deployment.mount.profile.filename(),
            &deployment.images,
            expired,
        )
    }

    fn open_images(
        &self,
        directory: &Path,
        filename: &str,
        pins: &Manifest,
        expired: &dyn Fn() -> bool,
    ) -> io::Result<Images> {
        let mut indices = self.0.lock().map_err(|_| invalid())?;
        Ok(Images {
            runtime: Image::open(
                &directory.join(filename),
                &pins.runtime,
                &mut indices[0],
                expired,
            )?,
            debian: Image::open(
                &directory.join("debian.erofs"),
                &pins.debian,
                &mut indices[1],
                expired,
            )?,
            buffer: vec![0; BLOCK],
            remaining: 512 * 1024 * 1024,
        })
    }
}

impl Images {
    pub fn indexed_bytes(&self) -> u64 {
        self.runtime.indexed_bytes + self.debian.indexed_bytes
    }

    pub fn reply(&mut self, msg: &serde_json::Value, input: &mut impl Write) -> io::Result<()> {
        // Preserve the original wire selector. True selects the runtime, false Debian.
        let runtime = msg["node"].as_bool().ok_or_else(invalid)?;
        let number = |key: &str| {
            usize::try_from(msg[key].as_u64().ok_or_else(invalid)?).map_err(|_| invalid())
        };
        let block = number("block")?;
        let length = number("length")?;
        let bytes = self.buffer.get_mut(..length).ok_or_else(invalid)?;
        self.remaining = self.remaining.checked_sub(length).ok_or_else(invalid)?;
        if runtime {
            &mut self.runtime
        } else {
            &mut self.debian
        }
        .read(block, bytes)?;
        input.write_all(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use regional_workspace::{Store, Tree};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::fs;

    fn fixture(dir: &Path) -> Manifest {
        let write = |name: &str, bytes: &[u8]| {
            fs::write(dir.join(name), bytes).unwrap();
            Pin {
                size: bytes.len() as u64,
                sha256: format!("{:x}", Sha256::digest(bytes)),
            }
        };
        let mut bytes = vec![42; BLOCK];
        bytes.extend_from_slice(b"tail");
        Manifest {
            runtime: write("node", &bytes),
            debian: write("debian.erofs", b"disk"),
        }
    }

    #[test]
    fn shared_indexes_have_independent_readers_and_exact_block_lengths() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let pins = fixture(dir);
        let cache = Cache::default();
        let open = || cache.open_images(dir, "node", &pins, &|| false).unwrap();
        let mut first = open();
        assert_eq!(first.indexed_bytes(), pins.runtime.size + pins.debian.size);
        let mut second = open();
        #[cfg(unix)]
        {
            assert_eq!(second.indexed_bytes(), 0);
            assert!(Arc::ptr_eq(&first.runtime.index, &second.runtime.index));
        }
        let mut bytes = Vec::new();
        let tail = json!({"node":true,"block":1,"length":4});
        first.reply(&tail, &mut bytes).unwrap();
        second
            .reply(&json!({"node":false,"block":0,"length":4}), &mut bytes)
            .unwrap();
        assert_eq!(bytes, b"taildisk");
        second.runtime.read(0, &mut second.buffer).unwrap();
        assert_eq!(second.buffer, vec![42; BLOCK]);
        for bad in [
            json!({"node":true,"block":0,"length":4}),
            json!({"node":true,"block":1,"length":BLOCK}),
            json!({"node":true,"block":0,"length":BLOCK+1}),
            json!({"node":true,"block":u64::MAX,"length":4}),
            json!({"node":true,"block":-1,"length":4}),
            json!({"node":1,"block":0,"length":4}),
            json!({"node":false,"block":0,"length":0}),
        ] {
            assert!(first.reply(&bad, &mut bytes).is_err());
        }
        first.remaining = 3;
        assert!(first.reply(&tail, &mut bytes).is_err());
        assert_eq!(bytes, b"taildisk");
    }

    #[test]
    fn cached_index_cannot_override_a_different_pin() {
        let tmp = tempfile::tempdir().unwrap();
        let mut pins = fixture(tmp.path());
        let cache = Cache::default();
        cache
            .open_images(tmp.path(), "node", &pins, &|| false)
            .unwrap();
        pins.runtime.sha256 = "0".repeat(64);
        assert!(cache
            .open_images(tmp.path(), "node", &pins, &|| false)
            .is_err());
    }

    #[test]
    fn failed_verification_never_installs_an_index_and_replacement_revalidates() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let pins = fixture(dir);
        let path = dir.join("node");
        let cache = Cache::default();
        let open = || cache.open_images(dir, "node", &pins, &|| false);
        assert!(cache.open_images(dir, "node", &pins, &|| true).is_err());
        assert!(cache.0.lock().unwrap()[0].is_none());
        let corrupt = vec![0; pins.runtime.size as usize];
        fs::write(&path, &corrupt).unwrap();
        assert!(open().is_err());
        assert!(cache.0.lock().unwrap()[0].is_none());
        fixture(dir);
        let mut old = open().unwrap();
        fs::rename(&path, dir.join("original")).unwrap();
        fs::write(&path, &corrupt).unwrap();
        assert!(open().is_err());
        let mut bytes = [0; 4];
        old.runtime.read(1, &mut bytes).unwrap();
        assert_eq!(&bytes, b"tail");
        fs::write(&path, b"short").unwrap();
        assert!(open().is_err());
        fixture(dir);
        assert!(open().unwrap().indexed_bytes() >= pins.runtime.size);
    }

    #[test]
    fn changed_block_after_open_aborts_even_if_the_guest_claims_success() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let pins = fixture(dir);
        let cache = Cache::default();
        let open = || cache.open_images(dir, "node", &pins, &|| false).unwrap();
        drop(open());
        let images = open();
        let mut file = File::options().write(true).open(dir.join("node")).unwrap();
        file.seek(SeekFrom::Start(BLOCK as u64)).unwrap();
        file.write_all(b"evil").unwrap();
        let mut tree = Tree::empty(Store::open(&dir.join("db"), "agent/acme/a").unwrap());
        let output = br#"{"op":"create","path":"/private","mode":420}
{"op":"image","node":true,"block":1,"length":4}
{"text":"","exit_code":0,"files":{}}
"#;
        let mut input = Vec::new();
        assert!(
            crate::tree::serve(&mut tree, &mut input, &output[..], b"{}", Some(images)).is_err()
        );
        assert_eq!(tree.read_file("private").unwrap(), b"");
        assert_eq!(input, b"{}\n{\"value\":2}\n");
    }
}
