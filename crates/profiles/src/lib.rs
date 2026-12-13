//! Trusted execution profiles shared by the supervisor and embedded guest.
//! Only deployment configuration can bind an image. The workspace wire protocol
//! accepts neither a profile selection nor a host path.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    Node,
    Python,
    Bun,
    Chromium,
}

#[derive(Clone, Deserialize)]
pub struct Pin {
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone)]
pub struct Images {
    pub runtime: Pin,
    pub debian: Pin,
}

#[derive(Deserialize)]
struct Manifest {
    kernel_sha256: String,
    core_sha256: String,
    memory_mib: u32,
    #[serde(alias = "node")]
    runtime: Option<Pin>,
    debian: Pin,
    #[serde(default)]
    index_bytes: u64,
    #[serde(default)]
    max_image_bytes: u64,
    #[serde(default)]
    entrypoints: Vec<String>,
}

#[derive(Clone, Serialize)]
pub struct Mount {
    pub profile: Profile,
    pub index_bytes: u64,
    pub entrypoints: Vec<String>,
}

#[derive(Clone)]
pub struct Deployment {
    pub mount: Mount,
    pub images: Images,
    pub memory_mib: u32,
    pub kernel_sha256: String,
    pub core_sha256: String,
    pub digest: [u8; 32],
}

impl Profile {
    pub const ALL: [Self; 4] = [Self::Node, Self::Python, Self::Bun, Self::Chromium];

    /// Leave room for staging within the 30-second supervisor deadline.
    pub fn command_seconds(self) -> u32 {
        match self {
            Self::Chromium => 25,
            _ => 20,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Python => "python",
            Self::Bun => "bun",
            Self::Chromium => "chromium",
        }
    }

    pub fn filename(self) -> &'static str {
        match self {
            Self::Python => "python.img",
            Self::Chromium => "chromium.img",
            _ => self.name(),
        }
    }

    fn manifest(self) -> &'static str {
        match self {
            Self::Node => {
                include_str!("../../../qualification/unkernel/embedded/src/node-toolchain.json")
            }
            Self::Python => {
                include_str!("../../../qualification/unkernel/embedded/src/python-toolchain.json")
            }
            Self::Bun => {
                include_str!("../../../qualification/unkernel/embedded/src/bun-toolchain.json")
            }
            Self::Chromium => {
                include_str!("../../../qualification/unkernel/embedded/src/chromium-toolchain.json")
            }
        }
    }

    pub fn bind(self, pin: Option<Pin>) -> Result<Deployment, &'static str> {
        let bundled = self.manifest();
        let manifest: Manifest =
            serde_json::from_str(bundled).map_err(|_| "invalid bundled profile")?;
        // Keep existing image identities and block flags byte-for-byte compatible.
        let mut hash = Sha256::new();
        hash.update(bundled);
        let runtime = match (manifest.runtime, pin) {
            (Some(runtime), None) => runtime,
            (Some(_), Some(_)) => return Err("cannot override a bundled runtime pin"),
            (None, None) => return Err("unsupported execution profile without a runtime pin"),
            (None, Some(pin)) => {
                if pin.size <= manifest.index_bytes
                    || pin.size > manifest.max_image_bytes
                    || pin.sha256.len() != 64
                    || !pin
                        .sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err("invalid runtime pin");
                }
                hash.update(pin.size.to_be_bytes());
                hash.update(pin.sha256.as_bytes());
                pin
            }
        };
        Ok(Deployment {
            mount: Mount {
                profile: self,
                index_bytes: if self == Self::Python {
                    64 * 1024
                } else {
                    manifest.index_bytes
                },
                entrypoints: manifest.entrypoints,
            },
            images: Images {
                runtime,
                debian: manifest.debian,
            },
            memory_mib: manifest.memory_mib,
            kernel_sha256: manifest.kernel_sha256,
            core_sha256: manifest.core_sha256,
            digest: hash.finalize().into(),
        })
    }

    pub fn block_profile(flag: &str) -> Option<Self> {
        let name = flag
            .split_once('=')?
            .0
            .strip_prefix("--")?
            .strip_suffix("-blocks")?;
        Self::ALL.into_iter().find(|profile| profile.name() == name)
    }
}

impl Deployment {
    pub fn block_flag(&self) -> String {
        let digest: String = self.digest.iter().map(|b| format!("{b:02x}")).collect();
        let mut flag = format!("--{}-blocks={digest}", self.mount.profile.name());
        if self.mount.profile == Profile::Chromium {
            let pin = &self.images.runtime;
            flag.push_str(&format!(":{}:{}", pin.size, pin.sha256));
        }
        flag
    }

    pub fn from_block_flag(flag: &str) -> Result<Self, &'static str> {
        let profile = Profile::block_profile(flag).ok_or("invalid profile")?;
        let pin = if profile == Profile::Chromium {
            let (_, suffix) = flag.split_once(':').ok_or("missing runtime pin")?;
            let (size, sha256) = suffix.split_once(':').ok_or("missing runtime pin")?;
            Some(Pin {
                size: size.parse().map_err(|_| "invalid runtime size")?,
                sha256: sha256.into(),
            })
        } else {
            None
        };
        let deployment = profile.bind(pin)?;
        if deployment.block_flag() != flag {
            return Err("toolchain digest mismatch");
        }
        Ok(deployment)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pin() -> Pin {
        Pin {
            size: 2 * 1024 * 1024,
            sha256: "ab".repeat(32),
        }
    }

    #[test]
    fn only_browser_images_take_deployment_pins() {
        for profile in Profile::ALL {
            let browser = profile == Profile::Chromium;
            assert_eq!(profile.bind(None).is_err(), browser);
            assert_eq!(profile.bind(Some(pin())).is_ok(), browser);
            let deployment = profile.bind(browser.then(pin)).unwrap();
            if !browser {
                let legacy_digest: [u8; 32] = Sha256::digest(profile.manifest()).into();
                assert_eq!(deployment.digest, legacy_digest);
            }
            let flag = deployment.block_flag();
            let decoded = Deployment::from_block_flag(&flag).unwrap();
            assert_eq!(decoded.mount.profile, profile);
            assert_eq!(decoded.digest, deployment.digest);
            for other in Profile::ALL {
                let changed = flag.replacen(profile.name(), other.name(), 1);
                assert_eq!(
                    Deployment::from_block_flag(&changed).is_ok(),
                    profile == other
                );
            }
        }
    }

    #[test]
    fn browser_digest_binds_runtime_and_size() {
        let flag = Profile::Chromium.bind(Some(pin())).unwrap().block_flag();
        for tampered in [
            flag.replace(&pin().sha256, &"cd".repeat(32)),
            flag.replace("2097152", "2097153"),
            flag.split_once(':').unwrap().0.to_string(),
        ] {
            assert!(Deployment::from_block_flag(&tampered).is_err());
        }
        for invalid in [
            Pin {
                size: 1 << 20,
                ..pin()
            },
            Pin {
                size: (512 << 20) + 1,
                ..pin()
            },
            Pin {
                sha256: "z".repeat(64),
                ..pin()
            },
            Pin {
                sha256: "a".repeat(63),
                ..pin()
            },
        ] {
            assert!(Profile::Chromium.bind(Some(invalid)).is_err());
        }
    }
}
