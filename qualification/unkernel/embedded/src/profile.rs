//! Compiled into both the supervisor and embedded guest. Only these profiles
//! can select a verified runtime and its corresponding read-only disk.
#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    Node,
    Python,
    Bun,
}

impl Profile {
    pub fn manifest(self) -> &'static str {
        match self {
            Self::Node => include_str!("node-toolchain.json"),
            Self::Python => include_str!("python-toolchain.json"),
            Self::Bun => include_str!("bun-toolchain.json"),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Python => "python",
            Self::Bun => "bun",
        }
    }
}
