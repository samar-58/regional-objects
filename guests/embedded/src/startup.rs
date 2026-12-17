//! Keep the extension order identical at snapshot creation and runtime.
use deno_core::Extension;
use std::sync::Arc;

// Toolchain verification checks the same SDK source that the build parses.
#[allow(dead_code)]
pub const CORE: &str =
    include_str!("../../../guest-shell/node_modules/unkernel/dist/_chunks/core.mjs");

pub fn extensions() -> Vec<Extension> {
    vec![
        deno_webidl::deno_webidl::init(),
        deno_web::deno_web::init(
            Arc::new(deno_web::BlobStore::default()),
            None,
            Default::default(),
            Default::default(),
        ),
    ]
}
