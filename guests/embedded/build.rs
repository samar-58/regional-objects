#[cfg(feature = "startup-snapshot")]
#[path = "src/startup.rs"]
mod startup;

#[cfg(feature = "startup-snapshot")]
fn main() {
    use deno_core::snapshot::{CreateSnapshotOptions, create_snapshot};
    use std::{env, fs, path::PathBuf};

    assert_eq!(
        env::var("HOST"),
        env::var("TARGET"),
        "V8 snapshots require a native build. Use --no-default-features when cross-compiling."
    );
    println!(
        "cargo:rerun-if-changed=../../guest-shell/node_modules/unkernel/dist/_chunks/core.mjs"
    );
    println!("cargo:rerun-if-changed=src/web.js");
    println!("cargo:rerun-if-changed=src/startup.rs");
    let snapshot = create_snapshot(
        CreateSnapshotOptions {
            cargo_manifest_dir: env!("CARGO_MANIFEST_DIR"),
            startup_snapshot: None,
            skip_op_registration: false,
            extensions: startup::extensions(),
            extension_transpiler: None,
            with_runtime_cb: Some(Box::new(|js| {
                js.execute_script("web.js", include_str!("src/web.js"))
                    .expect("initialize static web globals");
                let sdk = deno_core::ModuleSpecifier::parse("file:///guest/core.mjs").unwrap();
                // Only parse and link. SDK evaluation reads the current time origin.
                deno_core::futures::executor::block_on(
                    js.load_side_es_module_from_code(&sdk, startup::CORE),
                )
                .expect("compile SDK");
            })),
        },
        None,
    )
    .expect("create guest snapshot");
    for path in snapshot.files_loaded_during_snapshot {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    fs::write(out.join("startup.bin"), snapshot.output).expect("write guest snapshot");
}

#[cfg(not(feature = "startup-snapshot"))]
fn main() {}
