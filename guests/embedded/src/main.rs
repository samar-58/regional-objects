//! One request per process. No Deno CLI, Node runtime, filesystem loader or network ops.
mod isolation;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
mod linux;
mod startup;
mod toolchain;
use deno_core::{JsRuntime, ModuleSpecifier, OpState, RuntimeOptions, StaticModuleLoader, op2, v8};
use std::{
    io::{BufRead, Read, Write},
    process::ExitCode,
    rc::Rc,
    time::Instant,
};

#[op2]
fn op_kernel<'s, 'i>(scope: &mut v8::PinScope<'s, 'i>) -> Option<v8::Local<'s, v8::Value>> {
    // Hand the embedded bytes straight to V8. No intermediate JS buffer.
    v8::WasmModuleObject::compile(scope, toolchain::KERNEL).map(Into::into)
}

#[op2]
#[serde]
fn op_toolchain_profile(
    state: &OpState,
) -> Option<(u32, u32, regional_profiles::Mount, Option<[u64; 2]>)> {
    state.try_borrow::<toolchain::Toolchain>().map(|t| {
        (
            t.memory_mib,
            state.borrow::<Instant>().elapsed().as_millis() as u32,
            t.mount.clone(),
            match t.source {
                toolchain::Source::Blocks { runtime, debian } => Some([runtime, debian]),
                toolchain::Source::Eager { .. } => None,
            },
        )
    })
}

#[op2]
#[buffer]
fn op_node_image(state: &mut OpState, runtime: bool) -> Vec<u8> {
    let t = state.borrow_mut::<toolchain::Toolchain>();
    match &mut t.source {
        toolchain::Source::Eager { node, debian } => {
            std::mem::take(if runtime { node } else { debian })
        }
        toolchain::Source::Blocks { .. } => Vec::new(),
    }
}

// The supervisor checks the requested length against the pinned image,
// including the last partial block. No filenames or file descriptors cross.
#[op2(fast)]
fn op_image_block(state: &OpState, runtime: bool, block: u32, #[buffer] bytes: &mut [u8]) -> bool {
    if !matches!(
        state
            .try_borrow::<toolchain::Toolchain>()
            .map(|t| &t.source),
        Some(toolchain::Source::Blocks { .. })
    ) || bytes.is_empty()
        || bytes.len() > 128 * 1024
    {
        return false;
    }
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        r#"{{"op":"image","node":{runtime},"block":{block},"length":{}}}"#,
        bytes.len()
    )
    .and_then(|_| out.flush())
    .and_then(|_| std::io::stdin().lock().read_exact(bytes))
    .is_ok()
}

fn read_request(tree: bool) -> std::io::Result<Vec<u8>> {
    let mut request = Vec::new();
    let mut input = std::io::stdin().lock().take(2 * 1024 * 1024 + 1);
    if tree {
        input.read_until(b'\n', &mut request)?;
    } else {
        input.read_to_end(&mut request)?;
    }
    Ok(request)
}

// A prebooted child has no workspace access until the supervisor sends
// its one request. Normal launches still read stdin before loading JS.
enum Input {
    Received(Vec<u8>),
    Preboot { tree: bool },
}

#[op2]
#[buffer]
fn op_request(state: &mut OpState) -> Result<Vec<u8>, std::io::Error> {
    match state.take::<Input>() {
        Input::Received(bytes) => Ok(bytes),
        Input::Preboot { tree } => {
            let mut out = std::io::stdout().lock();
            out.write_all(b"{\"ready\":true}\n")?;
            out.flush()?;
            drop(out);
            let request = read_request(tree)?;
            *state.borrow_mut::<bool>() = tree;
            Ok(request)
        }
    }
}

#[op2]
#[serde]
fn op_args(state: &mut OpState) -> Vec<String> {
    state.take::<Vec<String>>()
}

// In tree mode stdin stays open for one bounded reply per filesystem call.
#[op2]
#[string]
fn op_workspace(state: &mut OpState, #[string] request: String) -> String {
    let fail = r#"{"error":"EIO"}"#;
    if !*state.borrow::<bool>() || request.len() > 512 * 1024 || request.contains('\n') {
        return fail.into();
    }
    let mut stdout = std::io::stdout().lock();
    if writeln!(stdout, "{request}")
        .and_then(|_| stdout.flush())
        .is_err()
    {
        return fail.into();
    }
    let mut line = String::new();
    if std::io::stdin()
        .lock()
        .take(2 * 1024 * 1024 + 1)
        .read_line(&mut line)
        .is_err()
        || !line.ends_with('\n')
    {
        return fail.into();
    }
    line
}

#[op2(fast)]
fn op_entropy(#[buffer] bytes: &mut [u8]) -> bool {
    bytes.len() <= 65536 && getrandom::fill(bytes).is_ok()
}

#[op2(fast)]
fn op_result(state: &mut OpState, code: u32, #[string] line: String) {
    state.put((code, line));
}

deno_core::extension!(
    guest,
    ops = [
        op_kernel,
        op_toolchain_profile,
        op_node_image,
        op_image_block,
        op_request,
        op_args,
        op_entropy,
        op_result,
        op_workspace
    ]
);

fn guest_runtime(main: &ModuleSpecifier) -> Result<JsRuntime, Box<dyn std::error::Error>> {
    let loader = StaticModuleLoader::new([
        (main.clone(), include_str!("main.mjs")),
        (main.join("tree.mjs")?, include_str!("tree.mjs")),
        (main.join("sdk.mjs")?, include_str!("sdk.mjs")),
        (
            main.join("runtime-mount.mjs")?,
            include_str!("runtime-mount.mjs"),
        ),
        #[cfg(not(feature = "startup-snapshot"))]
        (main.join("core.mjs")?, startup::CORE),
        (
            main.join("protocol.mjs")?,
            include_str!("../../../guest-shell/src/protocol.mjs"),
        ),
        (
            main.join("limited-fs.mjs")?,
            include_str!("../../../guest-shell/src/limited-fs.mjs"),
        ),
        (
            main.join("runner.mjs")?,
            include_str!("../../../guest-shell/src/runner.mjs"),
        ),
    ]);
    let mut extensions = startup::extensions();
    extensions.push(guest::init());
    Ok(JsRuntime::new(RuntimeOptions {
        // The supervisor also bounds CPU time and can kill the process.
        create_params: Some(v8::CreateParams::default().heap_limits(0, 128 << 20)),
        module_loader: Some(Rc::new(loader)),
        extensions,
        #[cfg(feature = "startup-snapshot")]
        startup_snapshot: Some(include_bytes!(concat!(env!("OUT_DIR"), "/startup.bin"))),
        ..Default::default()
    }))
}

const BASELINE_FLAG: &str = "--wasm-baseline-only";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<ExitCode, Box<dyn std::error::Error>> {
    let start = Instant::now();
    // Set process-wide V8 flags before creating the single isolate. This
    // controls Wasm compilation independently of Unkernel's arm64 translator.
    let mut args: Vec<_> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == BASELINE_FLAG) {
        args.retain(|arg| arg != BASELINE_FLAG);
        v8::V8::set_flags_from_string("--liftoff-only --max-semi-space-size=1 --optimize-for-size");
    }
    let main = ModuleSpecifier::parse("file:///guest/main.mjs")?;
    let mut js = guest_runtime(&main)?;
    let preboot = args.iter().any(|arg| arg == "--preboot");
    if let Some(i) = args.iter().position(|arg| {
        arg.starts_with("--node-toolchain=")
            || regional_profiles::Profile::block_profile(arg).is_some()
    }) {
        if preboot {
            eprintln!("preboot requires BusyBox");
            return Ok(ExitCode::from(2));
        }
        let flag = args.remove(i);
        if !args.iter().any(|arg| arg == "--tree") {
            eprintln!("offline toolchains require --tree");
            return Ok(ExitCode::from(2));
        }
        match toolchain::load(&flag) {
            Ok(images) => js.op_state().borrow_mut().put(images),
            Err(message) => {
                eprintln!("{message}");
                return Ok(ExitCode::from(2));
            }
        }
    }
    if args.iter().any(|arg| arg == "--macos-sandbox") {
        isolation::enter()?;
        args.retain(|arg| arg != "--macos-sandbox");
    }
    // A hosted build must install the filter even without a delegated cgroup.
    if cfg!(feature = "require-linux-sandbox") || args.iter().any(|arg| arg == "--linux-sandbox") {
        isolation::enter_linux()?;
        args.retain(|arg| arg != "--linux-sandbox");
    }
    let tree = args.first().is_some_and(|arg| arg == "--tree");
    let input = if preboot {
        Input::Preboot { tree }
    } else {
        Input::Received(read_request(tree)?)
    };
    js.op_state().borrow_mut().put(args);
    js.op_state().borrow_mut().put(start);
    js.op_state().borrow_mut().put(tree && !preboot);
    js.op_state().borrow_mut().put(input);
    bootstrap(&mut js)?;
    let id = js.load_main_es_module(&main).await?;
    let pending = js.mod_evaluate(id);
    js.run_event_loop(Default::default()).await?;
    pending.await?;
    let (code, line) = js
        .op_state()
        .borrow_mut()
        .try_take::<(u32, String)>()
        .ok_or("guest returned no result")?;
    if code == 0 {
        println!("{line}");
    } else {
        eprintln!("{line}");
    }
    Ok(ExitCode::from(code as u8))
}

fn bootstrap(js: &mut JsRuntime) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(not(feature = "startup-snapshot"))]
    js.execute_script("web.js", include_str!("web.js"))?;
    js.execute_script("bootstrap.js", include_str!("bootstrap.js"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn each_runtime_bootstraps_its_own_clock_and_entropy() {
        const EMPTY: &str = r#"
            if (globalThis.performance?.timeOrigin !== undefined || globalThis.crypto !== undefined)
                throw Error("runtime state present before bootstrap");
        "#;
        const CHECK: &str = r#"
            if (!Number.isFinite(performance.timeOrigin) ||
                Math.abs(performance.timeOrigin + performance.now() - Date.now()) > 1000)
                throw Error("invalid time origin");
            crypto.getRandomValues(new Uint8Array(32)).toString()
        "#;
        let main = ModuleSpecifier::parse("file:///guest/main.mjs").unwrap();
        let mut previous = None;
        for _ in 0..2 {
            let mut js = guest_runtime(&main).unwrap();
            let state = js.op_state();
            assert!(!state.borrow().has::<Input>());
            assert!(!state.borrow().has::<toolchain::Toolchain>());
            js.execute_script("check-empty.js", EMPTY).unwrap();
            bootstrap(&mut js).unwrap();
            let value = js.execute_script("check-runtime.js", CHECK).unwrap();
            deno_core::scope!(scope, js);
            let bytes = v8::Local::new(scope, value).to_rust_string_lossy(scope);
            assert_ne!(previous.as_ref(), Some(&bytes));
            previous = Some(bytes);
        }
    }
}
