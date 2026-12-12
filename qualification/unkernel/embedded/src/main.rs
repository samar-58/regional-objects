//! One request per process. No Deno CLI, Node runtime, filesystem loader or network ops.
use deno_core::{JsRuntime, ModuleSpecifier, OpState, RuntimeOptions, StaticModuleLoader, op2, v8};
use std::{
    io::{BufRead, Read, Write},
    process::ExitCode,
    rc::Rc,
    sync::Arc,
};

#[op2]
fn op_kernel<'s, 'i>(scope: &mut v8::PinScope<'s, 'i>) -> Option<v8::Local<'s, v8::Value>> {
    // Hand the embedded bytes straight to V8. No intermediate JS buffer.
    v8::WasmModuleObject::compile(
        scope,
        include_bytes!("../../../../guest-shell/node_modules/unkernel/dist/unkernel.wasm"),
    )
    .map(Into::into)
}

#[op2]
#[buffer]
fn op_request(state: &mut OpState) -> Vec<u8> {
    state.take::<Vec<u8>>()
}

#[op2]
#[serde]
fn op_args() -> Vec<String> {
    std::env::args().skip(1).collect()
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
        op_request,
        op_args,
        op_entropy,
        op_result,
        op_workspace
    ]
);

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<ExitCode, Box<dyn std::error::Error>> {
    let mut request = Vec::new();
    let tree = std::env::args().nth(1).as_deref() == Some("--tree");
    let mut input = std::io::stdin().lock().take(2 * 1024 * 1024 + 1);
    if tree {
        input.read_until(b'\n', &mut request)?;
    } else {
        input.read_to_end(&mut request)?;
    }
    drop(input);
    let main = ModuleSpecifier::parse("file:///guest/main.mjs")?;
    let loader = StaticModuleLoader::new([
        (main.clone(), include_str!("main.mjs")),
        (main.join("tree.mjs")?, include_str!("tree.mjs")),
        (main.join("sdk.mjs")?, include_str!("sdk.mjs")),
        (
            main.join("core.mjs")?,
            include_str!("../../../../guest-shell/node_modules/unkernel/dist/_chunks/core.mjs"),
        ),
        (
            main.join("protocol.mjs")?,
            include_str!("../../../../guest-shell/src/protocol.mjs"),
        ),
        (
            main.join("limited-fs.mjs")?,
            include_str!("../../../../guest-shell/src/limited-fs.mjs"),
        ),
        (
            main.join("runner.mjs")?,
            include_str!("../../../../guest-shell/src/runner.mjs"),
        ),
    ]);
    let mut js = JsRuntime::new(RuntimeOptions {
        // The supervisor also bounds CPU time and can kill the process.
        create_params: Some(v8::CreateParams::default().heap_limits(0, 128 << 20)),
        module_loader: Some(Rc::new(loader)),
        extensions: vec![
            deno_webidl::deno_webidl::init(),
            deno_web::deno_web::init(
                Arc::new(deno_web::BlobStore::default()),
                None,
                Default::default(),
                Default::default(),
            ),
            guest::init(),
        ],
        ..Default::default()
    });
    js.op_state().borrow_mut().put(tree);
    js.op_state().borrow_mut().put(request);
    js.execute_script("bootstrap.js", include_str!("bootstrap.js"))?;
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
