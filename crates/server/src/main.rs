mod backend;
use regional_runtime::Runtime;
use regional_server::{App, Entry, Limits};
use std::{env, io, net::SocketAddr, path::PathBuf};

fn optional_setting(name: &str) -> io::Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(io::Error::other(format!("invalid {name}"))),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let limits = serde_json::from_str::<Limits>(
        &env::var("REGIONAL_LIMITS").unwrap_or_else(|_| "{}".into()),
    )?
    .validate()?;
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(limits.global_slots + 4)
        .build()?
        .block_on(run(limits))
}
fn open_runtime(limits: Limits) -> io::Result<Runtime> {
    let mut config = regional_runtime::Config::default();
    config.limits.max_inflight = limits.global_slots + 1;
    let db = PathBuf::from(env::var_os("REGIONAL_DB").unwrap_or_else(|| "authority.sqlite".into()));
    backend::open(&db, config)
}
async fn run(limits: Limits) -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = env::var("REGIONAL_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;

    let entries: Vec<Entry> = serde_json::from_str(&env::var("REGIONAL_CREDENTIALS")?)
        .map_err(|_| io::Error::other("invalid REGIONAL_CREDENTIALS JSON"))?;
    let grants = optional_setting("REGIONAL_OBJECT_GRANTS")?;
    let worker_token = optional_setting("REGIONAL_WORKER_TOKEN")?;
    let runtime = tokio::task::spawn_blocking(move || open_runtime(limits)).await??;
    let app = App::new(
        runtime,
        entries,
        limits,
        grants.as_deref(),
        worker_token.as_deref(),
    )?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    regional_server::serve(listener, app).await
}
