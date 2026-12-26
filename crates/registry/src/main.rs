use regional_registry::{serve, Config, Registry};
use std::{env, path::PathBuf, process::ExitCode};

fn config() -> Result<(Config, PathBuf), String> {
    let path = |name: &str| {
        env::var_os(name)
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or_else(|| format!("{name} must be an absolute path"))
    };
    let gibibytes: u64 = env::var("REGIONAL_REGISTRY_CACHE_GIB")
        .unwrap_or_else(|_| "10".into())
        .parse()
        .ok()
        .filter(|n| (1..=1 << 20).contains(n))
        .ok_or("REGIONAL_REGISTRY_CACHE_GIB must be a positive integer")?;
    let config = Config {
        upstream: env::var("REGIONAL_REGISTRY_UPSTREAM")
            .unwrap_or_else(|_| "https://registry.npmjs.org/".into()),
        cache: path("REGIONAL_REGISTRY_CACHE")?,
        cache_bytes: gibibytes << 30,
    };
    Ok((config, path("REGIONAL_REGISTRY_SOCKET")?))
}

#[tokio::main]
async fn main() -> ExitCode {
    let run = async {
        let (config, socket) = config()?;
        let registry = Registry::new(config)?;
        let mut stop = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|e| e.to_string())?;
        tokio::select! {
            result = serve(registry, &socket) => result.map_err(|e| format!("{}: {e}", socket.display())),
            _ = stop.recv() => Ok(()),
            _ = tokio::signal::ctrl_c() => Ok(()),
        }
    };
    match run.await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
