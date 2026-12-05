use std::env;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use regional_replica::{server, SqliteReplica};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db_path =
        PathBuf::from(env::var_os("REPLICA_DB").unwrap_or_else(|| "replica.sqlite".into()));
    let bind_addr: SocketAddr = env::var("REPLICA_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8081".into())
        .parse()?;
    let token = env::var("REPLICA_TOKEN")
        .map_err(|_| io::Error::other("missing required REPLICA_TOKEN"))?;
    if token.is_empty() {
        return Err(io::Error::other("REPLICA_TOKEN must not be empty").into());
    }

    let replica = tokio::task::spawn_blocking(move || SqliteReplica::open(&db_path)).await??;
    let replica = Arc::new(replica);
    let listener = TcpListener::bind(bind_addr).await?;
    server::serve(listener, replica, &token, server::shutdown_signal()).await?;
    Ok(())
}
