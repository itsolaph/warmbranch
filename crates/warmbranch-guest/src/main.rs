use anyhow::{Context, Result};
use tracing::info;
use tracing_subscriber::EnvFilter;
use warmbranch_guest::service::WarmBranchGuestService;
use warmbranch_proto::virtax::init::guest_server::GuestServer;
use warmbranch_proto::warmbranch::v1::agent_server::AgentServer;

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_env("WARMBRANCH_LOG").unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let socket = std::env::args()
        .skip(1)
        .next_back()
        .context("virtax init passes the guest-service Unix socket path as the last argument")?;

    if let Some(parent) = std::path::Path::new(&socket).parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    match std::fs::remove_file(&socket) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
        _ => {}
    }

    let listener = tokio::net::UnixListener::bind(&socket)
        .with_context(|| format!("failed to bind guest service socket {socket}"))?;
    info!(%socket, "warmbranch-guest listening");

    let svc = WarmBranchGuestService::new();
    tonic::transport::Server::builder()
        .add_service(GuestServer::new(svc.clone()))
        .add_service(AgentServer::new(svc))
        .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
        .await
        .context("warmbranch-guest gRPC server failed")?;

    Ok(())
}

#[cfg(not(unix))]
fn main() -> Result<()> {
    anyhow::bail!("warmbranch-guest only runs on Linux guests")
}
