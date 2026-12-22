use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::info;
use tracing_subscriber::EnvFilter;
use warmbranch_host::config::{Flags, build_runtime_config, load_file_config};
use warmbranch_host::server::{HostMetrics, HostState, serve_admin_plane, serve_data_plane};
use warmbranch_host::worker_client::HostedWorkerClient;

async fn shutdown_signal(stop: CancellationToken) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
    stop.cancel();
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_env("WARMBRANCH_LOG").unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let flags = Flags::parse_from(std::env::args().skip(1))?;
    let file_cfg = load_file_config(&flags.config)?;
    let node_name = std::env::var("VIRTAX_NODE").unwrap_or_else(|_| "unknown".to_owned());
    let admin_token = std::env::var("WARMBRANCH_ADMIN_TOKEN").ok();
    let cfg = build_runtime_config(&flags, &file_cfg, node_name, admin_token)?;

    info!(
        node = %cfg.node_name,
        data_addr = %cfg.data_addr,
        admin_addr = ?cfg.admin_addr,
        worker_socket = %cfg.worker_socket.display(),
        admin_auth_configured = cfg.admin_token.is_some(),
        "starting warmbranch-host"
    );

    let worker = Arc::new(HostedWorkerClient::connect_unix(&cfg.worker_socket));
    let data_listener = TcpListener::bind(cfg.data_addr)
        .await
        .with_context(|| format!("failed to bind data plane {}", cfg.data_addr))?;
    let admin_listener = match cfg.admin_addr {
        Some(addr) => Some(
            TcpListener::bind(addr)
                .await
                .with_context(|| format!("failed to bind admin plane {addr}"))?,
        ),
        None => None,
    };

    let state = Arc::new(HostState {
        worker,
        node_name: cfg.node_name,
        data_addr: cfg.data_addr,
        admin_token: cfg.admin_token,
        metrics: HostMetrics::default(),
    });

    let stop = CancellationToken::new();
    tokio::spawn(shutdown_signal(stop.clone()));

    let data_task = tokio::spawn(serve_data_plane(
        data_listener,
        Arc::clone(&state),
        stop.clone(),
    ));
    if let Some(admin_listener) = admin_listener {
        let admin_task = tokio::spawn(serve_admin_plane(admin_listener, state, stop));
        let (r1, r2) = tokio::join!(data_task, admin_task);
        r1??;
        r2??;
    } else {
        data_task.await??;
    }

    Ok(())
}
