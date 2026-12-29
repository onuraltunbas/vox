mod bridge;
mod control;
mod limits;
mod rooms;
mod router;
mod security;
mod ws;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::Parser;
use tokio::net::{TcpListener, UdpSocket};
use tracing::info;
use vox_shared::{DEFAULT_CONTROL_PORT, DEFAULT_UDP_PORT};

use crate::rooms::RoomManager;

#[derive(Debug, Parser)]
#[command(
    name = "vox-server",
    about = "VOX 5-person low-latency SFU relay server"
)]
struct Args {
    /// TCP control bind address.
    #[arg(long, env = "VOX_CONTROL_BIND", default_value_t = SocketAddr::from(([0, 0, 0, 0], DEFAULT_CONTROL_PORT)))]
    control_bind: SocketAddr,

    /// UDP voice relay bind address.
    #[arg(long, env = "VOX_UDP_BIND", default_value_t = SocketAddr::from(([0, 0, 0, 0], DEFAULT_UDP_PORT)))]
    udp_bind: SocketAddr,

    /// UDP port advertised to clients (defaults to udp_bind port).
    #[arg(long, env = "VOX_ADVERTISED_UDP_PORT")]
    advertised_udp_port: Option<u16>,

    /// Local WebSocket bridge bind address (proxied behind Nginx TLS at /ws).
    #[arg(long, env = "VOX_WS_BIND", default_value = "127.0.0.1:40002")]
    ws_bind: SocketAddr,

    /// Path to persistent room state snapshot (preserves active rooms across restarts).
    #[arg(
        long,
        env = "VOX_STATE_FILE",
        default_value = "/var/lib/vox/rooms-state.json"
    )]
    state_file: PathBuf,
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        let mut sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        sig.recv().await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "vox_server=info".into()),
        )
        .init();

    let args = Args::parse();
    let advertised_udp_port = args
        .advertised_udp_port
        .unwrap_or_else(|| args.udp_bind.port());

    let tcp_listener = TcpListener::bind(args.control_bind).await?;
    let ws_listener = TcpListener::bind(args.ws_bind).await?;
    let udp_socket = Arc::new(UdpSocket::bind(args.udp_bind).await?);
    let rooms = RoomManager::load_or_new(Some(args.state_file));

    let router_handle = tokio::spawn(router::run_udp_router(udp_socket.clone(), rooms.clone()));
    let control_handle = tokio::spawn(control::run_control_server(
        tcp_listener,
        rooms.clone(),
        advertised_udp_port,
    ));
    let ws_handle = tokio::spawn(ws::run_ws_server(
        ws_listener,
        udp_socket,
        rooms.clone(),
        advertised_udp_port,
    ));

    tokio::select! {
        _ = shutdown_signal() => {
            info!("Shutting down VOX server (saving active rooms for seamless restart)...");
            rooms.save_snapshot().await;
        }
        _ = router_handle => {}
        _ = control_handle => {}
        _ = ws_handle => {}
    }

    Ok(())
}
