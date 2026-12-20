mod audio;
mod debug_ui;
mod network;
mod settings;
mod ui;
mod update;

use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};

use crate::audio::engine::AudioSharedState;
use crate::network::{ActiveConnection, UiEvent};
use crate::settings::resolve_server_addr;

#[derive(Debug, Parser)]
#[command(name = "vox-client", about = "VOX cross-platform desktop voice client")]
struct Args {
    /// Run in headless CLI mode instead of opening the desktop UI.
    #[arg(long)]
    cli: bool,

    /// Optional invite link (e.g. `vox://A7K92P`) to pre-fill the room code on startup.
    #[arg(value_name = "INVITE")]
    invite: Option<String>,

    #[command(subcommand)]
    command: Option<CliCommand>,
}

#[derive(Debug, Subcommand)]
enum CliCommand {
    Create {
        #[arg(long)]
        server: Option<String>,
        #[arg(long, default_value = "Guest")]
        name: String,
        #[arg(long)]
        password: Option<String>,
    },
    Join {
        #[arg(long)]
        server: Option<String>,
        #[arg(long, default_value = "Guest")]
        name: String,
        #[arg(long)]
        code: String,
        #[arg(long)]
        password: Option<String>,
    },
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "vox_client=info".into()),
        )
        .init();

    let args = Args::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    if args.cli || args.command.is_some() {
        return run_cli(rt, args.command);
    }

    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([380.0, 520.0])
            .with_min_inner_size([340.0, 440.0])
            .with_title("VOX"),
        ..Default::default()
    };

    let initial_invite = args.invite.as_deref().and_then(parse_invite_code);

    eframe::run_native(
        "VOX",
        options,
        Box::new(move |_cc| Ok(Box::new(ui::VoxApp::new(rt, initial_invite)))),
    )
    .map_err(|e| anyhow::anyhow!("UI error: {e}"))?;

    Ok(())
}

fn parse_invite_code(raw: &str) -> Option<String> {
    let trimmed = raw
        .trim()
        .strip_prefix("vox://")
        .or_else(|| raw.trim().strip_prefix("VOX://"))
        .unwrap_or_else(|| raw.trim())
        .trim_matches('/');
    if trimmed.len() == 6 && trimmed.bytes().all(|b| b.is_ascii_alphanumeric()) {
        Some(trimmed.to_uppercase())
    } else {
        None
    }
}

fn run_cli(rt: tokio::runtime::Runtime, command: Option<CliCommand>) -> Result<()> {
    let audio = Arc::new(AudioSharedState::new(1.0));
    let conn = match command {
        Some(CliCommand::Create {
            server,
            name,
            password,
        }) => ActiveConnection::connect_create(
            &rt,
            server.unwrap_or_else(resolve_server_addr),
            name,
            password,
            audio,
        ),
        Some(CliCommand::Join {
            server,
            name,
            code,
            password,
        }) => ActiveConnection::connect_join(
            &rt,
            server.unwrap_or_else(resolve_server_addr),
            code,
            name,
            password,
            audio,
        ),
        None => anyhow::bail!("Use `create` or `join` subcommand with --cli"),
    };

    println!("Connected. Press Ctrl+C to leave the room.");
    loop {
        match conn.event_rx.recv() {
            Ok(UiEvent::Joined {
                room_code, peers, ..
            }) => {
                println!("Room: {room_code} | Peers: {}", peers.len());
                for p in peers {
                    println!("  - {} (id={})", p.display_name, p.user_id);
                }
            }
            Ok(UiEvent::Reconnecting) => println!("... reconnecting (room preserved)"),
            Ok(UiEvent::Reconnected { peers }) => {
                println!("* reconnected ({} peers in room)", peers.len());
            }
            Ok(UiEvent::PeerJoined(p)) => println!("+ {} joined", p.display_name),
            Ok(UiEvent::PeerLeft(uid)) => println!("- user {uid} left"),
            Ok(UiEvent::PeerMuted { user_id, muted }) => {
                println!("* user {user_id} muted={muted}");
            }
            Ok(UiEvent::PingUpdated(_)) => {}
            Ok(UiEvent::TransportMode(mode)) => println!("* transport: {mode}"),
            Ok(UiEvent::RoomClosed(reason)) => {
                println!("Room closed: {reason}");
                break;
            }
            Ok(UiEvent::Disconnected(reason)) | Ok(UiEvent::Error(reason)) => {
                println!("Disconnected: {reason}");
                break;
            }
            Err(_) => break,
        }
    }
    Ok(())
}
