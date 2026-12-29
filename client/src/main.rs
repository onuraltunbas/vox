mod audio;
mod debug_ui;
mod network;
mod settings;
mod sys_metrics;
mod ui;
mod update;

use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};

use crate::audio::engine::{silence_platform_audio_warnings, AudioSharedState};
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
    silence_platform_audio_warnings();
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
            .with_inner_size([410.0, 620.0])
            .with_min_inner_size([360.0, 500.0])
            .with_icon(build_app_icon())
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

/// Generates a crisp 32x32 RGBA window/taskbar icon (rounded dark badge + mint "V").
fn build_app_icon() -> Arc<eframe::egui::IconData> {
    const W: usize = 32;
    const H: usize = 32;
    let mut rgba = vec![0u8; W * H * 4];

    for y in 0..H {
        for x in 0..W {
            let fx = x as f32 + 0.5;
            let fy = y as f32 + 0.5;
            // Rounded square mask (radius 7 px)
            let dx = (fx - 16.0).abs() - 9.0;
            let dy = (fy - 16.0).abs() - 9.0;
            let dist = dx.max(0.0).hypot(dy.max(0.0));
            if dist > 7.2 {
                continue;
            }
            let alpha = ((7.2 - dist).clamp(0.0, 1.0) * 255.0) as u8;

            // Diagonal "V" strokes from (8,8) -> (16,24) -> (24,8)
            let d_left = point_segment_dist(fx, fy, 8.5, 8.5, 16.0, 23.5);
            let d_right = point_segment_dist(fx, fy, 16.0, 23.5, 23.5, 8.5);
            let stroke = d_left.min(d_right);

            let (r, g, b) = if stroke <= 2.3 {
                let t = ((2.3 - stroke) / 0.9).clamp(0.0, 1.0);
                (lerp_u8(24, 92, t), lerp_u8(28, 224, t), lerp_u8(36, 152, t))
            } else {
                (20, 24, 31)
            };

            let idx = (y * W + x) * 4;
            rgba[idx] = r;
            rgba[idx + 1] = g;
            rgba[idx + 2] = b;
            rgba[idx + 3] = alpha;
        }
    }

    Arc::new(eframe::egui::IconData {
        rgba,
        width: W as u32,
        height: H as u32,
    })
}

fn point_segment_dist(px: f32, py: f32, ax: f32, ay: f32, bx: f32, by: f32) -> f32 {
    let vx = bx - ax;
    let vy = by - ay;
    let wx = px - ax;
    let wy = py - ay;
    let len_sq = vx * vx + vy * vy;
    let t = if len_sq > 0.0 {
        ((wx * vx + wy * vy) / len_sq).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let cx = ax + t * vx;
    let cy = ay + t * vy;
    (px - cx).hypot(py - cy)
}

fn lerp_u8(a: u8, b: u8, t: f32) -> u8 {
    (a as f32 + (b as f32 - a as f32) * t).round() as u8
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
