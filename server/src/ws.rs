use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tracing::{info, warn};
use vox_shared::{ClientMessage, ServerMessage};

use crate::limits::{AuthGuard, RateLimiter};
use crate::rooms::{RoomError, RoomManager};

const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

pub async fn run_ws_server(
    listener: TcpListener,
    rooms: RoomManager,
    advertised_udp_port: u16,
) {
    let conn_limiter = Arc::new(RateLimiter::new(Duration::from_secs(60), 20));
    let msg_limiter = Arc::new(RateLimiter::new(Duration::from_secs(10), 25));
    let auth_guard = Arc::new(AuthGuard::new(Duration::from_secs(120), 5));

    info!(
        "WebSocket control bridge listening on {}",
        listener.local_addr().unwrap()
    );

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                if !conn_limiter.check(addr.ip()) {
                    warn!("Rate-limited WS connection from {}", addr.ip());
                    drop(stream);
                    continue;
                }
                let rooms = rooms.clone();
                let msg_limiter = msg_limiter.clone();
                let auth_guard = auth_guard.clone();
                tokio::spawn(async move {
                    handle_ws_client(
                        stream,
                        addr,
                        rooms,
                        advertised_udp_port,
                        msg_limiter,
                        auth_guard,
                    )
                    .await;
                });
            }
            Err(e) => warn!("WS accept error: {e}"),
        }
    }
}

async fn handle_ws_client(
    stream: TcpStream,
    addr: SocketAddr,
    rooms: RoomManager,
    advertised_udp_port: u16,
    msg_limiter: Arc<RateLimiter>,
    auth_guard: Arc<AuthGuard>,
) {
    let ip = addr.ip();
    let _ = stream.set_nodelay(true);
    let Ok(ws_stream) = accept_async(stream).await else {
        return;
    };
    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    let (tx, mut rx) = mpsc::unbounded_channel::<ServerMessage>();
    let (ws_audio_tx, mut ws_audio_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(msg) = rx.recv() => {
                    let Ok(json) = serde_json::to_string(&msg) else {
                        continue;
                    };
                    if ws_tx.send(Message::Text(json)).await.is_err() {
                        break;
                    }
                }
                Some(bin) = ws_audio_rx.recv() => {
                    if ws_tx.send(Message::Binary(bin)).await.is_err() {
                        break;
                    }
                }
                else => break,
            }
        }
    });

    let mut active_session: Option<u64> = None;
    let audio_limiter = crate::limits::SessionPacketLimiter::new(Duration::from_secs(1), 110);

    loop {
        let incoming = tokio::time::timeout(WS_IDLE_TIMEOUT, ws_rx.next()).await;
        let text = match incoming {
            Ok(Some(Ok(Message::Text(t)))) => t,
            Ok(Some(Ok(Message::Binary(bin)))) => {
                if let Some(sid) = active_session {
                    if bin.len() >= 2 && bin.len() <= 4096 && audio_limiter.allow(sid) {
                        rooms.forward_ws_audio(sid, &bin).await;
                    }
                }
                continue;
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) => break,
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(_))) | Err(_) => break,
        };

        if !msg_limiter.check(ip) {
            let _ = tx.send(ServerMessage::Error {
                code: "rate_limited".to_string(),
                message: "Too many requests. Please slow down.".to_string(),
            });
            break;
        }

        let Ok(msg) = serde_json::from_str::<ClientMessage>(&text) else {
            let _ = tx.send(ServerMessage::Error {
                code: "invalid_message".to_string(),
                message: "Invalid request payload.".to_string(),
            });
            continue;
        };

        match msg {
            ClientMessage::CreateRoom {
                display_name,
                password,
            } => {
                if let Some(old_sid) = active_session.take() {
                    rooms.leave_session(old_sid).await;
                }
                match rooms.create_room(display_name, password, tx.clone()).await {
                    Ok(res) => {
                        active_session = Some(res.session_id);
                        rooms.set_ws_audio_tx(res.session_id, Some(ws_audio_tx.clone())).await;
                        let _ = tx.send(ServerMessage::RoomCreated {
                            room_code: res.room_code,
                            user_id: res.user_id,
                            session_id: res.session_id,
                            udp_port: advertised_udp_port,
                            room_key: res.room_key,
                            has_password: res.has_password,
                            peers: res.peers,
                        });
                    }
                    Err(err) => {
                        let _ = tx.send(ServerMessage::Error {
                            code: err.code().to_string(),
                            message: err.message().to_string(),
                        });
                    }
                }
            }
            ClientMessage::JoinRoom {
                room_code,
                display_name,
                password,
            } => {
                if auth_guard.is_blocked(ip) {
                    let _ = tx.send(ServerMessage::Error {
                        code: "temporarily_blocked".to_string(),
                        message: "Too many failed attempts. Try again later.".to_string(),
                    });
                    break;
                }
                if let Some(old_sid) = active_session.take() {
                    rooms.leave_session(old_sid).await;
                }
                match rooms
                    .join_room(room_code, display_name, password, tx.clone())
                    .await
                {
                    Ok(res) => {
                        auth_guard.clear(ip);
                        active_session = Some(res.session_id);
                        rooms.set_ws_audio_tx(res.session_id, Some(ws_audio_tx.clone())).await;
                        let _ = tx.send(ServerMessage::RoomJoined {
                            room_code: res.room_code,
                            user_id: res.user_id,
                            session_id: res.session_id,
                            udp_port: advertised_udp_port,
                            room_key: res.room_key,
                            has_password: res.has_password,
                            peers: res.peers,
                        });
                    }
                    Err(err) => {
                        if matches!(err, RoomError::InvalidPassword) {
                            auth_guard.record_failure(ip);
                        }
                        let _ = tx.send(ServerMessage::Error {
                            code: err.code().to_string(),
                            message: err.message().to_string(),
                        });
                    }
                }
            }
            ClientMessage::ReconnectRoom {
                room_code,
                session_id,
                display_name,
                muted,
            } => {
                match rooms
                    .reconnect_room(room_code, session_id, display_name, muted, tx.clone())
                    .await
                {
                    Ok(res) => {
                        active_session = Some(res.session_id);
                        rooms.set_ws_audio_tx(res.session_id, Some(ws_audio_tx.clone())).await;
                        let _ = tx.send(ServerMessage::RoomJoined {
                            room_code: res.room_code,
                            user_id: res.user_id,
                            session_id: res.session_id,
                            udp_port: advertised_udp_port,
                            room_key: res.room_key,
                            has_password: res.has_password,
                            peers: res.peers,
                        });
                    }
                    Err(err) => {
                        let _ = tx.send(ServerMessage::Error {
                            code: err.code().to_string(),
                            message: err.message().to_string(),
                        });
                    }
                }
            }
            ClientMessage::LeaveRoom => {
                if let Some(sid) = active_session.take() {
                    rooms.leave_session(sid).await;
                }
            }
            ClientMessage::SetMuted { muted } => {
                if let Some(sid) = active_session {
                    rooms.set_muted(sid, muted).await;
                }
            }
            ClientMessage::Ping => {
                let _ = tx.send(ServerMessage::Pong);
            }
        }
    }

    if let Some(sid) = active_session.take() {
        rooms.detach_session(sid).await;
        let rooms_gc = rooms.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(90)).await;
            if rooms_gc.is_session_detached(sid).await {
                rooms_gc.leave_session(sid).await;
            }
        });
    }
    drop(tx);
    let _ = writer_task.await;
}
