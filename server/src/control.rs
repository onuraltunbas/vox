use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tracing::{info, warn};
use vox_shared::{read_frame, write_frame, ClientMessage, ServerMessage};

use crate::limits::{AuthGuard, RateLimiter};
use crate::rooms::{RoomError, RoomManager};

/// Idle read timeout for TCP control connections (mitigates slowloris / ghost sockets).
const CONTROL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

pub async fn run_control_server(
    listener: TcpListener,
    rooms: RoomManager,
    advertised_udp_port: u16,
) {
    let conn_limiter = Arc::new(RateLimiter::new(Duration::from_secs(60), 20));
    let msg_limiter = Arc::new(RateLimiter::new(Duration::from_secs(10), 25));
    let auth_guard = Arc::new(AuthGuard::new(Duration::from_secs(120), 5));

    info!(
        "TCP control server listening on {} (UDP port: {})",
        listener.local_addr().unwrap(),
        advertised_udp_port
    );

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                if !conn_limiter.check(addr.ip()) {
                    warn!("Rate-limited TCP connection from {}", addr.ip());
                    drop(stream);
                    continue;
                }
                let rooms = rooms.clone();
                let msg_limiter = msg_limiter.clone();
                let auth_guard = auth_guard.clone();
                tokio::spawn(async move {
                    handle_client(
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
            Err(e) => warn!("TCP accept error: {e}"),
        }
    }
}

async fn handle_client(
    stream: TcpStream,
    addr: SocketAddr,
    rooms: RoomManager,
    advertised_udp_port: u16,
    msg_limiter: Arc<RateLimiter>,
    auth_guard: Arc<AuthGuard>,
) {
    let ip = addr.ip();
    let _ = stream.set_nodelay(true);
    let (read_half, write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut writer = BufWriter::new(write_half);

    let (tx, mut rx) = mpsc::unbounded_channel::<ServerMessage>();
    let writer_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write_frame(&mut writer, &msg).await.is_err() {
                break;
            }
        }
    });

    let mut active_session: Option<u64> = None;

    loop {
        let incoming = tokio::time::timeout(
            CONTROL_IDLE_TIMEOUT,
            read_frame::<_, ClientMessage>(&mut reader),
        )
        .await;

        let msg = match incoming {
            Ok(Ok(Some(m))) => m,
            Ok(Ok(None)) | Ok(Err(_)) => break,
            Err(_) => {
                warn!("Control connection timed out for {ip}");
                break;
            }
        };

        if !msg_limiter.check(ip) {
            let _ = tx.send(ServerMessage::Error {
                code: "rate_limited".to_string(),
                message: "Too many requests. Please slow down.".to_string(),
            });
            break;
        }

        match msg {
            ClientMessage::CreateRoom {
                display_name,
                password,
            } => {
                if let Some(old_sid) = active_session.take() {
                    rooms.leave_session(old_sid).await;
                }
                match rooms
                    .create_room(display_name, password, ip, tx.clone())
                    .await
                {
                    Ok(res) => {
                        active_session = Some(res.session_id);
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
                    .join_room(room_code, display_name, password, ip, tx.clone())
                    .await
                {
                    Ok(res) => {
                        auth_guard.clear(ip);
                        active_session = Some(res.session_id);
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
                    .reconnect_room(room_code, session_id, display_name, muted, ip, tx.clone())
                    .await
                {
                    Ok(res) => {
                        active_session = Some(res.session_id);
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
