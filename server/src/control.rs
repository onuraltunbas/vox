use std::net::SocketAddr;

use tokio::io::{BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tracing::{info, warn};
use vox_shared::{read_frame, write_frame, ClientMessage, ServerMessage};

use crate::rooms::RoomManager;

pub async fn run_control_server(
    listener: TcpListener,
    rooms: RoomManager,
    advertised_udp_port: u16,
) {
    info!(
        "TCP control server listening on {} (UDP port: {})",
        listener.local_addr().unwrap(),
        advertised_udp_port
    );

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                let rooms = rooms.clone();
                tokio::spawn(async move {
                    handle_client(stream, addr, rooms, advertised_udp_port).await;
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
) {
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
        let msg: Option<ClientMessage> = match read_frame(&mut reader).await {
            Ok(m) => m,
            Err(e) => {
                warn!("Control read error from {addr}: {e}");
                break;
            }
        };

        let Some(msg) = msg else {
            break;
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
                        info!("Room {} created by {addr}", res.room_code);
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
                if let Some(old_sid) = active_session.take() {
                    rooms.leave_session(old_sid).await;
                }
                match rooms
                    .join_room(room_code, display_name, password, tx.clone())
                    .await
                {
                    Ok(res) => {
                        info!("Client {addr} joined room {} as user {}", res.room_code, res.user_id);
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
        rooms.leave_session(sid).await;
    }
    drop(tx);
    let _ = writer_task.await;
}
