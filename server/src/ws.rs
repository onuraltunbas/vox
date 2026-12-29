use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        Message,
    },
};
use tracing::{info, warn};
use vox_shared::{
    ClientMessage, ServerMessage, VoiceHeader, VoicePacketType, VOICE_HEADER_LEN, VOICE_MAGIC,
    VOICE_VERSION,
};

use crate::limits::{AuthGuard, RateLimiter, SessionPacketLimiter};
use crate::rooms::{RoomError, RoomManager, WsAudioMode, WS_AUDIO_CHANNEL_CAP};

const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Extracts the real client IP from `X-Real-IP` or `X-Forwarded-For` headers ONLY
/// when the TCP connection originates from a trusted local reverse proxy (loopback).
fn extract_real_ip(socket_ip: IpAddr, req: &Request) -> IpAddr {
    if !socket_ip.is_loopback() {
        return socket_ip;
    }
    if let Some(val) = req.headers().get("x-real-ip").and_then(|v| v.to_str().ok()) {
        if let Ok(parsed) = val.trim().parse::<IpAddr>() {
            return parsed;
        }
    }
    if let Some(val) = req
        .headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
    {
        if let Some(first) = val.split(',').next() {
            if let Ok(parsed) = first.trim().parse::<IpAddr>() {
                return parsed;
            }
        }
    }
    socket_ip
}

pub async fn run_ws_server(
    listener: TcpListener,
    udp_socket: Arc<UdpSocket>,
    rooms: RoomManager,
    advertised_udp_port: u16,
) {
    let conn_limiter = Arc::new(RateLimiter::new(Duration::from_secs(60), 25));
    let msg_limiter = Arc::new(RateLimiter::new(Duration::from_secs(10), 30));
    let auth_guard = Arc::new(AuthGuard::new(Duration::from_secs(120), 5));

    info!(
        "WebSocket control & audio bridge listening on {}",
        listener.local_addr().unwrap()
    );

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                let rooms = rooms.clone();
                let udp_socket = udp_socket.clone();
                let conn_limiter = conn_limiter.clone();
                let msg_limiter = msg_limiter.clone();
                let auth_guard = auth_guard.clone();
                tokio::spawn(async move {
                    handle_ws_client(
                        stream,
                        addr,
                        udp_socket,
                        rooms,
                        advertised_udp_port,
                        conn_limiter,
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

#[allow(clippy::too_many_arguments)]
async fn handle_ws_client(
    stream: TcpStream,
    addr: SocketAddr,
    udp_socket: Arc<UdpSocket>,
    rooms: RoomManager,
    advertised_udp_port: u16,
    conn_limiter: Arc<RateLimiter>,
    msg_limiter: Arc<RateLimiter>,
    auth_guard: Arc<AuthGuard>,
) {
    let _ = stream.set_nodelay(true);
    let resolved_ip = Arc::new(Mutex::new(addr.ip()));
    let ip_slot = resolved_ip.clone();

    let Ok(ws_stream) = accept_hdr_async(stream, move |req: &Request, resp: Response| {
        let real = extract_real_ip(addr.ip(), req);
        if let Ok(mut g) = ip_slot.lock() {
            *g = real;
        }
        Ok(resp)
    })
    .await
    else {
        return;
    };

    let ip = resolved_ip.lock().map(|g| *g).unwrap_or_else(|_| addr.ip());
    if !conn_limiter.check(ip) {
        warn!("Rate-limited WS connection from {ip}");
        return;
    }

    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    let (tx, mut rx) = mpsc::unbounded_channel::<ServerMessage>();
    let (ws_audio_tx, mut ws_audio_rx) = mpsc::channel::<Vec<u8>>(WS_AUDIO_CHANNEL_CAP);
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
    let mut is_desktop_opus = false;
    let audio_limiter = SessionPacketLimiter::new(Duration::from_secs(1), 110);

    loop {
        let incoming = tokio::time::timeout(WS_IDLE_TIMEOUT, ws_rx.next()).await;
        let text = match incoming {
            Ok(Some(Ok(Message::Text(t)))) => t,
            Ok(Some(Ok(Message::Binary(bin)))) => {
                let Some(sid) = active_session else {
                    continue;
                };
                if bin.len() < 2 || bin.len() > 4096 || !audio_limiter.allow(sid) {
                    continue;
                }

                // Case A: Desktop WSS client sending encrypted 48 kHz Opus `VoicePacket`
                if bin.len() >= VOICE_HEADER_LEN && bin[0] == VOICE_MAGIC && bin[1] == VOICE_VERSION
                {
                    if !is_desktop_opus {
                        is_desktop_opus = true;
                        rooms.promote_ws_to_desktop_opus(sid).await;
                    }
                    let Ok(header) = VoiceHeader::parse(&bin) else {
                        continue;
                    };
                    if header.session_id != sid {
                        continue;
                    }
                    if header.packet_type == VoicePacketType::KeepAlive {
                        let ack = VoiceHeader {
                            packet_type: VoicePacketType::KeepAliveAck,
                            flags: 0,
                            session_id: header.session_id,
                            user_id: header.user_id,
                            sequence: header.sequence,
                            timestamp: header.timestamp,
                        };
                        let _ = ws_audio_tx.try_send(ack.to_bytes().to_vec());
                        continue;
                    }
                    if header.packet_type == VoicePacketType::Audio {
                        if let Some(targets) = rooms.route_ws_opus(sid, header.user_id).await {
                            for target in targets.udp_targets {
                                let _ = udp_socket.send_to(&bin, target).await;
                            }
                            for sink in targets.ws_opus_targets {
                                let _ = sink.try_send(bin.clone());
                            }
                            if let Some((room_key, browser_sinks)) =
                                targets.open_room_browser_targets
                            {
                                if let Some(pcm_frame) =
                                    rooms.bridge.opus_to_browser_pcm(&room_key, &bin)
                                {
                                    for sink in browser_sinks {
                                        let _ = sink.try_send(pcm_frame.clone());
                                    }
                                }
                            }
                        }
                    }
                    continue;
                }

                // Case B: Browser `/app/` client sending 16 kHz Int16 LE PCM
                if let Some((room_key, uid, udp_targets, ws_opus_targets)) =
                    rooms.route_browser_pcm(sid, &bin).await
                {
                    if let Some(opus_pkt) =
                        rooms.bridge.browser_pcm_to_opus(&room_key, sid, uid, &bin)
                    {
                        for target in udp_targets {
                            let _ = udp_socket.send_to(&opus_pkt, target).await;
                        }
                        for sink in ws_opus_targets {
                            let _ = sink.try_send(opus_pkt.clone());
                        }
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
                match rooms
                    .create_room(display_name, password, ip, tx.clone())
                    .await
                {
                    Ok(res) => {
                        active_session = Some(res.session_id);
                        is_desktop_opus = false;
                        rooms
                            .set_ws_audio_tx(
                                res.session_id,
                                Some(ws_audio_tx.clone()),
                                WsAudioMode::BrowserPcm,
                            )
                            .await;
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
                        is_desktop_opus = false;
                        rooms
                            .set_ws_audio_tx(
                                res.session_id,
                                Some(ws_audio_tx.clone()),
                                WsAudioMode::BrowserPcm,
                            )
                            .await;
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
                        let mode = if is_desktop_opus {
                            WsAudioMode::DesktopOpus
                        } else {
                            WsAudioMode::BrowserPcm
                        };
                        rooms
                            .set_ws_audio_tx(res.session_id, Some(ws_audio_tx.clone()), mode)
                            .await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[test]
    fn extracts_real_ip_only_from_loopback_proxy() {
        let req = Request::builder()
            .uri("/ws")
            .header("X-Real-IP", "198.51.100.42")
            .header("X-Forwarded-For", "203.0.113.5, 127.0.0.1")
            .body(())
            .unwrap();

        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        assert_eq!(
            extract_real_ip(lo, &req),
            "198.51.100.42".parse::<IpAddr>().unwrap()
        );

        // Untrusted remote peer spoofing X-Real-IP must NOT override socket IP!
        let public = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10));
        assert_eq!(extract_real_ip(public, &req), public);

        // Fallback to X-Forwarded-For when X-Real-IP is absent
        let req_xff = Request::builder()
            .uri("/ws")
            .header("X-Forwarded-For", "2001:db8::7, 127.0.0.1")
            .body(())
            .unwrap();
        let lo6 = IpAddr::V6(Ipv6Addr::LOCALHOST);
        assert_eq!(
            extract_real_ip(lo6, &req_xff),
            "2001:db8::7".parse::<IpAddr>().unwrap()
        );
    }
}
