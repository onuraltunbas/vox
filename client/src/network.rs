use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::{unbounded, Receiver, Sender};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{BufReader, BufWriter};
use tokio::net::{lookup_host, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use vox_shared::{
    derive_e2ee_room_key, read_frame, write_frame, ClientMessage, PeerInfo, ServerMessage,
};

use crate::audio::engine::{AudioSharedState, VoiceEngine};
use crate::settings::resolve_wss_url;

#[derive(Debug, Clone)]
pub enum UiEvent {
    Joined {
        room_code: String,
        self_user_id: u32,
        has_password: bool,
        peers: Vec<PeerInfo>,
    },
    TransportMode(String),
    Reconnecting,
    Reconnected {
        peers: Vec<PeerInfo>,
    },
    PeerJoined(PeerInfo),
    PeerLeft(u32),
    PeerMuted { user_id: u32, muted: bool },
    PingUpdated(u32),
    RoomClosed(String),
    Disconnected(String),
    Error(String),
}

pub enum NetCommand {
    Leave,
    SetMuted(bool),
}

#[derive(Clone)]
struct SessionResume {
    room_code: String,
    session_id: u64,
    display_name: String,
    muted: bool,
}

pub struct ActiveConnection {
    cmd_tx: mpsc::UnboundedSender<NetCommand>,
    pub event_rx: Receiver<UiEvent>,
    _voice: Option<VoiceEngine>,
}

impl ActiveConnection {
    pub fn connect_create(
        rt: &tokio::runtime::Runtime,
        server_addr: String,
        display_name: String,
        password: Option<String>,
        audio_shared: Arc<AudioSharedState>,
    ) -> Self {
        Self::spawn_connect(
            rt,
            server_addr,
            display_name.clone(),
            ClientMessage::CreateRoom {
                display_name,
                password,
            },
            audio_shared,
        )
    }

    pub fn connect_join(
        rt: &tokio::runtime::Runtime,
        server_addr: String,
        room_code: String,
        display_name: String,
        password: Option<String>,
        audio_shared: Arc<AudioSharedState>,
    ) -> Self {
        Self::spawn_connect(
            rt,
            server_addr,
            display_name.clone(),
            ClientMessage::JoinRoom {
                room_code,
                display_name,
                password,
            },
            audio_shared,
        )
    }

    fn spawn_connect(
        rt: &tokio::runtime::Runtime,
        server_addr: String,
        display_name: String,
        initial_msg: ClientMessage,
        audio_shared: Arc<AudioSharedState>,
    ) -> Self {
        let (event_tx, event_rx): (Sender<UiEvent>, Receiver<UiEvent>) = unbounded();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<NetCommand>();
        let handle = rt.handle().clone();

        let e2ee_passphrase = match &initial_msg {
            ClientMessage::CreateRoom { password, .. }
            | ClientMessage::JoinRoom { password, .. } => password.clone(),
            _ => None,
        };

        rt.spawn(async move {
            let force_wss = std::env::var("VOX_FORCE_WSS")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false);

            let mut use_wss = force_wss;
            let mut next_msg = initial_msg;
            let mut resume_state: Option<SessionResume> = None;
            let mut _voice_guard: Option<VoiceEngine> = None;
            let mut reconnect_attempts = 0u32;
            const MAX_RECONNECT_ATTEMPTS: u32 = 30;

            'outer: loop {
                // On restrictive networks (e.g. eduroam / corporate Wi-Fi), raw TCP 40001
                // may be blocked. Automatically fall back to WSS over port 443.
                if !use_wss {
                    if let Ok(mut addrs) = lookup_host(&server_addr).await {
                        if let Some(resolved) = addrs.next() {
                            if let Ok(Ok(stream)) = tokio::time::timeout(
                                Duration::from_millis(2500),
                                TcpStream::connect(resolved),
                            )
                            .await
                            {
                                let _ = event_tx.send(UiEvent::TransportMode("TCP + UDP (Direct)".into()));
                                let _ = stream.set_nodelay(true);
                                let (read_half, write_half) = stream.into_split();
                                let mut reader = BufReader::new(read_half);
                                let mut writer = BufWriter::new(write_half);

                                if write_frame(&mut writer, &next_msg).await.is_ok() {
                                    let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
                                    heartbeat.tick().await;
                                    let mut last_ping_sent: Option<std::time::Instant> = None;
                                    let drop_for_reconnect: bool;

                                    loop {
                                        tokio::select! {
                                            _ = heartbeat.tick() => {
                                                last_ping_sent = Some(std::time::Instant::now());
                                                if write_frame(&mut writer, &ClientMessage::Ping).await.is_err() {
                                                    drop_for_reconnect = true;
                                                    break;
                                                }
                                            }
                                            cmd = cmd_rx.recv() => {
                                                match cmd {
                                                    Some(NetCommand::Leave) | None => {
                                                        let _ = write_frame(&mut writer, &ClientMessage::LeaveRoom).await;
                                                        break 'outer;
                                                    }
                                                    Some(NetCommand::SetMuted(muted)) => {
                                                        if let Some(ref mut r) = resume_state {
                                                            r.muted = muted;
                                                        }
                                                        let _ = write_frame(&mut writer, &ClientMessage::SetMuted { muted }).await;
                                                    }
                                                }
                                            }
                                            incoming = read_frame::<_, ServerMessage>(&mut reader) => {
                                                match incoming {
                                                    Ok(Some(msg)) => {
                                                        let should_exit = handle_server_msg(
                                                            msg,
                                                            Some(resolved.ip()),
                                                            &e2ee_passphrase,
                                                            &display_name,
                                                            &mut resume_state,
                                                            &mut _voice_guard,
                                                            &mut reconnect_attempts,
                                                            &mut last_ping_sent,
                                                            &audio_shared,
                                                            &handle,
                                                            &event_tx,
                                                        ).await;
                                                        if should_exit {
                                                            break 'outer;
                                                        }
                                                    }
                                                    Ok(None) | Err(_) => {
                                                        drop_for_reconnect = true;
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    if drop_for_reconnect {
                                        if let Some(ref r) = resume_state {
                                            let _ = event_tx.send(UiEvent::Reconnecting);
                                            next_msg = ClientMessage::ReconnectRoom {
                                                room_code: r.room_code.clone(),
                                                session_id: r.session_id,
                                                display_name: r.display_name.clone(),
                                                muted: r.muted,
                                            };
                                            reconnect_attempts += 1;
                                            if reconnect_attempts <= MAX_RECONNECT_ATTEMPTS {
                                                tokio::time::sleep(Duration::from_secs(2)).await;
                                                continue 'outer;
                                            }
                                        }
                                        let _ = event_tx.send(UiEvent::Disconnected("Disconnected from server.".into()));
                                        break 'outer;
                                    }
                                }
                            }
                        }
                    }
                    // Direct TCP failed -> seamlessly switch to WSS/443 fallback (eduroam mode).
                    use_wss = true;
                }

                // --- WSS/443 Control Path (eduroam / firewall-friendly) ---
                let wss_url = resolve_wss_url();
                let Ok((ws_stream, _)) = connect_async(&wss_url).await else {
                    if resume_state.is_some() && reconnect_attempts < MAX_RECONNECT_ATTEMPTS {
                        reconnect_attempts += 1;
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue 'outer;
                    }
                    let _ = event_tx.send(UiEvent::Error(
                        "Could not connect to server. Check your internet connection.".into(),
                    ));
                    return;
                };

                let _ = event_tx.send(UiEvent::TransportMode("WSS/443 (Eduroam/TLS Mode)".into()));
                let (mut ws_tx, mut ws_rx) = ws_stream.split();
                let (ws_audio_out_tx, mut ws_audio_out_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
                let (ws_audio_in_tx, ws_audio_in_rx) = crossbeam_channel::bounded::<(u32, Vec<u8>)>(64);
                let Ok(init_json) = serde_json::to_string(&next_msg) else {
                    return;
                };
                if ws_tx.send(Message::Text(init_json)).await.is_err() {
                    let _ = event_tx.send(UiEvent::Error("Could not send request.".into()));
                    return;
                }

                let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
                heartbeat.tick().await;
                let mut last_ping_sent: Option<std::time::Instant> = None;
                let drop_for_reconnect: bool;

                loop {
                    tokio::select! {
                        Some(audio_pkt) = ws_audio_out_rx.recv() => {
                            if ws_tx.send(Message::Binary(audio_pkt)).await.is_err() {
                                drop_for_reconnect = true;
                                break;
                            }
                        }
                        _ = heartbeat.tick() => {
                            last_ping_sent = Some(std::time::Instant::now());
                            if let Ok(p) = serde_json::to_string(&ClientMessage::Ping) {
                                if ws_tx.send(Message::Text(p)).await.is_err() {
                                    drop_for_reconnect = true;
                                    break;
                                }
                            }
                        }
                        cmd = cmd_rx.recv() => {
                            match cmd {
                                Some(NetCommand::Leave) | None => {
                                    if let Ok(l) = serde_json::to_string(&ClientMessage::LeaveRoom) {
                                        let _ = ws_tx.send(Message::Text(l)).await;
                                    }
                                    break 'outer;
                                }
                                Some(NetCommand::SetMuted(muted)) => {
                                    if let Some(ref mut r) = resume_state {
                                        r.muted = muted;
                                    }
                                    if let Ok(m) = serde_json::to_string(&ClientMessage::SetMuted { muted }) {
                                        let _ = ws_tx.send(Message::Text(m)).await;
                                    }
                                }
                            }
                        }
                        incoming = ws_rx.next() => {
                            match incoming {
                                Some(Ok(Message::Text(text))) => {
                                    if let Ok(msg) = serde_json::from_str::<ServerMessage>(&text) {
                                        if let ServerMessage::RoomCreated { user_id, .. }
                                            | ServerMessage::RoomJoined { user_id, .. } = &msg
                                        {
                                            if _voice_guard.is_none() {
                                                if let Ok(engine) = VoiceEngine::start_ws_pcm(
                                                    *user_id,
                                                    audio_shared.clone(),
                                                    ws_audio_out_tx.clone(),
                                                    ws_audio_in_rx.clone(),
                                                ) {
                                                    _voice_guard = Some(engine);
                                                }
                                            }
                                        }
                                        let should_exit = handle_server_msg(
                                            msg,
                                            None,
                                            &e2ee_passphrase,
                                            &display_name,
                                            &mut resume_state,
                                            &mut _voice_guard,
                                            &mut reconnect_attempts,
                                            &mut last_ping_sent,
                                            &audio_shared,
                                            &handle,
                                            &event_tx,
                                        ).await;
                                        if should_exit {
                                            break 'outer;
                                        }
                                    }
                                }
                                Some(Ok(Message::Binary(bin))) => {
                                    if bin.len() >= 6 {
                                        let uid = u32::from_be_bytes([bin[0], bin[1], bin[2], bin[3]]);
                                        let _ = ws_audio_in_tx.try_send((uid, bin[4..].to_vec()));
                                    }
                                }
                                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                                    drop_for_reconnect = true;
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }

                if drop_for_reconnect {
                    if let Some(ref r) = resume_state {
                        let _ = event_tx.send(UiEvent::Reconnecting);
                        next_msg = ClientMessage::ReconnectRoom {
                            room_code: r.room_code.clone(),
                            session_id: r.session_id,
                            display_name: r.display_name.clone(),
                            muted: r.muted,
                        };
                        reconnect_attempts += 1;
                        if reconnect_attempts <= MAX_RECONNECT_ATTEMPTS {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue 'outer;
                        }
                    }
                    let _ = event_tx.send(UiEvent::Disconnected("Disconnected from server.".into()));
                    break 'outer;
                }
            }
        });

        Self {
            cmd_tx,
            event_rx,
            _voice: None,
        }
    }

    pub fn leave(&self) {
        let _ = self.cmd_tx.send(NetCommand::Leave);
    }

    pub fn set_muted(&self, muted: bool) {
        let _ = self.cmd_tx.send(NetCommand::SetMuted(muted));
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_server_msg(
    msg: ServerMessage,
    direct_ip: Option<std::net::IpAddr>,
    e2ee_passphrase: &Option<String>,
    display_name: &str,
    resume_state: &mut Option<SessionResume>,
    voice_guard: &mut Option<VoiceEngine>,
    reconnect_attempts: &mut u32,
    last_ping_sent: &mut Option<std::time::Instant>,
    audio_shared: &Arc<AudioSharedState>,
    handle: &tokio::runtime::Handle,
    event_tx: &Sender<UiEvent>,
) -> bool {
    match msg {
        ServerMessage::RoomCreated {
            room_code,
            user_id,
            session_id,
            udp_port,
            room_key,
            has_password,
            peers,
        }
        | ServerMessage::RoomJoined {
            room_code,
            user_id,
            session_id,
            udp_port,
            room_key,
            has_password,
            peers,
        } => {
            let is_reconnect = resume_state.is_some();
            *reconnect_attempts = 0;

            if (!is_reconnect || voice_guard.is_none()) && direct_ip.is_some() {
                let effective_key = match e2ee_passphrase.as_deref() {
                    Some(pw) if !pw.trim().is_empty() => {
                        derive_e2ee_room_key(&room_key, &room_code, pw)
                    }
                    _ => room_key,
                };
                let udp_target = SocketAddr::new(direct_ip.unwrap(), udp_port);
                let bind_addr = if udp_target.is_ipv6() {
                    "[::]:0"
                } else {
                    "0.0.0.0:0"
                };
                if let Ok(udp_sock) = UdpSocket::bind(bind_addr).await {
                    match VoiceEngine::start(
                        Arc::new(udp_sock),
                        udp_target,
                        session_id,
                        user_id,
                        effective_key,
                        audio_shared.clone(),
                        handle.clone(),
                    ) {
                        Ok(engine) => *voice_guard = Some(engine),
                        Err(e) => {
                            let _ = event_tx.send(UiEvent::Error(format!("Audio engine error: {e}")));
                        }
                    }
                }
            }

            let muted = resume_state.as_ref().map(|r| r.muted).unwrap_or(false);
            *resume_state = Some(SessionResume {
                room_code: room_code.clone(),
                session_id,
                display_name: display_name.to_string(),
                muted,
            });

            if is_reconnect {
                let _ = event_tx.send(UiEvent::Reconnected { peers });
            } else {
                let _ = event_tx.send(UiEvent::Joined {
                    room_code,
                    self_user_id: user_id,
                    has_password,
                    peers,
                });
            }
            false
        }
        ServerMessage::PeerJoined { peer } => {
            let _ = event_tx.send(UiEvent::PeerJoined(peer));
            false
        }
        ServerMessage::PeerLeft { user_id } => {
            let _ = event_tx.send(UiEvent::PeerLeft(user_id));
            false
        }
        ServerMessage::PeerMuted { user_id, muted } => {
            let _ = event_tx.send(UiEvent::PeerMuted { user_id, muted });
            false
        }
        ServerMessage::RoomClosed { reason } => {
            let _ = event_tx.send(UiEvent::RoomClosed(reason));
            true
        }
        ServerMessage::Error { message, .. } => {
            let _ = event_tx.send(UiEvent::Error(message));
            true
        }
        ServerMessage::Pong => {
            if let Some(sent) = last_ping_sent.take() {
                let ms = sent.elapsed().as_millis().min(9999) as u32;
                let _ = event_tx.send(UiEvent::PingUpdated(ms));
            }
            false
        }
    }
}
