use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::{unbounded, Receiver, Sender};
use tokio::io::{BufReader, BufWriter};
use tokio::net::{lookup_host, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use vox_shared::{
    derive_e2ee_room_key, read_frame, write_frame, ClientMessage, PeerInfo, ServerMessage,
};

use crate::audio::engine::{AudioSharedState, VoiceEngine};

#[derive(Debug, Clone)]
pub enum UiEvent {
    Joined {
        room_code: String,
        self_user_id: u32,
        has_password: bool,
        peers: Vec<PeerInfo>,
    },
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
            let mut next_msg = initial_msg;
            let mut resume_state: Option<SessionResume> = None;
            let mut _voice_guard: Option<VoiceEngine> = None;
            let mut reconnect_attempts = 0u32;
            const MAX_RECONNECT_ATTEMPTS: u32 = 30;

            'outer: loop {
                let resolved: SocketAddr = match lookup_host(&server_addr).await {
                    Ok(mut addrs) => match addrs.next() {
                        Some(a) => a,
                        None => {
                            if resume_state.is_some() && reconnect_attempts < MAX_RECONNECT_ATTEMPTS
                            {
                                reconnect_attempts += 1;
                                tokio::time::sleep(Duration::from_secs(2)).await;
                                continue 'outer;
                            }
                            let _ = event_tx.send(UiEvent::Error(
                                "Could not connect to server. Check your internet connection.".into(),
                            ));
                            return;
                        }
                    },
                    Err(_) => {
                        if resume_state.is_some() && reconnect_attempts < MAX_RECONNECT_ATTEMPTS {
                            reconnect_attempts += 1;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue 'outer;
                        }
                        let _ = event_tx.send(UiEvent::Error(
                            "Could not connect to server. Check your internet connection.".into(),
                        ));
                        return;
                    }
                };

                let stream = match TcpStream::connect(resolved).await {
                    Ok(s) => s,
                    Err(_) => {
                        if resume_state.is_some() && reconnect_attempts < MAX_RECONNECT_ATTEMPTS {
                            reconnect_attempts += 1;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue 'outer;
                        }
                        let _ = event_tx.send(UiEvent::Error(
                            "Could not connect to server. Please try again shortly.".into(),
                        ));
                        return;
                    }
                };
                let _ = stream.set_nodelay(true);
                let (read_half, write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                let mut writer = BufWriter::new(write_half);

                if write_frame(&mut writer, &next_msg).await.is_err() {
                    if resume_state.is_some() && reconnect_attempts < MAX_RECONNECT_ATTEMPTS {
                        reconnect_attempts += 1;
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue 'outer;
                    }
                    let _ = event_tx.send(UiEvent::Error("Could not send request.".into()));
                    return;
                }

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
                                Ok(Some(msg)) => match msg {
                                    ServerMessage::RoomCreated {
                                        room_code, user_id, session_id, udp_port, room_key, has_password, peers
                                    } | ServerMessage::RoomJoined {
                                        room_code, user_id, session_id, udp_port, room_key, has_password, peers
                                    } => {
                                        let is_reconnect = resume_state.is_some();
                                        reconnect_attempts = 0;

                                        // Keep existing voice engine running seamlessly across reconnects.
                                        if !is_reconnect || _voice_guard.is_none() {
                                            let effective_key = match e2ee_passphrase.as_deref() {
                                                Some(pw) if !pw.trim().is_empty() => {
                                                    derive_e2ee_room_key(&room_key, &room_code, pw)
                                                }
                                                _ => room_key,
                                            };
                                            let udp_target = SocketAddr::new(resolved.ip(), udp_port);
                                            let bind_addr = if udp_target.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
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
                                                    Ok(engine) => _voice_guard = Some(engine),
                                                    Err(e) => {
                                                        let _ = event_tx.send(UiEvent::Error(format!("Audio engine error: {e}")));
                                                    }
                                                }
                                            }
                                        }

                                        let muted = resume_state.as_ref().map(|r| r.muted).unwrap_or(false);
                                        resume_state = Some(SessionResume {
                                            room_code: room_code.clone(),
                                            session_id,
                                            display_name: display_name.clone(),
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
                                    }
                                    ServerMessage::PeerJoined { peer } => {
                                        let _ = event_tx.send(UiEvent::PeerJoined(peer));
                                    }
                                    ServerMessage::PeerLeft { user_id } => {
                                        let _ = event_tx.send(UiEvent::PeerLeft(user_id));
                                    }
                                    ServerMessage::PeerMuted { user_id, muted } => {
                                        let _ = event_tx.send(UiEvent::PeerMuted { user_id, muted });
                                    }
                                    ServerMessage::RoomClosed { reason } => {
                                        let _ = event_tx.send(UiEvent::RoomClosed(reason));
                                        break 'outer;
                                    }
                                    ServerMessage::Error { message, .. } => {
                                        let _ = event_tx.send(UiEvent::Error(message));
                                        break 'outer;
                                    }
                                    ServerMessage::Pong => {
                                        if let Some(sent) = last_ping_sent.take() {
                                            let ms = sent.elapsed().as_millis().min(9999) as u32;
                                            let _ = event_tx.send(UiEvent::PingUpdated(ms));
                                        }
                                    }
                                },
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
                    let _ = event_tx.send(UiEvent::Disconnected(
                        "Disconnected from server.".into(),
                    ));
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
