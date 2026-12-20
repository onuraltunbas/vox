use std::net::SocketAddr;
use std::sync::Arc;

use crossbeam_channel::{unbounded, Receiver, Sender};
use tokio::io::{BufReader, BufWriter};
use tokio::net::{lookup_host, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use vox_shared::{read_frame, write_frame, ClientMessage, PeerInfo, ServerMessage};

use crate::audio::engine::{AudioSharedState, VoiceEngine};

#[derive(Debug, Clone)]
pub enum UiEvent {
    Joined {
        room_code: String,
        self_user_id: u32,
        has_password: bool,
        peers: Vec<PeerInfo>,
    },
    PeerJoined(PeerInfo),
    PeerLeft(u32),
    PeerMuted { user_id: u32, muted: bool },
    RoomClosed(String),
    Disconnected(String),
    Error(String),
}

pub enum NetCommand {
    Leave,
    SetMuted(bool),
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
        initial_msg: ClientMessage,
        audio_shared: Arc<AudioSharedState>,
    ) -> Self {
        let (event_tx, event_rx): (Sender<UiEvent>, Receiver<UiEvent>) = unbounded();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<NetCommand>();
        let handle = rt.handle().clone();

        rt.spawn(async move {
            let resolved: SocketAddr = match lookup_host(&server_addr).await {
                Ok(mut addrs) => match addrs.next() {
                    Some(a) => a,
                    None => {
                        let _ = event_tx.send(UiEvent::Error(
                            "Sunucuya bağlanılamadı. İnternet bağlantını kontrol et.".into(),
                        ));
                        return;
                    }
                },
                Err(_) => {
                    let _ = event_tx.send(UiEvent::Error(
                        "Sunucuya bağlanılamadı. İnternet bağlantını kontrol et.".into(),
                    ));
                    return;
                }
            };

            let stream = match TcpStream::connect(resolved).await {
                Ok(s) => s,
                Err(_) => {
                    let _ = event_tx.send(UiEvent::Error(
                        "Sunucuya bağlanılamadı. Lütfen biraz sonra tekrar dene.".into(),
                    ));
                    return;
                }
            };
            let _ = stream.set_nodelay(true);
            let (read_half, write_half) = stream.into_split();
            let mut reader = BufReader::new(read_half);
            let mut writer = BufWriter::new(write_half);

            if let Err(e) = write_frame(&mut writer, &initial_msg).await {
                let _ = event_tx.send(UiEvent::Error(format!("İstek gönderilemedi: {e}")));
                return;
            }

            let mut _voice_guard: Option<VoiceEngine> = None;
            let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(25));
            heartbeat.tick().await;

            loop {
                tokio::select! {
                    _ = heartbeat.tick() => {
                        if write_frame(&mut writer, &ClientMessage::Ping).await.is_err() {
                            let _ = event_tx.send(UiEvent::Disconnected("Bağlantı kesildi.".into()));
                            break;
                        }
                    }
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(NetCommand::Leave) | None => {
                                let _ = write_frame(&mut writer, &ClientMessage::LeaveRoom).await;
                                break;
                            }
                            Some(NetCommand::SetMuted(muted)) => {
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
                                    let udp_target = SocketAddr::new(resolved.ip(), udp_port);
                                    let bind_addr = if udp_target.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
                                    if let Ok(udp_sock) = UdpSocket::bind(bind_addr).await {
                                        match VoiceEngine::start(
                                            Arc::new(udp_sock),
                                            udp_target,
                                            session_id,
                                            user_id,
                                            room_key,
                                            audio_shared.clone(),
                                            handle.clone(),
                                        ) {
                                            Ok(engine) => _voice_guard = Some(engine),
                                            Err(e) => {
                                                let _ = event_tx.send(UiEvent::Error(format!("Ses motoru hatası: {e}")));
                                            }
                                        }
                                    }
                                    let _ = event_tx.send(UiEvent::Joined {
                                        room_code,
                                        self_user_id: user_id,
                                        has_password,
                                        peers,
                                    });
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
                                    break;
                                }
                                ServerMessage::Error { message, .. } => {
                                    let _ = event_tx.send(UiEvent::Error(message));
                                    break;
                                }
                                ServerMessage::Pong => {}
                            },
                            Ok(None) => {
                                let _ = event_tx.send(UiEvent::Disconnected("Sunucu bağlantıyı kapattı.".into()));
                                break;
                            }
                            Err(e) => {
                                let _ = event_tx.send(UiEvent::Disconnected(format!("Bağlantı kesildi: {e}")));
                                break;
                            }
                        }
                    }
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
