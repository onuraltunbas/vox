use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Mutex as AsyncMutex, RwLock};
use tracing::{info, warn};
use vox_shared::{PeerInfo, ServerMessage, MAX_DISPLAY_NAME_LEN, MAX_ROOM_USERS, ROOM_KEY_LEN};

use crate::bridge::AudioBridge;
use crate::security::{
    generate_room_code, generate_room_key, generate_session_id, hash_password, verify_password,
};

pub type ControlTx = mpsc::UnboundedSender<ServerMessage>;
/// Bounded audio sink so a slow WebSocket connection drops stale frames instead of growing RAM.
pub type WsAudioTx = mpsc::Sender<Vec<u8>>;

pub const WS_AUDIO_CHANNEL_CAP: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsAudioMode {
    /// Browser `/app/` participant sending/receiving 16 kHz Int16 PCM frames.
    BrowserPcm,
    /// Desktop WSS/443 participant sending/receiving encrypted 48 kHz Opus `VoicePacket`s.
    DesktopOpus,
}

#[derive(Debug)]
pub struct Member {
    pub user_id: u32,
    pub session_id: u64,
    pub display_name: String,
    pub is_owner: bool,
    pub muted: bool,
    pub control_ip: Option<IpAddr>,
    pub udp_addr: Option<SocketAddr>,
    pub last_udp_rebind: Option<Instant>,
    pub tx: Option<ControlTx>,
    pub ws_audio_tx: Option<WsAudioTx>,
    pub ws_mode: WsAudioMode,
}

impl Member {
    pub fn peer_info(&self) -> PeerInfo {
        PeerInfo {
            user_id: self.user_id,
            display_name: self.display_name.clone(),
            is_owner: self.is_owner,
            muted: self.muted,
        }
    }
}

pub struct Room {
    pub owner_id: u32,
    pub password_hash: Option<String>,
    pub room_key: [u8; ROOM_KEY_LEN],
    pub next_user_id: u32,
    pub members: HashMap<u32, Member>,
}

impl Room {
    pub fn peers(&self) -> Vec<PeerInfo> {
        let mut peers: Vec<PeerInfo> = self.members.values().map(Member::peer_info).collect();
        peers.sort_by_key(|p| p.user_id);
        peers
    }

    pub fn broadcast_except(&self, exclude_user_id: u32, msg: ServerMessage) {
        for (uid, member) in &self.members {
            if *uid != exclude_user_id {
                if let Some(tx) = &member.tx {
                    let _ = tx.send(msg.clone());
                }
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
struct MemberSnapshot {
    user_id: u32,
    session_id: u64,
    display_name: String,
    is_owner: bool,
    muted: bool,
}

#[derive(Serialize, Deserialize)]
struct RoomSnapshot {
    code: String,
    owner_id: u32,
    password_hash: Option<String>,
    room_key: [u8; ROOM_KEY_LEN],
    next_user_id: u32,
    members: Vec<MemberSnapshot>,
}

#[derive(Serialize, Deserialize, Default)]
struct StateSnapshot {
    rooms: Vec<RoomSnapshot>,
}

#[derive(Debug, Clone)]
pub struct JoinResult {
    pub room_code: String,
    pub user_id: u32,
    pub session_id: u64,
    pub room_key: [u8; ROOM_KEY_LEN],
    pub has_password: bool,
    pub peers: Vec<PeerInfo>,
}

pub struct RouteTargets {
    pub sender_user_id: u32,
    pub udp_targets: Vec<SocketAddr>,
    pub ws_opus_targets: Vec<WsAudioTx>,
    /// Populated only for open (non-password) rooms when browser PCM peers exist.
    pub open_room_browser_targets: Option<([u8; ROOM_KEY_LEN], Vec<WsAudioTx>)>,
}

/// Maximum concurrent rooms allowed on the server (prevents memory exhaustion).
const MAX_ROOMS: usize = 200;

/// Maximum password length accepted.
const MAX_PASSWORD_LEN: usize = 128;

/// Minimum interval between UDP port rebinds for the same session.
const MIN_UDP_REBIND_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub enum RoomError {
    NotFound,
    Full,
    InvalidPassword,
    ServerBusy,
    Internal,
}

impl RoomError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound => "room_not_found",
            Self::Full => "room_full",
            Self::InvalidPassword => "invalid_password",
            Self::ServerBusy => "server_busy",
            Self::Internal => "internal_error",
        }
    }

    pub fn message(&self) -> &'static str {
        match self {
            Self::NotFound => "Room not found.",
            Self::Full => "Room is full (max 5 users).",
            Self::InvalidPassword => "Incorrect room password.",
            Self::ServerBusy => "Server is busy. Please try again later.",
            Self::Internal => "Internal server error.",
        }
    }
}

#[derive(Default)]
struct State {
    rooms: HashMap<String, Room>,
    /// Fast lookup from session_id -> (room_code, user_id) for UDP/WS routing.
    sessions: HashMap<u64, (String, u32)>,
}

impl State {
    fn to_snapshot(&self) -> StateSnapshot {
        let mut rooms = Vec::with_capacity(self.rooms.len());
        for (code, room) in &self.rooms {
            let members = room
                .members
                .values()
                .map(|m| MemberSnapshot {
                    user_id: m.user_id,
                    session_id: m.session_id,
                    display_name: m.display_name.clone(),
                    is_owner: m.is_owner,
                    muted: m.muted,
                })
                .collect();
            rooms.push(RoomSnapshot {
                code: code.clone(),
                owner_id: room.owner_id,
                password_hash: room.password_hash.clone(),
                room_key: room.room_key,
                next_user_id: room.next_user_id,
                members,
            });
        }
        StateSnapshot { rooms }
    }

    fn from_snapshot(snap: StateSnapshot) -> Self {
        let mut state = Self::default();
        for r in snap.rooms {
            let mut members = HashMap::new();
            for m in r.members {
                state
                    .sessions
                    .insert(m.session_id, (r.code.clone(), m.user_id));
                members.insert(
                    m.user_id,
                    Member {
                        user_id: m.user_id,
                        session_id: m.session_id,
                        display_name: m.display_name,
                        is_owner: m.is_owner,
                        muted: m.muted,
                        control_ip: None,
                        udp_addr: None,
                        last_udp_rebind: None,
                        tx: None,
                        ws_audio_tx: None,
                        ws_mode: WsAudioMode::BrowserPcm,
                    },
                );
            }
            if !members.is_empty() {
                state.rooms.insert(
                    r.code,
                    Room {
                        owner_id: r.owner_id,
                        password_hash: r.password_hash,
                        room_key: r.room_key,
                        next_user_id: r.next_user_id,
                        members,
                    },
                );
            }
        }
        state
    }
}

#[derive(Clone)]
pub struct RoomManager {
    inner: Arc<RwLock<State>>,
    state_file: Option<PathBuf>,
    snapshot_lock: Arc<AsyncMutex<()>>,
    pub bridge: Arc<AudioBridge>,
}

fn sanitize_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .chars()
        .take(MAX_DISPLAY_NAME_LEN)
        .collect();
    if cleaned.is_empty() {
        "Guest".to_string()
    } else {
        cleaned
    }
}

fn normalize_password(password: Option<String>) -> Option<String> {
    password
        .map(|p| p.trim().chars().take(MAX_PASSWORD_LEN).collect::<String>())
        .filter(|p| !p.is_empty())
}

fn write_snapshot_atomic(path: &Path, snap: &StateSnapshot) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let tmp = path.with_extension("tmp");
    let data = serde_json::to_vec(snap)?;

    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        f.write_all(&data)?;
        f.sync_all()?;
    }

    #[cfg(not(unix))]
    {
        std::fs::write(&tmp, data)?;
    }

    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn collect_room_targets(room: &Room, sender_uid: u32) -> RouteTargets {
    let mut udp_targets = Vec::new();
    let mut ws_opus_targets = Vec::new();
    let mut browser_targets = Vec::new();
    let is_open_room = room.password_hash.is_none();

    for (&uid, m) in &room.members {
        if uid == sender_uid {
            continue;
        }
        if let Some(addr) = m.udp_addr {
            udp_targets.push(addr);
        }
        if let Some(ref ws_tx) = m.ws_audio_tx {
            match m.ws_mode {
                WsAudioMode::DesktopOpus => ws_opus_targets.push(ws_tx.clone()),
                WsAudioMode::BrowserPcm if is_open_room => browser_targets.push(ws_tx.clone()),
                WsAudioMode::BrowserPcm => {}
            }
        }
    }

    let open_room_browser_targets = if is_open_room && !browser_targets.is_empty() {
        Some((room.room_key, browser_targets))
    } else {
        None
    };

    RouteTargets {
        sender_user_id: sender_uid,
        udp_targets,
        ws_opus_targets,
        open_room_browser_targets,
    }
}

impl RoomManager {
    #[cfg(test)]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(State::default())),
            state_file: None,
            snapshot_lock: Arc::new(AsyncMutex::new(())),
            bridge: Arc::new(AudioBridge::new()),
        }
    }

    /// Loads persisted rooms from disk if the snapshot file exists.
    pub fn load_or_new(state_file: Option<PathBuf>) -> Self {
        let initial = match state_file.as_deref() {
            Some(path) if path.exists() => match std::fs::read(path) {
                Ok(bytes) => match serde_json::from_slice::<StateSnapshot>(&bytes) {
                    Ok(snap) => {
                        let count = snap.rooms.len();
                        info!("Restored {count} active room(s) from {}", path.display());
                        State::from_snapshot(snap)
                    }
                    Err(e) => {
                        warn!("Could not parse room snapshot: {e}");
                        State::default()
                    }
                },
                Err(e) => {
                    warn!("Could not read room snapshot: {e}");
                    State::default()
                }
            },
            _ => State::default(),
        };

        Self {
            inner: Arc::new(RwLock::new(initial)),
            state_file,
            snapshot_lock: Arc::new(AsyncMutex::new(())),
            bridge: Arc::new(AudioBridge::new()),
        }
    }

    /// Persists all currently active rooms atomically off the async runtime thread
    /// with `0600` file permissions so sensitive keys are protected.
    pub async fn save_snapshot(&self) {
        let Some(path) = self.state_file.clone() else {
            return;
        };
        let _guard = self.snapshot_lock.lock().await;
        let snap = self.inner.read().await.to_snapshot();
        let res = tokio::task::spawn_blocking(move || write_snapshot_atomic(&path, &snap)).await;
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!("Failed to persist room snapshot: {e}"),
            Err(e) => warn!("Snapshot task panicked: {e}"),
        }
    }

    pub async fn create_room(
        &self,
        display_name: String,
        password: Option<String>,
        control_ip: IpAddr,
        tx: ControlTx,
    ) -> Result<JoinResult, RoomError> {
        // Run Argon2id hashing outside the RwLock on Tokio's blocking pool.
        let password_hash = match normalize_password(password) {
            Some(pw) => {
                let hashed = tokio::task::spawn_blocking(move || hash_password(&pw))
                    .await
                    .map_err(|_| RoomError::Internal)?
                    .map_err(|_| RoomError::Internal)?;
                Some(hashed)
            }
            None => None,
        };
        let has_password = password_hash.is_some();
        let display_name = sanitize_name(&display_name);

        let res = {
            let mut state = self.inner.write().await;
            if state.rooms.len() >= MAX_ROOMS {
                return Err(RoomError::ServerBusy);
            }
            let mut code = generate_room_code();
            while state.rooms.contains_key(&code) {
                code = generate_room_code();
            }

            let user_id = 1u32;
            let mut session_id = generate_session_id();
            while state.sessions.contains_key(&session_id) {
                session_id = generate_session_id();
            }
            let room_key = generate_room_key();

            let owner = Member {
                user_id,
                session_id,
                display_name,
                is_owner: true,
                muted: false,
                control_ip: Some(control_ip),
                udp_addr: None,
                last_udp_rebind: None,
                tx: Some(tx),
                ws_audio_tx: None,
                ws_mode: WsAudioMode::BrowserPcm,
            };

            let mut members = HashMap::new();
            members.insert(user_id, owner);

            let room = Room {
                owner_id: user_id,
                password_hash,
                room_key,
                next_user_id: 2,
                members,
            };
            let peers = room.peers();
            state.sessions.insert(session_id, (code.clone(), user_id));
            state.rooms.insert(code.clone(), room);

            JoinResult {
                room_code: code,
                user_id,
                session_id,
                room_key,
                has_password,
                peers,
            }
        };

        self.save_snapshot().await;
        Ok(res)
    }

    pub async fn join_room(
        &self,
        room_code: String,
        display_name: String,
        password: Option<String>,
        control_ip: IpAddr,
        tx: ControlTx,
    ) -> Result<JoinResult, RoomError> {
        let code = room_code.trim().to_uppercase();
        let display_name = sanitize_name(&display_name);
        let password = normalize_password(password);

        // Step 1: Brief read lock to inspect room & clone hash without blocking UDP routing.
        let expected_hash = {
            let state = self.inner.read().await;
            let room = state.rooms.get(&code).ok_or(RoomError::NotFound)?;
            if room.members.len() >= MAX_ROOM_USERS {
                return Err(RoomError::Full);
            }
            room.password_hash.clone()
        };

        // Step 2: Verify Argon2id outside any lock on Tokio's blocking pool!
        if let Some(hash) = expected_hash {
            let supplied = password.unwrap_or_default();
            let valid = tokio::task::spawn_blocking(move || verify_password(&supplied, &hash))
                .await
                .map_err(|_| RoomError::Internal)?;
            if !valid {
                return Err(RoomError::InvalidPassword);
            }
        }

        // Step 3: Re-acquire write lock and re-validate room state (TOCTOU-safe).
        let res = {
            let mut state = self.inner.write().await;
            let room = state.rooms.get(&code).ok_or(RoomError::NotFound)?;
            if room.members.len() >= MAX_ROOM_USERS {
                return Err(RoomError::Full);
            }

            let mut session_id = generate_session_id();
            while state.sessions.contains_key(&session_id) {
                session_id = generate_session_id();
            }

            let room = state.rooms.get_mut(&code).unwrap();
            let user_id = room.next_user_id;
            room.next_user_id += 1;

            let member = Member {
                user_id,
                session_id,
                display_name,
                is_owner: false,
                muted: false,
                control_ip: Some(control_ip),
                udp_addr: None,
                last_udp_rebind: None,
                tx: Some(tx),
                ws_audio_tx: None,
                ws_mode: WsAudioMode::BrowserPcm,
            };
            let peer_info = member.peer_info();
            room.broadcast_except(user_id, ServerMessage::PeerJoined { peer: peer_info });
            room.members.insert(user_id, member);

            let room_key = room.room_key;
            let has_password = room.password_hash.is_some();
            let peers = room.peers();
            state.sessions.insert(session_id, (code.clone(), user_id));

            JoinResult {
                room_code: code,
                user_id,
                session_id,
                room_key,
                has_password,
                peers,
            }
        };

        self.save_snapshot().await;
        Ok(res)
    }

    /// Re-attaches an existing member session after a server restart or transient network drop.
    pub async fn reconnect_room(
        &self,
        room_code: String,
        session_id: u64,
        display_name: String,
        muted: bool,
        control_ip: IpAddr,
        tx: ControlTx,
    ) -> Result<JoinResult, RoomError> {
        let code = room_code.trim().to_uppercase();
        let display_name = sanitize_name(&display_name);

        let mut state = self.inner.write().await;
        let Some((expected_code, user_id)) = state.sessions.get(&session_id).cloned() else {
            return Err(RoomError::NotFound);
        };
        if expected_code != code {
            return Err(RoomError::NotFound);
        }
        let room = state.rooms.get_mut(&code).ok_or(RoomError::NotFound)?;
        let member = room.members.get_mut(&user_id).ok_or(RoomError::NotFound)?;
        member.tx = Some(tx);
        member.display_name = display_name;
        member.muted = muted;
        member.control_ip = Some(control_ip);
        member.last_udp_rebind = None;

        // Broadcast current mute state so all peers stay synchronized after reconnect.
        room.broadcast_except(user_id, ServerMessage::PeerMuted { user_id, muted });

        let peers = room.peers();
        let room_key = room.room_key;
        let has_password = room.password_hash.is_some();
        Ok(JoinResult {
            room_code: code,
            user_id,
            session_id,
            room_key,
            has_password,
            peers,
        })
    }

    /// Marks a member's control socket as temporarily disconnected without evicting
    /// them immediately (allows seamless reconnect across brief drops or restarts).
    pub async fn detach_session(&self, session_id: u64) {
        let mut state = self.inner.write().await;
        let Some((code, user_id)) = state.sessions.get(&session_id).cloned() else {
            return;
        };
        if let Some(room) = state.rooms.get_mut(&code) {
            if let Some(member) = room.members.get_mut(&user_id) {
                member.tx = None;
                member.ws_audio_tx = None;
            }
        }
    }

    /// Attaches a bounded binary WebSocket audio channel for a WS participant.
    pub async fn set_ws_audio_tx(
        &self,
        session_id: u64,
        ws_tx: Option<WsAudioTx>,
        mode: WsAudioMode,
    ) {
        let mut state = self.inner.write().await;
        let Some((code, user_id)) = state.sessions.get(&session_id).cloned() else {
            return;
        };
        if let Some(room) = state.rooms.get_mut(&code) {
            if let Some(member) = room.members.get_mut(&user_id) {
                member.ws_audio_tx = ws_tx;
                member.ws_mode = mode;
                if member.ws_audio_tx.is_some() {
                    // Using WSS transport instead of direct UDP.
                    member.udp_addr = None;
                }
            }
        }
    }

    pub async fn promote_ws_to_desktop_opus(&self, session_id: u64) {
        let mut state = self.inner.write().await;
        let Some((code, user_id)) = state.sessions.get(&session_id).cloned() else {
            return;
        };
        if let Some(room) = state.rooms.get_mut(&code) {
            if let Some(member) = room.members.get_mut(&user_id) {
                member.ws_mode = WsAudioMode::DesktopOpus;
            }
        }
    }

    /// Resolves routing targets for a WSS desktop Opus packet (identically to UDP).
    pub async fn route_ws_opus(&self, session_id: u64, header_uid: u32) -> Option<RouteTargets> {
        let state = self.inner.read().await;
        let (code, expected_uid) = state.sessions.get(&session_id)?;
        if *expected_uid != header_uid {
            return None;
        }
        let room = state.rooms.get(code)?;
        Some(collect_room_targets(room, *expected_uid))
    }

    /// Routes a browser 16 kHz Int16 PCM frame to other browser peers and (in open rooms)
    /// returns desktop UDP/WSS targets plus `room_key` for Opus transcoding.
    pub async fn route_browser_pcm(
        &self,
        session_id: u64,
        payload: &[u8],
    ) -> Option<([u8; ROOM_KEY_LEN], u32, Vec<SocketAddr>, Vec<WsAudioTx>)> {
        let state = self.inner.read().await;
        let (code, user_id) = state.sessions.get(&session_id)?;
        let room = state.rooms.get(code)?;

        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&user_id.to_be_bytes());
        frame.extend_from_slice(payload);

        let mut udp_targets = Vec::new();
        let mut ws_opus_targets = Vec::new();
        let is_open = room.password_hash.is_none();

        for (&uid, member) in &room.members {
            if uid == *user_id {
                continue;
            }
            if let Some(ref ws_tx) = member.ws_audio_tx {
                match member.ws_mode {
                    WsAudioMode::BrowserPcm => {
                        let _ = ws_tx.try_send(frame.clone());
                    }
                    WsAudioMode::DesktopOpus if is_open => {
                        ws_opus_targets.push(ws_tx.clone());
                    }
                    WsAudioMode::DesktopOpus => {}
                }
            }
            if is_open {
                if let Some(addr) = member.udp_addr {
                    udp_targets.push(addr);
                }
            }
        }

        if is_open && (!udp_targets.is_empty() || !ws_opus_targets.is_empty()) {
            Some((room.room_key, *user_id, udp_targets, ws_opus_targets))
        } else {
            None
        }
    }

    /// Returns true if the session is still detached (did not reconnect during grace window).
    pub async fn is_session_detached(&self, session_id: u64) -> bool {
        let state = self.inner.read().await;
        let Some((code, user_id)) = state.sessions.get(&session_id) else {
            return false;
        };
        state
            .rooms
            .get(code)
            .and_then(|r| r.members.get(user_id))
            .map(|m| m.tx.is_none())
            .unwrap_or(false)
    }

    pub async fn leave_session(&self, session_id: u64) {
        self.bridge.remove_session(session_id);
        {
            let mut state = self.inner.write().await;
            let Some((code, user_id)) = state.sessions.remove(&session_id) else {
                return;
            };

            let is_owner = state
                .rooms
                .get(&code)
                .map(|r| r.owner_id == user_id)
                .unwrap_or(false);

            if is_owner {
                if let Some(room) = state.rooms.remove(&code) {
                    for (uid, member) in room.members {
                        self.bridge.remove_session(member.session_id);
                        state.sessions.remove(&member.session_id);
                        if uid != user_id {
                            if let Some(tx) = member.tx {
                                let _ = tx.send(ServerMessage::RoomClosed {
                                    reason: "Room owner left the room.".to_string(),
                                });
                            }
                        }
                    }
                }
            } else if let Some(room) = state.rooms.get_mut(&code) {
                room.members.remove(&user_id);
                room.broadcast_except(user_id, ServerMessage::PeerLeft { user_id });
                if room.members.is_empty() {
                    state.rooms.remove(&code);
                }
            }
        }
        self.save_snapshot().await;
    }

    pub async fn set_muted(&self, session_id: u64, muted: bool) {
        let mut state = self.inner.write().await;
        let Some((code, user_id)) = state.sessions.get(&session_id).cloned() else {
            return;
        };
        if let Some(room) = state.rooms.get_mut(&code) {
            if let Some(member) = room.members.get_mut(&user_id) {
                member.muted = muted;
            }
            room.broadcast_except(user_id, ServerMessage::PeerMuted { user_id, muted });
        }
    }

    /// Registers/validates sender's NAT UDP address (with anti-hijack IP pinning and
    /// rebind rate-limiting) and returns cross-transport targets for audio forwarding.
    pub async fn register_and_route(
        &self,
        session_id: u64,
        user_id: u32,
        src: SocketAddr,
        forward: bool,
    ) -> Option<RouteTargets> {
        // Fast path under read lock when UDP endpoint is already established.
        {
            let state = self.inner.read().await;
            let (code, expected_uid) = state.sessions.get(&session_id)?;
            if *expected_uid != user_id {
                return None;
            }
            let room = state.rooms.get(code)?;
            let sender = room.members.get(&user_id)?;
            if sender.udp_addr == Some(src) {
                if !forward {
                    return Some(RouteTargets {
                        sender_user_id: user_id,
                        udp_targets: Vec::new(),
                        ws_opus_targets: Vec::new(),
                        open_room_browser_targets: None,
                    });
                }
                return Some(collect_room_targets(room, user_id));
            }
        }

        let mut state = self.inner.write().await;
        let (code, expected_uid) = state.sessions.get(&session_id)?.clone();
        if expected_uid != user_id {
            return None;
        }
        let room = state.rooms.get_mut(&code)?;
        let sender = room.members.get_mut(&user_id)?;

        // Anti-hijack protection:
        // 1. Do not allow UDP endpoint takeover while control socket is detached unless matching IP.
        if sender.tx.is_none() {
            let existing = sender.udp_addr?;
            if existing.ip() != src.ip() {
                return None;
            }
        }
        // 2. If member connected via a non-loopback TCP control IP, pin UDP source IP to match
        //    either control_ip or the initially bound UDP IP until next authenticated reconnect.
        if let Some(cip) = sender.control_ip {
            if !cip.is_loopback() && src.ip() != cip {
                return None;
            }
        }
        if let Some(existing) = sender.udp_addr {
            if existing.ip() != src.ip() {
                return None;
            }
            // Rate-limit NAT port changes on the same IP.
            if let Some(last) = sender.last_udp_rebind {
                if last.elapsed() < MIN_UDP_REBIND_INTERVAL {
                    return None;
                }
            }
        }

        sender.udp_addr = Some(src);
        sender.last_udp_rebind = Some(Instant::now());

        if !forward {
            return Some(RouteTargets {
                sender_user_id: user_id,
                udp_targets: Vec::new(),
                ws_opus_targets: Vec::new(),
                open_room_browser_targets: None,
            });
        }

        Some(collect_room_targets(room, user_id))
    }

    #[cfg(test)]
    pub async fn room_count(&self) -> usize {
        self.inner.read().await.rooms.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    const TEST_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10));
    const ATTACKER_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 99));

    #[tokio::test]
    async fn enforces_five_user_limit_and_owner_close() {
        let mgr = RoomManager::new();
        let (tx1, _rx1) = mpsc::unbounded_channel();
        let created = mgr
            .create_room("Onur".into(), Some("1234".into()), TEST_IP, tx1)
            .await
            .unwrap();
        let code = created.room_code.clone();

        let (tx_bad, _) = mpsc::unbounded_channel();
        assert!(matches!(
            mgr.join_room(
                code.clone(),
                "Bad".into(),
                Some("nope".into()),
                TEST_IP,
                tx_bad
            )
            .await,
            Err(RoomError::InvalidPassword)
        ));

        let mut rx_list = Vec::new();
        let mut session_ids = Vec::new();
        for i in 2..=5 {
            let (tx, rx) = mpsc::unbounded_channel();
            let joined = mgr
                .join_room(
                    code.clone(),
                    format!("User{i}"),
                    Some("1234".into()),
                    TEST_IP,
                    tx,
                )
                .await
                .unwrap();
            rx_list.push(rx);
            session_ids.push(joined.session_id);
        }

        let (tx6, _) = mpsc::unbounded_channel();
        assert!(matches!(
            mgr.join_room(
                code.clone(),
                "Sixth".into(),
                Some("1234".into()),
                TEST_IP,
                tx6
            )
            .await,
            Err(RoomError::Full)
        ));

        mgr.leave_session(session_ids.pop().unwrap()).await;
        let (tx_new, _) = mpsc::unbounded_channel();
        assert!(mgr
            .join_room(
                code.clone(),
                "Rejoin".into(),
                Some("1234".into()),
                TEST_IP,
                tx_new
            )
            .await
            .is_ok());

        mgr.leave_session(created.session_id).await;
        assert_eq!(mgr.room_count().await, 0);
    }

    #[tokio::test]
    async fn blocks_udp_hijack_from_different_ip() {
        let mgr = RoomManager::new();
        let (tx1, _rx1) = mpsc::unbounded_channel();
        let created = mgr
            .create_room("Host".into(), None, TEST_IP, tx1)
            .await
            .unwrap();

        let legit_src = SocketAddr::new(TEST_IP, 51000);
        assert!(mgr
            .register_and_route(created.session_id, created.user_id, legit_src, false)
            .await
            .is_some());

        // Spoofed packet from another public IP knowing (session_id, user_id) is rejected!
        let spoof_src = SocketAddr::new(ATTACKER_IP, 52000);
        assert!(mgr
            .register_and_route(created.session_id, created.user_id, spoof_src, false)
            .await
            .is_none());
    }

    #[tokio::test]
    async fn persists_and_restores_room_across_restart_with_0600_perms() {
        let tmp_path =
            std::env::temp_dir().join(format!("vox-rooms-test-{}.json", generate_session_id()));

        let mgr1 = RoomManager::load_or_new(Some(tmp_path.clone()));
        let (tx1, mut rx1) = mpsc::unbounded_channel();
        let created = mgr1
            .create_room("Onur".into(), Some("pw".into()), TEST_IP, tx1)
            .await
            .unwrap();
        let (tx2, _) = mpsc::unbounded_channel();
        let joined = mgr1
            .join_room(
                created.room_code.clone(),
                "Ahmet".into(),
                Some("pw".into()),
                TEST_IP,
                tx2,
            )
            .await
            .unwrap();
        let _ = rx1.try_recv(); // PeerJoined
        mgr1.save_snapshot().await;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&tmp_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        drop(mgr1);

        let mgr2 = RoomManager::load_or_new(Some(tmp_path.clone()));
        let (tx1_new, mut rx1_new) = mpsc::unbounded_channel();
        let resumed1 = mgr2
            .reconnect_room(
                created.room_code.clone(),
                created.session_id,
                "Onur".into(),
                false,
                TEST_IP,
                tx1_new,
            )
            .await
            .unwrap();
        assert_eq!(resumed1.room_code, created.room_code);
        assert_eq!(resumed1.user_id, created.user_id);
        assert_eq!(resumed1.room_key, created.room_key);
        assert_eq!(resumed1.peers.len(), 2);

        let (tx2_new, _) = mpsc::unbounded_channel();
        let resumed2 = mgr2
            .reconnect_room(
                created.room_code.clone(),
                joined.session_id,
                "Ahmet".into(),
                true,
                TEST_IP,
                tx2_new,
            )
            .await
            .unwrap();
        assert_eq!(resumed2.user_id, joined.user_id);
        assert_eq!(resumed2.room_key, created.room_key);

        // Host receives PeerMuted notification on peer reconnect!
        assert!(matches!(
            rx1_new.try_recv(),
            Ok(ServerMessage::PeerMuted {
                user_id: 2,
                muted: true
            })
        ));

        let _ = std::fs::remove_file(&tmp_path);
    }
}
