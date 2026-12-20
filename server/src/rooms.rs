use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, RwLock};
use tracing::{info, warn};
use vox_shared::{PeerInfo, ServerMessage, MAX_DISPLAY_NAME_LEN, MAX_ROOM_USERS, ROOM_KEY_LEN};

use crate::security::{
    generate_room_code, generate_room_key, generate_session_id, hash_password, verify_password,
};

pub type ControlTx = mpsc::UnboundedSender<ServerMessage>;
pub type WsAudioTx = mpsc::UnboundedSender<Vec<u8>>;

#[derive(Debug)]
pub struct Member {
    pub user_id: u32,
    pub session_id: u64,
    pub display_name: String,
    pub is_owner: bool,
    pub muted: bool,
    pub udp_addr: Option<SocketAddr>,
    pub tx: Option<ControlTx>,
    /// Optional binary audio sink for browser WebSocket participants.
    pub ws_audio_tx: Option<WsAudioTx>,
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

/// Maximum concurrent rooms allowed on the server (prevents memory exhaustion).
const MAX_ROOMS: usize = 200;

/// Maximum password length accepted.
const MAX_PASSWORD_LEN: usize = 128;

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
    /// Fast lookup from session_id -> (room_code, user_id) for UDP routing.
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
                state.sessions.insert(m.session_id, (r.code.clone(), m.user_id));
                members.insert(
                    m.user_id,
                    Member {
                        user_id: m.user_id,
                        session_id: m.session_id,
                        display_name: m.display_name,
                        is_owner: m.is_owner,
                        muted: m.muted,
                        udp_addr: None,
                        tx: None,
                        ws_audio_tx: None,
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
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

impl RoomManager {
    #[cfg(test)]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(State::default())),
            state_file: None,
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
        }
    }

    /// Persists all currently active rooms atomically so restarts are seamless.
    pub async fn save_snapshot(&self) {
        let Some(ref path) = self.state_file else {
            return;
        };
        let snap = self.inner.read().await.to_snapshot();
        if let Err(e) = write_snapshot_atomic(path, &snap) {
            warn!("Failed to persist room snapshot: {e}");
        }
    }

    pub async fn create_room(
        &self,
        display_name: String,
        password: Option<String>,
        tx: ControlTx,
    ) -> Result<JoinResult, RoomError> {
        let password_hash = match normalize_password(password) {
            Some(pw) => Some(hash_password(&pw).map_err(|_| RoomError::Internal)?),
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
                udp_addr: None,
                tx: Some(tx),
                ws_audio_tx: None,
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
        tx: ControlTx,
    ) -> Result<JoinResult, RoomError> {
        let code = room_code.trim().to_uppercase();
        let display_name = sanitize_name(&display_name);
        let password = normalize_password(password);

        let res = {
            let mut state = self.inner.write().await;
            let room = state.rooms.get(&code).ok_or(RoomError::NotFound)?;
            if room.members.len() >= MAX_ROOM_USERS {
                return Err(RoomError::Full);
            }
            if let Some(ref hash) = room.password_hash {
                let supplied = password.as_deref().unwrap_or("");
                if !verify_password(supplied, hash) {
                    return Err(RoomError::InvalidPassword);
                }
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
                udp_addr: None,
                tx: Some(tx),
                ws_audio_tx: None,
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
        // UDP address will refresh automatically on the client's next KeepAlive/Audio frame.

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

    /// Attaches a binary WebSocket audio channel for a browser participant.
    pub async fn set_ws_audio_tx(&self, session_id: u64, ws_tx: Option<WsAudioTx>) {
        let mut state = self.inner.write().await;
        let Some((code, user_id)) = state.sessions.get(&session_id).cloned() else {
            return;
        };
        if let Some(room) = state.rooms.get_mut(&code) {
            if let Some(member) = room.members.get_mut(&user_id) {
                member.ws_audio_tx = ws_tx;
            }
        }
    }

    /// Forwards a binary browser audio frame (prefixed with sender user_id BE u32)
    /// to all other browser participants in the same room.
    pub async fn forward_ws_audio(&self, session_id: u64, payload: &[u8]) {
        let state = self.inner.read().await;
        let Some((code, user_id)) = state.sessions.get(&session_id) else {
            return;
        };
        let Some(room) = state.rooms.get(code) else {
            return;
        };
        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&user_id.to_be_bytes());
        frame.extend_from_slice(payload);
        for (uid, member) in &room.members {
            if *uid != *user_id {
                if let Some(ws_tx) = &member.ws_audio_tx {
                    let _ = ws_tx.send(frame.clone());
                }
            }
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

    /// Registers/updates sender's NAT UDP address and returns peer UDP targets
    /// for forwarding when the packet is an audio frame.
    pub async fn register_and_targets(
        &self,
        session_id: u64,
        user_id: u32,
        src: SocketAddr,
        forward: bool,
    ) -> Option<Vec<SocketAddr>> {
        if forward {
            let state = self.inner.read().await;
            let (code, expected_uid) = state.sessions.get(&session_id)?;
            if *expected_uid != user_id {
                return None;
            }
            let room = state.rooms.get(code)?;
            let sender = room.members.get(&user_id)?;
            if sender.udp_addr == Some(src) {
                let targets = room
                    .members
                    .iter()
                    .filter(|(uid, _)| **uid != user_id)
                    .filter_map(|(_, m)| m.udp_addr)
                    .collect();
                return Some(targets);
            }
        }

        let mut state = self.inner.write().await;
        let (code, expected_uid) = state.sessions.get(&session_id)?.clone();
        if expected_uid != user_id {
            return None;
        }
        let room = state.rooms.get_mut(&code)?;
        let sender = room.members.get_mut(&user_id)?;
        sender.udp_addr = Some(src);

        if !forward {
            return Some(Vec::new());
        }

        let targets = room
            .members
            .iter()
            .filter(|(uid, _)| **uid != user_id)
            .filter_map(|(_, m)| m.udp_addr)
            .collect();
        Some(targets)
    }

    #[cfg(test)]
    pub async fn room_count(&self) -> usize {
        self.inner.read().await.rooms.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn enforces_five_user_limit_and_owner_close() {
        let mgr = RoomManager::new();
        let (tx1, _rx1) = mpsc::unbounded_channel();
        let created = mgr
            .create_room("Onur".into(), Some("1234".into()), tx1)
            .await
            .unwrap();
        let code = created.room_code.clone();

        let (tx_bad, _) = mpsc::unbounded_channel();
        assert!(matches!(
            mgr.join_room(code.clone(), "Bad".into(), Some("nope".into()), tx_bad)
                .await,
            Err(RoomError::InvalidPassword)
        ));

        let mut rx_list = Vec::new();
        let mut session_ids = Vec::new();
        for i in 2..=5 {
            let (tx, rx) = mpsc::unbounded_channel();
            let joined = mgr
                .join_room(code.clone(), format!("User{i}"), Some("1234".into()), tx)
                .await
                .unwrap();
            rx_list.push(rx);
            session_ids.push(joined.session_id);
        }

        let (tx6, _) = mpsc::unbounded_channel();
        assert!(matches!(
            mgr.join_room(code.clone(), "Sixth".into(), Some("1234".into()), tx6)
                .await,
            Err(RoomError::Full)
        ));

        mgr.leave_session(session_ids.pop().unwrap()).await;
        let (tx_new, _) = mpsc::unbounded_channel();
        assert!(mgr
            .join_room(code.clone(), "Rejoin".into(), Some("1234".into()), tx_new)
            .await
            .is_ok());

        mgr.leave_session(created.session_id).await;
        assert_eq!(mgr.room_count().await, 0);
    }

    #[tokio::test]
    async fn persists_and_restores_room_across_restart() {
        let tmp_path = std::env::temp_dir().join(format!(
            "vox-rooms-test-{}.json",
            generate_session_id()
        ));

        let mgr1 = RoomManager::load_or_new(Some(tmp_path.clone()));
        let (tx1, _) = mpsc::unbounded_channel();
        let created = mgr1
            .create_room("Onur".into(), Some("pw".into()), tx1)
            .await
            .unwrap();
        let (tx2, _) = mpsc::unbounded_channel();
        let joined = mgr1
            .join_room(created.room_code.clone(), "Ahmet".into(), Some("pw".into()), tx2)
            .await
            .unwrap();
        mgr1.save_snapshot().await;
        drop(mgr1);

        // Simulate server restart with a brand new RoomManager loading snapshot.
        let mgr2 = RoomManager::load_or_new(Some(tmp_path.clone()));
        let (tx1_new, _) = mpsc::unbounded_channel();
        let resumed1 = mgr2
            .reconnect_room(
                created.room_code.clone(),
                created.session_id,
                "Onur".into(),
                false,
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
                tx2_new,
            )
            .await
            .unwrap();
        assert_eq!(resumed2.user_id, joined.user_id);
        assert_eq!(resumed2.room_key, created.room_key);

        let _ = std::fs::remove_file(&tmp_path);
    }
}
