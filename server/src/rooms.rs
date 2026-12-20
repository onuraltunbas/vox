use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::sync::{mpsc, RwLock};
use vox_shared::{PeerInfo, ServerMessage, MAX_DISPLAY_NAME_LEN, MAX_ROOM_USERS, ROOM_KEY_LEN};

use crate::security::{generate_room_code, generate_room_key, generate_session_id, hash_password, verify_password};

pub type ControlTx = mpsc::UnboundedSender<ServerMessage>;

#[derive(Debug)]
pub struct Member {
    pub user_id: u32,
    pub session_id: u64,
    pub display_name: String,
    pub is_owner: bool,
    pub muted: bool,
    pub udp_addr: Option<SocketAddr>,
    pub tx: ControlTx,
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
                let _ = member.tx.send(msg.clone());
            }
        }
    }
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

#[derive(Clone, Default)]
pub struct RoomManager {
    inner: Arc<RwLock<State>>,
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

impl RoomManager {
    pub fn new() -> Self {
        Self::default()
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
            tx,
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

        Ok(JoinResult {
            room_code: code,
            user_id,
            session_id,
            room_key,
            has_password,
            peers,
        })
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

        // Verify password before holding write lock if needed? Read first, then lock for write.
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
            tx,
        };
        let peer_info = member.peer_info();
        room.broadcast_except(user_id, ServerMessage::PeerJoined { peer: peer_info });
        room.members.insert(user_id, member);

        let room_key = room.room_key;
        let has_password = room.password_hash.is_some();
        let peers = room.peers();
        state.sessions.insert(session_id, (code.clone(), user_id));

        Ok(JoinResult {
            room_code: code,
            user_id,
            session_id,
            room_key,
            has_password,
            peers,
        })
    }

    pub async fn leave_session(&self, session_id: u64) {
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
                        let _ = member.tx.send(ServerMessage::RoomClosed {
                            reason: "Room owner left the room.".to_string(),
                        });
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
        // Fast path: check if UDP addr already matches under read lock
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

        // Wrong password rejected
        let (tx_bad, _) = mpsc::unbounded_channel();
        assert!(matches!(
            mgr.join_room(code.clone(), "Bad".into(), Some("nope".into()), tx_bad)
                .await,
            Err(RoomError::InvalidPassword)
        ));

        // Fill remaining 4 slots (total 5)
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

        // 6th user rejected
        let (tx6, _) = mpsc::unbounded_channel();
        assert!(matches!(
            mgr.join_room(code.clone(), "Sixth".into(), Some("1234".into()), tx6)
                .await,
            Err(RoomError::Full)
        ));

        // Leave 1 non-owner -> slot reopens
        mgr.leave_session(session_ids.pop().unwrap()).await;
        let (tx_new, _) = mpsc::unbounded_channel();
        assert!(mgr
            .join_room(code.clone(), "Rejoin".into(), Some("1234".into()), tx_new)
            .await
            .is_ok());

        // Owner leaves -> room closes
        mgr.leave_session(created.session_id).await;
        assert_eq!(mgr.room_count().await, 0);
    }
}
