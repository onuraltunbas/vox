use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::constants::{MAX_CONTROL_FRAME_BYTES, ROOM_KEY_LEN};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeerInfo {
    pub user_id: u32,
    pub display_name: String,
    pub is_owner: bool,
    pub muted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    CreateRoom {
        display_name: String,
        #[serde(default)]
        password: Option<String>,
    },
    JoinRoom {
        room_code: String,
        display_name: String,
        #[serde(default)]
        password: Option<String>,
    },
    /// Seamlessly re-attaches a client to its existing room session after a
    /// brief network drop or server restart.
    ReconnectRoom {
        room_code: String,
        session_id: u64,
        display_name: String,
        #[serde(default)]
        muted: bool,
    },
    LeaveRoom,
    SetMuted {
        muted: bool,
    },
    Ping,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    RoomCreated {
        room_code: String,
        user_id: u32,
        session_id: u64,
        udp_port: u16,
        room_key: [u8; ROOM_KEY_LEN],
        has_password: bool,
        peers: Vec<PeerInfo>,
    },
    RoomJoined {
        room_code: String,
        user_id: u32,
        session_id: u64,
        udp_port: u16,
        room_key: [u8; ROOM_KEY_LEN],
        has_password: bool,
        peers: Vec<PeerInfo>,
    },
    PeerJoined {
        peer: PeerInfo,
    },
    PeerLeft {
        user_id: u32,
    },
    PeerMuted {
        user_id: u32,
        muted: bool,
    },
    RoomClosed {
        reason: String,
    },
    Error {
        code: String,
        message: String,
    },
    Pong,
}

#[derive(Debug, Error)]
pub enum FramingError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("frame too large: {0} bytes")]
    FrameTooLarge(usize),
}

#[cfg(feature = "async-io")]
pub async fn write_frame<W, T>(writer: &mut W, msg: &T) -> Result<(), FramingError>
where
    W: tokio::io::AsyncWrite + Unpin,
    T: Serialize,
{
    use tokio::io::AsyncWriteExt;

    let payload = serde_json::to_vec(msg)?;
    if payload.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(FramingError::FrameTooLarge(payload.len()));
    }
    let len = (payload.len() as u32).to_be_bytes();
    writer.write_all(&len).await?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(feature = "async-io")]
pub async fn read_frame<R, T>(reader: &mut R) -> Result<Option<T>, FramingError>
where
    R: tokio::io::AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    use tokio::io::AsyncReadExt;

    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(FramingError::Io(e)),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_CONTROL_FRAME_BYTES {
        return Err(FramingError::FrameTooLarge(len));
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    let msg = serde_json::from_slice(&payload)?;
    Ok(Some(msg))
}
