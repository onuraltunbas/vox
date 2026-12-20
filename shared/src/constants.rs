/// Audio sample rate in Hz (Opus native VoIP rate).
pub const SAMPLE_RATE: u32 = 48_000;

/// Mono capture and network transport for natural, low-bandwidth voice.
pub const CHANNELS: usize = 1;

/// Frame duration in milliseconds.
pub const FRAME_DURATION_MS: u32 = 20;

/// Samples per 20 ms frame at 48 kHz (48_000 * 0.020 = 960).
pub const FRAME_SIZE: usize = (SAMPLE_RATE * FRAME_DURATION_MS / 1000) as usize;

/// Target Opus bitrate in bits per second (tuned for clear speech on weak links).
pub const OPUS_BITRATE: i32 = 32_000;

/// Fixed room capacity (owner + up to 4 peers).
pub const MAX_ROOM_USERS: usize = 5;

/// Auto-generated room code length.
pub const ROOM_CODE_LEN: usize = 6;

/// Unambiguous uppercase alphanumeric alphabet (excludes O, 0, I, 1).
pub const ROOM_CODE_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

/// Default server control (TCP) and voice (UDP) ports.
pub const DEFAULT_UDP_PORT: u16 = 40_000;
pub const DEFAULT_CONTROL_PORT: u16 = 40_001;

/// Maximum serialized control frame size (64 KiB).
pub const MAX_CONTROL_FRAME_BYTES: usize = 65_536;

/// Maximum UDP packet size expected on the voice socket.
pub const MAX_UDP_PACKET_BYTES: usize = 1_500;

/// Voice wire protocol magic and version bytes.
pub const VOICE_MAGIC: u8 = 0x56; // 'V'
pub const VOICE_VERSION: u8 = 0x01;

/// Header size for voice UDP packets (bytes).
pub const VOICE_HEADER_LEN: usize = 24;

/// Size of room symmetric key in bytes (ChaCha20-Poly1305 = 256-bit).
pub const ROOM_KEY_LEN: usize = 32;

/// Maximum display name length in characters.
pub const MAX_DISPLAY_NAME_LEN: usize = 24;
