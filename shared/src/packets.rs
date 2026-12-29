use chacha20poly1305::{
    aead::{Aead, KeyInit, Payload},
    ChaCha20Poly1305, Key, Nonce,
};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::constants::{ROOM_KEY_LEN, VOICE_HEADER_LEN, VOICE_MAGIC, VOICE_VERSION};

#[derive(Debug, Error)]
pub enum PacketError {
    #[error("packet too short: {0} bytes")]
    TooShort(usize),
    #[error("invalid packet magic or version")]
    InvalidHeader,
    #[error("unknown packet type: {0}")]
    UnknownType(u8),
    #[error("encryption failed")]
    EncryptFailed,
    #[error("decryption or authentication failed")]
    DecryptFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum VoicePacketType {
    /// Encrypted Opus voice frame.
    Audio = 0x01,
    /// Authenticated keep-alive / UDP NAT hole-punch probe packet.
    KeepAlive = 0x02,
    /// Server UDP reachability acknowledgement (24-byte header echo).
    KeepAliveAck = 0x03,
}

impl TryFrom<u8> for VoicePacketType {
    type Error = PacketError;

    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0x01 => Ok(Self::Audio),
            0x02 => Ok(Self::KeepAlive),
            0x03 => Ok(Self::KeepAliveAck),
            other => Err(PacketError::UnknownType(other)),
        }
    }
}

pub const FLAG_SPEAKING: u8 = 0x01;

/// Cleartext 24-byte header parsed by the SFU relay server for routing
/// without ever needing to decrypt the audio payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VoiceHeader {
    pub packet_type: VoicePacketType,
    pub flags: u8,
    pub session_id: u64,
    pub user_id: u32,
    pub sequence: u32,
    pub timestamp: u32,
}

impl VoiceHeader {
    pub fn write_to(&self, out: &mut [u8; VOICE_HEADER_LEN]) {
        out[0] = VOICE_MAGIC;
        out[1] = VOICE_VERSION;
        out[2] = self.packet_type as u8;
        out[3] = self.flags;
        out[4..12].copy_from_slice(&self.session_id.to_be_bytes());
        out[12..16].copy_from_slice(&self.user_id.to_be_bytes());
        out[16..20].copy_from_slice(&self.sequence.to_be_bytes());
        out[20..24].copy_from_slice(&self.timestamp.to_be_bytes());
    }

    pub fn to_bytes(&self) -> [u8; VOICE_HEADER_LEN] {
        let mut out = [0u8; VOICE_HEADER_LEN];
        self.write_to(&mut out);
        out
    }

    pub fn parse(buf: &[u8]) -> Result<Self, PacketError> {
        if buf.len() < VOICE_HEADER_LEN {
            return Err(PacketError::TooShort(buf.len()));
        }
        if buf[0] != VOICE_MAGIC || buf[1] != VOICE_VERSION {
            return Err(PacketError::InvalidHeader);
        }
        let packet_type = VoicePacketType::try_from(buf[2])?;
        let flags = buf[3];
        let session_id = u64::from_be_bytes(buf[4..12].try_into().unwrap());
        let user_id = u32::from_be_bytes(buf[12..16].try_into().unwrap());
        let sequence = u32::from_be_bytes(buf[16..20].try_into().unwrap());
        let timestamp = u32::from_be_bytes(buf[20..24].try_into().unwrap());
        Ok(Self {
            packet_type,
            flags,
            session_id,
            user_id,
            sequence,
            timestamp,
        })
    }

    /// Derives a domain-separated 96-bit ChaCha20-Poly1305 nonce incorporating
    /// `packet_type`, `user_id`, `sequence`, and `timestamp` (epoch/sample counter)
    /// so `Audio` and `KeepAlive` streams can never collide even at sequence 0.
    pub fn nonce(&self) -> [u8; 12] {
        let mut n = [0u8; 12];
        let uid_bytes = self.user_id.to_be_bytes();
        n[0] = self.packet_type as u8 ^ uid_bytes[0];
        n[1..4].copy_from_slice(&uid_bytes[1..4]);
        n[4..8].copy_from_slice(&self.sequence.to_be_bytes());
        n[8..12].copy_from_slice(&self.timestamp.to_be_bytes());
        n
    }
}

/// Cipher wrapper for encrypting/decrypting room voice packets with AEAD
/// (ChaCha20-Poly1305), binding the 24-byte header as associated data (AAD).
#[derive(Clone)]
pub struct RoomCipher {
    cipher: ChaCha20Poly1305,
}

impl RoomCipher {
    pub fn new(key: &[u8; ROOM_KEY_LEN]) -> Self {
        Self {
            cipher: ChaCha20Poly1305::new(Key::from_slice(key)),
        }
    }

    pub fn encrypt_packet(
        &self,
        header: &VoiceHeader,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, PacketError> {
        let hdr = header.to_bytes();
        let nonce_bytes = header.nonce();
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = self
            .cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext,
                    aad: &hdr,
                },
            )
            .map_err(|_| PacketError::EncryptFailed)?;

        let mut packet = Vec::with_capacity(VOICE_HEADER_LEN + ciphertext.len());
        packet.extend_from_slice(&hdr);
        packet.extend_from_slice(&ciphertext);
        Ok(packet)
    }

    pub fn decrypt_packet(&self, packet: &[u8]) -> Result<(VoiceHeader, Vec<u8>), PacketError> {
        let header = VoiceHeader::parse(packet)?;
        let hdr = &packet[..VOICE_HEADER_LEN];
        let ciphertext = &packet[VOICE_HEADER_LEN..];
        let nonce_bytes = header.nonce();
        let nonce = Nonce::from_slice(&nonce_bytes);
        let plaintext = self
            .cipher
            .decrypt(
                nonce,
                Payload {
                    msg: ciphertext,
                    aad: hdr,
                },
            )
            .map_err(|_| PacketError::DecryptFailed)?;
        Ok((header, plaintext))
    }
}

/// Derives a client-side zero-knowledge E2EE key by mixing the room code and
/// user passphrase into the session key using domain-separated SHA-256.
/// When a passphrase is set, even the relay server cannot decrypt voice frames.
pub fn derive_e2ee_room_key(
    base_key: &[u8; ROOM_KEY_LEN],
    room_code: &str,
    passphrase: &str,
) -> [u8; ROOM_KEY_LEN] {
    let mut hasher = Sha256::new();
    hasher.update(b"VOX-E2EE-V1:");
    hasher.update(base_key);
    hasher.update(b":");
    hasher.update(room_code.trim().to_uppercase().as_bytes());
    hasher.update(b":");
    hasher.update(passphrase.trim().as_bytes());
    let digest = hasher.finalize();
    let mut out = [0u8; ROOM_KEY_LEN];
    out.copy_from_slice(&digest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audio_and_keepalive_never_share_nonce() {
        let audio = VoiceHeader {
            packet_type: VoicePacketType::Audio,
            flags: 0,
            session_id: 99,
            user_id: 1,
            sequence: 0,
            timestamp: 0,
        };
        let ka = VoiceHeader {
            packet_type: VoicePacketType::KeepAlive,
            ..audio
        };
        assert_ne!(audio.nonce(), ka.nonce());
    }

    #[test]
    fn e2ee_key_derivation_hides_audio_from_server_key() {
        let server_key = [7u8; ROOM_KEY_LEN];
        let e2ee_a = derive_e2ee_room_key(&server_key, "A7K92P", "my-secret");
        let e2ee_b = derive_e2ee_room_key(&server_key, "a7k92p", "my-secret");
        assert_eq!(e2ee_a, e2ee_b);
        assert_ne!(e2ee_a, server_key);

        let hdr = VoiceHeader {
            packet_type: VoicePacketType::Audio,
            flags: FLAG_SPEAKING,
            session_id: 11,
            user_id: 1,
            sequence: 1,
            timestamp: 960,
        };
        let pkt = RoomCipher::new(&e2ee_a)
            .encrypt_packet(&hdr, b"secret-voice")
            .unwrap();
        // Server-only key cannot decrypt client E2EE audio.
        assert!(RoomCipher::new(&server_key).decrypt_packet(&pkt).is_err());
        // Matching peer decrypts cleanly.
        assert_eq!(
            RoomCipher::new(&e2ee_b).decrypt_packet(&pkt).unwrap().1,
            b"secret-voice"
        );
    }

    #[test]
    fn roundtrip_encrypt_decrypt() {
        let key = [42u8; ROOM_KEY_LEN];
        let cipher = RoomCipher::new(&key);
        let header = VoiceHeader {
            packet_type: VoicePacketType::Audio,
            flags: FLAG_SPEAKING,
            session_id: 0x0102_0304_0506_0708,
            user_id: 7,
            sequence: 123,
            timestamp: 960 * 123,
        };
        let opus_frame = b"fake-opus-payload-bytes";
        let packet = cipher.encrypt_packet(&header, opus_frame).unwrap();
        let (parsed, decoded) = cipher.decrypt_packet(&packet).unwrap();
        assert_eq!(parsed, header);
        assert_eq!(decoded, opus_frame);
    }

    #[test]
    fn rejects_tampered_header() {
        let key = [9u8; ROOM_KEY_LEN];
        let cipher = RoomCipher::new(&key);
        let header = VoiceHeader {
            packet_type: VoicePacketType::Audio,
            flags: 0,
            session_id: 1,
            user_id: 2,
            sequence: 3,
            timestamp: 4,
        };
        let mut packet = cipher.encrypt_packet(&header, b"hello").unwrap();
        // Flip a bit in user_id (AAD)
        packet[15] ^= 0x01;
        assert!(matches!(
            cipher.decrypt_packet(&packet),
            Err(PacketError::DecryptFailed)
        ));
    }
}
