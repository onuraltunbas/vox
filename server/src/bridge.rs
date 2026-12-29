use std::collections::HashMap;
use std::sync::Mutex;

use audiopus::{
    coder::{Decoder, Encoder},
    Application, Bitrate, Channels, SampleRate,
};
use vox_shared::{
    RoomCipher, VoiceHeader, VoicePacketType, FLAG_SPEAKING, FRAME_SIZE, OPUS_BITRATE, ROOM_KEY_LEN,
};

/// 16 kHz 20 ms mono frame sample count (16_000 * 0.020 = 320 samples = 640 bytes Int16 LE).
pub const BROWSER_PCM_SAMPLES: usize = FRAME_SIZE / 3;

struct SenderCodec {
    decoder: Decoder,
    encoder: Encoder,
    prev_16k_sample: f32,
    pcm_48k: Vec<f32>,
    opus_out: [u8; 512],
    seq: u32,
    ts: u32,
}

impl SenderCodec {
    fn new(seed: u32) -> Option<Self> {
        let decoder = Decoder::new(SampleRate::Hz48000, Channels::Mono).ok()?;
        let mut encoder =
            Encoder::new(SampleRate::Hz48000, Channels::Mono, Application::Voip).ok()?;
        let _ = encoder.set_bitrate(Bitrate::BitsPerSecond(OPUS_BITRATE));
        let _ = encoder.set_inband_fec(true);
        let _ = encoder.set_packet_loss_perc(20);
        Some(Self {
            decoder,
            encoder,
            prev_16k_sample: 0.0,
            pcm_48k: vec![0.0f32; FRAME_SIZE],
            opus_out: [0u8; 512],
            seq: seed ^ 0xA5A5_5A5A,
            ts: seed.wrapping_mul(FRAME_SIZE as u32),
        })
    }
}

/// Bridges encrypted 48 kHz Opus packets (desktop UDP/WSS) and 16 kHz Int16 PCM
/// frames (browser `/app/`) in open (non-E2EE) rooms.
/// In password-protected E2EE rooms the server does not possess the client-derived
/// key, so transcoding is intentionally skipped to preserve zero-knowledge privacy.
#[derive(Default)]
pub struct AudioBridge {
    codecs: Mutex<HashMap<u64, SenderCodec>>,
}

impl AudioBridge {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn remove_session(&self, session_id: u64) {
        if let Ok(mut map) = self.codecs.lock() {
            map.remove(&session_id);
        }
    }

    /// Decrypts a desktop Opus packet with the open room's key, decodes 48 kHz mono,
    /// downsamples 3:1 with boxcar anti-alias filtering to 16 kHz Int16 LE, and prefixes
    /// `[user_id: u32 BE]`.
    pub fn opus_to_browser_pcm(
        &self,
        room_key: &[u8; ROOM_KEY_LEN],
        packet: &[u8],
    ) -> Option<Vec<u8>> {
        let cipher = RoomCipher::new(room_key);
        let (hdr, opus_bytes) = cipher.decrypt_packet(packet).ok()?;
        if hdr.packet_type != VoicePacketType::Audio {
            return None;
        }

        let mut map = self.codecs.lock().ok()?;
        if map.len() > 1024 {
            map.clear();
        }
        let codec = match map.entry(hdr.session_id) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(SenderCodec::new(hdr.session_id as u32)?)
            }
        };

        let decoded = codec
            .decoder
            .decode_float(Some(opus_bytes.as_slice()), &mut codec.pcm_48k[..], false)
            .ok()?;
        let samples = &codec.pcm_48k[..decoded.min(FRAME_SIZE)];
        let out_samples = samples.len() / 3;
        let mut frame = Vec::with_capacity(4 + out_samples * 2);
        frame.extend_from_slice(&hdr.user_id.to_be_bytes());
        for tri in samples.as_chunks::<3>().0 {
            let avg = ((tri[0] + tri[1] + tri[2]) / 3.0).clamp(-1.0, 1.0);
            let s = (avg * i16::MAX as f32) as i16;
            frame.extend_from_slice(&s.to_le_bytes());
        }
        Some(frame)
    }

    /// Upsamples a browser 16 kHz Int16 LE frame (320 samples = 20 ms) to 48 kHz mono
    /// using linear interpolation, encodes Opus, and encrypts with the open room's key.
    pub fn browser_pcm_to_opus(
        &self,
        room_key: &[u8; ROOM_KEY_LEN],
        session_id: u64,
        user_id: u32,
        pcm16_le: &[u8],
    ) -> Option<Vec<u8>> {
        if pcm16_le.len() < BROWSER_PCM_SAMPLES * 2 {
            return None;
        }
        let mut map = self.codecs.lock().ok()?;
        if map.len() > 1024 {
            map.clear();
        }
        let codec = match map.entry(session_id) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(SenderCodec::new(session_id as u32)?)
            }
        };

        let mut prev = codec.prev_16k_sample;
        for (i, &[b0, b1]) in pcm16_le
            .as_chunks::<2>()
            .0
            .iter()
            .take(BROWSER_PCM_SAMPLES)
            .enumerate()
        {
            let cur = i16::from_le_bytes([b0, b1]) as f32 / 32768.0;
            let base = i * 3;
            codec.pcm_48k[base] = prev + (cur - prev) * (1.0 / 3.0);
            codec.pcm_48k[base + 1] = prev + (cur - prev) * (2.0 / 3.0);
            codec.pcm_48k[base + 2] = cur;
            prev = cur;
        }
        codec.prev_16k_sample = prev;

        let n = codec
            .encoder
            .encode_float(&codec.pcm_48k[..FRAME_SIZE], &mut codec.opus_out)
            .ok()?;

        let hdr = VoiceHeader {
            packet_type: VoicePacketType::Audio,
            flags: FLAG_SPEAKING,
            session_id,
            user_id,
            sequence: codec.seq,
            timestamp: codec.ts,
        };
        codec.seq = codec.seq.wrapping_add(1);
        codec.ts = codec.ts.wrapping_add(FRAME_SIZE as u32);

        let cipher = RoomCipher::new(room_key);
        cipher.encrypt_packet(&hdr, &codec.opus_out[..n]).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_browser_pcm_and_desktop_opus() {
        let bridge = AudioBridge::new();
        let key = [0x33u8; ROOM_KEY_LEN];
        // Generate a 20 ms 400 Hz sine wave at 16 kHz Int16 LE (320 samples = 640 bytes).
        let mut pcm_in = Vec::with_capacity(BROWSER_PCM_SAMPLES * 2);
        for i in 0..BROWSER_PCM_SAMPLES {
            let t = i as f32 / 16_000.0;
            let s = ((2.0 * std::f32::consts::PI * 400.0 * t).sin() * 12_000.0) as i16;
            pcm_in.extend_from_slice(&s.to_le_bytes());
        }

        let opus_pkt = bridge
            .browser_pcm_to_opus(&key, 777, 2, &pcm_in)
            .expect("encode browser PCM to Opus");
        let browser_frame = bridge
            .opus_to_browser_pcm(&key, &opus_pkt)
            .expect("decode Opus back to browser PCM");
        assert_eq!(browser_frame.len(), 4 + BROWSER_PCM_SAMPLES * 2);
        assert_eq!(&browser_frame[0..4], &2u32.to_be_bytes());
    }
}
