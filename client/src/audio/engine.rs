use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use audiopus::{
    coder::{Decoder, Encoder},
    Application, Channels, SampleRate,
};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{SampleFormat, Stream, StreamConfig};
use crossbeam_channel::{bounded, Receiver, Sender};
use tokio::net::UdpSocket;
use tracing::{debug, info, warn};
use vox_shared::{
    FLAG_SPEAKING, FRAME_SIZE, MAX_UDP_PACKET_BYTES, OPUS_BITRATE, RoomCipher, SAMPLE_RATE,
    VoiceHeader, VoicePacketType,
};

use super::dsp::VoiceProcessor;
use super::jitter::{JitterBuffer, PopResult};
use super::mixer::{mix_frames, rms_level};

/// Lists available OS input (microphone) and output (speaker/headset) device names.
pub fn list_audio_devices() -> (Vec<String>, Vec<String>) {
    let host = cpal::default_host();
    let inputs = host
        .input_devices()
        .map(|it| it.filter_map(|d| d.name().ok()).collect())
        .unwrap_or_default();
    let outputs = host
        .output_devices()
        .map(|it| it.filter_map(|d| d.name().ok()).collect())
        .unwrap_or_default();
    (inputs, outputs)
}

/// Shared audio control & telemetry state read by the UI at 60 fps with zero locks
/// inside heavy DSP loops.
pub struct AudioSharedState {
    pub self_muted: AtomicBool,
    pub ai_denoise: AtomicBool,
    pub echo_suppression: AtomicBool,
    pub remote_speaking: AtomicBool,
    pub self_level_bits: AtomicU32,
    pub last_rms_bits: AtomicU32,
    pub vad_prob_bits: AtomicU32,
    pub gate_open: AtomicBool,
    // Network & audio telemetry counters (displayed in Debug window; never contains server IP)
    pub tx_packets: AtomicU64,
    pub tx_bytes: AtomicU64,
    pub tx_dropped: AtomicU64,
    pub rx_packets: AtomicU64,
    pub rx_bytes: AtomicU64,
    pub rx_decrypt_errors: AtomicU64,
    pub rx_plc_frames: AtomicU64,
    pub play_underruns: AtomicU64,
    pub play_overruns: AtomicU64,
    pub last_opus_bytes: AtomicU32,
    pub active_mix_peers: AtomicU32,
    pub input_rate_hz: AtomicU32,
    pub input_channels: AtomicU32,
    pub output_rate_hz: AtomicU32,
    pub output_channels: AtomicU32,
    pub input_format: Mutex<String>,
    pub output_format: Mutex<String>,
    pub active_in_name: Mutex<String>,
    pub active_out_name: Mutex<String>,
    pub input_device: Mutex<Option<String>>,
    pub output_device: Mutex<Option<String>>,
    pub peer_gains: Mutex<HashMap<u32, f32>>,
    pub peer_mutes: Mutex<HashMap<u32, bool>>,
    pub master_gain: Mutex<f32>,
    /// Last speaking timestamp per user_id (including self).
    pub last_spoke: Mutex<HashMap<u32, Instant>>,
}

impl AudioSharedState {
    pub fn new(master_gain: f32) -> Self {
        Self {
            self_muted: AtomicBool::new(false),
            ai_denoise: AtomicBool::new(true),
            echo_suppression: AtomicBool::new(true),
            remote_speaking: AtomicBool::new(false),
            self_level_bits: AtomicU32::new(0.0f32.to_bits()),
            last_rms_bits: AtomicU32::new(0.0f32.to_bits()),
            vad_prob_bits: AtomicU32::new(0.0f32.to_bits()),
            gate_open: AtomicBool::new(false),
            tx_packets: AtomicU64::new(0),
            tx_bytes: AtomicU64::new(0),
            tx_dropped: AtomicU64::new(0),
            rx_packets: AtomicU64::new(0),
            rx_bytes: AtomicU64::new(0),
            rx_decrypt_errors: AtomicU64::new(0),
            rx_plc_frames: AtomicU64::new(0),
            play_underruns: AtomicU64::new(0),
            play_overruns: AtomicU64::new(0),
            last_opus_bytes: AtomicU32::new(0),
            active_mix_peers: AtomicU32::new(0),
            input_rate_hz: AtomicU32::new(0),
            input_channels: AtomicU32::new(0),
            output_rate_hz: AtomicU32::new(0),
            output_channels: AtomicU32::new(0),
            input_format: Mutex::new("-".to_string()),
            output_format: Mutex::new("-".to_string()),
            active_in_name: Mutex::new("-".to_string()),
            active_out_name: Mutex::new("-".to_string()),
            input_device: Mutex::new(None),
            output_device: Mutex::new(None),
            peer_gains: Mutex::new(HashMap::new()),
            peer_mutes: Mutex::new(HashMap::new()),
            master_gain: Mutex::new(master_gain),
            last_spoke: Mutex::new(HashMap::new()),
        }
    }

    pub fn set_self_level(&self, rms: f32) {
        self.self_level_bits.store(rms.clamp(0.0, 1.0).to_bits(), Ordering::Relaxed);
    }

    pub fn self_level(&self) -> f32 {
        f32::from_bits(self.self_level_bits.load(Ordering::Relaxed))
    }

    pub fn last_rms(&self) -> f32 {
        f32::from_bits(self.last_rms_bits.load(Ordering::Relaxed))
    }

    pub fn vad_prob(&self) -> f32 {
        f32::from_bits(self.vad_prob_bits.load(Ordering::Relaxed))
    }

    pub fn reset_stream_counters(&self) {
        self.tx_packets.store(0, Ordering::Relaxed);
        self.tx_bytes.store(0, Ordering::Relaxed);
        self.tx_dropped.store(0, Ordering::Relaxed);
        self.rx_packets.store(0, Ordering::Relaxed);
        self.rx_bytes.store(0, Ordering::Relaxed);
        self.rx_decrypt_errors.store(0, Ordering::Relaxed);
        self.rx_plc_frames.store(0, Ordering::Relaxed);
        self.play_underruns.store(0, Ordering::Relaxed);
        self.play_overruns.store(0, Ordering::Relaxed);
        self.last_opus_bytes.store(0, Ordering::Relaxed);
        self.active_mix_peers.store(0, Ordering::Relaxed);
    }

    pub fn set_devices(&self, input: Option<String>, output: Option<String>) {
        if let Ok(mut i) = self.input_device.lock() {
            *i = input;
        }
        if let Ok(mut o) = self.output_device.lock() {
            *o = output;
        }
    }

    pub fn set_peer_gain(&self, user_id: u32, gain: f32) {
        if let Ok(mut g) = self.peer_gains.lock() {
            g.insert(user_id, gain.clamp(0.0, 1.5));
        }
    }

    pub fn set_peer_mute(&self, user_id: u32, muted: bool) {
        if let Ok(mut m) = self.peer_mutes.lock() {
            m.insert(user_id, muted);
        }
    }

    pub fn set_master_gain(&self, gain: f32) {
        if let Ok(mut m) = self.master_gain.lock() {
            *m = gain.clamp(0.0, 1.5);
        }
    }

    pub fn mark_speaking(&self, user_id: u32) {
        if let Ok(mut map) = self.last_spoke.lock() {
            map.insert(user_id, Instant::now());
        }
    }

    pub fn is_speaking(&self, user_id: u32) -> bool {
        self.last_spoke
            .lock()
            .ok()
            .and_then(|m| m.get(&user_id).copied())
            .map(|t| t.elapsed() < Duration::from_millis(260))
            .unwrap_or(false)
    }
}

struct PeerDecoder {
    decoder: Decoder,
    jitter: JitterBuffer,
    pcm: Vec<f32>,
}

impl PeerDecoder {
    fn new() -> Result<Self> {
        let decoder = Decoder::new(SampleRate::Hz48000, Channels::Mono)?;
        Ok(Self {
            decoder,
            jitter: JitterBuffer::new(2, 10),
            pcm: vec![0.0f32; FRAME_SIZE],
        })
    }
}

/// Linear resampler from arbitrary source sample rate to 48 kHz mono chunks of 960 samples.
struct FrameResampler {
    ratio: f64,
    pos: f64,
    buf: Vec<f32>,
    out_frame: Vec<f32>,
}

impl FrameResampler {
    fn new(input_rate: u32) -> Self {
        Self {
            ratio: input_rate as f64 / SAMPLE_RATE as f64,
            pos: 0.0,
            buf: Vec::with_capacity(FRAME_SIZE * 2),
            out_frame: Vec::with_capacity(FRAME_SIZE),
        }
    }

    fn push_mono(&mut self, samples: &[f32], mut on_frame: impl FnMut(&[f32])) {
        self.buf.extend_from_slice(samples);
        while (self.pos + 1.0) < self.buf.len() as f64 {
            let idx = self.pos as usize;
            let frac = (self.pos - idx as f64) as f32;
            let s0 = self.buf[idx];
            let s1 = self.buf[idx + 1];
            self.out_frame.push(s0 + (s1 - s0) * frac);
            self.pos += self.ratio;
            if self.out_frame.len() == FRAME_SIZE {
                on_frame(&self.out_frame);
                self.out_frame.clear();
            }
        }
        let consumed = self.pos.floor() as usize;
        if consumed > 0 && consumed <= self.buf.len() {
            self.buf.drain(..consumed);
            self.pos -= consumed as f64;
        }
    }
}

pub struct VoiceEngine {
    stop: Arc<AtomicBool>,
    _device_thread: std::thread::JoinHandle<()>,
}

impl VoiceEngine {
    /// Starts a WSS/443 fallback voice engine (16 kHz mono Int16 PCM over encrypted TLS
    /// WebSocket). Works on eduroam/corporate networks where UDP is blocked and interoperates
    /// directly with the browser client (`/app/`).
    pub fn start_ws_pcm(
        user_id: u32,
        shared: Arc<AudioSharedState>,
        ws_out_tx: tokio::sync::mpsc::Sender<Vec<u8>>,
        ws_in_rx: Receiver<(u32, Vec<u8>)>,
    ) -> Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let (cap_tx, cap_rx): (Sender<Vec<f32>>, Receiver<Vec<f32>>) = bounded(32);
        let (play_tx, play_rx): (Sender<Vec<f32>>, Receiver<Vec<f32>>) = bounded(16);

        let device_thread = {
            let stop = stop.clone();
            let shared_dev = shared.clone();
            let preferred_in = shared.input_device.lock().ok().and_then(|g| g.clone());
            let preferred_out = shared.output_device.lock().ok().and_then(|g| g.clone());
            std::thread::Builder::new()
                .name("vox-cpal-ws".into())
                .spawn(move || {
                    let mut in_err = Arc::new(AtomicBool::new(false));
                    let mut out_err = Arc::new(AtomicBool::new(false));

                    let open_in = |flag: Arc<AtomicBool>, tx: Sender<Vec<f32>>| -> Option<Stream> {
                        let host = cpal::default_host();
                        let dev = preferred_in
                            .as_deref()
                            .and_then(|n| {
                                host.input_devices()
                                    .ok()
                                    .and_then(|mut it| it.find(|d| d.name().ok().as_deref() == Some(n)))
                            })
                            .or_else(|| host.default_input_device())?;
                        let stream = start_input_stream(&dev, tx, flag).ok()?;
                        let _ = stream.play();
                        Some(stream)
                    };
                    let open_out = |flag: Arc<AtomicBool>, rx: Receiver<Vec<f32>>| -> Option<Stream> {
                        let host = cpal::default_host();
                        let dev = preferred_out
                            .as_deref()
                            .and_then(|n| {
                                host.output_devices()
                                    .ok()
                                    .and_then(|mut it| it.find(|d| d.name().ok().as_deref() == Some(n)))
                            })
                            .or_else(|| host.default_output_device())?;
                        let stream = start_output_stream(&dev, rx, shared_dev.clone(), flag).ok()?;
                        let _ = stream.play();
                        Some(stream)
                    };

                    let mut in_s = open_in(in_err.clone(), cap_tx.clone());
                    let mut out_s = open_out(out_err.clone(), play_rx.clone());
                    while !stop.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(250));
                        if in_err.load(Ordering::Relaxed) {
                            drop(in_s.take());
                            in_err = Arc::new(AtomicBool::new(false));
                            in_s = open_in(in_err.clone(), cap_tx.clone());
                        }
                        if out_err.load(Ordering::Relaxed) {
                            drop(out_s.take());
                            out_err = Arc::new(AtomicBool::new(false));
                            out_s = open_out(out_err.clone(), play_rx.clone());
                        }
                    }
                    drop(in_s);
                    drop(out_s);
                })
                .context("spawn ws cpal thread")?
        };

        // Capture -> AI Denoise -> 16 kHz Int16 PCM (640 bytes / 20 ms) -> WSS out
        {
            let stop = stop.clone();
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("vox-ws-enc".into())
                .spawn(move || {
                    let mut processor = VoiceProcessor::new();
                    let mut out_bytes = Vec::with_capacity(640);
                    while !stop.load(Ordering::Relaxed) {
                        let Ok(mut frame) = cap_rx.recv_timeout(Duration::from_millis(100)) else {
                            continue;
                        };
                        if shared.self_muted.load(Ordering::Relaxed) {
                            shared.set_self_level(0.0);
                            shared.gate_open.store(false, Ordering::Relaxed);
                            continue;
                        }
                        let ai_on = shared.ai_denoise.load(Ordering::Relaxed);
                        let (should_send, speaking, rms, vad) = processor.process(&mut frame, ai_on);
                        shared.last_rms_bits.store(rms.to_bits(), Ordering::Relaxed);
                        shared.vad_prob_bits.store(vad.to_bits(), Ordering::Relaxed);
                        shared.gate_open.store(should_send, Ordering::Relaxed);
                        shared.set_self_level((rms * 4.5).clamp(0.0, 1.0));
                        if speaking {
                            shared.mark_speaking(user_id);
                        }
                        if !should_send {
                            continue;
                        }
                        // Downsample 48 kHz -> 16 kHz (3:1) into Int16 LE bytes.
                        out_bytes.clear();
                        for chunk in frame.chunks_exact(3) {
                            let avg = ((chunk[0] + chunk[1] + chunk[2]) / 3.0).clamp(-1.0, 1.0);
                            let s = (avg * i16::MAX as f32) as i16;
                            out_bytes.extend_from_slice(&s.to_le_bytes());
                        }
                        let len = out_bytes.len() as u64;
                        if ws_out_tx.try_send(out_bytes.clone()).is_ok() {
                            shared.tx_packets.fetch_add(1, Ordering::Relaxed);
                            shared.tx_bytes.fetch_add(len, Ordering::Relaxed);
                        } else {
                            shared.tx_dropped.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                })
                .context("spawn ws encode thread")?;
        }

        // WSS in (16 kHz Int16 PCM) -> Upsample 48 kHz -> Mixer -> Playback
        {
            let stop = stop.clone();
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("vox-ws-mix".into())
                .spawn(move || {
                    let mut mixed = vec![0.0f32; FRAME_SIZE];
                    while !stop.load(Ordering::Relaxed) {
                        let Ok((uid, pcm_bytes)) = ws_in_rx.recv_timeout(Duration::from_millis(50)) else {
                            continue;
                        };
                        if uid == user_id || pcm_bytes.len() < 2 {
                            continue;
                        }
                        shared.rx_packets.fetch_add(1, Ordering::Relaxed);
                        shared.rx_bytes.fetch_add(pcm_bytes.len() as u64, Ordering::Relaxed);
                        let mut up = Vec::with_capacity(FRAME_SIZE);
                        for pair in pcm_bytes.chunks_exact(2) {
                            let s = i16::from_le_bytes([pair[0], pair[1]]) as f32 / 32768.0;
                            up.push(s);
                            up.push(s);
                            up.push(s);
                            if up.len() >= FRAME_SIZE {
                                break;
                            }
                        }
                        if rms_level(&up) > 0.012 {
                            shared.mark_speaking(uid);
                        }
                        let gains = shared.peer_gains.lock().map(|g| g.clone()).unwrap_or_default();
                        let mutes = shared.peer_mutes.lock().map(|m| m.clone()).unwrap_or_default();
                        let master = shared.master_gain.lock().map(|m| *m).unwrap_or(1.0);
                        let refs = [(uid, up.as_slice())];
                        mix_frames(&refs, &gains, &mutes, master, &mut mixed);
                        if play_tx.len() <= 6 {
                            let _ = play_tx.try_send(mixed.clone());
                        }
                    }
                })
                .context("spawn ws mix thread")?;
        }

        info!("WSS/443 voice engine started (user_id={user_id})");
        Ok(Self {
            stop,
            _device_thread: device_thread,
        })
    }

    pub fn start(
        socket: Arc<UdpSocket>,
        server_udp_addr: SocketAddr,
        session_id: u64,
        user_id: u32,
        room_key: [u8; 32],
        shared: Arc<AudioSharedState>,
        rt_handle: tokio::runtime::Handle,
    ) -> Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let cipher = RoomCipher::new(&room_key);

        // Channel: CPAL capture -> Opus encoder/UDP sender
        let (cap_tx, cap_rx): (Sender<Vec<f32>>, Receiver<Vec<f32>>) = bounded(32);
        // Channel: mixer output -> CPAL playback
        let (play_tx, play_rx): (Sender<Vec<f32>>, Receiver<Vec<f32>>) = bounded(16);
        // Channel: UDP receiver -> decode/mix loop
        let (net_in_tx, net_in_rx): (Sender<(u32, u32, Vec<u8>)>, Receiver<(u32, u32, Vec<u8>)>) =
            bounded(128);
        // Channel: ordered FIFO outbound UDP packets (avoids per-packet rt.spawn reordering)
        let (net_out_tx, mut net_out_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(64);

        // --- Thread 0: Dedicated CPAL Audio Device Owner (keeps !Send streams off Tokio) ---
        let device_thread = {
            let stop = stop.clone();
            let shared_dev = shared.clone();
            let preferred_in = shared.input_device.lock().ok().and_then(|g| g.clone());
            let preferred_out = shared.output_device.lock().ok().and_then(|g| g.clone());
            std::thread::Builder::new()
                .name("vox-cpal".into())
                .spawn(move || {
                    let mut in_err = Arc::new(AtomicBool::new(false));
                    let mut out_err = Arc::new(AtomicBool::new(false));

                    let open_input = |err_flag: Arc<AtomicBool>, tx: Sender<Vec<f32>>| -> Option<Stream> {
                        let host = cpal::default_host();
                        let selected_in = preferred_in
                            .as_deref()
                            .and_then(|name| {
                                host.input_devices()
                                    .ok()
                                    .and_then(|mut it| it.find(|d| d.name().ok().as_deref() == Some(name)))
                            })
                            .or_else(|| host.default_input_device());
                        let device = selected_in?;
                        if let Ok(name) = device.name() {
                            if let Ok(mut g) = shared_dev.active_in_name.lock() {
                                *g = name;
                            }
                        }
                        if let Ok(cfg) = device.default_input_config() {
                            shared_dev.input_rate_hz.store(cfg.sample_rate().0, Ordering::Relaxed);
                            shared_dev.input_channels.store(cfg.channels() as u32, Ordering::Relaxed);
                            if let Ok(mut g) = shared_dev.input_format.lock() {
                                *g = format!("{:?}", cfg.sample_format());
                            }
                        }
                        match start_input_stream(&device, tx, err_flag) {
                            Ok(stream) => {
                                let _ = stream.play();
                                Some(stream)
                            }
                            Err(e) => {
                                warn!("Could not start microphone stream: {e}");
                                None
                            }
                        }
                    };

                    let open_output = |err_flag: Arc<AtomicBool>, rx: Receiver<Vec<f32>>| -> Option<Stream> {
                        let host = cpal::default_host();
                        let selected_out = preferred_out
                            .as_deref()
                            .and_then(|name| {
                                host.output_devices()
                                    .ok()
                                    .and_then(|mut it| it.find(|d| d.name().ok().as_deref() == Some(name)))
                            })
                            .or_else(|| host.default_output_device());
                        let device = selected_out?;
                        if let Ok(name) = device.name() {
                            if let Ok(mut g) = shared_dev.active_out_name.lock() {
                                *g = name;
                            }
                        }
                        if let Ok(cfg) = device.default_output_config() {
                            shared_dev.output_rate_hz.store(cfg.sample_rate().0, Ordering::Relaxed);
                            shared_dev.output_channels.store(cfg.channels() as u32, Ordering::Relaxed);
                            if let Ok(mut g) = shared_dev.output_format.lock() {
                                *g = format!("{:?}", cfg.sample_format());
                            }
                        }
                        match start_output_stream(&device, rx, shared_dev.clone(), err_flag) {
                            Ok(stream) => {
                                let _ = stream.play();
                                Some(stream)
                            }
                            Err(e) => {
                                warn!("Could not start speaker stream: {e}");
                                None
                            }
                        }
                    };

                    let mut input_stream = open_input(in_err.clone(), cap_tx.clone());
                    let mut output_stream = open_output(out_err.clone(), play_rx.clone());

                    while !stop.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(250));
                        // Auto-recover if a headset/mic was unplugged or reset mid-call.
                        if in_err.load(Ordering::Relaxed) {
                            warn!("Microphone stream error detected; attempting auto-recovery...");
                            drop(input_stream.take());
                            std::thread::sleep(Duration::from_millis(300));
                            in_err = Arc::new(AtomicBool::new(false));
                            input_stream = open_input(in_err.clone(), cap_tx.clone());
                        }
                        if out_err.load(Ordering::Relaxed) {
                            warn!("Speaker stream error detected; attempting auto-recovery...");
                            drop(output_stream.take());
                            std::thread::sleep(Duration::from_millis(300));
                            out_err = Arc::new(AtomicBool::new(false));
                            output_stream = open_output(out_err.clone(), play_rx.clone());
                        }
                    }
                    drop(input_stream);
                    drop(output_stream);
                })
                .context("spawn cpal device thread")?
        };

        // --- Task 1: UDP KeepAlive, Ordered Send & Receive ---
        {
            let stop_ka = stop.clone();
            let stop_recv = stop.clone();
            let stop_send = stop.clone();
            let socket_recv = socket.clone();
            let socket_ka = socket.clone();
            let socket_send = socket.clone();
            let cipher_recv = cipher.clone();
            let cipher_ka = cipher.clone();

            rt_handle.spawn(async move {
                while !stop_send.load(Ordering::Relaxed) {
                    match tokio::time::timeout(Duration::from_millis(250), net_out_rx.recv()).await {
                        Ok(Some(pkt)) => {
                            let _ = socket_send.send_to(&pkt, server_udp_addr).await;
                        }
                        Ok(None) => break,
                        Err(_) => continue,
                    }
                }
            });

            rt_handle.spawn(async move {
                let mut ka_seq = 0u32;
                let mut interval = tokio::time::interval(Duration::from_secs(2));
                while !stop_ka.load(Ordering::Relaxed) {
                    interval.tick().await;
                    let hdr = VoiceHeader {
                        packet_type: VoicePacketType::KeepAlive,
                        flags: 0,
                        session_id,
                        user_id,
                        sequence: ka_seq,
                        timestamp: 0,
                    };
                    ka_seq = ka_seq.wrapping_add(1);
                    if let Ok(pkt) = cipher_ka.encrypt_packet(&hdr, &[]) {
                        let _ = socket_ka.send_to(&pkt, server_udp_addr).await;
                    }
                }
            });

            let shared_recv = shared.clone();
            rt_handle.spawn(async move {
                let mut buf = vec![0u8; MAX_UDP_PACKET_BYTES];
                while !stop_recv.load(Ordering::Relaxed) {
                    let recv = tokio::time::timeout(
                        Duration::from_millis(250),
                        socket_recv.recv_from(&mut buf),
                    )
                    .await;
                    let Ok(Ok((len, _))) = recv else {
                        continue;
                    };
                    match cipher_recv.decrypt_packet(&buf[..len]) {
                        Ok((hdr, payload)) => {
                            if hdr.packet_type == VoicePacketType::Audio && hdr.user_id != user_id {
                                shared_recv.rx_packets.fetch_add(1, Ordering::Relaxed);
                                shared_recv.rx_bytes.fetch_add(len as u64, Ordering::Relaxed);
                                let _ = net_in_tx.try_send((hdr.user_id, hdr.sequence, payload));
                            }
                        }
                        Err(_) => {
                            shared_recv.rx_decrypt_errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
        }

        // --- Thread 2: Opus Encoder + Ordered UDP Send ---
        {
            let stop = stop.clone();
            let shared = shared.clone();
            let cipher = cipher.clone();
            let net_out = net_out_tx.clone();

            std::thread::Builder::new()
                .name("vox-encode".into())
                .spawn(move || {
                    let encoder = match Encoder::new(
                        SampleRate::Hz48000,
                        Channels::Mono,
                        Application::Voip,
                    ) {
                        Ok(mut e) => {
                            let _ = e.set_bitrate(audiopus::Bitrate::BitsPerSecond(OPUS_BITRATE));
                            let _ = e.set_inband_fec(true);
                            let _ = e.set_packet_loss_perc(20);
                            e
                        }
                        Err(e) => {
                            warn!("Failed to initialize Opus encoder: {e}");
                            return;
                        }
                    };

                    let mut processor = VoiceProcessor::new();
                    let mut out_buf = [0u8; 512];
                    let mut seq = 0u32;
                    let mut ts = 0u32;

                    while !stop.load(Ordering::Relaxed) {
                        let Ok(mut frame) = cap_rx.recv_timeout(Duration::from_millis(100)) else {
                            continue;
                        };
                        if shared.self_muted.load(Ordering::Relaxed) {
                            shared.set_self_level(0.0);
                            shared.last_rms_bits.store(0.0f32.to_bits(), Ordering::Relaxed);
                            shared.vad_prob_bits.store(0.0f32.to_bits(), Ordering::Relaxed);
                            shared.gate_open.store(false, Ordering::Relaxed);
                            continue;
                        }
                        let ai_on = shared.ai_denoise.load(Ordering::Relaxed);
                        let (should_send, speaking, rms, vad) = processor.process(&mut frame, ai_on);
                        shared.last_rms_bits.store(rms.to_bits(), Ordering::Relaxed);
                        shared.vad_prob_bits.store(vad.to_bits(), Ordering::Relaxed);
                        shared.gate_open.store(should_send, Ordering::Relaxed);
                        shared.set_self_level((rms * 4.5).clamp(0.0, 1.0));
                        if speaking {
                            shared.mark_speaking(user_id);
                        }
                        if !should_send {
                            continue;
                        }
                        // Lightweight software echo suppression when remote audio is active
                        // on laptop speaker + built-in mic setups.
                        if shared.echo_suppression.load(Ordering::Relaxed)
                            && shared.remote_speaking.load(Ordering::Relaxed)
                            && rms < 0.045
                        {
                            for s in frame.iter_mut() {
                                *s *= 0.25;
                            }
                        }
                        match encoder.encode_float(&frame, &mut out_buf) {
                            Ok(n) => {
                                shared.last_opus_bytes.store(n as u32, Ordering::Relaxed);
                                let hdr = VoiceHeader {
                                    packet_type: VoicePacketType::Audio,
                                    flags: if speaking { FLAG_SPEAKING } else { 0 },
                                    session_id,
                                    user_id,
                                    sequence: seq,
                                    timestamp: ts,
                                };
                                seq = seq.wrapping_add(1);
                                ts = ts.wrapping_add(FRAME_SIZE as u32);
                                if let Ok(pkt) = cipher.encrypt_packet(&hdr, &out_buf[..n]) {
                                    let pkt_len = pkt.len() as u64;
                                    if net_out.try_send(pkt).is_ok() {
                                        shared.tx_packets.fetch_add(1, Ordering::Relaxed);
                                        shared.tx_bytes.fetch_add(pkt_len, Ordering::Relaxed);
                                    } else {
                                        shared.tx_dropped.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                            Err(e) => debug!("Opus encode error: {e}"),
                        }
                    }
                })
                .context("spawn encode thread")?;
        }

        // --- Thread 3: Per-peer Jitter Buffer + Opus Decoder + Mixer ---
        {
            let stop = stop.clone();
            let shared = shared.clone();

            std::thread::Builder::new()
                .name("vox-mix".into())
                .spawn(move || {
                    let mut peers: HashMap<u32, PeerDecoder> = HashMap::new();
                    let mut mixed = vec![0.0f32; FRAME_SIZE];
                    let tick = Duration::from_millis(20);
                    let mut next_tick = Instant::now() + tick;

                    while !stop.load(Ordering::Relaxed) {
                        while let Ok((uid, seq, payload)) = net_in_rx.try_recv() {
                            let entry = peers.entry(uid).or_insert_with(|| {
                                PeerDecoder::new().expect("create Opus decoder")
                            });
                            entry.jitter.push(seq, payload);
                        }

                        let mut active_frames: Vec<(u32, Vec<f32>)> = Vec::with_capacity(5);
                        for (&uid, peer) in peers.iter_mut() {
                            match peer.jitter.pop() {
                                PopResult::Frame(opus_pkt) => {
                                    if peer
                                        .decoder
                                        .decode_float(Some(&opus_pkt[..]), &mut peer.pcm[..], false)
                                        .is_ok()
                                    {
                                        if rms_level(&peer.pcm) > 0.012 {
                                            shared.mark_speaking(uid);
                                        }
                                        active_frames.push((uid, peer.pcm.clone()));
                                    }
                                }
                                PopResult::Missing => {
                                    shared.rx_plc_frames.fetch_add(1, Ordering::Relaxed);
                                    // Try Opus PLC cleanly; in-band FEC stays enabled on encoder for future recovery.
                                    if peer
                                        .decoder
                                        .decode_float(None::<&[u8]>, &mut peer.pcm[..], true)
                                        .is_ok()
                                    {
                                        active_frames.push((uid, peer.pcm.clone()));
                                    }
                                }
                                PopResult::Idle => {}
                            }
                        }

                        let gains = shared.peer_gains.lock().map(|g| g.clone()).unwrap_or_default();
                        let mutes = shared.peer_mutes.lock().map(|m| m.clone()).unwrap_or_default();
                        let master = shared.master_gain.lock().map(|m| *m).unwrap_or(1.0);

                        let refs: Vec<(u32, &[f32])> = active_frames
                            .iter()
                            .map(|(uid, buf)| (*uid, buf.as_slice()))
                            .collect();
                        shared
                            .active_mix_peers
                            .store(active_frames.len() as u32, Ordering::Relaxed);
                        mix_frames(&refs, &gains, &mutes, master, &mut mixed);
                        shared
                            .remote_speaking
                            .store(rms_level(&mixed) > 0.015, Ordering::Relaxed);
                        // Prevent latency buildup if mixer drifts slightly ahead of audio output.
                        if play_tx.len() <= 6 {
                            let _ = play_tx.try_send(mixed.clone());
                        } else {
                            shared.play_overruns.fetch_add(1, Ordering::Relaxed);
                        }

                        let now = Instant::now();
                        if next_tick > now {
                            std::thread::sleep(next_tick - now);
                            next_tick += tick;
                        } else {
                            next_tick = now + tick;
                        }
                    }
                })
                .context("spawn mix thread")?;
        }

        info!("Voice engine started (user_id={user_id})");
        Ok(Self {
            stop,
            _device_thread: device_thread,
        })
    }
}

impl Drop for VoiceEngine {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

fn start_input_stream(
    device: &cpal::Device,
    tx: Sender<Vec<f32>>,
    err_flag: Arc<AtomicBool>,
) -> Result<Stream> {
    let supported = device.default_input_config()?;
    let config: StreamConfig = supported.clone().into();
    let channels = config.channels as usize;
    let sample_rate = config.sample_rate.0;
    let mut resampler = FrameResampler::new(sample_rate);
    let mut mono_buf = Vec::with_capacity(2048);

    let err_fn = move |err| {
        warn!("Audio input error: {err}");
        err_flag.store(true, Ordering::Relaxed);
    };
    let stream = match supported.sample_format() {
        SampleFormat::F32 => device.build_input_stream(
            &config,
            move |data: &[f32], _| {
                mono_buf.clear();
                for chunk in data.chunks(channels) {
                    let sum: f32 = chunk.iter().sum();
                    mono_buf.push(sum / channels as f32);
                }
                resampler.push_mono(&mono_buf, |frame| {
                    let _ = tx.try_send(frame.to_vec());
                });
            },
            err_fn,
            None,
        )?,
        SampleFormat::I16 => device.build_input_stream(
            &config,
            move |data: &[i16], _| {
                mono_buf.clear();
                for chunk in data.chunks(channels) {
                    let sum: f32 = chunk.iter().map(|s| *s as f32 / i16::MAX as f32).sum();
                    mono_buf.push(sum / channels as f32);
                }
                resampler.push_mono(&mono_buf, |frame| {
                    let _ = tx.try_send(frame.to_vec());
                });
            },
            err_fn,
            None,
        )?,
        other => anyhow::bail!("Unsupported input sample format: {other:?}"),
    };
    Ok(stream)
}

fn start_output_stream(
    device: &cpal::Device,
    rx: Receiver<Vec<f32>>,
    shared: Arc<AudioSharedState>,
    err_flag: Arc<AtomicBool>,
) -> Result<Stream> {
    let supported = device.default_output_config()?;
    let config: StreamConfig = supported.clone().into();
    let channels = config.channels as usize;
    let out_rate = config.sample_rate.0;
    let step = SAMPLE_RATE as f64 / out_rate as f64;
    let is_native_48k = out_rate == SAMPLE_RATE;
    let mut current_frame = vec![0.0f32; FRAME_SIZE];
    let mut next_frame: Option<Vec<f32>> = None;
    let mut pos = FRAME_SIZE as f64;

    let sample_at = move |cur: &[f32], nxt: &Option<Vec<f32>>, p: f64| -> f32 {
        let idx = p as usize;
        if is_native_48k {
            return cur.get(idx).copied().unwrap_or(0.0);
        }
        let frac = (p - idx as f64) as f32;
        let s0 = cur.get(idx).copied().unwrap_or(0.0);
        let s1 = if idx + 1 < cur.len() {
            cur[idx + 1]
        } else {
            nxt.as_ref().and_then(|n| n.first().copied()).unwrap_or(s0)
        };
        s0 + (s1 - s0) * frac
    };

    let shared_f32 = shared.clone();
    let err_fn = move |err| {
        warn!("Audio output error: {err}");
        err_flag.store(true, Ordering::Relaxed);
    };
    let stream = match supported.sample_format() {
        SampleFormat::F32 => device.build_output_stream(
            &config,
            move |data: &mut [f32], _| {
                for frame_out in data.chunks_mut(channels) {
                    if pos >= current_frame.len() as f64 {
                        current_frame = match next_frame.take().or_else(|| rx.try_recv().ok()) {
                            Some(f) => f,
                            None => {
                                shared_f32.play_underruns.fetch_add(1, Ordering::Relaxed);
                                vec![0.0f32; FRAME_SIZE]
                            }
                        };
                        if !is_native_48k {
                            next_frame = rx.try_recv().ok();
                        }
                        pos = if is_native_48k {
                            0.0
                        } else {
                            pos - FRAME_SIZE as f64
                        };
                    }
                    let s = sample_at(&current_frame, &next_frame, pos);
                    for sample in frame_out.iter_mut() {
                        *sample = s;
                    }
                    pos += step;
                }
            },
            err_fn,
            None,
        )?,
        SampleFormat::I16 => device.build_output_stream(
            &config,
            move |data: &mut [i16], _| {
                for frame_out in data.chunks_mut(channels) {
                    if pos >= current_frame.len() as f64 {
                        current_frame = match next_frame.take().or_else(|| rx.try_recv().ok()) {
                            Some(f) => f,
                            None => {
                                shared.play_underruns.fetch_add(1, Ordering::Relaxed);
                                vec![0.0f32; FRAME_SIZE]
                            }
                        };
                        if !is_native_48k {
                            next_frame = rx.try_recv().ok();
                        }
                        pos = if is_native_48k {
                            0.0
                        } else {
                            pos - FRAME_SIZE as f64
                        };
                    }
                    let s = (sample_at(&current_frame, &next_frame, pos).clamp(-1.0, 1.0)
                        * i16::MAX as f32) as i16;
                    for sample in frame_out.iter_mut() {
                        *sample = s;
                    }
                    pos += step;
                }
            },
            err_fn,
            None,
        )?,
        other => anyhow::bail!("Unsupported output sample format: {other:?}"),
    };
    Ok(stream)
}
