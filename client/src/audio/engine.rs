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
    Application, Bandwidth, Bitrate, Channels, SampleRate, Signal,
};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{SampleFormat, Stream, StreamConfig};
use crossbeam_channel::{bounded, Receiver, Sender};
use rand::{rngs::OsRng, RngCore};
use tokio::net::UdpSocket;
use tracing::{debug, info, warn};
use vox_shared::{
    RoomCipher, VoiceHeader, VoicePacketType, FLAG_SPEAKING, FRAME_SIZE, MAX_UDP_PACKET_BYTES,
    SAMPLE_RATE, VOICE_HEADER_LEN,
};

use super::dsp::VoiceProcessor;
use super::jitter::{JitterBuffer, PopResult};
use super::mixer::{mix_frames, rms_level};
use crate::settings::AudioQuality;

type FrameBuf = Box<[f32; FRAME_SIZE]>;
type NetAudioIn = (u32, u32, Vec<u8>);

#[cfg(target_os = "linux")]
mod alsa_quiet {
    use std::os::raw::{c_char, c_int};
    use std::sync::Once;

    unsafe extern "C" fn silent_alsa_error(
        _file: *const c_char,
        _line: c_int,
        _function: *const c_char,
        _err: c_int,
        _fmt: *const c_char,
    ) {
    }

    extern "C" {
        fn snd_lib_error_set_handler(
            handler: Option<
                unsafe extern "C" fn(*const c_char, c_int, *const c_char, c_int, *const c_char),
            >,
        ) -> c_int;
    }

    pub fn install_once() {
        static INIT: Once = Once::new();
        INIT.call_once(|| unsafe {
            let _ = snd_lib_error_set_handler(Some(silent_alsa_error));
        });
    }
}

pub fn silence_platform_audio_warnings() {
    #[cfg(target_os = "linux")]
    alsa_quiet::install_once();
}

/// Lists available OS input (microphone) and output (speaker/headset) device names.
pub fn list_audio_devices() -> (Vec<String>, Vec<String>) {
    silence_platform_audio_warnings();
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

pub enum VoiceTransport {
    Udp {
        socket: Arc<UdpSocket>,
        server_udp_addr: SocketAddr,
        udp_unreachable_tx: Option<tokio::sync::oneshot::Sender<()>>,
    },
    Wss {
        ws_out_tx: tokio::sync::mpsc::Sender<Vec<u8>>,
        ws_in_rx: Receiver<Vec<u8>>,
    },
}

/// Shared audio control & telemetry state read by the UI at 60 fps with zero locks
/// inside real-time CPAL callbacks.
pub struct AudioSharedState {
    pub self_muted: AtomicBool,
    pub ai_denoise: AtomicBool,
    pub echo_suppression: AtomicBool,
    pub remote_speaking: AtomicBool,
    pub e2ee_active: AtomicBool,
    pub self_level_bits: AtomicU32,
    pub last_rms_bits: AtomicU32,
    pub vad_prob_bits: AtomicU32,
    pub gate_open: AtomicBool,
    pub device_epoch: AtomicU32,
    pub quality_mode: AtomicU32,
    pub latest_ping_ms: AtomicU32,
    pub ping_jitter_ms: AtomicU32,
    pub target_bitrate_bps: AtomicU32,
    pub target_complexity: AtomicU32,
    pub target_loss_perc: AtomicU32,
    // Network & audio telemetry counters (never contains server IP/hostname)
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
    pub last_spoke: Mutex<HashMap<u32, Instant>>,
    pub removed_peers: Mutex<Vec<u32>>,
}

impl AudioSharedState {
    pub fn new(master_gain: f32) -> Self {
        Self {
            self_muted: AtomicBool::new(false),
            ai_denoise: AtomicBool::new(true),
            echo_suppression: AtomicBool::new(true),
            remote_speaking: AtomicBool::new(false),
            e2ee_active: AtomicBool::new(false),
            self_level_bits: AtomicU32::new(0.0f32.to_bits()),
            last_rms_bits: AtomicU32::new(0.0f32.to_bits()),
            vad_prob_bits: AtomicU32::new(0.0f32.to_bits()),
            gate_open: AtomicBool::new(false),
            device_epoch: AtomicU32::new(0),
            quality_mode: AtomicU32::new(AudioQuality::Auto.to_u32()),
            latest_ping_ms: AtomicU32::new(0),
            ping_jitter_ms: AtomicU32::new(0),
            target_bitrate_bps: AtomicU32::new(AudioQuality::Auto.nominal_bitrate_bps()),
            target_complexity: AtomicU32::new(9),
            target_loss_perc: AtomicU32::new(15),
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
            removed_peers: Mutex::new(Vec::new()),
        }
    }

    pub fn set_self_level(&self, rms: f32) {
        self.self_level_bits
            .store(rms.clamp(0.0, 1.0).to_bits(), Ordering::Relaxed);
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

    pub fn set_quality_mode(&self, quality: AudioQuality) {
        self.quality_mode.store(quality.to_u32(), Ordering::Relaxed);
        self.target_bitrate_bps
            .store(quality.nominal_bitrate_bps(), Ordering::Relaxed);
    }

    pub fn quality_mode(&self) -> AudioQuality {
        AudioQuality::from_u32(self.quality_mode.load(Ordering::Relaxed))
    }

    /// Updates preferred audio devices and bumps `device_epoch` so an active
    /// `VoiceEngine` hot-swaps input/output streams immediately without leaving the room.
    pub fn set_devices(&self, input: Option<String>, output: Option<String>) {
        if let Ok(mut i) = self.input_device.lock() {
            *i = input;
        }
        if let Ok(mut o) = self.output_device.lock() {
            *o = output;
        }
        self.device_epoch.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_peer_gain(&self, user_id: u32, gain: f32) {
        if let Ok(mut g) = self.peer_gains.lock() {
            g.insert(user_id, gain.clamp(0.0, 1.5));
        }
    }

    pub fn ensure_peer_default_gain(&self, user_id: u32, default_gain: f32) {
        if let Ok(mut g) = self.peer_gains.lock() {
            g.entry(user_id)
                .or_insert_with(|| default_gain.clamp(0.0, 1.5));
        }
    }

    pub fn set_peer_mute(&self, user_id: u32, muted: bool) {
        if let Ok(mut m) = self.peer_mutes.lock() {
            m.insert(user_id, muted);
        }
    }

    pub fn remove_peer(&self, user_id: u32) {
        if let Ok(mut g) = self.peer_gains.lock() {
            g.remove(&user_id);
        }
        if let Ok(mut m) = self.peer_mutes.lock() {
            m.remove(&user_id);
        }
        if let Ok(mut s) = self.last_spoke.lock() {
            s.remove(&user_id);
        }
        if let Ok(mut r) = self.removed_peers.lock() {
            r.push(user_id);
        }
    }

    pub fn clear_all_peers(&self) {
        if let Ok(mut g) = self.peer_gains.lock() {
            g.clear();
        }
        if let Ok(mut m) = self.peer_mutes.lock() {
            m.clear();
        }
        if let Ok(mut s) = self.last_spoke.lock() {
            s.clear();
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
    pcm: [f32; FRAME_SIZE],
}

impl PeerDecoder {
    fn new() -> Result<Self> {
        let decoder = Decoder::new(SampleRate::Hz48000, Channels::Mono)?;
        Ok(Self {
            decoder,
            jitter: JitterBuffer::new(2, 10),
            pcm: [0.0f32; FRAME_SIZE],
        })
    }
}

/// Pre-allocated fixed-capacity linear resampler from arbitrary source sample rate
/// to 48 kHz mono chunks of 960 samples (zero heap allocations during streaming).
struct FrameResampler {
    ratio: f64,
    pos: f64,
    buf: Vec<f32>,
    buf_len: usize,
    out_frame: [f32; FRAME_SIZE],
    out_len: usize,
}

impl FrameResampler {
    fn new(input_rate: u32) -> Self {
        let cap = (input_rate as usize / 10).max(FRAME_SIZE * 4);
        Self {
            ratio: input_rate as f64 / SAMPLE_RATE as f64,
            pos: 0.0,
            buf: vec![0.0f32; cap],
            buf_len: 0,
            out_frame: [0.0f32; FRAME_SIZE],
            out_len: 0,
        }
    }

    fn push_sample(&mut self, s: f32, mut on_frame: impl FnMut(&[f32; FRAME_SIZE])) {
        if self.buf_len == self.buf.len() {
            // Reset cleanly on extreme overflow without reallocating on the RT thread.
            self.buf_len = 0;
            self.pos = 0.0;
        }
        self.buf[self.buf_len] = s;
        self.buf_len += 1;

        while (self.pos + 1.0) < self.buf_len as f64 {
            let idx = self.pos as usize;
            let frac = (self.pos - idx as f64) as f32;
            let s0 = self.buf[idx];
            let s1 = self.buf[idx + 1];
            self.out_frame[self.out_len] = s0 + (s1 - s0) * frac;
            self.out_len += 1;
            self.pos += self.ratio;
            if self.out_len == FRAME_SIZE {
                on_frame(&self.out_frame);
                self.out_len = 0;
            }
        }

        let consumed = self.pos.floor() as usize;
        if consumed > 0 && consumed <= self.buf_len {
            self.buf.copy_within(consumed..self.buf_len, 0);
            self.buf_len -= consumed;
            self.pos -= consumed as f64;
        }
    }
}

fn alloc_frame_pool(count: usize) -> (Sender<FrameBuf>, Receiver<FrameBuf>) {
    let (tx, rx) = bounded(count);
    for _ in 0..count {
        let _ = tx.try_send(Box::new([0.0f32; FRAME_SIZE]));
    }
    (tx, rx)
}

pub struct VoiceEngine {
    stop: Arc<AtomicBool>,
    _device_thread: std::thread::JoinHandle<()>,
}

impl VoiceEngine {
    /// Unified encrypted 48 kHz Opus voice engine supporting both direct UDP and
    /// WSS/443 (eduroam/firewall) transports with full E2EE, multi-speaker mixing,
    /// per-peer jitter buffers, live device hot-swapping, and zero RT heap allocations.
    pub fn start(
        transport: VoiceTransport,
        session_id: u64,
        user_id: u32,
        room_key: [u8; 32],
        shared: Arc<AudioSharedState>,
        rt_handle: tokio::runtime::Handle,
    ) -> Result<Self> {
        silence_platform_audio_warnings();
        let stop = Arc::new(AtomicBool::new(false));
        let cipher = RoomCipher::new(&room_key);

        // Pre-allocated lock-free buffer pools so CPAL callbacks never touch the heap.
        let (cap_free_tx, cap_free_rx) = alloc_frame_pool(24);
        let (cap_tx, cap_rx): (Sender<FrameBuf>, Receiver<FrameBuf>) = bounded(24);

        let (play_free_tx, play_free_rx) = alloc_frame_pool(16);
        let (play_tx, play_rx): (Sender<FrameBuf>, Receiver<FrameBuf>) = bounded(16);

        let (net_in_tx, net_in_rx): (Sender<NetAudioIn>, Receiver<NetAudioIn>) = bounded(128);
        let (net_out_tx, mut net_out_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(64);

        // --- Thread 0: Dedicated CPAL Audio Device Owner (hot-swap + auto-recovery) ---
        let device_thread = {
            let stop = stop.clone();
            let shared_dev = shared.clone();
            std::thread::Builder::new()
                .name("vox-cpal".into())
                .spawn(move || {
                    let mut in_err = Arc::new(AtomicBool::new(false));
                    let mut out_err = Arc::new(AtomicBool::new(false));
                    let mut observed_epoch = shared_dev.device_epoch.load(Ordering::Relaxed);

                    let open_input = |err_flag: Arc<AtomicBool>,
                                      tx: Sender<FrameBuf>,
                                      free_rx: Receiver<FrameBuf>|
                     -> Option<Stream> {
                        let preferred = shared_dev.input_device.lock().ok().and_then(|g| g.clone());
                        let host = cpal::default_host();
                        let selected = preferred
                            .as_deref()
                            .and_then(|name| {
                                host.input_devices().ok().and_then(|mut it| {
                                    it.find(|d| d.name().ok().as_deref() == Some(name))
                                })
                            })
                            .or_else(|| host.default_input_device())?;
                        if let Ok(name) = selected.name() {
                            if let Ok(mut g) = shared_dev.active_in_name.lock() {
                                *g = name;
                            }
                        }
                        if let Ok(cfg) = selected.default_input_config() {
                            shared_dev
                                .input_rate_hz
                                .store(cfg.sample_rate().0, Ordering::Relaxed);
                            shared_dev
                                .input_channels
                                .store(cfg.channels() as u32, Ordering::Relaxed);
                            if let Ok(mut g) = shared_dev.input_format.lock() {
                                *g = format!("{:?}", cfg.sample_format());
                            }
                        }
                        match start_input_stream(&selected, tx, free_rx, err_flag) {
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

                    let open_output = |err_flag: Arc<AtomicBool>,
                                       rx: Receiver<FrameBuf>,
                                       free_tx: Sender<FrameBuf>|
                     -> Option<Stream> {
                        let preferred =
                            shared_dev.output_device.lock().ok().and_then(|g| g.clone());
                        let host = cpal::default_host();
                        let selected = preferred
                            .as_deref()
                            .and_then(|name| {
                                host.output_devices().ok().and_then(|mut it| {
                                    it.find(|d| d.name().ok().as_deref() == Some(name))
                                })
                            })
                            .or_else(|| host.default_output_device())?;
                        if let Ok(name) = selected.name() {
                            if let Ok(mut g) = shared_dev.active_out_name.lock() {
                                *g = name;
                            }
                        }
                        if let Ok(cfg) = selected.default_output_config() {
                            shared_dev
                                .output_rate_hz
                                .store(cfg.sample_rate().0, Ordering::Relaxed);
                            shared_dev
                                .output_channels
                                .store(cfg.channels() as u32, Ordering::Relaxed);
                            if let Ok(mut g) = shared_dev.output_format.lock() {
                                *g = format!("{:?}", cfg.sample_format());
                            }
                        }
                        match start_output_stream(
                            &selected,
                            rx,
                            free_tx,
                            shared_dev.clone(),
                            err_flag,
                        ) {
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

                    let mut input_stream =
                        open_input(in_err.clone(), cap_tx.clone(), cap_free_rx.clone());
                    let mut output_stream =
                        open_output(out_err.clone(), play_rx.clone(), play_free_tx.clone());

                    while !stop.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(160));
                        let cur_epoch = shared_dev.device_epoch.load(Ordering::Relaxed);
                        let hot_swap = cur_epoch != observed_epoch;
                        if hot_swap {
                            observed_epoch = cur_epoch;
                        }

                        if hot_swap || in_err.load(Ordering::Relaxed) {
                            drop(input_stream.take());
                            if !hot_swap {
                                std::thread::sleep(Duration::from_millis(220));
                            }
                            in_err = Arc::new(AtomicBool::new(false));
                            input_stream =
                                open_input(in_err.clone(), cap_tx.clone(), cap_free_rx.clone());
                        }
                        if hot_swap || out_err.load(Ordering::Relaxed) {
                            drop(output_stream.take());
                            if !hot_swap {
                                std::thread::sleep(Duration::from_millis(220));
                            }
                            out_err = Arc::new(AtomicBool::new(false));
                            output_stream =
                                open_output(out_err.clone(), play_rx.clone(), play_free_tx.clone());
                        }
                    }
                    drop(input_stream);
                    drop(output_stream);
                })
                .context("spawn cpal device thread")?
        };

        // --- Task 1: Transport I/O (UDP with reachability probe OR WSS binary Opus) ---
        match transport {
            VoiceTransport::Udp {
                socket,
                server_udp_addr,
                mut udp_unreachable_tx,
            } => {
                let stop_ka = stop.clone();
                let stop_recv = stop.clone();
                let stop_send = stop.clone();
                let stop_probe = stop.clone();
                let socket_recv = socket.clone();
                let socket_ka = socket.clone();
                let socket_send = socket.clone();
                let cipher_recv = cipher.clone();
                let cipher_ka = cipher.clone();
                let udp_verified = Arc::new(AtomicBool::new(false));
                let udp_verified_recv = udp_verified.clone();

                rt_handle.spawn(async move {
                    while !stop_send.load(Ordering::Relaxed) {
                        match tokio::time::timeout(Duration::from_millis(250), net_out_rx.recv())
                            .await
                        {
                            Ok(Some(pkt)) => {
                                let _ = socket_send.send_to(&pkt, server_udp_addr).await;
                            }
                            Ok(None) => break,
                            Err(_) => continue,
                        }
                    }
                });

                // Randomized KeepAlive sequence + epoch so nonces never repeat across restarts.
                let shared_ka = shared.clone();
                rt_handle.spawn(async move {
                    let mut ka_seq = OsRng.next_u32();
                    let ka_epoch = OsRng.next_u32();
                    // Fast initial probes (0ms, 350ms, 900ms) for quick UDP reachability check,
                    // followed by steady 2s NAT keep-alives.
                    let delays = [0u64, 350, 550];
                    for d in delays {
                        if d > 0 {
                            tokio::time::sleep(Duration::from_millis(d)).await;
                        }
                        if stop_ka.load(Ordering::Relaxed) {
                            return;
                        }
                        let hdr = VoiceHeader {
                            packet_type: VoicePacketType::KeepAlive,
                            flags: 0,
                            session_id,
                            user_id,
                            sequence: ka_seq,
                            timestamp: ka_epoch,
                        };
                        ka_seq = ka_seq.wrapping_add(1);
                        if let Ok(pkt) = cipher_ka.encrypt_packet(&hdr, &[]) {
                            let pkt_len = pkt.len() as u64;
                            if socket_ka.send_to(&pkt, server_udp_addr).await.is_ok() {
                                shared_ka.tx_bytes.fetch_add(pkt_len, Ordering::Relaxed);
                            }
                        }
                    }

                    let mut interval = tokio::time::interval(Duration::from_secs(2));
                    interval.tick().await;
                    while !stop_ka.load(Ordering::Relaxed) {
                        interval.tick().await;
                        let hdr = VoiceHeader {
                            packet_type: VoicePacketType::KeepAlive,
                            flags: 0,
                            session_id,
                            user_id,
                            sequence: ka_seq,
                            timestamp: ka_epoch,
                        };
                        ka_seq = ka_seq.wrapping_add(1);
                        if let Ok(pkt) = cipher_ka.encrypt_packet(&hdr, &[]) {
                            let pkt_len = pkt.len() as u64;
                            if socket_ka.send_to(&pkt, server_udp_addr).await.is_ok() {
                                shared_ka.tx_bytes.fetch_add(pkt_len, Ordering::Relaxed);
                            }
                        }
                    }
                });

                // Detect TCP-open / UDP-blocked networks (corporate/campus firewalls) within 2.2s.
                rt_handle.spawn(async move {
                    tokio::time::sleep(Duration::from_millis(2200)).await;
                    if !stop_probe.load(Ordering::Relaxed) && !udp_verified.load(Ordering::Relaxed)
                    {
                        if let Some(tx) = udp_unreachable_tx.take() {
                            let _ = tx.send(());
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
                        if len == VOICE_HEADER_LEN {
                            if let Ok(hdr) = VoiceHeader::parse(&buf[..len]) {
                                if hdr.packet_type == VoicePacketType::KeepAliveAck
                                    && hdr.session_id == session_id
                                {
                                    shared_recv
                                        .rx_bytes
                                        .fetch_add(len as u64, Ordering::Relaxed);
                                    udp_verified_recv.store(true, Ordering::Relaxed);
                                    continue;
                                }
                            }
                        }
                        match cipher_recv.decrypt_packet(&buf[..len]) {
                            Ok((hdr, payload)) => {
                                udp_verified_recv.store(true, Ordering::Relaxed);
                                if hdr.packet_type == VoicePacketType::Audio
                                    && hdr.user_id != user_id
                                {
                                    shared_recv.rx_packets.fetch_add(1, Ordering::Relaxed);
                                    shared_recv
                                        .rx_bytes
                                        .fetch_add(len as u64, Ordering::Relaxed);
                                    let _ =
                                        net_in_tx.try_send((hdr.user_id, hdr.sequence, payload));
                                }
                            }
                            Err(_) => {
                                shared_recv
                                    .rx_decrypt_errors
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }

            VoiceTransport::Wss {
                ws_out_tx,
                ws_in_rx,
            } => {
                let stop_send = stop.clone();
                let stop_recv = stop.clone();
                let cipher_init = cipher.clone();
                let cipher_recv = cipher.clone();
                let ws_out_init = ws_out_tx.clone();

                // Announce DesktopOpus capability immediately to the WS server via KeepAlive.
                rt_handle.spawn(async move {
                    let hdr = VoiceHeader {
                        packet_type: VoicePacketType::KeepAlive,
                        flags: 0,
                        session_id,
                        user_id,
                        sequence: OsRng.next_u32(),
                        timestamp: OsRng.next_u32(),
                    };
                    if let Ok(pkt) = cipher_init.encrypt_packet(&hdr, &[]) {
                        let _ = ws_out_init.send(pkt).await;
                    }
                });

                rt_handle.spawn(async move {
                    while !stop_send.load(Ordering::Relaxed) {
                        match tokio::time::timeout(Duration::from_millis(250), net_out_rx.recv())
                            .await
                        {
                            Ok(Some(pkt)) => {
                                if ws_out_tx.send(pkt).await.is_err() {
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(_) => continue,
                        }
                    }
                });

                let shared_recv = shared.clone();
                std::thread::Builder::new()
                    .name("vox-ws-recv".into())
                    .spawn(move || {
                        while !stop_recv.load(Ordering::Relaxed) {
                            let Ok(pkt) = ws_in_rx.recv_timeout(Duration::from_millis(200)) else {
                                continue;
                            };
                            if pkt.len() == VOICE_HEADER_LEN {
                                if let Ok(hdr) = VoiceHeader::parse(&pkt) {
                                    if hdr.packet_type == VoicePacketType::KeepAliveAck {
                                        continue;
                                    }
                                }
                            }
                            match cipher_recv.decrypt_packet(&pkt) {
                                Ok((hdr, payload)) => {
                                    if hdr.packet_type == VoicePacketType::Audio
                                        && hdr.user_id != user_id
                                    {
                                        shared_recv.rx_packets.fetch_add(1, Ordering::Relaxed);
                                        shared_recv
                                            .rx_bytes
                                            .fetch_add(pkt.len() as u64, Ordering::Relaxed);
                                        let _ = net_in_tx.try_send((
                                            hdr.user_id,
                                            hdr.sequence,
                                            payload,
                                        ));
                                    }
                                }
                                Err(_) => {
                                    shared_recv
                                        .rx_decrypt_errors
                                        .fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    })
                    .context("spawn ws recv thread")?;
            }
        }

        // --- Thread 2: Opus Encoder + Ordered Outbound Queue ---
        {
            let stop = stop.clone();
            let shared = shared.clone();
            let cipher = cipher;
            let net_out = net_out_tx;

            std::thread::Builder::new()
                .name("vox-encode".into())
                .spawn(move || {
                    let mut encoder = match Encoder::new(
                        SampleRate::Hz48000,
                        Channels::Mono,
                        Application::Voip,
                    ) {
                        Ok(mut e) => {
                            let _ = e.set_vbr(true);
                            let _ = e.set_vbr_constraint(false);
                            let _ = e.set_inband_fec(true);
                            e
                        }
                        Err(e) => {
                            warn!("Failed to initialize Opus encoder: {e}");
                            return;
                        }
                    };

                    let mut current_mode = shared.quality_mode();
                    let mut current_profile = select_opus_profile(current_mode, 0, 0, 0, 0);
                    apply_opus_profile(&mut encoder, current_profile, &shared);

                    let mut last_adapt = Instant::now();
                    let mut prev_plc = shared.rx_plc_frames.load(Ordering::Relaxed);
                    let mut prev_drop = shared.tx_dropped.load(Ordering::Relaxed);
                    let mut upgrade_streak = 0u8;

                    let mut processor = VoiceProcessor::new();
                    let mut out_buf = [0u8; 1024];
                    // Randomize starting sequence and timestamp epoch per engine start so
                    // ChaCha20-Poly1305 nonces never collide across reconnects.
                    let mut seq = OsRng.next_u32() & 0x7FFF_FFFF;
                    let mut ts = OsRng.next_u32();

                    while !stop.load(Ordering::Relaxed) {
                        let desired_mode = shared.quality_mode();
                        let adapt_due = last_adapt.elapsed() >= Duration::from_millis(500);
                        if desired_mode != current_mode || adapt_due {
                            let now_plc = shared.rx_plc_frames.load(Ordering::Relaxed);
                            let now_drop = shared.tx_dropped.load(Ordering::Relaxed);
                            let plc_delta = now_plc.saturating_sub(prev_plc);
                            let drop_delta = now_drop.saturating_sub(prev_drop);
                            prev_plc = now_plc;
                            prev_drop = now_drop;
                            last_adapt = Instant::now();

                            let ping = shared.latest_ping_ms.load(Ordering::Relaxed);
                            let jitter = shared.ping_jitter_ms.load(Ordering::Relaxed);
                            let candidate = select_opus_profile(
                                desired_mode,
                                ping,
                                jitter,
                                plc_delta,
                                drop_delta,
                            );

                            let should_apply = if desired_mode != current_mode {
                                current_mode = desired_mode;
                                upgrade_streak = 0;
                                true
                            } else if candidate.bitrate_bps < current_profile.bitrate_bps {
                                // Fast backoff on packet loss / latency spike.
                                upgrade_streak = 0;
                                true
                            } else if candidate.bitrate_bps > current_profile.bitrate_bps {
                                // Require 2 consecutive clean windows (~1 s) before stepping up.
                                upgrade_streak = upgrade_streak.saturating_add(1);
                                if upgrade_streak >= 2 {
                                    upgrade_streak = 0;
                                    true
                                } else {
                                    false
                                }
                            } else {
                                upgrade_streak = 0;
                                candidate != current_profile
                            };

                            if should_apply {
                                current_profile = candidate;
                                apply_opus_profile(&mut encoder, current_profile, &shared);
                            }
                        }

                        let Ok(mut frame_box) = cap_rx.recv_timeout(Duration::from_millis(100))
                        else {
                            continue;
                        };
                        let frame = frame_box.as_mut_slice();

                        if shared.self_muted.load(Ordering::Relaxed) {
                            let _ = cap_free_tx.try_send(frame_box);
                            shared.set_self_level(0.0);
                            shared
                                .last_rms_bits
                                .store(0.0f32.to_bits(), Ordering::Relaxed);
                            shared
                                .vad_prob_bits
                                .store(0.0f32.to_bits(), Ordering::Relaxed);
                            shared.gate_open.store(false, Ordering::Relaxed);
                            continue;
                        }

                        let ai_on = shared.ai_denoise.load(Ordering::Relaxed);
                        let high_fidelity = current_mode == AudioQuality::High;
                        let (should_send, speaking, rms, vad) =
                            processor.process(frame, ai_on, high_fidelity);
                        shared.last_rms_bits.store(rms.to_bits(), Ordering::Relaxed);
                        shared.vad_prob_bits.store(vad.to_bits(), Ordering::Relaxed);
                        shared.gate_open.store(should_send, Ordering::Relaxed);
                        shared.set_self_level((rms * 4.5).clamp(0.0, 1.0));
                        if speaking {
                            shared.mark_speaking(user_id);
                        }
                        if !should_send {
                            let _ = cap_free_tx.try_send(frame_box);
                            continue;
                        }

                        if shared.echo_suppression.load(Ordering::Relaxed)
                            && shared.remote_speaking.load(Ordering::Relaxed)
                            && rms < 0.045
                        {
                            for s in frame.iter_mut() {
                                *s *= 0.25;
                            }
                        }

                        let enc_res = encoder.encode_float(frame, &mut out_buf);
                        // Recycle capture buffer back to RT pool immediately.
                        let _ = cap_free_tx.try_send(frame_box);

                        match enc_res {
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

        // --- Thread 3: Per-peer Jitter Buffer + Opus Decoder + Multi-Speaker Mixer ---
        {
            let stop = stop.clone();

            std::thread::Builder::new()
                .name("vox-mix".into())
                .spawn(move || {
                    let mut peers: HashMap<u32, PeerDecoder> = HashMap::new();
                    let mut active_uids: Vec<u32> = Vec::with_capacity(6);
                    let tick = Duration::from_millis(20);
                    let mut next_tick = Instant::now() + tick;

                    while !stop.load(Ordering::Relaxed) {
                        // Purge departed peers so decoder/jitter memory never leaks.
                        if let Ok(mut removed) = shared.removed_peers.lock() {
                            for uid in removed.drain(..) {
                                peers.remove(&uid);
                            }
                        }

                        while let Ok((uid, seq, payload)) = net_in_rx.try_recv() {
                            if let std::collections::hash_map::Entry::Vacant(e) = peers.entry(uid) {
                                if let Ok(dec) = PeerDecoder::new() {
                                    e.insert(dec);
                                }
                            }
                            if let Some(entry) = peers.get_mut(&uid) {
                                entry.jitter.push(seq, payload);
                            }
                        }

                        active_uids.clear();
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
                                        active_uids.push(uid);
                                    }
                                }
                                PopResult::Missing => {
                                    shared.rx_plc_frames.fetch_add(1, Ordering::Relaxed);
                                    if peer
                                        .decoder
                                        .decode_float(None::<&[u8]>, &mut peer.pcm[..], true)
                                        .is_ok()
                                    {
                                        active_uids.push(uid);
                                    }
                                }
                                PopResult::Idle => {}
                            }
                        }

                        shared
                            .active_mix_peers
                            .store(active_uids.len() as u32, Ordering::Relaxed);

                        if play_tx.len() <= 6 {
                            if let Ok(mut out_box) = play_free_rx.try_recv() {
                                let gains = shared
                                    .peer_gains
                                    .lock()
                                    .map(|g| g.clone())
                                    .unwrap_or_default();
                                let mutes = shared
                                    .peer_mutes
                                    .lock()
                                    .map(|m| m.clone())
                                    .unwrap_or_default();
                                let master = shared.master_gain.lock().map(|m| *m).unwrap_or(1.0);

                                let refs: Vec<(u32, &[f32])> = active_uids
                                    .iter()
                                    .filter_map(|uid| {
                                        peers.get(uid).map(|p| (*uid, p.pcm.as_slice()))
                                    })
                                    .collect();
                                mix_frames(&refs, &gains, &mutes, master, out_box.as_mut_slice());
                                shared.remote_speaking.store(
                                    rms_level(out_box.as_slice()) > 0.015,
                                    Ordering::Relaxed,
                                );
                                let _ = play_tx.try_send(out_box);
                            }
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

fn send_resampled_frame(
    frame: &[f32; FRAME_SIZE],
    free_rx: &Receiver<FrameBuf>,
    tx: &Sender<FrameBuf>,
) {
    if let Ok(mut box_buf) = free_rx.try_recv() {
        box_buf.copy_from_slice(frame);
        let _ = tx.try_send(box_buf);
    }
}

fn start_input_stream(
    device: &cpal::Device,
    tx: Sender<FrameBuf>,
    free_rx: Receiver<FrameBuf>,
    err_flag: Arc<AtomicBool>,
) -> Result<Stream> {
    let supported = device.default_input_config()?;
    let config: StreamConfig = supported.clone().into();
    let channels = config.channels.max(1) as usize;
    let inv_ch = 1.0 / channels as f32;
    let sample_rate = config.sample_rate.0;
    let mut resampler = FrameResampler::new(sample_rate);

    let err_fn = move |err| {
        warn!("Audio input error: {err}");
        err_flag.store(true, Ordering::Relaxed);
    };

    let stream = match supported.sample_format() {
        SampleFormat::F32 => device.build_input_stream(
            &config,
            move |data: &[f32], _| {
                for chunk in data.chunks(channels) {
                    let sum: f32 = chunk.iter().copied().sum();
                    resampler.push_sample(sum * inv_ch, |f| {
                        send_resampled_frame(f, &free_rx, &tx);
                    });
                }
            },
            err_fn,
            None,
        )?,
        SampleFormat::I16 => device.build_input_stream(
            &config,
            move |data: &[i16], _| {
                const SCALE: f32 = 1.0 / 32768.0;
                for chunk in data.chunks(channels) {
                    let sum: f32 = chunk.iter().map(|&s| s as f32 * SCALE).sum();
                    resampler.push_sample(sum * inv_ch, |f| {
                        send_resampled_frame(f, &free_rx, &tx);
                    });
                }
            },
            err_fn,
            None,
        )?,
        SampleFormat::U16 => device.build_input_stream(
            &config,
            move |data: &[u16], _| {
                const SCALE: f32 = 1.0 / 32768.0;
                for chunk in data.chunks(channels) {
                    let sum: f32 = chunk.iter().map(|&s| (s as f32 - 32768.0) * SCALE).sum();
                    resampler.push_sample(sum * inv_ch, |f| {
                        send_resampled_frame(f, &free_rx, &tx);
                    });
                }
            },
            err_fn,
            None,
        )?,
        SampleFormat::I32 => device.build_input_stream(
            &config,
            move |data: &[i32], _| {
                const SCALE: f32 = 1.0 / 2_147_483_648.0;
                for chunk in data.chunks(channels) {
                    let sum: f32 = chunk.iter().map(|&s| s as f32 * SCALE).sum();
                    resampler.push_sample(sum * inv_ch, |f| {
                        send_resampled_frame(f, &free_rx, &tx);
                    });
                }
            },
            err_fn,
            None,
        )?,
        other => anyhow::bail!("Unsupported input sample format: {other:?}"),
    };
    Ok(stream)
}

struct OutputPlayout {
    rx: Receiver<FrameBuf>,
    free_tx: Sender<FrameBuf>,
    shared: Arc<AudioSharedState>,
    current: FrameBuf,
    next: Option<FrameBuf>,
    pos: f64,
    step: f64,
    is_native_48k: bool,
}

impl OutputPlayout {
    fn new(
        out_rate: u32,
        rx: Receiver<FrameBuf>,
        free_tx: Sender<FrameBuf>,
        shared: Arc<AudioSharedState>,
    ) -> Self {
        Self {
            rx,
            free_tx,
            shared,
            current: Box::new([0.0f32; FRAME_SIZE]),
            next: None,
            pos: FRAME_SIZE as f64,
            step: SAMPLE_RATE as f64 / out_rate as f64,
            is_native_48k: out_rate == SAMPLE_RATE,
        }
    }

    #[inline]
    fn next_sample(&mut self) -> f32 {
        if self.pos >= FRAME_SIZE as f64 {
            if let Some(nxt) = self.next.take() {
                let old = std::mem::replace(&mut self.current, nxt);
                let _ = self.free_tx.try_send(old);
            } else if let Ok(fresh) = self.rx.try_recv() {
                let old = std::mem::replace(&mut self.current, fresh);
                let _ = self.free_tx.try_send(old);
            } else {
                // Zero-allocation underrun handling: clear pre-allocated buffer in-place.
                self.shared.play_underruns.fetch_add(1, Ordering::Relaxed);
                self.current.fill(0.0);
            }

            if !self.is_native_48k && self.next.is_none() {
                self.next = self.rx.try_recv().ok();
            }
            self.pos = if self.is_native_48k {
                0.0
            } else {
                (self.pos - FRAME_SIZE as f64).max(0.0)
            };
        }

        let idx = self.pos as usize;
        let sample = if self.is_native_48k {
            self.current.get(idx).copied().unwrap_or(0.0)
        } else {
            let frac = (self.pos - idx as f64) as f32;
            let s0 = self.current.get(idx).copied().unwrap_or(0.0);
            let s1 = if idx + 1 < FRAME_SIZE {
                self.current[idx + 1]
            } else {
                self.next.as_ref().map(|n| n[0]).unwrap_or(s0)
            };
            s0 + (s1 - s0) * frac
        };
        self.pos += self.step;
        sample
    }
}

fn start_output_stream(
    device: &cpal::Device,
    rx: Receiver<FrameBuf>,
    free_tx: Sender<FrameBuf>,
    shared: Arc<AudioSharedState>,
    err_flag: Arc<AtomicBool>,
) -> Result<Stream> {
    let supported = device.default_output_config()?;
    let config: StreamConfig = supported.clone().into();
    let channels = config.channels.max(1) as usize;
    let out_rate = config.sample_rate.0;
    let mut playout = OutputPlayout::new(out_rate, rx, free_tx, shared);

    let err_fn = move |err| {
        warn!("Audio output error: {err}");
        err_flag.store(true, Ordering::Relaxed);
    };

    let stream = match supported.sample_format() {
        SampleFormat::F32 => device.build_output_stream(
            &config,
            move |data: &mut [f32], _| {
                for frame_out in data.chunks_mut(channels) {
                    let s = playout.next_sample();
                    frame_out.fill(s);
                }
            },
            err_fn,
            None,
        )?,
        SampleFormat::I16 => device.build_output_stream(
            &config,
            move |data: &mut [i16], _| {
                for frame_out in data.chunks_mut(channels) {
                    let s = (playout.next_sample().clamp(-1.0, 1.0) * i16::MAX as f32) as i16;
                    frame_out.fill(s);
                }
            },
            err_fn,
            None,
        )?,
        SampleFormat::U16 => device.build_output_stream(
            &config,
            move |data: &mut [u16], _| {
                for frame_out in data.chunks_mut(channels) {
                    let s = ((playout.next_sample().clamp(-1.0, 1.0) * 32767.0) + 32768.0) as u16;
                    frame_out.fill(s);
                }
            },
            err_fn,
            None,
        )?,
        SampleFormat::I32 => device.build_output_stream(
            &config,
            move |data: &mut [i32], _| {
                for frame_out in data.chunks_mut(channels) {
                    let s = (playout.next_sample().clamp(-1.0, 1.0) * i32::MAX as f32) as i32;
                    frame_out.fill(s);
                }
            },
            err_fn,
            None,
        )?,
        other => anyhow::bail!("Unsupported output sample format: {other:?}"),
    };
    Ok(stream)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpusProfile {
    pub application: Application,
    pub bitrate_bps: i32,
    pub bandwidth: Bandwidth,
    pub signal: Signal,
    pub complexity: u8,
    pub loss_perc: u8,
}

/// Computes the target Opus encoder profile for either manual modes (`Low`, `Medium`, `High`)
/// or dynamic network-adaptive mode (`Auto`).
pub fn select_opus_profile(
    quality: AudioQuality,
    ping_ms: u32,
    jitter_ms: u32,
    plc_delta: u64,
    tx_dropped_delta: u64,
) -> OpusProfile {
    match quality {
        AudioQuality::Low => OpusProfile {
            application: Application::Voip,
            bitrate_bps: 12_000,
            bandwidth: Bandwidth::Wideband,
            signal: Signal::Voice,
            complexity: 5,
            loss_perc: 25,
        },
        AudioQuality::Medium => OpusProfile {
            application: Application::Voip,
            bitrate_bps: 24_000,
            bandwidth: Bandwidth::Superwideband,
            signal: Signal::Voice,
            complexity: 8,
            loss_perc: 15,
        },
        AudioQuality::High => OpusProfile {
            // Everything maxed out: fullband studio acoustic profile, 96 kbps mono, complexity 10.
            application: Application::Audio,
            bitrate_bps: 96_000,
            bandwidth: Bandwidth::Fullband,
            signal: Signal::Auto,
            complexity: 10,
            loss_perc: 20,
        },
        AudioQuality::Auto => {
            if tx_dropped_delta > 0 || plc_delta >= 5 || ping_ms > 230 || jitter_ms > 90 {
                // Congested / high-loss network -> minimum bandwidth + maximum FEC protection
                OpusProfile {
                    application: Application::Voip,
                    bitrate_bps: 12_000,
                    bandwidth: Bandwidth::Wideband,
                    signal: Signal::Voice,
                    complexity: 6,
                    loss_perc: 30,
                }
            } else if plc_delta >= 2 || ping_ms > 140 || jitter_ms > 45 {
                // Moderate / mobile / campus Wi-Fi network
                OpusProfile {
                    application: Application::Voip,
                    bitrate_bps: 20_000,
                    bandwidth: Bandwidth::Superwideband,
                    signal: Signal::Voice,
                    complexity: 8,
                    loss_perc: 25,
                }
            } else if (1..=75).contains(&ping_ms) && jitter_ms <= 20 && plc_delta == 0 {
                // Clean, low-latency link -> crisp fullband 64 kbps
                OpusProfile {
                    application: Application::Voip,
                    bitrate_bps: 64_000,
                    bandwidth: Bandwidth::Fullband,
                    signal: Signal::Auto,
                    complexity: 10,
                    loss_perc: 10,
                }
            } else {
                // Default / good link (32 kbps fullband)
                OpusProfile {
                    application: Application::Voip,
                    bitrate_bps: 32_000,
                    bandwidth: Bandwidth::Fullband,
                    signal: Signal::Voice,
                    complexity: 9,
                    loss_perc: 15,
                }
            }
        }
    }
}

fn apply_opus_profile(encoder: &mut Encoder, profile: OpusProfile, shared: &AudioSharedState) {
    let _ = encoder.set_application(profile.application);
    let _ = encoder.set_bitrate(Bitrate::BitsPerSecond(profile.bitrate_bps));
    let _ = encoder.set_max_bandwidth(profile.bandwidth);
    let _ = encoder.set_signal(profile.signal);
    let _ = encoder.set_complexity(profile.complexity);
    let _ = encoder.set_vbr(true);
    let _ = encoder.set_vbr_constraint(false);
    let _ = encoder.set_inband_fec(true);
    let _ = encoder.set_packet_loss_perc(profile.loss_perc);

    shared
        .target_bitrate_bps
        .store(profile.bitrate_bps as u32, Ordering::Relaxed);
    shared
        .target_complexity
        .store(profile.complexity as u32, Ordering::Relaxed);
    shared
        .target_loss_perc
        .store(profile.loss_perc as u32, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_quality_profiles_match_expected_tiers() {
        let low = select_opus_profile(AudioQuality::Low, 20, 2, 0, 0);
        assert_eq!(low.bitrate_bps, 12_000);
        assert_eq!(low.bandwidth, Bandwidth::Wideband);

        let med = select_opus_profile(AudioQuality::Medium, 20, 2, 0, 0);
        assert_eq!(med.bitrate_bps, 24_000);
        assert_eq!(med.bandwidth, Bandwidth::Superwideband);

        let high = select_opus_profile(AudioQuality::High, 300, 120, 10, 2);
        assert_eq!(high.bitrate_bps, 96_000);
        assert_eq!(high.complexity, 10);
        assert_eq!(high.application, Application::Audio);
        assert_eq!(high.bandwidth, Bandwidth::Fullband);
    }

    #[test]
    fn auto_quality_adapts_dynamically_to_network_metrics() {
        let initial = select_opus_profile(AudioQuality::Auto, 0, 0, 0, 0);
        assert_eq!(initial.bitrate_bps, 32_000);

        let excellent = select_opus_profile(AudioQuality::Auto, 34, 6, 0, 0);
        assert_eq!(excellent.bitrate_bps, 64_000);

        let moderate = select_opus_profile(AudioQuality::Auto, 165, 30, 0, 0);
        assert_eq!(moderate.bitrate_bps, 20_000);

        let congested = select_opus_profile(AudioQuality::Auto, 90, 20, 6, 0);
        assert_eq!(congested.bitrate_bps, 12_000);
        assert_eq!(congested.loss_perc, 30);
    }
}
