use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::Instant;

use eframe::egui;
use vox_shared::{FRAME_DURATION_MS, FRAME_SIZE, MAX_ROOM_USERS, SAMPLE_RATE};

use crate::audio::engine::AudioSharedState;
use crate::sys_metrics::ProcessMetrics;
use crate::update::CURRENT_VERSION;

/// Tracks rolling client telemetry for the detailed Debug window and bottom status bar.
/// Never stores or displays the server IP address, hostname, or port.
pub struct DebugTelemetry {
    pub open: bool,
    pub started_at: Instant,
    pub ping_history: VecDeque<u32>,
    pub reconnect_count: u32,
    pub last_event: String,
    pub transport_mode: String,
    pub last_error: Option<String>,
    pub last_bw_sample: Instant,
    pub prev_tx_bytes: u64,
    pub prev_rx_bytes: u64,
    pub tx_kbps: f32,
    pub rx_kbps: f32,
    pub tx_kbs: f32,
    pub rx_kbs: f32,
    pub proc: ProcessMetrics,
}

impl Default for DebugTelemetry {
    fn default() -> Self {
        Self {
            open: false,
            started_at: Instant::now(),
            ping_history: VecDeque::with_capacity(40),
            reconnect_count: 0,
            last_event: "Ready".to_string(),
            transport_mode: "-".to_string(),
            last_error: None,
            last_bw_sample: Instant::now(),
            prev_tx_bytes: 0,
            prev_rx_bytes: 0,
            tx_kbps: 0.0,
            rx_kbps: 0.0,
            tx_kbs: 0.0,
            rx_kbs: 0.0,
            proc: ProcessMetrics::default(),
        }
    }
}

impl DebugTelemetry {
    pub fn record_ping(&mut self, ms: u32, audio: &AudioSharedState) {
        if self.ping_history.len() >= 40 {
            self.ping_history.pop_front();
        }
        self.ping_history.push_back(ms);
        audio.latest_ping_ms.store(ms, Ordering::Relaxed);

        // Compute recent jitter (max - min over the last 6 samples) for Auto quality adaptation.
        let recent: Vec<u32> = self.ping_history.iter().rev().take(6).copied().collect();
        let jitter = match (recent.iter().min(), recent.iter().max()) {
            (Some(&lo), Some(&hi)) => hi.saturating_sub(lo),
            _ => 0,
        };
        audio.ping_jitter_ms.store(jitter, Ordering::Relaxed);
    }

    /// Periodically refreshes live network KB/s & kbps plus cross-platform CPU % & RAM MB.
    pub fn tick(&mut self, audio: &AudioSharedState) {
        self.proc.refresh_if_due();
        self.update_bandwidth(audio);
    }

    pub fn update_bandwidth(&mut self, audio: &AudioSharedState) {
        let elapsed = self.last_bw_sample.elapsed().as_secs_f32();
        if elapsed < 0.8 {
            return;
        }
        let tx = audio.tx_bytes.load(Ordering::Relaxed);
        let rx = audio.rx_bytes.load(Ordering::Relaxed);
        // Handle counter resets gracefully.
        let dtx = tx.saturating_sub(self.prev_tx_bytes) as f32;
        let drx = rx.saturating_sub(self.prev_rx_bytes) as f32;
        self.tx_kbs = (dtx / 1024.0) / elapsed;
        self.rx_kbs = (drx / 1024.0) / elapsed;
        self.tx_kbps = (dtx * 8.0 / 1000.0) / elapsed;
        self.rx_kbps = (drx * 8.0 / 1000.0) / elapsed;
        self.prev_tx_bytes = tx;
        self.prev_rx_bytes = rx;
        self.last_bw_sample = Instant::now();
    }

    fn ping_stats(&self) -> (Option<u32>, Option<u32>, Option<u32>, Option<u32>) {
        if self.ping_history.is_empty() {
            return (None, None, None, None);
        }
        let last = self.ping_history.back().copied();
        let min = self.ping_history.iter().copied().min();
        let max = self.ping_history.iter().copied().max();
        let sum: u64 = self.ping_history.iter().map(|&v| v as u64).sum();
        let avg = Some((sum / self.ping_history.len() as u64) as u32);
        (last, min, avg, max)
    }

    pub fn format_report(
        &self,
        audio: &AudioSharedState,
        room_code: Option<&str>,
        peer_count: usize,
        ptt: bool,
    ) -> String {
        let (p_last, p_min, p_avg, p_max) = self.ping_stats();
        let rms = audio.last_rms();
        let dbfs = if rms > 1e-6 {
            20.0 * rms.log10()
        } else {
            -120.0
        };
        let in_name = audio
            .active_in_name
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let out_name = audio
            .active_out_name
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let in_fmt = audio
            .input_format
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let out_fmt = audio
            .output_format
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let in_rate = audio.input_rate_hz.load(Ordering::Relaxed);
        let out_rate = audio.output_rate_hz.load(Ordering::Relaxed);
        let enc_label = if audio.e2ee_active.load(Ordering::Relaxed) {
            "Zero-Knowledge E2EE (SHA-256 + ChaCha20-Poly1305)"
        } else {
            "Relay AEAD (ChaCha20-Poly1305)"
        };
        let q_mode = audio.quality_mode();
        let target_bps = audio.target_bitrate_bps.load(Ordering::Relaxed);
        let complexity = audio.target_complexity.load(Ordering::Relaxed);
        let fec_perc = audio.target_loss_perc.load(Ordering::Relaxed);

        format!(
            "VOX Debug Report\n\
             Version: v{CURRENT_VERSION} ({}/{})\n\
             Uptime: {} s | Process CPU: {:.1}% | Memory RSS: {:.1} MB\n\
             Room: {} ({}/{MAX_ROOM_USERS}) | Reconnects: {}\n\
             Transport: {}\n\
             Encryption: {}\n\
             Voice Quality: {} ({} bps, complexity {}, FEC {}%)\n\
             Ping (ms): last={:?} min={:?} avg={:?} max={:?} jitter={} ms\n\
             TX: {} pkt | {} B | {:.2} KB/s ({:.1} kbps) | dropped={}\n\
             RX: {} pkt | {} B | {:.2} KB/s ({:.1} kbps) | decrypt_err={}\n\
             PLC: {} | underrun={} | overrun={} | active_mix={}\n\
             Input: {} ({} Hz, {} ch, {})\n\
             Output: {} ({} Hz, {} ch, {}, fast48k={})\n\
             Opus: {} Hz mono | {} ms ({} samples) | {} bps | last_frame={} B\n\
             DSP: RMS={:.4} ({:.1} dBFS) | VAD={:.2} | gate={} | AI={} | echo={} | PTT={}\n\
             Last event: {}\n\
             Last error: {}",
            std::env::consts::OS,
            std::env::consts::ARCH,
            self.started_at.elapsed().as_secs(),
            self.proc.cpu_percent,
            self.proc.ram_mb,
            room_code.unwrap_or("-"),
            peer_count,
            self.reconnect_count,
            self.transport_mode,
            enc_label,
            q_mode.short_label(),
            target_bps,
            complexity,
            fec_perc,
            p_last,
            p_min,
            p_avg,
            p_max,
            audio.ping_jitter_ms.load(Ordering::Relaxed),
            audio.tx_packets.load(Ordering::Relaxed),
            audio.tx_bytes.load(Ordering::Relaxed),
            self.tx_kbs,
            self.tx_kbps,
            audio.tx_dropped.load(Ordering::Relaxed),
            audio.rx_packets.load(Ordering::Relaxed),
            audio.rx_bytes.load(Ordering::Relaxed),
            self.rx_kbs,
            self.rx_kbps,
            audio.rx_decrypt_errors.load(Ordering::Relaxed),
            audio.rx_plc_frames.load(Ordering::Relaxed),
            audio.play_underruns.load(Ordering::Relaxed),
            audio.play_overruns.load(Ordering::Relaxed),
            audio.active_mix_peers.load(Ordering::Relaxed),
            in_name,
            in_rate,
            audio.input_channels.load(Ordering::Relaxed),
            in_fmt,
            out_name,
            out_rate,
            audio.output_channels.load(Ordering::Relaxed),
            out_fmt,
            out_rate == SAMPLE_RATE,
            SAMPLE_RATE,
            FRAME_DURATION_MS,
            FRAME_SIZE,
            target_bps,
            audio.last_opus_bytes.load(Ordering::Relaxed),
            rms,
            dbfs,
            audio.vad_prob(),
            audio.gate_open.load(Ordering::Relaxed),
            audio.ai_denoise.load(Ordering::Relaxed),
            audio.echo_suppression.load(Ordering::Relaxed),
            ptt,
            self.last_event,
            self.last_error.as_deref().unwrap_or("-")
        )
    }
}

/// Draws a crisp cross-platform vector wrench button in the bottom-left corner.
pub fn wrench_button(ui: &mut egui::Ui, active: bool) -> egui::Response {
    let size = egui::vec2(28.0, 28.0);
    let (rect, response) = ui.allocate_exact_size(size, egui::Sense::click());
    let bg = if active {
        egui::Color32::from_rgb(46, 160, 102)
    } else if response.hovered() {
        egui::Color32::from_rgb(42, 48, 60)
    } else {
        egui::Color32::from_rgb(26, 29, 36)
    };
    let fg = if active {
        egui::Color32::WHITE
    } else {
        egui::Color32::from_rgb(175, 184, 200)
    };

    let p = ui.painter();
    p.rect_filled(rect, egui::Rounding::same(6.0), bg);
    p.rect_stroke(
        rect,
        egui::Rounding::same(6.0),
        egui::Stroke::new(1.0_f32, egui::Color32::from_rgb(52, 58, 72)),
    );

    let c = rect.center();
    p.line_segment(
        [c + egui::vec2(-6.0, 6.0), c + egui::vec2(4.0, -4.0)],
        egui::Stroke::new(2.4_f32, fg),
    );
    p.circle_filled(c + egui::vec2(4.8, -4.8), 4.0, fg);
    p.circle_filled(c + egui::vec2(6.5, -6.5), 2.1, bg);
    p.circle_filled(c + egui::vec2(-6.2, 6.2), 1.6, fg);

    response.on_hover_text("Technical Info (Debug)")
}

pub fn show_debug_window(
    ctx: &egui::Context,
    telemetry: &mut DebugTelemetry,
    audio: &AudioSharedState,
    room_code: Option<&str>,
    peer_count: usize,
    ptt: bool,
) {
    let mut open = telemetry.open;

    egui::Window::new("Technical Info (Debug)")
        .open(&mut open)
        .default_size([410.0, 500.0])
        .resizable(true)
        .show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.horizontal(|ui| {
                    if ui.small_button("Copy Report").clicked() {
                        let report = telemetry.format_report(audio, room_code, peer_count, ptt);
                        ui.output_mut(|o| o.copied_text = report);
                    }
                    if ui.small_button("Reset Counters").clicked() {
                        audio.reset_stream_counters();
                        telemetry.ping_history.clear();
                        telemetry.prev_tx_bytes = 0;
                        telemetry.prev_rx_bytes = 0;
                        telemetry.tx_kbs = 0.0;
                        telemetry.rx_kbs = 0.0;
                        telemetry.tx_kbps = 0.0;
                        telemetry.rx_kbps = 0.0;
                    }
                });
                ui.separator();

                let enc_label = if audio.e2ee_active.load(Ordering::Relaxed) {
                    "Zero-Knowledge E2EE"
                } else {
                    "ChaCha20-Poly1305 AEAD"
                };

                ui.strong("General & System Resources");
                kv(ui, "Version", &format!("v{CURRENT_VERSION}"));
                kv(
                    ui,
                    "Platform",
                    &format!("{} / {}", std::env::consts::OS, std::env::consts::ARCH),
                );
                kv(
                    ui,
                    "Process CPU",
                    &format!("{:.1}%", telemetry.proc.cpu_percent),
                );
                kv(
                    ui,
                    "Memory (RSS)",
                    &format!("{:.1} MB", telemetry.proc.ram_mb),
                );
                kv(
                    ui,
                    "Uptime",
                    &format!("{} s", telemetry.started_at.elapsed().as_secs()),
                );
                kv(
                    ui,
                    "Room",
                    &format!("{} ({}/{MAX_ROOM_USERS})", room_code.unwrap_or("-"), peer_count),
                );
                kv(ui, "Reconnects", &telemetry.reconnect_count.to_string());
                kv(ui, "Transport", &telemetry.transport_mode);
                kv(ui, "Encryption", enc_label);
                kv(ui, "Last event", &telemetry.last_event);
                if let Some(err) = &telemetry.last_error {
                    ui.colored_label(
                        egui::Color32::from_rgb(245, 110, 110),
                        format!("Last error: {err}"),
                    );
                }

                ui.add_space(8.0);
                ui.strong("Network & Live Bandwidth");
                let (p_last, p_min, p_avg, p_max) = telemetry.ping_stats();
                kv(
                    ui,
                    "RTT Ping (ms)",
                    &format!(
                        "last={}  min={}  avg={}  max={}  jitter={}",
                        fmt_opt(p_last),
                        fmt_opt(p_min),
                        fmt_opt(p_avg),
                        fmt_opt(p_max),
                        audio.ping_jitter_ms.load(Ordering::Relaxed)
                    ),
                );
                if !telemetry.ping_history.is_empty() {
                    draw_ping_graph(ui, &telemetry.ping_history);
                }
                kv(
                    ui,
                    "Outbound (TX)",
                    &format!(
                        "{:.2} KB/s ({:.1} kbps) | {} pkt | {:.1} KB total | drop: {}",
                        telemetry.tx_kbs,
                        telemetry.tx_kbps,
                        audio.tx_packets.load(Ordering::Relaxed),
                        audio.tx_bytes.load(Ordering::Relaxed) as f64 / 1024.0,
                        audio.tx_dropped.load(Ordering::Relaxed)
                    ),
                );
                kv(
                    ui,
                    "Inbound (RX)",
                    &format!(
                        "{:.2} KB/s ({:.1} kbps) | {} pkt | {:.1} KB total | err: {}",
                        telemetry.rx_kbs,
                        telemetry.rx_kbps,
                        audio.rx_packets.load(Ordering::Relaxed),
                        audio.rx_bytes.load(Ordering::Relaxed) as f64 / 1024.0,
                        audio.rx_decrypt_errors.load(Ordering::Relaxed)
                    ),
                );

                ui.add_space(8.0);
                ui.strong("Audio Engine & Devices");
                let in_name = audio
                    .active_in_name
                    .lock()
                    .map(|g| g.clone())
                    .unwrap_or_default();
                let out_name = audio
                    .active_out_name
                    .lock()
                    .map(|g| g.clone())
                    .unwrap_or_default();
                let in_fmt = audio
                    .input_format
                    .lock()
                    .map(|g| g.clone())
                    .unwrap_or_default();
                let out_fmt = audio
                    .output_format
                    .lock()
                    .map(|g| g.clone())
                    .unwrap_or_default();
                let in_rate = audio.input_rate_hz.load(Ordering::Relaxed);
                let out_rate = audio.output_rate_hz.load(Ordering::Relaxed);
                kv(ui, "Input device", &in_name);
                kv(
                    ui,
                    "Input format",
                    &format!(
                        "{in_rate} Hz | {} ch | {in_fmt}",
                        audio.input_channels.load(Ordering::Relaxed)
                    ),
                );
                kv(ui, "Output device", &out_name);
                kv(
                    ui,
                    "Output format",
                    &format!(
                        "{out_rate} Hz | {} ch | {out_fmt} | {}",
                        audio.output_channels.load(Ordering::Relaxed),
                        if out_rate == SAMPLE_RATE {
                            "fast-path"
                        } else {
                            "linear interp."
                        }
                    ),
                );
                let q_mode = audio.quality_mode();
                let target_kbps = audio.target_bitrate_bps.load(Ordering::Relaxed) / 1000;
                let complexity = audio.target_complexity.load(Ordering::Relaxed);
                let fec_perc = audio.target_loss_perc.load(Ordering::Relaxed);
                kv(
                    ui,
                    "Quality mode",
                    &format!(
                        "{} ({target_kbps} kbps · complexity {complexity}/10 · FEC {fec_perc}%)",
                        q_mode.short_label()
                    ),
                );
                kv(
                    ui,
                    "Opus codec",
                    &format!(
                        "{SAMPLE_RATE} Hz mono | {FRAME_DURATION_MS} ms ({FRAME_SIZE} samples) | VBR"
                    ),
                );
                kv(
                    ui,
                    "Last Opus packet",
                    &format!("{} bytes", audio.last_opus_bytes.load(Ordering::Relaxed)),
                );

                ui.add_space(8.0);
                ui.strong("Signal Processing & AI");
                let rms = audio.last_rms();
                let dbfs = if rms > 1e-6 {
                    20.0 * rms.log10()
                } else {
                    -120.0
                };
                kv(ui, "Mic RMS", &format!("{rms:.4} ({dbfs:.1} dBFS)"));
                kv(
                    ui,
                    "RNNoise AI",
                    if audio.ai_denoise.load(Ordering::Relaxed) {
                        "On"
                    } else {
                        "Off"
                    },
                );
                kv(ui, "VAD probability", &format!("{:.0}%", audio.vad_prob() * 100.0));
                kv(ui, "High-Pass filter", "80 Hz");
                kv(
                    ui,
                    "Noise Gate",
                    if audio.gate_open.load(Ordering::Relaxed) {
                        "Open (sending)"
                    } else {
                        "Closed (silent)"
                    },
                );
                kv(
                    ui,
                    "Echo suppression",
                    if audio.echo_suppression.load(Ordering::Relaxed) {
                        "On"
                    } else {
                        "Off"
                    },
                );
                kv(
                    ui,
                    "Remote speaking",
                    if audio.remote_speaking.load(Ordering::Relaxed) {
                        "Yes"
                    } else {
                        "No"
                    },
                );
                kv(ui, "Push-to-Talk", if ptt { "On" } else { "Off" });

                ui.add_space(8.0);
                ui.strong("Buffers & Stability");
                kv(
                    ui,
                    "PLC concealed frames",
                    &audio.rx_plc_frames.load(Ordering::Relaxed).to_string(),
                );
                kv(
                    ui,
                    "Playback underruns",
                    &audio.play_underruns.load(Ordering::Relaxed).to_string(),
                );
                kv(
                    ui,
                    "Playback overruns",
                    &audio.play_overruns.load(Ordering::Relaxed).to_string(),
                );
                kv(
                    ui,
                    "Active mixer channels",
                    &audio.active_mix_peers.load(Ordering::Relaxed).to_string(),
                );
            });
        });

    telemetry.open = open;
}

fn kv(ui: &mut egui::Ui, label: &str, value: &str) {
    ui.horizontal(|ui| {
        ui.label(
            egui::RichText::new(format!("{label}:"))
                .size(12.0)
                .color(egui::Color32::from_rgb(150, 158, 173)),
        );
        ui.label(egui::RichText::new(value).size(12.0).monospace());
    });
}

fn fmt_opt(v: Option<u32>) -> String {
    v.map(|n| n.to_string()).unwrap_or_else(|| "-".to_string())
}

fn draw_ping_graph(ui: &mut egui::Ui, history: &VecDeque<u32>) {
    let desired = egui::vec2(ui.available_width().min(360.0), 42.0);
    let (rect, _) = ui.allocate_exact_size(desired, egui::Sense::hover());
    let p = ui.painter();
    p.rect_filled(
        rect,
        egui::Rounding::same(4.0),
        egui::Color32::from_rgb(20, 23, 29),
    );
    let max_val = history.iter().copied().max().unwrap_or(100).max(60) as f32;
    let n = history.len().max(1);
    let bar_w = (rect.width() - 6.0) / n as f32;
    for (i, &ms) in history.iter().enumerate() {
        let h = ((ms as f32 / max_val) * (rect.height() - 8.0)).max(2.0);
        let x = rect.left() + 3.0 + i as f32 * bar_w;
        let color = if ms < 80 {
            egui::Color32::from_rgb(78, 224, 130)
        } else if ms < 160 {
            egui::Color32::from_rgb(240, 200, 75)
        } else {
            egui::Color32::from_rgb(245, 100, 100)
        };
        let bar = egui::Rect::from_min_max(
            egui::pos2(x, rect.bottom() - 3.0 - h),
            egui::pos2(x + (bar_w - 1.5).max(1.5), rect.bottom() - 3.0),
        );
        p.rect_filled(bar, egui::Rounding::same(1.0), color);
    }
}
