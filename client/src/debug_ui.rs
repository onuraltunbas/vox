use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::Instant;

use eframe::egui;
use vox_shared::{FRAME_DURATION_MS, FRAME_SIZE, MAX_ROOM_USERS, OPUS_BITRATE, SAMPLE_RATE};

use crate::audio::engine::AudioSharedState;
use crate::update::CURRENT_VERSION;

/// Tracks rolling client telemetry for the detailed Debug window.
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
        }
    }
}

impl DebugTelemetry {
    pub fn record_ping(&mut self, ms: u32) {
        if self.ping_history.len() >= 40 {
            self.ping_history.pop_front();
        }
        self.ping_history.push_back(ms);
    }

    pub fn update_bandwidth(&mut self, audio: &AudioSharedState) {
        let elapsed = self.last_bw_sample.elapsed().as_secs_f32();
        if elapsed < 0.8 {
            return;
        }
        let tx = audio.tx_bytes.load(Ordering::Relaxed);
        let rx = audio.rx_bytes.load(Ordering::Relaxed);
        let dtx = tx.saturating_sub(self.prev_tx_bytes) as f32;
        let drx = rx.saturating_sub(self.prev_rx_bytes) as f32;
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
        let in_name = audio.active_in_name.lock().map(|g| g.clone()).unwrap_or_default();
        let out_name = audio.active_out_name.lock().map(|g| g.clone()).unwrap_or_default();
        let in_fmt = audio.input_format.lock().map(|g| g.clone()).unwrap_or_default();
        let out_fmt = audio.output_format.lock().map(|g| g.clone()).unwrap_or_default();
        let in_rate = audio.input_rate_hz.load(Ordering::Relaxed);
        let out_rate = audio.output_rate_hz.load(Ordering::Relaxed);

        format!(
            "VOX Debug Report\n\
             Version: v{CURRENT_VERSION} ({}/{})\n\
             Uptime: {} s\n\
             Room: {} ({}/{MAX_ROOM_USERS}) | Reconnects: {}\n\
             Ping (ms): last={:?} min={:?} avg={:?} max={:?}\n\
             TX: {} pkt | {} B | {:.1} kbps | dropped={}\n\
             RX: {} pkt | {} B | {:.1} kbps | decrypt_err={}\n\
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
            room_code.unwrap_or("-"),
            peer_count,
            self.reconnect_count,
            p_last,
            p_min,
            p_avg,
            p_max,
            audio.tx_packets.load(Ordering::Relaxed),
            audio.tx_bytes.load(Ordering::Relaxed),
            self.tx_kbps,
            audio.tx_dropped.load(Ordering::Relaxed),
            audio.rx_packets.load(Ordering::Relaxed),
            audio.rx_bytes.load(Ordering::Relaxed),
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
            OPUS_BITRATE,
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

    // Simple crisp diagonal wrench silhouette (independent of system emoji fonts).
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
    telemetry.update_bandwidth(audio);
    let mut open = telemetry.open;

    egui::Window::new("Technical Info (Debug)")
        .open(&mut open)
        .default_size([400.0, 470.0])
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
                    }
                });
                ui.separator();

                ui.strong("General");
                kv(ui, "Version", &format!("v{CURRENT_VERSION}"));
                kv(ui, "Platform", &format!("{} / {}", std::env::consts::OS, std::env::consts::ARCH));
                kv(ui, "Uptime", &format!("{} s", telemetry.started_at.elapsed().as_secs()));
                kv(ui, "Room", &format!("{} ({}/{MAX_ROOM_USERS})", room_code.unwrap_or("-"), peer_count));
                kv(ui, "Reconnects", &telemetry.reconnect_count.to_string());
                kv(ui, "Transport", &telemetry.transport_mode);
                kv(ui, "Last event", &telemetry.last_event);
                if let Some(err) = &telemetry.last_error {
                    ui.colored_label(egui::Color32::from_rgb(245, 110, 110), format!("Last error: {err}"));
                }

                ui.add_space(8.0);
                ui.strong("Network & Latency");
                let (p_last, p_min, p_avg, p_max) = telemetry.ping_stats();
                kv(
                    ui,
                    "RTT Ping (ms)",
                    &format!(
                        "last={}  min={}  avg={}  max={}",
                        fmt_opt(p_last),
                        fmt_opt(p_min),
                        fmt_opt(p_avg),
                        fmt_opt(p_max)
                    ),
                );
                if !telemetry.ping_history.is_empty() {
                    draw_ping_graph(ui, &telemetry.ping_history);
                }
                kv(
                    ui,
                    "Outbound (TX)",
                    &format!(
                        "{} pkt | {:.1} KB | {:.1} kbps | dropped: {}",
                        audio.tx_packets.load(Ordering::Relaxed),
                        audio.tx_bytes.load(Ordering::Relaxed) as f64 / 1024.0,
                        telemetry.tx_kbps,
                        audio.tx_dropped.load(Ordering::Relaxed)
                    ),
                );
                kv(
                    ui,
                    "Inbound (RX)",
                    &format!(
                        "{} pkt | {:.1} KB | {:.1} kbps | errors: {}",
                        audio.rx_packets.load(Ordering::Relaxed),
                        audio.rx_bytes.load(Ordering::Relaxed) as f64 / 1024.0,
                        telemetry.rx_kbps,
                        audio.rx_decrypt_errors.load(Ordering::Relaxed)
                    ),
                );

                ui.add_space(8.0);
                ui.strong("Audio Engine & Devices");
                let in_name = audio.active_in_name.lock().map(|g| g.clone()).unwrap_or_default();
                let out_name = audio.active_out_name.lock().map(|g| g.clone()).unwrap_or_default();
                let in_fmt = audio.input_format.lock().map(|g| g.clone()).unwrap_or_default();
                let out_fmt = audio.output_format.lock().map(|g| g.clone()).unwrap_or_default();
                let in_rate = audio.input_rate_hz.load(Ordering::Relaxed);
                let out_rate = audio.output_rate_hz.load(Ordering::Relaxed);
                kv(ui, "Input device", &in_name);
                kv(
                    ui,
                    "Input format",
                    &format!("{in_rate} Hz | {} ch | {in_fmt}", audio.input_channels.load(Ordering::Relaxed)),
                );
                kv(ui, "Output device", &out_name);
                kv(
                    ui,
                    "Output format",
                    &format!(
                        "{out_rate} Hz | {} ch | {out_fmt} | {}",
                        audio.output_channels.load(Ordering::Relaxed),
                        if out_rate == SAMPLE_RATE { "fast-path" } else { "linear interp." }
                    ),
                );
                kv(
                    ui,
                    "Opus codec",
                    &format!(
                        "{SAMPLE_RATE} Hz mono | {FRAME_DURATION_MS} ms ({FRAME_SIZE} samples) | {} kbps | FEC on",
                        OPUS_BITRATE / 1000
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
                kv(ui, "RNNoise AI", if audio.ai_denoise.load(Ordering::Relaxed) { "On" } else { "Off" });
                kv(ui, "VAD probability", &format!("{:.0}%", audio.vad_prob() * 100.0));
                kv(ui, "High-Pass filter", "80 Hz");
                kv(ui, "Noise Gate", if audio.gate_open.load(Ordering::Relaxed) { "Open (sending)" } else { "Closed (silent)" });
                kv(ui, "Echo suppression", if audio.echo_suppression.load(Ordering::Relaxed) { "On" } else { "Off" });
                kv(ui, "Remote speaking", if audio.remote_speaking.load(Ordering::Relaxed) { "Yes" } else { "No" });
                kv(ui, "Push-to-Talk", if ptt { "On" } else { "Off" });

                ui.add_space(8.0);
                ui.strong("Buffers & Stability");
                kv(ui, "PLC concealed frames", &audio.rx_plc_frames.load(Ordering::Relaxed).to_string());
                kv(ui, "Playback underruns", &audio.play_underruns.load(Ordering::Relaxed).to_string());
                kv(ui, "Playback overruns", &audio.play_overruns.load(Ordering::Relaxed).to_string());
                kv(ui, "Active mixer channels", &audio.active_mix_peers.load(Ordering::Relaxed).to_string());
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
    p.rect_filled(rect, egui::Rounding::same(4.0), egui::Color32::from_rgb(20, 23, 29));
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
