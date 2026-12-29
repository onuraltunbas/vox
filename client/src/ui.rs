use std::sync::{atomic::Ordering, Arc, Mutex};
use std::time::Duration;

use eframe::egui;
use vox_shared::{PeerInfo, MAX_ROOM_USERS};

use crate::audio::engine::{list_audio_devices, AudioSharedState};
use crate::debug_ui::{show_debug_window, wrench_button, DebugTelemetry};
use crate::network::{ActiveConnection, UiEvent};
use crate::settings::{resolve_server_addr, AppSettings, AudioQuality};
use crate::update::{
    open_in_browser, register_protocol_handler, spawn_self_update, spawn_update_check, UpdateInfo,
    CURRENT_VERSION,
};

enum Screen {
    Home,
    Connecting,
    InRoom {
        room_code: String,
        self_user_id: u32,
        has_password: bool,
        peers: Vec<PeerInfo>,
        copied_label: Option<&'static str>,
        reconnecting: bool,
    },
}

pub struct VoxApp {
    rt: tokio::runtime::Runtime,
    settings: AppSettings,
    audio: Arc<AudioSharedState>,
    conn: Option<ActiveConnection>,
    screen: Screen,
    join_code: String,
    password: String,
    status_error: Option<String>,
    self_muted: bool,
    available_update: Arc<Mutex<Option<UpdateInfo>>>,
    update_status: Arc<Mutex<Option<String>>>,
    update_dismissed: bool,
    input_devices: Vec<String>,
    output_devices: Vec<String>,
    ping_ms: Option<u32>,
    debug: DebugTelemetry,
    protocol_status: Option<String>,
}

impl VoxApp {
    pub fn new(rt: tokio::runtime::Runtime, initial_invite: Option<String>) -> Self {
        let settings = AppSettings::load();
        let audio = Arc::new(AudioSharedState::new(settings.master_volume));
        audio
            .ai_denoise
            .store(settings.ai_denoise, Ordering::Relaxed);
        audio
            .echo_suppression
            .store(settings.echo_suppression, Ordering::Relaxed);
        audio.set_quality_mode(settings.audio_quality);
        audio.set_devices(
            settings.input_device.clone(),
            settings.output_device.clone(),
        );
        let (input_devices, output_devices) = list_audio_devices();
        let available_update = Arc::new(Mutex::new(None));
        spawn_update_check(available_update.clone());
        Self {
            rt,
            settings,
            audio,
            conn: None,
            screen: Screen::Home,
            join_code: initial_invite.unwrap_or_default(),
            password: String::new(),
            status_error: None,
            self_muted: false,
            available_update,
            update_status: Arc::new(Mutex::new(None)),
            update_dismissed: false,
            input_devices,
            output_devices,
            ping_ms: None,
            debug: DebugTelemetry::default(),
            protocol_status: None,
        }
    }

    /// Seeds initial per-user gain from saved settings without colliding when
    /// multiple participants share the same display name (e.g. two "Guest" users).
    fn apply_saved_volume(&self, peer: &PeerInfo, all_peers: &[PeerInfo]) {
        let same_name_count = all_peers
            .iter()
            .filter(|p| p.display_name == peer.display_name)
            .count();
        let default_vol = if same_name_count <= 1 {
            self.settings
                .peer_volumes
                .get(&peer.display_name)
                .copied()
                .unwrap_or(1.0)
        } else {
            1.0
        };
        self.audio
            .ensure_peer_default_gain(peer.user_id, default_vol);
    }

    fn set_self_muted_state(&mut self, muted: bool) {
        if self.self_muted == muted && self.audio.self_muted.load(Ordering::Relaxed) == muted {
            return;
        }
        self.self_muted = muted;
        self.audio.self_muted.store(muted, Ordering::Relaxed);
        if let Screen::InRoom {
            self_user_id,
            peers,
            ..
        } = &mut self.screen
        {
            if let Some(me) = peers.iter_mut().find(|p| p.user_id == *self_user_id) {
                me.muted = muted;
            }
        }
        if let Some(conn) = &self.conn {
            conn.set_muted(muted);
        }
    }

    fn start_create_room(&mut self) {
        self.settings.save();
        self.status_error = None;
        let conn = ActiveConnection::connect_create(
            &self.rt,
            resolve_server_addr(),
            self.settings.display_name.clone(),
            self.optional_password(),
            self.audio.clone(),
        );
        self.conn = Some(conn);
        self.screen = Screen::Connecting;
    }

    fn start_join_room(&mut self) {
        let code = self.join_code.trim().to_uppercase();
        if code.len() != 6 {
            return;
        }
        self.settings.save();
        self.status_error = None;
        let conn = ActiveConnection::connect_join(
            &self.rt,
            resolve_server_addr(),
            code,
            self.settings.display_name.clone(),
            self.optional_password(),
            self.audio.clone(),
        );
        self.conn = Some(conn);
        self.screen = Screen::Connecting;
    }

    fn render_quality_selector(&mut self, ui: &mut egui::Ui, show_description: bool) {
        let active_kbps = self.audio.target_bitrate_bps.load(Ordering::Relaxed) / 1000;
        ui.horizontal(|ui| {
            ui.label(
                egui::RichText::new("Voice Quality")
                    .size(12.5)
                    .color(egui::Color32::from_rgb(160, 168, 184)),
            );
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let badge = match self.settings.audio_quality {
                    AudioQuality::Auto => format!("Adaptive · {active_kbps} kbps"),
                    AudioQuality::High => format!("Studio Max · {active_kbps} kbps"),
                    _ => format!("{active_kbps} kbps"),
                };
                ui.label(
                    egui::RichText::new(badge)
                        .size(11.5)
                        .monospace()
                        .color(egui::Color32::from_rgb(92, 224, 152)),
                );
            });
        });
        ui.add_space(4.0);

        ui.columns(4, |cols| {
            for (idx, mode) in AudioQuality::ALL.into_iter().enumerate() {
                let selected = self.settings.audio_quality == mode;
                let fill = if selected {
                    egui::Color32::from_rgb(46, 160, 102)
                } else {
                    egui::Color32::from_rgb(28, 32, 40)
                };
                let text_color = if selected {
                    egui::Color32::WHITE
                } else {
                    egui::Color32::from_rgb(195, 202, 216)
                };
                let btn = egui::Button::new(
                    egui::RichText::new(mode.short_label())
                        .size(12.5)
                        .strong()
                        .color(text_color),
                )
                .fill(fill);
                if cols[idx]
                    .add_sized([cols[idx].available_width(), 30.0], btn)
                    .on_hover_text(mode.description())
                    .clicked()
                    && !selected
                {
                    self.settings.audio_quality = mode;
                    self.audio.set_quality_mode(mode);
                    self.settings.save();
                }
            }
        });

        if show_description {
            ui.add_space(3.0);
            ui.label(
                egui::RichText::new(self.settings.audio_quality.description())
                    .size(11.0)
                    .color(egui::Color32::from_rgb(132, 140, 156)),
            );
        }
    }

    fn render_device_selectors(&mut self, ui: &mut egui::Ui, id_prefix: &str) {
        ui.horizontal(|ui| {
            ui.label(
                egui::RichText::new("Audio Devices")
                    .size(12.5)
                    .color(egui::Color32::from_rgb(160, 168, 184)),
            );
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.small_button("Refresh").clicked() {
                    let (ins, outs) = list_audio_devices();
                    self.input_devices = ins;
                    self.output_devices = outs;
                }
            });
        });
        ui.add_space(4.0);

        egui::Grid::new(format!("{id_prefix}_dev_grid"))
            .num_columns(2)
            .spacing([10.0, 6.0])
            .show(ui, |ui| {
                ui.label("Microphone");
                let combo_w = (ui.available_width() - 4.0).max(140.0);
                let cur_in = self.settings.input_device.as_deref().unwrap_or("Default");
                egui::ComboBox::from_id_salt(format!("{id_prefix}_in_dev"))
                    .selected_text(cur_in)
                    .width(combo_w)
                    .show_ui(ui, |ui| {
                        if ui
                            .selectable_label(self.settings.input_device.is_none(), "Default")
                            .clicked()
                        {
                            self.settings.input_device = None;
                            self.audio
                                .set_devices(None, self.settings.output_device.clone());
                            self.settings.save();
                        }
                        for name in &self.input_devices {
                            let selected =
                                self.settings.input_device.as_deref() == Some(name.as_str());
                            if ui.selectable_label(selected, name).clicked() {
                                self.settings.input_device = Some(name.clone());
                                self.audio.set_devices(
                                    self.settings.input_device.clone(),
                                    self.settings.output_device.clone(),
                                );
                                self.settings.save();
                            }
                        }
                    });
                ui.end_row();

                ui.label("Speaker");
                let cur_out = self.settings.output_device.as_deref().unwrap_or("Default");
                egui::ComboBox::from_id_salt(format!("{id_prefix}_out_dev"))
                    .selected_text(cur_out)
                    .width(combo_w)
                    .show_ui(ui, |ui| {
                        if ui
                            .selectable_label(self.settings.output_device.is_none(), "Default")
                            .clicked()
                        {
                            self.settings.output_device = None;
                            self.audio
                                .set_devices(self.settings.input_device.clone(), None);
                            self.settings.save();
                        }
                        for name in &self.output_devices {
                            let selected =
                                self.settings.output_device.as_deref() == Some(name.as_str());
                            if ui.selectable_label(selected, name).clicked() {
                                self.settings.output_device = Some(name.clone());
                                self.audio.set_devices(
                                    self.settings.input_device.clone(),
                                    self.settings.output_device.clone(),
                                );
                                self.settings.save();
                            }
                        }
                    });
                ui.end_row();
            });
    }

    fn poll_events(&mut self) {
        let mut events = Vec::new();
        if let Some(conn) = &self.conn {
            while let Ok(ev) = conn.event_rx.try_recv() {
                events.push(ev);
            }
        }
        for ev in events {
            match ev {
                UiEvent::Joined {
                    room_code,
                    self_user_id,
                    has_password,
                    mut peers,
                } => {
                    self.audio.clear_all_peers();
                    for p in &peers {
                        self.apply_saved_volume(p, &peers);
                    }
                    let start_muted = self.settings.push_to_talk;
                    self.status_error = None;
                    self.self_muted = start_muted;
                    self.audio.self_muted.store(start_muted, Ordering::Relaxed);
                    if start_muted {
                        if let Some(me) = peers.iter_mut().find(|p| p.user_id == self_user_id) {
                            me.muted = true;
                        }
                        if let Some(conn) = &self.conn {
                            conn.set_muted(true);
                        }
                    }
                    self.audio.reset_stream_counters();
                    self.debug.prev_tx_bytes = 0;
                    self.debug.prev_rx_bytes = 0;
                    self.debug.tx_kbs = 0.0;
                    self.debug.rx_kbs = 0.0;
                    self.debug.tx_kbps = 0.0;
                    self.debug.rx_kbps = 0.0;
                    self.debug.last_event = format!("Joined room ({room_code})");
                    self.debug.last_error = None;
                    self.screen = Screen::InRoom {
                        room_code,
                        self_user_id,
                        has_password,
                        peers,
                        copied_label: None,
                        reconnecting: false,
                    };
                }
                UiEvent::Reconnecting => {
                    self.debug.reconnect_count += 1;
                    self.debug.last_event = "Reconnecting".to_string();
                    if let Screen::InRoom { reconnecting, .. } = &mut self.screen {
                        *reconnecting = true;
                    }
                }
                UiEvent::Reconnected { peers: new_peers } => {
                    self.debug.last_event = "Reconnected".to_string();
                    if let Screen::InRoom { peers, .. } = &self.screen {
                        for old in peers {
                            if !new_peers.iter().any(|np| np.user_id == old.user_id) {
                                self.audio.remove_peer(old.user_id);
                            }
                        }
                    }
                    for p in &new_peers {
                        self.apply_saved_volume(p, &new_peers);
                    }
                    if let Screen::InRoom {
                        peers,
                        reconnecting,
                        ..
                    } = &mut self.screen
                    {
                        *peers = new_peers;
                        *reconnecting = false;
                    }
                }
                UiEvent::PeerJoined(peer) => {
                    if let Screen::InRoom { peers, .. } = &mut self.screen {
                        if !peers.iter().any(|p| p.user_id == peer.user_id) {
                            peers.push(peer.clone());
                        }
                        let snapshot = peers.clone();
                        self.apply_saved_volume(&peer, &snapshot);
                    }
                }
                UiEvent::PeerLeft(uid) => {
                    self.audio.remove_peer(uid);
                    if let Screen::InRoom { peers, .. } = &mut self.screen {
                        peers.retain(|p| p.user_id != uid);
                    }
                }
                UiEvent::PeerMuted { user_id, muted } => {
                    if let Screen::InRoom { peers, .. } = &mut self.screen {
                        if let Some(p) = peers.iter_mut().find(|p| p.user_id == user_id) {
                            p.muted = muted;
                        }
                    }
                }
                UiEvent::PingUpdated(ms) => {
                    self.ping_ms = Some(ms);
                    self.debug.record_ping(ms, &self.audio);
                }
                UiEvent::TransportMode(mode) => {
                    self.debug.transport_mode = mode;
                }
                UiEvent::RoomClosed(reason) => {
                    self.audio.clear_all_peers();
                    self.debug.tx_kbs = 0.0;
                    self.debug.rx_kbs = 0.0;
                    self.debug.tx_kbps = 0.0;
                    self.debug.rx_kbps = 0.0;
                    self.debug.last_event = "Room closed".to_string();
                    self.debug.last_error = Some(reason.clone());
                    self.conn = None;
                    self.screen = Screen::Home;
                    self.status_error = Some(reason);
                }
                UiEvent::Disconnected(reason) => {
                    self.audio.clear_all_peers();
                    self.debug.tx_kbs = 0.0;
                    self.debug.rx_kbs = 0.0;
                    self.debug.tx_kbps = 0.0;
                    self.debug.rx_kbps = 0.0;
                    self.debug.last_event = "Disconnected".to_string();
                    self.debug.last_error = Some(reason.clone());
                    self.conn = None;
                    self.screen = Screen::Home;
                    self.status_error = Some(reason);
                }
                UiEvent::Error(msg) => {
                    self.audio.clear_all_peers();
                    self.debug.last_event = "Error".to_string();
                    self.debug.last_error = Some(msg.clone());
                    self.conn = None;
                    self.screen = Screen::Home;
                    self.status_error = Some(msg);
                }
            }
        }
    }

    fn optional_password(&self) -> Option<String> {
        let trimmed = self.password.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    }
}

impl eframe::App for VoxApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_events();
        self.debug.tick(&self.audio);
        ctx.request_repaint_after(Duration::from_millis(60));

        let (dbg_room, dbg_peers) = match &self.screen {
            Screen::InRoom {
                room_code, peers, ..
            } => (Some(room_code.clone()), peers.len()),
            _ => (None, 0),
        };

        egui::TopBottomPanel::bottom("vox_footer")
            .frame(
                egui::Frame::default()
                    .fill(egui::Color32::from_rgb(17, 19, 24))
                    .inner_margin(egui::Margin::symmetric(14.0, 8.0)),
            )
            .show_separator_line(false)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    if wrench_button(ui, self.debug.open).clicked() {
                        self.debug.open = !self.debug.open;
                    }
                    ui.add_space(4.0);
                    let stats_line = format!(
                        "CPU {:.1}% · RAM {:.0} MB · ↑{:.1} ↓{:.1} KB/s",
                        self.debug.proc.cpu_percent,
                        self.debug.proc.ram_mb,
                        self.debug.tx_kbs,
                        self.debug.rx_kbs
                    );
                    ui.label(
                        egui::RichText::new(stats_line)
                            .size(11.0)
                            .monospace()
                            .color(egui::Color32::from_rgb(142, 152, 170)),
                    )
                    .on_hover_text(
                        "Live process CPU, memory (RSS), and network upload/download usage",
                    );

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.label(
                            egui::RichText::new(format!("v{CURRENT_VERSION}"))
                                .size(11.0)
                                .color(egui::Color32::from_rgb(110, 118, 132)),
                        );
                    });
                });
            });

        if self.debug.open {
            show_debug_window(
                ctx,
                &mut self.debug,
                &self.audio,
                dbg_room.as_deref(),
                dbg_peers,
                self.settings.push_to_talk,
            );
        }

        let panel_frame = egui::Frame::default()
            .fill(egui::Color32::from_rgb(17, 19, 24))
            .inner_margin(egui::Margin::symmetric(20.0, 16.0));

        egui::CentralPanel::default()
            .frame(panel_frame)
            .show(ctx, |ui| {
                ui.visuals_mut().override_text_color = Some(egui::Color32::from_rgb(235, 238, 245));

                if !self.update_dismissed {
                    let update_info = self.available_update.lock().ok().and_then(|g| g.clone());
                    let up_status = self.update_status.lock().ok().and_then(|g| g.clone());
                    if let Some(info) = update_info {
                        egui::Frame::default()
                            .fill(egui::Color32::from_rgb(28, 56, 42))
                            .stroke(egui::Stroke::new(
                                1.0_f32,
                                egui::Color32::from_rgb(62, 168, 110),
                            ))
                            .rounding(egui::Rounding::same(6.0))
                            .inner_margin(egui::Margin::symmetric(10.0, 8.0))
                            .show(ui, |ui| {
                                let label = up_status.unwrap_or_else(|| {
                                    format!(
                                        "Update available: v{} (current: v{})",
                                        info.version, CURRENT_VERSION
                                    )
                                });
                                ui.label(egui::RichText::new(label).size(12.5).strong());
                                ui.add_space(4.0);
                                ui.horizontal_wrapped(|ui| {
                                    if let (Some(asset), Some(sha)) =
                                        (&info.asset_url, &info.sha256_url)
                                    {
                                        if ui.small_button("Update Now").clicked() {
                                            spawn_self_update(
                                                asset.clone(),
                                                Some(sha.clone()),
                                                self.update_status.clone(),
                                            );
                                        }
                                    }
                                    if ui.small_button("Download").clicked() {
                                        open_in_browser(&info.url);
                                    }
                                    if ui.small_button("Dismiss").clicked() {
                                        self.update_dismissed = true;
                                    }
                                });
                            });
                        ui.add_space(10.0);
                    }
                }

                // Determine current screen variant without holding `&mut self.screen` across helpers.
                let is_home = matches!(self.screen, Screen::Home);
                let is_connecting = matches!(self.screen, Screen::Connecting);

                if is_home {
                    egui::ScrollArea::vertical()
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            ui.vertical_centered(|ui| {
                                ui.add_space(4.0);
                                ui.label(
                                    egui::RichText::new("VOX")
                                        .size(34.0)
                                        .strong()
                                        .color(egui::Color32::from_rgb(92, 224, 152)),
                                );
                                ui.label(
                                    egui::RichText::new("Low-latency 5-person voice rooms")
                                        .size(13.0)
                                        .color(egui::Color32::from_rgb(150, 158, 173)),
                                );
                            });

                            ui.add_space(18.0);

                            ui.label("Display name");
                            ui.add_sized(
                                [ui.available_width(), 32.0],
                                egui::TextEdit::singleline(&mut self.settings.display_name)
                                    .hint_text("e.g. Alex"),
                            );

                            ui.add_space(8.0);
                            ui.label("Room password (optional — enables E2EE)");
                            let pw_resp = ui.add_sized(
                                [ui.available_width(), 32.0],
                                egui::TextEdit::singleline(&mut self.password)
                                    .password(true)
                                    .hint_text("Leave blank for open room"),
                            );

                            ui.add_space(12.0);
                            self.render_quality_selector(ui, true);

                            ui.add_space(14.0);
                            let create_btn = egui::Button::new(
                                egui::RichText::new("CREATE ROOM").size(15.0).strong(),
                            )
                            .fill(egui::Color32::from_rgb(46, 160, 102));

                            let enter_on_pw = pw_resp.lost_focus()
                                && ui.input(|i| i.key_pressed(egui::Key::Enter))
                                && self.join_code.trim().is_empty();

                            if ui
                                .add_sized([ui.available_width(), 42.0], create_btn)
                                .clicked()
                                || enter_on_pw
                            {
                                self.start_create_room();
                            }

                            ui.add_space(14.0);
                            ui.separator();
                            ui.add_space(10.0);

                            ui.label("Join with room code");
                            let mut trigger_join = false;
                            ui.horizontal(|ui| {
                                let code_resp = ui.add_sized(
                                    [132.0, 36.0],
                                    egui::TextEdit::singleline(&mut self.join_code)
                                        .char_limit(6)
                                        .vertical_align(egui::Align::Center)
                                        .hint_text("A7K92P"),
                                );
                                if code_resp.lost_focus()
                                    && ui.input(|i| i.key_pressed(egui::Key::Enter))
                                {
                                    trigger_join = true;
                                }

                                let join_btn =
                                    egui::Button::new(egui::RichText::new("JOIN ROOM").strong());
                                if ui
                                    .add_sized([ui.available_width(), 36.0], join_btn)
                                    .clicked()
                                {
                                    trigger_join = true;
                                }
                            });
                            if trigger_join && self.join_code.trim().len() == 6 {
                                self.start_join_room();
                            }

                            if let Some(err) = &self.status_error {
                                ui.add_space(10.0);
                                ui.colored_label(egui::Color32::from_rgb(245, 110, 110), err);
                            }

                            ui.add_space(14.0);
                            ui.separator();
                            ui.add_space(8.0);
                            if ui
                                .checkbox(
                                    &mut self.settings.ai_denoise,
                                    "AI Noise Suppression (RNNoise)",
                                )
                                .changed()
                            {
                                self.audio
                                    .ai_denoise
                                    .store(self.settings.ai_denoise, Ordering::Relaxed);
                                self.settings.save();
                            }
                            if ui
                                .checkbox(&mut self.settings.echo_suppression, "Echo Suppression")
                                .changed()
                            {
                                self.audio
                                    .echo_suppression
                                    .store(self.settings.echo_suppression, Ordering::Relaxed);
                                self.settings.save();
                            }

                            ui.add_space(6.0);
                            self.render_device_selectors(ui, "home");

                            ui.add_space(8.0);
                            ui.horizontal_wrapped(|ui| {
                                if ui.small_button("Register vox:// links").clicked() {
                                    self.protocol_status =
                                        Some(match register_protocol_handler() {
                                            Ok(msg) => msg,
                                            Err(err) => err,
                                        });
                                }
                                if let Some(st) = &self.protocol_status {
                                    ui.label(
                                        egui::RichText::new(st)
                                            .size(11.5)
                                            .color(egui::Color32::from_rgb(150, 210, 175)),
                                    );
                                }
                            });
                        });
                    return;
                }

                if is_connecting {
                    ui.vertical_centered(|ui| {
                        ui.add_space(120.0);
                        ui.spinner();
                        ui.add_space(12.0);
                        ui.label("Connecting to server...");
                        ui.add_space(20.0);
                        if ui.button("Cancel").clicked() {
                            if let Some(conn) = self.conn.take() {
                                conn.leave();
                            }
                            self.screen = Screen::Home;
                        }
                    });
                    return;
                }

                // --- InRoom View ---
                // Handle keyboard shortcuts before borrowing `self.screen` mutably for layout.
                let mut toggle_mute_req: Option<bool> = None;
                let mut leave_req = false;

                if self.settings.push_to_talk {
                    let held = ui.input(|i| i.key_down(egui::Key::Space));
                    let want_muted = !held;
                    if want_muted != self.self_muted {
                        toggle_mute_req = Some(want_muted);
                    }
                } else if ui.input(|i| i.key_pressed(egui::Key::M)) {
                    toggle_mute_req = Some(!self.self_muted);
                }

                if let Some(want_muted) = toggle_mute_req {
                    self.set_self_muted_state(want_muted);
                }

                let mut switch_devices_open = false;

                egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        if let Screen::InRoom {
                            room_code,
                            self_user_id,
                            has_password,
                            peers,
                            copied_label,
                            reconnecting,
                        } = &mut self.screen
                        {
                            if *reconnecting {
                                egui::Frame::default()
                                    .fill(egui::Color32::from_rgb(64, 52, 22))
                                    .rounding(egui::Rounding::same(6.0))
                                    .inner_margin(egui::Margin::symmetric(10.0, 6.0))
                                    .show(ui, |ui| {
                                        ui.label(
                                            egui::RichText::new(
                                                "Reconnecting to server, keeping your room...",
                                            )
                                            .size(12.5)
                                            .strong(),
                                        );
                                    });
                                ui.add_space(8.0);
                            }

                            let code_copy = room_code.clone();
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new("VOX")
                                        .size(22.0)
                                        .strong()
                                        .color(egui::Color32::from_rgb(92, 224, 152)),
                                );
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if *has_password {
                                            ui.label(
                                                egui::RichText::new("E2EE LOCKED")
                                                    .size(11.0)
                                                    .strong()
                                                    .color(egui::Color32::from_rgb(92, 224, 152)),
                                            );
                                        }
                                        ui.label(
                                            egui::RichText::new(code_copy.as_str())
                                                .size(19.0)
                                                .strong()
                                                .monospace(),
                                        );
                                    },
                                );
                            });

                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "Participants ({}/{MAX_ROOM_USERS})",
                                        peers.len()
                                    ))
                                    .size(12.0)
                                    .color(egui::Color32::from_rgb(150, 158, 173)),
                                );
                                if let Some(ms) = self.ping_ms {
                                    let ping_color = if ms < 80 {
                                        egui::Color32::from_rgb(78, 224, 130)
                                    } else if ms < 160 {
                                        egui::Color32::from_rgb(240, 200, 75)
                                    } else {
                                        egui::Color32::from_rgb(245, 100, 100)
                                    };
                                    ui.label(
                                        egui::RichText::new(format!("· {ms} ms"))
                                            .size(12.0)
                                            .color(ping_color),
                                    );
                                }

                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        let cp_txt = if *copied_label == Some("code") {
                                            "Copied!"
                                        } else {
                                            "Copy Code"
                                        };
                                        if ui.small_button(cp_txt).clicked() {
                                            ui.output_mut(|o| o.copied_text = code_copy.clone());
                                            *copied_label = Some("code");
                                        }
                                        let inv_txt = if *copied_label == Some("link") {
                                            "Link Copied!"
                                        } else {
                                            "Invite Link"
                                        };
                                        if ui.small_button(inv_txt).clicked() {
                                            ui.output_mut(|o| {
                                                o.copied_text = format!("vox://{code_copy}")
                                            });
                                            *copied_label = Some("link");
                                        }
                                    },
                                );
                            });
                            ui.add_space(8.0);

                            let mut changed_volumes = false;
                            let peer_snapshot = peers.clone();
                            for peer in peers.iter() {
                                let is_self = peer.user_id == *self_user_id;
                                let speaking = self.audio.is_speaking(peer.user_id);
                                let dot_color = if peer.muted || (is_self && self.self_muted) {
                                    egui::Color32::from_rgb(200, 75, 75)
                                } else if speaking {
                                    egui::Color32::from_rgb(78, 224, 130)
                                } else {
                                    egui::Color32::from_rgb(90, 98, 112)
                                };

                                egui::Frame::default()
                                    .fill(egui::Color32::from_rgb(26, 29, 36))
                                    .rounding(egui::Rounding::same(8.0))
                                    .inner_margin(egui::Margin::symmetric(12.0, 9.0))
                                    .show(ui, |ui| {
                                        ui.horizontal(|ui| {
                                            let (rect, _) = ui.allocate_exact_size(
                                                egui::vec2(12.0, 12.0),
                                                egui::Sense::hover(),
                                            );
                                            ui.painter().circle_filled(
                                                rect.center(),
                                                5.0,
                                                dot_color,
                                            );

                                            let mut name = peer.display_name.clone();
                                            if peer.is_owner {
                                                name.push_str(" ★");
                                            }
                                            if is_self {
                                                name.push_str(" (You)");
                                            }
                                            ui.label(egui::RichText::new(name).strong());

                                            if !is_self {
                                                ui.with_layout(
                                                    egui::Layout::right_to_left(
                                                        egui::Align::Center,
                                                    ),
                                                    |ui| {
                                                        let mut local_mute = self
                                                            .audio
                                                            .peer_mutes
                                                            .lock()
                                                            .ok()
                                                            .and_then(|m| {
                                                                m.get(&peer.user_id).copied()
                                                            })
                                                            .unwrap_or(false);
                                                        let mute_lbl = if local_mute {
                                                            "Unmute"
                                                        } else {
                                                            "Mute"
                                                        };
                                                        if ui.small_button(mute_lbl).clicked() {
                                                            local_mute = !local_mute;
                                                            self.audio.set_peer_mute(
                                                                peer.user_id,
                                                                local_mute,
                                                            );
                                                        }

                                                        let mut vol = self
                                                            .audio
                                                            .peer_gains
                                                            .lock()
                                                            .ok()
                                                            .and_then(|g| {
                                                                g.get(&peer.user_id).copied()
                                                            })
                                                            .unwrap_or(1.0);
                                                        let pct = (vol * 100.0).round() as i32;
                                                        if ui
                                                            .add(
                                                                egui::Slider::new(
                                                                    &mut vol,
                                                                    0.0..=1.5,
                                                                )
                                                                .show_value(false),
                                                            )
                                                            .changed()
                                                        {
                                                            self.audio
                                                                .set_peer_gain(peer.user_id, vol);
                                                            let unique_name = peer_snapshot
                                                                .iter()
                                                                .filter(|p| {
                                                                    p.display_name
                                                                        == peer.display_name
                                                                })
                                                                .count()
                                                                == 1;
                                                            if unique_name {
                                                                self.settings.peer_volumes.insert(
                                                                    peer.display_name.clone(),
                                                                    vol,
                                                                );
                                                                changed_volumes = true;
                                                            }
                                                        }
                                                        ui.label(format!("{pct}%"));
                                                    },
                                                );
                                            }
                                        });
                                    });
                                ui.add_space(6.0);
                            }
                            if changed_volumes {
                                self.settings.save();
                            }
                        }

                        ui.add_space(8.0);
                        ui.separator();
                        ui.add_space(8.0);

                        self.render_quality_selector(ui, false);
                        ui.add_space(6.0);

                        ui.horizontal(|ui| {
                            ui.label("Master Volume");
                            if ui
                                .add(
                                    egui::Slider::new(&mut self.settings.master_volume, 0.0..=1.5)
                                        .custom_formatter(|v, _| {
                                            format!("{}%", (v * 100.0).round() as i32)
                                        }),
                                )
                                .changed()
                            {
                                self.audio.set_master_gain(self.settings.master_volume);
                                self.settings.save();
                            }
                        });

                        ui.horizontal_wrapped(|ui| {
                            if ui
                                .checkbox(&mut self.settings.ai_denoise, "AI Denoise")
                                .changed()
                            {
                                self.audio
                                    .ai_denoise
                                    .store(self.settings.ai_denoise, Ordering::Relaxed);
                                self.settings.save();
                            }
                            if ui
                                .checkbox(&mut self.settings.echo_suppression, "Echo Suppression")
                                .changed()
                            {
                                self.audio
                                    .echo_suppression
                                    .store(self.settings.echo_suppression, Ordering::Relaxed);
                                self.settings.save();
                            }
                        });

                        let mut ptt_toggled = false;
                        if ui
                            .checkbox(&mut self.settings.push_to_talk, "Push-to-Talk (Space)")
                            .changed()
                        {
                            self.settings.save();
                            ptt_toggled = true;
                        }
                        if ptt_toggled {
                            let target_mute = self.settings.push_to_talk;
                            self.set_self_muted_state(target_mute);
                        }

                        ui.add_space(4.0);
                        egui::CollapsingHeader::new("Audio Devices (Live Switch)")
                            .default_open(false)
                            .show(ui, |_ui| {
                                switch_devices_open = true;
                            });
                        if switch_devices_open {
                            self.render_device_selectors(ui, "room");
                        }

                        ui.add_space(6.0);
                        ui.add(
                            egui::ProgressBar::new(self.audio.self_level())
                                .desired_height(6.0)
                                .fill(egui::Color32::from_rgb(78, 224, 130)),
                        );

                        ui.add_space(10.0);
                        ui.horizontal(|ui| {
                            let mic_lbl = if self.settings.push_to_talk {
                                if self.self_muted {
                                    "PTT (HOLD SPACE)"
                                } else {
                                    "PTT: TALKING"
                                }
                            } else if self.self_muted {
                                "MIC MUTED"
                            } else {
                                "MIC ON"
                            };
                            let mic_color = if self.self_muted {
                                egui::Color32::from_rgb(180, 62, 62)
                            } else {
                                egui::Color32::from_rgb(46, 160, 102)
                            };
                            let half_w = (ui.available_width() - 8.0) * 0.54;
                            if ui
                                .add_sized(
                                    [half_w, 40.0],
                                    egui::Button::new(egui::RichText::new(mic_lbl).strong())
                                        .fill(mic_color),
                                )
                                .clicked()
                                && !self.settings.push_to_talk
                            {
                                let next = !self.self_muted;
                                self.set_self_muted_state(next);
                            }

                            if ui
                                .add_sized(
                                    [ui.available_width(), 40.0],
                                    egui::Button::new(egui::RichText::new("LEAVE ROOM").strong()),
                                )
                                .clicked()
                            {
                                leave_req = true;
                            }
                        });
                    });

                if leave_req {
                    self.audio.clear_all_peers();
                    self.debug.tx_kbs = 0.0;
                    self.debug.rx_kbs = 0.0;
                    self.debug.tx_kbps = 0.0;
                    self.debug.rx_kbps = 0.0;
                    if let Some(conn) = self.conn.take() {
                        conn.leave();
                    }
                    self.screen = Screen::Home;
                }
            });
    }
}
