use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use directories::ProjectDirs;
use serde::{Deserialize, Serialize};

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AudioQuality {
    /// Dynamically adapts Opus bitrate (12–64 kbps), bandwidth, and FEC to live network conditions.
    #[default]
    Auto,
    /// Minimum bandwidth usage (12 kbps wideband VoIP).
    Low,
    /// Balanced clarity and low data usage (24 kbps super-wideband VoIP).
    Medium,
    /// Maximum studio fidelity (96 kbps 48 kHz fullband, complexity 10, Opus Audio profile).
    High,
}

impl AudioQuality {
    pub const ALL: [AudioQuality; 4] = [
        AudioQuality::Auto,
        AudioQuality::Low,
        AudioQuality::Medium,
        AudioQuality::High,
    ];

    pub fn to_u32(self) -> u32 {
        match self {
            AudioQuality::Auto => 0,
            AudioQuality::Low => 1,
            AudioQuality::Medium => 2,
            AudioQuality::High => 3,
        }
    }

    pub fn from_u32(v: u32) -> Self {
        match v {
            1 => AudioQuality::Low,
            2 => AudioQuality::Medium,
            3 => AudioQuality::High,
            _ => AudioQuality::Auto,
        }
    }

    pub fn short_label(self) -> &'static str {
        match self {
            AudioQuality::Auto => "Auto",
            AudioQuality::Low => "Low",
            AudioQuality::Medium => "Medium",
            AudioQuality::High => "High",
        }
    }

    pub fn description(self) -> &'static str {
        match self {
            AudioQuality::Auto => "Dynamic network-adaptive (12–64 kbps, adjusts to ping & loss)",
            AudioQuality::Low => "Ultra-low data saver (12 kbps wideband, strong FEC)",
            AudioQuality::Medium => "Balanced clarity & light data (24 kbps super-wideband)",
            AudioQuality::High => {
                "Maximum studio fidelity (96 kbps · 48 kHz fullband · complexity 10)"
            }
        }
    }

    pub fn nominal_bitrate_bps(self) -> u32 {
        match self {
            AudioQuality::Auto => 32_000,
            AudioQuality::Low => 12_000,
            AudioQuality::Medium => 24_000,
            AudioQuality::High => 96_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    pub display_name: String,
    pub master_volume: f32,
    pub peer_volumes: HashMap<String, f32>,
    #[serde(default)]
    pub audio_quality: AudioQuality,
    #[serde(default = "default_true")]
    pub ai_denoise: bool,
    #[serde(default = "default_true")]
    pub echo_suppression: bool,
    #[serde(default)]
    pub push_to_talk: bool,
    #[serde(default)]
    pub input_device: Option<String>,
    #[serde(default)]
    pub output_device: Option<String>,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            display_name: "Guest".to_string(),
            master_volume: 1.0,
            peer_volumes: HashMap::new(),
            audio_quality: AudioQuality::Auto,
            ai_denoise: true,
            echo_suppression: true,
            push_to_talk: false,
            input_device: None,
            output_device: None,
        }
    }
}

impl AppSettings {
    fn config_path() -> Option<PathBuf> {
        let dirs = ProjectDirs::from("com", "onuraltunbas", "vox")?;
        Some(dirs.config_dir().join("settings.json"))
    }

    pub fn load() -> Self {
        let Some(path) = Self::config_path() else {
            return Self::default();
        };
        let Ok(content) = fs::read_to_string(path) else {
            return Self::default();
        };
        serde_json::from_str(&content).unwrap_or_default()
    }

    pub fn save(&self) {
        let Some(path) = Self::config_path() else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(json) = serde_json::to_string_pretty(self) {
            let _ = fs::write(path, json);
        }
    }
}

/// Returns the default VOX relay endpoint (overridable via `VOX_SERVER` env var).
/// Intentionally never exposed in the UI, settings file, or user-facing errors.
pub fn resolve_server_addr() -> String {
    if let Ok(val) = std::env::var("VOX_SERVER") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    concat!("getvox", ".duckdns.org", ":40001").to_string()
}

/// Derives the WebSocket fallback URL matching `server_addr` (unless `VOX_WSS_URL`
/// is explicitly provided), ensuring `--server` / `VOX_SERVER` overrides stay consistent.
pub fn resolve_wss_url_for(server_addr: &str) -> String {
    if let Ok(val) = std::env::var("VOX_WSS_URL") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }

    let trimmed = server_addr.trim();
    let host = if let Some(rest) = trimmed.strip_prefix('[') {
        rest.split(']').next().unwrap_or("127.0.0.1")
    } else {
        trimmed.rsplit_once(':').map(|(h, _)| h).unwrap_or(trimmed)
    };

    if host == "127.0.0.1" || host.eq_ignore_ascii_case("localhost") || host == "::1" {
        if host.contains(':') {
            format!("ws://[{host}]:40002/ws")
        } else {
            format!("ws://{host}:40002/ws")
        }
    } else if host.contains(':') {
        format!("wss://[{host}]/ws")
    } else {
        format!("wss://{host}/ws")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_matching_ws_url_from_server_addr() {
        assert_eq!(
            resolve_wss_url_for("voice.example.org:40001"),
            "wss://voice.example.org/ws"
        );
        assert_eq!(
            resolve_wss_url_for("127.0.0.1:40001"),
            "ws://127.0.0.1:40002/ws"
        );
        assert_eq!(resolve_wss_url_for("[::1]:40001"), "ws://[::1]:40002/ws");
    }
}
