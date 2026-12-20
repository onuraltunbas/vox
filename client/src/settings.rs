use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use directories::ProjectDirs;
use serde::{Deserialize, Serialize};

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    pub display_name: String,
    pub master_volume: f32,
    pub peer_volumes: HashMap<String, f32>,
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

/// Returns the HTTPS/WSS (port 443) fallback endpoint used automatically on
/// restrictive networks such as eduroam where raw TCP/UDP ports are blocked.
pub fn resolve_wss_url() -> String {
    if let Ok(val) = std::env::var("VOX_WSS_URL") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    concat!("wss://", "getvox", ".duckdns.org", "/ws").to_string()
}
