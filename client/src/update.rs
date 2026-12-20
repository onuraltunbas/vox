use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Deserialize;

pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const LATEST_RELEASE_API: &str = "https://api.github.com/repos/onuraltunbas/vox/releases/latest";
const FALLBACK_DOWNLOAD_URL: &str = "https://getvox.duckdns.org";

#[derive(Debug, Clone)]
pub struct UpdateInfo {
    pub version: String,
    pub url: String,
}

#[derive(Debug, Deserialize)]
struct GithubRelease {
    tag_name: String,
    html_url: Option<String>,
}

/// Parses a semver-like string such as "v0.1.2" or "0.1.2" into (major, minor, patch).
fn parse_version(raw: &str) -> Option<(u64, u64, u64)> {
    let cleaned = raw.trim().trim_start_matches('v').trim_start_matches('V');
    let mut parts = cleaned.split('.').map(|p| {
        p.split(['-', '+'])
            .next()
            .and_then(|num| num.parse::<u64>().ok())
    });
    let major = parts.next()??;
    let minor = parts.next().unwrap_or(Some(0))?;
    let patch = parts.next().unwrap_or(Some(0))?;
    Some((major, minor, patch))
}

pub fn is_newer_version(current: &str, latest: &str) -> bool {
    match (parse_version(current), parse_version(latest)) {
        (Some(cur), Some(new)) => new > cur,
        _ => false,
    }
}

/// Spawns a non-blocking background check against GitHub Releases.
/// Silently ignores network or parsing errors so startup is never delayed.
pub fn spawn_update_check(slot: Arc<Mutex<Option<UpdateInfo>>>) {
    let _ = std::thread::Builder::new()
        .name("vox-update-check".into())
        .spawn(move || {
            let agent = ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(6))
                .build();
            let Ok(resp) = agent
                .get(LATEST_RELEASE_API)
                .set("User-Agent", &format!("vox-client/{CURRENT_VERSION}"))
                .set("Accept", "application/vnd.github+json")
                .call()
            else {
                return;
            };
            let Ok(release) = resp.into_json::<GithubRelease>() else {
                return;
            };
            if is_newer_version(CURRENT_VERSION, &release.tag_name) {
                let version = release
                    .tag_name
                    .trim()
                    .trim_start_matches('v')
                    .trim_start_matches('V')
                    .to_string();
                let url = release
                    .html_url
                    .unwrap_or_else(|| FALLBACK_DOWNLOAD_URL.to_string());
                if let Ok(mut guard) = slot.lock() {
                    *guard = Some(UpdateInfo { version, url });
                }
            }
        });
}

/// Opens a URL in the user's default browser on Windows or Linux.
pub fn open_in_browser(url: &str) {
    #[cfg(target_os = "windows")]
    {
        let _ = std::process::Command::new("cmd")
            .args(["/C", "start", "", url])
            .spawn();
    }
    #[cfg(target_os = "linux")]
    {
        let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_versions_correctly() {
        assert!(is_newer_version("0.1.0", "v0.1.1"));
        assert!(is_newer_version("0.1.0", "0.2.0"));
        assert!(is_newer_version("0.1.9", "v1.0.0"));
        assert!(!is_newer_version("0.1.1", "v0.1.1"));
        assert!(!is_newer_version("0.2.0", "v0.1.9"));
        assert!(!is_newer_version("0.1.0", "invalid"));
    }
}
