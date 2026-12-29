use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const LATEST_RELEASE_API: &str = "https://api.github.com/repos/onuraltunbas/vox/releases/latest";
const FALLBACK_DOWNLOAD_URL: &str = "https://getvox.duckdns.org";

#[derive(Debug, Clone)]
pub struct UpdateInfo {
    pub version: String,
    pub url: String,
    pub asset_url: Option<String>,
    pub sha256_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GithubAsset {
    name: String,
    browser_download_url: String,
}

#[derive(Debug, Deserialize)]
struct GithubRelease {
    tag_name: String,
    html_url: Option<String>,
    #[serde(default)]
    assets: Vec<GithubAsset>,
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

fn target_asset_name() -> &'static str {
    #[cfg(target_os = "windows")]
    {
        "vox-client-windows-x86_64.exe"
    }
    #[cfg(not(target_os = "windows"))]
    {
        "vox-client-linux-x86_64"
    }
}

/// Parses a standard `sha256sum` line (`<64-hex>  filename` or bare `<64-hex>`).
pub fn parse_sha256_hex(text: &str) -> Option<[u8; 32]> {
    let token = text.split_whitespace().next()?.trim();
    if token.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in token.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let hex_str = std::str::from_utf8(chunk).ok()?;
        out[i] = u8::from_str_radix(hex_str, 16).ok()?;
    }
    Some(out)
}

pub fn verify_binary_integrity(bytes: &[u8], expected_sha256: &[u8; 32]) -> bool {
    if bytes.len() < 100_000 {
        return false;
    }
    #[cfg(target_os = "windows")]
    if !bytes.starts_with(b"MZ") {
        return false;
    }
    #[cfg(target_os = "linux")]
    if !bytes.starts_with(b"\x7fELF") {
        return false;
    }
    let actual = Sha256::digest(bytes);
    actual.as_slice() == expected_sha256
}

fn is_system_package_path(exe: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        exe.starts_with("/usr/") || exe.starts_with("/bin/") || exe.starts_with("/opt/")
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = exe;
        false
    }
}

/// Spawns a non-blocking background check against GitHub Releases.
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
                let want = target_asset_name();
                let want_sha = format!("{want}.sha256");
                let mut asset_url = None;
                let mut sha256_url = None;
                for a in release.assets {
                    if a.name == want {
                        asset_url = Some(a.browser_download_url);
                    } else if a.name == want_sha {
                        sha256_url = Some(a.browser_download_url);
                    }
                }
                if let Ok(mut guard) = slot.lock() {
                    *guard = Some(UpdateInfo {
                        version,
                        url,
                        asset_url,
                        sha256_url,
                    });
                }
            }
        });
}

/// Downloads the latest platform binary + `.sha256` manifest, verifies SHA-256 and
/// executable magic header, atomically swaps the current executable, and relaunches VOX.
pub fn spawn_self_update(
    asset_url: String,
    sha256_url: Option<String>,
    status_slot: Arc<Mutex<Option<String>>>,
) {
    let _ = std::thread::Builder::new()
        .name("vox-self-update".into())
        .spawn(move || {
            let set_status = |s: &str| {
                if let Ok(mut g) = status_slot.lock() {
                    *g = Some(s.to_string());
                }
            };

            let Ok(exe_path) = std::env::current_exe() else {
                set_status("Cannot locate executable.");
                return;
            };

            if is_system_package_path(&exe_path) {
                set_status("Installed via .deb package — click Download for .deb update.");
                return;
            }

            let Some(sha_url) = sha256_url else {
                set_status("Checksum missing on release — use Download button.");
                return;
            };

            set_status("Verifying checksum...");
            let agent = ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .build();

            let Ok(sha_resp) = agent
                .get(&sha_url)
                .set("User-Agent", &format!("vox-client/{CURRENT_VERSION}"))
                .call()
            else {
                set_status("Could not fetch SHA-256 checksum. Use Download.");
                return;
            };
            let Ok(sha_text) = sha_resp.into_string() else {
                set_status("Could not read SHA-256 checksum. Use Download.");
                return;
            };

            let Some(expected_sha) = parse_sha256_hex(&sha_text) else {
                set_status("Invalid SHA-256 manifest. Use Download.");
                return;
            };

            set_status("Downloading update...");
            let resp = match agent
                .get(&asset_url)
                .set("User-Agent", &format!("vox-client/{CURRENT_VERSION}"))
                .call()
            {
                Ok(r) => r,
                Err(_) => {
                    set_status("Download failed. Use Download button.");
                    return;
                }
            };

            let mut bytes = Vec::with_capacity(14 * 1024 * 1024);
            if resp
                .into_reader()
                .take(64 * 1024 * 1024)
                .read_to_end(&mut bytes)
                .is_err()
            {
                set_status("Interrupted download. Use Download button.");
                return;
            }

            if !verify_binary_integrity(&bytes, &expected_sha) {
                set_status("SHA-256 verification failed! Update aborted.");
                return;
            }

            let new_path = exe_path.with_extension("new");
            let old_path = exe_path.with_extension("old");

            if std::fs::write(&new_path, &bytes).is_err() {
                set_status("Cannot write update (permission denied). Use Download.");
                return;
            }

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&new_path, std::fs::Permissions::from_mode(0o755));
            }

            let _ = std::fs::remove_file(&old_path);
            if std::fs::rename(&exe_path, &old_path).is_err() {
                let _ = std::fs::remove_file(&new_path);
                set_status("Cannot replace running binary.");
                return;
            }
            if std::fs::rename(&new_path, &exe_path).is_err() {
                let _ = std::fs::rename(&old_path, &exe_path);
                set_status("Update failed, restored previous version.");
                return;
            }

            set_status("Restarting...");
            let _ = std::process::Command::new(&exe_path).spawn();
            std::process::exit(0);
        });
}

/// Registers the `vox://` invite URL scheme for the current user (no admin/sudo required).
pub fn register_protocol_handler() -> Result<String, String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let exe_str = exe.to_string_lossy();

    #[cfg(target_os = "linux")]
    {
        let home = std::env::var("HOME").map_err(|_| "HOME not set".to_string())?;
        let app_dir = std::path::PathBuf::from(home).join(".local/share/applications");
        std::fs::create_dir_all(&app_dir).map_err(|e| e.to_string())?;
        let desktop_path = app_dir.join("vox.desktop");
        let content = format!(
            "[Desktop Entry]\nName=VOX\nExec=\"{exe_str}\" %u\nType=Application\nTerminal=false\nMimeType=x-scheme-handler/vox;\n"
        );
        std::fs::write(&desktop_path, content).map_err(|e| e.to_string())?;
        let _ = std::process::Command::new("xdg-mime")
            .args(["default", "vox.desktop", "x-scheme-handler/vox"])
            .status();
        Ok("vox:// links registered!".to_string())
    }

    #[cfg(target_os = "windows")]
    {
        let cmd_val = format!("\"{exe_str}\" \"%1\"");
        let s1 = std::process::Command::new("reg")
            .args([
                "add",
                r"HKCU\Software\Classes\vox",
                "/ve",
                "/d",
                "URL:VOX Invite Protocol",
                "/f",
            ])
            .status()
            .map_err(|e| e.to_string())?;
        let s2 = std::process::Command::new("reg")
            .args([
                "add",
                r"HKCU\Software\Classes\vox",
                "/v",
                "URL Protocol",
                "/d",
                "",
                "/f",
            ])
            .status()
            .map_err(|e| e.to_string())?;
        let s3 = std::process::Command::new("reg")
            .args([
                "add",
                r"HKCU\Software\Classes\vox\shell\open\command",
                "/ve",
                "/d",
                &cmd_val,
                "/f",
            ])
            .status()
            .map_err(|e| e.to_string())?;
        if s1.success() && s2.success() && s3.success() {
            Ok("vox:// links registered!".to_string())
        } else {
            Err("Registry registration failed.".to_string())
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        Err("Not supported on this platform.".to_string())
    }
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

    #[test]
    fn parses_and_verifies_sha256_manifest() {
        let mut fake_bin = vec![0u8; 120_000];
        #[cfg(target_os = "linux")]
        fake_bin[..4].copy_from_slice(b"\x7fELF");
        #[cfg(target_os = "windows")]
        fake_bin[..2].copy_from_slice(b"MZ");

        let digest = Sha256::digest(&fake_bin);
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        let line = format!("{hex}  vox-client-linux-x86_64\n");
        let parsed = parse_sha256_hex(&line).expect("parse sha256sum line");
        assert!(verify_binary_integrity(&fake_bin, &parsed));

        fake_bin[500] ^= 0xFF;
        assert!(!verify_binary_integrity(&fake_bin, &parsed));
    }
}
