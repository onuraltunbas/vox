fn main() {
    #[cfg(target_os = "linux")]
    {
        use std::path::{Path, PathBuf};

        println!("cargo:rerun-if-changed=build.rs");
        let search_dirs = [
            "/usr/lib/x86_64-linux-gnu",
            "/lib/x86_64-linux-gnu",
            "/usr/lib64",
            "/usr/lib",
        ];
        let has_dev_symlink = search_dirs
            .iter()
            .any(|d| Path::new(d).join("libasound.so").exists());

        if !has_dev_symlink {
            if let Some(runtime_so) = search_dirs
                .iter()
                .map(|d| Path::new(d).join("libasound.so.2"))
                .find(|p| p.exists())
            {
                if let Ok(out_dir) = std::env::var("OUT_DIR") {
                    let link_path = PathBuf::from(&out_dir).join("libasound.so");
                    let _ = std::fs::remove_file(&link_path);
                    #[cfg(unix)]
                    let _ = std::os::unix::fs::symlink(runtime_so, &link_path);
                    println!("cargo:rustc-link-search=native={out_dir}");
                }
            }
        }
    }
}
