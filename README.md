# VOX

Open-source, ultra-simple, low-latency **5-person voice chat** built in **Rust**.
Works natively on **Ubuntu/Linux** and **Windows** — Linux and Windows users can talk to each other in the same room seamlessly.

## Key Features

- **Fixed 5-person rooms** (owner + up to 4 peers, min 1). Owner leaving closes the room.
- **Auto-generated 6-character room codes** + optional room password (Argon2id-hashed).
- **SFU-like central relay** — server forwards encrypted Opus packets without transcoding/mixing.
- **Client-side audio mixer** — per-user volume sliders (persisted locally), mute, speaking indicator, and soft-knee limiter so 5 simultaneous speakers never clip.
- **48 kHz mono Opus (20 ms frames, 48 kbps)** with in-band FEC, PLC, and adaptive jitter buffer.
- **Encrypted UDP voice** using **ChaCha20-Poly1305** AEAD.
- **Fast native desktop UI** (`eframe`/`egui`) plus a headless `--cli` mode for quick testing.

## Architecture

```
vox/
├── shared/   # Protocol messages, wire packet format, ChaCha20-Poly1305 crypto
├── server/   # Async Tokio TCP control + SFU UDP packet router (Linux VDS)
└── client/   # CPAL capture/playback, Opus, adaptive jitter buffer, mixer, egui UI
```

## Quick Start

### Build from source

**Ubuntu / Debian**
```bash
sudo apt install build-essential cmake pkg-config libasound2-dev
cargo build --release --workspace
```

**Windows**
Install MSVC Build Tools + CMake + Rust, then:
```powershell
cargo build --release --workspace
```

### Run the server (VPS / local)

```bash
./target/release/vox-server --control-bind 0.0.0.0:40001 --udp-bind 0.0.0.0:40000
```

Open ports `40000/udp` and `40001/tcp` in your firewall (e.g., `ufw allow 40000/udp && ufw allow 40001/tcp`).

### Run the desktop client

```bash
./target/release/vox-client
```

Or run in headless CLI mode for testing:
```bash
./target/release/vox-client --cli create --server 45.136.7.207:40001 --name Onur
./target/release/vox-client --cli join --server 45.136.7.207:40001 --name Ahmet --code A7K92P
```

## License

Dual-licensed under either:

- **MIT License** ([LICENSE-MIT](LICENSE-MIT))
- **Apache License, Version 2.0** ([LICENSE-APACHE](LICENSE-APACHE))

at your option.

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
