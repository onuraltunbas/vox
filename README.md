# VOX

VOX is an open-source, lightweight voice chat application for small groups of up to 5 people. It runs natively on Windows and Linux, and users on both platforms can talk in the same room without extra setup.

Website: https://getvox.duckdns.org

## Highlights

- Fixed 5-person rooms (room closes when the host leaves).
- Automatically generated 6-character room codes with optional password protection.
- Low-latency audio with per-user volume controls (saved locally), mute, and speaking indicators.
- Built-in protection against clipping when multiple people speak at the same time.
- Encrypted voice transport, rate limiting, and brute-force protection.
- In-app update notifications for new releases.
- Clean, minimal desktop interface with an optional headless CLI mode.

## Downloads

Prebuilt binaries for Windows and Linux are available from the [Releases](https://github.com/onuraltunbas/vox/releases) page and on [getvox.duckdns.org](https://getvox.duckdns.org). Older versions remain available under each release entry.

## Building from Source

Requires Rust 1.78 or newer.

### Ubuntu / Debian

```bash
sudo apt install build-essential cmake pkg-config libasound2-dev
cargo build --release --workspace
```

### Windows

Install MSVC Build Tools, CMake, and Rust, then run:

```powershell
cargo build --release --workspace
```

## Running Locally

Start the client desktop app:

```bash
./target/release/vox-client
```

For quick terminal testing:

```bash
./target/release/vox-client --cli create --server <host>:<port> --name YourName
./target/release/vox-client --cli join --server <host>:<port> --name YourName --code <ROOM_CODE>
```

## Documentation

- [Contributing](CONTRIBUTING.md)
- [Security Policy](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- [Third-Party Notices](THIRD_PARTY_NOTICES.md)

## License

Dual-licensed under either the [MIT License](LICENSE-MIT) or the [Apache License, Version 2.0](LICENSE-APACHE), at your option.
