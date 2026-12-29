# VOX

VOX is an open-source, lightweight voice chat application for small groups of up to 5 people. No account or sign-up is required — open the app, pick a display name, and create or join a room in seconds. Windows, Linux, and browser participants can connect together.

Website: https://getvox.duckdns.org

## Highlights

- Zero accounts or registration — join immediately with a 6-character room code.
- Fixed 5-person rooms (room closes automatically when the host leaves).
- Selectable voice quality right on the home screen: **Auto** (dynamic network-adaptive `12–64 kbps`), **Low** (`12 kbps`), **Medium** (`24 kbps`), and **High** (`96 kbps` 48 kHz fullband studio maximum).
- Live cross-platform process CPU %, memory (RSS), and real-time upload/download usage displayed directly in the app on both Windows and Linux.
- Optional room password with client-side end-to-end key derivation on desktop.
- Lightweight pure-Rust AI noise suppression (RNNoise), echo suppression, and clipping protection.
- Automatic HTTPS/WSS (port 443) fallback for restrictive networks such as campus or corporate Wi-Fi, plus cross-transport audio bridging with browser participants.
- Live audio device switching, Push-to-Talk, `vox://` invite links, and SHA-256 verified updates.
- Clean English desktop interface with a live technical diagnostics window and headless CLI mode.

## Voice Quality Modes & Estimated Bandwidth

VOX transmits **20 ms** audio frames (`50 packets/s`) only while you are actively speaking. When you are silent, the RNNoise VAD and hangover noise gate stop audio transmission completely (leaving only a `40 B` NAT keep-alive every `2 s`, roughly `0.2 MB/hour`).

### Mathematical Bandwidth Model

Each encrypted UDP voice packet over IPv4 carries:

$$\text{Overhead}_{\text{pkt}} = 24\text{ B (VOX header)} + 16\text{ B (Poly1305 tag)} + 8\text{ B (UDP)} + 20\text{ B (IPv4)} = 68\text{ B/packet}$$

At $50\text{ packets/s}$, protocol and encryption framing adds $68 \times 50 \times 8 = 27.2\text{ kbps}$ while actively speaking. Because VOX uses a selective forwarding server (SFU) rather than peer-to-peer mesh, **your upload rate never multiplies with room size** — you send one upstream voice stream regardless of whether 2 or 5 people are in the room:

$$U_{\text{active}} = R_{\text{opus}} + 27.2\text{ kbps}, \qquad D_{\text{active}}(k) = k \cdot (R_{\text{opus}} + 27.2)\text{ kbps}$$

where $R_{\text{opus}}$ is the active Opus bitrate (kbps) and $k \in [0, N-1]$ is the number of remote participants speaking at that instant. Over a one-hour session, let $D_{\text{total}} = d_{\text{self}} + \sum_{i=1}^{N-1} d_i$ denote the combined active-speech duty factor of all $N$ participants in the room (fraction of the hour spent actively speaking):

$$\text{Total Data (MB/hour)} \approx \frac{D_{\text{total}} \cdot (R_{\text{opus}} + 27.2) \cdot 1000 \cdot 3600}{8 \cdot 1024^2} + 0.2 \approx 0.429 \cdot D_{\text{total}} \cdot (R_{\text{opus}} + 27.2) + 0.2$$

### Estimated Hourly Internet Usage by Room Size (Natural Conversation)

In natural turn-taking conversation with pauses and occasional multi-speaker overlap ($D_{\text{total}} \approx 0.75$ for 2 users, $0.90$ for 3 users, $1.05$ for 4 users, and $1.20$ for 5 users):

| Mode | Opus Profile | Active Stream Wire Rate | 2 Users | 3 Users | 4 Users | 5 Users |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Low** | `12 kbps` Wideband VoIP, FEC 25% | `~39.2 kbps` (`~4.9 KB/s`) | `~13 MB/hr` | `~15 MB/hr` | `~18 MB/hr` | `~20 MB/hr` |
| **Medium** | `24 kbps` Super-wideband VoIP, FEC 15% | `~51.2 kbps` (`~6.4 KB/s`) | `~17 MB/hr` | `~20 MB/hr` | `~23 MB/hr` | `~27 MB/hr` |
| **Auto** *(Default)* | Dynamic `12–64 kbps` (`32 kbps` typical) | `~59.2 kbps` (`~7.4 KB/s` typ.) | `~19 MB/hr` | `~23 MB/hr` | `~27 MB/hr` | `~31 MB/hr` |
| **High** *(Max)* | `96 kbps` 48 kHz Fullband Audio, Comp. 10 | `~123.2 kbps` (`~15.4 KB/s`) | `~40 MB/hr` | `~48 MB/hr` | `~56 MB/hr` | `~64 MB/hr` |

*Notes:*
- **Auto mode** monitors live RTT ping, ping jitter, and packet-loss concealment (PLC) every `500 ms`: it drops immediately to `12 kbps` with `30%` FEC on congested links, and scales up to `64 kbps` fullband on clean low-latency links (`< 75 ms` RTT).
- Even in the extreme theoretical worst case where all 5 participants talk nonstop at the exact same time for a full hour ($D_{\text{total}} = 5.0$), total usage stays around `~84 MB/hr` in **Low** mode and `~265 MB/hr` in **High** studio mode.

## Estimated System Resource Usage

VOX is compiled to native machine code in Rust with zero Electron/Chromium runtime and pre-allocated lock-free real-time audio buffers:

| Resource | Idle (Home Screen) | Active 2–5 Person Room | Headless CLI (`--cli`) |
| :--- | :--- | :--- | :--- |
| **Process CPU** | `~0.1% – 0.5%` | `~0.4% – 2.2%` *(up to ~3.5% on older dual-core CPUs at High complexity 10)* | `~0.2% – 1.2%` |
| **Memory (RAM / RSS)** | `~25 – 55 MB` *(includes OS OpenGL/window driver)* | `~28 – 65 MB` *(core audio + crypto heap is `< 4 MB`)* | `~6 – 12 MB` |
| **Disk Size** | `~4 – 8 MB` single binary | Zero disk writes during calls (no audio recording) | `~4 – 8 MB` |

> **Hardware & Platform Note:** Actual CPU percentage, resident memory, and network overhead vary across machines depending on processor architecture, core count, CPU power-saving states, graphics driver (hardware GPU vs. software Mesa rasterizer), OS audio stack (WASAPI on Windows vs. PipeWire/PulseAudio/ALSA on Linux), and network interface (Ethernet, Wi-Fi, or cellular). VOX measures and displays your machine's exact live CPU %, RAM MB, and KB/s network rate in the bottom status bar.

## Downloads

Prebuilt binaries for Windows (`.exe`) and Linux (`x86_64` binary and Ubuntu/Debian `.deb`) are available from the [Releases](https://github.com/onuraltunbas/vox/releases) page and on [getvox.duckdns.org](https://getvox.duckdns.org). Older versions remain available under each release entry.

## Building from Source

Requires Rust 1.78 or newer.

### Ubuntu / Debian

```bash
sudo apt install build-essential cmake pkg-config libasound2-dev libxkbcommon-dev libwayland-dev libgl1-mesa-dev
cargo build --release --workspace
```

### Windows

Install MSVC Build Tools, CMake, and Rust, then run:

```powershell
cargo build --release --workspace
```

## Running Locally

Start the desktop client:

```bash
./target/release/vox-client
```

For quick terminal testing:

```bash
./target/release/vox-client --cli create --server <host>:<port> --name YourName
./target/release/vox-client --cli join --server <host>:<port> --name YourName --code <ROOM_CODE>
```

## Documentation

- [Legal Disclaimer & Terms of Use](LEGAL.md)
- [Contributing](CONTRIBUTING.md)
- [Security Policy](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- [Third-Party Notices](THIRD_PARTY_NOTICES.md)

## Legal Disclaimer & No Liability for Communications

VOX is provided **"AS IS"** without warranty of any kind as a neutral, open-source real-time voice communication tool. Neither the author (Onur Altunbaş) nor any contributors monitor, record, store, or control user voice sessions, and **none of them accept any civil, criminal, administrative, or financial responsibility or liability for any statements, conduct, or unlawful acts of users communicating through VOX**. All participants are solely responsible for their own communications and compliance with applicable laws. See [LEGAL.md](LEGAL.md) for the complete English and Turkish legal notice and terms of use.

## License

Dual-licensed under either the [MIT License](LICENSE-MIT) or the [Apache License, Version 2.0](LICENSE-APACHE), at your option.
