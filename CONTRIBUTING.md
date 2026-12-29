# Contributing to VOX

Thanks for your interest in contributing to **VOX**!

## Development Setup

1. Install [Rust](https://rustup.rs/) (1.78+).
2. On Ubuntu/Debian, install audio development headers:
   ```bash
   sudo apt install build-essential cmake pkg-config libasound2-dev libxkbcommon-dev libwayland-dev libgl1-mesa-dev
   ```
   (Opus is compiled statically from source via CMake so no extra `libopus-dev` package is required.)
3. On Windows, install the MSVC Build Tools (Desktop development with C++) and CMake.

## Building & Testing

```bash
cargo test --workspace
cargo build --release --workspace
```

## Pull Request Guidelines

- Keep changes small, focused, and well-tested.
- Run `cargo fmt --check` and `cargo clippy --workspace --all-targets` before submitting.
- Avoid heap allocations or blocking locks inside real-time audio callbacks.
- All contributions are dual-licensed under **MIT OR Apache-2.0** (the same terms as this repository).
