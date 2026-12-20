# Security Policy

## Supported Versions

| Version | Supported |
| ------- | --------- |
| 0.1.x   | Yes       |

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report them privately via GitHub Security Advisories on this repository:
https://github.com/onuraltunbas/vox/security/advisories/new

Include:
- A description of the vulnerability and its potential impact.
- Steps to reproduce or a minimal proof of concept.
- Affected OS / version.

We aim to acknowledge reports within 72 hours and ship a fix as quickly as possible.

## Current Security Scope (0.1.0)

- Room passwords are verified using salted **Argon2id** hashes on the server.
- Voice UDP packets are encrypted and authenticated with **ChaCha20-Poly1305** using a per-room random 256-bit key distributed on join.
- Full end-to-end encryption (zero-knowledge group key exchange where even the relay server never sees the room key) and TLS wrapping for the control channel are planned for the next security milestone.
