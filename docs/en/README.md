# siopechat-backend Documentation (English)

`siopechat-backend` v2.0.0 is a single-instance local Rust daemon (`siopechat-daemon`) paired with thin async SDKs for Rust (`siopechat-client`) and Python (`siopechat-backend`), built on [WebAI Provider](https://github.com/TahsinCr/webai-provider) (`v3.2.6`).

## Documentation Map

- [API & Protocol Reference](./api-reference.md) — 5-byte framed wire protocol, `SiopeBackend` services, typed records, events, and audio streaming.
- [Root README](../../README.md) — badges, crate layout, installation, and quick start.
- [Changelog](../../CHANGELOG.md) — v2.0.0 milestones and historical v1.x releases.
- [Türkçe Dokümantasyon](../tr/README.md)

## Architectural Summary

1. **Single-Instance Local Daemon:** `siopechat-daemon` holds `daemon.lock` and listens on an owner-only Unix Domain Socket (`0600`) or Windows Named Pipe (`\\.\pipe\siopechat-daemon-<sha256[:16]>`).
2. **Zero-Dependency Thin Clients:** Rust (`siopechat-client`) depends only on `siopechat-protocol`; Python (`bindings/python/siopechat_backend`) has zero runtime dependencies and bundles `siopechat-daemon` via `maturin` (`bindings = "bin"`).
3. **Single-Writer SQLite Actor:** All reads/writes pass through one dedicated actor with `v6`→`v7` migrations and Turkish Unicode case folding.
4. **Encrypted Credentials & Sanitized Events:** `SecretBox` (ChaCha20-Poly1305) protects stored cookies/secrets, and broadcast events strip sensitive fields before leaving the daemon.
5. **5-Byte Framed IPC (`0x01` / `0x02`):** JSON control/stream frames (`0x01`) share the wire with raw PCM16 binary audio frames (`0x02`).
6. **Zero-Polling Scheduler & Lifecycle:** `croner` sleeps until the exact next due job (`sleep_until`) with misfire policies. Default `daemon_start_on_boot = false`; after `IdleGrace` the daemon enters `Sleep` if enabled schedules exist, or exits cleanly.
7. **Daemon-Owned Forward-Only Upgrades:** Clients send candidate hints inside `ClientHello`; only the daemon coordinates safe upgrades.
