# SiopeChat Backend Documentation

**SiopeChat Backend** v2.0.0 is a single-instance local Rust daemon (`siopechat-daemon`) paired with thin async SDKs for Rust (`siopechat-client`) and Python (`siopechat-backend`), built on [WebAI Provider](https://github.com/TahsinCr/webai-provider) (`v3`).

It replaces the legacy in-process Python engine so [SiopeChat](https://github.com/TahsinCr/siopechat), [SiopeChat MCP](https://github.com/TahsinCr/siopechat-mcp), and future Desktop, Mobile, Bridge, and Server clients share **one** encrypted archive, **one** scheduler, and **one** provider pool.

## Documentation Map

- [Architecture & Lifecycle](./architecture.md) — single-instance daemon design, `IdleGrace`→`Sleep`/`Exit` state machine, forward-only self-upgrade, SQLite single-writer actor, encryption, and zero-polling scheduler.
- [API & Protocol Reference](./api-reference.md) — 5-byte framed IPC (`0x01` / `0x02`), handshake, error codes, all 12 RPC service groups, sanitized events, CLI subcommands, and Rust/Python examples.
- [Root README](../../README.md) — badges, crate table, ecosystem overview, installation, and quick start.
- [Changelog](../../CHANGELOG.md) — v2.0.0 milestones and historical v1.x releases.
- [Türkçe Dokümantasyon](../tr/README.md)

## High-Level Architecture

```mermaid
flowchart LR
    TUI["SiopeChat (TUI)"] --> IPC["Local IPC (0x01 JSON / 0x02 PCM16)"]
    MCP["SiopeChat MCP"] --> IPC
    RUST["Rust App (siopechat-client)"] --> IPC
    FUTURE["Desktop / Mobile / Bridge / Server (Future)"] -.-> IPC

    IPC --> DAEMON["siopechat-daemon (single instance)"]
    DAEMON --> BACKEND["siopechat-backend (Rust engine)"]
    BACKEND --> SQLITE["SQLite Actor (v6->v7, WAL)"]
    BACKEND --> CRYPTO["SecretBox (ChaCha20-Poly1305)"]
    BACKEND --> SCHED["Zero-Polling croner Scheduler"]
    BACKEND --> WEBAI["WebAI Provider v3 (LocalSet workers)"]
```

## Workspace Crates

| Crate / Package | Location | Responsibility |
| --- | --- | --- |
| `siopechat-protocol` | `src/protocol` | Zero-I/O wire contract: framing, handshake, RPC envelopes, error codes, typed records, sanitized events |
| `siopechat-backend` | `src/backend` | Pure Rust engine: SQLite actor, encryption, `webai-provider` bridge, unified `browser-auth`, streaming, scheduler |
| `siopechat-daemon` | `src/daemon` | Single-instance service: `daemon.lock`, UDS/Named Pipe router, lifecycle, autostart, notifications, `auth-extract` CLI |
| `siopechat-client` | `src/client` | Thin async Rust socket SDK depending only on `siopechat-protocol` |
| `siopechat-backend` *(PyPI)* | `bindings/python` | Zero-dependency thin Python `asyncio` SDK bundling `siopechat-daemon` via `maturin` (`bindings = "bin"`) |

## Migrating from v1.x to v2.0.0

| Area | v1.x (In-Process Python) | v2.0.0 (Shared Rust Daemon) |
| --- | --- | --- |
| Runtime model | Embedded Python engine per app | Single shared `siopechat-daemon` process |
| Python dependencies | `webaiprovider`, `flow*`, `orjson`, `platformdirs` | **Zero** external Python runtime dependencies |
| SQLite concurrency | Per-process thread + file locks | One single-writer Rust actor inside the daemon |
| Credentials at rest | OS file permissions + JSON | ChaCha20-Poly1305 (`SecretBox`) + sanitized events |
| Audio dictation | Python calls with base64/bytes overhead | Zero-base64 binary frame `0x02` (raw PCM16) |
| Scheduled jobs | None | Built-in zero-polling `croner` scheduler with misfire policies |
| Database compatibility | Schema v6 | Automatic `v6`→`v7` migration preserving existing data |
