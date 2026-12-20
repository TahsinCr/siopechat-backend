# Architecture & Lifecycle

This guide explains the internal design decisions that keep **SiopeChat Backend** lightweight, race-free, and safe across multiple concurrent clients.

## Single-Instance Guarantee

Only one `siopechat-daemon` runs per data root (`~/.siopechat` by default):

- Acquires an exclusive lock on `daemon.lock` before opening SQLite or binding the IPC endpoint.
- Listens on an owner-only **Unix Domain Socket** (`daemon.sock`, mode `0600`) on Linux/macOS, or a **Windows Named Pipe** (`\\.\pipe\siopechat-daemon-<sha256[:16]>`) on Windows.
- The pipe hash is derived from the UTF-8 string of `home_dir` using SHA-256 (first 16 hex chars), keeping Rust (`src/backend/src/paths.rs`, `src/client/src/config.rs`) and Python (`bindings/python/siopechat_backend/_transport.py`) byte-for-byte identical.

## Daemon Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Starting
    Starting --> Active: Client connected
    Active --> IdleGrace: Last client disconnects
    IdleGrace --> Active: New client connects
    IdleGrace --> Sleep: Grace elapsed & enabled schedules exist
    IdleGrace --> Exit: Grace elapsed & no enabled schedules
    Sleep --> Active: Client connects or schedule wakes
    Sleep --> Exit: Shutdown / upgrade requested
    Active --> Exit: Pending upgrade drained & safe
```

- **Default boot setting:** `daemon_start_on_boot = false`. Enabling OS autostart is always explicit and tied to having background schedules.
- **Sleep mode:** Drops live provider sessions, caches, and SQLite handles to stay at minimal RSS while waiting for the next `croner` wake time.
- **Graceful draining:** Long-running streams are never abruptly killed by other clients.

## Daemon-Owned Forward-Only Self-Upgrade

Clients **never** kill, overwrite, or restart a running daemon directly:

1. On connection, a client sends optional `candidate_daemon_version` and `candidate_daemon_path` inside `ClientHello`.
2. If the running daemon speaks a compatible protocol range, the client works immediately without waiting.
3. The daemon verifies that the candidate is strictly newer (forward-only semver check) and stores it as a pending upgrade.
4. Once idle and drained, the daemon safely transitions to the newer binary.
5. Passive update checks run at most daily and **only emit a notification** (`update_notice` / `update.available`)—binaries are never downloaded silently.

## Storage & Encryption

### Single-Writer SQLite Actor (`src/backend/src/storage/`)

- All database reads and writes flow through a single dedicated actor channel (`rusqlite`, `WAL` mode).
- Eliminates cross-process SQLite lock contention when TUI, MCP, and scripts operate simultaneously.
- Supports automatic `v6`→`v7` schema migration without data loss.
- Provides Unicode-aware **Turkish case folding** (`İ`/`i`, `I`/`ı`) for cross-scope chat search.

### `SecretBox` & Sanitized Events

- Stored session cookies and sensitive values are encrypted at rest with **ChaCha20-Poly1305** (`SecretBox`).
- Broadcast events pass through `sanitize` before leaving the daemon, stripping forbidden fields such as `cookie`, `cookies`, `token`, `secret`, `password`, and raw audio bytes.

## Provider Isolation (`LocalSet`)

The Rust `webai-provider` async client contains raw C pointers and is `!Send`. Rather than scattering `unsafe impl Send`, **SiopeChat Backend** isolates each `WebAiSession` on a dedicated single-threaded `current_thread` runtime with a `tokio::task::LocalSet`:

- Communicates with the rest of the async engine purely over typed `mpsc` and `oneshot` channels.
- Keeps **zero `unsafe` blocks** inside `src/backend/`.
- Preserves accumulated stream text in `StreamAccumulator` when `OutputEnd` or `ThinkingEnd` arrives with empty text.

## Unified `browser-auth` & Future Mobile Support

- Desktop targets (`linux`, `macos`, `windows`) compile the desktop `browser-auth` backend directly via `cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))` without proliferating Cargo feature flags.
- Mobile targets implement the `WebViewHost` trait for in-app web sign-in rather than scraping desktop browser cookie databases.
- For future remote servers (`SiopeChat Server`), `siopechat-daemon auth-extract` performs one-shot local browser cookie extraction and returns JSON ready for idempotent import (`client_req_id`).

## Zero-Polling Scheduler (`src/backend/src/services/scheduler.rs`)

- Uses `croner` to calculate the exact next trigger instant and sleeps with `tokio::time::sleep_until`—zero periodic polling loops.
- Supports explicit misfire policies when the machine was asleep or powered off:
  - `skip` — skip missed runs and schedule the next future occurrence.
  - `run_once` — fire once on wake to catch up, then resume the normal schedule.
