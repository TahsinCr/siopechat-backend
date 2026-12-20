# API & Protocol Reference (English)

## Wire Protocol (`siopechat-protocol`)

Every message on Unix Domain Socket (`0600`) or Windows Named Pipe (`\\.\pipe\siopechat-daemon-<sha256[:16]>`) uses a 5-byte little-endian header:

| Field | Size | Description |
| --- | --- | --- |
| `length` | 4 bytes (`u32 LE`) | `1 + len(payload)` (bounded by `MAX_FRAME_LEN = 16 MiB`) |
| `kind` | 1 byte | `0x01` = UTF-8 JSON control/stream frame, `0x02` = binary PCM16 audio frame (`u32 stream_id` + raw PCM bytes) |

### Handshake

Clients send `ClientHello` with `protocol_version`, `min_protocol_version`, `max_protocol_version`, `client_name`, `client_version`, and optional `candidate_daemon_version` / `candidate_daemon_path`. The daemon replies with `ServerHello` (PID, state, capabilities, update notice) or `HelloError` (`ClientUpgradeRequired` / `DaemonUpgradeRequired`).

## Services Surface

Both `SiopeClient` (Rust) and `SiopeBackend` (Python `asyncio`) expose the same RPC surface:

- `accounts` — list, verify, import cookies (with `client_req_id` idempotency), remove
- `models` — list/refresh provider catalogs with `temporary` and `project_only` context filtering
- `chats` — create, list, rename, delete, branch, move, get windowed messages
- `messages` — stream sends/edits/retries (`StreamChunk` with FIFO ordering and `StreamAccumulator` preserving text on empty `OutputEnd`/`ThinkingEnd`), cancel active streams
- `audio` — limits, transcribe file, live binary `0x02` PCM16 dictation (`start`/`push`/`finish`/`cancel`)
- `projects` — list, create, rename, instructions, attachments, memory scope (`project_only`)
- `downloads` — list downloads, bounded UTF-8-safe `read_preview()`
- `search` — cross-scope search with Turkish Unicode case folding
- `tags` — manage chat tags
- `schedules` — zero-polling `croner` schedules with misfire policies
- `settings` — load/save settings including `daemon_start_on_boot`
- `updater` — passive daily update notice check (never auto-downloads binaries)

## CLI Subcommands (`siopechat-daemon`)

- `siopechat-daemon --root <dir> [--mock]` — start or attach to the single-instance local daemon
- `siopechat-daemon auth-extract <provider> [options]` — one-shot local browser cookie extraction outputting JSON for remote-server import flows
