# API & Protocol Reference

## Wire Protocol (`siopechat-protocol`)

Every message over Unix Domain Socket (`0600`) or Windows Named Pipe (`\\.\pipe\siopechat-daemon-<sha256[:16]>`) uses a 5-byte little-endian header:

| Field | Size | Description |
| --- | --- | --- |
| `length` | 4 bytes (`u32 LE`) | `1 + len(payload)` (bounded by `MAX_FRAME_LEN = 16 MiB`) |
| `kind` | 1 byte | `0x01` = UTF-8 JSON control/stream frame, `0x02` = binary PCM16 audio frame (`u32 LE stream_id` + raw PCM bytes) |

### Handshake

1. Client sends `ClientHello`:
   - `protocol_version`, `min_protocol_version`, `max_protocol_version`
   - `client_name`, `client_version`
   - Optional `candidate_daemon_version` and `candidate_daemon_path` (forward-only upgrade hint)
2. Daemon replies with:
   - `ServerHello`: `protocol_version`, `daemon_version`, `daemon_pid`, `state`, `capabilities`, optional `update_notice`, `active_clients`, `active_jobs`
   - Or `HelloError`: `client_upgrade_required` or `daemon_incompatible`

### Stream Ordering Guarantee

For both message streaming (`messages.send`) and live audio dictation (`audio.session_start`), the daemon writes `ServerFrame::Response(stream_id)` to the FIFO wire **before** spawning the stream forwarder task. Both Rust (`siopechat-client`) and Python (`bindings/python/siopechat_backend/_transport.py`) additionally buffer any early frames (`early_streams` / `early_audio`) atomically to guarantee strict FIFO delivery.

## Error Codes

| Code | Meaning |
| --- | --- |
| `protocol_error` | Invalid frame length, malformed JSON, or unexpected frame kind |
| `client_upgrade_required` | Running daemon speaks a newer protocol than the client supports |
| `daemon_incompatible` | Running daemon is older than the client's minimum protocol version |
| `daemon_unavailable` | Could not connect to or spawn `siopechat-daemon` |
| `not_found` | Requested account, chat, project, schedule, or audio session does not exist |
| `validation_error` | Missing or invalid RPC parameter / oversized frame |
| `unsupported_feature` | Requested operation is unavailable on the current platform or provider |
| `audio_error` | Audio session closed or provider transcription error |

## RPC Services Surface

The following groups describe daemon RPCs. Rust and Python expose different sets of typed helpers.

| Service | Operations |
| --- | --- |
| `accounts` | `list`, `verify`, `import_cookies` (idempotent via `client_req_id`), `remove` |
| `models` | `list` / `refresh` with optional `temporary` and `project_only` context filters |
| `chats` | `create`, `list`, `rename`, `delete`, `branch`, `move`, `get_messages` (windowed), `get_summary` |
| `messages` | `send` / edit / retry streaming (`StreamChunk`), `subscribe` (resume from `last_seq`), `cancel_stream` |
| `audio` | `limits`, `transcribe_file`, live binary `0x02` PCM16 session (`start` / `push` / `finish` / `cancel`) |
| `projects` | `list`, `create`, `rename`, `instructions`, `attachments`, `memory_scope` (`project_only`) |
| `downloads` | `list`, bounded UTF-8-safe `read_preview()` |
| `search` | Cross-scope search with Turkish Unicode case folding |
| `tags` | List, attach, and remove chat tags |
| `schedules` | Zero-polling `croner` CRUD (`create`, `list`, `update`, `delete`) with `skip` / `run_once` misfire policies |
| `settings` | `load` / `save` including `daemon_start_on_boot` |
| `updater` | Offline install-method metadata helper (clients perform remote update checks) |

## Quick Examples

### Python (`asyncio`)

```python
import asyncio

from siopechat_backend import SiopeBackend


async def main() -> None:
    async with SiopeBackend.open() as backend:
        accounts = await backend.accounts.list()
        chat = await backend.chats.create(accounts[0].key, title="Demo", temporary=True)

        async for upd in backend.messages.send(chat.id, "Hello!"):
            if upd.kind == "text_delta":
                print(upd.delta, end="", flush=True)

        # Zero-base64 binary 0x02 PCM16 dictation:
        sess = await backend.audio.session(accounts[0].key, sample_rate_hz=16000, channels=1)
        await sess.send(pcm_bytes)
        await sess.finish()
        async for aev in sess.events():
            if aev.is_final:
                print("\nTranscript:", aev.text)


asyncio.run(main())
```

### Rust (`siopechat-client`)

```rust
use siopechat_client::{ConnectOptions, SiopeClient};

let client = SiopeClient::connect(ConnectOptions::default()).await?;
let hits = client.search("istanbul").await?;
```

## CLI Subcommands (`siopechat-daemon`)

- `siopechat-daemon --root <dir> [--mock]` — start or attach to the single-instance local daemon (`--mock` runs offline with deterministic fake providers).
- `siopechat-daemon auth-extract <provider> [options]` — one-shot local browser cookie extraction emitting JSON for remote-server import workflows.

## Sync and event delivery

The optional `errors` field maps failed service names to error codes in `sync.account` and `sync.all` results. If every service fails, `sync.account` returns an RPC error. Each Python event subscriber has a 256-item queue that drops its oldest entry on overflow. Reload history if `last_seq` predates the replay window.
