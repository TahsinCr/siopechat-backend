# `siopechat-backend` API & Event Reference

## Opening & Closing `SiopeBackend`

```python
from siopechat_backend import SiopeBackend

async with SiopeBackend.open(root=None, prepare_accounts=False) as backend:
    ...
```

`SiopeBackend.open()` also supports direct awaiting:

```python
backend = await SiopeBackend.open(root="/custom/home")
try:
    ...
finally:
    await backend.close()
```

## Service Namespaces

| Service | Primary Methods | Notes |
| --- | --- | --- |
| `backend.settings` | `load()`, `get()`, `update(**changes)` | Atomic `config.json` via `orjson`, emits `settings.changed`. |
| `backend.accounts` | `list()`, `get()`, `add_from_browser()`, `auth_from_browser()`, `auth_with_login()`, `add_from_cookies()`, `rename()`, `verify()`, `get_cached_browser_profiles()`, `sync_browser_profiles()`, `set_enabled()`, `set_preferences()`, `authenticate()`, `session_status()`, `forget_session()`, `remove()`, `prepare_enabled()` | Uses `FileCredentialStore` with `0o600` files in `sessions_dir`. |
| `backend.models` | `list(account_key, force_refresh=False)`, `resolve(account_key, model, effort=None)` | TTL cache over `webaiprovider` catalog (`AsyncSingleFlight`). |
| `backend.chats` | `list()`, `open()`, `create()`, `rename()`, `delete()`, `branch()`, `move_to_project()`, `evict()`, `sync_account()` | `BoundedLRUCache` (`max_open_chats`), windowed L2 SQLite reads, `AsyncLatestTaskCoordinator` sync protection. |
| `backend.messages` | `send()`, `edit()`, `retry()`, `cancel()`, `start_research()`, `pause_research()`, `cancel_research()`, `wait_research()` | `AsyncPipeline` prep + `AsyncKeyedConcurrencyLimiter(1)` per `chat_id`. |
| `backend.projects` | `list()`, `create()`, `rename()`, `delete()`, `get_instructions()`, `set_instructions()`, `list_attachments()`, `add_attachment()`, `delete_attachment()` | Enforces provider `Capability` flags cleanly. |
| `backend.downloads` | `download_artifact()`, `list_downloads()`, `remove_download()`, `read_preview()`, `export_chat()` | Remote downloads via `AsyncChat.download()`, atomic writes, traversal/symlink checks, code/text preview. |
| `backend.audio` | `supports_transcription()`, `get_limits()`, `inspect()`, `validate()`, `transcribe()`, `transcribe_stream()`, `session()`, `active_count()`, `cancel_active()` | Pure-asyncio speech-to-text facade over `provider.audio` (`Capability.TRANSCRIBE`); microphone capture stays client-side. Raises `AudioError` on provider/rate-limit failures. |
| `backend.updater` | `detect_install_method()`, `upgrade_command_for()`, `check_update()` | Non-blocking version inspection across `uv_tool`, `pipx`, `pip`, `pacman`, `git`. |

## Audio Transcription (`backend.audio`)

`backend.audio` exposes one-shot transcription (`transcribe()`), streaming byte transcription (`transcribe_stream()`), and interactive `ManagedAudioSession` sessions (`async with backend.audio.session(...) as sess`). It does not bundle OS audio/microphone drivers; callers pass recorded files, buffers, or PCM16 byte chunks from their own client layer.

- `chat_id` is optional: when provided on a provider where `limits.supports_conversation_context` is `True`, `backend.audio` verifies account ownership and forwards the chat's `remote_id` as `conversation_id`.
- `backend.close()` cancels any active `ManagedAudioSession` instances before closing provider sessions.

## Domain Events (`backend.events`)

Subscribe with `flowevent`:

```python
async with backend.events.scope() as scope:
    scope.add(await backend.events.subscribe(on_event, event_type="chat.synced"))
```

Published event types (`EventNames`): `settings.changed`, `account.added`, `account.updated`, `account.removed`, `account.auth_changed`, `models.refreshed`, `chat.created`, `chat.updated`, `chat.deleted`, `chat.synced`, `chat.evicted`, `message.saved`, `research.updated`, `project.updated`, `download.completed`, `download.failed`, `audio.started`, `audio.completed`, `audio.cancelled`, `audio.failed`.
Sensitive fields (`cookie`, `token`, `secret`, `prompt`, `raw_body`, `transcript`, `audio_bytes`, `audio_data`, `pcm`) are stripped automatically.
