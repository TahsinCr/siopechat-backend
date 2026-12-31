# Changelog

All notable changes to `siopechat-backend` are documented here.

The format follows [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/).
Release versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Origin note:** `siopechat-backend` was extracted and rebuilt from scratch from [SiopeChat](https://github.com/TahsinCr/siopechat) as an independent, pure-asyncio application backend powered by [WebAI Provider](https://github.com/TahsinCr/webai-provider) (`>=2.1.4,<3`), removing all terminal UI coupling and legacy compatibility layers.

## [Unreleased]

## [2.0.6] - 2026-12-31

### Fixed

- Upgrade `webai-provider` and `webai-provider-browser-auth` to `3.3.4` (and CI/release/crates workflow checkouts and cache keys to `v3.3.4`), flattening nested `gizmo.memory_scope` / `gizmo.gizmo.memory_scope` fields in project-list responses.

- Extract `memory_scope` from nested `gizmo.memory_scope` and `gizmo.gizmo.memory_scope` fields in `fetch_all_projects` (`src/backend/src/provider/webai.rs`) with a unit test (`parse_project_memory_scope_reads_top_and_nested_gizmo_fields`).
- Route `ProjectsClient.list(..., sync=True)` through `sync_account` first (`bindings/python/siopechat_backend/client.py`) so project sync uses the 60-second `_SYNC_RPC_METHODS` budget instead of timing out at 10 seconds, while preserving sorted local query order.

## [2.0.5] - 2026-12-30

### Fixed

- Upgraded `webai-provider` and `webai-provider-browser-auth` to `3.3.3` (and CI/release/crates workflow checkouts and cache keys to `v3.3.3`), bringing HTTP `message_submitted` tristate propagation across policy aborts, Grok `POST /rest/modes` account verification, flat Grok workspace attachment upload JSON, and ChatGPT conversation listing `limit <= 50` clamping.
- Added optional, backward-compatible `message_submitted` field on `RpcError` (`src/protocol/src/error.rs`), forwarded it from `WebAIError` in `provider/webai.rs`, and included it in `stream_error_update` metadata in `services/messages.rs`.
- Added `ChatsService::parse_branch_response` (`src/backend/src/services/chats.rs`) to extract real chat IDs from JSON branch responses instead of persisting raw JSON strings, and marked ChatGPT `pending_branch` records with `remote_id: None` so local deletion succeeds cleanly.
- Added regression tests covering branch response parsing (`chats.rs`), `message_submitted` stream error metadata (`messages.rs`), and end-to-end C++ → Rust `message_submitted` mapping (`tests/webai_bridge.rs`).

## [2.0.4] - 2026-12-27

### Fixed

- Upgraded `webai-provider` and `webai-provider-browser-auth` to `3.3.2` (and CI/release checkouts to `v3.3.2`), fixing interactive browser login (`/auth login`) hanging after sign-in when providers use chunked session cookies (such as ChatGPT's `__Secure-next-auth.session-token.0`/`.1`) or alternative cookie names (`__Secure-authjs.session-token`, Grok's `sso-rw`), adding post-login companion cookie settle polling, `--remote-allow-origins=*`, `Network.getAllCookies` fallback, and graceful CDP `Browser.close` cleanup.
- Updated `AccountsService::auth_login_desktop` and `auth_login_mobile` to refresh credentials in place on `DuplicateSession` (matching `auth_from_browser`) instead of failing when re-authenticating an already-saved account.

## [2.0.3] - 2026-12-27

### Fixed

- Remove the 10-second client RPC timeout on interactive `accounts.auth_login` and `messages.research_action(action="wait")` calls in the Python SDK (`bindings/python/siopechat_backend/_transport.py`, `client.py`) and bump the daemon's default `accounts.auth_login` browser timeout from 2 minutes (`120_000 ms`) to 10 minutes (`600_000 ms`) in `src/daemon/src/router.rs` and `src/daemon/src/main.rs`.
- Extend `_SYNC_RPC_METHODS` in `_transport.py` to cover `"projects.sync"`, `"accounts.auth_from_browser"`, `"accounts.add_from_browser"`, `"accounts.verify"`, `"downloads.artifact"`, `"downloads.user_attachment"`, and `"audio.transcribe"` so slower provider/browser operations use the extended 60s RPC budget instead of timing out at 10s.
- Add `--target` `bin/` and `Scripts/` fallback locations to `find_daemon_binary()` (`bindings/python/siopechat_backend/_daemon_bin.py`).

## [2.0.2] - 2026-12-27

### Fixed

- Upgraded `webai-provider` and `webai-provider-browser-auth` to `3.3.1` (and CI/release checkouts to `v3.3.1`), fixing Windows Chromium executable discovery (`Program Files (x86)` Edge, `%LOCALAPPDATA%` installs, `ProgramFiles`/`ProgramW6432`, Registry `App Paths`, `PATH`, and browser selector honoring), shared-read cookie DB snapshotting with explicit lock errors when Chromium holds an exclusive lock, UTF-8/UTF-16 Windows path handling, `CreateProcessW` interactive login, and dynamic Winsock loopback CDP port allocation.

## [2.0.1] - 2026-12-26

### Fixed

- Linked `libcrypto.a` and `liblz4.a` statically into `siopechat-daemon` on macOS (`arm64` and `x86_64`) by staging static archives in `WP_EXTRA_LIB_DIRS` instead of relocating Homebrew `.dylib` files via `delocate-wheel` (`.github/workflows/ci.yml`, `.github/workflows/release.yml`). This fixes `dyld: Library not loaded: @loader_path/../../siopechat_backend/.dylibs/...` crashes when `siopechat-daemon` is installed into `.venv/bin/` from the PyPI macOS wheel, leaving only built-in Apple OS libraries (`/usr/lib/*` and `/System/Library/*`).

### Changed

- Added strict macOS `otool -L` linkage verification in `ci.yml` and `release.yml`, plus clean isolated-venv wheel installation and real `siopechat-daemon --version` + `SiopeBackend.open(mock=True)` IPC smoke tests across all 5 wheel targets (Linux `x86_64`/`aarch64`, macOS `arm64`/`x86_64`, Windows `x86_64`) before PyPI upload.
- Updated `maturin` build requirement to `>=1.16.0,<2` (`pyproject.toml`) and CodeQL actions to `v4.39.7` (`.github/workflows/codeql.yml`).

## [2.0.0] - 2026-12-26

### Added

- Greenfield Rust v2 workspace (`Cargo.toml`) structured into four focused crates under `src/`:
  - `siopechat-protocol` (`src/protocol`): zero-I/O wire contract with 5-byte `0x01` JSON / `0x02` binary PCM16 framing, version-range handshake, RPC error codes, and secret-sanitized broadcast events.
  - `siopechat-backend` (`src/backend`): pure Rust engine featuring a single-writer `rusqlite` actor with `v6`→`v8` migrations and Turkish Unicode case folding, ChaCha20-Poly1305 `SecretBox` credential encryption, `webai-provider` v3.3.0 integration isolated on a dedicated `LocalSet` worker thread (zero `unsafe`), unified `browser-auth` with desktop backends and mobile `WebViewHost` trait, `StreamAccumulator` preserving text on empty `OutputEnd`/`ThinkingEnd`, and a zero-polling `croner` scheduler (`sleep_until` + misfire policies).
  - `siopechat-daemon` (`src/daemon`): single-instance local background service (`daemon.lock`, UDS `0600` / Windows Named Pipe) with `IdleGrace`→`Sleep`/`Exit` lifecycle, daemon-owned forward-only verified self-upgrade hints, OS autostart integration, desktop notifications, and one-shot `auth-extract` CLI.
  - `siopechat-client` (`src/client`): thin async Rust IPC client SDK depending only on `siopechat-protocol`, with atomic FIFO stream/audio framing and end-to-end integration tests (`src/client/tests/ipc_e2e.rs`).
- Thin zero-dependency Python asyncio client SDK under `bindings/python/siopechat_backend/` packaged with `maturin` (`bindings = "bin"`, `strip = true`, `dependencies = []`), bundling `siopechat-daemon` without SQLite or `webaiprovider` runtime dependencies, plus Windows Named Pipe transport (`_WindowsNamedPipe` via stdlib `ctypes`) and daemon contract tests (`bindings/python/tests/`).
- GitHub Actions CI & release workflows updated for Rust workspace verification (`fmt`, `clippy`, `test` across Linux/macOS/Windows), cross-platform `maturin` wheel builds with native library repair (`auditwheel`/`delocate`/`delvewheel`), and a prepared-but-disabled `crates.yml` workflow ready to enable after the first manual crates.io publish.

### Changed

- Replaced the legacy in-process Python engine (`src/*.py`, `src/services/`, `src/storage/`) with the shared local Rust daemon architecture so CLI, TUI, MCP, and future server/bridge/mobile clients share one process and wire protocol.
- Updated `pyproject.toml` build configuration from Python library packaging to `maturin` binary-bundle packaging for `siopechat-backend`.
- Updated `run_tests.py`, all READMEs (`README.md`, `README-TR.md`, `README-RU.md`), and `docs/{en,tr}/` documentation to match the v2.0.0 Rust daemon architecture and SiopeChat/WebAI Provider badge templates.
- Index only messages with files in SQLite schema v8. Read file metadata and research targets directly and compare synced messages without decoding the entire local history.
- Sync results include optional per-service error codes. A stream reports storage failures and replay gaps explicitly.

### Fixed

- Parse ChatGPT `thinking_efforts` objects using `thinking_effort`/`effort` IDs and `short_label` display names (`Standard`, `Extended`, `Light`, `Extra High`, `Heavy`, falling back to `title`/`name`/`full_label` and `default_effort`) in `parse_models_json` (`src/backend/src/provider/webai.rs`), restoring clean effort labels for grouped GPT chatmode and work-mode models.
- Normalize Windows Named Pipe home paths consistently across `siopechat-daemon`, `siopechat-client`, and the Python SDK (resolving nearest existing ancestors, stripping `\\?\` / `\\?\UNC\` verbatim prefixes, and normalizing separators and case), and run `PythonRealDaemonIpcTests::test_real_daemon_full_duplex_ipc` on Windows as well as POSIX.
- Validate retry ownership and replace edited or retried turns atomically on success. Return the saved user ID with completion and signal message changes on chat sync.
- Apply history limits, cache settings, tool timeouts and idle grace to subsequent operations. Invalidate import receipts when accounts are removed.
- Report interrupted Python message streams and avoid resending prompts after a lost acknowledgement. Protect research updates from stale writes.
- Retain local chat IDs and history when matching remote catalogs. Reject incomplete pagination, cross-chat writes and invalid edits. Keep edit truncation and history replacement transactional.
- Reserve download and export destinations exclusively, handle Windows device names and bound preview reads. Filter message windows in SQLite.
- Honor IANA time zones and DST for cron jobs, prevent duplicate claims and release one-shot temporary chat state.
- Invalidate stale chat and model cache entries, enforce disk TTL and serialize account imports and session initialization.
- Deliver events independently to Python subscribers, detach RPC exception tracebacks on Python 3.10 and clean up disconnected streams and audio.
- Align portable root selection, refresh the Python lockfile and check out companion sources for packaging.

- Prevented audio `finish` vs `drop(tx)` races in `MockSession::open_audio_stream` and WebAI `OpenAudioStream` by prioritizing `biased;` `select!`, checking `finish_rx.try_recv()` on channel close, and draining queued PCM chunks before finalizing.
- Closed the two-lock registration gap between `early_streams`/`streams` and `early_audio`/`audio_events` in `siopechat-client`, guaranteeing atomic FIFO delivery of early stream and audio events.
- Preserved semantic error details (`chat_rate_limit`, `account_paused`, `prompt_too_long`) in `map_wp_error` (`src/backend/src/provider/webai.rs`) and routed `start_send` session and streaming errors through `stream_error_update()` (`src/backend/src/services/messages.rs`), emitting `StreamEventKind::RateLimited`, `StreamEventKind::AccountPaused`, or `StreamEventKind::Error` with `metadata.error_code`, `metadata.detail`, `metadata.provider`, and `metadata.retry_after` (covered by `stream_error_update_preserves_semantic_kind_and_metadata`).
- Fixed GitHub Actions workflows (`ci.yml`, `release.yml`, `crates.yml`): passed required `toolchain: stable` to `dtolnay/rust-toolchain`, enabled `-DWP_BUILD_ADDONS=ON -DWP_BUILD_STATIC=ON` when building static `webaiprovider_static` and `webaiprovider_browser_auth_static` targets across Linux/macOS/Windows, bumped companion `webai-provider` dependency to `v3.2.7` (removing manual `RUSTFLAGS` and Windows `zlib`/`libzs` lookup workarounds), scoped `cargo fmt` check to workspace crates, cached compiled static builds (`actions/cache`) on all three OSes, and built `siopechat-daemon` before running Python contract tests.
- Fixed v1.4.3 parity gaps across backend services, daemon router, and Python SDK:
  - Parsed provider `thinking_efforts`/`default_thinking_effort` fields in `parse_models_json`, deduplicated `GenerationEnd`/`StatusTerminal` events (with end-of-stream fallback and immediate `tokio::select!` cancellation), and forwarded `ToolEvent` and `VerificationBegin` stream events (`src/backend/src/provider/webai.rs`, `src/backend/src/services/messages.rs`).
  - Normalized Gemini assistant message IDs to `<response_id>:model` (`src/backend/src/services/chats.rs`), preserved existing non-empty message metadata on sync upsert, pruned duplicate optimistic local UUID rows on non-full-tree syncs without wiping older history, computed accurate `changed` diffs on `sync_chat`/`sync_account`, propagated remote `delete` errors (except `NotFound`), guarded `move_to_project` when a local project lacks `remote_id`, parsed RFC3339 `updated_at` strings in `list_chats`, and emitted `CHAT_UPDATED`/`CHAT_CREATED` lifecycle events.
  - Added shared `guess_mime_type` helper (`src/backend/src/provider/auth.rs`), persisted `user_msg.attachments` on send, replaced target turns on `action == "edit"` via `prepare_edit_turn`, rejected empty prompt+attachments on send/edit, plumbed optional attachment `name` and guessed MIME types in `projects.add_attachment`, enforced allowed-directory confinement on `art.local_path`, matched `download_user_attachment` newest-first, returned real MIME types and safe empty UTF-8 tail slices in `read_preview`, and surfaced `error_code` on `JoinError` / stopped swallowing DB save failures silently.
  - Parallelized `auth_from_browser` cookie extraction via `JoinSet` and surfaced `DuplicateSession` errors when `existing_account_key` is missing (`src/backend/src/services/accounts.rs`).
  - Checked `transcribe` capability in `audio.start_session`, returned `NotFound` for unknown sessions in `audio.cancel_session`, logged `push_pcm` errors, surfaced total `sync.account` failures, closed leaked sessions in `ManagedAudioSession.__aexit__`, forwarded `profile_id` in Python `auth_login`, parsed `AudioStreamEvent` timing/revision fields, and added missing `EventNames` constants (`bindings/python/siopechat_backend/{client,types}.py`).
  - Removed unpopulated `quotas` / `agent_runs` RPCs, tables, and Python stub types plus the unused `"notifications"` daemon capability claim; aligned `UPDATER_CHECK` to honor `package_name` / `current_version` and return `upgrade_command_for(...)`, mirrored `data.{account_key,chat_id,project_id}` onto top-level `BroadcastEvent` fields, handled `"daemon.state_changed"` in Python `_transport.py`, fixed broken `browser_profiles` caching SQL, added `accounts.verify()` stale-browser auto-refresh + `ACCOUNT_AUTH_REQUIRED` tracking, disambiguated colliding account keys (`-2`, `-3`), populated cold `accounts.list()` capabilities, paginated `SessionCmd::ListChats` via `ChatPage::{items, next_cursor}` (fixing Gemini listing & 100-chat cap), enforced pre-stream capability checks + atomic `active_by_chat` concurrency guards, validated & inspected audio files before `transcribe_file`, parsed ms/numeric/`$date.$numberLong` timestamps, handled `UTC` cron scheduling & timezone recomputation, canonicalized Windows pipe home paths, made `daemon_ipc` kill portable, fixed `test_transport_protocol.py` handshake frame (`"hello"`), and updated CI/release `webai-provider` refs to `v3.3.0` + `windows-latest` Python SDK matrix.
- Merged per-project chats into `SessionCmd::ListChats` across all providers (skipping unsupported `501` responses gracefully), normalized `project_id` to `{account_key}::proj::{remote_id}`, and stripped the `::proj::` prefix before `send_stream` (`src/backend/src/provider/webai.rs`).
- Kept live dictation sessions open across intermediate `TranscriptionEventKind::Final` utterance commits on Claude, Grok, and Gemini (`is_final: false`), reserving `is_final: true` for terminal session events (`Done`, `ServerStopRequested`, `SessionExpired`, `Disconnected`, `Error`) and `stream.finish()` (`src/backend/src/provider/webai.rs`).
- Prioritized `finish_rx` over `pcm_rx.recv()` in `biased; select!` across `OpenAudioStream` and `MockSession::open_audio_stream` so `Esc`/cancel preempts queued audio chunks immediately (`src/backend/src/provider/{webai,mod}.rs`).
- Lowered default `daemon_idle_grace_seconds` from `90` to `5` seconds (`src/protocol/src/types.rs`, `bindings/python/siopechat_backend/types.py`) so the daemon exits promptly when idle without enabled schedules.
- Passed duration-scaled `timeout_ms` (`60s`–`300s`, clamped via `file_transcription_timeout_ms`) in `SessionCmd::TranscribeFile` (`src/backend/src/provider/webai.rs`) instead of `None`, preventing longer audio file uploads from timing out at the native `10s` default.
- Parallelized `sync.all` across enabled accounts via `tokio::task::JoinSet` and ran `(chats, projects, models)` concurrently via `tokio::join!` in `sync.account` / `sync.all` (`src/daemon/src/router.rs`), and raised the Python client RPC timeout floor to `60s` for remote sync methods (`bindings/python/siopechat_backend/_transport.py`) so multi-account sync and large chat syncs do not falsely fail at `10s`.
- Paginated `list_projects` across `next_cursor` in both `SessionCmd::ListProjects` and `SessionCmd::ListChats` (fixing ChatGPT returning only the first 5 sidebar projects), parsed `updated_at` for project chats via shared `parse_updated_at`, propagated mid-pagination `list_chats` errors to prevent partial syncs, preserved non-zero existing `updated_at` on upsert, remapped legacy `{account_key}::{remote_id}` chat project references to `::proj::`, and pruned stale/deleted remote-backed rows in `projects.sync_account` and `chats.sync_account` (`src/backend/src/{provider/webai.rs,services/projects.rs,services/chats.rs}`).
- Documented the upstream Gemini web transport trade-offs (non-browser `StreamGenerate`/`batchexecute` retained due to newer `BotGuard`/`WAA` browser verification, no headless browser/bypass, occasional slower persistent turns and `code=1097` cookie-rotation errors) across `README.md`, `README-TR.md`, and `README-RU.md`.
- Cleared dangling `chats.project_id` on project deletion/pruning, ignored remote `NotFound` and emitted `PROJECT_UPDATED` (`action: "deleted"`) in `projects.delete`, cleared `accounts.active_chat_id` on chat deletion/pruning, and evicted pruned chat IDs from `ChatsService::lru` (`src/backend/src/services/{projects,chats}.rs`).
- Rewrote Windows `_WindowsNamedPipe` to use full-duplex `FILE_FLAG_OVERLAPPED` I/O with explicit 64-bit-safe `ctypes` signatures, reusable `OVERLAPPED`/event/64 KiB read buffers, single-hop `read_frame()` reads, `CancelIoEx`-synchronized `close()`, `WAIT` retry on `ERROR_PIPE_BUSY`, and `CREATE_NO_WINDOW` daemon spawning (`bindings/python/siopechat_backend/_transport.py`), hardened Windows Named Pipe server binding with `.reject_remote_clients(true)` (`src/daemon/src/main.rs`), XML-escaped macOS LaunchAgent plist paths (`src/daemon/src/autostart.rs`), and added `test_real_daemon_full_duplex_ipc` covering real daemon IPC across Linux, macOS, and Windows (`bindings/python/tests/test_transport_protocol.py`).
- Aligned `AccountService::default_capabilities_for` with `webai.rs` capability names across all four providers (`src/backend/src/services/accounts.rs`), replacing obsolete `streaming`/`move_to_project` entries and restoring missing cold-start capabilities (`chat`, `temporary`, `history`, `rename`, `delete`, `auth`, `resources`, `project_create`, `project_update`, `project_delete`, `project_membership`, `models`, `effort`) so cold `accounts.list()` responses no longer hide `/chat-delete` and other capability-gated TUI commands. Covered by `cold_accounts_list_matches_webai_capability_names` (`tests/accounts_models.rs`).
- Dispatched all non-`Close` `SessionCmd` operations via `tokio::task::spawn_local` on each provider's `LocalSet` worker (`src/backend/src/provider/webai.rs`), removing head-of-line blocking so slow calls (`ListChats`, `GetChatJson`, `TranscribeFile`) no longer stall `DeleteChat`, `RenameChat`, `SendStream`, or parallel `sync.account` operations past the `10s` RPC timeout.

## [1.4.3] - 2026-12-20

### Fixed

- Preserved accumulated stream text when `OutputEnd` or `ThinkingEnd` arrives with empty `text=""` in `MessagesService._consume_operation` (`src/services/messages.py`), preventing provisional `generation_end` and final `completed` message parts from being wiped to empty strings (fixing disappearing ChatGPT replies at the end of streaming).
- Added regression test `test_empty_output_and_thinking_end_preserve_accumulated_text` in `tests/test_prepare_and_metrics.py`.

### Changed

- Upgraded dependency to `webai-provider[browser-auth]>=3.2.6,<4` (fixing ChatGPT temporary-chat follow-up `HTTP 422` errors by omitting `temporary_chat_requests_personalization` after chat creation).

## [1.4.2] - 2026-12-19

### Added

- Exposed provider-reported model context flags on `ModelInfo` (`work_mode`, `supports_temporary`, `supports_project_only`), persisted them in SQLite `model_cache`, and added `ModelsService.filter_for_context(...)` plus optional `temporary` and `project_only` filters on `ModelsService.list(...)`.
- Added `memory_scope` (and `project_only` property) to `ProjectRecord`, SQLite schema migration v6 (`ALTER TABLE projects ADD COLUMN memory_scope TEXT`), and `ProjectsService` extraction/persistence so clients can detect project-only-memory projects without provider-specific branching.

### Changed

- Upgraded dependency to `webai-provider[browser-auth]>=3.2.4,<4` (brings merged ChatGPT standard + work-mode model catalog with context metadata and fail-fast `UnsupportedOperationError` on temporary `-wm` sends).

## [1.4.1] - 2026-12-19

### Changed

- Upgraded dependency to `webai-provider[browser-auth]>=3.2.3,<4` (brings C++20/A2 reactor core, unified ChatGPT `tpp/models` & `-wm` models, Gemini Helium rename, cross-OS runtime CA bundle discovery, Chromium keyring/host-hash validation and RFC 6265 cookie scoping, and drops `browser-cookie3`, `curl-cffi`, `lz4`, `pycryptodomex`, `pywin32`, `shadowcopy`, and `wmi`).

### Fixed

- Updated `GeminiDeepResearchTool` import path to `webaiprovider.providers.gemini`.
- Renamed offline test fake `FakeAudioCollection` to `FakeAudio` (`AsyncAudio`).

## [1.4.0] - 2026-12-12

### Added

- Add `AudioService` (`SiopeBackend.audio`) and `ManagedAudioSession` in `src/services/audio.py` exposing `supports_transcription()`, `get_limits()`, `inspect()`, `validate()`, `transcribe()`, `transcribe_stream()`, `session()`, `active_count()`, and `cancel_active()` with zero audio/microphone hardware dependencies.
- Add `AudioError` and re-export `AudioFormat`, `AudioInfo`, `AudioLimits`, `AudioSource`, `TranscriptionEvent`, and `TranscriptionResult` from `siopechat_backend` (`src/types.py`, `src/__init__.py`).
- Add metadata-only `EventNames` (`audio.started`, `audio.completed`, `audio.cancelled`, `audio.failed`) and extend `_FORBIDDEN_FIELDS` in `src/events.py` with `"transcript"`, `"audio_bytes"`, `"audio_data"`, and `"pcm"` so speech content and raw audio bytes never reach the event bus.
- Forward optional `chat_id` context to `conversation_id` when supported by provider `AudioLimits`, cancel open `ManagedAudioSession` instances automatically during `SiopeBackend.close()`, and cover the audio layer with offline unit tests (`tests/test_audio.py`), fake provider doubles (`tests/fakes.py`), and Pyright contracts (`tests/typing_contracts.py`).

### Changed

- Require `webai-provider>=2.3.0,<3` in `pyproject.toml` and update documentation (`README*.md`, `docs/{en,tr}/README.md`, `docs/{en,tr}/api-reference.md`) for `backend.audio`.
- Clarify in `README.md`, `README-TR.md`, and `README-RU.md` scope notes that available models, features, and usage limits depend on your web AI subscription and account tier.

## [1.3.5] - 2026-12-09

### Changed

- Require `webai-provider>=2.2.3,<3` for updated Gemini `otAQ7b` field 25 model policy parsing (`ViewerRpcs.getUserStatus` GraphQL removal fix).

### Fixed

- Measure `tokens_per_second` and `spark` exclusively across active `text` generation intervals using a pause/resume stopwatch in `StreamAccumulator` (`src/services/_stream_agg.py`) and `MessagesService` (`src/services/messages.py`), ignoring `thinking` and `tool` phases even when a stream jumps back and forth between thinking blocks and output text, and removing legacy `bucket_chars`/`gen_start`/`record_delta_rate` accumulators.
- Add O(1) incremental CJK/Kana/Hangul token estimation (`_count_cjk_chars`) with ASCII fast path in `src/services/_normalize.py` and `StreamPartBuffer` (`src/services/_stream_agg.py`), keeping incremental stream metrics and `estimate_tokens()` in sync across ASCII, code, and CJK text.

## [1.3.4] - 2026-12-07

### Fixed

- Isolate `provider.open()` and persistence errors per `(provider, profile)` in `AccountsService.auth_from_browser()`, removing orphaned session files on failed new imports and restoring previous credentials in `AccountsService._replace_credentials()` on failed refreshes so a single provider error (e.g., HTTP 403) does not abort remaining providers during `/auth`.
- Match existing cookie-imported accounts by `(provider, auth_browser, auth_profile)` provenance (with legacy `auth_profile=None` browser fallback) in `AccountsService.auth_from_browser()` when session cookie fingerprints rotate, preventing duplicate profile accounts on repeated `/auth` or `/auth <provider>` runs.

## [1.3.3] - 2026-12-07

### Fixed

- Measure affected rows via `conn.total_changes` instead of `Cursor.rowcount` in `write_message_rows()`, `AsyncSQLite.execute()`, and `AsyncSQLite.execute_many()` so Python 3.10 `sqlite3` (where `ON CONFLICT` / `executemany()` `rowcount` returns `-1`) reports exact write counts for message ownership and atomic tag creation.
- Reuse cached live `AsyncChat` handles in `ChatsService.ensure_handle()` when only `updated_at`/`synced_at`/`title` changed, avoiding redundant `provider.chats.get()` calls and preserving in-memory response caches.

## [1.3.2] - 2026-12-07

### Added

- Add `.github/FUNDING.yml` and `Sponsor` README badges linking to GitHub Sponsors.

### Changed

- Restructure `README.md`, `README-TR.md`, and `README-RU.md` to match SiopeChat's product-first layout with the SiopeChat ecosystem overview and layered dependency details.
- Skip redundant count queries for complete chat reads and short windows. Fold Unicode search terms once per query.

### Fixed

- Skip post-send tail `prepare()` warmups when the chat has already been evicted from L1 RAM and cancel pending prepare tasks on eviction.
- Coordinate startup and writes when backend processes share a local data directory. Serialize changes to the same chat, keep message ownership intact, and read chat pages from one SQLite snapshot.
- Keep newer chat and project records when a remote catalog fetch overlaps a local change. Merge concurrent settings and account preference edits, reject duplicate tag creation atomically, and serialize removal of the same download.
- Require a confirmed missing remote chat before pruning its archive, and preserve chats changed locally while confirmation was pending.
- Match artifact and source fields after decoding their JSON, then apply the requested result limit.
- Filter download history by account or chat and preserve valid UTF-8 text at preview byte boundaries.
- Reserve download and export filenames atomically. Cancelled transfers leave no empty files, and removing a failed download entry leaves completed files intact.
- Roll back failed SQLite schema upgrades, release resources when startup fails, and share shutdown across concurrent callers. Cancelling a shutdown waiter leaves cleanup running.
- Reject malformed settings JSON and non-finite timeout or cache TTL values.

### Removed

- Remove compatibility retries that called older provider collection signatures after a `TypeError`.
- Remove automatic relocation of settings, archives, and sessions from legacy XDG directories. The backend opens the configured data directory directly.

## [1.3.1] - 2026-12-06

### Added

- Add `ChatsService.get_messages()` for SQLite-level windowed message retrieval (`tail`, `head`, `from_ordinal`, `to_ordinal`, `roles`, and matching `total` count) without loading full chat histories into RAM.
- Add `AccountsService.resolve()` to resolve accounts by key, case-insensitive label, or first enabled account for an optional provider.
- Add `scope="projects"` to `SearchService.query()` (`SearchScope` / `SearchResultKind`) matching project names and instructions in SQLite.
- Add isolated one-time XDG migration helper `migrate_legacy_xdg_paths()` (`src/legacy_migration.py`) hooked into `SiopeBackend.open()` startup.

### Changed

- Support `limit: int | None` in `ChatsService.list()` and `SearchService.query()` while preserving existing defaults (`50` and `30`).
- Change default `AppPaths.resolve()` `config_dir` and `data_dir` to `~/.siopechat/config` and `~/.siopechat/data` while keeping OS `cache_dir` and `downloads_dir` (`test_sqlite_and_cache.py`).

## [1.3.0] - 2026-12-05

### Added

- Add `AccountsService.auth_with_login()` for single-provider interactive temporary-profile Chromium login (via `WebAIAccount.from_login()`), with session-fingerprint deduplication.
- Add `AccountsService.rename()` to update account display labels while keeping stable account keys and local history intact.
- Add `AccountsService.verify()` and SQLite schema v5 auth provenance columns (`auth_method`, `auth_browser`, `auth_profile` on `accounts` / `AccountInfo`) so stale accounts automatically retry refresh using the exact method, browser, and profile they were authenticated with.

### Changed

- Require `webai-provider>=2.2.0,<3` for OS default browser detection (`default_browser()`), persistent session fingerprinting (`session_fingerprint()`), temporary-profile CDP login (`WebAIAccount.from_login()`), and pure-Python Firefox LZ4 decoding.
- Scan only the OS default browser (via `webaiprovider.accounts.default_browser()`) in `AccountsService.auth_from_browser()` when `browser` is omitted, falling back to all profiles if no default browser is detected.
- Delegate session deduplication in `AccountsService` to `webaiprovider.accounts.session_fingerprint()` so rotating Cloudflare/CSRF cookies in `headers.Cookie` payloads do not create duplicate accounts in `/auth` or bypass `DuplicateSessionError` in `add_from_browser()`.

### Fixed

- Treat saved `SessionState.UNKNOWN` (`snapshot_not_verified`) credentials consistently as authenticated in `AccountsService` (matching cold-start behavior) while performing real live `provider.authenticate()` checks inside `AccountsService.verify()`.
- Add a clear hint when `auth_from_browser()` hits a Windows browser cookie file lock (`Access to profile file was denied` / `used by another process`).

## [1.2.0] - 2026-12-05

### Changed

- Require `webai-provider>=2.1.7,<3` for Edge browser profile discovery and unambiguous profile selection.

### Fixed

- Import each detected profile from its own browser and process duplicate sessions once per scan. Close replaced provider sessions and publish an account update when refreshing matching credentials.
- Prevent `sync_account_diff()` from pruning local chat archives on partial remote lists (`limit is not None`) and verify prune candidates via `provider.chats.get(..., metadata_only=True)` before deleting locally cached chats or messages.
- Surface `BackendError(code="sync_failed")` from `SiopeBackend.sync_account()` and `sync_all()` when all attempted sync legs fail instead of silently returning all-`False` flags.
- Isolate temporary chats in `_temp_chats` away from `_open_chats` LRU eviction so opening persistent chats past `max_open_chats` never drops open temporary chat history.
- Enforce account ownership in `ChatsService.move_to_project()`, raising `ValidationError(code="project_account_mismatch")` for foreign-account projects and `NotFoundError(code="project_not_found")` for unknown projects.
- Update edited user message text/parts and clear superseded tail turns in `ChatsService.prepare_edit_turn()` and `prepare_retry_turn()` so `MessagesService.edit()` and `retry()` store regenerated replies in turn order.
- Reserve download paths atomically via `reserve_unique_path()` (`O_CREAT | O_EXCL`) in `DownloadsService` and unlink the placeholder on failure.
- Apply `0o700` directory permissions in `atomic_write_bytes()` only when creating a new parent directory so existing `0755` export folders keep their permissions.
- Add a 12-character SHA-256 hash suffix (`__{digest}.json`) in `AccountsService._session_file()` for long or sanitized `account_key` values while preserving existing short legacy files.
- Clear `_closed` and `_executor` in `AsyncSQLite.close()` only after `_close_sync()` finishes so cancelled close calls remain retryable.
- Support Turkish casefolding (`İ`/`ı`/`Ş`) and literal `%`/`_` matching in `SearchService.query()` via `fold_search_text()` and the `unicode_contains` SQLite function.
- Coerce validated numeric and boolean values to their concrete `int`/`float`/`bool` types in `SettingsService.update()` and reject booleans for numeric settings.
- Honor `SIOPECHAT_PORTABLE` and `SIOPECHAT_PORTABLE_ROOT` in `AppPaths.resolve()` when explicit `root` and `SIOPECHAT_HOME` are unset.

## [1.1.3] - 2026-12-04

### Fixed

- Fix `AccountsService.auth_from_browser()` calling nonexistent `_list_sync_accounts()` and `_accounts_cache` instead of `self.list()` and `self._account_cache`.

## [1.1.2] - 2026-12-04

### Added

- Add `browser_profiles` SQLite table (`SCHEMA_VERSION = 4`), `AccountsService.get_cached_browser_profiles()`, `AccountsService.sync_browser_profiles()`, and `AccountsService.auth_from_browser()` to cache browser profiles locally and scan one or all profiles for `all` or a specific provider.
- Extend `BrowserProfileInfo` with `browser`, `profile_id`, `profile_name`, and `is_default`, and add optional `profile=` parameter to `AccountsService.add_from_browser()`.

### Changed

- Require `webai-provider>=2.1.6,<3` for multi-profile discovery and sequential profile fallback.

## [1.1.1] - 2026-12-04

### Changed

- Require `webai-provider>=2.1.5,<3` so ChatGPT project chats include `conversation_mode: {"kind": "gizmo_interaction", "gizmo_id": ...}` directly on creation.

### Fixed

- Protect open/streaming L1 chats (`_open_chats.keys()`) from being pruned during `sync_account_diff()` and ensure `ChatsService.save_messages()` preserves the parent `chats` row in SQLite, preventing `FOREIGN KEY constraint failed` errors on long streams without arbitrary timeouts.

## [1.1.0] - 2026-12-04

### Changed

- Extract remote diff-sync and history normalization helpers into `services._chat_sync` and streaming part aggregation into `services._stream_agg` (`StreamPartBuffer`, `StreamAccumulator`), slimming `ChatsService` and `MessagesService`.

### Fixed

- Keep unsent drafts created via `ChatsService.create()` on `local_<uuid>` with `remote_id=None` instead of treating client-side handle IDs as confirmed remote IDs, strip any `account_key::` prefix in the `project_id` fallback, emit `EventNames.CHAT_UPDATED` with `rebound_from` when `_bind_confirmed_chat()` binds a draft, attach `project` handles when reconstructing project chats in `ensure_handle()`, and query all bound `local_` drafts across the account during sync to prevent duplicate rows.
- Prune remote-deleted `WebAIProviderType` chats (along with their cascaded `messages` and stale empty `local_` drafts) during `sync_account_diff()`, evicting them from `_open_chats` and emitting `EventNames.CHAT_DELETED` while preserving local history for non-WebAI providers.

## [1.0.1] - 2026-12-03

### Changed

- Support `SIOPECHAT_INSTALL_METHOD` env override and `homebrew`, `winget`, `msi`, `portable`, and `aur` targets in `UpdaterService` (dropping official `pacman`), and add `can_self_upgrade()`.

## [1.0.0] - 2026-12-03

### Added

- Add SQLite search across chat titles, messages, artifacts, and sources, plus persistent user tags with reserved-name validation.
- Emit `generation_end` with estimated token and duration metrics before provider confirmation. Prepare the next turn in the background after completion, and retain user attachments for later download.
- Expose tool activity through `ToolEvent`, `ToolPart`, `StreamUpdate(kind="tool")`, and `PartRecord(kind="tool", metadata=...)`.
- Create the asynchronous `siopechat_backend` package with typed public records and a PEP 561 marker. The `SiopeBackend` facade exposes settings, accounts, models, chats, messages, projects, downloads, and updates using WebAI Provider (`>=2.1.4,<3`), including its web search, image generation, and Deep Research tools.
- Add a dedicated SQLite worker with WAL, transactional migrations, bounded in-memory chat state, and explicit `chats.evict()` support.
- Save inline artifacts to disk and download provider artifacts atomically with path and symlink guards. Offer safe text previews and detect AUR, uv tool, pipx, editable, and pip installations for update guidance.
- Use FlowEvent, FlowCoord, and FlowPipeline for event delivery, stale-work protection, per-chat serialization, and shutdown. Add bilingual API documentation, CI, CodeQL and release workflows, Dependabot, typing contracts, and offline tests.

### Changed

- Default `AppPaths.downloads_dir` to `<OS Downloads>/SiopeChat` when not in portable `SIOPECHAT_HOME`/`root` mode, add `SIOPECHAT_ARTIFACTS_DIR` and `SIOPECHAT_SESSIONS_DIR` env overrides, and restrict `0o700` POSIX permissions to internal state directories.
- Track estimated tokens incrementally as response parts stream in.
- Persist model catalogs in SQLite and refresh account catalogs and chats concurrently while applying only detected changes.

### Fixed

- Compare PEP 440 pre-release and final versions accurately in `UpdaterService` (for example `2.0.0a0 < 2.0.0`).
- Reuse one provider project list for account and project-chat synchronization, and compare models against a single cached snapshot.
- Apply chat listing diffs in one SQLite worker operation.
- Load and decode archived message windows on the SQLite worker, and reuse one provider history request for local hydration and synchronization.
- Open archived chats locally without acquiring a provider lock or fetching remote history. Synchronize accounts with separate locks.
- Load account capabilities when needed and ignore irrelevant cookies when detecting duplicate browser sessions.
- Bound streamed `ToolEvent` part text to 512 characters and skip redundant `StreamUpdate(kind="tool")` yields for the same part ID.

### Fixed

- Preserve archived messages when a chat is missing from a remote list.
- Make bulk SQLite writes atomic and roll back incomplete batches.
- Preserve earlier archived messages and local timing data when synchronizing a recent history window. Ignore remote snapshots superseded by local writes.
- Include project chats when opening and synchronizing conversations, and remove the fixed 50-chat synchronization cap.
- Start consuming message operations directly and calculate generation throughput from the start of generation.
- Keep pending ChatGPT branches local with source messages copied in SQLite, skip remote `sync_chat()` on `pending_branch` handles, and bind the confirmed `remote_id` after the first successful reply.
- Persist tool part metadata across SQLite storage and history hydration.
