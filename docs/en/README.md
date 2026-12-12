# siopechat-backend Documentation (English)

`siopechat-backend` is the standalone `asyncio`-native storage, caching, streaming, and service engine extracted from [SiopeChat](https://github.com/TahsinCr/siopechat) and built directly on [WebAI Provider](https://github.com/TahsinCr/webai-provider).

## Documentation Map

- [API & Event Reference](./api-reference.md) — `SiopeBackend` services, typed records, `flowevent` subscriptions, and tool/Deep Research APIs.
- [Root README](../../README.md) — installation, architecture pillars, and quick start.
- [Changelog](../../CHANGELOG.md) — extraction notes and unreleased milestones.
- [Türkçe Dokümantasyon](../tr/README.md)

## Architectural Summary

1. **Zero UI / CLI coupling:** Never imports `textual`, `prompt_toolkit`, or `rich`. Clients subscribe to metadata-only events and consume typed `StreamUpdate` items.
2. **Bounded L1 RAM + L2 SQLite (`WAL`):** Inactive chats stay out of memory. Only up to `max_open_chats` live chat handles reside in `BoundedLRUCache`, and message histories load in chronological slices (`limit=40`).
3. **Single-Worker `AsyncSQLite`:** All SQLite reads/writes run on one dedicated background thread with `WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`, and owner-only permissions.
4. **No `webaiprovider` duplication:** Relies directly on `webaiprovider`'s `AsyncSingleFlight` session/model caching, rate-limit handling, and SSRF-safe `AsyncChat.download()`.
5. **Inline Payload Offloading & Previews:** Large inline artifacts write atomically to `data/artifacts/`, while `downloads.read_preview()` inspects code, JSON, Markdown, and plain text files safely within a 512 KiB bound.
6. **Hardware-Free Speech-to-Text (`backend.audio`):** Exposes `transcribe()`, `transcribe_stream()`, and lifecycle-tracked `ManagedAudioSession` sessions over `provider.audio` without audio/microphone hardware dependencies, keeping the backend OS-independent.

## Sharing a data directory

Backend processes can open the same data directory on one machine using a local filesystem. Run the same backend version in every process and keep the lock files beside the database and settings in place while any process is using them. SQLite recovers uncommitted transactions after a process exits, and the operating system releases its locks.

The archive is shared. Events, temporary chats, and live provider sessions are scoped to each backend instance. Use `await backend.settings.load()` to read settings changed by another process. After replacing credentials in one process, reopen the other backend instances to refresh their provider sessions.
