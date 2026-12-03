# Changelog

All notable changes to `siopechat-backend` are documented here.

The format follows [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/).
Release versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Origin note:** `siopechat-backend` was extracted and rebuilt from scratch from [SiopeChat](https://github.com/TahsinCr/siopechat) as an independent, pure-asyncio application backend powered by [WebAI Provider](https://github.com/TahsinCr/webai-provider) (`>=2.1.2,<3`), removing all terminal UI coupling and legacy compatibility layers.

## [Unreleased]

### Changed

- Track estimated tokens incrementally as response parts stream in.
- Reuse one provider project list for account and project-chat synchronization, and compare models against a single cached snapshot.
- Apply chat listing diffs in one SQLite worker operation.
- Load and decode archived message windows on the SQLite worker, and reuse one provider history request for local hydration and synchronization.
- Avoid acquiring the provider lock on local-only chat opens and use per-account synchronization locks.
- Bound streamed `ToolEvent` part text to 512 characters and skip redundant `StreamUpdate(kind="tool")` yields for the same part ID.

### Fixed

- Preserve archived messages when a chat is missing from a remote list.
- Make bulk SQLite writes atomic and roll back incomplete batches.
- Preserve earlier archived messages and local timing data when synchronizing a recent history window. Ignore remote snapshots superseded by local writes.
- Keep pending ChatGPT branches local with source messages copied in SQLite, skip remote `sync_chat()` on `pending_branch` handles, and bind the confirmed `remote_id` after the first successful reply.
- Persist tool part metadata across SQLite storage and history hydration.

### Added

- Support `ToolEvent` and `ToolPart` from `webaiprovider` via `StreamUpdate(kind="tool", ...)` and `PartRecord(kind="tool", metadata=...)`, preserving tool metadata across SQLite persistence.
- Create the greenfield `siopechat-backend` package (`siopechat_backend`) with typed `@dataclass(frozen=True, slots=True)` public contracts and PEP 561 `py.typed` metadata.
- Add dedicated single-thread `AsyncSQLite` (`WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`, transactional `schema_version` migrations) paired with strict L1 memory bounds (`BoundedLRUCache` for active chats and explicit `chats.evict()`).
- Add `SiopeBackend` async facade and services (`settings`, `accounts`, `models`, `chats`, `messages`, `projects`, `downloads`, `updater`) using `webaiprovider>=2.1.2,<3` (`AsyncWebAIProvider`, `WebSearchTool`, `ImageGenerationTool`, `DeepResearchTool`, `GeminiDeepResearchTool`, `Artifact`, `Source.cited`).
- Add disk-backed inline artifact storage (`data/artifacts/`), atomic download persistence via `chat.download(artifact)` with safe path/symlink guards, safe terminal `read_preview()` for text/code/Markdown/JSON files, and install-method detection (`aur`, `uv_tool`, `pipx`, `editable`, `pip`) in `UpdaterService`.
- Wire `flowevent` (`AsyncEventBus`), `flowcoord` (`AsyncLatestTaskCoordinator`, `AsyncKeyedConcurrencyLimiter`, `AsyncTaskScope`), and `flowpipeline` (`AsyncPipeline`) for stale-sync protection, per-chat serialization, and graceful shutdown.
- Add bilingual documentation (`docs/en/`, `docs/tr/`), GitHub Actions CI/CodeQL/Release workflows, Dependabot config, typing contracts, and an offline `unittest` suite.
