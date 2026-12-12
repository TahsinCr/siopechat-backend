[![CI][ci-shield]][ci-url]
[![PyPI][pypi-shield]][pypi-url]
[![Python 3.10+][python-shield]][python-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

**English** | [Türkçe][readme-tr] | [Русский][readme-ru]

# SiopeChat Backend

[Repository][repository] · [Changelog][changelog] · [Latest release][releases] · [SiopeChat][siopechat] · [SiopeChat MCP][siopechat-mcp] · [Documentation][docs] · [GPL-3.0 License][license]

**Pure-`asyncio`, UI-agnostic Python core for ChatGPT, Gemini, Claude, and Grok web sessions.**

Extracted from [SiopeChat][siopechat] into an independent, embeddable library powered by [WebAI Provider][webai-provider] (`>=2.3.0,<3`). Build terminal workspaces, MCP servers, desktop clients, or automation workflows on top of a shared SQLite `WAL` archive, strict L1 memory bounds, multi-account authentication, streaming with tools, Deep Research, and speech-to-text audio transcription, and cross-process storage coordination.

> **Scope note:** SiopeChat Backend is an independent library for web chat sessions. It uses your existing browser sessions via [WebAI Provider][webai-provider] and requires **no official developer API keys**. Available models, features, and usage limits depend on your web AI subscription and account tier. Provider web protocols can change without notice; this project is not affiliated with OpenAI, Anthropic, Google, or xAI.

[Highlights][features] · [SiopeChat Ecosystem][ecosystem] · [Installation][install] · [Quick Start][quickstart] · [Core Architecture][architecture] · [Development][development] · [Dependencies][dependencies]

---

## Highlights

### Pure `asyncio` & Zero UI Coupling

Built directly over `AsyncWebAIProvider` facades without thread bridges or duplicate provider policies. Contains no `textual`, `prompt_toolkit`, `rich`, or HTTP server code—making it equally ready for [SiopeChat][siopechat], [SiopeChat MCP][siopechat-mcp], custom bots, and desktop applications.

### Unlimited Multi-Account & Provenance-Aware Auth

Connect as many accounts as you need across ChatGPT, Gemini, Claude, and Grok—including multiple accounts on the same provider. Supports automatic OS browser cookie import (`add_from_browser()`), interactive temporary-profile CDP login (`auth_with_login()` for Windows `v20` / App-Bound encryption), manual JSON cookies, session-fingerprint deduplication, and automatic session refresh via `verify()`.

### Local-First SQLite `WAL` & Multi-Process Coordination

Runs SQLite on a dedicated single-writer worker thread (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`) so database I/O never blocks your event loop. Cross-process file locking coordinates startup and writes cleanly when multiple [SiopeChat][siopechat] and [SiopeChat MCP][siopechat-mcp] processes share `~/.siopechat/data/siopechat.sqlite3`.

### Streaming, Deep Research, Projects & Safe Previews

Stream responses with web search, image generation, and Deep Research lifecycle controls; manage unified project instructions and attachments; query SQLite-windowed histories (`get_messages()`) and cross-scope search; and handle SSRF-safe atomic downloads plus UTF-8-safe bounded file previews (`read_preview()`).

---

## The SiopeChat Ecosystem

SiopeChat Backend is the shared core of a modular family using the same local database, browser sessions, and project structure:

| Component | Role | When to Use It |
| --- | --- | --- |
| **[SiopeChat][siopechat]** | Split-pane Textual terminal workspace | Daily multi-model chatting, side-by-side comparisons, project work, and research |
| **[SiopeChat Backend][repository]** *(this repo)* | UI-agnostic, pure-`asyncio` Python core library | Building your own interface, automation scripts, or bots on top of SiopeChat |
| **[SiopeChat MCP][siopechat-mcp]** | Standard, token-efficient Model Context Protocol (MCP) server | Connecting coding agents like Antigravity, Claude Code, Cursor, Codex, or Gemini CLI directly to your local SiopeChat accounts, chat histories, projects, and Deep Research workflows |

All three share the same `siopechat.sqlite3` store and session configuration—accounts, chats, and projects stay seamlessly synchronized across every interface.

---

## Installation

Requires **Python 3.10+**.

### PyPI (`uv` or `pip`) — Linux / macOS / Windows

```sh
# with uv:
uv add siopechat-backend

# or with pip:
python -m pip install -U siopechat-backend
```

<details>
<summary><strong>Install from source</strong></summary>

```sh
git clone https://github.com/TahsinCr/siopechat-backend.git
cd siopechat-backend
uv sync
uv run python run_tests.py
```

</details>

---

## Quick Start

```python
import asyncio

from webaiprovider import WebAIProviderType, WebSearchTool
from siopechat_backend import SiopeBackend


async def main() -> None:
    async with SiopeBackend.open() as backend:
        account = await backend.accounts.add_from_browser(
            WebAIProviderType.CHATGPT, label="personal"
        )
        chat = await backend.chats.create(account.key, title="Quick start", temporary=True)

        async for update in backend.messages.send(
            chat.id, "Summarize Python 3.14 highlights.", tool=WebSearchTool()
        ):
            if update.kind == "text_delta":
                print(update.delta, end="", flush=True)
            elif update.kind == "completed" and update.message is not None:
                print("\nSources:", len(update.message.sources))


asyncio.run(main())
```

> See the [Architecture Guide][docs] and [`SiopeBackend` Async API Reference][api-docs] for the full service surface (`accounts`, `chats`, `messages`, `audio`, `projects`, `downloads`, `search`, `tags`, `settings`, `updater`).

---

## Core Architecture

- **Pure `asyncio` without thread bridges:** Built directly over `AsyncWebAIProvider` facades from `webai-provider>=2.3.0,<3` without duplicating provider single-flight, rate-limit cooldown, audio limits, or HTTP download policies.
- **Dedicated Single-Writer `AsyncSQLite`:** Runs SQLite on one dedicated worker thread (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`) with cross-process lock coordination so database I/O never blocks the caller's event loop and shared data directories stay consistent.
- **Strict L1 Memory Bounds:** Inactive chats are never kept in RAM (`BoundedLRUCache` + explicit `backend.chats.evict(chat_id)`), and large inline artifacts are offloaded atomically to disk under `data/artifacts/`.
- **Targeted `flow*` Coordination:** Uses `flowevent` (`AsyncEventBus`), `flowcoord` (`AsyncLatestTaskCoordinator`, `AsyncKeyedConcurrencyLimiter`, `AsyncTaskScope`), and `flowpipeline` (`AsyncPipeline`).
- **Downloads & Terminal Preview:** Reuses `chat.download(artifact)` for remote files and atomic disk storage for inline artifacts, plus safe UTF-8/binary `read_preview()` for code, JSON, Markdown, and text files.
- **Hardware-Free Speech-to-Text (`backend.audio`):** Provides `transcribe()`, `transcribe_stream()`, and lifecycle-managed `ManagedAudioSession` sessions without microphone hardware dependencies so the library stays pure-`asyncio` and OS-independent.
- **Install-Aware Update Checks:** Detects install method (`SIOPECHAT_INSTALL_METHOD` or runtime heuristics) and exposes non-blocking PyPI version checks for downstream apps.

---

## Development

```sh
uv lock --check
ruff check .
ruff format --check .
python run_tests.py
python -m build --sdist --wheel
twine check --strict dist/*
```

---

## Dependencies

SiopeChat Backend is built as a clean layered stack:

- **[WebAI Provider][webai-provider]** — Independent async Python clients for ChatGPT, Gemini, Claude, and Grok web sessions, streaming, tools, browser cookie/CDP auth, and SSRF-safe downloads
- **Flow Family** — [FlowCoord][flowcoord-repo] *(latest-task coordination, keyed concurrency limits, and task scopes)*, [FlowEvent][flowevent-repo] *(async event bus between backend services and frontends)*, and [FlowPipeline][flowpipeline-repo] *(staged async message preparation pipelines)*
- **[orjson][orjson-repo]** — Fast JSON serialization for SQLite columns and configuration
- **[platformdirs][platformdirs-repo]** — Cross-platform application configuration, data, cache, and runtime directories

Licensed under GPL-3.0-only. See [LICENSE][license] and [COPYRIGHT][copyright].

[ci-shield]: https://img.shields.io/github/actions/workflow/status/TahsinCr/siopechat-backend/ci.yml?branch=main&event=push&label=CI&style=for-the-badge&logo=github&logoColor=white
[pypi-shield]: https://img.shields.io/pypi/v/siopechat-backend?label=PyPI&style=for-the-badge&logo=pypi&logoColor=white
[python-shield]: https://img.shields.io/badge/Python-3.10%2B-3776AB.svg?style=for-the-badge&logo=python&logoColor=white
[license-shield]: https://img.shields.io/badge/license-GPL--3.0--only-blue.svg?style=for-the-badge
[sponsor-shield]: https://img.shields.io/badge/Sponsor-EA4AAA?style=for-the-badge&logo=githubsponsors&logoColor=white
[sponsor-url]: https://github.com/sponsors/TahsinCr
[ci-url]: https://github.com/TahsinCr/siopechat-backend/actions/workflows/ci.yml
[pypi-url]: https://pypi.org/project/siopechat-backend/
[python-url]: https://www.python.org/downloads/
[readme-tr]: README-TR.md
[readme-ru]: README-RU.md
[docs]: docs/en/README.md
[api-docs]: docs/en/api-reference.md
[repository]: https://github.com/TahsinCr/siopechat-backend
[changelog]: CHANGELOG.md
[releases]: https://github.com/TahsinCr/siopechat-backend/releases/latest
[siopechat]: https://github.com/TahsinCr/siopechat
[siopechat-mcp]: https://github.com/TahsinCr/siopechat-mcp
[webai-provider]: https://github.com/TahsinCr/webai-provider
[license]: LICENSE
[copyright]: COPYRIGHT
[flowevent-repo]: https://github.com/TahsinCr/python-flowevent
[flowcoord-repo]: https://github.com/TahsinCr/python-flowcoord
[flowpipeline-repo]: https://github.com/TahsinCr/python-flowpipeline
[orjson-repo]: https://github.com/ijl/orjson
[platformdirs-repo]: https://github.com/tox-dev/platformdirs
[features]: #highlights
[ecosystem]: #the-siopechat-ecosystem
[install]: #installation
[quickstart]: #quick-start
[architecture]: #core-architecture
[development]: #development
[dependencies]: #dependencies
