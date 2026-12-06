[![CI][ci-shield]][ci-url]
[![PyPI][pypi-shield]][pypi-url]
[![Python 3.10+][python-shield]][python-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

**English** | [Türkçe][readme-tr] | [Русский][readme-ru]

# SiopeChat Backend

[Repository][repository] · [Changelog][changelog] · [Latest release][releases] · [SiopeChat][siopechat] · [GPL-3.0 License][license]

Pure-asyncio application backend for [SiopeChat][siopechat], extracted into a standalone library powered by [WebAI Provider][webai-provider] (`>=2.2.0,<3`). It provides an embeddable, UI-agnostic core for accounts, bounded SQLite `WAL` persistence, active-chat L1 caching, streaming responses with tools and Deep Research, project attachments, artifact downloads, terminal file previews, and install-aware update checks.

> [English documentation][docs] covers the architecture and `SiopeBackend` async API reference.

> **Note:** Provider web protocols can change without notice. This project is independent and is not affiliated with OpenAI, Anthropic, Google, or xAI.

## Install

Requires Python 3.10 or newer.

```bash
pip install siopechat-backend
```

## Quick start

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

## Core Architecture

- **Pure `asyncio` without thread bridges:** Built directly over `AsyncWebAIProvider` facades from `webaiprovider>=2.2.0,<3` without duplicating provider single-flight, rate-limit cooldown, or HTTP download policies.
- **Dedicated Single-Writer `AsyncSQLite`:** Runs SQLite on one dedicated worker thread (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`) so database I/O never blocks the caller's event loop.
- **Strict L1 Memory Bounds:** Inactive chats are never kept in RAM (`BoundedLRUCache` + explicit `backend.chats.evict(chat_id)`), and large inline artifacts are offloaded atomically to disk under `data/artifacts/`.
- **Targeted `flow*` Coordination:** Uses `flowevent` (`AsyncEventBus`), `flowcoord` (`AsyncLatestTaskCoordinator`, `AsyncKeyedConcurrencyLimiter`, `AsyncTaskScope`), and `flowpipeline` (`AsyncPipeline`).
- **Downloads & Terminal Preview:** Reuses `chat.download(artifact)` for remote files and atomic disk storage for inline artifacts, plus safe UTF-8/binary `read_preview()` for code, JSON, Markdown, and text files.
- **Zero UI Coupling:** Contains no `textual`, `prompt_toolkit`, `rich`, or HTTP server code, making it equally ready for [SiopeChat][siopechat] (TUI/CLI) and future desktop clients.

## Development

```bash
uv lock --check
ruff check .
ruff format --check .
python run_tests.py
python -m build --sdist --wheel
twine check --strict dist/*
```

## Dependencies

- [WebAI Provider][webai-provider] — Async web session clients, streaming, tools, and SSRF-safe downloads
- [FlowEvent][flowevent-repo] — Async event bus between backend services and frontends
- [FlowCoord][flowcoord-repo] — Latest-task coordination, keyed concurrency limits, and task scopes
- [FlowPipeline][flowpipeline-repo] — Staged async message preparation pipelines
- [orjson][orjson-repo] — Fast JSON serialization for SQLite columns and config
- [platformdirs][platformdirs-repo] — Cross-platform application configuration, data, cache, and runtime directories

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
[repository]: https://github.com/TahsinCr/siopechat-backend
[changelog]: CHANGELOG.md
[releases]: https://github.com/TahsinCr/siopechat-backend/releases/latest
[siopechat]: https://github.com/TahsinCr/siopechat
[webai-provider]: https://github.com/TahsinCr/webai-provider
[license]: LICENSE
[copyright]: COPYRIGHT
[flowevent-repo]: https://github.com/TahsinCr/python-flowevent
[flowcoord-repo]: https://github.com/TahsinCr/python-flowcoord
[flowpipeline-repo]: https://github.com/TahsinCr/python-flowpipeline
[orjson-repo]: https://github.com/ijl/orjson
[platformdirs-repo]: https://github.com/tox-dev/platformdirs
