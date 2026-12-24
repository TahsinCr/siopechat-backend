[![CI][ci-shield]][ci-url]
[![Rust 2021][rust-shield]][rust-url]
[![Python 3.10+][python-shield]][python-url]
[![Cargo][cargo-shield]][cargo-url]
[![PyPI][pypi-shield]][pypi-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

**English** | [Türkçe][readme-tr] | [Русский][readme-ru]

# SiopeChat Backend

[Repository][repository] · [Changelog][changelog] · [Latest release][releases] · [SiopeChat][siopechat] · [SiopeChat MCP][siopechat-mcp] · [Documentation][docs] · [GPL-3.0 License][license]

**Single-instance Rust local daemon and thin async SDKs (Rust & Python) for ChatGPT, Gemini, Claude, and Grok web sessions.**

Rebuilt from scratch in **v2.0.0** as a lightweight Rust workspace powered by [WebAI Provider][webai-provider] (`v3`). Instead of embedding duplicate database and provider engines inside every app, a single shared `siopechat-daemon` process coordinates storage, encrypted credentials, streaming, binary PCM16 audio dictation, and a zero-polling cron scheduler across [SiopeChat][siopechat], [SiopeChat MCP][siopechat-mcp], and future desktop, mobile, bridge, and server clients.

> **Scope note:** SiopeChat Backend is an independent engine for web chat sessions. It uses your existing browser sessions via [WebAI Provider][webai-provider] and requires **no official developer API keys**. Available models, features, and usage limits depend on your web AI subscription and account tier. Provider web protocols can change without notice; this project is not affiliated with OpenAI, Anthropic, Google, or xAI.
>
> **Gemini note:** Because Google tightened bot checks on Gemini's newer web flow and this backend does not run a hidden browser or try to bypass those checks, it continues using the established direct web method. Temporary Gemini chats usually feel fast, while saved chats and follow-ups can occasionally be slower than in a browser or ask you to refresh your login (for example after `code=1097`).

[Highlights][features] · [Workspace Crates][crates] · [SiopeChat Ecosystem][ecosystem] · [Installation][install] · [Quick Start][quickstart] · [Core Architecture][architecture] · [Development][development] · [Dependencies][dependencies]

---

## Highlights

### Shared Single-Instance Daemon & Zero Duplication

One `siopechat-daemon` process (`daemon.lock`, owner-only Unix Domain Socket `0600` or Windows Named Pipe) serves every connected CLI, TUI, MCP server, or desktop client at once. Multiple clients never fight over SQLite locks or duplicate live provider sessions.

### Thin Rust & Zero-Dependency Python SDKs

- **Rust (`siopechat-client`):** Async socket SDK depending only on `siopechat-protocol` with atomic FIFO stream and audio framing.
- **Python (`siopechat-backend`):** Pure-`asyncio` zero-dependency client packaged via `maturin` (`bindings = "bin"`) bundling the stripped `siopechat-daemon` binary—no SQLite, `orjson`, or `webaiprovider` runtime dependencies required in Python.

### Single-Writer SQLite Actor & Encrypted Credentials

Runs `rusqlite` on a dedicated single-writer actor (`v6`→`v7` migrations, Turkish Unicode case folding) so database I/O never blocks async clients. Session cookies and secrets are encrypted at rest with ChaCha20-Poly1305 (`SecretBox`), and broadcast events are strictly sanitized to strip sensitive fields.

### Streaming, Binary Audio (`0x02`) & Zero-Polling Scheduler

Five-byte framed IPC (`0x01` JSON / `0x02` raw PCM16 binary audio) delivers token streams, tools, Deep Research, and real-time dictation with zero base64 overhead. The built-in `croner` scheduler sleeps until the exact next due job (`sleep_until`) with configurable misfire policies—zero background polling.

### Safe Lifecycle & Forward-Only Self-Upgrade

Starts with `daemon_start_on_boot = false` by default. After an idle grace period, `siopechat-daemon` enters low-memory `Sleep` (dropping sessions and SQLite handles) if enabled schedules exist, or exits cleanly otherwise. Clients send version hints in `ClientHello`; only the daemon manages forward-only verified upgrades.

---

## Workspace Crates

| Crate / Package | Path | Role |
| --- | --- | --- |
| **`siopechat-protocol`** | `src/protocol` | Zero-I/O wire contract, 5-byte `0x01`/`0x02` framing, handshake, RPC errors, and sanitized events |
| **`siopechat-backend`** | `src/backend` | Pure Rust engine: SQLite actor, `SecretBox`, `webai-provider` bridge, unified `browser-auth`, streaming, and scheduler |
| **`siopechat-daemon`** | `src/daemon` | Single-instance local background service, IPC router, lifecycle, autostart, notifications, and `auth-extract` CLI |
| **`siopechat-client`** | `src/client` | Thin async Rust socket SDK depending only on `siopechat-protocol` |
| **`siopechat-backend`** *(PyPI)* | `bindings/python` | Zero-dependency thin Python `asyncio` SDK bundling `siopechat-daemon` via `maturin` |

---

## The SiopeChat Ecosystem

SiopeChat Backend is the shared core of a modular family using the same local daemon, encrypted session store, and wire protocol:

| Component | Role | Status / When to Use It |
| --- | --- | --- |
| **SiopeChat Desktop** | Native desktop application | *Future* — graphical desktop client powered by the shared daemon |
| **SiopeChat Mobile** | Mobile application (iOS / Android) | *Future* — on-device client with optional remote server sync |
| **[SiopeChat][siopechat]** | Split-pane Textual terminal workspace | Daily multi-model chatting, side-by-side comparisons, project work, and research |
| **[SiopeChat MCP][siopechat-mcp]** | Standard, token-efficient Model Context Protocol (MCP) server | Connecting coding agents like Antigravity, Claude Code, Cursor, Codex, or Gemini CLI directly to your local SiopeChat accounts, chat histories, projects, and Deep Research workflows |
| **SiopeChat Bridge** | External messaging integrations (Telegram, Discord, `ntfy`) | *Future* — optional bridge for remote chat and scheduled notifications |
| **SiopeChat Server** | Self-hosted multi-device wrapper (Docker / HTTP + WebSocket) | *Future* — secure remote access and multi-device synchronization |
| **[SiopeChat Backend][repository]** *(this repo)* | Single-instance Rust daemon + thin Rust & Python SDKs | Building your own interface, automation scripts, or bots on top of SiopeChat |

---

## Installation

### Python (`uv` or `pip`) — Linux / macOS / Windows

Requires **Python 3.10+**.

```sh
# with uv:
uv add siopechat-backend

# or with pip:
python -m pip install -U siopechat-backend
```

<details>
<summary><strong>Build from source (requires Rust and local <code>webai-provider</code> checkout)</strong></summary>

Normal `uv` / `pip` users do **not** need this step. While `siopechat-backend` crates are not yet published on crates.io, building from source expects a local copy of `webai-provider` in a sibling directory named `webapi-provider` next to `siopechat-backend`:

```sh
git clone https://github.com/TahsinCr/webai-provider.git webapi-provider
git clone https://github.com/TahsinCr/siopechat-backend.git
cd siopechat-backend
cargo build --bin siopechat-daemon
cargo test --workspace
```

</details>

---

## Quick Start

### Python (`asyncio`)

```python
import asyncio

from siopechat_backend import SiopeBackend


async def main() -> None:
    async with SiopeBackend.open() as backend:
        accounts = await backend.accounts.list()
        chat = await backend.chats.create(accounts[0].key, title="Quick start", temporary=True)

        async for update in backend.messages.send(chat.id, "Summarize Python 3.14 highlights."):
            if update.kind == "text_delta":
                print(update.delta, end="", flush=True)
            elif update.kind == "completed" and update.message is not None:
                print("\nDone:", len(update.message.text), "chars")


asyncio.run(main())
```

> See the [Architecture Guide][docs] and [API & Protocol Reference][api-docs] for the full service surface (`accounts`, `models`, `chats`, `messages`, `audio`, `projects`, `downloads`, `search`, `tags`, `schedules`, `settings`, `updater`).

---

## Core Architecture

- **Zero UI / CLI coupling:** Clients connect over framed local IPC (`0x01` JSON / `0x02` binary PCM16) and consume typed events and stream updates.
- **Dedicated `LocalSet` provider isolation:** `webai-provider` runs on a per-session `current_thread` + `LocalSet` worker thread with zero `unsafe` in `siopechat-backend`.
- **Single-Writer SQLite Actor:** All reads/writes execute through one actor with `v6`→`v7` migrations and Turkish Unicode case folding.
- **Unified `browser-auth` design:** Desktop backends (`linux`/`macos`/`windows`) and mobile `WebViewHost` trait share one clean interface without feature-flag sprawl.
- **Remote-ready protocol:** One-shot `siopechat-daemon auth-extract` and `client_req_id` idempotency prepare the wire protocol for future `siopechat-server` and `siopechat-bridge` layers.

---

## Development

```sh
# Rust workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo build --bin siopechat-daemon
cargo test --workspace

# Python thin SDK
ruff check bindings/python tests/test_daemon_v2.py
ruff format --check bindings/python tests/test_daemon_v2.py
python -m unittest tests/test_daemon_v2.py -v
```

---

## Dependencies

- **[WebAI Provider][webai-provider]** — Native C99/C++20 core & Rust bindings for ChatGPT, Gemini, Claude, and Grok web sessions, tools, audio transcription, and browser cookie/CDP auth
- **`tokio`**, **`rusqlite`**, **`chacha20poly1305`**, **`croner`**, **`serde` / `serde_json`** — Async runtime, embedded SQLite, authenticated encryption, cron scheduling, and wire serialization
- **`maturin`** — Packages `siopechat-daemon` alongside the zero-dependency Python SDK (`bindings = "bin"`)

Licensed under **GPL-3.0-only**. See [LICENSE][license] and [COPYRIGHT][copyright].

[ci-shield]: https://img.shields.io/github/actions/workflow/status/TahsinCr/siopechat-backend/ci.yml?branch=main&event=push&label=CI&style=for-the-badge&logo=github&logoColor=white
[rust-shield]: https://img.shields.io/badge/Rust-2021-CE422B?style=for-the-badge&logo=rust&logoColor=white
[python-shield]: https://img.shields.io/badge/Python-3.10%2B-3776AB?style=for-the-badge&logo=python&logoColor=white
[pypi-shield]: https://img.shields.io/pypi/v/siopechat-backend?label=PyPI&style=for-the-badge&logo=pypi&logoColor=white&color=3776AB
[cargo-shield]: https://img.shields.io/crates/v/siopechat-backend?label=Cargo&style=for-the-badge&logo=rust&logoColor=white&color=CE422B
[license-shield]: https://img.shields.io/badge/License-GPL--3.0--only-007EC6?style=for-the-badge
[sponsor-shield]: https://img.shields.io/badge/Sponsor-EA4AAA?style=for-the-badge&logo=githubsponsors&logoColor=white
[sponsor-url]: https://github.com/sponsors/TahsinCr
[ci-url]: https://github.com/TahsinCr/siopechat-backend/actions/workflows/ci.yml
[rust-url]: https://www.rust-lang.org/
[python-url]: https://www.python.org/downloads/
[pypi-url]: https://pypi.org/project/siopechat-backend/
[cargo-url]: https://crates.io/crates/siopechat-backend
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
[features]: #highlights
[crates]: #workspace-crates
[ecosystem]: #the-siopechat-ecosystem
[install]: #installation
[quickstart]: #quick-start
[architecture]: #core-architecture
[development]: #development
[dependencies]: #dependencies
