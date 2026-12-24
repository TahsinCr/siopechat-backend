[![CI][ci-shield]][ci-url]
[![Rust 2021][rust-shield]][rust-url]
[![Python 3.10+][python-shield]][python-url]
[![Cargo][cargo-shield]][cargo-url]
[![PyPI][pypi-shield]][pypi-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

[English][readme-en] | [Türkçe][readme-tr] | **Русский**

# SiopeChat Backend

[Репозиторий][repository] · [Список изменений][changelog] · [Последний релиз][releases] · [SiopeChat][siopechat] · [SiopeChat MCP][siopechat-mcp] · [Документация][docs] · [Лицензия GPL-3.0][license]

**Единый локальный Rust-демон и тонкие асинхронные SDK (Rust и Python) для веб-сессий ChatGPT, Gemini, Claude и Grok.**

Переписан с нуля в **v2.0.0** как лёгкий Rust workspace поверх [WebAI Provider][webai-provider] (`v3`). Вместо дублирования баз данных и провайдерских движков в каждом приложении один общий процесс `siopechat-daemon` координирует хранилище, зашифрованные учётные данные, потоковый вывод, бинарную диктовку PCM16 и планировщик без опроса (zero-polling) для [SiopeChat][siopechat], [SiopeChat MCP][siopechat-mcp] и будущих десктопных, мобильных, bridge- и серверных клиентов.

> **О границах применения:** SiopeChat Backend — независимый движок для веб-чатов. Он использует ваши текущие сессии браузера через [WebAI Provider][webai-provider] и **не требует официальных API-ключей для разработчиков**. Доступные модели, функции и лимиты использования зависят от вашей веб-подписки и уровня аккаунта у провайдера. Веб-протоколы провайдеров могут изменяться без предупреждения; проект не связан с OpenAI, Anthropic, Google или xAI.
>
> **Примечание о Gemini:** Поскольку Google усилил проверки от ботов в новом веб-потоке Gemini, а этот бэкенд не запускает скрытый браузер и не пытается обходить проверки, он продолжает использовать устоявшийся прямой веб-метод. Временные чаты Gemini обычно работают быстро, тогда как сохранённые чаты и продолжения иногда отвечают медленнее браузера или требуют обновления входа (например, при `code=1097`).

[Ключевые возможности][features] · [Крейты workspace][crates] · [Экосистема SiopeChat][ecosystem] · [Установка][install] · [Быстрый старт][quickstart] · [Архитектура ядра][architecture] · [Разработка][development] · [Зависимости][dependencies]

---

## Ключевые возможности

### Единый демон и отсутствие дублирования

Один процесс `siopechat-daemon` (`daemon.lock`, Unix Domain Socket `0600` или Windows Named Pipe) одновременно обслуживает все подключённые CLI, TUI, MCP и десктопные клиенты без конфликтов блокировок SQLite и дублирования живых сессий.

### Тонкие Rust и Python SDK без лишних зависимостей

- **Rust (`siopechat-client`):** Асинхронный сокет-SDK с единственной зависимостью от `siopechat-protocol` и атомарным FIFO-упорядочиванием потоков и аудио.
- **Python (`siopechat-backend`):** Чистый `asyncio`-клиент с нулём внешних зависимостей, упакованный через `maturin` (`bindings = "bin"`) вместе с `siopechat-daemon` — без SQLite, `orjson` и `webaiprovider` в рантайме Python.

### Однопоточный актор SQLite и шифрование учётных данных

`rusqlite` работает в выделенном акторе с единственным писателем (миграции `v6`→`v7`, турецкая Unicode-нормализация регистра). Секреты и cookie шифруются с помощью ChaCha20-Poly1305 (`SecretBox`), а broadcast-события очищаются от чувствительных полей.

### Потоковый вывод, бинарное аудио (`0x02`) и планировщик без опроса

Пятибайтовый протокол (`0x01` JSON / `0x02` сырой PCM16) передаёт токены, инструменты, Deep Research и диктовку без накладных расходов base64. Встроенный планировщик `croner` засыпает точно до следующей задачи (`sleep_until`) с поддержкой политик пропусков.

### Безопасный жизненный цикл и обновление вперёд

По умолчанию запускается с `daemon_start_on_boot = false`. После периода простоя переходит в режим `Sleep` при наличии активных расписаний или корректно завершается. Клиенты передают подсказку версии в `ClientHello`; обновление выполняет сам демон.

---

## Крейты workspace

| Крейт / Пакет | Путь | Роль |
| --- | --- | --- |
| **`siopechat-protocol`** | `src/protocol` | Контракт протокола без I/O, 5-байтовый фрейминг `0x01`/`0x02`, handshake, ошибки RPC и очищенные события |
| **`siopechat-backend`** | `src/backend` | Ядро на Rust: актор SQLite, `SecretBox`, мост к `webai-provider`, единый `browser-auth`, стриминг и планировщик |
| **`siopechat-daemon`** | `src/daemon` | Единый локальный сервис, маршрутизатор IPC, жизненный цикл, автозапуск, уведомления и CLI `auth-extract` |
| **`siopechat-client`** | `src/client` | Тонкий async Rust-SDK с единственной зависимостью от `siopechat-protocol` |
| **`siopechat-backend`** *(PyPI)* | `bindings/python` | Тонкий Python `asyncio`-SDK без зависимостей с бинарником `siopechat-daemon` через `maturin` |

---

## Экосистема SiopeChat

| Компонент | Роль | Статус / Когда использовать |
| --- | --- | --- |
| **SiopeChat Desktop** | Нативное десктопное приложение | *В будущем* — графический клиент поверх общего демона |
| **SiopeChat Mobile** | Мобильное приложение (iOS / Android) | *В будущем* — мобильный клиент с опциональной синхронизацией с сервером |
| **[SiopeChat][siopechat]** | Терминальное рабочее пространство на Textual с разделением панелей | Для ежедневной работы с моделями, сравнения ответов, ведения проектов и исследований |
| **[SiopeChat MCP][siopechat-mcp]** | Стандартный, экономичный по токенам сервер Model Context Protocol (MCP) | Для подключения Antigravity, Claude Code, Cursor, Codex или Gemini CLI к вашим локальным аккаунтам, истории, проектам и Deep Research |
| **SiopeChat Bridge** | Внешние интеграции (Telegram, Discord, `ntfy`) | *В будущем* — мост для удалённых чатов и уведомлений |
| **SiopeChat Server** | Самостоятельный сервер (Docker / HTTP + WebSocket) | *В будущем* — безопасный удалённый доступ и синхронизация устройств |
| **[SiopeChat Backend][repository]** *(этот репозиторий)* | Единый Rust-демон + тонкие Rust и Python SDK | Для создания собственных интерфейсов, скриптов автоматизации или ботов на базе SiopeChat |

---

## Установка

### Python (`uv` или `pip`) — Linux / macOS / Windows

Требуется **Python 3.10+**.

```sh
# с помощью uv:
uv add siopechat-backend

# или с помощью pip:
python -m pip install -U siopechat-backend
```

---

## Быстрый старт

```python
import asyncio

from siopechat_backend import SiopeBackend


async def main() -> None:
    async with SiopeBackend.open() as backend:
        accounts = await backend.accounts.list()
        chat = await backend.chats.create(accounts[0].key, title="Быстрый старт", temporary=True)

        async for update in backend.messages.send(chat.id, "Кратко опиши новинки Python 3.14."):
            if update.kind == "text_delta":
                print(update.delta, end="", flush=True)
            elif update.kind == "completed" and update.message is not None:
                print("\nГотово:", len(update.message.text), "символов")


asyncio.run(main())
```

---

## Разработка

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo build --bin siopechat-daemon
cargo test --workspace

ruff check bindings/python tests/test_daemon_v2.py
ruff format --check bindings/python tests/test_daemon_v2.py
python -m unittest tests/test_daemon_v2.py -v
```

---

## Зависимости

- **[WebAI Provider][webai-provider]** — Нативное ядро C99/C++20 и Rust-привязки для ChatGPT, Gemini, Claude и Grok
- **`tokio`**, **`rusqlite`**, **`chacha20poly1305`**, **`croner`**, **`serde` / `serde_json`**
- **`maturin`** — Упаковка `siopechat-daemon` вместе с тонким Python SDK (`bindings = "bin"`)

Лицензия: **GPL-3.0-only**. См. [LICENSE][license] и [COPYRIGHT][copyright].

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
[readme-en]: README.md
[readme-tr]: README-TR.md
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
[features]: #ключевые-возможности
[crates]: #крейты-workspace
[ecosystem]: #экосистема-siopechat
[install]: #установка
[quickstart]: #быстрый-старт
[architecture]: #архитектура-ядра
[development]: #разработка
[dependencies]: #зависимости
