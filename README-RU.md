[![CI][ci-shield]][ci-url]
[![PyPI][pypi-shield]][pypi-url]
[![Python 3.10+][python-shield]][python-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

[English][readme-en] | [Türkçe][readme-tr] | **Русский**

# SiopeChat Backend

[Репозиторий][repository] · [Список изменений][changelog] · [Последний релиз][releases] · [SiopeChat][siopechat] · [SiopeChat MCP][siopechat-mcp] · [Документация][docs] · [Лицензия GPL-3.0][license]

**Независимое от интерфейса `asyncio`-ядро на Python для веб-сессий ChatGPT, Gemini, Claude и Grok.**

Выделено из [SiopeChat][siopechat] в самостоятельную встраиваемую библиотеку на базе [WebAI Provider][webai-provider] (`>=2.3.0,<3`). Создавайте терминальные рабочие пространства, MCP-серверы, десктопные клиенты или сценарии автоматизации поверх общего архива SQLite `WAL`, строгих ограничений L1-памяти, мультиаккаунтной аутентификации, потокового вывода с инструментами, Deep Research и распознавания речи, а также межпроцессной координации хранилища.

> **О границах применения:** SiopeChat Backend — независимая библиотека для веб-чатов. Она использует ваши текущие сессии браузера через [WebAI Provider][webai-provider] и **не требует официальных API-ключей для разработчиков**. Доступные модели, функции и лимиты использования зависят от вашей веб-подписки и уровня аккаунта у провайдера. Веб-протоколы провайдеров могут изменяться без предупреждения; проект не связан с OpenAI, Anthropic, Google или xAI.

[Ключевые возможности][features] · [Экосистема SiopeChat][ecosystem] · [Установка][install] · [Быстрый старт][quickstart] · [Архитектура ядра][architecture] · [Разработка][development] · [Зависимости][dependencies]

---

## Ключевые возможности

### Чистый `asyncio` и нулевая привязка к UI

Построен напрямую поверх фасадов `AsyncWebAIProvider` без потоковых мостов и дублирования политик провайдера. Не содержит кода `textual`, `prompt_toolkit`, `rich` или HTTP-серверов — одинаково подходит для [SiopeChat][siopechat], [SiopeChat MCP][siopechat-mcp], собственных ботов и настольных приложений.

### Сколько угодно аккаунтов и аутентификация с отслеживанием источника

Управляйте любым количеством аккаунтов ChatGPT, Gemini, Claude и Grok, включая несколько аккаунтов одного провайдера. Поддерживаются автоматический импорт cookie из браузера ОС (`add_from_browser()`), интерактивный вход через временный профиль CDP (`auth_with_login()` для шифрования `v20` / App-Bound в Windows), ручные JSON-cookie, дедупликация по отпечатку сессии и автоматическое обновление через `verify()`.

### Локальный приоритет SQLite `WAL` и межпроцессная координация

Все операции SQLite выполняются в выделенном однопоточном обработчике (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`), поэтому дисковый ввод-вывод никогда не блокирует цикл событий. Межпроцессные файловые блокировки безопасно координируют запуск и запись, когда несколько процессов [SiopeChat][siopechat] и [SiopeChat MCP][siopechat-mcp] совместно используют `~/.siopechat/data/siopechat.sqlite3`.

### Потоковый вывод, Deep Research, проекты и безопасный предпросмотр

Ведите асинхронные потоки ответов с веб-поиском, генерацией изображений и управлением жизненным циклом Deep Research; работайте с едиными инструкциями и вложениями проектов; читайте историю окнами прямо в SQLite (`get_messages()`) и выполняйте сквозной поиск; используйте атомарные SSRF-безопасные загрузки и ограниченный UTF-8-безопасный предпросмотр файлов (`read_preview()`).

---

## Экосистема SiopeChat

SiopeChat Backend — общее ядро модульной линейки инструментов с единой локальной базой данных, сессиями аккаунтов и структурой проектов:

| Компонент | Роль | Когда использовать |
| --- | --- | --- |
| **[SiopeChat][siopechat]** | Терминальное рабочее пространство на Textual с разделением панелей | Для ежедневной работы с моделями, сравнения ответов, ведения проектов и исследований |
| **[SiopeChat Backend][repository]** *(этот репозиторий)* | Независимое от интерфейса `asyncio`-ядро на Python | Для создания собственных интерфейсов, скриптов автоматизации или ботов на базе SiopeChat |
| **[SiopeChat MCP][siopechat-mcp]** | Стандартный, экономичный по токенам сервер Model Context Protocol (MCP) | Для подключения агентных сред (Antigravity, Claude Code, Cursor, Codex, Gemini CLI) напрямую к вашим локальным аккаунтам SiopeChat, истории чатов, проектам и Deep Research |

Все три компонента используют общую базу `siopechat.sqlite3` и единую конфигурацию сессий — аккаунты, чаты и проекты остаются синхронизированными во всех интерфейсах.

---

## Установка

Требуется **Python 3.10+**.

### PyPI (`uv` или `pip`) — Linux / macOS / Windows

```sh
# через uv:
uv add siopechat-backend

# или через pip:
python -m pip install -U siopechat-backend
```

<details>
<summary><strong>Установка из исходного кода</strong></summary>

```sh
git clone https://github.com/TahsinCr/siopechat-backend.git
cd siopechat-backend
uv sync
uv run python run_tests.py
```

</details>

---

## Быстрый старт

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

> Полный обзор сервисов (`accounts`, `chats`, `messages`, `audio`, `projects`, `downloads`, `search`, `tags`, `settings`, `updater`) см. в [Руководстве по архитектуре][docs] и [Справочнике async API `SiopeBackend`][api-docs].

---

## Архитектура ядра

- **Чистый `asyncio` без потоковых мостов:** Построен напрямую поверх фасадов `AsyncWebAIProvider` из `webai-provider>=2.3.0,<3` без дублирования single-flight, пауз при rate-limit, ограничений аудио или политик HTTP-загрузок.
- **Выделенный однопоточный `AsyncSQLite`:** Выполняет SQLite в одном выделенном рабочем потоке (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`) с межпроцессной координацией блокировок, не блокируя цикл событий и сохраняя целостность общих каталогов данных.
- **Строгие границы L1-памяти:** Неактивные чаты не удерживаются в ОЗУ (`BoundedLRUCache` + явный `backend.chats.evict(chat_id)`), а крупные встроенные артефакты атомарно сбрасываются на диск в `data/artifacts/`.
- **Точечная координация `flow*`:** Использует `flowevent` (`AsyncEventBus`), `flowcoord` (`AsyncLatestTaskCoordinator`, `AsyncKeyedConcurrencyLimiter`, `AsyncTaskScope`) и `flowpipeline` (`AsyncPipeline`).
- **Загрузки и терминальный предпросмотр:** Переиспользует `chat.download(artifact)` для удалённых файлов и атомарную запись на диск для встроенных артефактов, а также безопасный UTF-8/бинарный `read_preview()` для кода, JSON, Markdown и текстовых файлов.
- **Распознавание речи без привязки к оборудованию (`backend.audio`):** Предоставляет `transcribe()`, `transcribe_stream()` и управляемые сессии `ManagedAudioSession` без зависимостей от микрофона, сохраняя библиотеку чисто асинхронной и кроссплатформенной.
- **Проверка обновлений с учётом установки:** Определяет способ установки (`SIOPECHAT_INSTALL_METHOD` или эвристики среды) и предоставляет неблокирующую проверку версий на PyPI для клиентских приложений.

---

## Разработка

```sh
uv lock --check
ruff check .
ruff format --check .
python run_tests.py
python -m build --sdist --wheel
twine check --strict dist/*
```

---

## Зависимости

SiopeChat Backend построен на чёткой многослойной архитектуре:

- **[WebAI Provider][webai-provider]** — Независимые асинхронные Python-клиенты для веб-сессий ChatGPT, Gemini, Claude и Grok, потоки, инструменты, вход по cookie/CDP и SSRF-безопасные загрузки
- **Семейство Flow** — [FlowCoord][flowcoord-repo] *(координация последних задач, лимиты конкурентности по ключам и области задач)*, [FlowEvent][flowevent-repo] *(асинхронная шина событий между сервисами ядра и интерфейсами)* и [FlowPipeline][flowpipeline-repo] *(поэтапные асинхронные конвейеры подготовки сообщений)*
- **[orjson][orjson-repo]** — Быстрая JSON-сериализация для столбцов SQLite и конфигурации
- **[platformdirs][platformdirs-repo]** — Кроссплатформенные каталоги конфигурации, данных, кеша и среды выполнения

Распространяется по лицензии GPL-3.0-only. Подробнее см. [LICENSE][license] и [COPYRIGHT][copyright].

[ci-shield]: https://img.shields.io/github/actions/workflow/status/TahsinCr/siopechat-backend/ci.yml?branch=main&event=push&label=CI&style=for-the-badge&logo=github&logoColor=white
[pypi-shield]: https://img.shields.io/pypi/v/siopechat-backend?label=PyPI&style=for-the-badge&logo=pypi&logoColor=white
[python-shield]: https://img.shields.io/badge/Python-3.10%2B-3776AB.svg?style=for-the-badge&logo=python&logoColor=white
[license-shield]: https://img.shields.io/badge/license-GPL--3.0--only-blue.svg?style=for-the-badge
[sponsor-shield]: https://img.shields.io/badge/Sponsor-EA4AAA?style=for-the-badge&logo=githubsponsors&logoColor=white
[sponsor-url]: https://github.com/sponsors/TahsinCr
[ci-url]: https://github.com/TahsinCr/siopechat-backend/actions/workflows/ci.yml
[pypi-url]: https://pypi.org/project/siopechat-backend/
[python-url]: https://www.python.org/downloads/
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
[flowevent-repo]: https://github.com/TahsinCr/python-flowevent
[flowcoord-repo]: https://github.com/TahsinCr/python-flowcoord
[flowpipeline-repo]: https://github.com/TahsinCr/python-flowpipeline
[orjson-repo]: https://github.com/ijl/orjson
[platformdirs-repo]: https://github.com/tox-dev/platformdirs
[features]: #ключевые-возможности
[ecosystem]: #экосистема-siopechat
[install]: #установка
[quickstart]: #быстрый-старт
[architecture]: #архитектура-ядра
[development]: #разработка
[dependencies]: #зависимости
