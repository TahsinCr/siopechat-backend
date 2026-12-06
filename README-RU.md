[![CI][ci-shield]][ci-url]
[![PyPI][pypi-shield]][pypi-url]
[![Python 3.10+][python-shield]][python-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

[English][readme-en] | [Türkçe][readme-tr] | **Русский**

# SiopeChat Backend

[Репозиторий][repository] · [История изменений][changelog] · [Последний релиз][releases] · [SiopeChat][siopechat] · [Лицензия GPL-3.0][license]

Полностью асинхронное (`asyncio`) ядро приложения для [SiopeChat][siopechat], выделенное в самостоятельную библиотеку на базе [WebAI Provider][webai-provider] (`>=2.2.0,<3`). Предоставляет встраиваемый независимый от интерфейса слой для управления аккаунтами, хранения истории в SQLite (`WAL`), строго ограниченного L1-кэша активных чатов, потоковых ответов с инструментами и Deep Research, проектов, загрузок, предпросмотра текстовых/кодовых файлов в терминале и определения способа установки для обновлений.

> [Документация на английском языке][docs] описывает архитектуру и справочник асинхронного API `SiopeBackend`.

> **Примечание:** Веб-протоколы провайдеров могут меняться без предупреждения. Проект независимый и не связан с OpenAI, Anthropic, Google или xAI.

## Установка

Требуется Python 3.10 или новее.

```bash
pip install siopechat-backend
```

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
            chat.id, "Кратко опиши ключевые изменения Python 3.14.", tool=WebSearchTool()
        ):
            if update.kind == "text_delta":
                print(update.delta, end="", flush=True)
            elif update.kind == "completed" and update.message is not None:
                print("\nИсточники:", len(update.message.sources))


asyncio.run(main())
```

## Основная архитектура

- **Чистый `asyncio` без потоковых мостов:** Работает напрямую через `AsyncWebAIProvider` из `webaiprovider>=2.2.0,<3`, не дублируя логику single-flight, rate-limit и HTTP-загрузок провайдера.
- **Выделенный однопоточный `AsyncSQLite`:** Выполняет операции SQLite в одном выделенном рабочем потоке (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`), не блокируя цикл событий.
- **Строгие ограничения L1-памяти:** Неактивные чаты не хранятся в RAM (`BoundedLRUCache` + явный `backend.chats.evict(chat_id)`), а крупные встроенные артефакты атомарно сохраняются на диск в `data/artifacts/`.
- **Точечная координация `flow*`:** Использует `flowevent` (`AsyncEventBus`), `flowcoord` (`AsyncLatestTaskCoordinator`, `AsyncKeyedConcurrencyLimiter`, `AsyncTaskScope`) и `flowpipeline` (`AsyncPipeline`).
- **Загрузки и предпросмотр в терминале:** Использует `chat.download(artifact)` для удалённых файлов и атомарную запись на диск для встроенных артефактов, а также безопасный `read_preview()` для кода, JSON, Markdown и текста.
- **Без привязки к UI:** Не содержит зависимостей от `textual`, `prompt_toolkit`, `rich` или HTTP-сервера — подходит для [SiopeChat][siopechat] (TUI/CLI) и будущих десктопных клиентов.

## Разработка

```bash
uv lock --check
ruff check .
ruff format --check .
python run_tests.py
python -m build --sdist --wheel
twine check --strict dist/*
```

## Зависимости

- [WebAI Provider][webai-provider] — Асинхронные клиенты веб-сеансов, потоки, инструменты и защищённые загрузки
- [FlowEvent][flowevent-repo] — Асинхронная шина событий между бэкендом и интерфейсом
- [FlowCoord][flowcoord-repo] — Координация последних задач, ограничение конкурентности по ключам и области задач
- [FlowPipeline][flowpipeline-repo] — Конвейеры асинхронной подготовки сообщений
- [orjson][orjson-repo] — Быстрая сериализация JSON для SQLite и конфигурации
- [platformdirs][platformdirs-repo] — Стандартные системные каталоги настроек, данных и кэша

Лицензия GPL-3.0-only. Подробности см. в [LICENSE][license] и [COPYRIGHT][copyright].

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
