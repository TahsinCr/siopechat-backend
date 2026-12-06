[![CI][ci-shield]][ci-url]
[![PyPI][pypi-shield]][pypi-url]
[![Python 3.10+][python-shield]][python-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

[English][readme-en] | **Türkçe** | [Русский][readme-ru]

# SiopeChat Backend

[Depo][repository] · [Değişiklik Günlüğü][changelog] · [Son Sürüm][releases] · [SiopeChat][siopechat] · [GPL-3.0 Lisansı][license]

[SiopeChat][siopechat] için [WebAI Provider][webai-provider] (`>=2.2.0,<3`) üzerine sıfırdan yazılmış, tamamen asenkron (`asyncio`) bağımsız uygulama çekirdeği. Hesap yönetimi, tek-yazıcılı SQLite `WAL` kalıcılığı, sıkı sınırlı L1 sohbet belleği, araç (`Tool`) ve Deep Research destekli akışlar, proje ekleri, dosya indirme/terminal önizleme ve kurulum kaynağına duyarlı güncelleme kontrolü sunar.

> [Türkçe belgeler][docs] mimariyi ve `SiopeBackend` asenkron API başvuru referansını içerir.

> **Not:** Sağlayıcıların web protokolleri önceden haber verilmeksizin değişebilir. Bu proje bağımsızdır; OpenAI, Anthropic, Google veya xAI ile resmi bir bağlantısı yoktur.

## Kurulum

Python 3.10 veya üzeri gerekir.

```bash
pip install siopechat-backend
```

## Hızlı Başlangıç

```python
import asyncio

from webaiprovider import WebAIProviderType, WebSearchTool
from siopechat_backend import SiopeBackend


async def main() -> None:
    async with SiopeBackend.open() as backend:
        account = await backend.accounts.add_from_browser(
            WebAIProviderType.CHATGPT, label="kisisel"
        )
        chat = await backend.chats.create(account.key, title="Hızlı başlangıç", temporary=True)

        async for update in backend.messages.send(
            chat.id, "Python 3.14 yeniliklerini özetle.", tool=WebSearchTool()
        ):
            if update.kind == "text_delta":
                print(update.delta, end="", flush=True)
            elif update.kind == "completed" and update.message is not None:
                print("\nKaynaklar:", len(update.message.sources))


asyncio.run(main())
```

## Temel Mimari

- **Thread köprüsüz saf `asyncio`:** Doğrudan `webaiprovider>=2.2.0,<3` içindeki `AsyncWebAIProvider` sınıflarını kullanır; sağlayıcının kendi single-flight, rate-limit soğutma veya HTTP indirme katmanlarını tekrarlamaz.
- **Adanmış Tek-Yazıcılı `AsyncSQLite`:** SQLite işlemlerini tek adanmış worker thread üzerinde (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`) çalıştırarak event loop'un bloklanmasını önler.
- **Sıkı L1 Bellek Sınırı:** Aktif olmayan sohbetler RAM'de tutulmaz (`BoundedLRUCache` + açık `backend.chats.evict(chat_id)`), büyük inline artifact'lar `data/artifacts/` altına diske yazılır.
- **Hedefli `flow*` Koordinasyonu:** `flowevent` (`AsyncEventBus`), `flowcoord` (`AsyncLatestTaskCoordinator`, `AsyncKeyedConcurrencyLimiter`, `AsyncTaskScope`) ve `flowpipeline` (`AsyncPipeline`) kullanır.
- **İndirme ve Terminal Önizleme:** Uzak dosyalar için `chat.download(artifact)` motorunu kullanır; kod, JSON, Markdown ve metin dosyaları için güvenli `read_preview()` sunar.
- **Sıfır Arayüz Bağımlılığı:** İçinde `textual`, `prompt_toolkit`, `rich` veya HTTP sunucu kodu yoktur; hem [SiopeChat][siopechat] (TUI/CLI) hem ilerideki masaüstü uygulamaları doğrudan gömebilir.

## Geliştirme

```bash
uv lock --check
ruff check .
ruff format --check .
python run_tests.py
python -m build --sdist --wheel
twine check --strict dist/*
```

## Bağımlılıklar

- [WebAI Provider][webai-provider] — Asenkron web oturumu istemcileri, akış, araçlar ve SSRF-güvenli indirmeler
- [FlowEvent][flowevent-repo] — Arka uç servisleri ile ön yüzler arasında asenkron olay veriyolu
- [FlowCoord][flowcoord-repo] — En son görev koordinasyonu, anahtar bazlı eşzamanlılık sınırı ve görev kapsamları
- [FlowPipeline][flowpipeline-repo] — Aşamalı asenkron mesaj hazırlık boru hatları
- [orjson][orjson-repo] — SQLite sütunları ve yapılandırma için hızlı JSON serileştirme
- [platformdirs][platformdirs-repo] — İşletim sistemine uygun ayar, veri, önbellek ve çalışma dizinleri

GPL-3.0-only ile lisanslanmıştır. Ayrıntılar için [LICENSE][license] ve [COPYRIGHT][copyright] dosyalarına bakın.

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
[readme-ru]: README-RU.md
[docs]: docs/tr/README.md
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
