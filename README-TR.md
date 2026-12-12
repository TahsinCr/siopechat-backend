[![CI][ci-shield]][ci-url]
[![PyPI][pypi-shield]][pypi-url]
[![Python 3.10+][python-shield]][python-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

[English][readme-en] | **Türkçe** | [Русский][readme-ru]

# SiopeChat Backend

[Depo][repository] · [Değişiklikler][changelog] · [Son sürüm][releases] · [SiopeChat][siopechat] · [SiopeChat MCP][siopechat-mcp] · [Dokümantasyon][docs] · [GPL-3.0 Lisansı][license]

**ChatGPT, Gemini, Claude ve Grok web oturumları için saf `asyncio`, arayüzden bağımsız Python çekirdek kütüphanesi.**

[SiopeChat][siopechat]’ten ayrıştırılarak [WebAI Provider][webai-provider] (`>=2.3.0,<3`) üzerine kurulmuş bağımsız ve gömülebilir uygulama çekirdeğidir. Ortak SQLite `WAL` arşivi, sınırlı L1 bellek yönetimi, çoklu hesap kimlik doğrulaması, araçlar, Deep Research ve konuşmadan metne (STT) destekli canlı akış ile süreçler arası depolama eşgüdümü üzerinde kendi terminal istemcinizi, MCP sunucunuzu, masaüstü uygulamanızı veya otomasyon akışlarınızı geliştirin.

> **Kapsam notu:** SiopeChat Backend, web sohbet oturumları için bağımsız bir kütüphanedir. [WebAI Provider][webai-provider] aracılığıyla mevcut tarayıcı oturumlarınızı kullanır; **resmî geliştirici API anahtarı gerektirmez**. Kullanılabilen modeller, özellikler ve kullanım sınırları ilgili web AI aboneliğinize ve hesap düzeyinize göre değişiklik gösterir. Sağlayıcı web protokolleri önceden haber verilmeksizin değişebilir; bu proje OpenAI, Anthropic, Google veya xAI ile ilişkili değildir.

[Öne Çıkan Özellikler][features] · [SiopeChat Ailesi][ecosystem] · [Kurulum][install] · [Hızlı Başlangıç][quickstart] · [Çekirdek Mimari][architecture] · [Geliştirme][development] · [Bağımlılıklar][dependencies]

---

## Öne Çıkan Özellikler

### Saf `asyncio` ve Sıfır Arayüz Bağımlılığı

İş parçacığı köprüleri kurmadan ve sağlayıcı politikalarını tekrarlamadan doğrudan `AsyncWebAIProvider` cephesi üzerine kuruludur. İçinde `textual`, `prompt_toolkit`, `rich` veya HTTP sunucu kodu bulunmaz — [SiopeChat][siopechat], [SiopeChat MCP][siopechat-mcp], özel botlar ve masaüstü istemciler için aynı ölçüde hazırdır.

### Sınırsız Çoklu Hesap ve Kaynak Takipli Kimlik Doğrulama

ChatGPT, Gemini, Claude ve Grok genelinde (aynı sağlayıcıdan birden fazla hesap dâhil) dilediğiniz kadar hesabı yönetin. İşletim sistemi tarayıcısından otomatik çerez aktarımı (`add_from_browser()`), Windows `v20` / App-Bound şifrelemesi için geçici profille etkileşimli CDP girişi (`auth_with_login()`), manuel JSON çerezleri, oturum parmak izi tekilleştirmesi ve `verify()` ile otomatik oturum yenileme desteklenir.

### Yerel Öncelikli SQLite `WAL` ve Çoklu Süreç Eşgüdümü

SQLite işlemlerini tek bir adanmış yazıcı iş parçacığında (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`) çalıştırır; böylece veritabanı G/Ç’si çağıran olay döngüsünü asla bloklamaz. Süreçler arası dosya kilitlemesi sayesinde birden fazla [SiopeChat][siopechat] ve [SiopeChat MCP][siopechat-mcp] süreci `~/.siopechat/data/siopechat.sqlite3` dosyasını güvenle paylaşır.

### Canlı Akış, Deep Research, Projeler ve Güvenli Önizleme

Web araması, görsel üretimi ve Deep Research yaşam döngüsü kontrolleriyle asenkron yanıt akışı yürütün; birleşik proje talimatlarını ve ek dosyalarını yönetin; SQLite pencereli geçmiş okumaları (`get_messages()`) ve çoklu kapsam aramaları yapın; SSRF-güvenli atomik indirmeler ve UTF-8 güvenli sınırlı dosya önizlemeleri (`read_preview()`) kullanın.

---

## SiopeChat Ailesi

SiopeChat Backend, aynı yerel veritabanını, tarayıcı oturumlarını ve proje yapısını kullanan modüler ekosistemin ortak çekirdeğidir:

| Bileşen | Rolü | Ne Zaman Kullanılır? |
| --- | --- | --- |
| **[SiopeChat][siopechat]** | Bölünmüş panelli Textual terminal çalışma alanı | Günlük çoklu model sohbeti, karşılaştırma, proje yönetimi ve araştırma için |
| **[SiopeChat Backend][repository]** *(bu depo)* | UI’dan bağımsız, saf `asyncio` Python çekirdek kütüphanesi | Kendi arayüzünü, otomasyonunu veya botunu SiopeChat altyapısıyla geliştirmek için |
| **[SiopeChat MCP][siopechat-mcp]** | Standart, token-verimli Model Context Protocol (MCP) sunucusu | Antigravity, Claude Code, Cursor, Codex veya Gemini CLI gibi kodlama ajanlarına yerel SiopeChat hesaplarınızı, sohbet geçmişinizi, projelerinizi ve Deep Research akışlarınızı bağlamak için |

Üç bileşen de ortak `siopechat.sqlite3` deposunu ve oturum yapılandırmasını kullanır; hesaplar, sohbetler ve projeler tüm arayüzler arasında kesintisiz biçimde eşzamanlı kalır.

---

## Kurulum

**Python 3.10+** gerekir.

### PyPI (`uv` veya `pip`) — Linux / macOS / Windows

```sh
# uv ile:
uv add siopechat-backend

# veya pip ile:
python -m pip install -U siopechat-backend
```

<details>
<summary><strong>Kaynak koddan kurulum</strong></summary>

```sh
git clone https://github.com/TahsinCr/siopechat-backend.git
cd siopechat-backend
uv sync
uv run python run_tests.py
```

</details>

---

## Hızlı Başlangıç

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

> Tüm servis yüzeyi (`accounts`, `chats`, `messages`, `audio`, `projects`, `downloads`, `search`, `tags`, `settings`, `updater`) için [Mimari Rehberi][docs] ve [`SiopeBackend` Asenkron API Başvurusu][api-docs] belgelerine bakın.

---

## Çekirdek Mimari

- **İş parçacığı köprüsüz saf `asyncio`:** Sağlayıcı tekil-istek (single-flight), hız sınırı bekleme, ses sınırları veya HTTP indirme politikalarını tekrarlamadan doğrudan `webai-provider>=2.3.0,<3` içindeki `AsyncWebAIProvider` cepheleri üzerine kuruludur.
- **Adanmış Tek-Yazıcı `AsyncSQLite`:** SQLite’ı tek bir adanmış iş parçacığında (`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-8000`, `orjson`) ve süreçler arası kilit eşgüdümüyle çalıştırarak olay döngüsünü bloklamadan paylaşımlı veri dizinlerinde tutarlılık sağlar.
- **Sıkı L1 Bellek Sınırları:** Etkin olmayan sohbetler RAM’de tutulmaz (`BoundedLRUCache` + açık `backend.chats.evict(chat_id)`); büyük satır içi artifact’lar `data/artifacts/` altına atomik olarak diske aktarılır.
- **Odaklı `flow*` Eşgüdümü:** `flowevent` (`AsyncEventBus`), `flowcoord` (`AsyncLatestTaskCoordinator`, `AsyncKeyedConcurrencyLimiter`, `AsyncTaskScope`) ve `flowpipeline` (`AsyncPipeline`) bileşenlerini kullanır.
- **İndirmeler ve Terminal Önizleme:** Uzak dosyalar için `chat.download(artifact)`, satır içi artifact’lar için atomik disk yazımı ve kod, JSON, Markdown ile metin dosyaları için güvenli UTF-8/ikili `read_preview()` sunar.
- **Donanımsız Konuşmadan Metne (`backend.audio`):** Mikrofon/ses sürücüsü bağımlılığı olmadan `transcribe()`, `transcribe_stream()` ve yaşam döngüsü yönetilen `ManagedAudioSession` oturumları sunarak kütüphaneyi saf `asyncio` ve işletim sisteminden bağımsız tutar.
- **Kurulum Duyarlı Güncelleme Kontrolü:** Kurulum yöntemini (`SIOPECHAT_INSTALL_METHOD` veya çalışma zamanı sezgileri) algılar ve üst uygulamalar için bloklamayan PyPI sürüm kontrolü sağlar.

---

## Geliştirme

```sh
uv lock --check
ruff check .
ruff format --check .
python run_tests.py
python -m build --sdist --wheel
twine check --strict dist/*
```

---

## Bağımlılıklar

SiopeChat Backend katmanlı bir mimariyle geliştirilmiştir:

- **[WebAI Provider][webai-provider]** — ChatGPT, Gemini, Claude ve Grok web oturumları için bağımsız asenkron Python istemcileri, akış, araçlar, tarayıcı çerez/CDP kimlik doğrulaması ve SSRF-güvenli indirmeler
- **Flow Ailesi** — [FlowCoord][flowcoord-repo] *(son-görev eşgüdümü, anahtarlı eşzamanlılık sınırları ve görev kapsamları)*, [FlowEvent][flowevent-repo] *(çekirdek servisleri ile arayüzler arası asenkron olay veriyolu)* ve [FlowPipeline][flowpipeline-repo] *(aşamalı asenkron mesaj hazırlama boru hatları)*
- **[orjson][orjson-repo]** — SQLite sütunları ve yapılandırma için yüksek hızlı JSON serileştirme
- **[platformdirs][platformdirs-repo]** — Platformlar arası uygulama yapılandırma, veri, önbellek ve çalışma zamanı dizinleri

GPL-3.0-only lisansı altında yayımlanmıştır. Ayrıntılar için [LICENSE][license] ve [COPYRIGHT][copyright] dosyalarına bakın.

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
[api-docs]: docs/tr/api-reference.md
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
[features]: #öne-çıkan-özellikler
[ecosystem]: #siopechat-ailesi
[install]: #kurulum
[quickstart]: #hızlı-başlangıç
[architecture]: #çekirdek-mimari
[development]: #geliştirme
[dependencies]: #bağımlılıklar
