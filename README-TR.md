[![CI][ci-shield]][ci-url]
[![Rust 2021][rust-shield]][rust-url]
[![Python 3.10+][python-shield]][python-url]
[![Cargo][cargo-shield]][cargo-url]
[![PyPI][pypi-shield]][pypi-url]
[![GPL-3.0-only][license-shield]][license]
[![Sponsor][sponsor-shield]][sponsor-url]

[English][readme-en] | **Türkçe** | [Русский][readme-ru]

# SiopeChat Backend

[Depo][repository] · [Değişiklikler][changelog] · [Son sürüm][releases] · [SiopeChat][siopechat] · [SiopeChat MCP][siopechat-mcp] · [Dokümantasyon][docs] · [GPL-3.0 Lisansı][license]

**ChatGPT, Gemini, Claude ve Grok web oturumları için tekil yerel Rust daemon ve ince asenkron SDK’lar (Rust & Python).**

**v2.0.0** ile [WebAI Provider][webai-provider] (`v3`) üzerine sıfırdan hafif bir Rust workspace olarak yeniden inşa edildi. Her uygulamaya ayrı veritabanı ve sağlayıcı motoru gömmek yerine tek bir ortak `siopechat-daemon` süreci; depolamayı, şifreli kimlik bilgilerini, canlı akışı, ikili PCM16 ses diktesini ve sıfır polling zamanlayıcıyı [SiopeChat][siopechat], [SiopeChat MCP][siopechat-mcp] ve gelecekteki masaüstü, mobil, bridge ve sunucu istemcileri için eşgüdümler.

> **Kapsam notu:** SiopeChat Backend, web sohbet oturumları için bağımsız bir motordur. [WebAI Provider][webai-provider] aracılığıyla mevcut tarayıcı oturumlarınızı kullanır; **resmî geliştirici API anahtarı gerektirmez**. Kullanılabilen modeller, özellikler ve kullanım sınırları ilgili web AI aboneliğinize ve hesap düzeyinize göre değişiklik gösterir. Sağlayıcı web protokolleri önceden haber verilmeksizin değişebilir; bu proje OpenAI, Anthropic, Google veya xAI ile ilişkili değildir.
>
> **Gemini notu:** Google, Gemini'nin yeni web akışında bot kontrollerini sıkılaştırdığı ve bu backend arka planda gizli tarayıcı çalıştırmadığı / bu kontrolleri aşmaya çalışmadığı için oturmuş eski doğrudan web yöntemini kullanmaya devam eder. Geçici Gemini sohbetleri genelde hızlıdır; kayıtlı sohbetler ve devam mesajları zaman zaman tarayıcıdan daha yavaş dönebilir veya oturum yenileme (ör. `code=1097` sonrası) gerektirebilir.

[Öne Çıkan Özellikler][features] · [Workspace Crate’leri][crates] · [SiopeChat Ailesi][ecosystem] · [Kurulum][install] · [Hızlı Başlangıç][quickstart] · [Çekirdek Mimari][architecture] · [Geliştirme][development] · [Bağımlılıklar][dependencies]

---

## Öne Çıkan Özellikler

### Tekil Ortak Daemon ve Sıfır Tekrar

Tek bir `siopechat-daemon` süreci (`daemon.lock`, yalnızca sahibine açık Unix Domain Socket `0600` veya Windows Named Pipe) bağlı tüm CLI, TUI, MCP ve masaüstü istemcilere aynı anda hizmet verir. Birden fazla istemci SQLite kilitleriyle çakışmaz veya sağlayıcı oturumlarını çoğaltmaz.

### İnce Rust ve Sıfır Bağımlılıklı Python SDK’ları

- **Rust (`siopechat-client`):** Yalnızca `siopechat-protocol` bağımlılığı olan, atomik FIFO akış ve ses çerçevelemeli async soket SDK’sı.
- **Python (`siopechat-backend`):** `maturin` (`bindings = "bin"`) ile `siopechat-daemon` ikilisini paketleyen sıfır harici bağımlılıklı saf `asyncio` istemci; Python ortamında SQLite, `orjson` veya `webaiprovider` gerektirmez.

### Tek Yazıcılı SQLite Aktörü ve Şifreli Kimlik Bilgileri

`rusqlite`, adanmış tek yazıcılı bir aktörde çalışır (`v6`→`v7` migrasyonları, Türkçe Unicode büyük/küçük harf katlama); veritabanı G/Ç’si asenkron istemcileri asla bloklamaz. Oturum çerezleri ve gizli veriler ChaCha20-Poly1305 (`SecretBox`) ile şifrelenir ve broadcast olayları hassas alanlardan arındırılır.

### Canlı Akış, İkili Ses (`0x02`) ve Sıfır Polling Zamanlayıcı

Beş baytlık çerçeveli IPC (`0x01` JSON / `0x02` ham PCM16 ikili ses), base64 yükü olmadan metin akışı, araçlar, Deep Research ve anlık dikte taşır. Yerleşik `croner` zamanlayıcı bir sonraki işin tam zamanına kadar uyur (`sleep_until`) ve kaçırılan iş politikalarını destekler.

### Güvenli Yaşam Döngüsü ve İleri Yönlü Güncelleme

Varsayılan olarak `daemon_start_on_boot = false` ile başlar. Boşta bekleme süresinden sonra etkin zamanlayıcı varsa düşük bellekli `Sleep` moduna geçer (oturum ve SQLite bağlantılarını bırakır), yoksa temizce kapanır. İstemciler `ClientHello` içinde sürüm ipucu iletir; ileri yönlü doğrulanmış güncellemeyi yalnızca daemon yönetir.

---

## Workspace Crate’leri

| Crate / Paket | Yol | Rolü |
| --- | --- | --- |
| **`siopechat-protocol`** | `src/protocol` | Sıfır I/O tel protokolü, 5 baytlı `0x01`/`0x02` çerçeveleme, handshake, RPC hataları ve sanitize olaylar |
| **`siopechat-backend`** | `src/backend` | Saf Rust motor: SQLite aktörü, `SecretBox`, `webai-provider` köprüsü, birleşik `browser-auth`, akış ve zamanlayıcı |
| **`siopechat-daemon`** | `src/daemon` | Tekil yerel arka plan servisi, IPC yönlendirici, yaşam döngüsü, autostart, bildirimler ve `auth-extract` CLI |
| **`siopechat-client`** | `src/client` | Yalnızca `siopechat-protocol` bağımlılığı olan ince async Rust soket SDK’sı |
| **`siopechat-backend`** *(PyPI)* | `bindings/python` | `maturin` ile `siopechat-daemon` paketleyen sıfır bağımlılıklı ince Python `asyncio` SDK’sı |

---

## SiopeChat Ailesi

SiopeChat Backend, aynı yerel daemon’ı, şifreli oturum deposunu ve tel protokolünü kullanan modüler ekosistemin ortak çekirdeğidir:

| Bileşen | Rolü | Durum / Ne Zaman Kullanılır? |
| --- | --- | --- |
| **SiopeChat Desktop** | Yerel masaüstü uygulaması | *Gelecekte* — ortak daemon ile çalışan grafik arayüz |
| **SiopeChat Mobile** | Mobil uygulama (iOS / Android) | *Gelecekte* — isteğe bağlı sunucu eşitlemeli mobil istemci |
| **[SiopeChat][siopechat]** | Bölünmüş panelli Textual terminal çalışma alanı | Günlük çoklu model sohbeti, karşılaştırma, proje yönetimi ve araştırma için |
| **[SiopeChat MCP][siopechat-mcp]** | Standart, token verimli Model Context Protocol (MCP) sunucusu | Antigravity, Claude Code, Cursor, Codex veya Gemini CLI gibi kodlama ajanlarını yerel SiopeChat hesaplarınıza, geçmişinize, projelerinize ve Deep Research iş akışlarınıza doğrudan bağlamak için |
| **SiopeChat Bridge** | Dış mesajlaşma entegrasyonları (Telegram, Discord, `ntfy`) | *Gelecekte* — uzaktan sohbet ve zamanlanmış bildirim köprüsü |
| **SiopeChat Server** | Çok cihazlı sunucu sarmalayıcı (Docker / HTTP + WebSocket) | *Gelecekte* — güvenli uzak erişim ve cihazlar arası eşitleme |
| **[SiopeChat Backend][repository]** *(bu depo)* | Tekil Rust daemon + ince Rust & Python SDK’ları | Kendi arayüzünü, otomasyonunu veya botunu SiopeChat altyapısıyla geliştirmek için |

---

## Kurulum

### Python (`uv` veya `pip`) — Linux / macOS / Windows

**Python 3.10+** gerektirir.

```sh
# uv ile:
uv add siopechat-backend

# veya pip ile:
python -m pip install -U siopechat-backend
```

<details>
<summary><strong>Kaynaktan derleme (Rust ve yerel <code>webai-provider</code> deposu gerekir)</strong></summary>

Normal `uv` / `pip` kullanıcılarının bu adıma ihtiyacı **yoktur**. Crate’ler henüz crates.io üzerinde yayınlanmadığı için yalnızca kaynaktan derleyenlerin, `siopechat-backend` ile aynı üst dizinde `webapi-provider` adlı bir kopyaya ihtiyacı vardır:

```sh
git clone https://github.com/TahsinCr/webai-provider.git webapi-provider
git clone https://github.com/TahsinCr/siopechat-backend.git
cd siopechat-backend
cargo build --bin siopechat-daemon
cargo test --workspace
```

</details>

---

## Hızlı Başlangıç

### Python (`asyncio`)

```python
import asyncio

from siopechat_backend import SiopeBackend


async def main() -> None:
    async with SiopeBackend.open() as backend:
        accounts = await backend.accounts.list()
        chat = await backend.chats.create(accounts[0].key, title="Hızlı başlangıç", temporary=True)

        async for update in backend.messages.send(chat.id, "Python 3.14 yeniliklerini özetle."):
            if update.kind == "text_delta":
                print(update.delta, end="", flush=True)
            elif update.kind == "completed" and update.message is not None:
                print("\nTamamlandı:", len(update.message.text), "karakter")


asyncio.run(main())
```

> Tüm servis yüzeyi (`accounts`, `models`, `chats`, `messages`, `audio`, `projects`, `downloads`, `search`, `tags`, `schedules`, `settings`, `updater`) için [Mimari Rehber][docs] ve [API & Protokol Referansı][api-docs] belgelerine bakın.

---

## Çekirdek Mimari

- **Sıfır UI / CLI bağımlılığı:** İstemciler çerçeveli yerel IPC (`0x01` JSON / `0x02` ikili PCM16) üzerinden bağlanıp tiplenmiş olay ve akış güncellemeleri tüketir.
- **Adanmış `LocalSet` sağlayıcı izolasyonu:** `webai-provider`, `siopechat-backend` içinde sıfır `unsafe` ile oturum başına ayrı bir `current_thread` + `LocalSet` iş parçacığında çalışır.
- **Tek Yazıcılı SQLite Aktörü:** Tüm okuma/yazmalar `v6`→`v7` migrasyonları ve Türkçe Unicode büyük/küçük harf katlama desteğiyle tek aktörden geçer.
- **Birleşik `browser-auth` tasarımı:** Masaüstü (`linux`/`macos`/`windows`) ve mobil `WebViewHost` trait tek temiz arayüz altında toplanır.
- **Uzak moda hazır protokol:** Tek seferlik `siopechat-daemon auth-extract` ve `client_req_id` idempotency, gelecekteki `siopechat-server` ve `siopechat-bridge` katmanlarına hazırdır.

---

## Geliştirme

```sh
# Rust workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo build --bin siopechat-daemon
cargo test --workspace

# Python ince SDK
ruff check bindings/python tests/test_daemon_v2.py
ruff format --check bindings/python tests/test_daemon_v2.py
python -m unittest tests/test_daemon_v2.py -v
```

---

## Bağımlılıklar

- **[WebAI Provider][webai-provider]** — ChatGPT, Gemini, Claude ve Grok web oturumları, araçlar, ses transkripsiyonu ve tarayıcı çerez/CDP kimlik doğrulaması için yerel C99/C++20 çekirdek ve Rust bağlayıcıları
- **`tokio`**, **`rusqlite`**, **`chacha20poly1305`**, **`croner`**, **`serde` / `serde_json`** — Async çalışma zamanı, gömülü SQLite, kimlik doğrulamalı şifreleme, cron zamanlama ve serileştirme
- **`maturin`** — `siopechat-daemon` ikilisini sıfır bağımlılıklı Python SDK’sıyla birlikte paketler (`bindings = "bin"`)

**GPL-3.0-only** ile lisanslanmıştır. Bkz. [LICENSE][license] ve [COPYRIGHT][copyright].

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
[features]: #öne-çıkan-özellikler
[crates]: #workspace-crate’leri
[ecosystem]: #siopechat-ailesi
[install]: #kurulum
[quickstart]: #hızlı-başlangıç
[architecture]: #çekirdek-mimari
[development]: #geliştirme
[dependencies]: #bağımlılıklar
