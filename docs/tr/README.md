# SiopeChat Backend Dokümantasyonu

**SiopeChat Backend** v2.0.0, [WebAI Provider](https://github.com/TahsinCr/webai-provider) (`v3`) üzerine kurulu tekil yerel Rust daemon (`siopechat-daemon`) ile ince async Rust (`siopechat-client`) ve Python (`siopechat-backend`) SDK’larından oluşan mimaridir.

Eski süreç-içi Python motorunun yerini alarak [SiopeChat](https://github.com/TahsinCr/siopechat), [SiopeChat MCP](https://github.com/TahsinCr/siopechat-mcp) ve gelecekteki Desktop, Mobile, Bridge ve Server istemcilerinin **tek** şifreli arşivi, **tek** zamanlayıcıyı ve **tek** sağlayıcı havuzunu paylaşmasını sağlar.

## Dokümantasyon Haritası

- [Mimari ve Yaşam Döngüsü](./architecture.md) — tekil daemon tasarımı, `IdleGrace`→`Sleep`/`Exit` durum makinesi, ileri yönlü güncelleme, SQLite tek yazıcılı aktör, şifreleme ve sıfır polling zamanlayıcı.
- [API ve Protokol Referansı](./api-reference.md) — 5 baytlı çerçeveli IPC (`0x01` / `0x02`), handshake, hata kodları, 12 RPC servis grubu, sanitize olaylar, CLI alt komutları ve Rust/Python örnekleri.
- [Kök README](../../README-TR.md) — rozetler, crate tablosu, ekosistem özeti, kurulum ve hızlı başlangıç.
- [Değişiklik Günlüğü](../../CHANGELOG.md) — v2.0.0 ve v1.x sürüm geçmişi.
- [English Documentation](../en/README.md)

## Yüksek Düzey Mimari

```mermaid
flowchart LR
    TUI["SiopeChat (TUI)"] --> IPC["Yerel IPC (0x01 JSON / 0x02 PCM16)"]
    MCP["SiopeChat MCP"] --> IPC
    RUST["Rust Uygulaması (siopechat-client)"] --> IPC
    FUTURE["Desktop / Mobile / Bridge / Server (Gelecekte)"] -.-> IPC

    IPC --> DAEMON["siopechat-daemon (tekil süreç)"]
    DAEMON --> BACKEND["siopechat-backend (Rust motoru)"]
    BACKEND --> SQLITE["SQLite Aktörü (v6->v7, WAL)"]
    BACKEND --> CRYPTO["SecretBox (ChaCha20-Poly1305)"]
    BACKEND --> SCHED["Sıfır Polling croner Zamanlayıcı"]
    BACKEND --> WEBAI["WebAI Provider v3 (LocalSet worker)"]
```

## Workspace Crate’leri

| Crate / Paket | Konum | Sorumluluk |
| --- | --- | --- |
| `siopechat-protocol` | `src/protocol` | Sıfır I/O tel protokolü: çerçeveleme, handshake, RPC zarfları, hata kodları, tiplenmiş kayıtlar, sanitize olaylar |
| `siopechat-backend` | `src/backend` | Saf Rust motoru: SQLite aktörü, şifreleme, `webai-provider` köprüsü, birleşik `browser-auth`, akış ve zamanlayıcı |
| `siopechat-daemon` | `src/daemon` | Tekil servis: `daemon.lock`, UDS/Named Pipe yönlendirici, yaşam döngüsü, autostart, bildirimler, `auth-extract` CLI |
| `siopechat-client` | `src/client` | Yalnızca `siopechat-protocol`’a bağlı ince async Rust soket SDK’sı |
| `siopechat-backend` *(PyPI)* | `bindings/python` | `maturin` (`bindings = "bin"`) ile `siopechat-daemon` paketleyen sıfır bağımlılıklı ince Python `asyncio` SDK’sı |

## v1.x’ten v2.0.0’a Geçiş Özeti

| Alan | v1.x (Süreç-İçi Python) | v2.0.0 (Ortak Rust Daemon) |
| --- | --- | --- |
| Çalışma modeli | Her uygulamada gömülü Python motoru | Tek ortak `siopechat-daemon` süreci |
| Python bağımlılıkları | `webaiprovider`, `flow*`, `orjson`, `platformdirs` | **Sıfır** harici Python çalışma zamanı bağımlılığı |
| SQLite eşzamanlılığı | Süreç başına thread + dosya kilitleri | Daemon içinde tek yazıcılı Rust aktörü |
| Diskte kimlik bilgileri | OS dosya izinleri + JSON | ChaCha20-Poly1305 (`SecretBox`) + sanitize olaylar |
| Ses diktesi | base64/bytes ek yüklü Python çağrıları | Sıfır base64 ikili çerçeve `0x02` (ham PCM16) |
| Zamanlanmış görevler | Yok | Misfire politikalarıyla yerleşik sıfır polling `croner` zamanlayıcı |
| Veritabanı uyumluluğu | Şema v6 | Mevcut veriyi koruyan otomatik `v6`→`v7` migrasyonu |
