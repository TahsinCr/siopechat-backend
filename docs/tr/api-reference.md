# API ve Protokol Referansı (Türkçe)

## Tel Protokolü (`siopechat-protocol`)

Unix Domain Socket (`0600`) veya Windows Named Pipe (`\\.\pipe\siopechat-daemon-<sha256[:16]>`) üzerindeki her çerçeve 5 baytlı little-endian başlık kullanır:

| Alan | Boyut | Açıklama |
| --- | --- | --- |
| `length` | 4 bayt (`u32 LE`) | `1 + len(payload)` (`MAX_FRAME_LEN = 16 MiB`) |
| `kind` | 1 bayt | `0x01` = UTF-8 JSON kontrol/akış çerçevesi, `0x02` = ikili PCM16 ses çerçevesi (`u32 stream_id` + ham PCM baytları) |

### Handshake

İstemciler `ClientHello` (`protocol_version`, `min_protocol_version`, `max_protocol_version`, `client_name`, `client_version`, isteğe bağlı `candidate_daemon_version` / `candidate_daemon_path`) gönderir. Daemon `ServerHello` (PID, durum, yetenekler, güncelleme bildirimi) veya `HelloError` ile yanıt verir.

## Servis Yüzeyi

Hem `SiopeClient` (Rust) hem `SiopeBackend` (Python `asyncio`) aynı RPC yüzeyini sunar:

- `accounts` — listeleme, doğrulama, çerez aktarımı (`client_req_id` idempotent), silme
- `models` — `temporary` ve `project_only` bağlam filtreli model katalogları
- `chats` — oluşturma, listeleme, yeniden adlandırma, silme, dallanma, taşıma, pencereli mesaj okuma
- `messages` — canlı akış gönderme/düzenleme/yeniden deneme (FIFO sıralı, boş `OutputEnd`/`ThinkingEnd` metin koruma), akış iptali
- `audio` — limitler, dosya transkripsiyonu, ikili `0x02` PCM16 canlı dikte
- `projects` — listeleme, oluşturma, yeniden adlandırma, talimatlar, ekler, `project_only`
- `downloads` — indirme listesi, sınırlı UTF-8 güvenli `read_preview()`
- `search` — Türkçe Unicode büyük/küçük harf katlama destekli arama
- `tags` — sohbet etiketleri
- `schedules` — misfire politikalarıyla sıfır polling `croner` zamanlayıcı
- `settings` — `daemon_start_on_boot` dâhil ayarlar
- `updater` — pasif günlük güncelleme kontrolü (binary indirmez, yalnızca bildirir)

## CLI Alt Komutları (`siopechat-daemon`)

- `siopechat-daemon --root <dizin> [--mock]` — tekil yerel daemon’ı başlat
- `siopechat-daemon auth-extract <sağlayıcı> [seçenekler]` — tek seferlik yerel tarayıcı çerezi çıkarımı
