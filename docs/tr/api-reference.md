# API ve Protokol Referansı

## Tel Protokolü (`siopechat-protocol`)

Unix Domain Socket (`0600`) veya Windows Named Pipe (`\\.\pipe\siopechat-daemon-<sha256[:16]>`) üzerindeki her mesaj 5 baytlı little-endian başlık kullanır:

| Alan | Boyut | Açıklama |
| --- | --- | --- |
| `length` | 4 bayt (`u32 LE`) | `1 + len(payload)` (`MAX_FRAME_LEN = 16 MiB`) |
| `kind` | 1 bayt | `0x01` = UTF-8 JSON kontrol/akış çerçevesi, `0x02` = ikili PCM16 ses çerçevesi (`u32 LE stream_id` + ham PCM baytları) |

### Handshake

1. İstemci `ClientHello` gönderir:
   - `protocol_version`, `min_protocol_version`, `max_protocol_version`
   - `client_name`, `client_version`
   - İsteğe bağlı `candidate_daemon_version` ve `candidate_daemon_path` (ileri yönlü güncelleme ipucu)
2. Daemon yanıt verir:
   - `ServerHello`: `protocol_version`, `daemon_version`, `daemon_pid`, `state`, `capabilities`, isteğe bağlı `update_notice`, `active_clients`, `active_jobs`
   - Veya `HelloError`: `client_upgrade_required` / `daemon_incompatible`

### Akış Sıralama Garantisi

Hem mesaj akışında (`messages.send`) hem canlı ses diktesinde (`audio.session_start`) daemon, akış yönlendirme görevini başlatmadan **önce** FIFO hattına `ServerFrame::Response(stream_id)` yazar. Rust (`siopechat-client`) ve Python (`bindings/python/siopechat_backend/_transport.py`) istemcileri ayrıca erken gelen kareleri (`early_streams` / `early_audio`) atomik olarak tamponlayarak kesin FIFO teslimatını garanti eder.

## Hata Kodları

| Kod | Anlamı |
| --- | --- |
| `protocol_error` | Geçersiz çerçeve uzunluğu, bozuk JSON veya beklenmeyen çerçeve türü |
| `client_upgrade_required` | Çalışan daemon istemcinin desteklediğinden daha yeni bir protokol konuşuyor |
| `daemon_incompatible` | Çalışan daemon istemcinin desteklediği en düşük protokolün altında |
| `daemon_unavailable` | `siopechat-daemon` başlatılamadı veya bağlantı kurulamadı |
| `not_found` | İstenen hesap, sohbet, proje, zamanlayıcı veya ses oturumu bulunamadı |
| `validation_error` | Eksik/geçersiz RPC parametresi veya aşırı büyük çerçeve |
| `unsupported_feature` | İstenen işlem bu platform veya sağlayıcıda desteklenmiyor |
| `audio_error` | Ses oturumu kapandı veya sağlayıcı transkripsiyon hatası |

## RPC Servis Yüzeyi

Aşağıdaki gruplar daemon RPC yüzeyidir. Python ve Rust SDK’larının sunduğu yardımcı metotlar farklılık gösterir.

| Servis | İşlemler |
| --- | --- |
| `accounts` | `list`, `verify`, `import_cookies` (`client_req_id` idempotent), `remove` |
| `models` | İsteğe bağlı `temporary` ve `project_only` bağlam filtreleriyle `list` / `refresh` |
| `chats` | `create`, `list`, `rename`, `delete`, `branch`, `move`, `get_messages` (pencereli), `get_summary` |
| `messages` | `send` / düzenleme / yeniden deneme akışı (`StreamChunk`), `subscribe` (`last_seq` devamı), `cancel_stream` |
| `audio` | `limits`, `transcribe_file`, ikili `0x02` PCM16 canlı oturum (`start` / `push` / `finish` / `cancel`) |
| `projects` | `list`, `create`, `rename`, `instructions`, `attachments`, `memory_scope` (`project_only`) |
| `downloads` | `list`, sınırlı UTF-8 güvenli `read_preview()` |
| `search` | Türkçe Unicode büyük/küçük harf katlama destekli çapraz arama |
| `tags` | Etiket listeleme, ekleme ve kaldırma |
| `schedules` | `skip` / `run_once` misfire politikalarıyla sıfır polling `croner` CRUD (`create`, `list`, `update`, `delete`) |
| `settings` | `daemon_start_on_boot` dâhil `load` / `save` |
| `updater` | Çevrimdışı kurulum yöntemi yardımcısı (uzak güncelleme kontrolleri istemcilere aittir) |

## Hızlı Örnekler

### Python (`asyncio`)

```python
import asyncio

from siopechat_backend import SiopeBackend


async def main() -> None:
    async with SiopeBackend.open() as backend:
        accounts = await backend.accounts.list()
        chat = await backend.chats.create(accounts[0].key, title="Demo", temporary=True)

        async for upd in backend.messages.send(chat.id, "Merhaba!"):
            if upd.kind == "text_delta":
                print(upd.delta, end="", flush=True)

        # Sıfır base64 ikili 0x02 PCM16 dikte:
        sess = await backend.audio.session(accounts[0].key, sample_rate_hz=16000, channels=1)
        await sess.send(pcm_bytes)
        await sess.finish()
        async for aev in sess.events():
            if aev.is_final:
                print("\nTranskript:", aev.text)


asyncio.run(main())
```

### Rust (`siopechat-client`)

```rust
use siopechat_client::{ConnectOptions, SiopeClient};

let client = SiopeClient::connect(ConnectOptions::default()).await?;
let hits = client.search("istanbul").await?;
```

## CLI Alt Komutları (`siopechat-daemon`)

- `siopechat-daemon --root <dizin> [--mock]` — tekil yerel daemon’ı başlatır veya ona bağlanır (`--mock` deterministik sahte sağlayıcılarla çevrimdışı çalışır).
- `siopechat-daemon auth-extract <sağlayıcı> [seçenekler]` — uzak sunucu içe aktarma akışları için yerel tarayıcıdan tek seferlik JSON çerez çıktısı üretir.

## Eşitleme ve olay teslimi

`sync.account` ve `sync.all` sonuçlarında `errors` alanı başarısız servis adlarını hata kodlarıyla eşler. Tümü başarısız olursa `sync.account` RPC hatası döndürür. Python SDK her olay abonesi için 256 öğelik ayrı kuyruk kullanır. Kuyruk dolduğunda en eski öğe düşer. Akışta `last_seq` saklanan aralığın gerisindeyse geçmişi yeniden okuyun.
