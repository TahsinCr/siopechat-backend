# Mimari ve Yaşam Döngüsü

Bu rehber, **SiopeChat Backend**’i birden fazla eşzamanlı istemci arasında hafif, yarış durumlarından arındırılmış ve güvenli tutan iç tasarım kararlarını açıklar.

## Tekil Süreç Garantisi

Her veri dizini için (varsayılan `~/.siopechat`) aynı anda yalnızca tek bir `siopechat-daemon` çalışır:

- SQLite açılmadan veya IPC uç noktası bağlanmadan önce `daemon.lock` üzerinde özel kilit alınır.
- Linux/macOS üzerinde yalnızca sahibine açık **Unix Domain Socket** (`daemon.sock`, izin `0600`), Windows üzerinde ise **Windows Named Pipe** (`\\.\pipe\siopechat-daemon-<sha256[:16]>`) dinlenir.
- Pipe adı `home_dir` UTF-8 metninin SHA-256 özetinin ilk 16 hex karakterinden üretilir; Rust (`src/backend/src/paths.rs`, `src/client/src/config.rs`) ve Python (`bindings/python/siopechat_backend/_transport.py`) tarafı birebir aynı adı üretir.

## Daemon Yaşam Döngüsü

```mermaid
stateDiagram-v2
    [*] --> Starting
    Starting --> Active: İstemci bağlandı
    Active --> IdleGrace: Son istemci ayrıldı
    IdleGrace --> Active: Yeni istemci bağlandı
    IdleGrace --> Sleep: Bekleme doldu ve etkin zamanlayıcı var
    IdleGrace --> Exit: Bekleme doldu ve zamanlayıcı yok
    Sleep --> Active: İstemci bağlandı veya zamanlayıcı uyandı
    Sleep --> Exit: Kapanış / güncelleme istendi
    Active --> Exit: Bekleyen güncelleme güvenli biçimde tamamlandı
```

- **Varsayılan başlangıç ayarı:** `daemon_start_on_boot = false`. Otomatik başlatma her zaman kullanıcının açık tercihine bağlıdır.
- **Uyku (`Sleep`) modu:** Canlı sağlayıcı oturumlarını, önbellekleri ve SQLite bağlantılarını bırakarak bir sonraki `croner` tetikleme zamanına kadar en düşük bellek tüketiminde bekler.
- **Güvenli boşaltma:** Uzun süren akışlar diğer istemciler tarafından aniden kesilmez.

## Daemon Kontrollü İleri Yönlü Güncelleme

İstemciler çalışan bir daemon’ı **asla** doğrudan sonlandırmaz, üzerine yazmaz veya yeniden başlatmaz:

1. Bağlantı anında istemci `ClientHello` içinde isteğe bağlı `candidate_daemon_version` ve `candidate_daemon_path` ipucu iletir.
2. Çalışan daemon uyumlu protokol aralığındaysa istemci beklemeden çalışmaya devam eder.
3. Daemon adayın yalnızca daha yeni bir sürüm olduğunu doğrular (ileri yönlü semver kontrolü) ve bekleyen güncelleme olarak kaydeder.
4. Boşta ve güvenli duruma geçtiğinde daemon yeni ikiliye geçer.
5. Pasif güncelleme kontrolleri günde en fazla bir kez yapılır ve **yalnızca bildirim üretir** (`update_notice` / `update.available`) — sessiz binary indirmesi yapılmaz.

## Depolama ve Şifreleme

### Tek Yazıcılı SQLite Aktörü (`src/backend/src/storage/`)

- Tüm veritabanı okuma ve yazma işlemleri tek bir adanmış aktör kanalından geçer (`rusqlite`, `WAL` modu).
- TUI, MCP ve betikler aynı anda çalışırken süreçler arası SQLite kilit çakışmalarını ortadan kaldırır.
- Veri kaybı olmadan otomatik `v6`→`v7` şema migrasyonu uygular.
- Çapraz sohbet aramalarında Unicode uyumlu **Türkçe büyük/küçük harf katlama** (`İ`/`i`, `I`/`ı`) desteği sunar.

### `SecretBox` ve Sanitize Olaylar

- Saklanan oturum çerezleri ve hassas değerler diskte **ChaCha20-Poly1305** (`SecretBox`) ile şifrelenir.
- Broadcast olayları daemon’dan çıkmadan önce `sanitize` aşamasından geçirilerek `cookie`, `cookies`, `token`, `secret`, `password` ve ham ses baytları gibi alanlar temizlenir.

## Sağlayıcı İzolasyonu (`LocalSet`)

Rust `webai-provider` async istemcisi ham C işaretçileri barındırdığı için `!Send`’dir. **SiopeChat Backend**, `unsafe impl Send` kullanmak yerine her `WebAiSession` örneğini adanmış tek iş parçacıklı `current_thread` + `tokio::task::LocalSet` çalışma zamanında izole eder:

- Geri kalan async motorla yalnızca tiplenmiş `mpsc` ve `oneshot` kanalları üzerinden haberleşir.
- `src/backend/` içinde **sıfır `unsafe` bloğu** bulunur.
- `StreamAccumulator`, boş `OutputEnd` veya `ThinkingEnd` geldiğinde biriken akış metnini korur.

## Birleşik `browser-auth` ve Mobil Uyumu

- Masaüstü hedefleri (`linux`, `macos`, `windows`) ek Cargo feature karmaşası olmadan `cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))` üzerinden doğrudan masaüstü `browser-auth` arka ucunu derler.
- Mobil hedefler masaüstü çerez veritabanı okumak yerine `WebViewHost` trait’i üzerinden uygulama içi giriş akışını uygular.
- Gelecekteki uzak sunucular (`SiopeChat Server`) için `siopechat-daemon auth-extract`, yerel tarayıcıdan tek seferlik çerez çıkarımı yapıp idempotent aktarıma (`client_req_id`) hazır JSON çıktısı üretir.

## Sıfır Polling Zamanlayıcı (`src/backend/src/services/scheduler.rs`)

- `croner` ile tam bir sonraki tetikleme anını hesaplar ve `tokio::time::sleep_until` ile uyur — arka planda sürekli yoklama döngüsü yoktur.
- Bilgisayar uykudayken veya kapalıyken kaçırılan işler için açık misfire politikaları desteklenir:
  - `skip` — kaçırılan çalıştırmayı atlar ve bir sonraki gelecek zamana planlar.
  - `run_once` — uyanınca tek bir telafi çalıştırması yapar ve normal takvime devam eder.
