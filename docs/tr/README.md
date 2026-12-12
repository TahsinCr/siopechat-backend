# siopechat-backend Dokümantasyonu (Türkçe)

`siopechat-backend`, [SiopeChat](https://github.com/TahsinCr/siopechat) projesinden ayrıştırılarak [WebAI Provider](https://github.com/TahsinCr/webai-provider) üzerinde sıfırdan kurulan saf `asyncio` tabanlı depolama, önbellek, akış ve servis motorudur.

## Belge Haritası

- [API ve Olay Referansı](./api-reference.md) — `SiopeBackend` servisleri, tipli kayıt modelleri, `flowevent` abonelikleri ve Deep Research API'leri.
- [Türkçe README](../../README-TR.md) — kurulum, mimari özet ve hızlı başlangıç.
- [Değişiklik Günlüğü](../../CHANGELOG.md) — ayrılma notları ve yayın öncesi değişiklikler.
- [English Documentation](../en/README.md)

## Mimari İlkeler

1. **Sıfır Arayüz Bağımlılığı:** `textual`, `prompt_toolkit` veya `rich` içermez; yalnızca tipli `StreamUpdate` ve `flowevent` olayları üretir.
2. **Sıkı L1 Bellek + L2 SQLite (`WAL`):** Pasif sohbet geçmişleri RAM'de tutulmaz; yalnızca `max_open_chats` adet açık sohbet `BoundedLRUCache` içinde yaşar, mesajlar pencere bazlı (`limit=40`) okunur.
3. **Tek-Thread `AsyncSQLite`:** Tüm SQLite işlemleri tek adanmış worker thread üzerinde, `WAL`, `synchronous=NORMAL`, `cache_size=-8000` ve `orjson` ile olay döngüsünü bloklamadan yürütülür.
4. **Tekrardan Kaçınma:** Oturum/katalog `AsyncSingleFlight` birleştirmesi, rate-limit yönetimi ve SSRF korumalı `AsyncChat.download()` doğrudan `webaiprovider` üzerinden kullanılır.
5. **Disk Offload ve Güvenli Önizleme:** Inline büyük artifact içerikleri `data/artifacts/` altına atomik yazılır; `downloads.read_preview()` kod, JSON, Markdown ve metin dosyalarını 512 KiB sınırıyla önizler.
6. **Donanımsız Konuşmadan Metne (`backend.audio`):** Ses/mikrofon donanım bağımlılığı olmadan `provider.audio` üzerinde `transcribe()`, `transcribe_stream()` ve yaşam döngüsü yönetilen `ManagedAudioSession` oturumları sunarak backend'i işletim sisteminden bağımsız tutar.

## Ortak veri dizini kullanımı

Aynı makinedeki backend süreçleri, yerel dosya sistemindeki aynı veri dizinini açabilir. Tüm süreçlerde aynı backend sürümünü çalıştırın. Dizin kullanımdayken veritabanının ve ayar dosyasının yanındaki kilit dosyalarını yerinde bırakın. Bir süreç kapanırsa SQLite tamamlanmamış işlemleri geri alır ve işletim sistemi sürecin kilitlerini serbest bırakır.

Arşiv ortaktır. Olaylar, geçici sohbetler ve açık sağlayıcı oturumları her backend örneğine özeldir. Başka bir sürecin değiştirdiği ayarları okumak için `await backend.settings.load()` çağrısını kullanın. Bir süreçte oturum bilgilerini değiştirdikten sonra diğer backend örneklerini yeniden açarak sağlayıcı oturumlarını yenileyin.
