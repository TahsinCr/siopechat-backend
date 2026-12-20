# siopechat-backend Dokümantasyonu (Türkçe)

`siopechat-backend` v2.0.0, [WebAI Provider](https://github.com/TahsinCr/webai-provider) (`v3.2.6`) üzerine kurulu tekil yerel Rust daemon (`siopechat-daemon`) ile ince async Rust (`siopechat-client`) ve Python (`siopechat-backend`) SDK’larından oluşan mimaridir.

## Dokümantasyon Haritası

- [API ve Protokol Referansı](./api-reference.md) — 5 baytlı çerçeveli protokol, `SiopeBackend` servisleri, tiplenmiş kayıtlar, olaylar ve ses akışı.
- [Kök README](../../README-TR.md) — rozetler, crate düzeni, kurulum ve hızlı başlangıç.
- [Değişiklik Günlüğü](../../CHANGELOG.md) — v2.0.0 ve v1.x sürüm geçmişi.
- [English Documentation](../en/README.md)

## Mimari Özet

1. **Tekil Yerel Daemon:** `siopechat-daemon`, `daemon.lock` kilidini tutar ve yalnızca sahibine açık Unix Domain Socket (`0600`) veya Windows Named Pipe (`\\.\pipe\siopechat-daemon-<sha256[:16]>`) üzerinden dinler.
2. **Sıfır Bağımlılıklı İnce İstemciler:** Rust (`siopechat-client`) yalnızca `siopechat-protocol`’a bağlıdır; Python (`bindings/python/siopechat_backend`) sıfır harici bağımlılığa sahiptir ve `maturin` (`bindings = "bin"`) ile `siopechat-daemon` ikilisini paketler.
3. **Tek Yazıcılı SQLite Aktörü:** Tüm okuma/yazmalar `v6`→`v7` migrasyonları ve Türkçe Unicode büyük/küçük harf katlama desteğiyle tek aktörden geçer.
4. **Şifreli Kimlik Bilgileri ve Sanitize Olaylar:** `SecretBox` (ChaCha20-Poly1305) çerez ve gizli verileri şifreler; broadcast olayları hassas alanlardan arındırılır.
5. **5 Baytlı Çerçeveli IPC (`0x01` / `0x02`):** JSON kontrol/akış çerçeveleri (`0x01`) ve ham PCM16 ikili ses çerçeveleri (`0x02`) aynı bağlantıyı paylaşır.
6. **Sıfır Polling Zamanlayıcı ve Yaşam Döngüsü:** `croner` bir sonraki işe kadar uyur (`sleep_until`). Varsayılan `daemon_start_on_boot = false`; `IdleGrace` sonrasında etkin zamanlayıcı varsa `Sleep`, yoksa temiz kapanış.
7. **Daemon Kontrollü İleri Yönlü Güncelleme:** İstemciler `ClientHello` içinde yalnızca sürüm/yol ipucu gönderir; güncellemeyi daemon yönetir.
