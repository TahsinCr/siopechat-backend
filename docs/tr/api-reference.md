# `siopechat-backend` API ve Olay Referansı

## `SiopeBackend` Başlatma ve Kapatma

```python
from siopechat_backend import SiopeBackend

async with SiopeBackend.open(root=None, prepare_accounts=False) as backend:
    ...
```

Dilerseniz doğrudan `await` ile açıp sonunda `close()` çağırabilirsiniz:

```python
backend = await SiopeBackend.open(root="/ozel/dizin")
try:
    ...
finally:
    await backend.close()
```

## Servis Katmanı

| Servis | Ana Metotlar | Açıklama |
| --- | --- | --- |
| `backend.settings` | `load()`, `get()`, `update(**changes)` | `orjson` ile atomik `config.json`, `settings.changed` olayı üretir. |
| `backend.accounts` | `list()`, `get()`, `add_from_browser()`, `auth_from_browser()`, `auth_with_login()`, `add_from_cookies()`, `rename()`, `verify()`, `get_cached_browser_profiles()`, `sync_browser_profiles()`, `set_enabled()`, `set_preferences()`, `authenticate()`, `session_status()`, `forget_session()`, `remove()`, `prepare_enabled()` | `sessions_dir` içinde `0o600` izinli `FileCredentialStore` kullanır. |
| `backend.models` | `list(account_key, force_refresh=False)`, `resolve(account_key, model, effort=None)` | `webaiprovider` tek-uçuş önbelleği üzerine TTL listesi sunar. |
| `backend.chats` | `list()`, `open()`, `create()`, `rename()`, `delete()`, `branch()`, `move_to_project()`, `evict()`, `sync_account()` | `BoundedLRUCache`, L2 sayfalı okuma ve `AsyncLatestTaskCoordinator` bayat-veri koruması. |
| `backend.messages` | `send()`, `edit()`, `retry()`, `cancel()`, `start_research()`, `pause_research()`, `cancel_research()`, `wait_research()` | `AsyncPipeline` hazırlığı + sohbet başına `AsyncKeyedConcurrencyLimiter(1)`. |
| `backend.projects` | `list()`, `create()`, `rename()`, `delete()`, `get_instructions()`, `set_instructions()`, `list_attachments()`, `add_attachment()`, `delete_attachment()` | Sağlayıcı `Capability` bayraklarını doğrular. |
| `backend.downloads` | `download_artifact()`, `list_downloads()`, `remove_download()`, `read_preview()`, `export_chat()` | `AsyncChat.download()`, traversal/symlink koruması, terminal önizleme. |
| `backend.updater` | `detect_install_method()`, `upgrade_command_for()`, `check_update()` | `uv_tool`, `pipx`, `pip`, `pacman`, `git` tespiti ve engellemeyen sürüm kontrolü. |

## Olay Yolu (`backend.events`)

```python
async with backend.events.scope() as scope:
    scope.add(await backend.events.subscribe(on_event, event_type="chat.synced"))
```

Desteklenen olaylar (`EventNames`): `settings.changed`, `account.added`, `account.updated`, `account.removed`, `account.auth_changed`, `models.refreshed`, `chat.created`, `chat.updated`, `chat.deleted`, `chat.synced`, `chat.evicted`, `message.saved`, `research.updated`, `project.updated`, `download.completed`, `download.failed`.
Hassas anahtarlar (`cookie`, `token`, `secret`, `prompt`, `raw_body`) olay gövdelerinden otomatik ayıklanır.
