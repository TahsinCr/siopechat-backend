"""Account lifecycle, FileCredentialStore isolation, and AsyncWebAIProvider pooling."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import orjson
import webaiprovider.accounts as _webai_accounts
from webaiprovider import AsyncWebAIProvider, WebAIAccount, WebAIProviderType
from webaiprovider.accounts import FileCredentialStore, SessionState, list_profiles

from ..events import BackendEventDispatcher, EventNames
from ..paths import AppPaths
from ..storage.files import sanitize_filename
from ..storage.sqlite import AsyncSQLite
from ..types import (
    AccountAuthError,
    AccountInfo,
    BrowserProfileInfo,
    DuplicateSessionError,
    NotFoundError,
    ValidationError,
)

ProviderFactory = Callable[[WebAIAccount], AsyncWebAIProvider[Any, Any]]

_LABEL_SLUG_RE = re.compile(r"[^a-zA-Z0-9._-]+")


def _normalize_provider_name(provider: WebAIProviderType | str) -> str:
    if isinstance(provider, WebAIProviderType):
        return provider.value
    text = str(provider).strip().lower()
    if not text:
        raise ValidationError("Provider name cannot be empty")
    return text


def _slugify_label(label: str) -> str:
    cleaned = _LABEL_SLUG_RE.sub("-", label.strip()).strip("-")
    return cleaned or "default"


class AccountsService:
    """Manages accounts, credential isolation, capabilities, and AsyncWebAIProvider lifetimes."""

    def __init__(
        self,
        db: AsyncSQLite,
        paths: AppPaths,
        events: BackendEventDispatcher,
        *,
        provider_factory: ProviderFactory | None = None,
    ) -> None:
        self._db = db
        self._paths = paths
        self._events = events
        self._provider_factory: ProviderFactory = provider_factory or AsyncWebAIProvider
        self._providers: dict[str, AsyncWebAIProvider[Any, Any]] = {}
        self._account_cache: dict[str, AccountInfo] = {}
        self._caps_by_provider: dict[str, tuple[str, ...]] = {}
        self._lock = asyncio.Lock()
        self._account_locks: dict[str, asyncio.Lock] = {}

    def _session_file(self, account_key: str) -> Path:
        safe_key = sanitize_filename(account_key.replace(":", "__"), fallback="account")
        return self._paths.sessions_dir / f"{safe_key}.json"

    def _capabilities_for_provider(self, provider: AsyncWebAIProvider[Any, Any]) -> tuple[str, ...]:
        raw_caps = getattr(provider, "capabilities", ()) or ()
        return tuple(sorted(cap.value if hasattr(cap, "value") else str(cap) for cap in raw_caps))

    def _resolve_capabilities(
        self, account_key: str, provider_name: str, label: str
    ) -> tuple[str, ...]:
        existing = self._providers.get(account_key)
        if existing is not None:
            return self._capabilities_for_provider(existing)
        cached = self._caps_by_provider.get(provider_name)
        if cached is not None:
            return cached
        try:
            probe = self._provider_factory(self._build_account(account_key, provider_name, label))
            caps = self._capabilities_for_provider(probe)
            if caps:
                self._caps_by_provider[provider_name] = caps
            return caps
        except Exception:
            return ()

    def _row_to_info(self, row: Any) -> AccountInfo:
        key = str(row["key"])
        provider_name = str(row["provider"])
        label = str(row["label"])
        return AccountInfo(
            key=key,
            provider=provider_name,
            label=label,
            enabled=bool(row["enabled"]),
            authenticated=self._session_file(key).exists(),
            requires_verification=False,
            session_state="unknown",
            capabilities=self._resolve_capabilities(key, provider_name, label),
            active_chat_id=row["active_chat_id"],
            default_model=row["default_model"],
            default_effort=row["default_effort"],
            updated_at=float(row["updated_at"]),
        )

    def _build_account(self, account_key: str, provider_name: str, label: str) -> WebAIAccount:
        session_file = self._session_file(account_key)
        store = FileCredentialStore(session_file)
        return WebAIAccount(
            id=account_key,
            provider=provider_name,
            credentials=store,
            name=label,
        )

    async def _build_and_store_provider(
        self,
        *,
        account_key: str,
        provider_name: str,
        label: str,
        enabled: bool,
        active_chat_id: str | None = None,
        default_model: str | None = None,
        default_effort: str | None = None,
        account_obj: WebAIAccount | None = None,
        open_provider: bool = True,
    ) -> AccountInfo:
        acc = account_obj or self._build_account(account_key, provider_name, label)
        provider_instance = self._provider_factory(acc)
        if enabled and open_provider:
            await provider_instance.open()
            status = await provider_instance.session_status()
            state_str = status.state.value if hasattr(status.state, "value") else str(status.state)
            authenticated = status.state == SessionState.AUTHENTICATED
            requires_verification = state_str == SessionState.LOGIN_REQUIRED.value
            reason = getattr(status, "reason", None)
        else:
            state_str = "unknown"
            authenticated = self._session_file(account_key).exists()
            requires_verification = False
            reason = None

        if enabled:
            self._providers[account_key] = provider_instance

        now = time.time()
        caps = self._capabilities_for_provider(provider_instance)
        info = AccountInfo(
            key=account_key,
            provider=provider_name,
            label=label,
            enabled=enabled,
            authenticated=authenticated,
            requires_verification=requires_verification,
            session_state=state_str,
            reason=reason,
            capabilities=caps,
            active_chat_id=active_chat_id,
            default_model=default_model,
            default_effort=default_effort,
            updated_at=now,
        )
        self._account_cache[account_key] = info
        return info

    async def list(self) -> tuple[AccountInfo, ...]:
        """List all persisted accounts sorted by provider and label."""
        rows = await self._db.fetch_all(
            """
            SELECT key, provider, label, enabled, active_chat_id, default_model, default_effort, updated_at
            FROM accounts
            ORDER BY provider, label, key
            """
        )
        results: list[AccountInfo] = []
        for row in rows:
            key = str(row["key"])
            cached = self._account_cache.get(key)
            if cached is not None:
                results.append(cached)
                continue
            info = self._row_to_info(row)
            self._account_cache[key] = info
            results.append(info)
        return tuple(results)

    async def get(self, account_key: str) -> AccountInfo:
        """Fetch a single AccountInfo or raise NotFoundError."""
        if account_key in self._account_cache:
            return self._account_cache[account_key]
        row = await self._db.fetch_one(
            """
            SELECT key, provider, label, enabled, active_chat_id, default_model, default_effort, updated_at
            FROM accounts
            WHERE key = ?
            """,
            (account_key,),
        )
        if row is None:
            raise NotFoundError(f"Unknown account: {account_key}", code="account_not_found")
        info = self._row_to_info(row)
        self._account_cache[account_key] = info
        return info

    async def prepare_enabled(self) -> tuple[AccountInfo, ...]:
        """Concurrently initialize all enabled accounts and refresh session statuses."""
        accounts = await self.list()
        enabled_accounts = [acc for acc in accounts if acc.enabled]
        if not enabled_accounts:
            return accounts

        async def _prep(item: AccountInfo) -> AccountInfo:
            return await self._build_and_store_provider(
                account_key=item.key,
                provider_name=item.provider,
                label=item.label,
                enabled=True,
                active_chat_id=item.active_chat_id,
                default_model=item.default_model,
                default_effort=item.default_effort,
                open_provider=True,
            )

        await asyncio.gather(*(_prep(item) for item in enabled_accounts), return_exceptions=False)
        return await self.list()

    _AUTH_COOKIE_KEYS: dict[str, tuple[str, ...]] = {
        "chatgpt": (
            "__Secure-next-auth.session-token",
            "__Secure-next-auth.session-token.0",
            "__Secure-next-auth.session-token.1",
        ),
        "claude": ("sessionKey",),
        "gemini": ("__Secure-1PSID", "__Secure-3PSID", "SID"),
        "grok": ("sso", "sso-rw"),
    }

    _NOISE_COOKIE_KEYS: frozenset[str] = frozenset(
        {"__cf_bm", "cf_clearance", "_ga", "_gid", "_gat", "oai-did"}
    )

    def _session_fingerprint(self, provider_name: str, payload: dict[str, Any]) -> str:
        auth_keys = self._AUTH_COOKIE_KEYS.get(provider_name, ())
        selected = {k: payload[k] for k in auth_keys if k in payload and payload[k]}
        if not selected:
            selected = {
                k: v
                for k, v in payload.items()
                if k not in self._NOISE_COOKIE_KEYS and v not in (None, "")
            }
        if not selected:
            return ""
        raw = orjson.dumps(selected, option=orjson.OPT_SORT_KEYS)
        return hashlib.sha256(raw).hexdigest()

    async def _check_duplicate_session(
        self,
        *,
        account_key: str,
        provider_name: str,
        payload: dict[str, Any],
        allow_duplicate: bool,
    ) -> None:
        if allow_duplicate or not payload:
            return
        fp = self._session_fingerprint(provider_name, payload)
        if not fp:
            return
        rows = await self._db.fetch_all(
            "SELECT key FROM accounts WHERE provider = ? AND key != ?",
            (provider_name, account_key),
        )
        for row in rows:
            other_key = str(row["key"])
            other_file = self._session_file(other_key)
            if not other_file.exists():
                continue
            try:
                other_payload = await asyncio.to_thread(FileCredentialStore(other_file).load)
            except Exception:
                continue
            if self._session_fingerprint(provider_name, other_payload) == fp:
                raise DuplicateSessionError(
                    f"Imported session matches existing account '{other_key}'",
                    existing_account_key=other_key,
                )

    def list_browser_profiles(self, browser: str | None = None) -> tuple[BrowserProfileInfo, ...]:
        """Return detected local browser cookie profiles without reading secret cookie values."""
        try:
            if browser:
                profiles = list_profiles(browser)
            elif hasattr(_webai_accounts, "list_all_profiles"):
                profiles = _webai_accounts.list_all_profiles()
            else:
                profiles = list_profiles()
        except Exception:
            return ()
        return tuple(
            BrowserProfileInfo(
                family=str(getattr(p, "family", "unknown")),
                cookie_backend=str(getattr(p, "cookie_backend", "") or ""),
                cookies_path=str(p.cookies) if getattr(p, "cookies", None) else None,
                browser=str(getattr(p, "browser", "") or getattr(p, "cookie_backend", "") or ""),
                profile_id=str(getattr(p, "id", "default") or "default"),
                profile_name=str(getattr(p, "name", "") or getattr(p, "id", "default") or ""),
                is_default=bool(getattr(p, "is_default", False)),
            )
            for p in profiles
        )

    async def get_cached_browser_profiles(
        self, browser: str | None = None
    ) -> tuple[BrowserProfileInfo, ...]:
        """Return browser profiles from SQLite cache, scanning once if the cache is empty."""
        rows = await self._read_cached_browser_profiles()
        if not rows:
            rows = await self.sync_browser_profiles()
        if browser:
            needle = browser.strip().lower()
            return tuple(
                r for r in rows if r.browser.lower() == needle or r.cookie_backend.lower() == needle
            )
        return rows

    async def sync_browser_profiles(self) -> tuple[BrowserProfileInfo, ...]:
        """Scan local browser profiles and persist them to SQLite."""
        scanned = await asyncio.to_thread(self.list_browser_profiles)
        now = time.time()

        def _write(conn: Any) -> None:
            conn.execute("DELETE FROM browser_profiles")
            conn.executemany(
                """
                INSERT OR REPLACE INTO browser_profiles(
                    browser, profile_id, profile_name, family, cookie_backend, cookies_path,
                    is_default, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        p.browser or p.cookie_backend or p.family,
                        p.profile_id,
                        p.profile_name,
                        p.family,
                        p.cookie_backend,
                        p.cookies_path,
                        1 if p.is_default else 0,
                        now,
                    )
                    for p in scanned
                ],
            )

        await self._db.transaction(_write)
        return scanned

    async def _read_cached_browser_profiles(self) -> tuple[BrowserProfileInfo, ...]:
        rows = await self._db.fetch_all(
            """
            SELECT browser, profile_id, profile_name, family, cookie_backend, cookies_path,
                   is_default
            FROM browser_profiles
            ORDER BY browser ASC, is_default DESC, profile_name ASC
            """
        )
        return tuple(
            BrowserProfileInfo(
                family=str(r["family"]),
                cookie_backend=str(r["cookie_backend"]),
                cookies_path=str(r["cookies_path"]) if r["cookies_path"] else None,
                browser=str(r["browser"]),
                profile_id=str(r["profile_id"]),
                profile_name=str(r["profile_name"]),
                is_default=bool(r["is_default"]),
            )
            for r in rows
        )

    async def add_from_browser(
        self,
        provider: WebAIProviderType | str,
        *,
        label: str = "default",
        browser: str | None = None,
        profile: str | None = None,
        default_model: str | None = None,
        default_effort: str | None = None,
        allow_duplicate: bool = False,
    ) -> AccountInfo:
        """Import session cookies from a local browser via webaiprovider and persist account."""
        provider_name = _normalize_provider_name(provider)
        slug = _slugify_label(label)
        account_key = f"{provider_name}:{slug}"
        session_file = self._session_file(account_key)

        async with self._lock:
            fb_kwargs: dict[str, Any] = {
                "browser": browser,
                "id": account_key,
                "name": label,
            }
            if profile is not None:
                fb_kwargs["profile"] = profile
            imported = await asyncio.to_thread(
                WebAIAccount.from_browser,
                provider_name,
                **fb_kwargs,
            )
            payload = await asyncio.to_thread(imported.store().load)
            await self._check_duplicate_session(
                account_key=account_key,
                provider_name=provider_name,
                payload=payload,
                allow_duplicate=allow_duplicate,
            )
            store = FileCredentialStore(session_file)
            await asyncio.to_thread(store.save, payload)
            if os.name == "posix" and session_file.exists():
                os.chmod(session_file, 0o600)

            return await self._persist_new_account(
                account_key=account_key,
                provider_name=provider_name,
                label=label,
                default_model=default_model,
                default_effort=default_effort,
            )

    async def auth_from_browser(
        self,
        provider: WebAIProviderType | str = "all",
        *,
        browser: str | None = None,
        profile: str | None = None,
    ) -> dict[str, Any]:
        """Scan one or all browser profiles for one or all providers without failing on empty profiles."""
        raw_prov = (
            provider.value
            if isinstance(provider, WebAIProviderType)
            else str(provider).strip().lower()
        )
        if not raw_prov or raw_prov == "all":
            target_providers = tuple(p.value for p in WebAIProviderType)
        else:
            target_providers = (_normalize_provider_name(raw_prov),)

        if profile is not None:
            target_profiles: list[tuple[str | None, str]] = [(profile, profile)]
        else:
            detected = await asyncio.to_thread(self.list_browser_profiles, browser)
            if detected:
                target_profiles = [(p.profile_id, p.profile_name or p.profile_id) for p in detected]
            else:
                target_profiles = [(None, "default")]

        added: list[AccountInfo] = []
        updated: list[AccountInfo] = []
        errors: list[str] = []

        async with self._lock:
            existing = await self.list()
            existing_by_prov: dict[str, list[AccountInfo]] = {}
            fp_to_key: dict[tuple[str, str], str] = {}
            for acc in existing:
                existing_by_prov.setdefault(acc.provider, []).append(acc)
                sfile = self._session_file(acc.key)
                if sfile.exists():
                    try:
                        pl = await asyncio.to_thread(FileCredentialStore(sfile).load)
                        fp = self._session_fingerprint(acc.provider, pl)
                        if fp:
                            fp_to_key[(acc.provider, fp)] = acc.key
                    except Exception:
                        pass

            for prov in target_providers:
                for prof_id, prof_name in target_profiles:
                    fb_kwargs: dict[str, Any] = {"browser": browser, "id": prov, "name": prov}
                    if prof_id is not None:
                        fb_kwargs["profile"] = prof_id
                    try:
                        imported = await asyncio.to_thread(
                            WebAIAccount.from_browser,
                            prov,
                            **fb_kwargs,
                        )
                        payload = await asyncio.to_thread(imported.store().load)
                    except Exception as exc:
                        errors.append(f"{prov} ({prof_name}): {exc}")
                        continue

                    fp = self._session_fingerprint(prov, payload)
                    matched_key = fp_to_key.get((prov, fp)) if fp else None
                    if matched_key is not None:
                        sfile = self._session_file(matched_key)
                        await asyncio.to_thread(FileCredentialStore(sfile).save, payload)
                        if os.name == "posix" and sfile.exists():
                            os.chmod(sfile, 0o600)
                        self._providers.pop(matched_key, None)
                        self._account_cache.pop(matched_key, None)
                        updated.append(await self.get(matched_key))
                        continue

                    used_keys = {a.key for a in existing_by_prov.get(prov, ())}
                    base_label = (
                        prov
                        if f"{prov}:{prov}" not in used_keys
                        else f"{prov}-{_slugify_label(prof_name)}"
                    )
                    candidate_label = base_label
                    suffix = 2
                    while f"{prov}:{_slugify_label(candidate_label)}" in used_keys:
                        candidate_label = f"{base_label}-{suffix}"
                        suffix += 1
                    account_key = f"{prov}:{_slugify_label(candidate_label)}"
                    sfile = self._session_file(account_key)
                    await asyncio.to_thread(FileCredentialStore(sfile).save, payload)
                    if os.name == "posix" and sfile.exists():
                        os.chmod(sfile, 0o600)
                    info = await self._persist_new_account(
                        account_key=account_key,
                        provider_name=prov,
                        label=candidate_label,
                        default_model=None,
                        default_effort=None,
                    )
                    existing_by_prov.setdefault(prov, []).append(info)
                    if fp:
                        fp_to_key[(prov, fp)] = account_key
                    added.append(info)

        return {"added": added, "updated": updated, "errors": errors}

    async def add_from_cookies(
        self,
        provider: WebAIProviderType | str,
        cookies: dict[str, Any] | Path | str,
        *,
        label: str = "default",
        default_model: str | None = None,
        default_effort: str | None = None,
        allow_duplicate: bool = False,
    ) -> AccountInfo:
        """Register an account using cookie dict or cookie file path via webaiprovider."""
        provider_name = _normalize_provider_name(provider)
        slug = _slugify_label(label)
        account_key = f"{provider_name}:{slug}"
        session_file = self._session_file(account_key)

        async with self._lock:
            imported = await asyncio.to_thread(
                WebAIAccount.from_cookies,
                provider_name,
                cookies,
                id=account_key,
                name=label,
            )
            payload = await asyncio.to_thread(imported.store().load)
            await self._check_duplicate_session(
                account_key=account_key,
                provider_name=provider_name,
                payload=payload,
                allow_duplicate=allow_duplicate,
            )
            store = FileCredentialStore(session_file)
            await asyncio.to_thread(store.save, payload)
            if os.name == "posix" and session_file.exists():
                os.chmod(session_file, 0o600)

            return await self._persist_new_account(
                account_key=account_key,
                provider_name=provider_name,
                label=label,
                default_model=default_model,
                default_effort=default_effort,
            )

    async def update_credentials(
        self,
        account_key: str,
        *,
        browser: str | None = None,
        cookies: dict[str, Any] | Path | str | None = None,
        allow_duplicate: bool = False,
    ) -> AccountInfo:
        """Refresh cookies for an existing account from explicit cookies or local browser."""
        current = await self.get(account_key)
        session_file = self._session_file(account_key)

        async with self._lock:
            if cookies is not None:
                imported = await asyncio.to_thread(
                    WebAIAccount.from_cookies,
                    current.provider,
                    cookies,
                    id=current.key,
                    name=current.label,
                )
            else:
                imported = await asyncio.to_thread(
                    WebAIAccount.from_browser,
                    current.provider,
                    browser=browser,
                    id=current.key,
                    name=current.label,
                )
            payload = await asyncio.to_thread(imported.store().load)
            await self._check_duplicate_session(
                account_key=current.key,
                provider_name=current.provider,
                payload=payload,
                allow_duplicate=allow_duplicate,
            )
            store = FileCredentialStore(session_file)
            await asyncio.to_thread(store.save, payload)
            if os.name == "posix" and session_file.exists():
                os.chmod(session_file, 0o600)

            existing_provider = self._providers.pop(account_key, None)
            if existing_provider is not None:
                await existing_provider.close()
            updated = await self._build_and_store_provider(
                account_key=current.key,
                provider_name=current.provider,
                label=current.label,
                enabled=current.enabled,
                active_chat_id=current.active_chat_id,
                default_model=current.default_model,
                default_effort=current.default_effort,
                open_provider=current.enabled,
            )
        await self._events.emit(
            EventNames.ACCOUNT_AUTH_CHANGED,
            account_key=account_key,
            data={"updated_credentials": True, "authenticated": updated.authenticated},
        )
        return updated

    async def _persist_new_account(
        self,
        *,
        account_key: str,
        provider_name: str,
        label: str,
        default_model: str | None,
        default_effort: str | None,
    ) -> AccountInfo:
        existing_provider = self._providers.pop(account_key, None)
        if existing_provider is not None:
            await existing_provider.close()

        info = await self._build_and_store_provider(
            account_key=account_key,
            provider_name=provider_name,
            label=label,
            enabled=True,
            default_model=default_model,
            default_effort=default_effort,
            open_provider=True,
        )
        await self._db.execute(
            """
            INSERT INTO accounts(key, provider, label, enabled, active_chat_id, default_model, default_effort, updated_at)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                provider=excluded.provider,
                label=excluded.label,
                enabled=excluded.enabled,
                default_model=COALESCE(excluded.default_model, accounts.default_model),
                default_effort=COALESCE(excluded.default_effort, accounts.default_effort),
                updated_at=excluded.updated_at
            """,
            (
                info.key,
                info.provider,
                info.label,
                1,
                info.active_chat_id,
                info.default_model,
                info.default_effort,
                info.updated_at,
            ),
        )
        await self._events.emit(
            EventNames.ACCOUNT_ADDED,
            account_key=info.key,
            data={"provider": info.provider, "label": info.label},
        )
        return info

    async def set_enabled(self, account_key: str, enabled: bool) -> AccountInfo:
        """Enable or disable an account, opening or closing its AsyncWebAIProvider."""
        current = await self.get(account_key)
        async with self._lock:
            if not enabled:
                prov = self._providers.pop(account_key, None)
                if prov is not None:
                    await prov.close()
                updated = AccountInfo(
                    key=current.key,
                    provider=current.provider,
                    label=current.label,
                    enabled=False,
                    authenticated=current.authenticated,
                    requires_verification=current.requires_verification,
                    session_state=current.session_state,
                    reason=current.reason,
                    capabilities=current.capabilities,
                    active_chat_id=current.active_chat_id,
                    default_model=current.default_model,
                    default_effort=current.default_effort,
                    updated_at=time.time(),
                )
            else:
                updated = await self._build_and_store_provider(
                    account_key=current.key,
                    provider_name=current.provider,
                    label=current.label,
                    enabled=True,
                    active_chat_id=current.active_chat_id,
                    default_model=current.default_model,
                    default_effort=current.default_effort,
                    open_provider=True,
                )
            self._account_cache[account_key] = updated
            await self._db.execute(
                "UPDATE accounts SET enabled = ?, updated_at = ? WHERE key = ?",
                (1 if enabled else 0, updated.updated_at, account_key),
            )
        await self._events.emit(
            EventNames.ACCOUNT_UPDATED,
            account_key=account_key,
            data={"enabled": enabled},
        )
        return updated

    async def set_preferences(
        self,
        account_key: str,
        *,
        default_model: str | None = None,
        default_effort: str | None = None,
        active_chat_id: str | None = None,
    ) -> AccountInfo:
        """Persist per-account UI/session hints (active chat, default model/effort)."""
        current = await self.get(account_key)
        now = time.time()
        updated = AccountInfo(
            key=current.key,
            provider=current.provider,
            label=current.label,
            enabled=current.enabled,
            authenticated=current.authenticated,
            requires_verification=current.requires_verification,
            session_state=current.session_state,
            reason=current.reason,
            capabilities=current.capabilities,
            active_chat_id=active_chat_id if active_chat_id is not None else current.active_chat_id,
            default_model=default_model if default_model is not None else current.default_model,
            default_effort=default_effort if default_effort is not None else current.default_effort,
            updated_at=now,
        )
        self._account_cache[account_key] = updated
        await self._db.execute(
            """
            UPDATE accounts
            SET active_chat_id = ?, default_model = ?, default_effort = ?, updated_at = ?
            WHERE key = ?
            """,
            (
                updated.active_chat_id,
                updated.default_model,
                updated.default_effort,
                now,
                account_key,
            ),
        )
        await self._events.emit(EventNames.ACCOUNT_UPDATED, account_key=account_key)
        return updated

    async def authenticate(self, account_key: str) -> AccountInfo:
        """Run interactive or stored provider authentication and update session status."""
        provider = await self.provider_for(account_key)
        status = await provider.authenticate()
        return await self._apply_session_status(account_key, status)

    async def session_status(self, account_key: str) -> AccountInfo:
        """Query current provider session status without emitting credentials."""
        provider = await self.provider_for(account_key)
        status = await provider.session_status()
        return await self._apply_session_status(account_key, status)

    async def forget_session(self, account_key: str) -> AccountInfo:
        """Clear saved session snapshot both via provider and on disk."""
        provider = await self.provider_for(account_key)
        status = await provider.forget_session()
        session_file = self._session_file(account_key)
        if session_file.exists():
            await asyncio.to_thread(session_file.unlink, True)
        return await self._apply_session_status(account_key, status)

    async def _apply_session_status(self, account_key: str, status: Any) -> AccountInfo:
        current = await self.get(account_key)
        state_val = status.state.value if hasattr(status.state, "value") else str(status.state)
        authenticated = state_val == SessionState.AUTHENTICATED.value
        requires_verification = state_val == SessionState.LOGIN_REQUIRED.value
        updated = AccountInfo(
            key=current.key,
            provider=current.provider,
            label=current.label,
            enabled=current.enabled,
            authenticated=authenticated,
            requires_verification=requires_verification,
            session_state=state_val,
            reason=getattr(status, "reason", None),
            capabilities=current.capabilities,
            active_chat_id=current.active_chat_id,
            default_model=current.default_model,
            default_effort=current.default_effort,
            updated_at=time.time(),
        )
        self._account_cache[account_key] = updated
        await self._events.emit(
            EventNames.ACCOUNT_AUTH_CHANGED,
            account_key=account_key,
            data={
                "authenticated": authenticated,
                "requires_verification": requires_verification,
                "session_state": state_val,
            },
        )
        return updated

    async def remove(self, account_key: str) -> None:
        """Delete an account, close its provider, remove session file and cascaded DB records."""
        await self.get(account_key)
        async with self._lock:
            prov = self._providers.pop(account_key, None)
            if prov is not None:
                await prov.close()
            self._account_cache.pop(account_key, None)
            await self._db.execute("DELETE FROM accounts WHERE key = ?", (account_key,))
            session_file = self._session_file(account_key)
            if session_file.exists():
                await asyncio.to_thread(session_file.unlink, True)
        await self._events.emit(EventNames.ACCOUNT_REMOVED, account_key=account_key)

    async def provider_for(self, account_key: str) -> AsyncWebAIProvider[Any, Any]:
        """Return an open AsyncWebAIProvider for account_key or raise AccountAuthError."""
        info = await self.get(account_key)
        if not info.enabled:
            raise AccountAuthError(f"Account is disabled: {account_key}", code="account_disabled")
        existing = self._providers.get(account_key)
        if existing is not None:
            return existing
        acc_lock = self._account_locks.setdefault(account_key, asyncio.Lock())
        async with acc_lock:
            existing = self._providers.get(account_key)
            if existing is not None:
                return existing
            await self._build_and_store_provider(
                account_key=info.key,
                provider_name=info.provider,
                label=info.label,
                enabled=info.enabled,
                active_chat_id=info.active_chat_id,
                default_model=info.default_model,
                default_effort=info.default_effort,
                open_provider=True,
            )
            return self._providers[account_key]

    async def close(self) -> None:
        """Close all open AsyncWebAIProvider instances deterministically."""
        providers = list(self._providers.values())
        self._providers.clear()
        if providers:
            await asyncio.gather(*(p.close() for p in providers), return_exceptions=True)
