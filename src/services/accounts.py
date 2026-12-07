"""Account lifecycle, FileCredentialStore isolation, and AsyncWebAIProvider pooling."""

from __future__ import annotations

import asyncio
import hashlib
import re
import sqlite3
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

from webaiprovider import AsyncWebAIProvider, WebAIAccount, WebAIProviderType
from webaiprovider.accounts import (
    FileCredentialStore,
    SessionState,
    default_browser,
    list_all_profiles,
    list_profiles,
    session_fingerprint,
)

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


def _provenance_key(
    provider: str,
    browser: str | None,
    profile: str | None,
) -> tuple[str, str, str]:
    return (
        provider,
        (browser or "").strip().lower(),
        (profile or "").strip().lower(),
    )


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
        raw_name = account_key.replace(":", "__")
        safe_key = sanitize_filename(raw_name, fallback="account")
        if len(raw_name) <= 180 and safe_key == raw_name:
            return self._paths.sessions_dir / f"{safe_key}.json"
        digest = hashlib.sha256(account_key.encode("utf-8")).hexdigest()[:12]
        return self._paths.sessions_dir / f"{safe_key[:180]}__{digest}.json"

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
        keys = row.keys() if hasattr(row, "keys") else ()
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
            auth_method=row["auth_method"] if "auth_method" in keys else None,
            auth_browser=row["auth_browser"] if "auth_browser" in keys else None,
            auth_profile=row["auth_profile"] if "auth_profile" in keys else None,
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
        auth_method: str | None = None,
        auth_browser: str | None = None,
        auth_profile: str | None = None,
        account_obj: WebAIAccount | None = None,
        open_provider: bool = True,
    ) -> AccountInfo:
        acc = account_obj or self._build_account(account_key, provider_name, label)
        provider_instance = self._provider_factory(acc)
        if enabled and open_provider:
            await provider_instance.open()
            status = await provider_instance.session_status()
            state_str = status.state.value if hasattr(status.state, "value") else str(status.state)
            saved = (
                bool(getattr(status, "saved", False)) or self._session_file(account_key).exists()
            )
            authenticated = status.state == SessionState.AUTHENTICATED or (
                status.state == SessionState.UNKNOWN and saved
            )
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
            auth_method=auth_method,
            auth_browser=auth_browser,
            auth_profile=auth_profile,
            updated_at=now,
        )
        self._account_cache[account_key] = info
        return info

    async def list(self) -> tuple[AccountInfo, ...]:
        """List all persisted accounts sorted by provider and label."""
        rows = await self._db.fetch_all(
            """
            SELECT key, provider, label, enabled, active_chat_id, default_model, default_effort,
                   auth_method, auth_browser, auth_profile, updated_at
            FROM accounts
            ORDER BY provider, label, key
            """
        )
        return tuple(self._refresh_account(row) for row in rows)

    def _refresh_account(self, row: Any) -> AccountInfo:
        key = str(row["key"])
        cached = self._account_cache.get(key)
        columns = (
            "provider",
            "label",
            "enabled",
            "active_chat_id",
            "default_model",
            "default_effort",
            "auth_method",
            "auth_browser",
            "auth_profile",
        )
        if (
            cached is not None
            and cached.updated_at >= float(row["updated_at"])
            and all(getattr(cached, name) == row[name] for name in columns)
        ):
            return cached
        info = self._row_to_info(row)
        self._account_cache[key] = info
        return info

    async def get(self, account_key: str) -> AccountInfo:
        """Read persisted account metadata and reuse matching local session status."""
        row = await self._db.fetch_one("SELECT * FROM accounts WHERE key = ?", (account_key,))
        if row is None:
            self._account_cache.pop(account_key, None)
            raise NotFoundError(f"Unknown account: {account_key}", code="account_not_found")
        return self._refresh_account(row)

    async def resolve(
        self,
        account: str | None = None,
        *,
        provider: WebAIProviderType | str | None = None,
    ) -> AccountInfo:
        """Resolve an account by key/label, or pick the first enabled account matching provider."""
        target_provider = _normalize_provider_name(provider) if provider is not None else None
        accounts = await self.list()
        needle = account.strip() if isinstance(account, str) else ""
        if needle:
            low = needle.casefold()
            matched = next((a for a in accounts if a.key == needle), None) or next(
                (a for a in accounts if a.label.casefold() == low), None
            )
            if matched is None:
                raise NotFoundError(f"Unknown account: {account}", code="account_not_found")
            if target_provider is not None and matched.provider != target_provider:
                raise ValidationError(
                    f"Account '{matched.key}' belongs to '{matched.provider}', not '{target_provider}'"
                )
            return matched

        candidates = [
            a
            for a in accounts
            if a.enabled and (target_provider is None or a.provider == target_provider)
        ]
        if not candidates:
            detail = f" for provider '{target_provider}'" if target_provider else ""
            raise NotFoundError(
                f"No enabled account available{detail}",
                code="no_enabled_accounts",
            )
        return candidates[0]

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
                auth_method=item.auth_method,
                auth_browser=item.auth_browser,
                auth_profile=item.auth_profile,
                open_provider=True,
            )

        await asyncio.gather(*(_prep(item) for item in enabled_accounts), return_exceptions=False)
        return await self.list()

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
        fp = session_fingerprint(provider_name, payload)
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
            if session_fingerprint(provider_name, other_payload) == fp:
                raise DuplicateSessionError(
                    f"Imported session matches existing account '{other_key}'",
                    existing_account_key=other_key,
                )

    def list_browser_profiles(self, browser: str | None = None) -> tuple[BrowserProfileInfo, ...]:
        """Return detected local browser cookie profiles without reading secret cookie values."""
        try:
            profiles = list_profiles(browser) if browser else list_all_profiles()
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

        async with self._lock, self._db.resource_lock("accounts"):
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

            return await self._persist_new_account(
                account_key=account_key,
                provider_name=provider_name,
                label=label,
                default_model=default_model,
                default_effort=default_effort,
                auth_method="cookies",
                auth_browser=browser,
                auth_profile=profile,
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
            target_profiles = [(browser, profile, profile)]
        else:
            effective_browser = browser
            detected: tuple[BrowserProfileInfo, ...] = ()
            if effective_browser is None:
                os_default_browser = await asyncio.to_thread(default_browser)
                if os_default_browser:
                    detected = await asyncio.to_thread(
                        self.list_browser_profiles, os_default_browser
                    )
                    if detected:
                        effective_browser = os_default_browser
            if not detected:
                detected = await asyncio.to_thread(self.list_browser_profiles, effective_browser)
            target_profiles = [
                (p.browser or effective_browser, p.profile_id, p.profile_name or p.profile_id)
                for p in detected
            ] or [(effective_browser, None, "default")]

        added: list[AccountInfo] = []
        updated: list[AccountInfo] = []
        errors: list[str] = []

        async with self._lock, self._db.resource_lock("accounts"):
            existing = await self.list()
            accounts = {acc.key: acc for acc in existing}
            fp_to_key: dict[tuple[str, str], str] = {}
            provenance_to_key: dict[tuple[str, str, str], str] = {}
            legacy_browser_to_key: dict[tuple[str, str], str] = {}
            seen_sessions: set[tuple[str, str]] = set()
            for acc in existing:
                if acc.auth_method == "cookies":
                    if acc.auth_profile is not None or acc.auth_browser is None:
                        provenance_to_key.setdefault(
                            _provenance_key(acc.provider, acc.auth_browser, acc.auth_profile),
                            acc.key,
                        )
                    else:
                        legacy_browser_to_key.setdefault(
                            (acc.provider, acc.auth_browser.strip().lower()),
                            acc.key,
                        )
                sfile = self._session_file(acc.key)
                if sfile.exists():
                    try:
                        pl = await asyncio.to_thread(FileCredentialStore(sfile).load)
                        fp = session_fingerprint(acc.provider, pl)
                        if fp:
                            fp_to_key[(acc.provider, fp)] = acc.key
                    except Exception:
                        pass

            for prov in target_providers:
                for prof_browser, prof_id, prof_name in target_profiles:
                    try:
                        imported = await asyncio.to_thread(
                            WebAIAccount.from_browser,
                            prov,
                            browser=prof_browser,
                            profile=prof_id,
                            id=prov,
                            name=prov,
                        )
                        payload = await asyncio.to_thread(imported.store().load)
                    except Exception as exc:
                        msg = str(exc)
                        low_msg = msg.lower()
                        if "denied" in low_msg or "used by another process" in low_msg:
                            bname = prof_browser or "the browser"
                            msg = f"{msg} (Close {bname} completely if it locks the cookie DB on Windows and retry.)"
                        errors.append(f"{prov} ({prof_name}): {msg}")
                        continue

                    fp = session_fingerprint(prov, payload)
                    if fp:
                        identity = (prov, fp)
                        if identity in seen_sessions:
                            continue
                        seen_sessions.add(identity)
                    prov_key = _provenance_key(prov, prof_browser, prof_id)
                    matched_key = fp_to_key.get((prov, fp)) if fp else None
                    if matched_key is None:
                        matched_key = provenance_to_key.get(prov_key)
                    if matched_key is None and prof_browser:
                        legacy_key = legacy_browser_to_key.get((prov, prof_browser.strip().lower()))
                        if legacy_key is not None and (
                            len(target_profiles) == 1
                            or (prof_id or "").strip().lower() in ("", "default")
                        ):
                            matched_key = legacy_key
                    if matched_key is not None:
                        try:
                            refreshed = await self._replace_credentials(
                                accounts[matched_key],
                                payload,
                                auth_method="cookies",
                                auth_browser=prof_browser,
                                auth_profile=prof_id,
                            )
                        except Exception as exc:
                            errors.append(f"{prov} ({prof_name}): {exc}")
                            continue
                        accounts[matched_key] = refreshed
                        if fp:
                            fp_to_key[(prov, fp)] = matched_key
                        provenance_to_key[prov_key] = matched_key
                        updated.append(refreshed)
                        continue

                    base_label = (
                        prov
                        if f"{prov}:{prov}" not in accounts
                        else f"{prov}-{_slugify_label(prof_name)}"
                    )
                    candidate_label = base_label
                    suffix = 2
                    while f"{prov}:{_slugify_label(candidate_label)}" in accounts:
                        candidate_label = f"{base_label}-{suffix}"
                        suffix += 1
                    account_key = f"{prov}:{_slugify_label(candidate_label)}"
                    sfile = self._session_file(account_key)
                    try:
                        await asyncio.to_thread(FileCredentialStore(sfile).save, payload)
                        info = await self._persist_new_account(
                            account_key=account_key,
                            provider_name=prov,
                            label=candidate_label,
                            default_model=None,
                            default_effort=None,
                            auth_method="cookies",
                            auth_browser=prof_browser,
                            auth_profile=prof_id,
                        )
                    except Exception as exc:
                        await asyncio.to_thread(sfile.unlink, True)
                        errors.append(f"{prov} ({prof_name}): {exc}")
                        continue
                    accounts[account_key] = info
                    if fp:
                        fp_to_key[(prov, fp)] = account_key
                    provenance_to_key[prov_key] = account_key
                    added.append(info)

        for account in updated:
            await self._emit_credentials_updated(account)
        return {"added": added, "updated": updated, "errors": errors}

    async def auth_with_login(
        self,
        provider: WebAIProviderType | str,
        *,
        browser: str | None = None,
        timeout: float = 300.0,
    ) -> dict[str, Any]:
        """Launch a temporary Chromium profile to log in to a single provider via CDP."""
        raw_prov = (
            provider.value
            if isinstance(provider, WebAIProviderType)
            else str(provider).strip().lower()
        )
        if not raw_prov or raw_prov == "all":
            raise ValidationError("Interactive login requires a specific provider (not 'all')")
        provider_name = _normalize_provider_name(raw_prov)
        resolved_browser = browser.strip().lower() if browser and browser.strip() else None

        imported = await asyncio.to_thread(
            WebAIAccount.from_login,
            provider_name,
            browser=resolved_browser,
            timeout=timeout,
            id=provider_name,
            name=provider_name,
        )
        payload = await asyncio.to_thread(imported.store().load)
        fp = session_fingerprint(provider_name, payload)

        added: list[AccountInfo] = []
        updated: list[AccountInfo] = []

        async with self._lock, self._db.resource_lock("accounts"):
            existing = await self.list()
            accounts = {acc.key: acc for acc in existing}
            matched_key: str | None = None
            if fp:
                for acc in existing:
                    if acc.provider != provider_name:
                        continue
                    sfile = self._session_file(acc.key)
                    if not sfile.exists():
                        continue
                    try:
                        pl = await asyncio.to_thread(FileCredentialStore(sfile).load)
                        if session_fingerprint(acc.provider, pl) == fp:
                            matched_key = acc.key
                            break
                    except Exception:
                        continue

            if matched_key is not None:
                refreshed = await self._replace_credentials(
                    accounts[matched_key],
                    payload,
                    auth_method="login",
                    auth_browser=resolved_browser,
                    auth_profile=None,
                )
                updated.append(refreshed)
            else:
                base_label = (
                    provider_name
                    if f"{provider_name}:{provider_name}" not in accounts
                    else f"{provider_name}-login"
                )
                candidate_label = base_label
                suffix = 2
                while f"{provider_name}:{_slugify_label(candidate_label)}" in accounts:
                    candidate_label = f"{base_label}-{suffix}"
                    suffix += 1
                account_key = f"{provider_name}:{_slugify_label(candidate_label)}"
                sfile = self._session_file(account_key)
                await asyncio.to_thread(FileCredentialStore(sfile).save, payload)
                info = await self._persist_new_account(
                    account_key=account_key,
                    provider_name=provider_name,
                    label=candidate_label,
                    default_model=None,
                    default_effort=None,
                    auth_method="login",
                    auth_browser=resolved_browser,
                    auth_profile=None,
                )
                added.append(info)

        for account in updated:
            await self._emit_credentials_updated(account)
        return {"added": added, "updated": updated, "errors": []}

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

        async with self._lock, self._db.resource_lock("accounts"):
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

            return await self._persist_new_account(
                account_key=account_key,
                provider_name=provider_name,
                label=label,
                default_model=default_model,
                default_effort=default_effort,
                auth_method="manual",
                auth_browser=None,
                auth_profile=None,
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
        async with self._lock, self._db.resource_lock("accounts"):
            current = await self.get(account_key)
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
            updated = await self._replace_credentials(
                current,
                payload,
                auth_method="manual" if cookies is not None else "cookies",
                auth_browser=browser if cookies is None else None,
                auth_profile=current.auth_profile if cookies is None else None,
            )
        await self._emit_credentials_updated(updated)
        return updated

    async def rename(self, account_key: str, new_label: str) -> AccountInfo:
        """Update the display label for an account without changing its stable key."""
        cleaned = new_label.strip()
        if not cleaned:
            raise ValidationError("Account label cannot be empty")
        async with self._lock, self._db.resource_lock("accounts"):
            current = await self.get(account_key)
            now = time.time()
            updated = replace(current, label=cleaned, updated_at=now)
            self._account_cache[account_key] = updated
            await self._db.execute(
                "UPDATE accounts SET label = ?, updated_at = ? WHERE key = ?",
                (cleaned, now, account_key),
            )
        await self._events.emit(
            EventNames.ACCOUNT_UPDATED,
            account_key=account_key,
            data={"label": cleaned},
        )
        return updated

    async def verify(self, account_key: str, *, timeout: float = 300.0) -> dict[str, Any]:
        """Verify live session freshness; if stale, re-import using the stored auth provenance."""
        await self.get(account_key)
        provider = await self.provider_for(account_key)
        live_ok = False
        try:
            status = await provider.authenticate()
            checked = await self._apply_session_status(account_key, status)
            state_val = status.state.value if hasattr(status.state, "value") else str(status.state)
            live_ok = state_val == SessionState.AUTHENTICATED.value
        except Exception as exc:
            status = type(
                "_FailedStatus",
                (),
                {"state": SessionState.LOGIN_REQUIRED, "reason": str(exc), "saved": False},
            )()
            checked = await self._apply_session_status(account_key, status)
        if live_ok:
            return {"account": checked, "refreshed": False, "method": None}

        method = checked.auth_method
        if method == "manual":
            return {"account": checked, "refreshed": False, "method": "manual"}

        if method == "login":
            imported = await asyncio.to_thread(
                WebAIAccount.from_login,
                checked.provider,
                browser=checked.auth_browser,
                timeout=timeout,
                id=checked.key,
                name=checked.label,
            )
            used_method = "login"
        else:
            fb_kwargs: dict[str, Any] = {
                "browser": checked.auth_browser,
                "id": checked.key,
                "name": checked.label,
            }
            if checked.auth_profile is not None:
                fb_kwargs["profile"] = checked.auth_profile
            imported = await asyncio.to_thread(
                WebAIAccount.from_browser,
                checked.provider,
                **fb_kwargs,
            )
            used_method = "cookies"

        payload = await asyncio.to_thread(imported.store().load)
        async with self._lock, self._db.resource_lock("accounts"):
            latest = await self.get(account_key)
            refreshed = await self._replace_credentials(
                latest,
                payload,
                auth_method=used_method,
                auth_browser=latest.auth_browser,
                auth_profile=latest.auth_profile if used_method == "cookies" else None,
            )
        await self._emit_credentials_updated(refreshed)
        return {"account": refreshed, "refreshed": True, "method": used_method}

    async def _replace_credentials(
        self,
        current: AccountInfo,
        payload: dict[str, Any],
        *,
        auth_method: str | None = None,
        auth_browser: str | None = None,
        auth_profile: str | None = None,
    ) -> AccountInfo:
        async with self._account_locks.setdefault(current.key, asyncio.Lock()):
            session_file = self._session_file(current.key)
            previous_raw = (
                await asyncio.to_thread(session_file.read_bytes) if session_file.exists() else None
            )
            await asyncio.to_thread(FileCredentialStore(session_file).save, payload)
            existing_provider = self._providers.pop(current.key, None)
            if existing_provider is not None:
                await existing_provider.close()
            resolved_method = auth_method if auth_method is not None else current.auth_method
            resolved_browser = auth_browser if auth_method is not None else current.auth_browser
            resolved_profile = auth_profile if auth_method is not None else current.auth_profile
            try:
                updated = await self._build_and_store_provider(
                    account_key=current.key,
                    provider_name=current.provider,
                    label=current.label,
                    enabled=current.enabled,
                    active_chat_id=current.active_chat_id,
                    default_model=current.default_model,
                    default_effort=current.default_effort,
                    auth_method=resolved_method,
                    auth_browser=resolved_browser,
                    auth_profile=resolved_profile,
                    open_provider=current.enabled,
                )
            except Exception:
                if previous_raw is not None:
                    await asyncio.to_thread(session_file.write_bytes, previous_raw)
                else:
                    await asyncio.to_thread(session_file.unlink, True)
                raise
            await self._db.execute(
                """
                UPDATE accounts
                SET auth_method = ?, auth_browser = ?, auth_profile = ?, updated_at = ?
                WHERE key = ?
                """,
                (
                    resolved_method,
                    resolved_browser,
                    resolved_profile,
                    updated.updated_at,
                    current.key,
                ),
            )
            return updated

    async def _emit_credentials_updated(self, account: AccountInfo) -> None:
        await self._events.emit(
            EventNames.ACCOUNT_AUTH_CHANGED,
            account_key=account.key,
            data={"updated_credentials": True, "authenticated": account.authenticated},
        )

    async def _persist_new_account(
        self,
        *,
        account_key: str,
        provider_name: str,
        label: str,
        default_model: str | None,
        default_effort: str | None,
        auth_method: str | None = None,
        auth_browser: str | None = None,
        auth_profile: str | None = None,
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
            auth_method=auth_method,
            auth_browser=auth_browser,
            auth_profile=auth_profile,
            open_provider=True,
        )
        await self._db.execute(
            """
            INSERT INTO accounts(
                key, provider, label, enabled, active_chat_id, default_model, default_effort,
                auth_method, auth_browser, auth_profile, updated_at
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                provider=excluded.provider,
                label=excluded.label,
                enabled=excluded.enabled,
                default_model=COALESCE(excluded.default_model, accounts.default_model),
                default_effort=COALESCE(excluded.default_effort, accounts.default_effort),
                auth_method=COALESCE(excluded.auth_method, accounts.auth_method),
                auth_browser=COALESCE(excluded.auth_browser, accounts.auth_browser),
                auth_profile=COALESCE(excluded.auth_profile, accounts.auth_profile),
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
                info.auth_method,
                info.auth_browser,
                info.auth_profile,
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
        async with self._lock, self._db.resource_lock("accounts"):
            current = await self.get(account_key)
            if not enabled:
                prov = self._providers.pop(account_key, None)
                if prov is not None:
                    await prov.close()
                updated = replace(current, enabled=False, updated_at=time.time())
            else:
                updated = await self._build_and_store_provider(
                    account_key=current.key,
                    provider_name=current.provider,
                    label=current.label,
                    enabled=True,
                    active_chat_id=current.active_chat_id,
                    default_model=current.default_model,
                    default_effort=current.default_effort,
                    auth_method=current.auth_method,
                    auth_browser=current.auth_browser,
                    auth_profile=current.auth_profile,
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

        def update(conn: sqlite3.Connection) -> tuple[sqlite3.Row, float]:
            row = conn.execute("SELECT * FROM accounts WHERE key = ?", (account_key,)).fetchone()
            if row is None:
                raise NotFoundError(f"Unknown account: {account_key}", code="account_not_found")
            now = time.time()
            conn.execute(
                """
                UPDATE accounts
                SET active_chat_id = COALESCE(?, active_chat_id),
                    default_model = COALESCE(?, default_model),
                    default_effort = COALESCE(?, default_effort),
                    updated_at = ?
                WHERE key = ?
                """,
                (active_chat_id, default_model, default_effort, now, account_key),
            )
            return row, now

        row, now = await self._db.transaction(update)
        current = self._refresh_account(row)
        updated = replace(
            current,
            active_chat_id=current.active_chat_id if active_chat_id is None else active_chat_id,
            default_model=current.default_model if default_model is None else default_model,
            default_effort=current.default_effort if default_effort is None else default_effort,
            updated_at=now,
        )
        self._account_cache[account_key] = updated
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
        async with self._lock, self._db.resource_lock("accounts"):
            provider = await self.provider_for(account_key)
            status = await provider.forget_session()
            session_file = self._session_file(account_key)
            if session_file.exists():
                await asyncio.to_thread(session_file.unlink, True)
            return await self._apply_session_status(account_key, status)

    async def _apply_session_status(self, account_key: str, status: Any) -> AccountInfo:
        current = await self.get(account_key)
        state_val = status.state.value if hasattr(status.state, "value") else str(status.state)
        saved = bool(getattr(status, "saved", False)) or self._session_file(account_key).exists()
        authenticated = state_val == SessionState.AUTHENTICATED.value or (
            state_val == SessionState.UNKNOWN.value and saved
        )
        requires_verification = state_val == SessionState.LOGIN_REQUIRED.value
        updated = replace(
            current,
            authenticated=authenticated,
            requires_verification=requires_verification,
            session_state=state_val,
            reason=getattr(status, "reason", None),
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
        async with self._lock, self._db.resource_lock("accounts"):
            await self.get(account_key)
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
                auth_method=info.auth_method,
                auth_browser=info.auth_browser,
                auth_profile=info.auth_profile,
                open_provider=True,
            )
            return self._providers[account_key]

    async def close(self) -> None:
        """Close all open AsyncWebAIProvider instances deterministically."""
        providers = list(self._providers.values())
        self._providers.clear()
        if providers:
            await asyncio.gather(*(p.close() for p in providers), return_exceptions=True)
