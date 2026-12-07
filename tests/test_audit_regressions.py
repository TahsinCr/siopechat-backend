"""Regression tests covering all audit findings fixed in siopechat-backend."""

from __future__ import annotations

import asyncio
import os
import stat
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from webaiprovider.errors import RemoteNotFound

from siopechat_backend import (
    AppPaths,
    ArtifactRecord,
    BackendError,
    MessageRecord,
    NotFoundError,
    PartRecord,
    SiopeBackend,
    ValidationError,
    WebAIProviderType,
)
from tests.fakes import FakeProviderRegistry


class BackendAuditRegressionsTests(unittest.IsolatedAsyncioTestCase):
    async def test_partial_or_accessible_remote_list_does_not_prune_local_archive(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok"}
                )
                c1 = await backend.chats.create(acc.key, title="Keep 1")
                c2 = await backend.chats.create(acc.key, title="Keep 2")
                async for _ in backend.messages.send(c1.id, "msg 1"):
                    pass
                async for _ in backend.messages.send(c2.id, "msg 2"):
                    pass
                await asyncio.sleep(0.02)
                await backend.chats.evict(c1.id)
                await backend.chats.evict(c2.id)

                prov = registry.created[acc.key]
                assert c1.remote_id and c2.remote_id
                orig_list = prov.chats.list

                async def _partial_list(*, limit: int | None = None) -> list[object]:
                    items = await orig_list(limit=limit)
                    return [items[0]]

                prov.chats.list = _partial_list  # type: ignore[method-assign]

                # Partial list shorter than limit=10 must NOT prune c2
                await backend.chats.sync_account(acc.key, limit=10)
                self.assertEqual(len(await backend.chats.get_all_messages(c2.id)), 2)

                # Even with limit=None, still-accessible c2 via chats.get must NOT prune
                await backend.chats.sync_account(acc.key, limit=None)
                self.assertEqual(len(await backend.chats.get_all_messages(c2.id)), 2)

                async def _missing_while_writing(*_args, **_kwargs):
                    await backend.chats.save_messages(
                        c2.id, [MessageRecord("concurrent", c2.id, 3, "user", "keep new write")]
                    )
                    raise RemoteNotFound("Missing on provider")

                with patch.object(prov.chats, "get", side_effect=_missing_while_writing):
                    await backend.chats.sync_account(acc.key, limit=None)
                self.assertEqual(
                    (await backend.chats.get_all_messages(c2.id))[-1].text, "keep new write"
                )

                # Once actually gone from remote provider, limit=None sync prunes c2
                await asyncio.sleep(0.02)
                await backend.chats.evict(c2.id)
                del prov.chats.items[c2.remote_id]
                await backend.chats.sync_account(acc.key, limit=None)
                with self.assertRaises(NotFoundError):
                    await backend.chats.get_summary(c2.id)

    async def test_long_shared_prefix_accounts_use_distinct_session_files(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                prefix = "a" * 185
                a1 = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok1"},
                    label=f"{prefix}_one",
                )
                a2 = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok2"},
                    label=f"{prefix}_two",
                )
                p1 = backend.accounts._session_file(a1.key)
                p2 = backend.accounts._session_file(a2.key)
                self.assertNotEqual(p1, p2)
                self.assertTrue(p1.exists())
                self.assertTrue(p2.exists())
                self.assertEqual(
                    backend.accounts._session_file("chatgpt:personal").name,
                    "chatgpt__personal.json",
                )

    async def test_concurrent_downloads_do_not_collide_and_cleanup_on_failure(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok"}
                )
                chat = await backend.chats.create(acc.key, title="Downloads")
                art1 = ArtifactRecord(
                    id="a1",
                    kind="file",
                    title="report.txt",
                    name="report.txt",
                    mime_type="text/plain",
                    download_url="a1",
                )
                art2 = ArtifactRecord(
                    id="a2",
                    kind="file",
                    title="report.txt",
                    name="report.txt",
                    mime_type="text/plain",
                    download_url="a2",
                )
                await backend.chats.save_messages(
                    chat.id,
                    [
                        MessageRecord(
                            id="m1",
                            chat_id=chat.id,
                            ordinal=0,
                            role="assistant",
                            text="here",
                            artifacts=(art1, art2),
                        )
                    ],
                )

                arrived = 0
                both_arrived = asyncio.Event()
                _, handle = await backend.chats.ensure_handle(chat.id)
                payloads = {"a1": b"first", "a2": b"second"}

                async def _slow_download(target_arg: object) -> bytes:
                    nonlocal arrived
                    arrived += 1
                    if arrived == 2:
                        both_arrived.set()
                    await both_arrived.wait()
                    return payloads[str(target_arg)]

                handle.download = _slow_download  # type: ignore[method-assign]
                r1, r2 = await asyncio.gather(
                    backend.downloads.download_artifact(chat.id, art1),
                    backend.downloads.download_artifact(chat.id, art2),
                )
                self.assertNotEqual(r1.path, r2.path)
                self.assertEqual(
                    {Path(r1.path).read_bytes(), Path(r2.path).read_bytes()},
                    {b"first", b"second"},
                )

                # Failed download removes pre-reserved empty placeholder
                async def _failing_download(target_arg: object) -> bytes:
                    del target_arg
                    raise RuntimeError("boom")

                handle.download = _failing_download  # type: ignore[method-assign]
                before = set(backend.paths.downloads_dir.iterdir())
                with self.assertRaises(RuntimeError):
                    await backend.downloads.download_artifact(chat.id, art1)
                self.assertEqual(set(backend.paths.downloads_dir.iterdir()), before)

                started = asyncio.Event()

                async def _cancelled_download(_target: object) -> bytes:
                    started.set()
                    await asyncio.Future()
                    raise AssertionError("unreachable")

                handle.download = _cancelled_download  # type: ignore[method-assign]
                pending = asyncio.create_task(backend.downloads.download_artifact(chat.id, art1))
                await asyncio.wait_for(started.wait(), 2)
                pending.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await pending
                self.assertEqual(set(backend.paths.downloads_dir.iterdir()), before)

    async def test_edit_updates_user_turn_and_retry_places_reply_in_order(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok"}
                )
                chat = await backend.chats.create(acc.key, title="Turns")
                async for _ in backend.messages.send(chat.id, "first prompt"):
                    pass
                async for _ in backend.messages.send(chat.id, "second prompt"):
                    pass
                msgs = await backend.chats.get_all_messages(chat.id)
                self.assertEqual(len(msgs), 4)
                u1, a1 = msgs[0], msgs[1]

                # Retry turn 1 (from middle of history): regenerated reply lands at ordinal 1
                async for _ in backend.messages.retry(chat.id, a1.id):
                    pass
                after_retry = await backend.chats.get_all_messages(chat.id)
                self.assertEqual([m.ordinal for m in after_retry], [0, 1])
                self.assertEqual(after_retry[0].text, "first prompt")
                self.assertIn("Echo(retried:", after_retry[1].text)

                # Edit user message: user text & parts update cleanly
                async for _ in backend.messages.edit(chat.id, u1.id, "edited prompt"):
                    pass
                after_edit = await backend.chats.get_all_messages(chat.id)
                self.assertEqual([m.ordinal for m in after_edit], [0, 1])
                self.assertEqual(after_edit[0].text, "edited prompt")
                self.assertEqual(
                    after_edit[0].parts,
                    (PartRecord(id="text", kind="text", text="edited prompt"),),
                )
                self.assertEqual(after_edit[1].text, "Echo(edited:edited prompt)")

    async def test_move_to_project_enforces_account_ownership(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc_a = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok-a"}, label="acc-a"
                )
                acc_b = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok-b"}, label="acc-b"
                )
                chat_a = await backend.chats.create(acc_a.key, title="Chat A")
                proj_b = await backend.projects.create(acc_b.key, "Project B")

                with self.assertRaises(ValidationError) as ctx:
                    await backend.chats.move_to_project(chat_a.id, proj_b.id)
                self.assertEqual(ctx.exception.code, "project_account_mismatch")

                with self.assertRaises(NotFoundError) as nf_ctx:
                    await backend.chats.move_to_project(chat_a.id, "nonexistent_proj")
                self.assertEqual(nf_ctx.exception.code, "project_not_found")

    async def test_temporary_chat_survives_lru_eviction(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(
                tmp, provider_factory=registry, max_open_chats=2
            ) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok"}
                )
                temp = await backend.chats.create(acc.key, title="Temp", temporary=True)
                async for _ in backend.messages.send(temp.id, "ephemeral"):
                    pass
                for i in range(4):
                    c = await backend.chats.create(acc.key, title=f"Persist {i}")
                    await backend.chats.open(c.id)

                win = await backend.chats.open(temp.id)
                self.assertEqual([m.text for m in win.messages], ["ephemeral", "Echo(ephemeral)"])
                self.assertEqual(len(await backend.chats.get_all_messages(temp.id)), 2)

    async def test_sync_account_and_sync_all_raise_on_total_failure(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok"}
                )
                prov = registry.created[acc.key]

                async def _boom(*_args: object, **_kwargs: object) -> object:
                    raise RuntimeError("offline")

                prov.models.list = _boom  # type: ignore[method-assign]
                prov.models.refresh = _boom  # type: ignore[method-assign]
                prov.projects.list = _boom  # type: ignore[method-assign]
                prov.chats.list = _boom  # type: ignore[method-assign]

                with self.assertRaises(BackendError) as ctx:
                    await backend.sync_account(acc.key)
                self.assertEqual(ctx.exception.code, "sync_failed")

                with self.assertRaises(BackendError) as all_ctx:
                    await backend.sync_all()
                self.assertEqual(all_ctx.exception.code, "sync_failed")

    async def test_sqlite_close_remains_retryable_after_cancellation(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            backend = await SiopeBackend.open(tmp, provider_factory=registry)
            db = backend.db
            orig_close_sync = db._close_sync
            entered = threading.Event()
            release = threading.Event()

            def _slow_close_sync() -> None:
                entered.set()
                release.wait(timeout=2.0)
                orig_close_sync()

            with patch.object(db, "_close_sync", _slow_close_sync):
                task = asyncio.create_task(db.close())
                await asyncio.to_thread(entered.wait, 2.0)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                release.set()
                await db.close()
                self.assertFalse(db.is_open)
                self.assertIsNone(db._executor)

    async def test_export_preserves_existing_directory_permissions(self) -> None:
        if os.name != "posix":
            self.skipTest("POSIX mode bits only")
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok"}
                )
                chat = await backend.chats.create(acc.key, title="Export Perms")
                async for _ in backend.messages.send(chat.id, "hello"):
                    pass
                export_dir = Path(tmp) / "shared_export"
                export_dir.mkdir(mode=0o755)
                os.chmod(export_dir, 0o755)

                out = await backend.downloads.export_chat(
                    chat.id, fmt="markdown", destination=export_dir
                )
                self.assertTrue(out.exists())
                self.assertEqual(stat.S_IMODE(export_dir.stat().st_mode), 0o755)

    async def test_search_turkish_case_and_literal_like_wildcards(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok"}
                )
                await backend.chats.create(acc.key, title="Büyük ŞEHİR Planı")
                await backend.chats.create(acc.key, title="100% Tamamlandı")
                await backend.chats.create(acc.key, title="dosya_adi")
                await backend.chats.create(acc.key, title="Düz Başlık")

                tr_hits = await backend.search.query("şehir", scope="chats")
                self.assertEqual([h.title for h in tr_hits], ["Büyük ŞEHİR Planı"])

                pct_hits = await backend.search.query("%", scope="chats")
                self.assertEqual([h.title for h in pct_hits], ["100% Tamamlandı"])

                und_hits = await backend.search.query("_", scope="chats")
                self.assertEqual([h.title for h in und_hits], ["dosya_adi"])

    async def test_settings_update_coerces_types_and_rejects_bool_for_int(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                updated = await backend.settings.update(
                    max_open_chats="7",  # type: ignore[arg-type]
                    history_window_size="30",  # type: ignore[arg-type]
                    model_cache_ttl_seconds="12.5",  # type: ignore[arg-type]
                    tool_timeout_seconds="15",  # type: ignore[arg-type]
                    auto_sync_chats=False,
                    check_updates_on_start=False,
                )
                self.assertIs(type(updated.max_open_chats), int)
                self.assertEqual(updated.max_open_chats, 7)
                self.assertIs(type(updated.history_window_size), int)
                self.assertEqual(updated.history_window_size, 30)
                self.assertIs(type(updated.model_cache_ttl_seconds), float)
                self.assertEqual(updated.model_cache_ttl_seconds, 12.5)
                self.assertFalse(updated.auto_sync_chats)
                self.assertFalse(updated.check_updates_on_start)

                with self.assertRaises(ValidationError):
                    await backend.settings.update(max_open_chats=True)  # type: ignore[arg-type]

    def test_portable_paths_resolve_to_portable_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "SIOPECHAT_PORTABLE": "1",
                "SIOPECHAT_PORTABLE_ROOT": tmp,
            }
            with patch.dict(os.environ, env, clear=True):
                paths = AppPaths.resolve()
            self.assertEqual(paths.data_dir, Path(tmp).resolve() / ".siopechat" / "data")

    async def test_auth_from_browser_uses_default_browser_and_dedupes_headers_cookie(
        self,
    ) -> None:
        from types import SimpleNamespace

        from siopechat_backend import BrowserProfileInfo, DuplicateSessionError

        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                seen_browsers: list[str | None] = []
                clearance_seq = 0

                def _fake_list_profiles(
                    browser: str | None = None,
                ) -> tuple[BrowserProfileInfo, ...]:
                    if browser == "brave-origin":
                        return (
                            BrowserProfileInfo(
                                browser="brave-origin",
                                family="chromium",
                                cookie_backend="chromium",
                                profile_id="Default",
                                profile_name="Kişisel",
                                is_default=True,
                            ),
                        )
                    return (
                        BrowserProfileInfo(
                            browser="brave-origin",
                            family="chromium",
                            cookie_backend="chromium",
                            profile_id="Default",
                            profile_name="Kişisel",
                            is_default=True,
                        ),
                        BrowserProfileInfo(
                            browser="chrome",
                            family="chromium",
                            cookie_backend="chromium",
                            profile_id="Default",
                            profile_name="Work",
                            is_default=True,
                        ),
                    )

                def _fake_from_browser(
                    prov: str,
                    *,
                    browser: str | None = None,
                    profile: str | None = None,
                    id: str = "",
                    name: str = "",
                ) -> object:
                    nonlocal clearance_seq
                    del profile, id, name
                    seen_browsers.append(browser)
                    if prov != "chatgpt":
                        raise RuntimeError("no session")
                    clearance_seq += 1
                    payload = {
                        "headers": {
                            "Cookie": (
                                "__Secure-next-auth.session-token.0=tok_part_0; "
                                "__Secure-next-auth.session-token.1=tok_part_1; "
                                f"cf_clearance=cf_{clearance_seq}; oai-did=did_{clearance_seq}"
                            )
                        },
                        "url": "https://chatgpt.com",
                        "version": 1,
                    }
                    return SimpleNamespace(store=lambda: SimpleNamespace(load=lambda: payload))

                with (
                    patch(
                        "siopechat_backend.services.accounts.default_browser",
                        return_value="brave-origin",
                    ),
                    patch.object(
                        backend.accounts, "list_browser_profiles", side_effect=_fake_list_profiles
                    ),
                    patch(
                        "siopechat_backend.services.accounts.WebAIAccount.from_browser",
                        side_effect=_fake_from_browser,
                    ),
                ):
                    first = await backend.accounts.auth_from_browser("all")
                    self.assertEqual(len(first["added"]), 1)
                    self.assertEqual(first["added"][0].key, "chatgpt:chatgpt")
                    self.assertTrue(all(b == "brave-origin" for b in seen_browsers))

                    # Second /auth with rotated cf_clearance must update without adding duplicates
                    second = await backend.accounts.auth_from_browser("all")
                    self.assertEqual(second["added"], [])
                    self.assertEqual(len(second["updated"]), 1)
                    self.assertEqual(second["updated"][0].key, "chatgpt:chatgpt")

                    # Explicit account-add must raise DuplicateSessionError naming existing account
                    with self.assertRaises(DuplicateSessionError) as dup_ctx:
                        await backend.accounts.add_from_browser(
                            "chatgpt", browser="brave-origin", label="second"
                        )
                    self.assertEqual(dup_ctx.exception.existing_account_key, "chatgpt:chatgpt")

    async def test_auth_with_login_rename_verify_and_provenance(self) -> None:
        from types import SimpleNamespace

        from webaiprovider.accounts import SessionState, SessionStatus

        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                with self.assertRaises(ValidationError):
                    await backend.accounts.auth_with_login("all")

                # Add via temporary-profile CDP login
                login_payload = {"sessionKey": "sk-login-1"}
                with patch(
                    "siopechat_backend.services.accounts.WebAIAccount.from_login",
                    return_value=SimpleNamespace(
                        store=lambda: SimpleNamespace(load=lambda: login_payload)
                    ),
                ):
                    res1 = await backend.accounts.auth_with_login("claude", browser="edge")
                self.assertEqual(len(res1["added"]), 1)
                acc = res1["added"][0]
                self.assertEqual(acc.key, "claude:claude")
                self.assertEqual(acc.auth_method, "login")
                self.assertEqual(acc.auth_browser, "edge")
                self.assertIsNone(acc.auth_profile)

                # Repeat login with identical session updates without adding duplicate
                with patch(
                    "siopechat_backend.services.accounts.WebAIAccount.from_login",
                    return_value=SimpleNamespace(
                        store=lambda: SimpleNamespace(load=lambda: {"sessionKey": "sk-login-1"})
                    ),
                ):
                    res2 = await backend.accounts.auth_with_login("claude", browser="edge")
                self.assertEqual(res2["added"], [])
                self.assertEqual(len(res2["updated"]), 1)

                # Rename keeps key stable and updates label
                chat = await backend.chats.create(acc.key, title="Keep Me")
                renamed = await backend.accounts.rename(acc.key, "My Claude")
                self.assertEqual(renamed.key, acc.key)
                self.assertEqual(renamed.label, "My Claude")
                fetched = await backend.accounts.get(acc.key)
                self.assertEqual(fetched.label, "My Claude")
                self.assertEqual((await backend.chats.get_summary(chat.id)).account_key, acc.key)

                # verify(): fresh returns refreshed=False without invoking browser
                fresh = await backend.accounts.verify(acc.key)
                self.assertFalse(fresh["refreshed"])
                self.assertIsNone(fresh["method"])

                # verify(): stale login account invokes from_login with stored browser
                prov = await backend.accounts.provider_for(acc.key)
                prov.authenticate = lambda: __import__("asyncio").sleep(  # type: ignore[method-assign]
                    0, result=SessionStatus(SessionState.LOGIN_REQUIRED, reason="expired")
                )
                with patch(
                    "siopechat_backend.services.accounts.WebAIAccount.from_login",
                    return_value=SimpleNamespace(
                        store=lambda: SimpleNamespace(load=lambda: {"sessionKey": "sk-login-2"})
                    ),
                ) as mock_from_login:
                    refreshed = await backend.accounts.verify(acc.key)
                self.assertTrue(refreshed["refreshed"])
                self.assertEqual(refreshed["method"], "login")
                mock_from_login.assert_called_once()
                self.assertEqual(mock_from_login.call_args.kwargs["browser"], "edge")

                # manual JSON account stays manual when stale
                manual_acc = await backend.accounts.add_from_cookies(
                    "grok", {"sso": "sso-manual"}, label="manual"
                )
                self.assertEqual(manual_acc.auth_method, "manual")
                mprov = await backend.accounts.provider_for(manual_acc.key)
                mprov.authenticate = lambda: __import__("asyncio").sleep(  # type: ignore[method-assign]
                    0, result=SessionStatus(SessionState.LOGIN_REQUIRED, reason="expired")
                )
                manual_res = await backend.accounts.verify(manual_acc.key)
                self.assertFalse(manual_res["refreshed"])
                self.assertEqual(manual_res["method"], "manual")

                # cookies-imported account uses stored browser/profile when stale
                with patch(
                    "siopechat_backend.services.accounts.WebAIAccount.from_browser",
                    return_value=SimpleNamespace(
                        store=lambda: SimpleNamespace(load=lambda: {"__Secure-1PSID": "gem-1"})
                    ),
                ):
                    cookie_acc = await backend.accounts.add_from_browser(
                        "gemini", label="work", browser="brave", profile="Profile 1"
                    )
                self.assertEqual(cookie_acc.auth_method, "cookies")
                self.assertEqual(cookie_acc.auth_browser, "brave")
                self.assertEqual(cookie_acc.auth_profile, "Profile 1")
                gprov = await backend.accounts.provider_for(cookie_acc.key)
                gprov.authenticate = lambda: __import__("asyncio").sleep(  # type: ignore[method-assign]
                    0, result=SessionStatus(SessionState.LOGIN_REQUIRED, reason="expired")
                )
                with patch(
                    "siopechat_backend.services.accounts.WebAIAccount.from_browser",
                    return_value=SimpleNamespace(
                        store=lambda: SimpleNamespace(load=lambda: {"__Secure-1PSID": "gem-2"})
                    ),
                ) as mock_from_browser:
                    cookie_res = await backend.accounts.verify(cookie_acc.key)
                self.assertTrue(cookie_res["refreshed"])
                self.assertEqual(cookie_res["method"], "cookies")
                self.assertEqual(mock_from_browser.call_args.kwargs["browser"], "brave")
                self.assertEqual(mock_from_browser.call_args.kwargs["profile"], "Profile 1")

    async def test_windowed_get_messages_project_search_limit_none_and_account_resolve(
        self,
    ) -> None:
        from siopechat_backend import NotFoundError

        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "tok1"}, label="primary"
                )
                acc2 = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CLAUDE, {"session": "tok2"}, label="work"
                )
                self.assertEqual((await backend.accounts.resolve()).key, acc.key)
                self.assertEqual((await backend.accounts.resolve(provider="claude")).key, acc2.key)
                self.assertEqual((await backend.accounts.resolve("WORK")).key, acc2.key)
                with self.assertRaises(NotFoundError):
                    await backend.accounts.resolve("missing")

                proj = await backend.projects.create(
                    acc.key, "Architecture Specs", instructions="Keep responses ultra-concise."
                )
                c1 = await backend.chats.create(acc.key, title="Chat One", project_id=proj.id)
                await backend.chats.create(acc.key, title="Chat Two")
                async for _ in backend.messages.send(c1.id, "first prompt"):
                    pass
                async for _ in backend.messages.send(c1.id, "second prompt"):
                    pass
                async for _ in backend.messages.send(c1.id, "third prompt"):
                    pass

                # ChatsService.list(limit=None) returns all persisted chats cleanly
                all_page = await backend.chats.list(acc.key, limit=None, sync=False)
                self.assertEqual(len(all_page.items), 2)
                self.assertFalse(all_page.has_more)

                # ChatsService.get_messages supports tail, head, ordinal bounds, and roles
                tail_msgs, total = await backend.chats.get_messages(c1.id, tail=2)
                self.assertEqual(total, 6)
                self.assertEqual([m.ordinal for m in tail_msgs], [4, 5])

                head_msgs, total_head = await backend.chats.get_messages(c1.id, head=2)
                self.assertEqual(total_head, 6)
                self.assertEqual([m.ordinal for m in head_msgs], [0, 1])

                sliced, total_slice = await backend.chats.get_messages(
                    c1.id, from_ordinal=1, to_ordinal=5, roles=("user",)
                )
                self.assertEqual(total_slice, 2)
                self.assertEqual([m.ordinal for m in sliced], [2, 4])

                # SearchService.query supports scope="projects" and limit=None
                proj_hits = await backend.search.query(
                    "ultra-concise", scope="projects", account_key=acc.key, limit=None
                )
                self.assertEqual(len(proj_hits), 1)
                self.assertEqual(proj_hits[0].kind, "project")
                self.assertEqual(proj_hits[0].id, proj.id)

    async def test_auth_from_browser_isolates_provider_open_errors_and_dedupes_rotated_profile(
        self,
    ) -> None:
        from types import SimpleNamespace

        from siopechat_backend import BrowserProfileInfo

        registry = FakeProviderRegistry()
        fail_open_providers: set[str] = {"claude"}

        def _factory(account: object) -> object:
            prov = registry(account)
            if account.provider in fail_open_providers:
                orig_open = prov.open

                async def _failing_open() -> None:
                    raise RuntimeError("Provider denied access (HTTP 403)")

                prov.open = _failing_open  # type: ignore[method-assign]
                del orig_open
            return prov

        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=_factory) as backend:
                profiles = (
                    BrowserProfileInfo(
                        browser="brave-origin",
                        profile_id="Default",
                        profile_name="Personal",
                        family="chromium",
                        cookie_backend="brave",
                        is_default=True,
                    ),
                )
                token_seq = 0

                def _fake_list_profiles(
                    browser: str | None = None,
                ) -> tuple[BrowserProfileInfo, ...]:
                    del browser
                    return profiles

                def _fake_from_browser(
                    prov: str,
                    *,
                    browser: str | None = None,
                    profile: str | None = None,
                    id: str = "",
                    name: str = "",
                ) -> object:
                    nonlocal token_seq
                    del browser, id, name
                    token_seq += 1
                    if prov == "chatgpt":
                        payload = {
                            "headers": {
                                "Cookie": (
                                    f"__Secure-next-auth.session-token.0=rot_{profile}_{token_seq}; "
                                    f"__Secure-next-auth.session-token.1=rot2_{profile}_{token_seq}"
                                )
                            },
                            "url": "https://chatgpt.com",
                            "version": 1,
                        }
                    elif prov == "claude":
                        payload = {"sessionKey": f"sk-claude-{token_seq}"}
                    elif prov == "gemini":
                        payload = {
                            "__Secure-1PSID": f"psid_{profile}_{token_seq}",
                            "__Secure-3PSID": f"psid3_{profile}_{token_seq}",
                        }
                    else:
                        payload = {"sso": f"sso_{profile}_{token_seq}"}
                    return SimpleNamespace(store=lambda: SimpleNamespace(load=lambda: payload))

                with (
                    patch(
                        "siopechat_backend.services.accounts.default_browser",
                        return_value="brave-origin",
                    ),
                    patch.object(
                        backend.accounts, "list_browser_profiles", side_effect=_fake_list_profiles
                    ),
                    patch(
                        "siopechat_backend.services.accounts.WebAIAccount.from_browser",
                        side_effect=_fake_from_browser,
                    ),
                ):
                    # 1. Claude HTTP 403 during open() must NOT abort Gemini/Grok in /auth (all)
                    first = await backend.accounts.auth_from_browser("all")
                    self.assertEqual(
                        [a.key for a in first["added"]],
                        ["chatgpt:chatgpt", "gemini:gemini", "grok:grok"],
                    )
                    self.assertEqual(first["updated"], [])
                    self.assertTrue(
                        any("claude" in err and "403" in err for err in first["errors"])
                    )
                    # No orphaned session file left for failed claude
                    self.assertFalse(backend.accounts._session_file("claude:claude").exists())

                    # 2. Repeated /auth and /auth chatgpt with ROTATED session tokens from the
                    #    same (browser, profile) must update in place, never create duplicates
                    second = await backend.accounts.auth_from_browser("all")
                    self.assertEqual(second["added"], [])
                    self.assertEqual(
                        [a.key for a in second["updated"]],
                        ["chatgpt:chatgpt", "gemini:gemini", "grok:grok"],
                    )

                    third = await backend.accounts.auth_from_browser("chatgpt")
                    self.assertEqual(third["added"], [])
                    self.assertEqual([a.key for a in third["updated"]], ["chatgpt:chatgpt"])
                    self.assertEqual(
                        [a.key for a in await backend.accounts.list()],
                        ["chatgpt:chatgpt", "gemini:gemini", "grok:grok"],
                    )

                    # 3. A genuinely different browser profile must still be added as a second account
                    profiles = (
                        BrowserProfileInfo(
                            browser="brave-origin",
                            profile_id="Default",
                            profile_name="Personal",
                            family="chromium",
                            cookie_backend="brave",
                            is_default=True,
                        ),
                        BrowserProfileInfo(
                            browser="brave-origin",
                            profile_id="Profile 1",
                            profile_name="Work",
                            family="chromium",
                            cookie_backend="brave",
                            is_default=False,
                        ),
                    )
                    fourth = await backend.accounts.auth_from_browser("chatgpt")
                    self.assertEqual([a.key for a in fourth["added"]], ["chatgpt:chatgpt-Work"])
                    self.assertEqual([a.key for a in fourth["updated"]], ["chatgpt:chatgpt"])

                    # 4. If refreshing an existing account fails open(), previous session file is restored
                    before_bytes = backend.accounts._session_file("chatgpt:chatgpt").read_bytes()
                    fail_open_providers.add("chatgpt")
                    fifth = await backend.accounts.auth_from_browser(
                        "chatgpt", browser="brave-origin", profile="Default"
                    )
                    self.assertEqual(fifth["added"], [])
                    self.assertEqual(fifth["updated"], [])
                    self.assertTrue(
                        any("chatgpt" in err and "403" in err for err in fifth["errors"])
                    )
                    self.assertEqual(
                        backend.accounts._session_file("chatgpt:chatgpt").read_bytes(),
                        before_bytes,
                    )


if __name__ == "__main__":
    unittest.main()
