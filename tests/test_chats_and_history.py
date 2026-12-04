"""Unit tests for ChatsService: L1 LRU eviction, temporary chats, paging, sync, branch/move."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, patch

from webaiprovider import TextPart

from siopechat_backend import (
    MessageMetrics,
    MessageRecord,
    PartRecord,
    SiopeBackend,
    WebAIProviderType,
)
from tests.fakes import FakeProviderRegistry


class ChatsAndHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_history_sync_preserves_older_rows_and_concurrent_local_write(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=FakeProviderRegistry()) as backend:
                account = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}
                )
                chat = await backend.chats.create(account.key, title="History")
                for i in range(4):
                    async for _ in backend.messages.send(chat.id, f"Prompt {i}"):
                        pass
                await backend.chats.sync_chat(chat.id, limit=10)
                history = await backend.chats.get_all_messages(chat.id)
                measured = replace(history[-1], metrics=MessageMetrics(duration_seconds=17))
                await backend.chats.save_messages(chat.id, [measured])
                provider = await backend.accounts.provider_for(account.key)
                remote = provider.chats.items[chat.remote_id]
                remote.history[-1]._set_parts([TextPart("corrected", "Updated answer")])
                await backend.chats.evict(chat.id)

                with patch.object(provider.chats, "get", wraps=provider.chats.get) as get_metadata:
                    self.assertTrue(await backend.chats.sync_chat(chat.id, limit=1))
                    self.assertFalse(await backend.chats.sync_chat(chat.id, limit=1))
                    get_metadata.assert_not_awaited()
                synced = await backend.chats.get_all_messages(chat.id)
                self.assertEqual(synced[:-1], history[:-1])
                self.assertEqual(synced[-1].text, "Updated answer")
                self.assertEqual(synced[-1].metrics, measured.metrics)
                trace = PartRecord("tool_1", "tool", "Result", {"tool": "lookup"})
                await backend.chats.save_messages(
                    chat.id, [replace(synced[-1], parts=(trace, *synced[-1].parts))]
                )
                self.assertFalse(await backend.chats.sync_chat(chat.id, limit=1))
                synced = await backend.chats.get_all_messages(chat.id)
                self.assertEqual(synced[-1].parts[0], trace)

                started, release = asyncio.Event(), asyncio.Event()

                async def delayed_history(*_args, **_kwargs):
                    started.set()
                    await release.wait()
                    return remote, remote.history[-1:]

                with patch.object(
                    provider.chats, "get_with_responses", AsyncMock(side_effect=delayed_history)
                ):
                    sync = asyncio.create_task(backend.chats.sync_chat(chat.id, limit=1))
                    await asyncio.wait_for(started.wait(), timeout=2)
                    pending = MessageRecord("pending", chat.id, len(synced), "user", "New prompt")
                    try:
                        await backend.chats.save_messages(chat.id, [pending])
                        remote.history[-1]._set_parts([TextPart("old", "Late snapshot")])
                    finally:
                        release.set()
                    self.assertFalse(await sync)
                self.assertEqual(await backend.chats.get_all_messages(chat.id), (*synced, pending))

    async def test_l1_bounded_eviction_and_windowed_paging(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(
                tmp,
                provider_factory=registry,
                max_open_chats=2,
                history_window_size=3,
            ) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                    label="main",
                )
                c1 = await backend.chats.create(acc.key, title="Chat 1")
                c2 = await backend.chats.create(acc.key, title="Chat 2")
                c3 = await backend.chats.create(acc.key, title="Chat 3")

                self.assertEqual(len(backend.chats.open_chat_ids), 2)
                self.assertNotIn(c1.id, backend.chats.open_chat_ids)
                self.assertIn(c2.id, backend.chats.open_chat_ids)
                self.assertIn(c3.id, backend.chats.open_chat_ids)

                for i in range(5):
                    async for _ in backend.messages.send(c1.id, f"prompt {i}"):
                        pass

                latest_window = await backend.chats.open(c1.id, limit=4)
                self.assertEqual(len(latest_window.messages), 4)
                self.assertTrue(latest_window.has_older)
                self.assertEqual(
                    [m.text for m in latest_window.messages],
                    [
                        "prompt 3",
                        "Echo(prompt 3)",
                        "prompt 4",
                        "Echo(prompt 4)",
                    ],
                )

                older_window = await backend.chats.open(
                    c1.id,
                    limit=4,
                    before_ordinal=latest_window.oldest_ordinal,
                )
                self.assertEqual(len(older_window.messages), 4)
                self.assertEqual(older_window.messages[0].text, "prompt 1")

                self.assertTrue(await backend.chats.evict(c1.id))
                self.assertNotIn(c1.id, backend.chats.open_chat_ids)

    async def test_temporary_chat_never_persisted_to_sqlite(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                temp_chat = await backend.chats.create(acc.key, title="Incognito", temporary=True)
                async for _ in backend.messages.send(temp_chat.id, "ephemeral secret"):
                    pass

                win = await backend.chats.open(temp_chat.id, limit=10)
                self.assertEqual(len(win.messages), 2)

                chat_row = await backend.db.fetch_one(
                    "SELECT id FROM chats WHERE id = ?", (temp_chat.id,)
                )
                msg_rows = await backend.db.fetch_all(
                    "SELECT id FROM messages WHERE chat_id = ?", (temp_chat.id,)
                )
                self.assertIsNone(chat_row)
                self.assertEqual(msg_rows, [])

    async def test_webai_sync_prunes_deleted_chats_and_messages_while_non_webai_preserves(
        self,
    ) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}
                )
                deleted_events: list[str] = []

                async def _on_event(env) -> None:  # type: ignore[no-untyped-def]
                    if env.event.event_type == "chat.deleted" and env.event.chat_id:
                        deleted_events.append(env.event.chat_id)

                sub = await backend.events.subscribe(_on_event)
                del sub
                archived = await backend.chats.create(acc.key, title="Archived")
                async for _ in backend.messages.send(archived.id, "Locally retained"):
                    pass
                await backend.chats.create(acc.key, title="Visible")
                provider = await backend.accounts.provider_for(acc.key)
                del provider.chats.items[archived.remote_id]

                await backend.chats.sync_account(acc.key)
                await asyncio.sleep(0.02)
                # Open/active chat in L1 _open_chats must NOT be pruned during sync
                self.assertIsNotNone(
                    await backend.db.fetch_one("SELECT id FROM chats WHERE id = ?", (archived.id,))
                )
                self.assertNotIn(archived.id, deleted_events)
                await backend.chats.save_messages(
                    archived.id,
                    [MessageRecord("m_extra", archived.id, 99, "assistant", "Completed")],
                )

                # Once evicted from L1 _open_chats, sync prunes it and cascades messages
                await backend.chats.evict(archived.id)
                await backend.chats.sync_account(acc.key)
                await asyncio.sleep(0.02)

                chat_row = await backend.db.fetch_one(
                    "SELECT id FROM chats WHERE id = ?", (archived.id,)
                )
                msg_rows = await backend.db.fetch_all(
                    "SELECT id FROM messages WHERE chat_id = ?", (archived.id,)
                )
                self.assertIsNone(chat_row)
                self.assertEqual(msg_rows, [])
                self.assertIn(archived.id, deleted_events)
                self.assertIsNone(backend.chats._open_chats.peek(archived.id))

                # Non-WebAI (e.g. future API) providers must preserve local chats & messages
                api_acc_key = "openai_api:key1"
                await backend.db.execute(
                    """
                    INSERT INTO accounts(key, provider, label, enabled, updated_at)
                    VALUES(?, ?, ?, 1, 1.0)
                    """,
                    (api_acc_key, "openai_api", "API"),
                )
                api_chat_id = f"{api_acc_key}::r1"
                await backend.db.execute(
                    "INSERT INTO chats(id, account_key, remote_id, title, updated_at, synced_at) VALUES(?, ?, 'r1', 'Local API', 1.0, 1.0)",
                    (api_chat_id, api_acc_key),
                )
                await backend.db.execute(
                    "INSERT INTO messages(id, chat_id, ordinal, role, text, created_at) VALUES('m1', ?, 0, 'user', 'Keep me', 1.0)",
                    (api_chat_id,),
                )
                await backend.chats._persist_synced_chats_diff(
                    api_acc_key, [], prune=True, prune_archived=False
                )
                self.assertIsNotNone(
                    await backend.db.fetch_one("SELECT id FROM chats WHERE id = ?", (api_chat_id,))
                )
                self.assertEqual(
                    len(
                        await backend.db.fetch_all(
                            "SELECT id FROM messages WHERE chat_id = ?", (api_chat_id,)
                        )
                    ),
                    1,
                )

    async def test_sync_branch_rename_move_and_delete(self) -> None:
        registry = FakeProviderRegistry(list_delay=0.02)
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                proj = await backend.projects.create(acc.key, "Workspace")
                chat = await backend.chats.create(acc.key, title="Original")
                assistant_id: str | None = None
                async for upd in backend.messages.send(chat.id, "hello"):
                    if upd.kind == "completed" and upd.message is not None:
                        assistant_id = upd.message.id
                assert assistant_id is not None

                renamed = await backend.chats.rename(chat.id, "Renamed")
                self.assertEqual(renamed.title, "Renamed")

                moved = await backend.chats.move_to_project(chat.id, proj.id)
                self.assertEqual(moved.project_id, proj.id)

                branched = await backend.chats.branch(chat.id, assistant_id, title="Side Branch")
                self.assertEqual(branched.title, "Side Branch")

                page1 = await backend.chats.list(acc.key, limit=10, sync=True)
                page2 = await backend.chats.list(acc.key, limit=10, sync=True)
                await asyncio.sleep(0.06)
                self.assertGreaterEqual(len(page1.items) + len(page2.items), 2)

                await backend.chats.delete(branched.id)
                row = await backend.db.fetch_one(
                    "SELECT id FROM chats WHERE id = ?", (branched.id,)
                )
                self.assertIsNone(row)

    async def test_pending_branch_binds_on_first_confirmed_reply(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=FakeProviderRegistry()) as backend:
                account = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}
                )
                chat = await backend.chats.create(account.key)
                async for _ in backend.messages.send(chat.id, "Original"):
                    pass
                reply = (await backend.chats.get_all_messages(chat.id))[-1]
                provider = await backend.accounts.provider_for(account.key)
                remote = provider.chats.items[chat.remote_id]
                draft = await provider.chats.create(title="Draft")
                draft.remote_id = "branch_pending"
                with patch.object(remote.by_id[reply.id], "branch", return_value=draft):
                    branch = await backend.chats.branch(chat.id, reply.id)
                self.assertIsNone(branch.remote_id)

                create = draft.responses.create

                async def confirm(*args, **kwargs):
                    draft.remote_id = draft.id
                    return await create(*args, **kwargs)

                with patch.object(draft.responses, "create", side_effect=confirm):
                    async for _ in backend.messages.send(branch.id, "First reply"):
                        pass
                await backend.chats.sync_account(account.key)
                await backend.chats.evict(branch.id)
                self.assertEqual((await backend.chats.get_summary(branch.id)).remote_id, draft.id)
                chats = await backend.chats.list(account.key)
                self.assertEqual(
                    [item.id for item in chats.items if item.remote_id == draft.id], [branch.id]
                )

    async def test_client_uuid_handle_creates_local_draft_and_binds_without_duplicates(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=FakeProviderRegistry()) as backend:
                account = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}
                )
                proj = await backend.projects.create(account.key, "Work")
                provider = await backend.accounts.provider_for(account.key)

                # Simulate real webaiprovider handle: non-None client UUID `.id`, None `.remote_id` until send
                draft = await provider.chats.create(title="Draft Title", project=proj.remote_id)
                server_remote_id = draft.id
                draft.id = "client-uuid-9999"
                draft.remote_id = None
                draft.title = "Draft Title"

                orig_resp_create = draft.responses.create

                async def confirm_on_send(*args, **kwargs):
                    draft.remote_id = server_remote_id
                    draft.title = "Server Generated Title"
                    return await orig_resp_create(*args, **kwargs)

                with patch.object(provider.chats, "create", return_value=draft):
                    chat = await backend.chats.create(
                        account.key, title="Draft Title", project_id=proj.id
                    )

                self.assertIn("::local_", chat.id)
                self.assertIsNone(chat.remote_id)
                self.assertEqual(chat.project_id, proj.id)

                with patch.object(draft.responses, "create", side_effect=confirm_on_send):
                    async for _ in backend.messages.send(chat.id, "Hello project"):
                        pass

                bound = await backend.chats.get_summary(chat.id)
                self.assertEqual(bound.remote_id, server_remote_id)
                self.assertEqual(bound.project_id, proj.id)
                self.assertEqual(bound.title, "Server Generated Title")

                await backend.chats.sync_account(account.key)
                all_chats = (await backend.chats.list(account.key, limit=100)).items
                matching = [item for item in all_chats if item.remote_id == server_remote_id]
                self.assertEqual([item.id for item in matching], [chat.id])
                self.assertEqual(matching[0].project_id, proj.id)


if __name__ == "__main__":
    unittest.main()
