"""Unit tests for ChatsService: L1 LRU eviction, temporary chats, paging, sync, branch/move."""

from __future__ import annotations

import asyncio
import tempfile
import unittest

from siopechat_backend import SiopeBackend, WebAIProviderType
from tests.fakes import FakeProviderRegistry


class ChatsAndHistoryTests(unittest.IsolatedAsyncioTestCase):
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

    async def test_short_remote_listing_preserves_archived_messages(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}
                )
                archived = await backend.chats.create(acc.key, title="Archived")
                async for _ in backend.messages.send(archived.id, "Locally retained"):
                    pass
                await backend.chats.create(acc.key, title="Visible")
                provider = await backend.accounts.provider_for(acc.key)
                del provider.chats.items[archived.remote_id]

                await backend.chats.sync_account(acc.key)
                await backend.chats.evict(archived.id)
                window = await backend.chats.open(archived.id, auto_prepare=False)
                self.assertEqual(
                    [message.text for message in window.messages],
                    ["Locally retained", "Echo(Locally retained)"],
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


if __name__ == "__main__":
    unittest.main()
