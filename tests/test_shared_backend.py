"""Exercise shared storage with independently opened backends and separate processes."""

from __future__ import annotations

import asyncio
import multiprocessing
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

from siopechat_backend import (
    MessageRecord,
    NotFoundError,
    SiopeBackend,
    ValidationError,
    WebAIProviderType,
)
from tests.fakes import FakeChat, FakeProviderRegistry

_ACCOUNT = "chatgpt:shared"
_CHAT = f"{_ACCOUNT}::remote_chat_1"


def _exercise_shared_backend(root, index, ready, outcomes):
    async def run():
        registry = FakeProviderRegistry(stream_delay=0.012)
        async with SiopeBackend.open(root, provider_factory=registry) as backend:
            if index == 0:
                await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}, label="shared"
                )
                await backend.chats.create(_ACCOUNT, title="Concurrent")
            await asyncio.to_thread(ready.wait, 10)
            await backend.accounts.get(_ACCOUNT)
            provider = await backend.accounts.provider_for(_ACCOUNT)
            chat = FakeChat("remote_chat_1", "Concurrent", provider=provider)
            chat.responses._counter = index * 1000
            provider.chats.items[chat.id] = chat
            await asyncio.to_thread(ready.wait, 10)

            if index == 0:
                await backend.settings.update(language="tr")
                await backend.accounts.set_preferences(_ACCOUNT, default_model="gpt-4.1")
            else:
                await backend.settings.update(history_window_size=52)
                await backend.accounts.set_preferences(_ACCOUNT, default_effort="high")
            try:
                await backend.tags.set("shared_note", f"writer-{index}")
            except ValidationError as exc:
                if exc.code != "tag_already_exists":
                    raise
                outcomes.put(False)
            else:
                outcomes.put(True)

            await asyncio.to_thread(ready.wait, 10)
            async for _ in backend.messages.send(_CHAT, f"message-{index}", model="gpt-4.1"):
                pass

    asyncio.run(run())


def _exit_with_uncommitted_write(root):
    async def run():
        async with SiopeBackend.open(root) as backend:
            async with backend.db.resource_lock("chat", _CHAT):

                def stop(conn):
                    conn.execute(
                        "INSERT INTO tags(name, value) VALUES('interrupted', 'uncommitted')"
                    )
                    os._exit(0)

                await backend.db.transaction(stop)

    asyncio.run(run())


class SharedBackendProcessTests(unittest.TestCase):
    def test_simultaneous_startup_settings_tags_and_conversation(self):
        with tempfile.TemporaryDirectory() as root:
            ctx = multiprocessing.get_context("spawn")
            ready = ctx.Barrier(2)
            outcomes = ctx.Queue()
            self.addCleanup(outcomes.close)
            workers = [
                ctx.Process(target=_exercise_shared_backend, args=(root, i, ready, outcomes))
                for i in range(2)
            ]
            try:
                for worker in workers:
                    worker.start()
                for worker in workers:
                    worker.join(15)
                    self.assertEqual(worker.exitcode, 0)
                self.assertCountEqual([outcomes.get(timeout=2) for _ in workers], [True, False])
            finally:
                for worker in workers:
                    if worker.is_alive():
                        worker.terminate()
                        worker.join(5)

            async def check():
                async with SiopeBackend.open(root) as backend:
                    cfg = backend.settings.get()
                    self.assertEqual((cfg.language, cfg.history_window_size), ("tr", 52))
                    account = await backend.accounts.get(_ACCOUNT)
                    self.assertEqual(
                        (account.default_model, account.default_effort), ("gpt-4.1", "high")
                    )
                    history = await backend.chats.get_all_messages(_CHAT)
                    self.assertEqual([msg.ordinal for msg in history], [0, 1, 2, 3])
                    self.assertCountEqual(
                        [msg.text for msg in history if msg.role == "user"],
                        ["message-0", "message-1"],
                    )
                    self.assertEqual(
                        (await backend.db.fetch_one("PRAGMA integrity_check"))[0], "ok"
                    )
                    self.assertEqual(await backend.db.fetch_all("PRAGMA foreign_key_check"), [])

            asyncio.run(check())

    def test_process_exit_rolls_back_and_releases_the_lock(self):
        with tempfile.TemporaryDirectory() as root:
            worker = multiprocessing.get_context("spawn").Process(
                target=_exit_with_uncommitted_write, args=(root,)
            )
            worker.start()
            try:
                worker.join(15)
                self.assertEqual(worker.exitcode, 0)
            finally:
                if worker.is_alive():
                    worker.terminate()
                    worker.join(5)

            async def check():
                async with SiopeBackend.open(root) as backend:
                    async with backend.db.resource_lock("chat", _CHAT):
                        self.assertEqual(await backend.tags.list(), ())
                        await backend.tags.set("after_exit", "saved")

            asyncio.run(asyncio.wait_for(check(), 5))


class SharedBackendInstanceTests(unittest.IsolatedAsyncioTestCase):
    async def test_stale_catalogs_preserve_changes_and_deletions(self):
        with tempfile.TemporaryDirectory() as root:
            registry = FakeProviderRegistry()
            async with (
                SiopeBackend.open(root, provider_factory=registry) as first,
                SiopeBackend.open(root, provider_factory=registry) as second,
            ):
                await first.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}, label="shared"
                )
                project = await first.projects.create(_ACCOUNT, "Original")
                chat = await first.chats.create(_ACCOUNT, title="Cached")
                remote = await second.accounts.provider_for(_ACCOUNT)
                started = asyncio.Event()
                release = asyncio.Event()

                async def stale_snapshot(**_):
                    started.set()
                    await release.wait()
                    return []

                with patch.object(remote.projects, "list", side_effect=stale_snapshot):
                    sync = asyncio.create_task(second.projects.sync_account(_ACCOUNT))
                    await asyncio.wait_for(started.wait(), 2)
                    try:
                        await first.projects.rename(project.id, "Updated")
                    finally:
                        release.set()
                        await asyncio.wait_for(sync, 2)
                self.assertEqual((await second.projects.get(project.id)).name, "Updated")

                old_chat = FakeChat(chat.remote_id, chat.title, provider=remote)
                remote.chats.items[old_chat.id] = old_chat
                await second.chats.ensure_handle(chat.id)
                started.clear()
                release.clear()

                async def stale_chats(**_):
                    started.set()
                    await release.wait()
                    return [old_chat]

                with patch.object(remote.chats, "list", side_effect=stale_chats):
                    sync_chats = asyncio.create_task(
                        second.chats.sync_account(_ACCOUNT, include_projects=False)
                    )
                    await asyncio.wait_for(started.wait(), 2)
                    try:
                        await first.chats.delete(chat.id)
                    finally:
                        release.set()
                        await asyncio.wait_for(sync_chats, 2)
                with self.assertRaises(NotFoundError):
                    await second.chats.get_summary(chat.id)

                await second.accounts.get(_ACCOUNT)
                await first.accounts.set_enabled(_ACCOUNT, False)
                self.assertFalse((await second.accounts.get(_ACCOUNT)).enabled)

    async def test_read_snapshot_and_message_ownership_are_consistent(self):
        with tempfile.TemporaryDirectory() as root:
            registry = FakeProviderRegistry()
            async with (
                SiopeBackend.open(root, provider_factory=registry) as first,
                SiopeBackend.open(root, provider_factory=registry) as second,
            ):
                await first.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT, {"session": "fixture"}, label="shared"
                )
                original = await first.chats.create(_ACCOUNT, title="First")
                other = await first.chats.create(_ACCOUNT, title="Second")
                await first.chats.save_messages(
                    original.id, [MessageRecord("shared-id", original.id, 0, "user", "keep")]
                )
                ready = threading.Event()
                release = threading.Event()

                def read_snapshot(conn):
                    before = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
                    ready.set()
                    if not release.wait(3):
                        raise TimeoutError("Writer did not finish")
                    return before, conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]

                reader = asyncio.create_task(first.db.read(read_snapshot))
                try:
                    self.assertTrue(await asyncio.to_thread(ready.wait, 3))
                    await second.chats.save_messages(
                        other.id, [MessageRecord("other-id", other.id, 0, "user", "other")]
                    )
                    with self.assertRaisesRegex(ValidationError, "belongs to another chat"):
                        await second.chats.save_messages(
                            other.id, [MessageRecord("shared-id", other.id, 1, "user", "collision")]
                        )
                finally:
                    release.set()
                    self.assertEqual(await reader, (1, 1))
                self.assertEqual((await first.chats.get_all_messages(original.id))[0].text, "keep")
                self.assertEqual(len(await first.chats.get_all_messages(other.id)), 1)
