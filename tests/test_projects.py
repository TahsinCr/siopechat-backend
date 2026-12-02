"""Unit tests for ProjectsService CRUD, instructions, attachments, and capabilities."""

from __future__ import annotations

import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from webaiprovider import Capability

from siopechat_backend import SiopeBackend, UnsupportedFeatureError, WebAIProviderType
from tests.fakes import FakeProviderRegistry


class ProjectsTests(unittest.IsolatedAsyncioTestCase):
    async def test_project_crud_instructions_and_attachments(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                proj = await backend.projects.create(acc.key, "Alpha", instructions="Be concise.")
                self.assertEqual(proj.name, "Alpha")

                listed = await backend.projects.list(acc.key, sync=True)
                self.assertEqual(len(listed), 1)

                renamed = await backend.projects.rename(proj.id, "Alpha v2")
                self.assertEqual(renamed.name, "Alpha v2")

                updated_instr = await backend.projects.set_instructions(
                    proj.id, "Return JSON only."
                )
                self.assertEqual(updated_instr.instructions, "Return JSON only.")
                self.assertEqual(
                    await backend.projects.get_instructions(proj.id), "Return JSON only."
                )

                att = await backend.projects.add_attachment(
                    proj.id,
                    b"hello world",
                    name="notes.txt",
                    mime_type="text/plain",
                )
                attachments = await backend.projects.list_attachments(proj.id)
                self.assertEqual(len(attachments), 1)
                self.assertEqual(attachments[0].id, att.id)

                await backend.projects.delete_attachment(proj.id, att.id)
                self.assertEqual(await backend.projects.list_attachments(proj.id), ())

                await backend.projects.delete(proj.id)
                self.assertEqual(await backend.projects.list(acc.key), ())

    async def test_project_capability_guard(self) -> None:
        registry = FakeProviderRegistry(capabilities=(Capability.CHAT,))
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.GROK,
                    {"session": "tok"},
                )
                with self.assertRaises(UnsupportedFeatureError):
                    await backend.projects.create(acc.key, "Blocked")

    async def test_sync_all_diff_and_sync_chat_noop_vs_changed(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                prov = await backend.accounts.provider_for(acc.key)
                remote_proj = await prov.projects.create("RemoteProj", instruction="Rule A")
                remote_chat = await prov.chats.create("RemoteChat", project=remote_proj)
                project_chats = AsyncMock(return_value=[remote_chat])
                remote_proj.chats = SimpleNamespace(list=project_chats)
                provider_projects = AsyncMock(wraps=prov.projects.list)
                prov.projects.list = provider_projects
                op = await remote_chat.responses.create("hi remote")
                await op.wait()

                # Pre-populate DB with remote models once, then clear projects/chats in SQLite
                await backend.models.list(acc.key)
                prov.chats.list = AsyncMock(return_value=[])
                res1 = await backend.sync_all()
                provider_projects.assert_awaited_once_with(limit=None)
                project_chats.assert_awaited_once_with(limit=None)
                self.assertIn(acc.key, res1)
                self.assertTrue(res1[acc.key]["projects"])
                self.assertTrue(res1[acc.key]["chats"])

                # Second identical sync_all must detect no diff across models, projects, and chats
                res2 = await backend.sync_all()
                self.assertEqual(provider_projects.await_count, 2)
                self.assertEqual(project_chats.await_count, 2)
                self.assertEqual(
                    res2[acc.key], {"models": False, "projects": False, "chats": False}
                )

                got_proj = await backend.projects.get(f"{acc.key}::{remote_proj.remote_id}")
                self.assertEqual(got_proj.name, "RemoteProj")
                self.assertEqual(got_proj.instructions, "Rule A")

                # sync_chat hydrates initial history once (True), then is no-op (False) when unchanged
                chats_page = await backend.chats.list(acc.key)
                cid = chats_page.items[0].id
                self.assertTrue(await backend.chats.sync_chat(cid))
                self.assertFalse(await backend.chats.sync_chat(cid))

                # Opening & syncing a project chat passes include_projects=True and syncs >50 items cleanly
                seen_include_projects: list[bool] = []
                orig_get_with = prov.chats.get_with_responses

                async def _strict_get_with(
                    item_id: str, *, limit: int | None = 50, include_projects: bool = False
                ):
                    seen_include_projects.append(include_projects)
                    if not include_projects:
                        raise RuntimeError(f"Record was not found: {item_id}")
                    return await orig_get_with(
                        item_id, limit=limit, include_projects=include_projects
                    )

                prov.chats.get_with_responses = _strict_get_with  # type: ignore[method-assign]
                win = await backend.chats.open(cid, refresh=True)
                self.assertGreater(len(win.messages), 0)
                self.assertTrue(all(seen_include_projects))
                await backend.chats.sync_chat(cid)
                self.assertTrue(all(seen_include_projects))


if __name__ == "__main__":
    unittest.main()
