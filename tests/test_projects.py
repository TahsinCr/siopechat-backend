"""Unit tests for ProjectsService CRUD, instructions, attachments, and capabilities."""

from __future__ import annotations

import tempfile
import unittest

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


if __name__ == "__main__":
    unittest.main()
