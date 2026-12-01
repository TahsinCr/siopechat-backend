"""Unit tests for SearchService and TagsService."""

from __future__ import annotations

import tempfile
import unittest

from siopechat_backend import SiopeBackend, ValidationError, WebAIProviderType
from tests.fakes import FakeProviderRegistry


class SearchAndTagsTests(unittest.IsolatedAsyncioTestCase):
    async def test_sqlite_cross_search_scopes(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                c1 = await backend.chats.create(acc.key, title="Quantum Architecture")
                async for _ in backend.messages.send(c1.id, "Explain entanglement"):
                    pass

                chat_hits = await backend.search.query("Quantum", scope="chats")
                self.assertEqual(len(chat_hits), 1)
                self.assertEqual(chat_hits[0].kind, "chat")

                msg_hits = await backend.search.query("entanglement", scope="messages")
                self.assertGreaterEqual(len(msg_hits), 1)
                self.assertEqual(msg_hits[0].chat_id, c1.id)

                art_hits = await backend.search.query("snippet.py", scope="artifacts")
                self.assertEqual(len(art_hits), 1)
                self.assertEqual(art_hits[0].kind, "artifact")

                src_hits = await backend.search.query("example.com", scope="sources")
                self.assertEqual(len(src_hits), 1)
                self.assertEqual(src_hits[0].url, "https://example.com")

    async def test_user_tags_validation_and_persistence(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                with self.assertRaises(ValidationError):
                    await backend.tags.set("project", "collision")
                with self.assertRaises(ValidationError):
                    await backend.tags.set("bad-name!", "nope")

                created = await backend.tags.set("concise_v1", "Reply in 3 bullet points.")
                self.assertEqual(created.name, "concise_v1")

                with self.assertRaises(ValidationError):
                    await backend.tags.set("concise_v1", "dup")

                updated = await backend.tags.set("concise_v1", "Updated macro", overwrite=True)
                self.assertEqual(updated.value, "Updated macro")

                listed = await backend.tags.list()
                self.assertEqual(len(listed), 1)
                await backend.tags.delete("concise_v1")
                self.assertEqual(await backend.tags.list(), ())


if __name__ == "__main__":
    unittest.main()
