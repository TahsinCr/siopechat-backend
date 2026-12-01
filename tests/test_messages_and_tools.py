"""Unit tests for MessagesService: streaming, inline artifact offload, tools, and DeepResearch."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from siopechat_backend import (
    DeepResearchTool,
    SiopeBackend,
    WebAIProviderType,
    WebSearchTool,
)
from tests.fakes import FakeProviderRegistry


class MessagesAndToolsTests(unittest.IsolatedAsyncioTestCase):
    async def test_streaming_parts_cited_sources_inline_artifact_offload_and_parallel_chats(
        self,
    ) -> None:
        registry = FakeProviderRegistry(stream_delay=0.01)
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                chat_a = await backend.chats.create(acc.key, title="Pane A")
                chat_b = await backend.chats.create(acc.key, title="Pane B")

                async def _collect(chat_id: str, text: str) -> list[object]:
                    return [
                        upd
                        async for upd in backend.messages.send(
                            chat_id,
                            text,
                            model="gpt-5",
                            effort="high",
                            tool=WebSearchTool(),
                        )
                    ]

                updates_a, updates_b = await asyncio.gather(
                    _collect(chat_a.id, "alpha"),
                    _collect(chat_b.id, "beta"),
                )
                last_a = updates_a[-1]
                self.assertEqual(getattr(last_a, "kind"), "completed")
                msg_a = getattr(last_a, "message")
                self.assertEqual(msg_a.text, "Echo(alpha)")
                self.assertEqual(msg_a.effort, "high")
                self.assertEqual(msg_a.parts[0].kind, "thinking")
                self.assertEqual(msg_a.parts[1].kind, "text")
                self.assertTrue(msg_a.sources[0].cited)

                inline_art = msg_a.artifacts[0]
                self.assertTrue(inline_art.has_inline_content)
                self.assertIsNotNone(inline_art.local_path)
                assert inline_art.local_path is not None
                self.assertTrue(Path(inline_art.local_path).exists())
                self.assertEqual(updates_b[-1].message.text, "Echo(beta)")  # type: ignore[union-attr]

    async def test_deep_research_lifecycle_edit_and_retry(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                chat = await backend.chats.create(acc.key, title="Research")
                assistant_msg_id: str | None = None
                seen_kinds: list[str] = []

                async for upd in backend.messages.send(
                    chat.id,
                    "Deep query",
                    tool=DeepResearchTool(auto_start=False),
                ):
                    seen_kinds.append(upd.kind)
                    if upd.kind == "completed" and upd.message is not None:
                        assistant_msg_id = upd.message.id

                assert assistant_msg_id is not None
                self.assertIn("research_plan", seen_kinds)

                started = await backend.messages.start_research(chat.id, assistant_msg_id)
                self.assertIsNotNone(started)
                assert started is not None
                self.assertEqual(started.status, "running")

                completed = await backend.messages.wait_research(chat.id, assistant_msg_id)
                self.assertIsNotNone(completed)
                assert completed is not None
                self.assertEqual(completed.status, "completed")

                edited = [
                    upd async for upd in backend.messages.edit(chat.id, assistant_msg_id, "Refined")
                ]
                self.assertEqual(edited[-1].message.text, "Echo(edited:Refined)")  # type: ignore[union-attr]

                retried = [upd async for upd in backend.messages.retry(chat.id, assistant_msg_id)]
                self.assertIn("Echo(retried:", retried[-1].message.text)  # type: ignore[union-attr]


if __name__ == "__main__":
    unittest.main()
