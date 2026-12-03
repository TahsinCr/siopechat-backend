"""Unit tests for early generation_end, proactive prepare(), metrics, and user attachments."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from webaiprovider import Response
from webaiprovider.resources.response.operation import (
    GenerationEnd,
    OutputBegin,
    OutputDelta,
    OutputReplace,
    ThinkingBegin,
    ThinkingDelta,
    ThinkingReplace,
)

from siopechat_backend import SiopeBackend, WebAIProviderType
from siopechat_backend.services._normalize import estimate_tokens
from tests.fakes import FakeOperation, FakeProviderRegistry


class PrepareAndMetricsTests(unittest.IsolatedAsyncioTestCase):
    async def test_stream_metrics_match_interleaved_parts_and_replacements(self) -> None:
        events = [
            ThinkingBegin(part_id="reason"),
            ThinkingDelta("ça", part_id="reason"),
            OutputBegin(part_id="answer"),
            OutputDelta("lış", part_id="answer"),
            ThinkingDelta("\u00a0token", part_id="reason"),
            OutputDelta(" \tresponse", part_id="answer"),
            ThinkingReplace("x\u2003", part_id="reason"),
            OutputReplace("result", part_id="answer"),
            GenerationEnd(),
        ]
        expected = [
            "ça",
            "çalış",
            "ça\u00a0tokenlış",
            "ça\u00a0tokenlış \tresponse",
            "x\u2003lış \tresponse",
            "x\u2003result",
            "x\u2003result",
        ]
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=FakeProviderRegistry()) as backend:
                account = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                chat = await backend.chats.create(account.key)
                updates = [
                    update
                    async for update in backend.messages._consume_operation(
                        chat_id=chat.id,
                        op=FakeOperation(events, Response("result")),
                        ordinal=0,
                        fallback_model=None,
                        fallback_effort=None,
                    )
                ]

        self.assertEqual(
            [
                update.token_count
                for update in updates
                if update.token_count is not None and update.kind != "completed"
            ],
            [estimate_tokens(text) for text in expected],
        )
        provisional = next(update.message for update in updates if update.kind == "generation_end")
        self.assertIsNotNone(provisional)
        assert provisional is not None
        self.assertEqual([part.text for part in provisional.parts], ["x\u2003", "result"])
        self.assertEqual(updates[-1].kind, "completed")

    async def test_early_generation_end_metrics_and_prepare_tail_queue(self) -> None:
        registry = FakeProviderRegistry(stream_delay=0.01, wait_delay=0.05, prepare_delay=0.04)
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                chat = await backend.chats.create(acc.key, title="Fast UX")
                sample_file = Path(tmp) / "code.py"
                sample_file.write_text("print(42)\n", encoding="utf-8")

                seen_order: list[str] = []
                gen_end_t = 0.0
                completed_t = 0.0
                loop = asyncio.get_running_loop()

                async for upd in backend.messages.send(
                    chat.id,
                    "first turn",
                    attachments=[sample_file],
                ):
                    seen_order.append(upd.kind)
                    if upd.kind == "generation_end":
                        gen_end_t = loop.time()
                        self.assertIsNotNone(upd.token_count)
                        self.assertIsNotNone(upd.duration_seconds)
                    elif upd.kind == "completed":
                        completed_t = loop.time()
                        self.assertIsNotNone(upd.message)
                        assert upd.message is not None
                        self.assertIsNotNone(upd.message.metrics)

                self.assertIn("generation_end", seen_order)
                self.assertLess(seen_order.index("generation_end"), seen_order.index("completed"))
                self.assertGreaterEqual(completed_t - gen_end_t, 0.04)

                # Rapid second turn immediately awaits scheduled prepare() tail seamlessly
                async for upd in backend.messages.send(chat.id, "second turn"):
                    if upd.kind == "completed":
                        assert upd.message is not None
                        self.assertEqual(upd.message.text, "Echo(second turn)")

                await asyncio.sleep(0.06)
                prov = registry.created[acc.key]
                fake_chat = prov.chats.items[chat.remote_id or ""]
                self.assertGreaterEqual(fake_chat.prepare_calls, 2)

                # User attachments persisted and downloadable
                atts = await backend.downloads.list_chat_attachments(chat.id)
                self.assertEqual(len(atts), 1)
                self.assertEqual(atts[0].name, "code.py")
                dl = await backend.downloads.download_user_attachment(chat.id, "code.py")
                self.assertEqual(Path(dl.path).read_text(encoding="utf-8"), "print(42)\n")

                # open() schedules background prepare automatically
                await backend.chats.open(chat.id, auto_prepare=True)
                await asyncio.sleep(0.06)
                self.assertGreaterEqual(fake_chat.prepare_calls, 3)


if __name__ == "__main__":
    unittest.main()
