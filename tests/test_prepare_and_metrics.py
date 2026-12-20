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

    def test_cjk_token_estimation_and_incremental_parity(self) -> None:
        from siopechat_backend.services._stream_agg import StreamAccumulator

        cjk_text = "這是一段用於測試繁體中文標記估算準確度與增量同步一致性的範例文字內容"
        est = estimate_tokens(cjk_text)
        self.assertGreaterEqual(est, 20)

        acc = StreamAccumulator("chat_1", 0, None, None)
        acc.upsert_part("answer", "text", delta=cjk_text[:10])
        acc.upsert_part("answer", "text", delta=cjk_text[10:])
        self.assertEqual(acc.current_token_count(), est)

    def test_bursty_and_smooth_streams_report_accurate_average_tok_s_without_tail_drop(
        self,
    ) -> None:
        from unittest.mock import patch

        from siopechat_backend.services._stream_agg import StreamAccumulator

        # Simulated monotonic clock:
        # t=10.0 init, t=12.0 chunk1 (80 tokens), t=13.0 chunk2 (80 tokens),
        # t=14.0 chunk3 (80 tokens), t=14.02 tiny 2-token tail + force flush
        clock = iter(
            [
                10.0,  # __init__
                12.0,  # record_text_progress #1
                13.0,  # record_text_progress #2
                14.0,  # record_text_progress #3
                14.02,  # tiny tail record_text_progress (force=True)
                14.02,  # mark_gen_end
                14.02,  # current_metrics(final=True)
                16.0,  # simulate slow post-stream op.wait() (ignored due to frozen gen_end_t)
            ]
        )
        with patch(
            "siopechat_backend.services._stream_agg.time.monotonic", side_effect=lambda: next(clock)
        ):
            acc = StreamAccumulator("chat_burst", 0, None, None)
            chunk = ("word " * 80).strip()
            acc.upsert_part("a", "text", delta=chunk)
            acc.record_text_progress()
            acc.upsert_part("a", "text", delta=" " + chunk)
            acc.record_text_progress()
            acc.upsert_part("a", "text", delta=" " + chunk)
            acc.record_text_progress()
            acc.upsert_part("a", "text", delta=" ok")
            acc.record_text_progress(force=True)
            acc.mark_gen_end()
            end_m = acc.current_metrics(final=True)
            final_m = acc.compute_final_metrics(end_m.token_count)

        # Inter-arrival rate across 12.0..14.02 (~2s) is ~80-100 tok/s, not inflated or dragged down by op.wait()
        self.assertGreater(final_m.tokens_per_second, 55.0)
        self.assertLess(final_m.tokens_per_second, 120.0)
        self.assertEqual(final_m.tokens_per_second, end_m.tokens_per_second)
        # Tiny 2-token trailing end must not emit an artificial ~0 tok/s drop in sparkline
        self.assertTrue(len(final_m.spark) >= 2)
        self.assertGreater(final_m.spark[-1], 40.0)

    def test_interleaved_thinking_and_tool_pauses_do_not_skew_text_tok_s_or_sparkline(
        self,
    ) -> None:
        from unittest.mock import patch

        from siopechat_backend.services._stream_agg import StreamAccumulator

        clock = iter(
            [
                0.0,  # __init__
                0.5,  # begin_thinking #1
                2.5,  # current_metrics during thinking
                3.5,  # end_thinking #1 (3.0s thinking)
                4.0,  # record_text_progress #1 (phase 1 open)
                5.0,  # record_text_progress #2 (+1.0s active)
                5.5,  # begin_thinking #2 (pause_text + jump back to think_1)
                12.5,  # record_text_progress #3 (phase 2 resume; ends thinking #2 -> +7.0s = 10.0s total)
                13.5,  # record_text_progress #4 (+1.0s active; total active = 2.0s)
                13.5,  # mark_gen_end
            ]
        )
        with patch(
            "siopechat_backend.services._stream_agg.time.monotonic", side_effect=lambda: next(clock)
        ):
            acc = StreamAccumulator("chat_interleaved", 0, None, None)
            chunk = ("word " * 80).strip()

            acc.begin_thinking()
            acc.upsert_part("think_1", "thinking", delta="analyzing step one")
            during_think = acc.current_metrics()
            self.assertEqual(during_think.tokens_per_second, 0.0)
            self.assertEqual(during_think.spark, ())
            acc.end_thinking()

            acc.upsert_part("answer", "text", delta=chunk)
            acc.record_text_progress()
            acc.upsert_part("answer", "text", delta=" " + chunk)
            acc.record_text_progress()

            # Re-enter thinking (even updating earlier part id) then pause on tool
            acc.begin_thinking()
            acc.upsert_part("think_1", "thinking", delta=" revisiting earlier thought")
            acc.pause_text()
            acc.upsert_part("tool_1", "tool", text="search result")

            acc.upsert_part("answer", "text", delta=" " + chunk)
            acc.record_text_progress()
            acc.upsert_part("answer", "text", delta=" " + chunk)
            acc.record_text_progress()
            acc.mark_gen_end()
            final_m = acc.compute_final_metrics(acc.current_token_count())

        # Only chunks 2 and 4's measured active intervals (2.0s total) count against chunks 2 & 4
        self.assertGreater(final_m.tokens_per_second, 70.0)
        self.assertLess(final_m.tokens_per_second, 110.0)
        self.assertEqual(final_m.thinking_seconds, 10.0)
        self.assertTrue(len(final_m.spark) >= 2)
        self.assertGreater(min(final_m.spark), 60.0)

    async def test_empty_output_and_thinking_end_preserve_accumulated_text(self) -> None:
        from webaiprovider import (
            GenerationEnd,
            Message,
            OutputBegin,
            OutputDelta,
            OutputEnd,
            Response,
            ThinkingBegin,
            ThinkingDelta,
            ThinkingEnd,
        )

        from siopechat_backend.services.messages import MessagesService

        class _FakeOp:
            def __init__(self) -> None:
                self._events = [
                    ThinkingBegin(part_id="th1"),
                    ThinkingDelta(part_id="th1", delta="step one"),
                    ThinkingEnd(part_id="th1", text=""),
                    OutputBegin(part_id="out1"),
                    OutputDelta(part_id="out1", delta="Hello "),
                    OutputDelta(part_id="out1", delta="world!"),
                    OutputEnd(part_id="out1", text=""),
                    GenerationEnd(),
                ]

            async def stream(self):
                for ev in self._events:
                    yield ev

            async def wait(self):
                return Response(
                    "Hello world!",
                    id="resp_1",
                    message=Message("hi", role="user", id="u_1"),
                )

        class _FakeChats:
            async def _bind_confirmed_chat(self, *_: object) -> None:
                return None

            async def save_messages(self, *_: object) -> None:
                return None

        class _FakeEvents:
            async def emit(self, *_: object, **__: object) -> None:
                return None

        class _FakeCache:
            def put(self, *_: object, **__: object) -> None:
                return None

        svc = MessagesService.__new__(MessagesService)
        svc._events = _FakeEvents()
        svc._chats = _FakeChats()
        svc._recent_responses = _FakeCache()
        svc._active_ops = {}
        svc._schedule_tail_prepare = lambda *_: None
        updates = [
            upd
            async for upd in svc._consume_operation(
                chat_id="chat_1",
                op=_FakeOp(),
                ordinal=1,
                fallback_model="gpt-6-2-instant",
                fallback_effort=None,
            )
        ]
        gen_end = next(u for u in updates if u.kind == "generation_end")
        completed = next(u for u in updates if u.kind == "completed")
        self.assertEqual(gen_end.message.text, "Hello world!")
        self.assertEqual(
            [(p.kind, p.text) for p in gen_end.message.parts],
            [
                ("thinking", "step one"),
                ("text", "Hello world!"),
            ],
        )
        self.assertEqual(completed.message.text, "Hello world!")
        self.assertEqual(
            [(p.kind, p.text) for p in completed.message.parts],
            [
                ("thinking", "step one"),
                ("text", "Hello world!"),
            ],
        )


if __name__ == "__main__":
    unittest.main()
