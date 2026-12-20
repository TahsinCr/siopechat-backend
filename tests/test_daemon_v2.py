"""End-to-end contract test for the thin Python v2 client against `siopechat-daemon --mock`."""

from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "bindings" / "python"))

from siopechat_backend import RawCookie, SiopeBackend  # noqa: E402


class DaemonV2ContractTests(unittest.IsolatedAsyncioTestCase):
    async def test_shared_daemon_stream_audio_models_schedules_and_turkish_search(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            async with (
                SiopeBackend.open(tmp, client_name="tui-1", mock=True) as b1,
                SiopeBackend.open(tmp, client_name="mcp-1", mock=True) as b2,
            ):
                # Single-instance guarantee: both clients share the exact same daemon PID.
                self.assertEqual(b1.server_hello["daemon_pid"], b2.server_hello["daemon_pid"])

                await b2.subscribe_events()

                # Atomic + idempotent cookie import.
                cookies = [
                    RawCookie(
                        name="__Secure-next-auth.session-token",
                        value="secret-tok",
                        domain="chatgpt.com",
                    )
                ]
                acc1 = await b1.accounts.import_cookies(
                    "chatgpt", cookies, label="main", client_req_id="py-req-1"
                )
                acc1_replay = await b1.accounts.import_cookies(
                    "chatgpt", cookies, label="main", client_req_id="py-req-1"
                )
                self.assertEqual(acc1.key, acc1_replay.key)

                # Broadcast event received by b2 with secrets stripped.
                ev = await asyncio.wait_for(b2.next_event(), timeout=2.0)
                self.assertEqual(ev.event_type, "account.added")
                self.assertNotIn("cookie", ev.data)

                # Context-filtered models.
                all_models = await b1.models.list(acc1.key)
                self.assertTrue(any(m.work_mode for m in all_models))
                temp_models = await b1.models.list(acc1.key, temporary=True)
                self.assertTrue(temp_models)
                self.assertTrue(all(not m.work_mode and m.supports_temporary for m in temp_models))

                # Streaming preserves accumulated text on empty TextEnd.
                chat = await b1.chats.create(acc1.key, title="İstanbul Sohbeti")
                gen_end_text = ""
                completed_text = ""
                async for upd in b1.messages.send(chat.id, "merhaba", model="gpt-6-2-instant"):
                    if upd.kind == "generation_end" and upd.message is not None:
                        gen_end_text = upd.message.text
                    if upd.kind == "completed" and upd.message is not None:
                        completed_text = upd.message.text
                self.assertEqual(gen_end_text, "[chatgpt] Echo: merhaba")
                self.assertEqual(completed_text, "[chatgpt] Echo: merhaba")

                # Zero-base64 binary 0x02 audio streaming.
                sess = await b1.audio.session(acc1.key, sample_rate_hz=16000, channels=1)
                await sess.send(b"\x00" * 320)
                await sess.send(b"\x01" * 320)
                await sess.finish()
                final_audio = ""
                async for aev in sess.events():
                    if aev.is_final:
                        final_audio = aev.text
                        break
                self.assertEqual(final_audio, "mock-dictated:640")

                # Turkish Unicode search.
                hits = await b2.search.query("istanbul")
                self.assertTrue(any(h.id == chat.id for h in hits))

                # Schedule CRUD.
                sch = await b1.schedules.create(
                    "Morning Check",
                    "2099-01-01T09:00:00Z",
                    kind="once",
                    misfire_policy="run_once",
                    account_key=acc1.key,
                    prompt="status?",
                )
                listed = await b2.schedules.list()
                self.assertTrue(any(s.id == sch.id for s in listed))
                updated_sch = await b1.schedules.update(
                    sch.id,
                    name="Morning Check v2",
                    prompt="updated status?",
                    misfire_policy="skip",
                    enabled=False,
                )
                self.assertEqual(updated_sch.name, "Morning Check v2")
                self.assertEqual(updated_sch.prompt, "updated status?")
                self.assertEqual(updated_sch.misfire_policy, "skip")
                self.assertFalse(updated_sch.enabled)
                self.assertTrue(await b1.schedules.delete(sch.id))

    async def test_state_callback_and_rpc_error_model(self) -> None:
        from siopechat_backend import (
            AudioFormat,
            EventNames,
            ProfileError,
            RateLimitedError,
            WebSearchTool,
        )
        from siopechat_backend.types import raise_rpc_error

        states: list[str] = []
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(
                tmp, client_name="state-test", mock=True, on_state_change=states.append
            ) as b:
                self.assertEqual(b.paths.home_dir.name, Path(tmp).name)
        self.assertIn("active", states)
        self.assertEqual(states[-1], "disconnected")
        self.assertEqual(AudioFormat.PCM16, "pcm16")
        self.assertEqual(EventNames.UPDATE_AVAILABLE, "update.available")
        self.assertEqual(WebSearchTool().kind, "web")
        with self.assertRaises(RateLimitedError) as ctx:
            raise_rpc_error({"code": "rate_limited", "message": "slow down", "retry_after": 12.5})
        self.assertEqual(ctx.exception.retry_after, 12.5)
        with self.assertRaises(ProfileError):
            raise_rpc_error({"code": "profile_error", "message": "locked"})

    async def test_windows_pipe_name_matches_rust_derivation(self) -> None:
        import hashlib

        from siopechat_backend._transport import windows_pipe_name

        sample = Path("/home/user/.siopechat")
        expected = hashlib.sha256(str(sample).encode("utf-8")).hexdigest()[:16]
        self.assertEqual(windows_pipe_name(sample), rf"\\.\pipe\siopechat-daemon-{expected}")


if __name__ == "__main__":
    unittest.main()
