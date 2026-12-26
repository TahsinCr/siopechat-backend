"""Boundary-only tests for the thin Python v2 SDK against `siopechat-daemon --mock`."""

from __future__ import annotations

import asyncio
import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from siopechat_backend import (
    AccountAuthError,
    AudioError,
    AudioFormat,
    BackendError,
    DuplicateSessionError,
    EventNames,
    NotFoundError,
    ProfileError,
    RateLimitedError,
    RawCookie,
    SiopeBackend,
    UnsupportedFeatureError,
    ValidationError,
)
from siopechat_backend._transport import _normalize_windows_pipe_key, windows_pipe_name
from siopechat_backend.types import AppPaths, raise_rpc_error


class PythonSdkContractTests(unittest.IsolatedAsyncioTestCase):
    def test_portable_root_precedence(self) -> None:
        with patch.dict("os.environ", {"SIOPECHAT_PORTABLE": "yes"}, clear=True):
            self.assertEqual(AppPaths.resolve().home_dir, Path.cwd() / ".siopechat")
            with patch.dict(
                "os.environ", {"SIOPECHAT_HOME": "home", "SIOPECHAT_PORTABLE_ROOT": "portable"}
            ):
                self.assertEqual(AppPaths.resolve().home_dir, Path("home").resolve())
                self.assertEqual(AppPaths.resolve("explicit").home_dir, Path("explicit").resolve())

    async def test_ipc_framing_events_audio_context_and_new_wrappers(self) -> None:
        states: list[str] = []
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            async with (
                SiopeBackend.open(
                    tmp, client_name="sdk-1", mock=True, on_state_change=states.append
                ) as b1,
                SiopeBackend.open(tmp, client_name="sdk-2", mock=True) as b2,
            ):
                self.assertEqual(b1.server_hello["daemon_pid"], b2.server_hello["daemon_pid"])

                # Background event pump via events.subscribe(callback)
                received: asyncio.Queue[str] = asyncio.Queue()
                sub = await b2.events.subscribe(lambda ev: received.put_nowait(ev.event_type))
                try:
                    cookies = [
                        RawCookie(
                            name="__Secure-next-auth.session-token",
                            value="secret-tok",
                            domain="chatgpt.com",
                        )
                    ]
                    acc = await b1.accounts.import_cookies(
                        "chatgpt", cookies, label="main", client_req_id="sdk-req-1"
                    )
                    self.assertEqual(
                        await asyncio.wait_for(received.get(), timeout=2.0), "account.added"
                    )
                finally:
                    await sub.close()

                # verify() returns VerifyAccountResult
                ver = await b1.accounts.verify(acc.key)
                self.assertEqual(ver.account.key, acc.key)

                # projects.add_attachment uses file_path cleanly (regression guard)
                proj = await b1.projects.create(acc.key, "Proj")
                att_file = Path(tmp) / "note.txt"
                att_file.write_text("hi", encoding="utf-8")
                att = await b1.projects.add_attachment(proj.id, att_file)
                self.assertEqual(att.name, "note.txt")

                # sync_account / sync_all return structured SyncAccountResult
                s_one = await b1.sync_account(acc.key)
                self.assertIsInstance(s_one.models_synced, int)
                s_all = await b1.sync_all()
                self.assertIn(acc.key, s_all)

                # chats.open / sync_chat / branch(title=) / search(chat_id=)
                chat = await b1.chats.create(acc.key, title="Test")
                win = await b1.chats.open(chat.id)
                self.assertEqual(win.chat.id, chat.id)
                self.assertFalse(await b1.chats.sync_chat(chat.id))
                self.assertEqual(await b1.search.query("nonexistent", chat_id=chat.id), ())

                # ManagedAudioSession async context manager + binary 0x02 frame
                self.assertTrue(await b1.audio.supports_transcription(acc.key))
                limits = await b1.audio.get_limits(acc.key)
                self.assertTrue(limits.supports_live_stream)
                async with await b1.audio.session(acc.key, sample_rate_hz=16000, channels=1) as s:
                    await s.send(b"\x00" * 160)
                    await s.finish()
                    final = ""
                    async for aev in s.events():
                        if aev.is_final:
                            final = aev.text
                            break
                self.assertEqual(final, "mock-dictated:160")

                # updater helper
                self.assertTrue(b1.updater.can_self_upgrade("uv_tool"))
                self.assertFalse(b1.updater.can_self_upgrade("aur"))

        self.assertIn("active", states)
        self.assertEqual(states[-1], "disconnected")

    def test_error_hierarchy_and_constants(self) -> None:
        self.assertEqual(AudioFormat.PCM16, "pcm16")
        self.assertEqual(EventNames.UPDATE_AVAILABLE, "update.available")
        cases = [
            ({"code": "rate_limited", "message": "slow", "retry_after": 3.5}, RateLimitedError),
            ({"code": "profile_error", "message": "locked"}, ProfileError),
            (
                {
                    "code": "duplicate_session",
                    "message": "dup",
                    "existing_account_key": "chatgpt:main",
                },
                DuplicateSessionError,
            ),
            ({"code": "auth_error", "message": "expired"}, AccountAuthError),
            ({"code": "not_found", "message": "missing"}, NotFoundError),
            ({"code": "validation_error", "message": "bad"}, ValidationError),
            ({"code": "unsupported_feature", "message": "nope"}, UnsupportedFeatureError),
            ({"code": "audio_error", "message": "bad wav"}, AudioError),
            ({"code": "daemon_unavailable", "message": "down"}, BackendError),
        ]
        for payload, exc_cls in cases:
            with self.assertRaises(exc_cls):
                raise_rpc_error(payload)

    def test_windows_pipe_name_matches_rust_derivation(self) -> None:
        win_expected = hashlib.sha256(rb"c:\users\demo\.siopechat").hexdigest()[:16]
        expected_pipe = rf"\\.\pipe\siopechat-daemon-{win_expected}"
        for variant in (
            r"\\?\C:\Users\Demo\.siopechat",
            r"\\?\C:\Users\Demo\.siopechat\\",
            r"C:\Users\Demo\.siopechat",
            "C:/Users/Demo/.siopechat/",
        ):
            self.assertEqual(windows_pipe_name(variant), expected_pipe)

        self.assertEqual(
            _normalize_windows_pipe_key(r"\\?\UNC\Server\Share\App\\", force_windows=False),
            r"\\server\share\app",
        )
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            child = Path(tmp) / "nested-home"
            self.assertEqual(windows_pipe_name(child), windows_pipe_name(str(child)))


if __name__ == "__main__":
    unittest.main()
