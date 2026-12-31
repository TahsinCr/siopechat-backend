"""Transport/protocol-only boundary tests for the thin Python SDK.

Uses an in-process fake framed Unix socket server (`<IB` little-endian 5-byte
header, `0x01` JSON / `0x02` raw binary audio) so zero backend business logic
is duplicated here.
"""

from __future__ import annotations

import asyncio
import json
import socket
import struct
import tempfile
import unittest
from pathlib import Path
from typing import Any

from siopechat_backend import (
    BackendError,
    DuplicateSessionError,
    RateLimitedError,
    SiopeBackend,
)
from siopechat_backend._transport import FRAME_AUDIO, FRAME_JSON, DaemonTransport
from siopechat_backend.types import PROTOCOL_VERSION, AppPaths


async def _read_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    hdr = await reader.readexactly(5)
    total, kind = struct.unpack("<IB", hdr)
    payload = await reader.readexactly(total - 1)
    return kind, payload


async def _write_json(
    writer: asyncio.StreamWriter,
    obj: dict[str, Any],
    *,
    chunk_size: int = 0,
) -> None:
    raw = json.dumps(obj).encode("utf-8")
    frame = struct.pack("<IB", len(raw) + 1, FRAME_JSON) + raw
    if chunk_size > 0:
        for idx in range(0, len(frame), chunk_size):
            writer.write(frame[idx : idx + chunk_size])
            await writer.drain()
            await asyncio.sleep(0)
    else:
        writer.write(frame)
        await writer.drain()


@unittest.skipUnless(hasattr(socket, "AF_UNIX"), "AF_UNIX not available on this platform")
class PythonTransportProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def _start_server(
        self,
        handler: Any,
    ) -> tuple[Path, asyncio.AbstractServer]:
        tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        paths = AppPaths.resolve(root)
        paths.socket_path.parent.mkdir(parents=True, exist_ok=True)
        server = await asyncio.start_unix_server(handler, path=str(paths.socket_path))

        async def _close_server() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_close_server)
        return root, server

    async def _hello_handshake(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        kind, payload = await _read_frame(reader)
        self.assertEqual(kind, FRAME_JSON)
        hello = json.loads(payload.decode("utf-8"))
        self.assertEqual(hello["frame"], "hello")
        await _write_json(
            writer,
            {
                "frame": "hello",
                "protocol_version": PROTOCOL_VERSION,
                "daemon_version": "2.0.0",
                "daemon_pid": 4242,
                "mock": True,
            },
        )

    async def test_concurrent_multiplexing_out_of_order_replies(self) -> None:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            pending: list[tuple[int, int]] = []
            for _ in range(6):
                _, raw = await _read_frame(reader)
                req = json.loads(raw.decode("utf-8"))
                pending.append((req["id"], req["params"]["seq"]))
            for rid, seq in reversed(pending):
                await _write_json(
                    writer,
                    {"frame": "response", "id": rid, "ok": True, "result": {"seq": seq}},
                )
            writer.close()

        root, _ = await self._start_server(handle)
        tr = DaemonTransport(
            paths=AppPaths.resolve(root),
            client_name="mux-test",
            client_version="2.0.0",
            auto_spawn=False,
        )
        await tr.connect()
        try:
            results = await asyncio.gather(*(tr.call("ping", {"seq": i}) for i in range(6)))
            self.assertEqual([r["seq"] for r in results], [0, 1, 2, 3, 4, 5])
        finally:
            await tr.close()

    async def test_large_and_fragmented_frame_reads(self) -> None:
        blob = "x" * (256 * 1024)

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            _, raw = await _read_frame(reader)
            req = json.loads(raw.decode("utf-8"))
            await _write_json(
                writer,
                {"frame": "response", "id": req["id"], "ok": True, "result": {"blob": blob}},
                chunk_size=512,
            )
            writer.close()

        root, _ = await self._start_server(handle)
        tr = DaemonTransport(
            paths=AppPaths.resolve(root),
            client_name="frag-test",
            client_version="2.0.0",
            auto_spawn=False,
        )
        await tr.connect()
        try:
            res = await tr.call("daemon.status")
            self.assertEqual(len(res["blob"]), len(blob))
            self.assertEqual(res["blob"], blob)
        finally:
            await tr.close()

    async def test_lost_stream_ack_does_not_resend_prompt(self) -> None:
        requests = []

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            _, raw = await _read_frame(reader)
            requests.append(json.loads(raw)["method"])
            writer.close()
            await writer.wait_closed()

        root, _ = await self._start_server(handle)
        async with SiopeBackend.open(
            root=root, auto_spawn=False, retry_timeout_seconds=0.3
        ) as backend:
            with self.assertRaises(BackendError) as ctx:
                await asyncio.wait_for(anext(backend.messages.send("c", "prompt")), 2)
            self.assertEqual(ctx.exception.code, "daemon_unavailable")
        self.assertEqual(requests, ["messages.send"])

    async def test_eof_after_stream_response_never_silently_completes(self) -> None:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            _, raw = await _read_frame(reader)
            req = json.loads(raw)
            await _write_json(
                writer,
                {"frame": "response", "id": req["id"], "ok": True, "result": {"stream_id": 4}},
            )
            await _write_json(
                writer,
                {
                    "frame": "stream",
                    "stream_id": 4,
                    "done": False,
                    "update": {"kind": "text_delta", "chat_id": "c", "delta": "partial"},
                },
            )
            writer.close()
            await writer.wait_closed()

        root, _ = await self._start_server(handle)
        async with SiopeBackend.open(root=root, auto_spawn=False) as backend:
            stream = backend.messages.send("c", "question")
            self.assertEqual((await asyncio.wait_for(anext(stream), 2)).delta, "partial")
            with self.assertRaises(BackendError) as ctx:
                await asyncio.wait_for(anext(stream), 2)
            self.assertEqual(ctx.exception.code, "stream_interrupted")

    async def test_request_timeout_isolates_stalled_call(self) -> None:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            for _ in range(2):
                _, raw = await _read_frame(reader)
                req = json.loads(raw.decode("utf-8"))
                if req["method"] == "fast":
                    await _write_json(
                        writer,
                        {"frame": "response", "id": req["id"], "ok": True, "result": {"ok": 1}},
                    )
            await asyncio.sleep(1.0)
            writer.close()

        root, _ = await self._start_server(handle)
        tr = DaemonTransport(
            paths=AppPaths.resolve(root),
            client_name="timeout-test",
            client_version="2.0.0",
            auto_spawn=False,
            retry_timeout_seconds=0.15,
        )
        await tr.connect()
        try:
            stalled = asyncio.create_task(tr.call("slow"))
            fast = await tr.call("fast")
            self.assertEqual(fast, {"ok": 1})
            with self.assertRaises(BackendError) as ctx:
                await stalled
            self.assertEqual(ctx.exception.code, "timeout")
        finally:
            await tr.close()

    async def test_auth_login_skips_client_rpc_timeout(self) -> None:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            while True:
                try:
                    _, raw = await _read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                req = json.loads(raw.decode("utf-8"))
                if req["method"] == "accounts.auth_login":
                    await asyncio.sleep(0.30)
                    await _write_json(
                        writer,
                        {
                            "frame": "response",
                            "id": req["id"],
                            "ok": True,
                            "result": {
                                "key": "chatgpt:personal",
                                "provider": "chatgpt",
                                "label": "personal",
                                "enabled": True,
                            },
                        },
                    )
            writer.close()

        root, _ = await self._start_server(handle)
        async with SiopeBackend.open(root, client_name="login-test", auto_spawn=False) as backend:
            backend.accounts._t.retry_timeout_seconds = 0.08
            acc = await backend.accounts.auth_login("chatgpt", browser="edge")
            self.assertEqual(acc.key, "chatgpt:personal")

    async def test_push_events_and_unsubscribe_do_not_stall_rpcs(self) -> None:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            while True:
                try:
                    _, raw = await _read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                req = json.loads(raw.decode("utf-8"))
                if req["method"] == "events.subscribe":
                    await _write_json(
                        writer,
                        {"frame": "response", "id": req["id"], "ok": True, "result": {}},
                    )
                    await _write_json(
                        writer,
                        {"frame": "event", "event_type": "chat.created", "data": {"n": 1}},
                    )
                elif req["method"] == "daemon.status":
                    await _write_json(
                        writer,
                        {"frame": "event", "event_type": "chat.created", "data": {"n": 2}},
                    )
                    await _write_json(
                        writer,
                        {"frame": "response", "id": req["id"], "ok": True, "result": {"ok": True}},
                    )
                else:
                    await _write_json(
                        writer,
                        {"frame": "response", "id": req["id"], "ok": True, "result": {}},
                    )
            writer.close()

        root, _ = await self._start_server(handle)
        async with SiopeBackend.open(root, client_name="ev-test", auto_spawn=False) as backend:
            seen: list[int] = []
            got_two = asyncio.Event()

            def on_ev(ev: Any) -> None:
                seen.append(ev.data["n"])
                if len(seen) >= 2:
                    got_two.set()

            sub = await backend.events.subscribe(on_ev)
            self.assertEqual((await backend.status())["ok"], True)
            await asyncio.wait_for(got_two.wait(), timeout=2.0)
            self.assertEqual(seen, [1, 2])
            await sub.close()

    async def test_binary_audio_frame_wire_format_zero_base64(self) -> None:
        captured: list[tuple[int, bytes]] = []
        done = asyncio.Event()

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            while True:
                try:
                    kind, raw = await _read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                if kind == FRAME_JSON:
                    req = json.loads(raw.decode("utf-8"))
                    if req.get("method") == "audio.session_start":
                        await _write_json(
                            writer,
                            {
                                "frame": "response",
                                "id": req["id"],
                                "ok": True,
                                "result": {"stream_id": 7},
                            },
                        )
                    elif req.get("method") == "audio.session_finish":
                        await _write_json(
                            writer,
                            {"frame": "response", "id": req["id"], "ok": True, "result": {}},
                        )
                        await _write_json(
                            writer,
                            {
                                "frame": "audio_event",
                                "stream_id": 7,
                                "event": {"text": "ok", "is_final": True},
                                "done": True,
                            },
                        )
                elif kind == FRAME_AUDIO:
                    captured.append((kind, raw))
                    done.set()
            writer.close()

        pcm = bytes(range(160))
        root, _ = await self._start_server(handle)
        async with SiopeBackend.open(root, client_name="audio-wire", auto_spawn=False) as backend:
            async with await backend.audio.session(
                "chatgpt:main", sample_rate_hz=16000, channels=1
            ) as s:
                await s.send(pcm)
                await asyncio.wait_for(done.wait(), timeout=2.0)
                await s.finish()

        self.assertEqual(len(captured), 1)
        kind, payload = captured[0]
        self.assertEqual(kind, FRAME_AUDIO)
        stream_id = struct.unpack("<I", payload[:4])[0]
        self.assertEqual(stream_id, 7)
        self.assertEqual(payload[4:], pcm)

    async def test_error_metadata_roundtrip_and_eof_disconnect(self) -> None:
        states: list[str] = []

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            # 1) rate_limited with retry_after + detail + provider
            _, raw = await _read_frame(reader)
            r1 = json.loads(raw.decode("utf-8"))
            await _write_json(
                writer,
                {
                    "frame": "response",
                    "id": r1["id"],
                    "ok": False,
                    "error": {
                        "code": "rate_limited",
                        "message": "slow down",
                        "retry_after": 4.25,
                        "detail_code": "http_429",
                        "provider": "chatgpt",
                    },
                },
            )
            # 2) duplicate_session with existing_account_key
            _, raw = await _read_frame(reader)
            r2 = json.loads(raw.decode("utf-8"))
            await _write_json(
                writer,
                {
                    "frame": "response",
                    "id": r2["id"],
                    "ok": False,
                    "error": {
                        "code": "duplicate_session",
                        "message": "already imported",
                        "existing_account_key": "chatgpt:main",
                    },
                },
            )
            # 3) abrupt EOF while third request is pending
            try:
                await _read_frame(reader)
            except asyncio.IncompleteReadError:
                return
            writer.close()
            await writer.wait_closed()

        root, _ = await self._start_server(handle)
        tr = DaemonTransport(
            paths=AppPaths.resolve(root),
            client_name="err-test",
            client_version="2.0.0",
            auto_spawn=False,
            retry_timeout_seconds=0.0,
            on_state_change=states.append,
        )
        await tr.connect()
        try:
            with self.assertRaises(RateLimitedError) as rl:
                await tr.call("op1")
            self.assertEqual(rl.exception.retry_after, 4.25)
            self.assertEqual(rl.exception.detail_code, "http_429")
            self.assertEqual(rl.exception.provider, "chatgpt")

            with self.assertRaises(DuplicateSessionError) as dup:
                await tr.call("op2")
            self.assertEqual(dup.exception.existing_account_key, "chatgpt:main")

            with self.assertRaises(BackendError) as eof:
                await tr.call("op3")
            self.assertEqual(eof.exception.code, "daemon_unavailable")
        finally:
            await tr.close()
        self.assertEqual(states[-1], "disconnected")

    async def test_wait_research_skips_client_rpc_timeout_and_slow_methods_registered(self) -> None:
        from siopechat_backend._transport import _SYNC_RPC_METHODS

        for method in (
            "projects.sync",
            "accounts.auth_from_browser",
            "accounts.verify",
            "downloads.artifact",
            "audio.transcribe",
        ):
            self.assertIn(method, _SYNC_RPC_METHODS)

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await self._hello_handshake(reader, writer)
            _, raw = await _read_frame(reader)
            req = json.loads(raw.decode("utf-8"))
            await asyncio.sleep(0.15)
            await _write_json(
                writer,
                {
                    "frame": "response",
                    "id": req["id"],
                    "ok": True,
                    "result": {
                        "status": "completed",
                        "session_id": "s1",
                        "plan_id": "p1",
                        "plan_title": "Plan",
                        "plan_steps": [],
                    },
                },
            )

        root, _ = await self._start_server(handle)
        tr = DaemonTransport(
            paths=AppPaths.resolve(root),
            client_name="research-timeout-test",
            client_version="2.0.5",
            auto_spawn=False,
            retry_timeout_seconds=0.05,
        )
        await tr.connect()
        try:
            backend = SiopeBackend(tr)
            rec = await backend.messages.wait_research("c1", "m1", timeout=300.0)
            self.assertEqual(rec.status, "completed")
        finally:
            await tr.close()


class PythonRealDaemonIpcTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_daemon_full_duplex_ipc(self) -> None:
        """Smoke-test real siopechat-daemon IPC (UDS on POSIX, OVERLAPPED Named Pipe on Windows)."""
        from siopechat_backend._daemon_bin import find_daemon_binary

        try:
            daemon_bin = find_daemon_binary()
        except FileNotFoundError:
            self.skipTest("siopechat-daemon binary not built")

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = Path(tmp) / "siopechat"
            pid = 0
            try:
                async with SiopeBackend.open(
                    root,
                    client_name="ipc-smoke",
                    daemon_bin=daemon_bin,
                    mock=True,
                    auto_spawn=True,
                    retry_timeout_seconds=10.0,
                ) as backend:
                    await backend.subscribe_events()
                    queues = [asyncio.Queue(), asyncio.Queue()]
                    subs = [await backend.events.subscribe(q.put_nowait) for q in queues]
                    await backend.settings.update(history_window_size=31)
                    for queue in queues:
                        event = await asyncio.wait_for(queue.get(), 2)
                        self.assertEqual(event.event_type, "settings.changed")
                    self.assertEqual((await backend.next_event()).event_type, "settings.changed")
                    for sub in subs:
                        await sub.close()
                    self.assertFalse(backend._t._listeners)
                    # Fire concurrent RPCs while the reader loop actively awaits replies/events.
                    results = await asyncio.gather(
                        *(backend.status() for _ in range(8)),
                        backend.accounts.list(),
                        backend.settings.get(),
                    )
                    self.assertEqual(len(results), 10)
                    pid = int(results[0]["pid"])
                    self.assertGreater(pid, 0)
            finally:
                if pid > 0:
                    import os
                    import signal

                    try:
                        os.kill(pid, signal.SIGTERM)
                    except OSError:
                        pass
                    await asyncio.sleep(0.05)


if __name__ == "__main__":
    unittest.main()
