"""Asyncio 5-byte framed (`0x01` JSON / `0x02` binary audio) client transport."""

from __future__ import annotations

import asyncio
import json
import os
import struct
import subprocess
import time
from pathlib import Path
from typing import Any

from ._daemon_bin import find_daemon_binary
from .types import PROTOCOL_VERSION, AppPaths, BackendError, raise_rpc_error

FRAME_JSON = 0x01
FRAME_AUDIO = 0x02
MAX_FRAME_LEN = 16 * 1024 * 1024


class DaemonTransport:
    """Thin asyncio client over Unix Domain Socket (POSIX) or Named Pipe (Windows)."""

    def __init__(
        self,
        *,
        paths: AppPaths,
        client_name: str,
        client_version: str,
        daemon_bin: str | None = None,
        auto_spawn: bool = True,
        mock: bool = False,
    ) -> None:
        self.paths = paths
        self.client_name = client_name
        self.client_version = client_version
        self.daemon_bin = daemon_bin or find_daemon_binary()
        self.auto_spawn = auto_spawn
        self.mock = mock
        self.server_hello: dict[str, Any] = {}

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._next_id = 0
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._streams: dict[int, asyncio.Queue[dict[str, Any] | None]] = {}
        self._early_streams: dict[int, list[dict[str, Any]]] = {}
        self._audio_events: dict[int, asyncio.Queue[dict[str, Any] | None]] = {}
        self._early_audio: dict[int, list[dict[str, Any]]] = {}
        self._events_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)

    async def connect(self) -> None:
        spawned = False
        deadline = time.monotonic() + 5.0
        last_err: Exception | None = None
        while True:
            try:
                if os.name == "nt":
                    raise BackendError(
                        "Windows Named Pipe Python transport adapter pending; use siopechat-client.",
                        code="unsupported_feature",
                    )
                reader, writer = await asyncio.open_unix_connection(str(self.paths.socket_path))
                self._reader = reader
                self._writer = writer
                await self._handshake()
                self._reader_task = asyncio.create_task(self._read_loop())
                return
            except BackendError:
                raise
            except OSError as exc:
                last_err = exc
                if self.auto_spawn and not spawned:
                    spawned = True
                    self._spawn_daemon()
                if time.monotonic() >= deadline:
                    raise BackendError(
                        f"Could not connect to siopechat-daemon: {last_err}",
                        code="daemon_unavailable",
                    ) from exc
                await asyncio.sleep(0.015)

    def _spawn_daemon(self) -> None:
        cmd = [self.daemon_bin, "--root", str(self.paths.home_dir)]
        if self.mock:
            cmd.append("--mock")
        subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    async def _send_raw_frame(self, kind: int, payload: bytes) -> None:
        if self._writer is None:
            raise BackendError("Not connected to siopechat-daemon", code="daemon_unavailable")
        total = len(payload) + 1
        if total > MAX_FRAME_LEN:
            raise BackendError("Frame exceeds maximum size", code="validation_error")
        self._writer.write(struct.pack("<IB", total, kind) + payload)
        await self._writer.drain()

    async def _send_json(self, obj: dict[str, Any]) -> None:
        raw = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        await self._send_raw_frame(FRAME_JSON, raw)

    async def _read_frame(self) -> tuple[int, bytes] | None:
        assert self._reader is not None
        try:
            hdr = await self._reader.readexactly(5)
        except asyncio.IncompleteReadError:
            return None
        declared_len, kind = struct.unpack("<IB", hdr)
        if declared_len < 1 or declared_len > MAX_FRAME_LEN:
            raise BackendError(f"Invalid frame length: {declared_len}", code="protocol_error")
        payload = await self._reader.readexactly(declared_len - 1)
        return kind, payload

    async def _handshake(self) -> None:
        cand_path = self.daemon_bin if Path(self.daemon_bin).is_file() else None
        hello: dict[str, Any] = {
            "frame": "hello",
            "protocol_version": PROTOCOL_VERSION,
            "min_protocol_version": PROTOCOL_VERSION,
            "max_protocol_version": PROTOCOL_VERSION,
            "client_name": self.client_name,
            "client_version": self.client_version,
        }
        if cand_path is not None:
            hello["candidate_daemon_version"] = self.client_version
            hello["candidate_daemon_path"] = cand_path
        await self._send_json(hello)
        item = await self._read_frame()
        if item is None:
            raise BackendError("Daemon closed during handshake", code="daemon_unavailable")
        kind, payload = item
        if kind != FRAME_JSON:
            raise BackendError("Expected JSON handshake reply", code="protocol_error")
        msg = json.loads(payload)
        if msg.get("frame") == "hello_error":
            raise_rpc_error(msg.get("error") or {})
        self.server_hello = msg

    async def _read_loop(self) -> None:
        try:
            while True:
                item = await self._read_frame()
                if item is None:
                    break
                kind, payload = item
                if kind != FRAME_JSON:
                    continue
                msg = json.loads(payload)
                ftype = msg.get("frame")
                if ftype == "response":
                    rid = int(msg["id"])
                    fut = self._pending.pop(rid, None)
                    if fut is not None and not fut.done():
                        if msg.get("error") is not None:
                            try:
                                raise_rpc_error(msg["error"])
                            except Exception as exc:
                                fut.set_exception(exc)
                        else:
                            fut.set_result(msg.get("result"))
                elif ftype == "stream":
                    sid = int(msg["stream_id"])
                    q = self._streams.get(sid)
                    if q is not None:
                        await q.put(msg)
                        if msg.get("done"):
                            self._streams.pop(sid, None)
                            await q.put(None)
                    else:
                        self._early_streams.setdefault(sid, []).append(msg)
                elif ftype == "audio_event":
                    sid = int(msg["stream_id"])
                    q = self._audio_events.get(sid)
                    if q is not None:
                        await q.put(msg)
                        if msg.get("done"):
                            self._audio_events.pop(sid, None)
                            await q.put(None)
                    else:
                        self._early_audio.setdefault(sid, []).append(msg)
                elif ftype == "event":
                    if self._events_queue.full():
                        try:
                            self._events_queue.get_nowait()
                        except asyncio.QueueEmpty:
                            pass
                    await self._events_queue.put(msg)
        finally:
            err = BackendError("Connection to siopechat-daemon closed", code="daemon_unavailable")
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(err)
            self._pending.clear()
            for q in self._streams.values():
                await q.put(None)
            self._streams.clear()
            for q in self._audio_events.values():
                await q.put(None)
            self._audio_events.clear()

    async def call(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        client_req_id: str | None = None,
    ) -> Any:
        self._next_id += 1
        rid = self._next_id
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending[rid] = fut
        req: dict[str, Any] = {
            "frame": "request",
            "id": rid,
            "method": method,
            "params": params or {},
        }
        if client_req_id is not None:
            req["client_req_id"] = client_req_id
        await self._send_json(req)
        return await fut

    async def open_stream(
        self, method: str, params: dict[str, Any]
    ) -> tuple[int, asyncio.Queue[dict[str, Any] | None]]:
        res = await self.call(method, params)
        sid = int(res["stream_id"])
        q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        done = False
        for buffered in self._early_streams.pop(sid, ()):
            await q.put(buffered)
            if buffered.get("done"):
                done = True
        if done:
            await q.put(None)
        else:
            self._streams[sid] = q
        return sid, q

    async def open_audio_stream(
        self, params: dict[str, Any]
    ) -> tuple[int, asyncio.Queue[dict[str, Any] | None]]:
        res = await self.call("audio.session_start", params)
        sid = int(res["stream_id"])
        q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        done = False
        for buffered in self._early_audio.pop(sid, ()):
            await q.put(buffered)
            if buffered.get("done"):
                done = True
        if done:
            await q.put(None)
        else:
            self._audio_events[sid] = q
        return sid, q

    async def push_audio_pcm(self, stream_id: int, pcm: bytes) -> None:
        await self._send_raw_frame(FRAME_AUDIO, struct.pack("<I", stream_id) + pcm)

    async def cancel_stream(self, stream_id: int) -> None:
        await self._send_json({"frame": "cancel_stream", "stream_id": stream_id})

    async def next_event(self) -> dict[str, Any]:
        return await self._events_queue.get()

    async def close(self) -> None:
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
            self._reader_task = None
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except OSError:
                pass
            self._writer = None
        self._reader = None
