"""Asyncio 5-byte framed (`0x01` JSON / `0x02` binary audio) client transport."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import struct
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ._daemon_bin import find_daemon_binary
from .types import PROTOCOL_VERSION, AppPaths, BackendError, raise_rpc_error

FRAME_JSON = 0x01
FRAME_AUDIO = 0x02
MAX_FRAME_LEN = 16 * 1024 * 1024
_SYNC_RPC_METHODS = frozenset(
    {
        "sync.all",
        "sync.account",
        "chats.sync_account",
        "chats.sync_chat",
        "projects.sync_account",
        "models.sync_account",
    }
)


def windows_pipe_name(home_dir: Path) -> str:
    """Match `AppPaths::windows_pipe_name` in Rust (`src/backend/src/paths.rs`)."""
    digest = hashlib.sha256(str(home_dir).encode("utf-8")).hexdigest()[:16]
    return rf"\\.\pipe\siopechat-daemon-{digest}"


class _WindowsNamedPipe:
    """Zero-dependency Windows Named Pipe handle backed by `CreateFileW`/`ReadFile`/`WriteFile`."""

    def __init__(self, pipe_name: str) -> None:
        import ctypes
        from ctypes import wintypes

        self._ctypes = ctypes
        self._kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        generic_rw = 0x80000000 | 0x40000000
        open_existing = 3
        invalid_handle = wintypes.HANDLE(-1).value

        handle = self._kernel32.CreateFileW(
            pipe_name,
            generic_rw,
            0,
            None,
            open_existing,
            0,
            None,
        )
        if handle == invalid_handle or handle == 0:
            err = ctypes.get_last_error()
            raise OSError(err, f"Failed to open named pipe {pipe_name}: winerror {err}")
        self._handle = handle
        self._closed = False
        self._write_lock = threading.Lock()

    def read_exact(self, n: int) -> bytes:
        if self._closed:
            return b""
        buf = bytearray()
        while len(buf) < n:
            remaining = n - len(buf)
            chunk = self._ctypes.create_string_buffer(remaining)
            read = self._ctypes.c_uint32(0)
            ok = self._kernel32.ReadFile(
                self._handle,
                chunk,
                remaining,
                self._ctypes.byref(read),
                None,
            )
            if not ok or read.value == 0:
                if not buf:
                    return b""
                raise OSError(self._ctypes.get_last_error(), "Incomplete read from named pipe")
            buf.extend(chunk.raw[: read.value])
        return bytes(buf)

    def write_all(self, data: bytes) -> None:
        with self._write_lock:
            if self._closed:
                raise OSError("Named pipe is closed")
            view = memoryview(data)
            offset = 0
            while offset < len(view):
                written = self._ctypes.c_uint32(0)
                part = view[offset:].tobytes()
                ok = self._kernel32.WriteFile(
                    self._handle,
                    part,
                    len(part),
                    self._ctypes.byref(written),
                    None,
                )
                if not ok:
                    err = self._ctypes.get_last_error()
                    raise OSError(err, f"Failed to write to named pipe: winerror {err}")
                offset += written.value

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._kernel32.CloseHandle(self._handle)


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
        retry_timeout_seconds: float = 10.0,
        on_state_change: Callable[[str], None] | None = None,
    ) -> None:
        self.paths = paths
        self.client_name = client_name
        self.client_version = client_version
        self.daemon_bin = daemon_bin or find_daemon_binary()
        self.auto_spawn = auto_spawn
        self.mock = mock
        self.retry_timeout_seconds = max(0.0, float(retry_timeout_seconds))
        self._on_state_change = on_state_change
        self.server_hello: dict[str, Any] = {}
        self._conn_state = "disconnected"
        self._reconnect_lock = asyncio.Lock()
        self._closing = False
        self._events_subscribed = False

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._pipe: _WindowsNamedPipe | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._next_id = 0
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._streams: dict[int, asyncio.Queue[dict[str, Any] | None]] = {}
        self._early_streams: dict[int, list[dict[str, Any]]] = {}
        self._audio_events: dict[int, asyncio.Queue[dict[str, Any] | None]] = {}
        self._early_audio: dict[int, list[dict[str, Any]]] = {}
        self._events_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)

    def _emit_state(self, state: str) -> None:
        if state == self._conn_state:
            return
        self._conn_state = state
        if self._on_state_change is not None:
            try:
                self._on_state_change(state)
            except Exception:
                pass

    async def connect(self, *, timeout_seconds: float | None = None) -> None:
        self._closing = False
        spawned = False
        wait = self.retry_timeout_seconds if timeout_seconds is None else max(0.0, timeout_seconds)
        deadline = time.monotonic() + max(wait, 0.5)
        delay = 0.015
        last_err: Exception | None = None
        while True:
            try:
                if os.name == "nt":
                    pipe_name = windows_pipe_name(self.paths.home_dir)
                    self._pipe = await asyncio.to_thread(_WindowsNamedPipe, pipe_name)
                else:
                    reader, writer = await asyncio.open_unix_connection(str(self.paths.socket_path))
                    self._reader = reader
                    self._writer = writer
                await self._handshake()
                self._reader_task = asyncio.create_task(self._read_loop())
                self._emit_state(str(self.server_hello.get("state") or "active"))
                if self._events_subscribed:
                    try:
                        await self._call_once("events.subscribe", {})
                    except Exception:
                        pass
                return
            except BackendError:
                self._emit_state("disconnected")
                raise
            except OSError as exc:
                last_err = exc
                self._emit_state("waking" if spawned else "updating")
                if self.auto_spawn and not spawned:
                    spawned = True
                    self._spawn_daemon()
                if time.monotonic() >= deadline:
                    self._emit_state("disconnected")
                    raise BackendError(
                        f"Could not connect to siopechat-daemon: {last_err}",
                        code="daemon_unavailable",
                    ) from exc
                await asyncio.sleep(delay)
                delay = min(delay * 1.5, 0.25)

    async def _ensure_connected(self) -> None:
        if self._writer is not None or self._pipe is not None:
            return
        async with self._reconnect_lock:
            if self._writer is not None or self._pipe is not None:
                return
            self._emit_state("updating")
            await self.connect(timeout_seconds=self.retry_timeout_seconds)

    def _spawn_daemon(self) -> None:
        cmd = [self.daemon_bin, "--root", str(self.paths.home_dir)]
        if self.mock:
            cmd.append("--mock")
        kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
        }
        if os.name == "nt":
            detached = 0x00000008  # DETACHED_PROCESS
            new_group = 0x00000200  # CREATE_NEW_PROCESS_GROUP
            kwargs["creationflags"] = detached | new_group
        else:
            kwargs["start_new_session"] = True
        subprocess.Popen(cmd, **kwargs)

    async def _send_raw_frame(self, kind: int, payload: bytes, *, drain: bool = True) -> None:
        total = len(payload) + 1
        if total > MAX_FRAME_LEN:
            raise BackendError("Frame exceeds maximum size", code="validation_error")
        frame = struct.pack("<IB", total, kind) + payload
        if self._pipe is not None:
            await asyncio.to_thread(self._pipe.write_all, frame)
            return
        if self._writer is None:
            raise BackendError("Not connected to siopechat-daemon", code="daemon_unavailable")
        self._writer.write(frame)
        if drain or self._writer.transport.get_write_buffer_size() >= 65536:
            await self._writer.drain()

    async def _send_json(self, obj: dict[str, Any]) -> None:
        raw = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        await self._send_raw_frame(FRAME_JSON, raw)

    async def _read_frame(self) -> tuple[int, bytes] | None:
        if self._pipe is not None:
            try:
                hdr = await asyncio.to_thread(self._pipe.read_exact, 5)
            except OSError:
                return None
            if not hdr:
                return None
            declared_len, kind = struct.unpack("<IB", hdr)
            if declared_len < 1 or declared_len > MAX_FRAME_LEN:
                raise BackendError(f"Invalid frame length: {declared_len}", code="protocol_error")
            try:
                payload = await asyncio.to_thread(self._pipe.read_exact, declared_len - 1)
            except OSError:
                return None
            return kind, payload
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
                    if msg.get("event_type") in ("daemon.state_changed", "daemon.state"):
                        new_state = str((msg.get("data") or {}).get("state") or "")
                        if new_state:
                            self._emit_state(new_state)
                    if self._events_queue.full():
                        try:
                            self._events_queue.get_nowait()
                        except asyncio.QueueEmpty:
                            pass
                    await self._events_queue.put(msg)
        finally:
            self._writer = None
            self._reader = None
            if self._pipe is not None:
                self._pipe.close()
                self._pipe = None
            if not self._closing:
                self._emit_state("updating")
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

    async def _call_once(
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
        if self.retry_timeout_seconds > 0:
            timeout_s = (
                max(self.retry_timeout_seconds, 60.0)
                if method in _SYNC_RPC_METHODS
                else self.retry_timeout_seconds
            )
            try:
                return await asyncio.wait_for(fut, timeout=timeout_s)
            except TimeoutError as exc:
                self._pending.pop(rid, None)
                raise BackendError(
                    f"Request '{method}' timed out after {timeout_s:.2f}s",
                    code="timeout",
                ) from exc
        return await fut

    async def call(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        client_req_id: str | None = None,
    ) -> Any:
        if method == "events.subscribe":
            self._events_subscribed = True
        elif method == "events.unsubscribe":
            self._events_subscribed = False
        deadline = time.monotonic() + self.retry_timeout_seconds
        delay = 0.05
        while True:
            try:
                await self._ensure_connected()
                return await self._call_once(method, params, client_req_id=client_req_id)
            except (BackendError, OSError) as exc:
                retryable = isinstance(exc, OSError) or (
                    isinstance(exc, BackendError) and exc.code == "daemon_unavailable"
                )
                if not retryable or self._closing or time.monotonic() >= deadline:
                    raise
                self._emit_state("updating")
                await asyncio.sleep(delay)
                delay = min(delay * 1.5, 0.25)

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
        await self._send_raw_frame(FRAME_AUDIO, struct.pack("<I", stream_id) + pcm, drain=False)

    async def cancel_stream(self, stream_id: int) -> None:
        await self._send_json({"frame": "cancel_stream", "stream_id": stream_id})

    async def next_event(self) -> dict[str, Any]:
        return await self._events_queue.get()

    async def close(self) -> None:
        self._closing = True
        self._emit_state("disconnected")
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
            self._reader_task = None
        if self._pipe is not None:
            self._pipe.close()
            self._pipe = None
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except OSError:
                pass
            self._writer = None
        self._reader = None
