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
_UNSET: Any = object()
_SYNC_RPC_METHODS = frozenset(
    {
        "sync.all",
        "sync.account",
        "chats.sync_account",
        "chats.sync_chat",
        "projects.sync",
        "projects.sync_account",
        "models.sync_account",
        "accounts.auth_from_browser",
        "accounts.add_from_browser",
        "accounts.verify",
        "downloads.artifact",
        "downloads.user_attachment",
        "audio.transcribe",
    }
)


def _normalize_windows_pipe_key(raw: str, *, force_windows: bool) -> str:
    had_verbatim = raw.startswith("\\\\?\\")
    if had_verbatim and raw[4:8].upper() == "UNC\\":
        stripped = "\\\\" + raw[8:]
    elif had_verbatim:
        stripped = raw[4:]
    else:
        stripped = raw
    looks_win = stripped.startswith("\\\\") or (
        len(stripped) >= 2 and stripped[0].isalpha() and stripped[1] == ":"
    )
    if force_windows or had_verbatim or looks_win:
        norm = stripped.replace("/", "\\")
        while norm.endswith("\\") and not (len(norm) == 3 and norm[1] == ":"):
            norm = norm[:-1]
        return norm.lower()
    return stripped


def windows_pipe_name(home_dir: Path | str) -> str:
    """Match `AppPaths::windows_pipe_name` in Rust (`src/backend/src/paths.rs`)."""
    raw = str(home_dir)
    if os.name == "nt":
        try:
            resolved = str(Path(home_dir).resolve(strict=False))
        except OSError:
            resolved = raw
    elif raw.startswith("\\\\") or (len(raw) >= 2 and raw[0].isalpha() and raw[1] == ":"):
        resolved = raw
    else:
        resolved = str(Path(home_dir).resolve(strict=False))
    key = _normalize_windows_pipe_key(resolved, force_windows=(os.name == "nt"))
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
    return rf"\\.\pipe\siopechat-daemon-{digest}"


class _WindowsNamedPipe:
    """Zero-dependency full-duplex Windows Named Pipe using OVERLAPPED I/O."""

    def __init__(self, pipe_name: str) -> None:
        import ctypes
        from ctypes import wintypes

        class _Overlapped(ctypes.Structure):
            _fields_ = [
                ("Internal", ctypes.c_void_p),
                ("InternalHigh", ctypes.c_void_p),
                ("Offset", wintypes.DWORD),
                ("OffsetHigh", wintypes.DWORD),
                ("hEvent", wintypes.HANDLE),
            ]

        self._ctypes = ctypes
        self._wintypes = wintypes
        self._overlapped_cls = _Overlapped
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)

        k32.CreateFileW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.c_void_p,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        k32.CreateFileW.restype = wintypes.HANDLE
        k32.WaitNamedPipeW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD]
        k32.WaitNamedPipeW.restype = wintypes.BOOL
        k32.CreateEventW.argtypes = [
            ctypes.c_void_p,
            wintypes.BOOL,
            wintypes.BOOL,
            wintypes.LPCWSTR,
        ]
        k32.CreateEventW.restype = wintypes.HANDLE
        k32.ResetEvent.argtypes = [wintypes.HANDLE]
        k32.ResetEvent.restype = wintypes.BOOL
        k32.ReadFile.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.POINTER(_Overlapped),
        ]
        k32.ReadFile.restype = wintypes.BOOL
        k32.WriteFile.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.POINTER(_Overlapped),
        ]
        k32.WriteFile.restype = wintypes.BOOL
        k32.GetOverlappedResult.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_Overlapped),
            ctypes.POINTER(wintypes.DWORD),
            wintypes.BOOL,
        ]
        k32.GetOverlappedResult.restype = wintypes.BOOL
        k32.CancelIoEx.argtypes = [wintypes.HANDLE, ctypes.POINTER(_Overlapped)]
        k32.CancelIoEx.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL
        self._kernel32 = k32

        generic_rw = 0x80000000 | 0x40000000
        open_existing = 3
        file_flag_overlapped = 0x40000000
        error_pipe_busy = 231
        invalid_handle = wintypes.HANDLE(-1).value

        handle = k32.CreateFileW(
            pipe_name, generic_rw, 0, None, open_existing, file_flag_overlapped, None
        )
        if handle == invalid_handle or not handle:
            err = ctypes.get_last_error()
            if err == error_pipe_busy and k32.WaitNamedPipeW(pipe_name, 1000):
                handle = k32.CreateFileW(
                    pipe_name, generic_rw, 0, None, open_existing, file_flag_overlapped, None
                )
            if handle == invalid_handle or not handle:
                err = ctypes.get_last_error()
                raise OSError(err, f"Failed to open named pipe {pipe_name}: winerror {err}")

        read_ev = k32.CreateEventW(None, True, False, None)
        write_ev = k32.CreateEventW(None, True, False, None)
        if not read_ev or not write_ev:
            err = ctypes.get_last_error()
            if read_ev:
                k32.CloseHandle(read_ev)
            if write_ev:
                k32.CloseHandle(write_ev)
            k32.CloseHandle(handle)
            raise OSError(err, f"Failed to create overlapped pipe events: winerror {err}")

        self._handle = handle
        self._read_event = read_ev
        self._write_event = write_ev
        self._read_ov = _Overlapped()
        self._write_ov = _Overlapped()
        self._read_buf = ctypes.create_string_buffer(65536)
        self._state_mu = threading.Lock()
        self._state_cv = threading.Condition(self._state_mu)
        self._write_lock = threading.Lock()
        self._closed = False
        self._handles_closed = False
        self._inflight = 0

    def _enter_io(self) -> bool:
        with self._state_mu:
            if self._closed:
                return False
            self._inflight += 1
            return True

    def _leave_io(self) -> None:
        with self._state_cv:
            self._inflight -= 1
            if self._inflight == 0:
                self._state_cv.notify_all()

    def _read_exact_locked(self, n: int) -> bytes:
        error_io_pending = 997
        error_broken_pipe = 109
        error_pipe_not_connected = 233
        error_operation_aborted = 995
        eof_errors = (error_broken_pipe, error_pipe_not_connected, error_operation_aborted)

        if n == 0:
            return b""
        if len(self._read_buf) < n:
            self._read_buf = self._ctypes.create_string_buffer(max(n, len(self._read_buf) * 2))

        ctypes = self._ctypes
        k32 = self._kernel32
        ov = self._read_ov
        buf_addr = ctypes.addressof(self._read_buf)
        got = 0
        while got < n:
            with self._state_mu:
                if self._closed:
                    return b""
            k32.ResetEvent(self._read_event)
            ov.Internal = None
            ov.InternalHigh = None
            ov.Offset = 0
            ov.OffsetHigh = 0
            ov.hEvent = self._read_event
            read = self._wintypes.DWORD(0)
            ok = k32.ReadFile(
                self._handle,
                ctypes.c_void_p(buf_addr + got),
                n - got,
                ctypes.byref(read),
                ctypes.byref(ov),
            )
            if not ok:
                err = ctypes.get_last_error()
                if err == error_io_pending:
                    if not k32.GetOverlappedResult(
                        self._handle, ctypes.byref(ov), ctypes.byref(read), True
                    ):
                        err = ctypes.get_last_error()
                        if err in eof_errors or self._closed:
                            return b""
                        raise OSError(err, f"Read from named pipe failed: winerror {err}")
                elif err in eof_errors or self._closed:
                    return b""
                else:
                    raise OSError(err, f"Read from named pipe failed: winerror {err}")
            if read.value == 0:
                return b""
            got += read.value
        return ctypes.string_at(buf_addr, n)

    def read_exact(self, n: int) -> bytes:
        if not self._enter_io():
            return b""
        try:
            return self._read_exact_locked(n)
        finally:
            self._leave_io()

    def read_frame(self, max_frame_len: int) -> tuple[int, bytes] | None:
        if not self._enter_io():
            return None
        try:
            hdr = self._read_exact_locked(5)
            if not hdr:
                return None
            declared_len, kind = struct.unpack("<IB", hdr)
            if declared_len < 1 or declared_len > max_frame_len:
                raise BackendError(f"Invalid frame length: {declared_len}", code="protocol_error")
            payload = self._read_exact_locked(declared_len - 1)
            if len(payload) != declared_len - 1:
                return None
            return kind, payload
        finally:
            self._leave_io()

    def write_all(self, data: bytes) -> None:
        error_io_pending = 997
        ctypes = self._ctypes
        k32 = self._kernel32
        with self._write_lock:
            if not self._enter_io():
                raise OSError("Named pipe is closed")
            try:
                total = len(data)
                if total == 0:
                    return
                buf = (ctypes.c_char * total).from_buffer_copy(data)
                buf_addr = ctypes.addressof(buf)
                ov = self._write_ov
                offset = 0
                while offset < total:
                    with self._state_mu:
                        if self._closed:
                            raise OSError("Named pipe is closed")
                    k32.ResetEvent(self._write_event)
                    ov.Internal = None
                    ov.InternalHigh = None
                    ov.Offset = 0
                    ov.OffsetHigh = 0
                    ov.hEvent = self._write_event
                    written = self._wintypes.DWORD(0)
                    ok = k32.WriteFile(
                        self._handle,
                        ctypes.c_void_p(buf_addr + offset),
                        total - offset,
                        ctypes.byref(written),
                        ctypes.byref(ov),
                    )
                    if not ok:
                        err = ctypes.get_last_error()
                        if err == error_io_pending:
                            if not k32.GetOverlappedResult(
                                self._handle, ctypes.byref(ov), ctypes.byref(written), True
                            ):
                                err = ctypes.get_last_error()
                                raise OSError(err, f"Write to named pipe failed: winerror {err}")
                        else:
                            raise OSError(err, f"Write to named pipe failed: winerror {err}")
                    if written.value == 0:
                        raise OSError("Named pipe write made no progress")
                    offset += written.value
            finally:
                self._leave_io()

    def request_close(self) -> None:
        with self._state_mu:
            if self._closed:
                return
            self._closed = True
            self._kernel32.CancelIoEx(self._handle, None)

    def close(self) -> None:
        with self._state_cv:
            self._closed = True
            if self._handles_closed:
                return
            self._kernel32.CancelIoEx(self._handle, None)
            while self._inflight > 0:
                self._state_cv.wait(timeout=0.005)
                if self._inflight > 0:
                    self._kernel32.CancelIoEx(self._handle, None)
            self._handles_closed = True
            handle = self._handle
            read_ev = self._read_event
            write_ev = self._write_event
        self._kernel32.CloseHandle(read_ev)
        self._kernel32.CloseHandle(write_ev)
        self._kernel32.CloseHandle(handle)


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
        self._pending_streams: dict[int, asyncio.Queue[dict[str, Any] | None]] = {}
        self._audio_events: dict[int, asyncio.Queue[dict[str, Any] | None]] = {}
        self._early_audio: dict[int, list[dict[str, Any]]] = {}
        self._events_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)
        self._listeners: set[asyncio.Queue[dict[str, Any]]] = set()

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
            new_group = 0x00000200  # CREATE_NEW_PROCESS_GROUP
            no_window = 0x08000000  # CREATE_NO_WINDOW
            kwargs["creationflags"] = new_group | no_window
        else:
            kwargs["start_new_session"] = True
        process = subprocess.Popen(cmd, **kwargs)
        # The daemon may outlive the client. Reap it if it exits first, without
        # tying its lifetime to the event loop or delaying interpreter shutdown.
        threading.Thread(target=process.wait, name="siopechat-daemon-wait", daemon=True).start()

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
                return await asyncio.to_thread(self._pipe.read_frame, MAX_FRAME_LEN)
            except OSError:
                return None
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
                                # The caller may clear traceback frames while this reader is still running.
                                fut.set_exception(exc.with_traceback(None))
                        else:
                            result = msg.get("result")
                            stream = self._pending_streams.pop(rid, None)
                            if stream is not None:
                                # The daemon queues the response before forwarding chunks.
                                # Bind here, before another frame or EOF can arrive.
                                if not isinstance(result, dict) or not isinstance(
                                    result.get("stream_id"), int
                                ):
                                    fut.set_exception(
                                        BackendError("Missing stream id", code="protocol_error")
                                    )
                                    continue
                                self._streams[result["stream_id"]] = stream
                            fut.set_result(result)
                elif ftype == "stream":
                    sid = int(msg["stream_id"])
                    q = self._streams.get(sid)
                    if q is not None:
                        await q.put(msg)
                        if msg.get("done"):
                            self._streams.pop(sid, None)
                            await q.put(None)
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
                    self._enqueue_event(self._events_queue, msg)
                    for listener in self._listeners:
                        self._enqueue_event(listener, msg)
        finally:
            writer, self._writer = self._writer, None
            if writer is not None:
                writer.close()
            self._reader = None
            if self._pipe is not None:
                self._pipe.close()
                self._pipe = None
            if not self._closing:
                self._emit_state("updating")
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(
                        BackendError(
                            "Connection to siopechat-daemon closed", code="daemon_unavailable"
                        )
                    )
            self._pending.clear()
            self._pending_streams.clear()
            self._early_audio.clear()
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
        stream: asyncio.Queue[dict[str, Any] | None] | None = None,
        timeout: float | None = _UNSET,
    ) -> Any:
        self._next_id += 1
        rid = self._next_id
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending[rid] = fut
        if stream is not None:
            self._pending_streams[rid] = stream
        req: dict[str, Any] = {
            "frame": "request",
            "id": rid,
            "method": method,
            "params": params or {},
        }
        if client_req_id is not None:
            req["client_req_id"] = client_req_id
        try:
            await self._send_json(req)
            if timeout is None or (timeout is _UNSET and self.retry_timeout_seconds <= 0):
                return await fut
            if timeout is not _UNSET:
                timeout_s = float(timeout)
            else:
                timeout_s = (
                    max(self.retry_timeout_seconds, 60.0)
                    if method in _SYNC_RPC_METHODS
                    else self.retry_timeout_seconds
                )
            try:
                return await asyncio.wait_for(fut, timeout=timeout_s)
            except asyncio.TimeoutError as exc:
                raise BackendError(
                    f"Request '{method}' timed out after {timeout_s:.2f}s",
                    code="timeout",
                ) from exc
        finally:
            self._pending.pop(rid, None)
            self._pending_streams.pop(rid, None)

    async def call(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        client_req_id: str | None = None,
        timeout: float | None = _UNSET,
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
                return await self._call_once(
                    method,
                    params,
                    client_req_id=client_req_id,
                    timeout=timeout,
                )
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
        # A lost acknowledgement does not mean the daemon failed to send the prompt.
        await self._ensure_connected()
        q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        try:
            res = await self._call_once(method, params, stream=q)
        except asyncio.CancelledError:
            for sid, current in tuple(self._streams.items()):
                if current is q:
                    self._streams.pop(sid)
            raise
        return int(res["stream_id"]), q

    def release_stream(self, sid: int, q: asyncio.Queue[dict[str, Any] | None]) -> None:
        if self._streams.get(sid) is q:
            self._streams.pop(sid)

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

    @staticmethod
    def _enqueue_event(queue: asyncio.Queue[dict[str, Any]], msg: dict[str, Any]) -> None:
        # Slow callbacks cannot block RPC replies or other subscribers.
        if queue.full():
            queue.get_nowait()
        queue.put_nowait(msg)

    def add_listener(self) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)
        self._listeners.add(queue)
        return queue

    def remove_listener(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        self._listeners.discard(queue)

    async def next_event(self) -> dict[str, Any]:
        return await self._events_queue.get()

    async def close(self) -> None:
        self._closing = True
        self._emit_state("disconnected")
        pipe, writer = self._pipe, self._writer
        if pipe is not None:
            pipe.request_close()
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
            self._reader_task = None
        if pipe is not None:
            await asyncio.to_thread(pipe.close)
            self._pipe = None
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
            self._writer = None
        self._reader = None
