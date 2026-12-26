"""Isolated-venv wheel smoke test executed on every release target before PyPI upload."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

from siopechat_backend import SiopeBackend, __version__, find_daemon_binary


async def _run_ipc_smoke() -> None:
    daemon = find_daemon_binary()
    ver = subprocess.check_output([daemon, "--version"], text=True).strip()
    if __version__ not in ver:
        raise SystemExit(f"Daemon version mismatch: got {ver!r}, expected {__version__!r}")

    with tempfile.TemporaryDirectory() as tmp:
        pid = 0
        try:
            async with SiopeBackend.open(root=tmp, mock=True) as backend:
                status = await backend.status()
                pid = int(status["pid"])
                acc = await backend.accounts.import_cookies(
                    "chatgpt", [{"name": "session", "value": "tok"}], label="smoke"
                )
                if not acc.capabilities:
                    raise SystemExit("Expected non-empty cold capabilities from mock daemon")
                chat = await backend.chats.create(acc.key, title="Smoke")
                events = [u.kind async for u in backend.messages.send(chat.id, "ping")]
                if "completed" not in events:
                    raise SystemExit(f"Mock stream did not complete: {events!r}")
        finally:
            if pid:
                try:
                    os.kill(pid, signal.SIGTERM)
                except OSError:
                    pass

    print(f"Wheel smoke OK ({sys.platform}, {ver}, {Path(daemon).name})")


if __name__ == "__main__":
    asyncio.run(_run_ipc_smoke())
