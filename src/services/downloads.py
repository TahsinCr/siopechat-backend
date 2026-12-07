"""Artifact downloads (via webaiprovider), terminal code/text previews, and chat export."""

from __future__ import annotations

import asyncio
import codecs
import mimetypes
import os
import time
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Any

import orjson

from ..events import BackendEventDispatcher, EventNames
from ..paths import AppPaths
from ..storage.files import (
    atomic_write_bytes,
    reserve_unique_path,
    safe_join,
    sanitize_filename,
)
from ..storage.sqlite import AsyncSQLite
from ..types import (
    ArtifactRecord,
    ChatSummary,
    DownloadRecord,
    ExportFormat,
    FilePreview,
    MessageRecord,
    NotFoundError,
    StorageError,
    UserAttachmentRecord,
    ValidationError,
)
from .chats import ChatsService

_LANGUAGE_BY_EXT: dict[str, str] = {
    ".py": "python",
    ".pyi": "python",
    ".js": "javascript",
    ".mjs": "javascript",
    ".cjs": "javascript",
    ".jsx": "jsx",
    ".ts": "typescript",
    ".tsx": "tsx",
    ".json": "json",
    ".jsonc": "json",
    ".md": "markdown",
    ".markdown": "markdown",
    ".txt": "text",
    ".log": "text",
    ".yml": "yaml",
    ".yaml": "yaml",
    ".toml": "toml",
    ".ini": "ini",
    ".cfg": "ini",
    ".sh": "bash",
    ".bash": "bash",
    ".zsh": "bash",
    ".rs": "rust",
    ".go": "go",
    ".c": "c",
    ".h": "c",
    ".cpp": "cpp",
    ".hpp": "cpp",
    ".java": "java",
    ".kt": "kotlin",
    ".sql": "sql",
    ".html": "html",
    ".htm": "html",
    ".css": "css",
    ".scss": "scss",
    ".xml": "xml",
    ".csv": "csv",
    ".tsv": "tsv",
    ".diff": "diff",
    ".patch": "diff",
}


class DownloadsService:
    """Delegates remote artifact downloads to AsyncChat.download and safely previews/exports files."""

    def __init__(
        self,
        db: AsyncSQLite,
        paths: AppPaths,
        chats: ChatsService,
        events: BackendEventDispatcher,
    ) -> None:
        self._db = db
        self._paths = paths
        self._chats = chats
        self._events = events

    def _assert_managed_path(self, candidate: Path) -> Path:
        resolved = candidate.resolve()
        allowed_roots = (self._paths.downloads_dir.resolve(), self._paths.artifacts_dir.resolve())
        for root in allowed_roots:
            if resolved == root or root in resolved.parents:
                if candidate.is_symlink():
                    raise StorageError(
                        f"Refusing symlink preview/removal: {candidate}", code="unsafe_symlink"
                    )
                return resolved
        raise StorageError(
            f"Path outside managed downloads/artifacts directories: {candidate}",
            code="path_traversal",
        )

    async def download_artifact(
        self,
        chat_id: str,
        artifact: ArtifactRecord | Any,
        *,
        filename: str | None = None,
    ) -> DownloadRecord:
        """Download remote artifact via webaiprovider or copy offloaded inline artifact into downloads_dir."""
        summary, handle = await self._chats.ensure_handle(chat_id)
        art_name = filename or str(
            getattr(artifact, "name", None) or getattr(artifact, "id", "artifact")
        )
        art_title = str(getattr(artifact, "title", None) or art_name)
        mime_type = str(getattr(artifact, "mime_type", None) or "application/octet-stream")
        download_id = f"dl_{uuid.uuid4().hex[:12]}"
        now = time.time()

        try:
            local_src = getattr(artifact, "local_path", None)
            inline_content = getattr(artifact, "content", None)
            if local_src is not None and Path(str(local_src)).exists():
                src_resolved = self._assert_managed_path(Path(str(local_src)))
                payload = await asyncio.to_thread(src_resolved.read_bytes)
            elif inline_content is not None:
                payload = (
                    inline_content.encode("utf-8")
                    if isinstance(inline_content, str)
                    else bytes(inline_content)
                )
            else:
                raw_target = getattr(artifact, "download_url", None) or getattr(
                    artifact, "id", None
                )
                if isinstance(artifact, ArtifactRecord):
                    if raw_target is None:
                        raise ValidationError("ArtifactRecord has no download_url or id")
                    target_arg: Any = str(raw_target)
                else:
                    target_arg = raw_target if raw_target is not None else artifact
                payload = await handle.download(target_arg)

            record = DownloadRecord(
                id=download_id,
                account_key=summary.account_key,
                chat_id=chat_id,
                title=art_title,
                name=art_name,
                path="",
                mime_type=mime_type,
                size_bytes=len(payload),
                state="completed",
                error=None,
                created_at=now,
            )
            return await self._save_download(record, payload)
        except Exception as exc:
            failed = DownloadRecord(
                id=download_id,
                account_key=summary.account_key,
                chat_id=chat_id,
                title=art_title,
                name=sanitize_filename(art_name),
                path="",
                mime_type=mime_type,
                size_bytes=0,
                state="failed",
                error=str(exc),
                created_at=now,
            )
            await self._persist_download(failed)
            await self._events.emit(
                EventNames.DOWNLOAD_FAILED,
                account_key=summary.account_key,
                chat_id=chat_id,
                data={"download_id": failed.id, "error": str(exc)},
            )
            raise

    async def _save_download(self, record: DownloadRecord, payload: bytes) -> DownloadRecord:
        async def commit() -> DownloadRecord:
            target = await asyncio.to_thread(
                _write_unique_file, self._paths.downloads_dir, record.name, payload
            )
            completed = replace(record, name=target.name, path=str(target))
            try:
                await self._persist_download(completed)
            except Exception:
                await asyncio.to_thread(target.unlink, missing_ok=True)
                raise
            await self._events.emit(
                EventNames.DOWNLOAD_COMPLETED,
                account_key=completed.account_key,
                chat_id=completed.chat_id,
                data={"download_id": completed.id, "size_bytes": completed.size_bytes},
            )
            return completed

        # Once the payload arrives, keep the file and its registry entry in the same outcome.
        task = asyncio.create_task(commit(), name="siopechat-download-commit")
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await asyncio.gather(asyncio.shield(task), return_exceptions=True)
            raise

    async def _persist_download(self, record: DownloadRecord) -> None:
        await self._db.execute(
            """
            INSERT INTO downloads(
                id, account_key, chat_id, title, name, path, mime_type, size_bytes, state, error, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.id,
                record.account_key,
                record.chat_id,
                record.title,
                record.name,
                record.path,
                record.mime_type,
                record.size_bytes,
                record.state,
                record.error,
                record.created_at,
            ),
        )

    async def list_downloads(
        self,
        *,
        account_key: str | None = None,
        chat_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[DownloadRecord, ...]:
        """Return download history ordered newest first after applying optional filters."""
        filters: list[str] = []
        params: list[Any] = []
        for name, value in (("account_key", account_key), ("chat_id", chat_id)):
            if value is not None:
                filters.append(f"{name} = ?")
                params.append(value)
        where = " WHERE " + " AND ".join(filters) if filters else ""
        rows = await self._db.fetch_all(
            f"SELECT * FROM downloads{where} ORDER BY created_at DESC LIMIT ? OFFSET ?",
            (*params, max(1, limit), max(0, offset)),
        )
        return tuple(
            DownloadRecord(
                id=str(r["id"]),
                account_key=str(r["account_key"]),
                chat_id=str(r["chat_id"]),
                title=str(r["title"]),
                name=str(r["name"]),
                path=str(r["path"]),
                mime_type=str(r["mime_type"]),
                size_bytes=int(r["size_bytes"]),
                state=r["state"],
                error=r["error"],
                created_at=float(r["created_at"]),
            )
            for r in rows
        )

    async def list_chat_attachments(self, chat_id: str) -> tuple[UserAttachmentRecord, ...]:
        """Return all user-uploaded attachments recorded across turns in a chat."""
        messages = await self._chats.get_all_messages(chat_id)
        collected: list[UserAttachmentRecord] = []
        for msg in messages:
            collected.extend(msg.attachments)
        return tuple(collected)

    async def download_user_attachment(
        self,
        chat_id: str,
        attachment_name: str,
    ) -> DownloadRecord:
        """Copy/export a previously uploaded user attachment cleanly into downloads_dir."""
        summary = await self._chats.get_summary(chat_id)
        attachments = await self.list_chat_attachments(chat_id)
        match = next(
            (
                att
                for att in reversed(attachments)
                if att.name == attachment_name or att.id == attachment_name
            ),
            None,
        )
        if match is None:
            raise NotFoundError(
                f"Unknown chat attachment: {attachment_name}",
                code="attachment_not_found",
            )
        if not match.local_path or not Path(match.local_path).exists():
            raise NotFoundError(
                f"Attachment file is no longer available locally: {match.name}",
                code="attachment_file_missing",
            )
        src = Path(match.local_path).resolve()
        if not src.is_file():
            raise StorageError(
                f"Attachment source is not a regular file: {src}", code="invalid_file"
            )
        payload = await asyncio.to_thread(src.read_bytes)
        record = DownloadRecord(
            id=f"dl_{uuid.uuid4().hex[:12]}",
            account_key=summary.account_key,
            chat_id=chat_id,
            title=match.name,
            name=match.name,
            path="",
            mime_type=match.mime_type,
            size_bytes=len(payload),
            state="completed",
            error=None,
            created_at=time.time(),
        )
        return await self._save_download(record, payload)

    async def remove_download(self, download_id: str, *, delete_file: bool = False) -> None:
        """Delete a download entry and optionally remove its file if inside managed storage."""
        async with self._db.resource_lock("download", download_id):
            row = await self._db.fetch_one(
                "SELECT path, state FROM downloads WHERE id = ?", (download_id,)
            )
            if row is None:
                raise NotFoundError(f"Unknown download: {download_id}", code="download_not_found")
            if delete_file and row["state"] == "completed" and row["path"]:
                candidate = Path(str(row["path"]))
                if candidate.exists():
                    resolved = self._assert_managed_path(candidate)
                    await asyncio.to_thread(resolved.unlink, True)
            await self._db.execute("DELETE FROM downloads WHERE id = ?", (download_id,))

    async def read_preview(
        self,
        path_or_artifact: str | os.PathLike[str] | ArtifactRecord,
        *,
        max_bytes: int = 512 * 1024,
        encoding: str = "utf-8",
    ) -> FilePreview:
        """Safely read bounded code, text, JSON, or Markdown preview for terminal viewing."""
        if max_bytes < 1:
            raise ValidationError("max_bytes must be >= 1")

        if isinstance(path_or_artifact, ArtifactRecord):
            if not path_or_artifact.local_path:
                raise NotFoundError(
                    "Artifact has no local file yet; download it first",
                    code="artifact_not_local",
                )
            candidate = Path(path_or_artifact.local_path)
            fallback_name = path_or_artifact.name
            hinted_mime = path_or_artifact.mime_type
        else:
            candidate = Path(path_or_artifact)
            fallback_name = candidate.name
            hinted_mime = None

        resolved = self._assert_managed_path(candidate)
        if not resolved.exists() or not resolved.is_file():
            raise NotFoundError(f"Preview target does not exist: {resolved}", code="file_not_found")

        def _read_slice() -> tuple[bytes, int]:
            with resolved.open("rb") as handle:
                return handle.read(max_bytes + 1), os.fstat(handle.fileno()).st_size

        raw, size_bytes = await asyncio.to_thread(_read_slice)
        truncated = len(raw) > max_bytes
        chunk = raw[:max_bytes]

        guessed_mime, _ = mimetypes.guess_type(resolved.name)
        mime_type = hinted_mime or guessed_mime or "application/octet-stream"
        ext = resolved.suffix.lower()
        language = _LANGUAGE_BY_EXT.get(ext)

        if b"\x00" in chunk:
            return FilePreview(
                name=fallback_name,
                path=str(resolved),
                mime_type=mime_type,
                language=language,
                text="",
                truncated=truncated,
                is_binary=True,
                size_bytes=size_bytes,
            )

        try:
            text = codecs.getincrementaldecoder(encoding)().decode(chunk, final=not truncated)
            is_binary = False
        except UnicodeDecodeError:
            text = ""
            is_binary = True

        return FilePreview(
            name=fallback_name,
            path=str(resolved),
            mime_type=mime_type,
            language=language,
            text=text,
            truncated=truncated,
            is_binary=is_binary,
            size_bytes=size_bytes,
        )

    async def export_chat(
        self,
        chat_id: str,
        fmt: ExportFormat = "markdown",
        *,
        destination: str | os.PathLike[str] | None = None,
    ) -> Path:
        """Export a chat conversation cleanly to Markdown or JSON without keeping history in L1."""
        summary = await self._chats.get_summary(chat_id)
        messages = await self._chats.get_all_messages(chat_id)
        ext = "md" if fmt == "markdown" else "json"
        default_name = f"{sanitize_filename(summary.title, fallback='chat')}.{ext}"

        if fmt not in ("json", "markdown"):
            raise ValidationError(f"Unsupported export format: {fmt}")

        def _export() -> Path:
            payload = _format_export(summary, messages, fmt)
            dest_path = Path(destination) if destination is not None else self._paths.downloads_dir
            if destination is not None and not dest_path.is_dir():
                target = safe_join(dest_path.parent, dest_path.name)
                atomic_write_bytes(target, payload, mode=0o600)
                return target
            return _write_unique_file(dest_path, default_name, payload)

        return await asyncio.to_thread(_export)


def _write_unique_file(directory: Path, name: str, payload: bytes) -> Path:
    target = reserve_unique_path(directory, name)
    try:
        return atomic_write_bytes(target, payload, mode=0o600)
    except BaseException:
        target.unlink(missing_ok=True)
        raise


def _format_export(
    summary: ChatSummary, messages: tuple[MessageRecord, ...], fmt: ExportFormat
) -> bytes:
    if fmt == "json":
        payload = {
            "chat": {
                "id": summary.id,
                "account_key": summary.account_key,
                "title": summary.title,
                "project_id": summary.project_id,
                "temporary": summary.temporary,
            },
            "messages": [
                {
                    "id": m.id,
                    "ordinal": m.ordinal,
                    "role": m.role,
                    "text": m.text,
                    "model": m.model,
                    "effort": m.effort,
                    "sources": [
                        {"url": s.url, "title": s.title, "cited": s.cited} for s in m.sources
                    ],
                    "artifacts": [
                        {"id": a.id, "name": a.name, "local_path": a.local_path}
                        for a in m.artifacts
                    ],
                }
                for m in messages
            ],
        }
        return orjson.dumps(payload, option=orjson.OPT_INDENT_2)

    lines = [f"# {summary.title}", ""]
    for msg in messages:
        heading = msg.role.capitalize()
        if msg.model:
            heading += f" ({msg.model})"
        lines.append(f"## {heading}")
        lines.append("")
        lines.append(msg.text)
        if msg.sources:
            lines.append("")
            lines.append("### Sources")
            for src in msg.sources:
                label = src.title or src.url
                lines.append(f"- [{label}]({src.url})")
        lines.append("")
    return "\n".join(lines).encode("utf-8")
