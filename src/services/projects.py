"""Project CRUD, instructions, and attachment management."""

from __future__ import annotations

import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from webaiprovider import AsyncProject, Capability

from ..events import BackendEventDispatcher, EventNames
from ..storage.sqlite import AsyncSQLite
from ..types import (
    NotFoundError,
    ProjectAttachmentRecord,
    ProjectRecord,
    UnsupportedFeatureError,
    ValidationError,
)
from .accounts import AccountsService


async def _list_remote_projects(
    accounts: AccountsService, account_key: str
) -> list[AsyncProject] | None:
    info = await accounts.get(account_key)
    if Capability.PROJECTS.value not in info.capabilities:
        return None
    provider = await accounts.provider_for(account_key)
    return await provider.projects.list(limit=None)


class ProjectsService:
    """Manages provider projects, instructions, and attachments backed by L2 SQLite."""

    def __init__(
        self,
        db: AsyncSQLite,
        accounts: AccountsService,
        events: BackendEventDispatcher,
    ) -> None:
        self._db = db
        self._accounts = accounts
        self._events = events

    def _project_id(self, account_key: str, remote_id: str) -> str:
        return f"{account_key}::{remote_id}"

    async def _require_project(self, project_id: str) -> tuple[ProjectRecord, Any]:
        record = await self.get(project_id)
        provider = await self._accounts.provider_for(record.account_key)
        projects_coll = getattr(provider, "projects", None)
        if projects_coll is None:
            raise UnsupportedFeatureError("Provider does not support projects")
        handle = await projects_coll.get(record.remote_id or record.id)
        return record, handle

    async def get(self, project_id: str) -> ProjectRecord:
        """Fetch a single ProjectRecord from L2 SQLite or raise NotFoundError."""
        row = await self._db.fetch_one("SELECT * FROM projects WHERE id = ?", (project_id,))
        if row is None:
            raise NotFoundError(f"Unknown project: {project_id}", code="project_not_found")
        return self._row_to_project(row)

    @staticmethod
    def _extract_memory_scope(proj: Any) -> str | None:
        meta = getattr(proj, "metadata", None)
        if not isinstance(meta, dict):
            return None
        scope = meta.get("memory_scope")
        if isinstance(scope, str) and scope:
            return scope
        gizmo = meta.get("gizmo")
        if isinstance(gizmo, dict):
            inner = gizmo.get("gizmo")
            if isinstance(inner, dict) and isinstance(inner.get("memory_scope"), str):
                return str(inner["memory_scope"]) or None
            if isinstance(gizmo.get("memory_scope"), str):
                return str(gizmo["memory_scope"]) or None
        return None

    @staticmethod
    def _row_to_project(row: sqlite3.Row) -> ProjectRecord:
        cols = row.keys()
        mem_scope = row["memory_scope"] if "memory_scope" in cols else None
        return ProjectRecord(
            id=str(row["id"]),
            account_key=str(row["account_key"]),
            remote_id=row["remote_id"],
            name=str(row["name"]),
            instructions=str(row["instructions"]),
            updated_at=float(row["updated_at"]),
            memory_scope=str(mem_scope) if mem_scope is not None else None,
        )

    async def sync_account(self, account_key: str) -> tuple[tuple[ProjectRecord, ...], bool]:
        """Diff-sync remote projects into L2 SQLite; writes/emits only when changed."""
        records, changed, _ = await self._sync_with_handles(account_key)
        return records, changed

    async def _sync_with_handles(
        self, account_key: str
    ) -> tuple[tuple[ProjectRecord, ...], bool, list[AsyncProject]]:
        select = (
            "SELECT * FROM projects WHERE account_key = ? ORDER BY updated_at DESC, name ASC, id"
        )
        existing_rows = await self._db.fetch_all(select, (account_key,))
        remote_projects = await _list_remote_projects(self._accounts, account_key)
        if remote_projects is None:
            return (), False, []
        existing_map: dict[str, tuple[str, str, str | None]] = {
            str(r["id"]): (
                str(r["name"]),
                str(r["instructions"]),
                str(r["memory_scope"]) if r["memory_scope"] is not None else None,
            )
            for r in existing_rows
        }

        incoming_map: dict[str, tuple[str, str, str, str | None]] = {}
        for proj in remote_projects:
            remote_id = str(getattr(proj, "remote_id", None) or getattr(proj, "id", ""))
            if not remote_id:
                continue
            pid = self._project_id(account_key, remote_id)
            prev = existing_map.get(pid, ("", "", None))
            title = str(getattr(proj, "title", None) or "Untitled Project")
            inst_obj = getattr(proj, "instruction", None)
            instructions = str(
                getattr(inst_obj, "text", None)
                or getattr(proj, "instructions", None)
                or prev[1]
                or ""
            )
            mem_scope = self._extract_memory_scope(proj)
            if mem_scope is None:
                mem_scope = prev[2]
            incoming_map[pid] = (remote_id, title, instructions, mem_scope)

        normalized_incoming = {
            pid: (title, inst, mem_scope)
            for pid, (_, title, inst, mem_scope) in incoming_map.items()
        }
        now = time.time()

        def _tx(conn: sqlite3.Connection) -> bool:
            if conn.execute(select, (account_key,)).fetchall() != existing_rows:
                return False
            for pid, (remote_id, title, instructions, mem_scope) in incoming_map.items():
                if existing_map.get(pid) == (title, instructions, mem_scope):
                    continue
                conn.execute(
                    """
                    INSERT INTO projects(id, account_key, remote_id, name, instructions, updated_at, memory_scope)
                    VALUES(?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        name=excluded.name,
                        instructions=excluded.instructions,
                        updated_at=excluded.updated_at,
                        memory_scope=excluded.memory_scope
                    """,
                    (pid, account_key, remote_id, title, instructions, now, mem_scope),
                )
            removed_ids = set(existing_map) - set(incoming_map)
            for rid in removed_ids:
                conn.execute("DELETE FROM projects WHERE id = ?", (rid,))
            return True

        if normalized_incoming == existing_map:
            # A second read is unnecessary when this snapshot has nothing to write.
            return tuple(map(self._row_to_project, existing_rows)), False, remote_projects
        changed = await self._db.transaction(_tx)
        records = await self.list(account_key, sync=False)
        if changed:
            await self._events.emit(
                EventNames.PROJECT_UPDATED,
                account_key=account_key,
                data={"action": "synced", "count": len(records)},
            )
        return records, changed, remote_projects

    async def list(self, account_key: str, *, sync: bool = False) -> tuple[ProjectRecord, ...]:
        """List projects from L2 SQLite and optionally diff-sync from the remote provider."""
        if sync:
            info = await self._accounts.get(account_key)
            if Capability.PROJECTS.value not in info.capabilities:
                raise UnsupportedFeatureError(f"Account {account_key} does not support projects")
            records, _ = await self.sync_account(account_key)
            return records

        rows = await self._db.fetch_all(
            "SELECT * FROM projects WHERE account_key = ? ORDER BY updated_at DESC, name ASC",
            (account_key,),
        )
        return tuple(map(self._row_to_project, rows))

    async def create(
        self,
        account_key: str,
        name: str,
        *,
        instructions: str | None = None,
    ) -> ProjectRecord:
        """Create a new project remotely and persist it in SQLite."""
        clean_name = name.strip()
        if not clean_name:
            raise ValidationError("Project name cannot be empty")
        info = await self._accounts.get(account_key)
        if (
            Capability.PROJECT_CREATE.value not in info.capabilities
            and Capability.PROJECTS.value not in info.capabilities
        ):
            raise UnsupportedFeatureError(
                f"Account {account_key} does not support creating projects"
            )
        provider = await self._accounts.provider_for(account_key)
        projects_coll = getattr(provider, "projects", None)
        if projects_coll is None:
            raise UnsupportedFeatureError(f"Account {account_key} does not expose projects")
        created = await projects_coll.create(clean_name, instruction=instructions)
        remote_id = str(getattr(created, "remote_id", None) or getattr(created, "id", ""))
        pid = self._project_id(account_key, remote_id)
        now = time.time()
        mem_scope = self._extract_memory_scope(created)
        record = ProjectRecord(
            id=pid,
            account_key=account_key,
            remote_id=remote_id,
            name=str(getattr(created, "title", None) or clean_name),
            instructions=instructions or "",
            updated_at=now,
            memory_scope=mem_scope,
        )
        await self._db.execute(
            """
            INSERT OR REPLACE INTO projects(id, account_key, remote_id, name, instructions, updated_at, memory_scope)
            VALUES(?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.id,
                record.account_key,
                record.remote_id,
                record.name,
                record.instructions,
                record.updated_at,
                record.memory_scope,
            ),
        )
        await self._events.emit(
            EventNames.PROJECT_UPDATED,
            account_key=account_key,
            project_id=record.id,
            data={"action": "created"},
        )
        return record

    async def rename(self, project_id: str, name: str) -> ProjectRecord:
        """Rename a project remotely and persist updated title."""
        clean_name = name.strip()
        if not clean_name:
            raise ValidationError("Project name cannot be empty")
        async with self._db.resource_lock("project", project_id):
            record, handle = await self._require_project(project_id)
            info = await self._accounts.get(record.account_key)
            if Capability.PROJECT_UPDATE.value not in info.capabilities:
                raise UnsupportedFeatureError("Account does not support updating projects")
            await handle.rename(clean_name)
            now = time.time()
            updated = ProjectRecord(
                id=record.id,
                account_key=record.account_key,
                remote_id=record.remote_id,
                name=clean_name,
                instructions=record.instructions,
                updated_at=now,
                memory_scope=record.memory_scope,
            )
            await self._db.execute(
                "UPDATE projects SET name = ?, updated_at = ? WHERE id = ?",
                (clean_name, now, project_id),
            )
        await self._events.emit(
            EventNames.PROJECT_UPDATED,
            account_key=record.account_key,
            project_id=project_id,
            data={"action": "renamed"},
        )
        return updated

    async def delete(self, project_id: str) -> None:
        """Delete a project remotely and remove it from SQLite."""
        async with self._db.resource_lock("project", project_id):
            record, handle = await self._require_project(project_id)
            info = await self._accounts.get(record.account_key)
            if Capability.PROJECT_DELETE.value not in info.capabilities:
                raise UnsupportedFeatureError("Account does not support deleting projects")
            await handle.delete()
            await self._db.execute("DELETE FROM projects WHERE id = ?", (project_id,))
        await self._events.emit(
            EventNames.PROJECT_UPDATED,
            account_key=record.account_key,
            project_id=project_id,
            data={"action": "deleted"},
        )

    async def get_instructions(self, project_id: str) -> str:
        """Fetch current project instructions from remote or fallback to local DB."""
        record, handle = await self._require_project(project_id)
        instr = getattr(handle, "instruction", None)
        if instr is not None:
            text = await instr.get()
            await self._db.execute(
                """
                UPDATE projects SET instructions = ?, updated_at = ?
                WHERE id = ? AND updated_at = ? AND instructions <> ?
                """,
                (text, time.time(), project_id, record.updated_at, text),
            )
            return text
        return record.instructions

    async def set_instructions(self, project_id: str, instructions: str) -> ProjectRecord:
        """Update or clear project instructions remotely and in SQLite."""
        async with self._db.resource_lock("project", project_id):
            record, handle = await self._require_project(project_id)
            instr = getattr(handle, "instruction", None)
            if instr is None:
                raise UnsupportedFeatureError("Provider project does not support instructions")
            if instructions.strip():
                result = await instr.edit(instructions)
            else:
                await instr.clear()
                result = ""
            now = time.time()
            updated = ProjectRecord(
                id=record.id,
                account_key=record.account_key,
                remote_id=record.remote_id,
                name=record.name,
                instructions=result,
                updated_at=now,
                memory_scope=record.memory_scope,
            )
            await self._db.execute(
                "UPDATE projects SET instructions = ?, updated_at = ? WHERE id = ?",
                (result, now, project_id),
            )
        await self._events.emit(
            EventNames.PROJECT_UPDATED,
            account_key=record.account_key,
            project_id=project_id,
            data={"action": "instructions_updated"},
        )
        return updated

    async def list_attachments(self, project_id: str) -> tuple[ProjectAttachmentRecord, ...]:
        """List attachments registered on a project."""
        record, handle = await self._require_project(project_id)
        del record
        attachments_coll = getattr(handle, "attachments", None)
        if attachments_coll is None:
            raise UnsupportedFeatureError("Provider project does not support attachments")
        items = await attachments_coll.list()
        return tuple(
            ProjectAttachmentRecord(
                id=str(getattr(item, "id", "")),
                project_id=project_id,
                name=str(getattr(item, "name", "attachment")),
                mime_type=str(getattr(item, "mime_type", None) or "application/octet-stream"),
                size_bytes=getattr(item, "size", None),
                resource_type=getattr(item, "resource_type", None),
            )
            for item in items
        )

    async def add_attachment(
        self,
        project_id: str,
        file_or_data: str | bytes | os.PathLike[str],
        *,
        name: str | None = None,
        mime_type: str | None = None,
        resource_type: str | None = None,
    ) -> ProjectAttachmentRecord:
        """Upload/attach a file or text payload to a project."""
        record, handle = await self._require_project(project_id)
        info = await self._accounts.get(record.account_key)
        if (
            Capability.RESOURCES.value not in info.capabilities
            and Capability.ATTACHMENTS.value not in info.capabilities
        ):
            raise UnsupportedFeatureError("Account does not support project resources/attachments")
        attachments_coll = getattr(handle, "attachments", None)
        if attachments_coll is None:
            raise UnsupportedFeatureError("Provider project does not support attachments")
        created = await attachments_coll.create(
            file_or_data,
            resource_type=resource_type,
            name=name,
            mime_type=mime_type,
        )
        resolved_name = name or (
            Path(file_or_data).name
            if isinstance(file_or_data, (str, os.PathLike))
            else "attachment"
        )
        result = ProjectAttachmentRecord(
            id=str(getattr(created, "id", "")),
            project_id=project_id,
            name=str(getattr(created, "name", None) or resolved_name),
            mime_type=str(
                getattr(created, "mime_type", None) or mime_type or "application/octet-stream"
            ),
            size_bytes=getattr(created, "size", None),
            resource_type=getattr(created, "resource_type", None) or resource_type,
        )
        await self._events.emit(
            EventNames.PROJECT_UPDATED,
            account_key=record.account_key,
            project_id=project_id,
            data={"action": "attachment_added"},
        )
        return result

    async def delete_attachment(self, project_id: str, attachment_id: str) -> None:
        """Delete an attachment from a project."""
        record, handle = await self._require_project(project_id)
        attachments_coll = getattr(handle, "attachments", None)
        if attachments_coll is None:
            raise UnsupportedFeatureError("Provider project does not support attachments")
        await attachments_coll.delete(attachment_id)
        await self._events.emit(
            EventNames.PROJECT_UPDATED,
            account_key=record.account_key,
            project_id=project_id,
            data={"action": "attachment_deleted"},
        )
