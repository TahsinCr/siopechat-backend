"""Chat listing, L1 bounded open-chat LRU, L2 windowed SQLite reads, and sync orchestration."""

from __future__ import annotations

import asyncio
import sqlite3
import time
import uuid
from collections.abc import Awaitable
from dataclasses import replace
from typing import Any

from flowcoord import AsyncLatestTaskCoordinator, AsyncTaskScope
from webaiprovider import AsyncChat, AsyncProject, Capability

from ..events import BackendEventDispatcher, EventNames
from ..paths import AppPaths
from ..storage.cache import BoundedLRUCache
from ..storage.sqlite import AsyncSQLite
from ..types import (
    ChatPage,
    ChatSummary,
    ChatWindow,
    MessageRecord,
    NotFoundError,
    UnsupportedFeatureError,
    ValidationError,
)
from ._normalize import message_record_to_row, response_pair_to_records, row_to_message_record
from .accounts import AccountsService
from .projects import _list_remote_projects

_SAVE_MESSAGES_SQL = """
    INSERT OR REPLACE INTO messages(
        id, chat_id, ordinal, role, text, parts_json, sources_json,
        artifacts_json, research_json, model, effort, actions_json,
        created_at, metrics_json, user_attachments_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


class _OpenChatState:
    """In-memory handle for an actively open chat; persistent history stays in SQLite."""

    __slots__ = ("ephemeral_messages", "handle", "summary")

    def __init__(self, summary: ChatSummary, handle: AsyncChat) -> None:
        self.summary = summary
        self.handle = handle
        self.ephemeral_messages: list[MessageRecord] = []


class ChatsService:
    """Manages chats with cache-first L2 SQLite pagination and strict L1 LRU eviction."""

    def __init__(
        self,
        db: AsyncSQLite,
        paths: AppPaths,
        accounts: AccountsService,
        events: BackendEventDispatcher,
        *,
        max_open_chats: int = 4,
        default_window_size: int = 40,
    ) -> None:
        self._db = db
        self._paths = paths
        self._accounts = accounts
        self._events = events
        self._default_window_size = max(1, default_window_size)
        self._sync_coordinator = AsyncLatestTaskCoordinator()
        self._evict_scope = AsyncTaskScope(max_pending=64)
        self._prepare_tasks: dict[str, asyncio.Task[None]] = {}
        self._closing = False
        self._open_chats: BoundedLRUCache[str, _OpenChatState] = BoundedLRUCache(
            max(1, max_open_chats),
            on_evict=self._on_lru_evict,
        )

    def _on_lru_evict(self, chat_id: str, state: _OpenChatState) -> None:
        state.ephemeral_messages.clear()
        if self._closing:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if not loop.is_closed():
            self._evict_scope.start(
                lambda: self._events.emit(
                    EventNames.CHAT_EVICTED,
                    account_key=state.summary.account_key,
                    chat_id=chat_id,
                    data={"temporary": state.summary.temporary},
                ),
                name=f"emit-evict-{chat_id}",
            )

    @property
    def open_chat_ids(self) -> tuple[str, ...]:
        """Return currently retained L1 open-chat IDs in LRU->MRU order."""
        return self._open_chats.keys()

    async def evict(self, chat_id: str) -> bool:
        """Explicitly remove an inactive chat from L1 RAM (e.g., on split pane close)."""
        removed = self._open_chats.evict(chat_id)
        return removed is not None

    def _row_to_summary(self, row: sqlite3.Row) -> ChatSummary:
        return ChatSummary(
            id=str(row["id"]),
            account_key=str(row["account_key"]),
            remote_id=row["remote_id"],
            title=str(row["title"]),
            project_id=row["project_id"],
            temporary=False,
            updated_at=float(row["updated_at"]),
            synced_at=float(row["synced_at"]),
        )

    def _make_chat_id(self, account_key: str, remote_id: str | None) -> str:
        if remote_id:
            return f"{account_key}::{remote_id}"
        return f"{account_key}::local_{uuid.uuid4().hex[:12]}"

    async def get_summary(self, chat_id: str) -> ChatSummary:
        """Return ChatSummary from L1 or L2 SQLite without hydrating all messages."""
        open_state = self._open_chats.peek(chat_id)
        if open_state is not None:
            return open_state.summary
        return await self._db.read(lambda conn: self._load_summary(conn, chat_id))

    def _load_summary(self, conn: sqlite3.Connection, chat_id: str) -> ChatSummary:
        row = conn.execute("SELECT * FROM chats WHERE id = ?", (chat_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Unknown chat: {chat_id}", code="chat_not_found")
        return self._row_to_summary(row)

    async def list(
        self,
        account_key: str,
        *,
        project_id: str | None = None,
        offset: int = 0,
        limit: int = 50,
        sync: bool = True,
    ) -> ChatPage:
        """Return paginated chats from SQLite immediately, triggering background remote sync if enabled."""
        if offset < 0 or limit < 1:
            raise ValidationError("offset must be >= 0 and limit must be >= 1")
        await self._accounts.get(account_key)

        params: list[Any] = [account_key]
        where_clause = "account_key = ?"
        if project_id is not None:
            where_clause += " AND project_id = ?"
            params.append(project_id)
        params.extend([limit + 1, offset])

        rows = await self._db.fetch_all(
            f"""
            SELECT * FROM chats
            WHERE {where_clause}
            ORDER BY updated_at DESC, id DESC
            LIMIT ? OFFSET ?
            """,
            params,
        )
        has_more = len(rows) > limit
        items = tuple(self._row_to_summary(row) for row in rows[:limit])

        if sync:
            self._schedule_account_sync(account_key, limit=max(50, offset + limit))

        return ChatPage(
            items=items,
            offset=offset,
            limit=limit,
            has_more=has_more,
            from_cache=True,
        )

    def _schedule_account_sync(self, account_key: str, *, limit: int = 50) -> None:
        self._sync_coordinator.submit(
            f"chats-sync:{account_key}",
            lambda: self._fetch_remote_chats(account_key, limit=limit),
            lambda remote_items: self._persist_synced_chats(account_key, remote_items),
            cancel_previous=True,
            name=f"sync-{account_key}",
        )

    async def sync_account(
        self, account_key: str, *, limit: int | None = None, include_projects: bool = True
    ) -> tuple[ChatSummary, ...]:
        """Diff-sync remote chats (and project chats) into L2 SQLite."""
        summaries, _ = await self.sync_account_diff(
            account_key, limit=limit, include_projects=include_projects
        )
        return summaries

    async def sync_account_diff(
        self, account_key: str, *, limit: int | None = None, include_projects: bool = True
    ) -> tuple[tuple[ChatSummary, ...], bool]:
        """Diff-sync top-level and project chats; returns `(summaries, changed)`."""
        return await self._sync_account_diff(
            account_key, limit=limit, include_projects=include_projects
        )

    async def _sync_account_diff(
        self,
        account_key: str,
        *,
        limit: int | None = None,
        include_projects: bool = True,
        project_snapshot: Awaitable[list[AsyncProject]] | None = None,
    ) -> tuple[tuple[ChatSummary, ...], bool]:
        remote_items = await self._fetch_remote_chats(account_key, limit=limit)
        summaries, any_changed = await self._persist_synced_chats_diff(
            account_key,
            remote_items,
            prune=(limit is None) or (bool(remote_items) and len(remote_items) < limit),
        )
        all_summaries = {summary.id: summary for summary in summaries}

        if include_projects:
            try:
                projects = (
                    await project_snapshot
                    if project_snapshot is not None
                    else await _list_remote_projects(self._accounts, account_key)
                )
            except Exception:
                projects = None
            for project in projects or ():
                remote_id = project.remote_id or project.id
                if not remote_id or not hasattr(project, "chats"):
                    continue
                try:
                    try:
                        remote_chats = await project.chats.list(limit=limit)
                    except TypeError:
                        remote_chats = await project.chats.list()
                    project_summaries, changed = await self._persist_synced_chats_diff(
                        account_key,
                        remote_chats,
                        project_id=self._make_chat_id(account_key, str(remote_id)),
                        prune=(limit is None) or len(remote_chats) < limit,
                    )
                except Exception:
                    continue
                any_changed |= changed
                all_summaries.update((summary.id, summary) for summary in project_summaries)

        return tuple(all_summaries.values()), any_changed

    async def _fetch_remote_chats(self, account_key: str, *, limit: int | None) -> list[AsyncChat]:
        info = await self._accounts.get(account_key)
        if Capability.HISTORY.value not in info.capabilities:
            return []
        provider = await self._accounts.provider_for(account_key)
        try:
            return await provider.chats.list(limit=limit)
        except TypeError:
            return await provider.chats.list()

    async def _persist_synced_chats(
        self,
        account_key: str,
        remote_chats: list[AsyncChat],
    ) -> tuple[ChatSummary, ...]:
        summaries, _ = await self._persist_synced_chats_diff(account_key, remote_chats)
        return summaries

    async def _persist_synced_chats_diff(
        self,
        account_key: str,
        remote_chats: list[AsyncChat],
        *,
        project_id: str | None = None,
        prune: bool = False,
    ) -> tuple[tuple[ChatSummary, ...], bool]:
        def _tx(conn: sqlite3.Connection) -> tuple[tuple[ChatSummary, ...], bool]:
            if project_id is not None:
                existing_rows = conn.execute(
                    "SELECT * FROM chats WHERE account_key = ? AND project_id = ?",
                    (account_key, project_id),
                ).fetchall()
            else:
                existing_rows = conn.execute(
                    "SELECT * FROM chats WHERE account_key = ?",
                    (account_key,),
                ).fetchall()
            existing_map: dict[str, tuple[str, str | None]] = {
                str(r["id"]): (str(r["title"]), r["project_id"]) for r in existing_rows
            }
            bound_drafts = {
                row["remote_id"]: row["id"]
                for row in existing_rows
                if row["remote_id"] and row["id"].startswith(f"{account_key}::local_")
            }

            now = time.time()
            incoming_rows: list[tuple[str, str, str, str | None, float]] = []
            incoming_map: dict[str, tuple[str, str | None]] = {}
            for idx, chat in enumerate(remote_chats):
                remote_id = getattr(chat, "remote_id", None) or getattr(chat, "id", None)
                if not remote_id:
                    continue
                chat_id = bound_drafts.get(remote_id) or self._make_chat_id(
                    account_key, str(remote_id)
                )
                project = getattr(chat, "project", None)
                project_remote = getattr(project, "remote_id", None) or getattr(project, "id", None)
                proj_id = (
                    project_id
                    if project_id is not None
                    else (
                        f"{account_key}::{project_remote}"
                        if project_remote
                        else existing_map.get(chat_id, ("", None))[1]
                    )
                )
                title = str(getattr(chat, "title", None) or "New Chat")
                updated_at = now - (idx * 0.001)
                incoming_rows.append((chat_id, str(remote_id), title, proj_id, updated_at))
                incoming_map[chat_id] = (title, proj_id)

            removed_ids: set[str] = set()
            if prune:
                if project_id is not None:
                    removed_ids = set(existing_map) - set(incoming_map)
                else:
                    top_existing = {cid for cid, (_t, pid) in existing_map.items() if pid is None}
                    removed_ids = top_existing - set(incoming_map)

            deleted = (
                conn.executemany(
                    """DELETE FROM chats WHERE id = ? AND remote_id IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM messages WHERE chat_id = chats.id)""",
                    ((chat_id,) for chat_id in removed_ids),
                ).rowcount
                if removed_ids
                else 0
            )
            changed = bool(deleted) or any(
                existing_map.get(cid) != pair for cid, pair in incoming_map.items()
            )
            if not changed:
                existing_summaries = tuple(
                    self._row_to_summary(r) for r in existing_rows if str(r["id"]) in incoming_map
                )
                return existing_summaries, False

            conn.executemany(
                """
                INSERT INTO chats(id, account_key, remote_id, title, project_id, updated_at, synced_at)
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    title=excluded.title,
                    project_id=COALESCE(excluded.project_id, chats.project_id),
                    synced_at=excluded.synced_at
                """,
                (
                    (chat_id, account_key, remote_id, title, proj_id, updated_at, now)
                    for chat_id, remote_id, title, proj_id, updated_at in incoming_rows
                ),
            )
            return tuple(
                ChatSummary(
                    id=chat_id,
                    account_key=account_key,
                    remote_id=remote_id,
                    title=title,
                    project_id=proj_id,
                    temporary=False,
                    updated_at=updated_at,
                    synced_at=now,
                )
                for chat_id, remote_id, title, proj_id, updated_at in incoming_rows
            ), True

        summaries, changed = await self._db.transaction(_tx)
        if not changed:
            return summaries, False
        await self._events.emit(
            EventNames.CHAT_SYNCED,
            account_key=account_key,
            project_id=project_id,
            data={"count": len(summaries), "changed": True},
        )
        return summaries, True

    async def ensure_handle(
        self, chat_id: str, *, fetch_remote: bool = True
    ) -> tuple[ChatSummary, AsyncChat]:
        """Return cached or freshly bound (ChatSummary, AsyncChat), pinning it in L1 LRU."""
        existing = self._open_chats.get(chat_id)
        if existing is not None:
            return existing.summary, existing.handle

        summary = await self.get_summary(chat_id)
        provider = await self._accounts.provider_for(summary.account_key)
        handle: AsyncChat | None = None
        if fetch_remote and summary.remote_id and hasattr(provider.chats, "get"):
            try:
                handle = await provider.chats.get(
                    summary.remote_id, include_projects=True, metadata_only=True
                )
            except TypeError:
                try:
                    handle = await provider.chats.get(summary.remote_id, metadata_only=True)
                except TypeError:
                    handle = await provider.chats.get(summary.remote_id)
            except Exception:
                handle = None
        if handle is None:
            handle = AsyncChat(
                id=summary.remote_id or summary.id,
                title=summary.title,
                provider=provider,
                remote_id=summary.remote_id,
                temporary=summary.temporary,
            )
        self._open_chats.put(chat_id, _OpenChatState(summary=summary, handle=handle))
        return summary, handle

    async def _bind_confirmed_chat(self, chat_id: str, response_chat: object | None) -> None:
        state = self._open_chats.peek(chat_id)
        if state is None or state.summary.temporary or state.summary.remote_id is not None:
            return
        for handle in (state.handle, response_chat):
            remote_id = getattr(handle, "remote_id", None)
            if isinstance(remote_id, str) and remote_id and not remote_id.startswith("branch_"):
                break
        else:
            return
        now = time.time()
        if (
            await self._db.execute(
                "UPDATE chats SET remote_id = ?, updated_at = ? WHERE id = ? AND remote_id IS NULL",
                (remote_id, now, chat_id),
            )
            and self._open_chats.peek(chat_id) is state
        ):
            state.summary = replace(state.summary, remote_id=remote_id, updated_at=now)

    async def create(
        self,
        account_key: str,
        *,
        title: str = "New Chat",
        project_id: str | None = None,
        temporary: bool = False,
    ) -> ChatSummary:
        """Create a new persistent or temporary chat."""
        info = await self._accounts.get(account_key)
        if temporary and Capability.TEMPORARY.value not in info.capabilities:
            raise UnsupportedFeatureError(
                f"Account {account_key} does not support temporary chats",
                code="temporary_unsupported",
            )
        provider = await self._accounts.provider_for(account_key)
        project_arg: Any = None
        if project_id is not None:
            proj_row = await self._db.fetch_one(
                "SELECT remote_id FROM projects WHERE id = ? AND account_key = ?",
                (project_id, account_key),
            )
            project_arg = (
                str(proj_row["remote_id"])
                if proj_row is not None and proj_row["remote_id"]
                else project_id
            )

        handle = await provider.chats.create(title=title, project=project_arg, temporary=temporary)
        remote_id = getattr(handle, "remote_id", None) or getattr(handle, "id", None)
        chat_id = (
            f"{account_key}::tmp_{uuid.uuid4().hex[:12]}"
            if temporary
            else self._make_chat_id(account_key, str(remote_id) if remote_id else None)
        )
        now = time.time()
        summary = ChatSummary(
            id=chat_id,
            account_key=account_key,
            remote_id=str(remote_id) if remote_id else None,
            title=str(getattr(handle, "title", None) or title),
            project_id=project_id,
            temporary=temporary,
            updated_at=now,
            synced_at=0.0 if temporary else now,
        )

        self._open_chats.put(chat_id, _OpenChatState(summary=summary, handle=handle))

        if not temporary:
            await self._db.execute(
                """
                INSERT INTO chats(id, account_key, remote_id, title, project_id, updated_at, synced_at)
                VALUES(?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    summary.id,
                    summary.account_key,
                    summary.remote_id,
                    summary.title,
                    summary.project_id,
                    summary.updated_at,
                    summary.synced_at,
                ),
            )
            await self._events.emit(
                EventNames.CHAT_CREATED,
                account_key=account_key,
                chat_id=chat_id,
                data={"temporary": False, "project_id": project_id},
            )
        else:
            await self._events.emit(
                EventNames.CHAT_CREATED,
                account_key=account_key,
                chat_id=chat_id,
                data={"temporary": True},
            )
        return summary

    async def open(
        self,
        chat_id: str,
        *,
        limit: int | None = None,
        before_ordinal: int | None = None,
        refresh: bool = False,
        local_only: bool = False,
        auto_prepare: bool = True,
    ) -> ChatWindow:
        """Open a chat window of at most `limit` messages without retaining history in L1."""
        page_limit = self._default_window_size if limit is None else max(1, int(limit))
        open_state = self._open_chats.get(chat_id)

        if open_state is not None and open_state.summary.temporary:
            summary = open_state.summary
            pool = open_state.ephemeral_messages
            if before_ordinal is not None:
                filtered = [m for m in pool if m.ordinal < before_ordinal]
            else:
                filtered = list(pool)
            has_older = len(filtered) > page_limit
            window = tuple(filtered[-page_limit:])
            if auto_prepare:
                self.schedule_prepare(chat_id)
            return ChatWindow(
                chat=summary,
                messages=window,
                has_older=has_older,
                oldest_ordinal=window[0].ordinal if window else None,
                newest_ordinal=window[-1].ordinal if window else None,
                from_cache=True,
            )

        cached_summary = open_state.summary if open_state is not None else None

        def load_window(
            conn: sqlite3.Connection,
        ) -> tuple[ChatSummary, tuple[MessageRecord, ...], bool]:
            summary = cached_summary or self._load_summary(conn, chat_id)
            sql = "SELECT * FROM messages WHERE chat_id = ?"
            params: tuple[Any, ...] = (chat_id,)
            if before_ordinal is not None:
                sql += " AND ordinal < ?"
                params += (before_ordinal,)
            rows = conn.execute(
                sql + " ORDER BY ordinal DESC LIMIT ?", (*params, page_limit + 1)
            ).fetchall()
            messages = tuple(row_to_message_record(row) for row in reversed(rows[:page_limit]))
            return summary, messages, len(rows) > page_limit

        summary, messages, has_older = await self._db.read(load_window)
        from_cache = True
        if (
            not local_only
            and (refresh or (not messages and before_ordinal is None))
            and summary.remote_id
        ):
            await self._refresh_history(summary, page_limit, update_title=False)
            summary, messages, has_older = await self._db.read(load_window)
            from_cache = False

        if auto_prepare:
            self.schedule_prepare(chat_id)
        return ChatWindow(
            chat=summary,
            messages=messages,
            has_older=has_older,
            oldest_ordinal=messages[0].ordinal if messages else None,
            newest_ordinal=messages[-1].ordinal if messages else None,
            from_cache=from_cache,
        )

    def schedule_prepare(self, chat_id: str) -> None:
        """Schedule a deduplicated non-blocking chat.prepare() warmup in background."""
        if self._closing:
            return
        existing = self._prepare_tasks.get(chat_id)
        if existing is not None and not existing.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if loop.is_closed():
            return
        task = loop.create_task(self.prepare(chat_id), name=f"prepare-{chat_id}")
        self._prepare_tasks[chat_id] = task
        task.add_done_callback(lambda _t, cid=chat_id: self._prepare_tasks.pop(cid, None))

    async def prepare(self, chat_id: str) -> None:
        """Warm up provider session state via AsyncChat.prepare() when supported."""
        try:
            _summary, handle = await self.ensure_handle(chat_id)
            prep = getattr(handle, "prepare", None)
            if callable(prep):
                res = prep()
                if asyncio.iscoroutine(res):
                    await res
        except Exception:
            pass

    async def _fetch_history(
        self, summary: ChatSummary, limit: int, now: float
    ) -> tuple[AsyncChat, list[MessageRecord]]:
        assert summary.remote_id is not None
        provider = await self._accounts.provider_for(summary.account_key)
        remote_chat, responses = await provider.chats.get_with_responses(
            summary.remote_id, limit=limit, include_projects=True
        )

        def normalize() -> list[MessageRecord]:
            records: list[MessageRecord] = []
            for response in responses:
                records.extend(
                    response_pair_to_records(
                        summary.id,
                        response,
                        start_ordinal=len(records),
                        artifacts_dir=self._paths.artifacts_dir,
                        now=now,
                    )
                )
            return records

        return remote_chat, await asyncio.to_thread(normalize) if responses else []

    async def _refresh_history(
        self, summary: ChatSummary, limit: int, *, update_title: bool
    ) -> tuple[bool, str | None]:
        revision_sql = "SELECT updated_at, synced_at, title FROM chats WHERE id = ?"
        revision = await self._db.fetch_one(revision_sql, (summary.id,))
        if revision is None:
            return False, None
        now = time.time()
        remote_chat, records = await self._fetch_history(summary, limit, now)
        remote_title = str(remote_chat.title or "").strip()
        new_title = (
            remote_title
            if update_title and remote_title and remote_title != revision["title"]
            else None
        )

        def persist(conn: sqlite3.Connection) -> tuple[bool, str | None, bool]:
            current = conn.execute(revision_sql, (summary.id,)).fetchone()
            if current != revision:
                return False, None, False
            changed = False
            if records:
                anchor = conn.execute(
                    "SELECT ordinal FROM messages WHERE chat_id = ? AND id = ?",
                    (summary.id, records[0].id),
                ).fetchone()
                if (
                    anchor is None
                    and conn.execute(
                        "SELECT 1 FROM messages WHERE chat_id = ? AND ordinal >= ? LIMIT 1",
                        (summary.id, len(records)),
                    ).fetchone()
                ):
                    return (
                        False,
                        None,
                        False,
                    )  # A short unanchored page cannot replace a longer archive.
                offset = int(anchor[0]) if anchor is not None else 0
                existing = conn.execute(
                    "SELECT * FROM messages WHERE chat_id = ? AND ordinal >= ? ORDER BY ordinal",
                    (summary.id, offset),
                ).fetchall()
                local = {row["id"]: row_to_message_record(row) for row in existing}

                def merged(msg: MessageRecord) -> MessageRecord:
                    previous = local.get(msg.id)
                    if previous is None:
                        return replace(msg, ordinal=offset + msg.ordinal)
                    parts = msg.parts
                    if (
                        previous.text == msg.text
                        and all(part.kind == "text" for part in parts)
                        and any(part.kind != "text" for part in previous.parts)
                    ):
                        parts = previous.parts
                    return replace(
                        msg,
                        ordinal=offset + msg.ordinal,
                        parts=parts,
                        attachments=previous.attachments,
                        metrics=previous.metrics,
                        created_at=previous.created_at,
                    )

                def signature(msg: MessageRecord) -> tuple[Any, ...]:
                    return (
                        msg.id,
                        msg.role,
                        msg.text,
                        tuple((part.kind, part.text) for part in msg.parts),
                        msg.sources,
                        msg.artifacts,
                    )

                aligned = [merged(msg) for msg in records]
                changed = [signature(msg) for msg in aligned] != [
                    signature(msg) for msg in local.values()
                ]
                if changed:
                    conn.execute(
                        "DELETE FROM messages WHERE chat_id = ? AND ordinal >= ?",
                        (summary.id, offset),
                    )
                    conn.executemany(
                        _SAVE_MESSAGES_SQL,
                        (message_record_to_row(msg) for msg in aligned),
                    )
            if changed or new_title:
                conn.execute(
                    "UPDATE chats SET title = COALESCE(?, title), synced_at = ? WHERE id = ?",
                    (new_title, now, summary.id),
                )
            return changed, new_title, True

        changed, new_title, accepted = await self._db.transaction(persist)
        if accepted:
            open_state = self._open_chats.peek(summary.id)
            if open_state is None:
                self._open_chats.put(summary.id, _OpenChatState(summary, remote_chat))
            elif open_state.summary.remote_id == summary.remote_id:
                open_state.handle = remote_chat
        return changed, new_title

    async def sync_chat(self, chat_id: str, *, limit: int | None = None) -> bool:
        """Diff-sync one chat's remote history and title into L2 SQLite; no-op if unchanged."""
        try:
            summary = await self.get_summary(chat_id)
        except NotFoundError:
            return False
        if summary.temporary or not summary.remote_id or summary.remote_id.startswith("branch_"):
            return False
        open_state = self._open_chats.peek(summary.id)
        if open_state is not None:
            metadata = getattr(open_state.handle, "metadata", None)
            if isinstance(metadata, dict) and metadata.get("pending_branch"):
                return False

        page_limit = self._default_window_size if limit is None else max(1, int(limit))
        msgs_changed, new_title = await self._refresh_history(
            summary, page_limit, update_title=True
        )
        if not msgs_changed and not new_title:
            return False
        open_state = self._open_chats.peek(summary.id)
        if open_state is not None and new_title:
            open_state.summary = replace(open_state.summary, title=new_title, synced_at=time.time())
        await self._events.emit(
            EventNames.CHAT_SYNCED,
            account_key=summary.account_key,
            chat_id=summary.id,
            data={"messages_changed": msgs_changed, "title_changed": bool(new_title)},
        )
        return True

    async def next_ordinal(self, chat_id: str) -> int:
        """Compute the next chronological message ordinal for a persistent or temporary chat."""
        open_state = self._open_chats.peek(chat_id)
        if open_state is not None and open_state.summary.temporary:
            if not open_state.ephemeral_messages:
                return 0
            return open_state.ephemeral_messages[-1].ordinal + 1
        row = await self._db.fetch_one(
            "SELECT COALESCE(MAX(ordinal), -1) AS max_ord FROM messages WHERE chat_id = ?",
            (chat_id,),
        )
        return (int(row["max_ord"]) + 1) if row is not None else 0

    async def save_messages(self, chat_id: str, messages: list[MessageRecord]) -> None:
        """Save messages either to temporary L1 buffer or persistently in L2 SQLite."""
        if not messages:
            return
        open_state = self._open_chats.peek(chat_id)
        if open_state is not None and open_state.summary.temporary:
            existing_ids = {m.id: idx for idx, m in enumerate(open_state.ephemeral_messages)}
            for msg in messages:
                if msg.id in existing_ids:
                    open_state.ephemeral_messages[existing_ids[msg.id]] = msg
                else:
                    existing_ids[msg.id] = len(open_state.ephemeral_messages)
                    open_state.ephemeral_messages.append(msg)
            open_state.ephemeral_messages.sort(key=lambda m: m.ordinal)
            return

        now = time.time()

        def _tx(conn: sqlite3.Connection) -> None:
            conn.executemany(
                _SAVE_MESSAGES_SQL,
                [message_record_to_row(m) for m in messages],
            )
            conn.execute("UPDATE chats SET updated_at = ? WHERE id = ?", (now, chat_id))

        await self._db.transaction(_tx)
        for msg in messages:
            await self._events.emit(
                EventNames.MESSAGE_SAVED,
                chat_id=chat_id,
                data={"message_id": msg.id, "role": msg.role, "ordinal": msg.ordinal},
            )

    async def get_all_messages(self, chat_id: str) -> tuple[MessageRecord, ...]:
        """Load full chronological messages on demand (for export/search), never retaining them in L1."""
        summary = await self.get_summary(chat_id)
        open_state = self._open_chats.peek(chat_id)
        if summary.temporary and open_state is not None:
            return tuple(open_state.ephemeral_messages)
        return await self._db.read(
            lambda conn: tuple(
                row_to_message_record(row)
                for row in conn.execute(
                    "SELECT * FROM messages WHERE chat_id = ? ORDER BY ordinal ASC", (chat_id,)
                )
            )
        )

    async def rename(self, chat_id: str, title: str) -> ChatSummary:
        """Rename a chat remotely (when supported) and update SQLite/L1 summary."""
        clean_title = title.strip()
        if not clean_title:
            raise ValidationError("Chat title cannot be empty")
        summary, handle = await self.ensure_handle(chat_id)
        info = await self._accounts.get(summary.account_key)
        if not summary.temporary and summary.remote_id:
            if Capability.RENAME.value not in info.capabilities:
                raise UnsupportedFeatureError(
                    f"Account {summary.account_key} does not support renaming chats",
                    code="rename_unsupported",
                )
            await handle.rename(clean_title)

        now = time.time()
        updated = ChatSummary(
            id=summary.id,
            account_key=summary.account_key,
            remote_id=summary.remote_id,
            title=clean_title,
            project_id=summary.project_id,
            temporary=summary.temporary,
            updated_at=now,
            synced_at=summary.synced_at,
        )
        open_state = self._open_chats.get(chat_id)
        if open_state is not None:
            open_state.summary = updated
        if not summary.temporary:
            await self._db.execute(
                "UPDATE chats SET title = ?, updated_at = ? WHERE id = ?",
                (clean_title, now, chat_id),
            )
        await self._events.emit(
            EventNames.CHAT_UPDATED,
            account_key=summary.account_key,
            chat_id=chat_id,
            data={"title": clean_title},
        )
        return updated

    async def delete(self, chat_id: str) -> None:
        """Delete a chat remotely (if persistent) and cascade-remove from L1 and SQLite."""
        summary, handle = await self.ensure_handle(chat_id)
        info = await self._accounts.get(summary.account_key)
        if not summary.temporary and summary.remote_id:
            if Capability.DELETE.value not in info.capabilities:
                raise UnsupportedFeatureError(
                    f"Account {summary.account_key} does not support deleting chats",
                    code="delete_unsupported",
                )
            await handle.delete()

        self._open_chats.evict(chat_id)
        if not summary.temporary:
            await self._db.execute("DELETE FROM chats WHERE id = ?", (chat_id,))
        await self._events.emit(
            EventNames.CHAT_DELETED,
            account_key=summary.account_key,
            chat_id=chat_id,
        )

    async def branch(
        self,
        chat_id: str,
        message_id: str,
        *,
        title: str | None = None,
    ) -> ChatSummary:
        """Branch a conversation at a specific response when the provider supports branching."""
        summary, handle = await self.ensure_handle(chat_id)
        info = await self._accounts.get(summary.account_key)
        if Capability.CHAT_BRANCH.value not in info.capabilities:
            raise UnsupportedFeatureError(
                f"Account {summary.account_key} does not support branching",
                code="branch_unsupported",
            )
        resp = await handle.get(message_id)
        branched = await resp.branch(title=title)
        raw_remote = getattr(branched, "remote_id", None) or getattr(branched, "id", None)
        branched_meta = getattr(branched, "metadata", None)
        is_pending = (
            isinstance(branched_meta, dict) and bool(branched_meta.get("pending_branch"))
        ) or str(raw_remote or "").startswith("branch_")
        effective_remote = None if is_pending else (str(raw_remote) if raw_remote else None)
        new_id = self._make_chat_id(summary.account_key, effective_remote)
        now = time.time()
        new_summary = ChatSummary(
            id=new_id,
            account_key=summary.account_key,
            remote_id=effective_remote,
            title=str(getattr(branched, "title", None) or title or f"{summary.title} (Branch)"),
            project_id=summary.project_id,
            temporary=False,
            updated_at=now,
            synced_at=now,
        )
        src_rows = await self._db.fetch_all(
            """
            SELECT id, ordinal, role, text, parts_json, sources_json, artifacts_json,
                   research_json, metrics_json, model, effort, actions_json,
                   user_attachments_json, created_at
            FROM messages
            WHERE chat_id = ?
            ORDER BY ordinal ASC
            """,
            (chat_id,),
        )
        copied_rows: list[tuple[Any, ...]] = []
        cut_idx = len(src_rows)
        for pos, row in enumerate(src_rows):
            rid = str(row["id"])
            if rid == message_id or rid.endswith(f":{message_id}"):
                cut_idx = pos + 1
                break
        for idx, row in enumerate(src_rows[:cut_idx]):
            copied_rows.append(
                (
                    f"{new_id}:{idx}",
                    new_id,
                    idx,
                    row["role"],
                    row["text"],
                    row["parts_json"],
                    row["sources_json"],
                    row["artifacts_json"],
                    row["research_json"],
                    row["metrics_json"],
                    row["model"],
                    row["effort"],
                    row["actions_json"],
                    row["user_attachments_json"],
                    row["created_at"],
                )
            )

        def _persist_branch(conn: Any) -> None:
            conn.execute(
                """
                INSERT INTO chats(id, account_key, remote_id, title, project_id, updated_at, synced_at)
                VALUES(?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    new_summary.id,
                    new_summary.account_key,
                    new_summary.remote_id,
                    new_summary.title,
                    new_summary.project_id,
                    new_summary.updated_at,
                    new_summary.synced_at,
                ),
            )
            if copied_rows:
                conn.executemany(
                    """
                    INSERT INTO messages(
                        id, chat_id, ordinal, role, text, parts_json, sources_json,
                        artifacts_json, research_json, metrics_json, model, effort,
                        actions_json, user_attachments_json, created_at
                    )
                    VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    copied_rows,
                )

        await self._db.transaction(_persist_branch)
        self._open_chats.put(new_id, _OpenChatState(summary=new_summary, handle=branched))
        await self._events.emit(
            EventNames.CHAT_CREATED,
            account_key=summary.account_key,
            chat_id=new_id,
            data={"branched_from": chat_id},
        )
        return new_summary

    async def move_to_project(self, chat_id: str, project_id: str) -> ChatSummary:
        """Move a chat into a project when provider supports project membership."""
        summary, handle = await self.ensure_handle(chat_id)
        if summary.temporary:
            raise ValidationError("Temporary chats cannot be moved into projects")
        info = await self._accounts.get(summary.account_key)
        if Capability.PROJECT_MEMBERSHIP.value not in info.capabilities and not hasattr(
            handle, "move_to"
        ):
            raise UnsupportedFeatureError(
                f"Account {summary.account_key} does not support moving chats to projects",
                code="project_membership_unsupported",
            )
        proj_row = await self._db.fetch_one(
            "SELECT remote_id FROM projects WHERE id = ? AND account_key = ?",
            (project_id, summary.account_key),
        )
        remote_proj = (
            str(proj_row["remote_id"])
            if proj_row is not None and proj_row["remote_id"]
            else project_id
        )
        moved_handle = await handle.move_to(remote_proj)  # type: ignore[attr-defined]
        now = time.time()
        updated = ChatSummary(
            id=summary.id,
            account_key=summary.account_key,
            remote_id=summary.remote_id,
            title=summary.title,
            project_id=project_id,
            temporary=False,
            updated_at=now,
            synced_at=summary.synced_at,
        )
        self._open_chats.put(
            chat_id, _OpenChatState(summary=updated, handle=moved_handle or handle)
        )
        await self._db.execute(
            "UPDATE chats SET project_id = ?, updated_at = ? WHERE id = ?",
            (project_id, now, chat_id),
        )
        await self._events.emit(
            EventNames.CHAT_UPDATED,
            account_key=summary.account_key,
            chat_id=chat_id,
            project_id=project_id,
        )
        return updated

    async def close(self) -> None:
        """Cancel background sync/prepare tasks and release all L1 open chats cleanly."""
        self._closing = True
        for task in list(self._prepare_tasks.values()):
            task.cancel()
        if self._prepare_tasks:
            await asyncio.gather(*self._prepare_tasks.values(), return_exceptions=True)
        self._prepare_tasks.clear()
        self._open_chats.clear()
        await self._sync_coordinator.aclose()
        await self._evict_scope.aclose()
