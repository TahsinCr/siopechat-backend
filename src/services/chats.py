"""Chat listing, L1 bounded open-chat LRU, L2 windowed SQLite reads, and sync orchestration."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import time
import uuid
from collections.abc import Awaitable, Sequence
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
    PartRecord,
    UnsupportedFeatureError,
    ValidationError,
)
from ._chat_sync import (
    CHAT_CATALOG_SNAPSHOT,
    fetch_remote_chats,
    make_chat_id,
    persist_synced_chats_diff,
    refresh_chat_history,
    sync_account_diff,
    write_message_rows,
)
from ._normalize import message_record_to_row, row_to_message_record
from .accounts import AccountsService
from .projects import _list_remote_projects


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
        self._temp_chats: dict[str, _OpenChatState] = {}
        self._open_chats: BoundedLRUCache[str, _OpenChatState] = BoundedLRUCache(
            max(1, max_open_chats),
            on_evict=self._on_lru_evict,
        )

    def _peek_state(self, chat_id: str) -> _OpenChatState | None:
        return self._temp_chats.get(chat_id) or self._open_chats.peek(chat_id)

    def _get_state(self, chat_id: str) -> _OpenChatState | None:
        temp = self._temp_chats.get(chat_id)
        if temp is not None:
            return temp
        return self._open_chats.get(chat_id)

    def _put_state(self, chat_id: str, state: _OpenChatState) -> None:
        if state.summary.temporary:
            self._open_chats.evict(chat_id)
            self._temp_chats[chat_id] = state
            return
        self._temp_chats.pop(chat_id, None)
        self._open_chats.put(chat_id, state)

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
        return tuple(dict.fromkeys((*self._open_chats.keys(), *self._temp_chats)))

    async def evict(self, chat_id: str) -> bool:
        """Explicitly remove an inactive chat from L1 RAM (e.g., on split pane close)."""
        removed_temp = self._temp_chats.pop(chat_id, None)
        if removed_temp is not None:
            self._on_lru_evict(chat_id, removed_temp)
            return True
        removed = self._open_chats.evict(chat_id)
        prep_task = self._prepare_tasks.pop(chat_id, None)
        if prep_task is not None and not prep_task.done():
            prep_task.cancel()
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
            return make_chat_id(account_key, remote_id)
        return f"{account_key}::local_{uuid.uuid4().hex[:12]}"

    def mutation_lock(self, chat_id: str):
        """Serialize provider mutations for a persistent chat across backend instances."""
        return self._db.resource_lock("chat", chat_id)

    async def get_summary(self, chat_id: str) -> ChatSummary:
        """Return ChatSummary from L1 or L2 SQLite without hydrating all messages."""
        open_state = self._peek_state(chat_id)
        if open_state is not None and open_state.summary.temporary:
            return open_state.summary
        row = await self._db.fetch_one("SELECT * FROM chats WHERE id = ?", (chat_id,))
        if row is None:
            raise NotFoundError(f"Unknown chat: {chat_id}", code="chat_not_found")
        return self._row_to_summary(row)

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
        limit: int | None = 50,
        sync: bool = True,
    ) -> ChatPage:
        """Return paginated chats from SQLite immediately, triggering background remote sync if enabled."""
        if offset < 0 or (limit is not None and limit < 1):
            raise ValidationError("offset must be >= 0 and limit must be >= 1")
        await self._accounts.get(account_key)

        params: list[Any] = [account_key]
        where_clause = "account_key = ?"
        if project_id is not None:
            where_clause += " AND project_id = ?"
            params.append(project_id)
        if limit is not None:
            params.extend([limit + 1, offset])
            limit_clause = "LIMIT ? OFFSET ?"
        else:
            params.append(offset)
            limit_clause = "LIMIT -1 OFFSET ?"

        rows = await self._db.fetch_all(
            f"""
            SELECT * FROM chats
            WHERE {where_clause}
            ORDER BY updated_at DESC, id DESC
            {limit_clause}
            """,
            params,
        )
        if limit is not None:
            has_more = len(rows) > limit
            items = tuple(self._row_to_summary(row) for row in rows[:limit])
            sync_limit = max(50, offset + limit)
            page_limit = limit
        else:
            has_more = False
            items = tuple(self._row_to_summary(row) for row in rows)
            sync_limit = max(50, offset + len(items))
            page_limit = len(items)

        if sync:
            self._schedule_account_sync(account_key, limit=sync_limit)

        return ChatPage(
            items=items,
            offset=offset,
            limit=page_limit,
            has_more=has_more,
            from_cache=True,
        )

    def _schedule_account_sync(self, account_key: str, *, limit: int = 50) -> None:
        async def fetch() -> tuple[list[sqlite3.Row], list[AsyncChat]]:
            snapshot = await self._db.fetch_all(CHAT_CATALOG_SNAPSHOT, (account_key,))
            remote = await fetch_remote_chats(self._accounts, account_key, limit=limit)
            return snapshot, remote

        self._sync_coordinator.submit(
            f"chats-sync:{account_key}",
            fetch,
            lambda result: self._persist_synced_chats_diff(
                account_key, result[1], snapshot=result[0]
            ),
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
        return await sync_account_diff(
            self._db,
            self._accounts,
            self._events,
            self._row_to_summary,
            account_key,
            limit=limit,
            include_projects=include_projects,
            project_snapshot=project_snapshot,
            on_evict=self._open_chats.evict,
            protected_ids_fn=self._open_chats.keys,
        )

    async def _persist_synced_chats_diff(
        self,
        account_key: str,
        remote_chats: list[AsyncChat],
        *,
        project_id: str | None = None,
        prune: bool = False,
        prune_archived: bool = False,
        snapshot: list[sqlite3.Row] | None = None,
    ) -> tuple[tuple[ChatSummary, ...], bool]:
        return await persist_synced_chats_diff(
            self._db,
            self._events,
            self._row_to_summary,
            account_key,
            remote_chats,
            project_id=project_id,
            prune=prune,
            prune_archived=prune_archived,
            snapshot=snapshot,
            on_evict=self._open_chats.evict,
            protected_ids_fn=self._open_chats.keys,
        )

    async def ensure_handle(
        self, chat_id: str, *, fetch_remote: bool = True
    ) -> tuple[ChatSummary, AsyncChat]:
        """Return cached or freshly bound (ChatSummary, AsyncChat), pinning it in L1 LRU."""
        existing = self._get_state(chat_id)
        if existing is not None and existing.summary.temporary:
            await self._accounts.provider_for(existing.summary.account_key)
            return existing.summary, existing.handle

        summary = await self.get_summary(chat_id)
        provider = await self._accounts.provider_for(summary.account_key)
        if (
            existing is not None
            and existing.summary.account_key == summary.account_key
            and existing.summary.remote_id == summary.remote_id
            and existing.summary.project_id == summary.project_id
            and getattr(existing.handle, "provider", provider) is provider
        ):
            existing.summary = summary
            return summary, existing.handle
        handle: AsyncChat | None = None
        if fetch_remote and summary.remote_id and hasattr(provider.chats, "get"):
            try:
                handle = await provider.chats.get(
                    summary.remote_id, include_projects=True, metadata_only=True
                )
            except Exception:
                handle = None
        if handle is None:
            proj_handle = None
            if (
                summary.project_id
                and hasattr(provider, "projects")
                and hasattr(provider.projects, "_new")
            ):
                proj_row = await self._db.fetch_one(
                    "SELECT remote_id FROM projects WHERE id = ? AND account_key = ?",
                    (summary.project_id, summary.account_key),
                )
                proj_remote = (
                    str(proj_row["remote_id"])
                    if proj_row is not None and proj_row["remote_id"]
                    else summary.project_id.split("::", 1)[-1]
                )
                with contextlib.suppress(Exception):
                    proj_handle = provider.projects._new(remote_id=proj_remote)
            handle = AsyncChat(
                id=summary.remote_id or summary.id,
                title=summary.title,
                provider=provider,
                remote_id=summary.remote_id,
                project=proj_handle,
                temporary=summary.temporary,
            )
        self._put_state(chat_id, _OpenChatState(summary=summary, handle=handle))
        return summary, handle

    async def _bind_confirmed_chat(self, chat_id: str, response_chat: object | None) -> None:
        state = self._peek_state(chat_id)
        if state is None or state.summary.temporary or state.summary.remote_id is not None:
            return
        remote_id: str | None = None
        confirmed_title: str | None = None
        for handle in (state.handle, response_chat):
            cand = getattr(handle, "remote_id", None)
            if isinstance(cand, str) and cand and not cand.startswith("branch_"):
                remote_id = cand
                raw_title = str(getattr(handle, "title", None) or "").strip()
                if raw_title and raw_title != "New Chat" and raw_title != state.summary.title:
                    confirmed_title = raw_title
                break
        if remote_id is None:
            return
        now = time.time()
        if (
            await self._db.execute(
                "UPDATE chats SET remote_id = ?, title = COALESCE(?, title), updated_at = ? WHERE id = ? AND remote_id IS NULL",
                (remote_id, confirmed_title, now, chat_id),
            )
            and self._peek_state(chat_id) is state
        ):
            state.summary = replace(
                state.summary,
                remote_id=remote_id,
                title=confirmed_title or state.summary.title,
                updated_at=now,
            )
            await self._events.emit(
                EventNames.CHAT_UPDATED,
                account_key=state.summary.account_key,
                chat_id=chat_id,
                data={"remote_id": remote_id, "title": state.summary.title},
            )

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
                else (project_id.split("::", 1)[-1] if "::" in project_id else project_id)
            )

        handle = await provider.chats.create(title=title, project=project_arg, temporary=temporary)
        # Never treat a client-side local handle.id as a server-confirmed remote_id.
        remote_id = getattr(handle, "remote_id", None)
        if isinstance(remote_id, str) and remote_id.startswith("branch_"):
            remote_id = None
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

        self._put_state(chat_id, _OpenChatState(summary=summary, handle=handle))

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
        open_state = self._get_state(chat_id)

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

        def load_window(
            conn: sqlite3.Connection,
        ) -> tuple[ChatSummary, tuple[MessageRecord, ...], bool]:
            summary = self._load_summary(conn, chat_id)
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

    async def prepare(self, chat_id: str, *, only_if_open: bool = False) -> None:
        """Warm up provider session state via AsyncChat.prepare() when supported."""
        if only_if_open and self._peek_state(chat_id) is None:
            return
        try:
            _summary, handle = await self.ensure_handle(chat_id)
            prep = getattr(handle, "prepare", None)
            if callable(prep):
                res = prep()
                if asyncio.iscoroutine(res):
                    await res
        except Exception:
            pass

    async def _refresh_history(
        self, summary: ChatSummary, limit: int, *, update_title: bool
    ) -> tuple[bool, str | None]:
        async with self.mutation_lock(summary.id):
            changed, new_title, remote_chat, accepted = await refresh_chat_history(
                self._db,
                self._accounts,
                self._paths,
                summary,
                limit,
                update_title=update_title,
            )
            if accepted and remote_chat is not None:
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
        open_state = self._peek_state(chat_id)
        if open_state is not None and open_state.summary.temporary:
            if not open_state.ephemeral_messages:
                return 0
            return open_state.ephemeral_messages[-1].ordinal + 1
        row = await self._db.fetch_one(
            "SELECT COALESCE(MAX(ordinal), -1) AS max_ord FROM messages WHERE chat_id = ?",
            (chat_id,),
        )
        return (int(row["max_ord"]) + 1) if row is not None else 0

    async def prepare_edit_turn(self, chat_id: str, message_id: str, new_content: str) -> int:
        """Update an edited user turn locally, drop superseded tail messages, and return reply ordinal."""
        updated_part = (PartRecord(id="text", kind="text", text=new_content),)
        open_state = self._peek_state(chat_id)
        if open_state is not None and open_state.summary.temporary:
            msgs = open_state.ephemeral_messages
            target = next((m for m in msgs if m.id == message_id), None)
            if target is None:
                return await self.next_ordinal(chat_id)
            if target.role == "user":
                cutoff = target.ordinal
                user_target = target
            else:
                cutoff = target.ordinal - 1
                user_target = max(
                    (m for m in msgs if m.role == "user" and m.ordinal < target.ordinal),
                    key=lambda m: m.ordinal,
                    default=None,
                )
            if user_target is not None:
                idx = next(i for i, m in enumerate(msgs) if m.id == user_target.id)
                msgs[idx] = replace(user_target, text=new_content, parts=updated_part)
            msgs[:] = [m for m in msgs if m.ordinal <= cutoff]
            return cutoff + 1

        def _tx(conn: sqlite3.Connection) -> tuple[int | None, MessageRecord | None]:
            target_row = conn.execute(
                "SELECT * FROM messages WHERE chat_id = ? AND id = ?",
                (chat_id, message_id),
            ).fetchone()
            if target_row is None:
                return None, None
            target = row_to_message_record(target_row)
            if target.role == "user":
                cutoff = target.ordinal
                user_target: MessageRecord | None = target
            else:
                cutoff = target.ordinal - 1
                user_row = conn.execute(
                    "SELECT * FROM messages WHERE chat_id = ? AND role = 'user' AND ordinal < ? ORDER BY ordinal DESC LIMIT 1",
                    (chat_id, target.ordinal),
                ).fetchone()
                user_target = row_to_message_record(user_row) if user_row is not None else None
            updated_user: MessageRecord | None = None
            if user_target is not None:
                updated_user = replace(user_target, text=new_content, parts=updated_part)
                row_vals = message_record_to_row(updated_user)
                conn.execute(
                    "UPDATE messages SET text = ?, parts_json = ? WHERE chat_id = ? AND id = ?",
                    (row_vals[4], row_vals[5], chat_id, updated_user.id),
                )
            conn.execute(
                "DELETE FROM messages WHERE chat_id = ? AND ordinal > ?",
                (chat_id, cutoff),
            )
            conn.execute("UPDATE chats SET updated_at = ? WHERE id = ?", (time.time(), chat_id))
            return cutoff + 1, updated_user

        reply_ordinal, updated_user = await self._db.transaction(_tx)
        if reply_ordinal is None:
            return await self.next_ordinal(chat_id)
        if updated_user is not None:
            await self._events.emit(
                EventNames.MESSAGE_SAVED,
                chat_id=chat_id,
                data={
                    "message_id": updated_user.id,
                    "role": updated_user.role,
                    "ordinal": updated_user.ordinal,
                },
            )
        return reply_ordinal

    async def prepare_retry_turn(self, chat_id: str, message_id: str) -> int:
        """Clear the target reply and stale tail messages so regenerated output lands in turn order."""
        open_state = self._peek_state(chat_id)
        if open_state is not None and open_state.summary.temporary:
            msgs = open_state.ephemeral_messages
            target = next((m for m in msgs if m.id == message_id), None)
            if target is None:
                return await self.next_ordinal(chat_id)
            cutoff = target.ordinal if target.role == "user" else target.ordinal - 1
            msgs[:] = [m for m in msgs if m.ordinal <= cutoff]
            return cutoff + 1

        def _tx(conn: sqlite3.Connection) -> int | None:
            target_row = conn.execute(
                "SELECT ordinal, role FROM messages WHERE chat_id = ? AND id = ?",
                (chat_id, message_id),
            ).fetchone()
            if target_row is None:
                return None
            target_ordinal = int(target_row["ordinal"])
            cutoff = target_ordinal if str(target_row["role"]) == "user" else target_ordinal - 1
            conn.execute(
                "DELETE FROM messages WHERE chat_id = ? AND ordinal > ?",
                (chat_id, cutoff),
            )
            conn.execute("UPDATE chats SET updated_at = ? WHERE id = ?", (time.time(), chat_id))
            return cutoff + 1

        reply_ordinal = await self._db.transaction(_tx)
        if reply_ordinal is None:
            return await self.next_ordinal(chat_id)
        return reply_ordinal

    async def save_messages(self, chat_id: str, messages: list[MessageRecord]) -> None:
        """Save messages either to temporary L1 buffer or persistently in L2 SQLite."""
        if not messages:
            return
        if any(message.chat_id != chat_id for message in messages):
            raise ValidationError("All messages must belong to the specified chat")
        open_state = self._peek_state(chat_id)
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
            if not conn.execute("SELECT 1 FROM chats WHERE id = ?", (chat_id,)).fetchone():
                raise NotFoundError(f"Unknown chat: {chat_id}", code="chat_not_found")
            write_message_rows(conn, messages)
            conn.execute("UPDATE chats SET updated_at = ? WHERE id = ?", (now, chat_id))

        await self._db.transaction(_tx)
        if open_state is not None:
            open_state.summary = replace(open_state.summary, updated_at=now)
        for msg in messages:
            await self._events.emit(
                EventNames.MESSAGE_SAVED,
                chat_id=chat_id,
                data={"message_id": msg.id, "role": msg.role, "ordinal": msg.ordinal},
            )

    async def get_all_messages(self, chat_id: str) -> tuple[MessageRecord, ...]:
        """Load full chronological messages on demand (for export/search), never retaining them in L1."""
        summary = await self.get_summary(chat_id)
        open_state = self._peek_state(chat_id)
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

    async def get_messages(
        self,
        chat_id: str,
        *,
        tail: int | None = None,
        head: int | None = None,
        from_ordinal: int | None = None,
        to_ordinal: int | None = None,
        roles: Sequence[str] | None = None,
        sync: bool = False,
    ) -> tuple[tuple[MessageRecord, ...], int]:
        """Load a bounded chronological slice of messages directly from SQLite plus total match count."""
        if tail is not None and head is not None:
            raise ValidationError("Cannot specify both tail and head")
        if tail is not None and tail < 1:
            raise ValidationError("tail must be >= 1")
        if head is not None and head < 1:
            raise ValidationError("head must be >= 1")
        if from_ordinal is not None and to_ordinal is not None and from_ordinal > to_ordinal:
            raise ValidationError("from_ordinal cannot exceed to_ordinal")

        role_filter = tuple(r.strip().lower() for r in roles if r and r.strip()) if roles else ()
        summary = await self.get_summary(chat_id)
        if sync and not summary.temporary:
            await self.sync_chat(chat_id)

        open_state = self._peek_state(chat_id)
        if summary.temporary and open_state is not None:
            filtered = [
                m
                for m in open_state.ephemeral_messages
                if (from_ordinal is None or m.ordinal >= from_ordinal)
                and (to_ordinal is None or m.ordinal <= to_ordinal)
                and (not role_filter or m.role.lower() in role_filter)
            ]
            total = len(filtered)
            if head is not None:
                filtered = filtered[:head]
            elif tail is not None:
                filtered = filtered[-tail:]
            return tuple(filtered), total

        clauses = ["chat_id = ?"]
        params: list[Any] = [chat_id]
        if from_ordinal is not None:
            clauses.append("ordinal >= ?")
            params.append(from_ordinal)
        if to_ordinal is not None:
            clauses.append("ordinal <= ?")
            params.append(to_ordinal)
        if role_filter:
            placeholders = ",".join("?" for _ in role_filter)
            clauses.append(f"LOWER(role) IN ({placeholders})")
            params.extend(role_filter)
        where_sql = " AND ".join(clauses)

        window_size = tail if tail is not None else head
        order = "DESC" if tail is not None else "ASC"
        select = f"SELECT * FROM messages WHERE {where_sql} ORDER BY ordinal {order}"

        def _query(conn: sqlite3.Connection) -> tuple[tuple[MessageRecord, ...], int]:
            if window_size is None:
                rows = conn.execute(select, params)
                records = tuple(row_to_message_record(row) for row in rows)
                return records, len(records)

            rows = conn.execute(f"{select} LIMIT ?", (*params, window_size)).fetchall()
            total_count = len(rows)
            if total_count == window_size:
                total_count = conn.execute(
                    f"SELECT COUNT(*) FROM messages WHERE {where_sql}", params
                ).fetchone()[0]
            ordered = reversed(rows) if tail is not None else rows
            return tuple(row_to_message_record(row) for row in ordered), total_count

        return await self._db.read(_query)

    async def rename(self, chat_id: str, title: str) -> ChatSummary:
        """Rename a chat remotely (when supported) and update SQLite/L1 summary."""
        async with self.mutation_lock(chat_id):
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
            open_state = self._get_state(chat_id)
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
        async with self.mutation_lock(chat_id):
            summary, handle = await self.ensure_handle(chat_id)
            info = await self._accounts.get(summary.account_key)
            if not summary.temporary and summary.remote_id:
                if Capability.DELETE.value not in info.capabilities:
                    raise UnsupportedFeatureError(
                        f"Account {summary.account_key} does not support deleting chats",
                        code="delete_unsupported",
                    )
                await handle.delete()

            removed_temp = self._temp_chats.pop(chat_id, None)
            if removed_temp is not None:
                removed_temp.ephemeral_messages.clear()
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
        async with self.mutation_lock(chat_id):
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
            self._put_state(new_id, _OpenChatState(summary=new_summary, handle=branched))
        await self._events.emit(
            EventNames.CHAT_CREATED,
            account_key=summary.account_key,
            chat_id=new_id,
            data={"branched_from": chat_id},
        )
        return new_summary

    async def move_to_project(self, chat_id: str, project_id: str) -> ChatSummary:
        """Move a chat into a project when provider supports project membership."""
        async with self.mutation_lock(chat_id):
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
            if "::" in project_id and project_id.split("::", 1)[0] != summary.account_key:
                raise ValidationError(
                    f"Project {project_id!r} belongs to another account",
                    code="project_account_mismatch",
                )
            proj_row = await self._db.fetch_one(
                "SELECT id, remote_id FROM projects WHERE account_key = ? AND (id = ? OR remote_id = ?)",
                (summary.account_key, project_id, project_id),
            )
            canonical_project_id: str
            remote_proj: str
            if proj_row is not None:
                canonical_project_id = str(proj_row["id"])
                remote_proj = str(proj_row["remote_id"] or canonical_project_id.split("::", 1)[-1])
            else:
                foreign_row = await self._db.fetch_one(
                    "SELECT account_key FROM projects WHERE id = ? OR remote_id = ?",
                    (project_id, project_id),
                )
                if foreign_row is not None:
                    raise ValidationError(
                        f"Project {project_id!r} belongs to account {foreign_row['account_key']}",
                        code="project_account_mismatch",
                    )
                remote_target = project_id.split("::", 1)[-1]
                matched_remote: str | None = None
                with contextlib.suppress(Exception):
                    remote_projects = await _list_remote_projects(
                        self._accounts, summary.account_key
                    )
                    for remote_project in remote_projects or ():
                        candidate = str(remote_project.remote_id or remote_project.id or "")
                        if candidate and candidate == remote_target:
                            matched_remote = candidate
                            break
                if matched_remote is None:
                    raise NotFoundError(
                        f"Unknown project {project_id!r} for account {summary.account_key}",
                        code="project_not_found",
                    )
                remote_proj = matched_remote
                canonical_project_id = make_chat_id(summary.account_key, matched_remote)
            moved_handle = await handle.move_to(remote_proj)  # type: ignore[attr-defined]
            now = time.time()
            updated = ChatSummary(
                id=summary.id,
                account_key=summary.account_key,
                remote_id=summary.remote_id,
                title=summary.title,
                project_id=canonical_project_id,
                temporary=False,
                updated_at=now,
                synced_at=summary.synced_at,
            )
            self._put_state(chat_id, _OpenChatState(summary=updated, handle=moved_handle or handle))
            await self._db.execute(
                "UPDATE chats SET project_id = ?, updated_at = ? WHERE id = ?",
                (canonical_project_id, now, chat_id),
            )
        await self._events.emit(
            EventNames.CHAT_UPDATED,
            account_key=summary.account_key,
            chat_id=chat_id,
            project_id=canonical_project_id,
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
        for state in self._temp_chats.values():
            state.ephemeral_messages.clear()
        self._temp_chats.clear()
        self._open_chats.clear()
        await self._sync_coordinator.aclose()
        await self._evict_scope.aclose()
