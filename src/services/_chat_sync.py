"""Remote diff-sync and history merge helpers for ChatsService."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace
from functools import partial
from typing import Any

from webaiprovider import AsyncChat, AsyncProject, Capability, WebAIProviderType
from webaiprovider.errors import RemoteNotFound

from ..events import BackendEventDispatcher, EventNames
from ..paths import AppPaths
from ..storage.sqlite import AsyncSQLite
from ..types import ChatSummary, MessageRecord, NotFoundError, ValidationError
from ._normalize import message_record_to_row, response_pair_to_records, row_to_message_record
from .accounts import AccountsService
from .projects import _list_remote_projects

_WEBAI_PROVIDERS = frozenset(p.value for p in WebAIProviderType)
CHAT_CATALOG_SNAPSHOT = (
    "SELECT id, remote_id, title, project_id FROM chats WHERE account_key = ? ORDER BY id"
)

_SAVE_MESSAGES_SQL = """
    INSERT INTO messages(
        id, chat_id, ordinal, role, text, parts_json, sources_json,
        artifacts_json, research_json, model, effort, actions_json,
        created_at, metrics_json, user_attachments_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(id) DO UPDATE SET
        ordinal=excluded.ordinal, role=excluded.role, text=excluded.text,
        parts_json=excluded.parts_json, sources_json=excluded.sources_json,
        artifacts_json=excluded.artifacts_json, research_json=excluded.research_json,
        model=excluded.model, effort=excluded.effort, actions_json=excluded.actions_json,
        created_at=excluded.created_at, metrics_json=excluded.metrics_json,
        user_attachments_json=excluded.user_attachments_json
    WHERE messages.chat_id = excluded.chat_id
"""


def write_message_rows(conn: sqlite3.Connection, messages: list[MessageRecord]) -> None:
    before = conn.total_changes
    conn.executemany(_SAVE_MESSAGES_SQL, map(message_record_to_row, messages))
    if conn.total_changes - before != len(messages):
        raise ValidationError("Message ID belongs to another chat", code="message_id_conflict")


def make_chat_id(account_key: str, remote_id: str | None) -> str:
    """Build deterministic `<account_key>::<remote_id>` when confirmed remotely."""
    assert remote_id
    return f"{account_key}::{remote_id}"


def extract_project_id(chat: Any, account_key: str, fallback: str | None = None) -> str | None:
    """Resolve scoped `<account_key>::<project_remote_id>` from a provider chat object."""
    project = getattr(chat, "project", None)
    project_remote = getattr(project, "remote_id", None) or getattr(project, "id", None)
    if project_remote:
        return f"{account_key}::{project_remote}"
    return fallback


async def fetch_remote_chats(
    accounts: AccountsService, account_key: str, *, limit: int | None
) -> list[AsyncChat]:
    info = await accounts.get(account_key)
    if Capability.HISTORY.value not in info.capabilities:
        return []
    provider = await accounts.provider_for(account_key)
    return await provider.chats.list(limit=limit)


def _is_confirmed_missing_remote(exc: Exception) -> bool:
    """Return True only when `chats.get` definitively reports a missing remote chat."""
    if isinstance(exc, (RemoteNotFound, NotFoundError)):
        return True
    status = getattr(exc, "status_code", None) or getattr(exc, "status", None)
    return status in (404, 410)


async def _confirm_missing_remote_chats(
    accounts: AccountsService,
    account_key: str,
    candidates: list[tuple[str, str | None]],
) -> set[str]:
    """Filter prune candidates by verifying remote chats via `provider.chats.get`."""
    if not candidates:
        return set()
    try:
        provider = await accounts.provider_for(account_key)
        get_chat = provider.chats.get
    except Exception:
        return set()

    confirmed: set[str] = set()
    for cid, remote_id in candidates:
        if not remote_id or remote_id.startswith("branch_"):
            continue
        try:
            remote_chat = await get_chat(remote_id, metadata_only=True)
        except Exception as exc:
            if _is_confirmed_missing_remote(exc):
                confirmed.add(cid)
            continue
        if remote_chat is None:
            confirmed.add(cid)
    return confirmed


async def persist_synced_chats_diff(
    db: AsyncSQLite,
    events: BackendEventDispatcher,
    row_to_summary: Callable[[sqlite3.Row], ChatSummary],
    account_key: str,
    remote_chats: list[AsyncChat],
    *,
    project_id: str | None = None,
    prune: bool = False,
    prune_archived: bool = False,
    snapshot: list[sqlite3.Row] | None = None,
    on_evict: Callable[[str], Any] | None = None,
    protected_ids_fn: Callable[[], Iterable[str]] | None = None,
    confirm_prune_fn: Callable[[list[tuple[str, str | None]]], Awaitable[set[str]]] | None = None,
) -> tuple[tuple[ChatSummary, ...], bool]:
    """Upsert/prune remote chat summaries in SQLite while preserving bound `local_` drafts."""

    def _collect_prune_candidates(
        conn: sqlite3.Connection, removed_ids: set[str]
    ) -> list[sqlite3.Row]:
        if not removed_ids:
            return []
        placeholders = ",".join("?" for _ in removed_ids)
        params = tuple(sorted(removed_ids))
        if prune_archived:
            rows = conn.execute(
                f"""SELECT id, remote_id, project_id, updated_at, synced_at FROM chats WHERE id IN ({placeholders})
                AND (
                    remote_id IS NOT NULL
                    OR (
                        remote_id IS NULL
                        AND NOT EXISTS (SELECT 1 FROM messages WHERE chat_id = chats.id)
                    )
                )""",
                params,
            ).fetchall()
        else:
            rows = conn.execute(
                f"""SELECT id, remote_id, project_id, updated_at, synced_at FROM chats WHERE remote_id IS NOT NULL AND id IN ({placeholders})
                AND NOT EXISTS (SELECT 1 FROM messages WHERE chat_id = chats.id)""",
                params,
            ).fetchall()
        return rows

    def _tx(
        conn: sqlite3.Connection,
    ) -> tuple[tuple[ChatSummary, ...], bool, tuple[str, ...], list[sqlite3.Row]]:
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
        if snapshot is not None:
            current = conn.execute(CHAT_CATALOG_SNAPSHOT, (account_key,)).fetchall()
            if current != snapshot:
                return tuple(map(row_to_summary, existing_rows)), False, (), []
        existing_map: dict[str, tuple[str, str | None]] = {
            str(r["id"]): (str(r["title"]), r["project_id"]) for r in existing_rows
        }
        # Always include any local_ drafts across the account whose remote_id already bound
        # so sync never inserts a duplicate canonical row alongside the local_ draft.
        draft_rows = conn.execute(
            "SELECT id, remote_id, title, project_id FROM chats WHERE account_key = ? AND remote_id IS NOT NULL AND id LIKE ?",
            (account_key, f"{account_key}::local_%"),
        ).fetchall()
        bound_drafts = {str(r["remote_id"]): str(r["id"]) for r in draft_rows}
        for r in draft_rows:
            cid = str(r["id"])
            existing_map.setdefault(cid, (str(r["title"]), r["project_id"]))

        now = time.time()
        incoming_rows: list[tuple[str, str, str, str | None, float]] = []
        incoming_map: dict[str, tuple[str, str | None]] = {}
        for idx, chat in enumerate(remote_chats):
            remote_id = getattr(chat, "remote_id", None) or getattr(chat, "id", None)
            if not remote_id:
                continue
            remote_str = str(remote_id)
            chat_id = bound_drafts.get(remote_str) or make_chat_id(account_key, remote_str)
            proj_id = (
                project_id
                if project_id is not None
                else extract_project_id(chat, account_key, existing_map.get(chat_id, ("", None))[1])
            )
            title = str(getattr(chat, "title", None) or "New Chat")
            updated_at = now - (idx * 0.001)
            incoming_rows.append((chat_id, remote_str, title, proj_id, updated_at))
            incoming_map[chat_id] = (title, proj_id)

        removed_ids: set[str] = set()
        if prune:
            if project_id is not None:
                removed_ids = set(existing_map) - set(incoming_map)
            else:
                top_existing = {cid for cid, (_t, pid) in existing_map.items() if pid is None}
                removed_ids = top_existing - set(incoming_map)
            if protected_ids_fn is not None:
                removed_ids -= set(protected_ids_fn())

        candidates = _collect_prune_candidates(conn, removed_ids)
        pruned_ids: tuple[str, ...] = ()
        pending_candidates: list[sqlite3.Row] = []
        if candidates:
            if confirm_prune_fn is None:
                pruned_ids = tuple(str(row["id"]) for row in candidates)
                conn.executemany(
                    "DELETE FROM chats WHERE id = ?",
                    ((chat_id,) for chat_id in pruned_ids),
                )
            else:
                pending_candidates = candidates
        deleted = len(pruned_ids)
        changed = bool(deleted) or any(
            existing_map.get(cid) != pair for cid, pair in incoming_map.items()
        )
        if not changed:
            existing_summaries = tuple(
                row_to_summary(r) for r in existing_rows if str(r["id"]) in incoming_map
            )
            return existing_summaries, False, (), pending_candidates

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
        return (
            tuple(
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
            ),
            True,
            pruned_ids,
            pending_candidates,
        )

    summaries, changed, pruned_ids, pending_candidates = await db.transaction(_tx)
    if pending_candidates and confirm_prune_fn is not None:
        confirmed_set = await confirm_prune_fn(
            [(str(row["id"]), row["remote_id"]) for row in pending_candidates]
        )
        if protected_ids_fn is not None:
            confirmed_set -= set(protected_ids_fn())
        confirmed_rows = [row for row in pending_candidates if row["id"] in confirmed_set]
        removed: list[str] = []
        for row in confirmed_rows:
            cid = str(row["id"])
            async with db.resource_lock("chat", cid):
                if protected_ids_fn is not None and cid in protected_ids_fn():
                    continue
                deleted = await db.execute(
                    """
                    DELETE FROM chats WHERE id = ? AND remote_id IS ? AND project_id IS ?
                    AND updated_at = ? AND synced_at = ?
                    """,
                    tuple(row),
                )
                if deleted:
                    removed.append(cid)
        pruned_ids = tuple(removed)
        changed |= bool(pruned_ids)
    if not changed:
        return summaries, False
    for cid in pruned_ids:
        if on_evict is not None:
            on_evict(cid)
        await events.emit(
            EventNames.CHAT_DELETED,
            account_key=account_key,
            chat_id=cid,
        )
    await events.emit(
        EventNames.CHAT_SYNCED,
        account_key=account_key,
        project_id=project_id,
        data={"count": len(summaries), "changed": True},
    )
    return summaries, True


async def sync_account_diff(
    db: AsyncSQLite,
    accounts: AccountsService,
    events: BackendEventDispatcher,
    row_to_summary: Callable[[sqlite3.Row], ChatSummary],
    account_key: str,
    *,
    limit: int | None = None,
    include_projects: bool = True,
    project_snapshot: Awaitable[list[AsyncProject]] | None = None,
    on_evict: Callable[[str], Any] | None = None,
    protected_ids_fn: Callable[[], Iterable[str]] | None = None,
) -> tuple[tuple[ChatSummary, ...], bool]:
    """Diff-sync top-level and project chats for `account_key`."""
    info = await accounts.get(account_key)
    prune_archived = str(info.provider) in _WEBAI_PROVIDERS
    snapshot = await db.fetch_all(CHAT_CATALOG_SNAPSHOT, (account_key,))
    remote_items = await fetch_remote_chats(accounts, account_key, limit=limit)
    confirm_fn = partial(_confirm_missing_remote_chats, accounts, account_key)
    summaries, any_changed = await persist_synced_chats_diff(
        db,
        events,
        row_to_summary,
        account_key,
        remote_items,
        prune=(limit is None),
        prune_archived=prune_archived,
        snapshot=snapshot,
        on_evict=on_evict,
        protected_ids_fn=protected_ids_fn,
        confirm_prune_fn=confirm_fn,
    )
    all_summaries = {summary.id: summary for summary in summaries}

    if include_projects:
        try:
            projects = (
                await project_snapshot
                if project_snapshot is not None
                else await _list_remote_projects(accounts, account_key)
            )
        except Exception:
            projects = None
        for project in projects or ():
            remote_id = project.remote_id or project.id
            if not remote_id or not hasattr(project, "chats"):
                continue
            try:
                snapshot = await db.fetch_all(CHAT_CATALOG_SNAPSHOT, (account_key,))
                remote_chats = await project.chats.list(limit=limit)
                project_summaries, changed = await persist_synced_chats_diff(
                    db,
                    events,
                    row_to_summary,
                    account_key,
                    remote_chats,
                    project_id=make_chat_id(account_key, str(remote_id)),
                    prune=(limit is None),
                    prune_archived=prune_archived,
                    snapshot=snapshot,
                    on_evict=on_evict,
                    protected_ids_fn=protected_ids_fn,
                    confirm_prune_fn=confirm_fn,
                )
            except Exception:
                continue
            any_changed |= changed
            all_summaries.update((summary.id, summary) for summary in project_summaries)

    return tuple(all_summaries.values()), any_changed


async def fetch_remote_history(
    accounts: AccountsService, paths: AppPaths, summary: ChatSummary, limit: int, now: float
) -> tuple[AsyncChat, list[MessageRecord]]:
    assert summary.remote_id is not None
    provider = await accounts.provider_for(summary.account_key)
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
                    artifacts_dir=paths.artifacts_dir,
                    now=now,
                )
            )
        return records

    return remote_chat, await asyncio.to_thread(normalize) if responses else []


async def refresh_chat_history(
    db: AsyncSQLite,
    accounts: AccountsService,
    paths: AppPaths,
    summary: ChatSummary,
    limit: int,
    *,
    update_title: bool,
) -> tuple[bool, str | None, AsyncChat | None, bool]:
    """Fetch remote messages/title and atomically diff-merge into SQLite."""
    revision_sql = "SELECT updated_at, synced_at, title FROM chats WHERE id = ?"
    revision = await db.fetch_one(revision_sql, (summary.id,))
    if revision is None:
        return False, None, None, False
    now = time.time()
    remote_chat, records = await fetch_remote_history(accounts, paths, summary, limit, now)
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
                write_message_rows(conn, aligned)
        if changed or new_title:
            conn.execute(
                "UPDATE chats SET title = COALESCE(?, title), synced_at = ? WHERE id = ?",
                (new_title, now, summary.id),
            )
        return changed, new_title, True

    changed, persisted_title, accepted = await db.transaction(persist)
    return changed, persisted_title, remote_chat, accepted
