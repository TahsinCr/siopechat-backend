"""Memory-safe SQLite cross-search across chats, messages, artifacts, and sources."""

from __future__ import annotations

import sqlite3
from functools import partial
from typing import Any, Literal

from ..storage.sqlite import AsyncSQLite, fold_search_text, loads_json
from ..types import SearchResult, SearchScope


def _excerpt(text: str, query_folded: str, *, radius: int = 48) -> str:
    compact = " ".join(text.split())
    if len(compact) <= radius * 2:
        return compact
    idx = fold_search_text(compact).find(query_folded)
    if idx < 0:
        return compact[: radius * 2 - 1] + "…"
    start = max(0, idx - radius)
    end = min(len(compact), idx + len(query_folded) + radius)
    prefix = "…" if start > 0 else ""
    suffix = "…" if end < len(compact) else ""
    return f"{prefix}{compact[start:end]}{suffix}"


class SearchService:
    """Executes bounded searches directly against L2 SQLite without hydrating chats into L1 RAM."""

    def __init__(self, db: AsyncSQLite) -> None:
        self._db = db

    async def query(
        self,
        text: str,
        *,
        scope: SearchScope = "all",
        chat_id: str | None = None,
        account_key: str | None = None,
        limit: int | None = 30,
    ) -> tuple[SearchResult, ...]:
        """Search chats, messages, projects, artifacts, and sources matching `text`."""
        q = text.strip()
        if not q or (limit is not None and limit < 1):
            return ()
        q_folded = fold_search_text(q)
        results: list[SearchResult] = []
        limit_sql = " LIMIT ?" if limit is not None else ""

        if scope in ("all", "chats") and chat_id is None:
            params: list[Any] = [q_folded]
            where = "contains_folded(title, ?)"
            if account_key is not None:
                where += " AND account_key = ?"
                params.append(account_key)
            if limit is not None:
                params.append(limit)
            rows = await self._db.fetch_all(
                f"SELECT id, title, account_key FROM chats WHERE {where} ORDER BY updated_at DESC{limit_sql}",
                params,
            )
            for r in rows:
                results.append(
                    SearchResult(
                        kind="chat",
                        id=str(r["id"]),
                        title=str(r["title"]),
                        snippet=str(r["account_key"]),
                        chat_id=str(r["id"]),
                    )
                )

        if limit is not None and len(results) >= limit:
            return tuple(results)

        if scope in ("all", "projects") and chat_id is None:
            params = [q_folded, q_folded]
            where = "(contains_folded(name, ?) OR contains_folded(instructions, ?))"
            if account_key is not None:
                where += " AND account_key = ?"
                params.append(account_key)
            if limit is not None:
                params.append(limit)
            rows = await self._db.fetch_all(
                f"SELECT id, name, instructions, account_key FROM projects WHERE {where} ORDER BY updated_at DESC{limit_sql}",
                params,
            )
            for r in rows:
                hay = str(r["instructions"] or "").strip()
                results.append(
                    SearchResult(
                        kind="project",
                        id=str(r["id"]),
                        title=str(r["name"]),
                        snippet=_excerpt(hay, q_folded) if hay else str(r["account_key"]),
                    )
                )

        if limit is not None and len(results) >= limit:
            return tuple(results[:limit])

        if scope in ("all", "messages"):
            params = [q_folded]
            where = "contains_folded(m.text, ?)"
            if chat_id is not None:
                where += " AND m.chat_id = ?"
                params.append(chat_id)
            if account_key is not None:
                where += " AND c.account_key = ?"
                params.append(account_key)
            if limit is not None:
                params.append(limit)
            rows = await self._db.fetch_all(
                f"""
                SELECT m.id, m.chat_id, m.ordinal, m.role, m.text, c.title AS chat_title
                FROM messages m
                JOIN chats c ON c.id = m.chat_id
                WHERE {where}
                ORDER BY m.created_at DESC, m.ordinal DESC{limit_sql}
                """,
                params,
            )
            for r in rows:
                results.append(
                    SearchResult(
                        kind="message",
                        id=str(r["id"]),
                        title=f"{r['chat_title']} (#{int(r['ordinal'])})",
                        snippet=_excerpt(str(r["text"]), q_folded),
                        chat_id=str(r["chat_id"]),
                        message_id=str(r["id"]),
                        ordinal=int(r["ordinal"]),
                    )
                )

        kinds: tuple[Literal["artifact", "source"], ...] = ("artifact", "source")
        for kind in kinds:
            if scope != "all" and scope != f"{kind}s":
                continue
            remaining = limit - len(results) if limit is not None else None
            if remaining is not None and remaining <= 0:
                break
            results.extend(
                await self._db.read(
                    partial(
                        _search_references,
                        kind=kind,
                        query=q_folded,
                        chat_id=chat_id,
                        account_key=account_key,
                        limit=remaining,
                    )
                )
            )

        return tuple(results[:limit])


def _search_references(
    conn: sqlite3.Connection,
    kind: Literal["artifact", "source"],
    query: str,
    *,
    chat_id: str | None,
    account_key: str | None,
    limit: int | None,
) -> list[SearchResult]:
    column = "artifacts_json" if kind == "artifact" else "sources_json"
    where = [f"m.{column} <> '[]'"]
    params = []
    if chat_id is not None:
        where.append("m.chat_id = ?")
        params.append(chat_id)
    if account_key is not None:
        where.append("c.account_key = ?")
        params.append(account_key)
    rows = conn.execute(
        f"""
        SELECT m.id, m.chat_id, m.ordinal, m.{column}
        FROM messages m JOIN chats c ON c.id = m.chat_id
        WHERE {" AND ".join(where)}
        ORDER BY m.created_at DESC
        """,
        params,
    )
    results: list[SearchResult] = []
    for row in rows:
        for item in loads_json(row[column], default=[]) or []:
            if kind == "artifact":
                name = str(item.get("name") or "")
                title = str(item.get("title") or name)
                if query not in fold_search_text(name) and query not in fold_search_text(title):
                    continue
                url = item.get("download_url")
                snippet = str(item.get("mime_type") or "")
                fallback_id = name
            else:
                title = str(item.get("title") or "")
                url = str(item.get("url") or "")
                text = str(item.get("snippet") or "")
                if query not in fold_search_text(f"{title} {url} {text}"):
                    continue
                title = title or url
                snippet = _excerpt(text or url, query)
                fallback_id = url
            results.append(
                SearchResult(
                    kind=kind,
                    id=str(item.get("id") or fallback_id),
                    title=title,
                    snippet=snippet,
                    chat_id=str(row["chat_id"]),
                    message_id=str(row["id"]),
                    ordinal=int(row["ordinal"]),
                    url=url,
                    local_path=item.get("local_path") if kind == "artifact" else None,
                )
            )
            if limit is not None and len(results) == limit:
                return results
    return results
