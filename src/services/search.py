"""Memory-safe SQLite cross-search across chats, messages, artifacts, and sources."""

from __future__ import annotations

from typing import Any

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
            params: list[Any] = [q]
            where = "unicode_contains(title, ?)"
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

        if scope in ("all", "projects") and chat_id is None:
            params = [q, q]
            where = "(unicode_contains(name, ?) OR unicode_contains(instructions, ?))"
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

        if scope in ("all", "messages"):
            params = [q]
            where = "unicode_contains(m.text, ?)"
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

        if scope in ("all", "artifacts"):
            params = [q]
            where = "unicode_contains(m.artifacts_json, ?)"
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
                SELECT m.id, m.chat_id, m.ordinal, m.artifacts_json
                FROM messages m
                JOIN chats c ON c.id = m.chat_id
                WHERE {where}
                ORDER BY m.created_at DESC{limit_sql}
                """,
                params,
            )
            for r in rows:
                for art in loads_json(r["artifacts_json"], default=[]) or []:
                    name = str(art.get("name") or "")
                    title = str(art.get("title") or name)
                    if q_folded in fold_search_text(name) or q_folded in fold_search_text(title):
                        results.append(
                            SearchResult(
                                kind="artifact",
                                id=str(art.get("id") or name),
                                title=title or name,
                                snippet=str(art.get("mime_type") or ""),
                                chat_id=str(r["chat_id"]),
                                message_id=str(r["id"]),
                                ordinal=int(r["ordinal"]),
                                url=art.get("download_url"),
                                local_path=art.get("local_path"),
                            )
                        )

        if scope in ("all", "sources"):
            params = [q]
            where = "unicode_contains(m.sources_json, ?)"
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
                SELECT m.id, m.chat_id, m.ordinal, m.sources_json
                FROM messages m
                JOIN chats c ON c.id = m.chat_id
                WHERE {where}
                ORDER BY m.created_at DESC{limit_sql}
                """,
                params,
            )
            for r in rows:
                for src in loads_json(r["sources_json"], default=[]) or []:
                    title = str(src.get("title") or "")
                    url = str(src.get("url") or "")
                    snippet = str(src.get("snippet") or "")
                    hay = f"{title} {url} {snippet}"
                    if q_folded in fold_search_text(hay):
                        results.append(
                            SearchResult(
                                kind="source",
                                id=str(src.get("id") or url),
                                title=title or url,
                                snippet=_excerpt(snippet or url, q_folded),
                                chat_id=str(r["chat_id"]),
                                message_id=str(r["id"]),
                                ordinal=int(r["ordinal"]),
                                url=url,
                            )
                        )

        return tuple(results[:limit]) if limit is not None else tuple(results)
