"""Persistent user-defined @tag key-value macros with collision protection."""

from __future__ import annotations

import re
import time

from ..events import BackendEventDispatcher, EventNames
from ..storage.sqlite import AsyncSQLite
from ..types import NotFoundError, TagRecord, ValidationError

_TAG_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")

RESERVED_TAG_NAMES: frozenset[str] = frozenset(
    {
        "chat",
        "chats",
        "project",
        "projects",
        "attach",
        "attachments",
        "artifact",
        "artifacts",
        "source",
        "sources",
        "name",
        "contents",
        "size",
        "hash",
    }
)


class TagsService:
    """Stores reusable @tag macros in SQLite and blocks reserved built-in tag names."""

    def __init__(self, db: AsyncSQLite, events: BackendEventDispatcher) -> None:
        self._db = db
        self._events = events

    def validate_name(self, name: str) -> str:
        """Validate that a user tag uses [A-Za-z0-9_]+ and does not shadow a built-in tag."""
        clean = name.strip().lstrip("@")
        if not clean or not _TAG_NAME_RE.match(clean):
            raise ValidationError(
                "Tag name must contain only English letters, digits, and underscores",
                code="invalid_tag_name",
            )
        if clean.lower() in RESERVED_TAG_NAMES:
            raise ValidationError(
                f"Tag name '{clean}' is reserved by built-in tags",
                code="reserved_tag_name",
            )
        return clean

    async def list(self) -> tuple[TagRecord, ...]:
        """Return all user-defined tags sorted alphabetically."""
        rows = await self._db.fetch_all(
            "SELECT name, value, updated_at FROM tags ORDER BY name ASC"
        )
        return tuple(
            TagRecord(
                name=str(r["name"]),
                value=str(r["value"]),
                updated_at=float(r["updated_at"]),
            )
            for r in rows
        )

    async def get(self, name: str) -> TagRecord:
        """Fetch a single user tag or raise NotFoundError."""
        clean = name.strip().lstrip("@")
        row = await self._db.fetch_one(
            "SELECT name, value, updated_at FROM tags WHERE name = ?",
            (clean,),
        )
        if row is None:
            raise NotFoundError(f"Unknown tag: {clean}", code="tag_not_found")
        return TagRecord(
            name=str(row["name"]),
            value=str(row["value"]),
            updated_at=float(row["updated_at"]),
        )

    async def set(self, name: str, value: str, *, overwrite: bool = False) -> TagRecord:
        """Create (or update if overwrite=True) a user tag macro."""
        clean = self.validate_name(name)
        if not overwrite:
            existing = await self._db.fetch_one("SELECT name FROM tags WHERE name = ?", (clean,))
            if existing is not None:
                raise ValidationError(
                    f"Tag '{clean}' already exists",
                    code="tag_already_exists",
                )
        now = time.time()
        await self._db.execute(
            """
            INSERT INTO tags(name, value, updated_at)
            VALUES(?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
            """,
            (clean, value, now),
        )
        await self._events.emit(
            EventNames.SETTINGS_CHANGED,
            data={"tag_updated": clean},
        )
        return TagRecord(name=clean, value=value, updated_at=now)

    async def delete(self, name: str) -> None:
        """Delete a user tag or raise NotFoundError."""
        clean = name.strip().lstrip("@")
        removed = await self._db.execute("DELETE FROM tags WHERE name = ?", (clean,))
        if removed == 0:
            raise NotFoundError(f"Unknown tag: {clean}", code="tag_not_found")
        await self._events.emit(
            EventNames.SETTINGS_CHANGED,
            data={"tag_deleted": clean},
        )
