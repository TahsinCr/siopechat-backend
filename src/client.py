"""Single async entry point (`SiopeBackend`) composing storage, events, and services."""

from __future__ import annotations

import asyncio
import os
from collections.abc import Coroutine, Generator
from contextlib import AsyncExitStack
from types import TracebackType
from typing import Any

from flowcoord import AsyncTaskScope
from webaiprovider import AsyncProject

from .events import BackendEventDispatcher
from .paths import AppPaths
from .services.accounts import AccountsService, ProviderFactory
from .services.audio import AudioService
from .services.chats import ChatsService
from .services.downloads import DownloadsService
from .services.messages import MessagesService
from .services.models import ModelsService
from .services.projects import ProjectsService
from .services.search import SearchService
from .services.settings import SettingsService
from .services.tags import TagsService
from .services.updater import JsonFetcher, UpdaterService
from .storage.sqlite import AsyncSQLite
from .types import BackendError


class _OpenBackendHandle:
    """Dual-protocol handle supporting both `async with SiopeBackend.open()` and `await SiopeBackend.open()`."""

    def __init__(self, coro: Coroutine[Any, Any, SiopeBackend]) -> None:
        self._coro = coro
        self._backend: SiopeBackend | None = None

    def __await__(self) -> Generator[Any, None, SiopeBackend]:
        return self._coro.__await__()

    async def __aenter__(self) -> SiopeBackend:
        self._backend = await self._coro
        return self._backend

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        if self._backend is not None:
            await self._backend.close()
            self._backend = None


class SiopeBackend:
    """Async embedded backend facade for SiopeChat clients (TUI, CLI, desktop, or API adapters)."""

    def __init__(
        self,
        *,
        paths: AppPaths,
        db: AsyncSQLite,
        events: BackendEventDispatcher,
        task_scope: AsyncTaskScope,
        settings: SettingsService,
        accounts: AccountsService,
        models: ModelsService,
        chats: ChatsService,
        messages: MessagesService,
        audio: AudioService,
        projects: ProjectsService,
        downloads: DownloadsService,
        search: SearchService,
        tags: TagsService,
        updater: UpdaterService,
    ) -> None:
        self.paths = paths
        self.db = db
        self.events = events
        self._task_scope = task_scope
        self.settings = settings
        self.accounts = accounts
        self.models = models
        self.chats = chats
        self.messages = messages
        self.audio = audio
        self.projects = projects
        self.downloads = downloads
        self.search = search
        self.tags = tags
        self.updater = updater
        self._close_task: asyncio.Task[None] | None = None

    @classmethod
    def open(
        cls,
        root: str | os.PathLike[str] | None = None,
        *,
        downloads_dir: str | os.PathLike[str] | None = None,
        provider_factory: ProviderFactory | None = None,
        update_fetcher: JsonFetcher | None = None,
        max_open_chats: int | None = None,
        history_window_size: int | None = None,
        prepare_accounts: bool = False,
    ) -> _OpenBackendHandle:
        """Open SQLite storage, load settings, initialize services, and manage lifecycle."""

        async def _create() -> SiopeBackend:
            paths = AppPaths.resolve(root, downloads_dir=downloads_dir)
            paths.ensure()
            async with AsyncExitStack() as cleanup:
                db = AsyncSQLite(paths.db_path)
                cleanup.push_async_callback(db.close)
                events = BackendEventDispatcher()
                cleanup.push_async_callback(events.close)
                task_scope = AsyncTaskScope(max_pending=128)
                cleanup.push_async_callback(task_scope.aclose)

                settings_service = SettingsService(paths, events)
                cfg = await settings_service.load()
                await db.open()

                effective_max_open = (
                    max_open_chats if max_open_chats is not None else cfg.max_open_chats
                )
                effective_window = (
                    history_window_size
                    if history_window_size is not None
                    else cfg.history_window_size
                )

                accounts_service = AccountsService(
                    db,
                    paths,
                    events,
                    provider_factory=provider_factory,
                )
                cleanup.push_async_callback(accounts_service.close)
                models_service = ModelsService(
                    accounts_service,
                    events,
                    db=db,
                    ttl_seconds=cfg.model_cache_ttl_seconds,
                )
                chats_service = ChatsService(
                    db,
                    paths,
                    accounts_service,
                    events,
                    max_open_chats=effective_max_open,
                    default_window_size=effective_window,
                )
                cleanup.push_async_callback(chats_service.close)
                messages_service = MessagesService(
                    paths,
                    accounts_service,
                    models_service,
                    chats_service,
                    events,
                    default_tool_timeout=cfg.tool_timeout_seconds,
                )
                cleanup.push_async_callback(messages_service.close)
                audio_service = AudioService(accounts_service, chats_service, events)
                cleanup.push_async_callback(audio_service.close)
                projects_service = ProjectsService(db, accounts_service, events)
                downloads_service = DownloadsService(db, paths, chats_service, events)
                search_service = SearchService(db)
                tags_service = TagsService(db, events)
                updater_service = UpdaterService(fetcher=update_fetcher)

                backend = cls(
                    paths=paths,
                    db=db,
                    events=events,
                    task_scope=task_scope,
                    settings=settings_service,
                    accounts=accounts_service,
                    models=models_service,
                    chats=chats_service,
                    messages=messages_service,
                    audio=audio_service,
                    projects=projects_service,
                    downloads=downloads_service,
                    search=search_service,
                    tags=tags_service,
                    updater=updater_service,
                )
                if prepare_accounts:
                    await accounts_service.prepare_enabled()
                cleanup.pop_all()
                return backend

        return _OpenBackendHandle(_create())

    async def __aenter__(self) -> SiopeBackend:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        await self.close()

    async def sync_account(self, account_key: str) -> dict[str, bool]:
        """Concurrently diff-sync models, projects, and chats (incl. project chats) for one account."""
        changed = {"models": False, "projects": False, "chats": False}
        errors: dict[str, Exception] = {}
        attempted = 0

        async def _sync_models() -> None:
            nonlocal attempted
            attempted += 1
            try:
                changed["models"] = await self.models.sync_account(account_key)
            except Exception as exc:
                errors["models"] = exc

        async def _sync_projects() -> list[AsyncProject]:
            nonlocal attempted
            attempted += 1
            try:
                _, changed["projects"], handles = await self.projects._sync_with_handles(
                    account_key
                )
            except Exception as exc:
                errors["projects"] = exc
                return []
            return handles

        async def _sync_chats(project_snapshot: asyncio.Task[list[AsyncProject]]) -> None:
            nonlocal attempted
            attempted += 1
            try:
                _, changed["chats"] = await self.chats._sync_account_diff(
                    account_key, project_snapshot=project_snapshot
                )
            except Exception as exc:
                errors["chats"] = exc

        project_snapshot = asyncio.create_task(_sync_projects())
        await asyncio.gather(_sync_models(), project_snapshot, _sync_chats(project_snapshot))
        if attempted and len(errors) == attempted:
            detail = "; ".join(f"{name}: {err}" for name, err in errors.items())
            raise BackendError(
                f"Account sync failed for {account_key}: {detail}",
                code="sync_failed",
            ) from next(iter(errors.values()))
        return changed

    async def sync_all(self) -> dict[str, dict[str, bool]]:
        """Concurrently diff-sync models, projects, and chats across all enabled accounts."""
        accounts = await self.accounts.list()
        enabled = [a for a in accounts if a.enabled]
        if not enabled:
            return {}
        results = await asyncio.gather(
            *(self.sync_account(a.key) for a in enabled),
            return_exceptions=True,
        )
        succeeded: dict[str, dict[str, bool]] = {}
        failures: list[BaseException] = []
        for acc, res in zip(enabled, results, strict=False):
            if isinstance(res, BaseException):
                failures.append(res)
            else:
                succeeded[acc.key] = res
        if failures and not succeeded:
            raise failures[0]
        return succeeded

    async def close(self) -> None:
        """Cancel pending work and release each resource even if one cleanup fails."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close(), name="siopechat-backend-close")
        await asyncio.shield(self._close_task)

    async def _close(self) -> None:
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self.db.close)
            cleanup.push_async_callback(self.events.close)
            cleanup.push_async_callback(self._task_scope.aclose)
            cleanup.push_async_callback(self.accounts.close)
            cleanup.push_async_callback(self.chats.close)
            cleanup.push_async_callback(self.audio.close)
            await self.messages.close()
