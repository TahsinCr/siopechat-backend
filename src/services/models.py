"""Model catalog service delegating single-flight & remote caching to webaiprovider."""

from __future__ import annotations

import time
from typing import Any

from webaiprovider import Capability

from ..events import BackendEventDispatcher, EventNames
from ..storage.cache import TTLCache
from ..storage.sqlite import AsyncSQLite, dumps_json, loads_json
from ..types import EffortOption, ModelInfo, UnsupportedFeatureError
from .accounts import AccountsService


class ModelsService:
    """Normalizes provider.models with L1 TTL + SQLite persistence."""

    def __init__(
        self,
        accounts: AccountsService,
        events: BackendEventDispatcher,
        *,
        db: AsyncSQLite | None = None,
        ttl_seconds: float = 300.0,
    ) -> None:
        self._accounts = accounts
        self._events = events
        self._db = db
        self._catalog_cache: TTLCache[str, tuple[ModelInfo, ...]] = TTLCache(
            ttl_seconds=ttl_seconds,
            max_entries=64,
        )

    def _iter_efforts(self, raw_efforts: Any) -> list[Any]:
        if raw_efforts is None:
            return []
        list_fn = getattr(raw_efforts, "list", None)
        if callable(list_fn):
            items: Any = list_fn()
            return list(items)
        return list(raw_efforts)

    def _normalize_models(self, raw_models: list[Any], provider_name: str) -> tuple[ModelInfo, ...]:
        items: list[ModelInfo] = []
        for model in raw_models:
            raw_efforts_obj = getattr(model, "efforts", None)
            raw_efforts = self._iter_efforts(raw_efforts_obj)
            efforts = tuple(
                EffortOption(
                    id=str(eff.id),
                    name=str(getattr(eff, "name", eff.id)),
                    rank=int(getattr(eff, "rank", 0) or 0),
                )
                for eff in raw_efforts
            )
            default_effort = getattr(raw_efforts_obj, "DEFAULT_EFFORT_ID", None)
            if default_effort is None and efforts:
                default_effort = efforts[0].id
            meta = getattr(model, "metadata", None) or {}
            if isinstance(meta, dict) and meta.get("default_effort"):
                default_effort = str(meta["default_effort"])
            work_mode = bool(meta.get("work_mode", False)) if isinstance(meta, dict) else False
            supports_temporary = (
                bool(meta.get("supports_temporary", True)) if isinstance(meta, dict) else True
            )
            supports_project_only = (
                bool(meta.get("supports_project_only", True)) if isinstance(meta, dict) else True
            )
            items.append(
                ModelInfo(
                    id=str(model.id),
                    title=str(getattr(model, "name", None) or model.id),
                    provider=str(getattr(model, "provider", None) or provider_name),
                    efforts=efforts,
                    default_effort=default_effort,
                    rank=int(getattr(model, "rank", 0) or 0),
                    work_mode=work_mode,
                    supports_temporary=supports_temporary,
                    supports_project_only=supports_project_only,
                )
            )
        return tuple(items)

    async def _load_persisted(self, account_key: str) -> tuple[ModelInfo, ...] | None:
        if self._db is None or not self._db.is_open:
            return None
        row = await self._db.fetch_one(
            "SELECT payload_json FROM model_cache WHERE account_key = ?",
            (account_key,),
        )
        if row is None:
            return None
        try:
            raw = loads_json(row["payload_json"], default=[])
            models = tuple(
                ModelInfo(
                    id=str(m["id"]),
                    title=str(m["title"]),
                    provider=str(m["provider"]),
                    efforts=tuple(
                        EffortOption(
                            id=str(e["id"]),
                            name=str(e["name"]),
                            rank=int(e.get("rank", 0)),
                        )
                        for e in m.get("efforts", ())
                    ),
                    default_effort=m.get("default_effort"),
                    rank=int(m.get("rank", 0)),
                    work_mode=bool(m.get("work_mode", False)),
                    supports_temporary=bool(m.get("supports_temporary", True)),
                    supports_project_only=bool(m.get("supports_project_only", True)),
                )
                for m in raw
            )
            return models or None
        except Exception:
            return None

    async def _save_persisted(self, account_key: str, models: tuple[ModelInfo, ...]) -> None:
        if self._db is None or not self._db.is_open:
            return
        payload = dumps_json(
            [
                {
                    "id": m.id,
                    "title": m.title,
                    "provider": m.provider,
                    "default_effort": m.default_effort,
                    "rank": m.rank,
                    "work_mode": m.work_mode,
                    "supports_temporary": m.supports_temporary,
                    "supports_project_only": m.supports_project_only,
                    "efforts": [{"id": e.id, "name": e.name, "rank": e.rank} for e in m.efforts],
                }
                for m in models
            ]
        )
        await self._db.execute(
            "INSERT OR REPLACE INTO model_cache (account_key, payload_json, updated_at) "
            "VALUES (?, ?, ?)",
            (account_key, payload, time.time()),
        )

    @staticmethod
    def filter_for_context(
        models: tuple[ModelInfo, ...],
        *,
        temporary: bool = False,
        project_only: bool = False,
    ) -> tuple[ModelInfo, ...]:
        """Filter models according to provider-reported context support flags."""
        if not temporary and not project_only:
            return models
        return tuple(
            m
            for m in models
            if (not temporary or m.supports_temporary)
            and (not project_only or m.supports_project_only)
        )

    async def list(
        self,
        account_key: str,
        *,
        force_refresh: bool = False,
        temporary: bool = False,
        project_only: bool = False,
    ) -> tuple[ModelInfo, ...]:
        """List normalized ModelInfo items using L1 TTL cache, SQLite persistence, and remote."""
        previous = self._catalog_cache.get(account_key)
        if not force_refresh and previous is not None:
            return self.filter_for_context(previous, temporary=temporary, project_only=project_only)
        if previous is None:
            previous = await self._load_persisted(account_key)
        if not force_refresh and previous is not None:
            self._catalog_cache.put(account_key, previous)
            return self.filter_for_context(previous, temporary=temporary, project_only=project_only)
        models, _ = await self._refresh(account_key, previous, force=force_refresh)
        return self.filter_for_context(models, temporary=temporary, project_only=project_only)

    async def _refresh(
        self, account_key: str, previous: tuple[ModelInfo, ...] | None, *, force: bool
    ) -> tuple[tuple[ModelInfo, ...], bool]:
        info = await self._accounts.get(account_key)
        provider = await self._accounts.provider_for(account_key)
        models_collection = getattr(provider, "models", None)
        if models_collection is None:
            raise UnsupportedFeatureError(
                f"Account {account_key} does not expose a models collection",
                code="models_unsupported",
            )
        if Capability.MODELS.value not in info.capabilities and not hasattr(
            models_collection, "list"
        ):
            raise UnsupportedFeatureError(
                f"Account {account_key} does not support model discovery",
                code="models_unsupported",
            )

        raw = await (models_collection.refresh() if force else models_collection.list())
        normalized = self._normalize_models(raw, info.provider)
        self._catalog_cache.put(account_key, normalized)
        changed = previous != normalized
        if changed:
            await self._save_persisted(account_key, normalized)
            await self._events.emit(
                EventNames.MODELS_REFRESHED,
                account_key=account_key,
                data={"count": len(normalized), "changed": True},
            )
        return normalized, changed

    async def sync_account(self, account_key: str) -> bool:
        """Refresh models from remote and persist/emit only when the catalog actually changed."""
        previous = self._catalog_cache.get(account_key)
        if previous is None:
            previous = await self._load_persisted(account_key)
        _, changed = await self._refresh(account_key, previous, force=True)
        return changed

    async def resolve(
        self,
        account_key: str,
        model: str | None = None,
        *,
        effort: str | None = None,
    ) -> Any:
        """Resolve model/effort selection through provider.models.resolve when available."""
        if model is None:
            info = await self._accounts.get(account_key)
            model = info.default_model
        if model is None:
            return None

        provider = await self._accounts.provider_for(account_key)
        models_collection = getattr(provider, "models", None)
        if models_collection is None or not hasattr(models_collection, "resolve"):
            return model

        if effort is not None:
            catalog = await self.list(account_key)
            for item in catalog:
                if item.id == model:
                    if effort in {opt.id for opt in item.efforts}:
                        raw_models = await models_collection.list()
                        for raw in raw_models:
                            if str(raw.id) == model:
                                for raw_eff in self._iter_efforts(getattr(raw, "efforts", None)):
                                    if str(raw_eff.id) == effort:
                                        return await models_collection.resolve(raw_eff)
        return await models_collection.resolve(model)
