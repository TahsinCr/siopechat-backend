"""Model catalog service delegating single-flight & remote caching to webaiprovider."""

from __future__ import annotations

from typing import Any

from webaiprovider import Capability

from ..events import BackendEventDispatcher, EventNames
from ..storage.cache import TTLCache
from ..types import EffortOption, ModelInfo, UnsupportedFeatureError
from .accounts import AccountsService


class ModelsService:
    """Normalizes provider.models without duplicating webaiprovider's AsyncSingleFlight."""

    def __init__(
        self,
        accounts: AccountsService,
        events: BackendEventDispatcher,
        *,
        ttl_seconds: float = 300.0,
    ) -> None:
        self._accounts = accounts
        self._events = events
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
            items.append(
                ModelInfo(
                    id=str(model.id),
                    title=str(getattr(model, "name", None) or model.id),
                    provider=str(getattr(model, "provider", None) or provider_name),
                    efforts=efforts,
                    default_effort=default_effort,
                    rank=int(getattr(model, "rank", 0) or 0),
                )
            )
        return tuple(items)

    async def list(self, account_key: str, *, force_refresh: bool = False) -> tuple[ModelInfo, ...]:
        """List normalized ModelInfo items using TTL L1 cache + webaiprovider's catalog."""
        if not force_refresh:
            cached = self._catalog_cache.get(account_key)
            if cached is not None:
                return cached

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

        raw = await (models_collection.refresh() if force_refresh else models_collection.list())
        normalized = self._normalize_models(raw, info.provider)
        self._catalog_cache.put(account_key, normalized)
        if force_refresh:
            await self._events.emit(
                EventNames.MODELS_REFRESHED,
                account_key=account_key,
                data={"count": len(normalized)},
            )
        return normalized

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
