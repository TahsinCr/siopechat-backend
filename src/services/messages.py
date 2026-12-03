"""Streaming messaging pipeline, tool dispatch, and DeepResearch lifecycle service."""

from __future__ import annotations

import asyncio
import inspect
import time
import uuid
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from flowcoord import AsyncKeyedConcurrencyLimiter
from flowpipeline import AsyncPipeline
from webaiprovider import (
    AccountPaused,
    ArtifactDiscovered,
    Capability,
    DeepResearchTool,
    GenerationEnd,
    ImageGenerationTool,
    OutputBegin,
    OutputDelta,
    OutputEnd,
    OutputReplace,
    RateLimited,
    ResearchPlanReady,
    ResearchProgressEvent,
    SourceDiscovered,
    ThinkingBegin,
    ThinkingDelta,
    ThinkingEnd,
    ThinkingReplace,
    ToolEvent,
    VerificationBegin,
    WebSearchTool,
)

from ..events import BackendEventDispatcher, EventNames
from ..paths import AppPaths
from ..storage.cache import BoundedLRUCache
from ..types import (
    ArtifactRecord,
    MessageMetrics,
    MessageRecord,
    NotFoundError,
    PartRecord,
    ResearchRecord,
    SourceRecord,
    StreamUpdate,
    UnsupportedFeatureError,
    UserAttachmentRecord,
    ValidationError,
)
from ._normalize import (
    artifact_to_record,
    estimate_tokens,
    extract_model_and_effort,
    research_to_record,
    response_pair_to_records,
    source_to_record,
)
from .accounts import AccountsService
from .chats import ChatsService
from .models import ModelsService


@dataclass(slots=True)
class _SendContext:
    chat_id: str
    prompt: str
    model: str | None
    effort: str | None
    attachments: Iterable[Any] | None
    tool: Any
    tool_timeout: float | None
    resolved_model: Any = None
    chat_handle: Any = None
    account_key: str = ""
    user_ordinal: int = 0
    user_message: MessageRecord | None = None


class MessagesService:
    """Handles send/edit/retry streaming via AsyncPipeline and per-chat serialization."""

    def __init__(
        self,
        paths: AppPaths,
        accounts: AccountsService,
        models: ModelsService,
        chats: ChatsService,
        events: BackendEventDispatcher,
        *,
        default_tool_timeout: float = 180.0,
    ) -> None:
        self._paths = paths
        self._accounts = accounts
        self._models = models
        self._chats = chats
        self._events = events
        self._default_tool_timeout = default_tool_timeout
        self._chat_limiter = AsyncKeyedConcurrencyLimiter(1)
        self._active_ops: dict[str, Any] = {}
        self._tail_tasks: dict[str, asyncio.Task[None]] = {}
        self._recent_responses: BoundedLRUCache[str, Any] = BoundedLRUCache(32)
        self._prepare_pipeline = self._build_prepare_pipeline()

    async def _await_tail(self, chat_id: str) -> None:
        task = self._tail_tasks.get(chat_id)
        if task is not None and not task.done():
            await asyncio.shield(task)

    def _schedule_tail_prepare(self, chat_id: str) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if loop.is_closed():
            return
        prev = self._tail_tasks.get(chat_id)

        async def _tail() -> None:
            if prev is not None and not prev.done():
                try:
                    await prev
                except Exception:
                    pass
            await self._chats.prepare(chat_id)

        task = loop.create_task(_tail(), name=f"msg-tail-{chat_id}")
        self._tail_tasks[chat_id] = task
        task.add_done_callback(
            lambda t, cid=chat_id: (
                self._tail_tasks.pop(cid, None) if self._tail_tasks.get(cid) is t else None
            )
        )

    def _build_prepare_pipeline(self) -> AsyncPipeline[_SendContext]:
        pipeline: AsyncPipeline[_SendContext] = AsyncPipeline()
        pipeline.add("validate_input", self._stage_validate_input)
        pipeline.add("resolve_chat_and_model", self._stage_resolve_chat_and_model)
        pipeline.add("persist_user_turn", self._stage_persist_user_turn)
        return pipeline

    async def _stage_validate_input(self, ctx: _SendContext) -> _SendContext:
        if not ctx.prompt.strip() and not ctx.attachments:
            raise ValidationError("Cannot send an empty prompt without attachments")
        summary, handle = await self._chats.ensure_handle(ctx.chat_id)
        ctx.account_key = summary.account_key
        ctx.chat_handle = handle

        if ctx.tool is not None:
            info = await self._accounts.get(summary.account_key)
            if (
                isinstance(ctx.tool, WebSearchTool)
                and Capability.WEB_SEARCH.value not in info.capabilities
            ):
                raise UnsupportedFeatureError("Account does not support WebSearchTool")
            if (
                isinstance(ctx.tool, ImageGenerationTool)
                and Capability.IMAGE_GENERATION.value not in info.capabilities
            ):
                raise UnsupportedFeatureError("Account does not support ImageGenerationTool")
            if (
                isinstance(ctx.tool, DeepResearchTool)
                and Capability.DEEP_RESEARCH.value not in info.capabilities
            ):
                raise UnsupportedFeatureError("Account does not support DeepResearchTool")
        return ctx

    async def _stage_resolve_chat_and_model(self, ctx: _SendContext) -> _SendContext:
        ctx.resolved_model = await self._models.resolve(
            ctx.account_key,
            ctx.model,
            effort=ctx.effort,
        )
        return ctx

    def _normalize_user_attachments(
        self, attachments: Iterable[Any] | None
    ) -> tuple[UserAttachmentRecord, ...]:
        if not attachments:
            return ()
        records: list[UserAttachmentRecord] = []
        for idx, item in enumerate(attachments):
            if isinstance(item, UserAttachmentRecord):
                records.append(item)
                continue
            path_obj = (
                item if hasattr(item, "__fspath__") else (item if isinstance(item, str) else None)
            )
            if path_obj is not None:
                p = Path(path_obj)
                size = p.stat().st_size if p.exists() and p.is_file() else None
                records.append(
                    UserAttachmentRecord(
                        id=f"uatt_{idx}_{uuid.uuid4().hex[:8]}",
                        name=p.name,
                        local_path=str(p.resolve()) if p.exists() else str(p),
                        size_bytes=size,
                    )
                )
            else:
                name = str(
                    getattr(item, "name", None)
                    or getattr(item, "filename", None)
                    or f"attachment_{idx}"
                )
                local_path = getattr(item, "local_path", None) or getattr(item, "path", None)
                records.append(
                    UserAttachmentRecord(
                        id=str(getattr(item, "id", None) or f"uatt_{idx}"),
                        name=name,
                        local_path=str(local_path) if local_path else None,
                        mime_type=str(
                            getattr(item, "mime_type", None) or "application/octet-stream"
                        ),
                        size_bytes=getattr(item, "size", None) or getattr(item, "size_bytes", None),
                    )
                )
        return tuple(records)

    async def _stage_persist_user_turn(self, ctx: _SendContext) -> _SendContext:
        ordinal = await self._chats.next_ordinal(ctx.chat_id)
        ctx.user_ordinal = ordinal
        model_id, effort_id = extract_model_and_effort(ctx.resolved_model or ctx.model)
        user_attachments = self._normalize_user_attachments(ctx.attachments)
        user_msg = MessageRecord(
            id=f"{ctx.chat_id}:u:{uuid.uuid4().hex[:10]}",
            chat_id=ctx.chat_id,
            ordinal=ordinal,
            role="user",
            text=ctx.prompt,
            parts=(PartRecord(id="text_0", kind="text", text=ctx.prompt),),
            attachments=user_attachments,
            model=model_id,
            effort=effort_id or ctx.effort,
            created_at=time.time(),
        )
        ctx.user_message = user_msg
        await self._chats.save_messages(ctx.chat_id, [user_msg])
        return ctx

    async def send(
        self,
        chat_id: str,
        prompt: str,
        *,
        model: str | None = None,
        effort: str | None = None,
        attachments: Iterable[Any] | None = None,
        tool: Any = None,
        tool_timeout: float | None = None,
    ) -> AsyncIterator[StreamUpdate]:
        """Send a prompt and stream typed StreamUpdates using per-chat serialization."""
        async with self._chat_limiter.acquire(chat_id):
            await self._await_tail(chat_id)
            ctx = _SendContext(
                chat_id=chat_id,
                prompt=prompt,
                model=model,
                effort=effort,
                attachments=attachments,
                tool=tool,
                tool_timeout=tool_timeout
                if tool_timeout is not None
                else self._default_tool_timeout,
            )
            await self._prepare_pipeline.run(ctx)

            op = ctx.chat_handle.responses.create(
                ctx.prompt,
                model=ctx.resolved_model,
                attachments=ctx.attachments,
                tool=ctx.tool,
                tool_timeout=ctx.tool_timeout,
            )
            if inspect.isawaitable(op) and not hasattr(op, "stream"):
                op = await op
            assistant_ordinal = ctx.user_ordinal + 1
            async for update in self._consume_operation(
                chat_id=chat_id,
                op=op,
                ordinal=assistant_ordinal,
                fallback_model=ctx.resolved_model or ctx.model,
                fallback_effort=ctx.effort,
            ):
                yield update

    async def edit(
        self,
        chat_id: str,
        message_id: str,
        new_content: str,
        *,
        model: str | None = None,
        effort: str | None = None,
    ) -> AsyncIterator[StreamUpdate]:
        """Edit an existing prompt/response turn when supported by the provider."""
        if not new_content.strip():
            raise ValidationError("Edited message content cannot be empty")
        async with self._chat_limiter.acquire(chat_id):
            await self._await_tail(chat_id)
            summary, handle = await self._chats.ensure_handle(chat_id)
            info = await self._accounts.get(summary.account_key)
            if Capability.MESSAGE_EDIT.value not in info.capabilities:
                raise UnsupportedFeatureError("Account does not support editing messages")
            resolved_model = await self._models.resolve(summary.account_key, model, effort=effort)
            op = handle.responses.edit(message_id, new_content, model=resolved_model)
            if inspect.isawaitable(op) and not hasattr(op, "stream"):
                op = await op
            ordinal = await self._chats.next_ordinal(chat_id)
            async for update in self._consume_operation(
                chat_id=chat_id,
                op=op,
                ordinal=ordinal,
                fallback_model=resolved_model or model,
                fallback_effort=effort,
            ):
                yield update

    async def retry(
        self,
        chat_id: str,
        message_id: str,
        *,
        model: str | None = None,
        effort: str | None = None,
    ) -> AsyncIterator[StreamUpdate]:
        """Regenerate a response when supported by the provider."""
        async with self._chat_limiter.acquire(chat_id):
            await self._await_tail(chat_id)
            summary, handle = await self._chats.ensure_handle(chat_id)
            info = await self._accounts.get(summary.account_key)
            if Capability.MESSAGE_RETRY.value not in info.capabilities:
                raise UnsupportedFeatureError("Account does not support retrying responses")
            resolved_model = await self._models.resolve(summary.account_key, model, effort=effort)
            op = handle.responses.retry(message_id, model=resolved_model)
            if inspect.isawaitable(op) and not hasattr(op, "stream"):
                op = await op
            ordinal = await self._chats.next_ordinal(chat_id)
            async for update in self._consume_operation(
                chat_id=chat_id,
                op=op,
                ordinal=ordinal,
                fallback_model=resolved_model or model,
                fallback_effort=effort,
            ):
                yield update

    async def cancel(self, chat_id: str) -> bool:
        """Cancel the currently streaming AsyncMessageOperation for chat_id if active."""
        op = self._active_ops.get(chat_id)
        if op is None:
            return False
        await op.cancel()
        return True

    async def _consume_operation(
        self,
        *,
        chat_id: str,
        op: Any,
        ordinal: int,
        fallback_model: Any,
        fallback_effort: str | None,
    ) -> AsyncIterator[StreamUpdate]:
        self._active_ops[chat_id] = op
        parts_order: list[str] = []
        parts_map: dict[str, PartRecord] = {}
        sources: list[SourceRecord] = []
        artifacts: list[ArtifactRecord] = []
        latest_research: ResearchRecord | None = None
        stream_start = time.monotonic()
        gen_start: float | None = None
        thinking_start: float | None = None
        thinking_elapsed: float | None = None
        last_bucket_t = stream_start
        bucket_chars = 0
        spark_samples: list[float] = []
        emitted_generation_end = False

        def _mark_gen_start() -> None:
            nonlocal gen_start, last_bucket_t
            if gen_start is None:
                now_t = time.monotonic()
                gen_start = now_t
                last_bucket_t = now_t

        def _upsert_part(
            part_id: str | None,
            kind: Any,
            *,
            delta: str | None = None,
            text: str | None = None,
        ) -> int:
            _mark_gen_start()
            resolved_id = part_id or str(kind)
            if resolved_id not in parts_map:
                parts_order.append(resolved_id)
                parts_map[resolved_id] = PartRecord(id=resolved_id, kind=kind, text="")
            current = parts_map[resolved_id]
            next_text = text if text is not None else (current.text + (delta or ""))
            parts_map[resolved_id] = PartRecord(id=resolved_id, kind=kind, text=next_text)
            return len(delta) if delta is not None else max(0, len(next_text) - len(current.text))

        def _current_metrics() -> MessageMetrics:
            now_t = time.monotonic()
            duration = max(0.05, now_t - stream_start)
            gen_elapsed = max(0.1, (now_t - gen_start) if gen_start is not None else 0.1)
            full_text = "".join(parts_map[pid].text for pid in parts_order)
            tok_count = estimate_tokens(full_text)
            tok_s = tok_count / gen_elapsed if tok_count > 0 else 0.0
            return MessageMetrics(
                duration_seconds=round(duration, 2),
                thinking_seconds=round(thinking_elapsed, 2)
                if thinking_elapsed is not None
                else None,
                token_count=tok_count,
                tokens_per_second=round(tok_s, 1),
                is_token_estimated=True,
                spark=tuple(spark_samples[-16:]),
            )

        def _record_delta_rate(delta_chars: int | str, *, force: bool = False) -> None:
            nonlocal last_bucket_t, bucket_chars
            bucket_chars += delta_chars if isinstance(delta_chars, int) else len(delta_chars)
            now_t = time.monotonic()
            dt = now_t - last_bucket_t
            if dt >= 0.15 or (force and bucket_chars > 0):
                rate = max(0.0, (bucket_chars / 4.0) / max(dt, 0.05))
                spark_samples.append(round(rate, 1))
                if len(spark_samples) > 16:
                    del spark_samples[:-16]
                last_bucket_t = now_t
                bucket_chars = 0

        def _build_provisional_record(metrics: MessageMetrics) -> MessageRecord:
            body_text = "".join(
                parts_map[pid].text for pid in parts_order if parts_map[pid].kind == "text"
            )
            model_id, effort_id = extract_model_and_effort(fallback_model)
            actions: list[str] = ["retry"]
            if latest_research is not None:
                actions.extend(
                    ("start_research", "pause_research", "cancel_research", "wait_research")
                )
            if artifacts:
                actions.append("download")
            return MessageRecord(
                id=f"{chat_id}:a:{ordinal}",
                chat_id=chat_id,
                ordinal=ordinal,
                role="assistant",
                text=body_text,
                parts=tuple(parts_map[pid] for pid in parts_order),
                sources=tuple(sources),
                artifacts=tuple(artifacts),
                research=latest_research,
                metrics=metrics,
                model=model_id,
                effort=effort_id or fallback_effort,
                actions=tuple(actions),
                created_at=time.time(),
            )

        yield StreamUpdate(kind="started", chat_id=chat_id)
        try:
            async for event in op.stream():
                if isinstance(event, ThinkingBegin):
                    if thinking_start is None:
                        thinking_start = time.monotonic()
                    _upsert_part(event.part_id, "thinking", text="")
                    yield StreamUpdate(
                        kind="thinking_begin", chat_id=chat_id, part_id=event.part_id
                    )
                elif isinstance(event, ThinkingDelta):
                    if thinking_start is None:
                        thinking_start = time.monotonic()
                    _upsert_part(event.part_id, "thinking", delta=event.delta)
                    _record_delta_rate(event.delta)
                    m = _current_metrics()
                    yield StreamUpdate(
                        kind="thinking_delta",
                        chat_id=chat_id,
                        part_id=event.part_id,
                        delta=event.delta,
                        duration_seconds=m.duration_seconds,
                        token_count=m.token_count,
                        tokens_per_second=m.tokens_per_second,
                        is_token_estimated=m.is_token_estimated,
                    )
                elif isinstance(event, ThinkingReplace):
                    added = _upsert_part(event.part_id, "thinking", text=event.text)
                    _record_delta_rate(added)
                    m = _current_metrics()
                    yield StreamUpdate(
                        kind="thinking_replace",
                        chat_id=chat_id,
                        part_id=event.part_id,
                        text=event.text,
                        duration_seconds=m.duration_seconds,
                        token_count=m.token_count,
                        tokens_per_second=m.tokens_per_second,
                        is_token_estimated=m.is_token_estimated,
                        metadata={"spark": list(m.spark)},
                    )
                elif isinstance(event, ThinkingEnd):
                    if thinking_start is not None:
                        thinking_elapsed = time.monotonic() - thinking_start
                    added = _upsert_part(event.part_id, "thinking", text=event.text)
                    _record_delta_rate(added, force=True)
                    m = _current_metrics()
                    yield StreamUpdate(
                        kind="thinking_end",
                        chat_id=chat_id,
                        part_id=event.part_id,
                        text=event.text,
                        thinking_seconds=round(thinking_elapsed, 2)
                        if thinking_elapsed is not None
                        else None,
                        duration_seconds=m.duration_seconds,
                        token_count=m.token_count,
                        tokens_per_second=m.tokens_per_second,
                        is_token_estimated=m.is_token_estimated,
                        metadata={"spark": list(m.spark)},
                    )
                elif isinstance(event, OutputBegin):
                    _upsert_part(event.part_id, "text", text="")
                    yield StreamUpdate(kind="text_begin", chat_id=chat_id, part_id=event.part_id)
                elif isinstance(event, OutputDelta):
                    added = _upsert_part(event.part_id, "text", delta=event.delta)
                    _record_delta_rate(added)
                    m = _current_metrics()
                    yield StreamUpdate(
                        kind="text_delta",
                        chat_id=chat_id,
                        part_id=event.part_id,
                        delta=event.delta,
                        duration_seconds=m.duration_seconds,
                        token_count=m.token_count,
                        tokens_per_second=m.tokens_per_second,
                        is_token_estimated=m.is_token_estimated,
                        metadata={"spark": list(m.spark)},
                    )
                elif isinstance(event, OutputReplace):
                    added = _upsert_part(event.part_id, "text", text=event.text)
                    _record_delta_rate(added)
                    m = _current_metrics()
                    yield StreamUpdate(
                        kind="text_replace",
                        chat_id=chat_id,
                        part_id=event.part_id,
                        text=event.text,
                        duration_seconds=m.duration_seconds,
                        token_count=m.token_count,
                        tokens_per_second=m.tokens_per_second,
                        is_token_estimated=m.is_token_estimated,
                        metadata={"spark": list(m.spark)},
                    )
                elif isinstance(event, OutputEnd):
                    added = _upsert_part(event.part_id, "text", text=event.text)
                    _record_delta_rate(added, force=True)
                    m = _current_metrics()
                    yield StreamUpdate(
                        kind="text_end",
                        chat_id=chat_id,
                        part_id=event.part_id,
                        text=event.text,
                        duration_seconds=m.duration_seconds,
                        token_count=m.token_count,
                        tokens_per_second=m.tokens_per_second,
                        is_token_estimated=m.is_token_estimated,
                        metadata={"spark": list(m.spark)},
                    )
                elif isinstance(event, ToolEvent):
                    pid = event.part_id or f"tool_{len(parts_order)}"
                    existing_part = parts_map.get(pid)
                    compact_text = event.text[:512] if event.text else ""
                    tool_meta = {
                        "tool": event.tool,
                        "role": event.role,
                        "content_type": event.content_type,
                        "recipient": event.recipient,
                        **dict(event.metadata),
                    }
                    if pid not in parts_map:
                        parts_order.append(pid)
                    parts_map[pid] = PartRecord(
                        id=pid,
                        kind="tool",
                        text=compact_text,
                        metadata=tool_meta,
                    )
                    if existing_part is not None and existing_part.text:
                        continue
                    yield StreamUpdate(
                        kind="tool",
                        chat_id=chat_id,
                        part_id=pid,
                        text=compact_text,
                        delta=compact_text,
                        metadata=tool_meta,
                    )
                elif isinstance(event, SourceDiscovered):
                    src = source_to_record(event.source)
                    sources.append(src)
                    yield StreamUpdate(kind="source", chat_id=chat_id, source=src)
                elif isinstance(event, ArtifactDiscovered):
                    art = artifact_to_record(event.artifact, self._paths.artifacts_dir)
                    artifacts.append(art)
                    yield StreamUpdate(kind="artifact", chat_id=chat_id, artifact=art)
                elif isinstance(event, ResearchPlanReady):
                    latest_research = research_to_record(event.state)
                    if latest_research is None and event.plan is not None:
                        latest_research = ResearchRecord(
                            status="waiting_for_approval",
                            plan_id=getattr(event.plan, "plan_id", None),
                            plan_title=getattr(event.plan, "title", None),
                            plan_steps=tuple(
                                str(s) for s in (getattr(event.plan, "steps", None) or ())
                            ),
                            countdown_seconds=getattr(event.plan, "countdown_seconds", None),
                        )
                    yield StreamUpdate(
                        kind="research_plan", chat_id=chat_id, research=latest_research
                    )
                elif isinstance(event, ResearchProgressEvent):
                    latest_research = research_to_record(event.state)
                    yield StreamUpdate(
                        kind="research_progress",
                        chat_id=chat_id,
                        research=latest_research,
                        progress_message=getattr(event, "message", None),
                    )
                elif isinstance(event, RateLimited):
                    yield StreamUpdate(kind="rate_limited", chat_id=chat_id)
                elif isinstance(event, AccountPaused):
                    yield StreamUpdate(kind="account_paused", chat_id=chat_id)
                elif isinstance(event, VerificationBegin):
                    yield StreamUpdate(kind="verification_begin", chat_id=chat_id)
                elif isinstance(event, GenerationEnd):
                    if bucket_chars > 0:
                        _record_delta_rate(0, force=True)
                    metrics_now = _current_metrics()
                    provisional = _build_provisional_record(metrics_now)
                    emitted_generation_end = True
                    yield StreamUpdate(
                        kind="generation_end",
                        chat_id=chat_id,
                        message_id=provisional.id,
                        message=provisional,
                        duration_seconds=metrics_now.duration_seconds,
                        thinking_seconds=metrics_now.thinking_seconds,
                        token_count=metrics_now.token_count,
                        tokens_per_second=metrics_now.tokens_per_second,
                        is_token_estimated=metrics_now.is_token_estimated,
                        metadata={"spark": list(metrics_now.spark)},
                    )

            if bucket_chars > 0:
                _record_delta_rate(0, force=True)
            metrics_end = _current_metrics()
            if not emitted_generation_end:
                provisional = _build_provisional_record(metrics_end)
                yield StreamUpdate(
                    kind="generation_end",
                    chat_id=chat_id,
                    message_id=provisional.id,
                    message=provisional,
                    duration_seconds=metrics_end.duration_seconds,
                    thinking_seconds=metrics_end.thinking_seconds,
                    token_count=metrics_end.token_count,
                    tokens_per_second=metrics_end.tokens_per_second,
                    is_token_estimated=metrics_end.is_token_estimated,
                    metadata={"spark": list(metrics_end.spark)},
                )

            final_response = await op.wait()
            model_id, effort_id = extract_model_and_effort(
                getattr(final_response, "model", None) or fallback_model
            )
            effort_final = effort_id or fallback_effort

            final_text = str(
                getattr(final_response, "text", None)
                or getattr(final_response, "content", "")
                or ""
            )
            if not final_text:
                final_text = "".join(
                    parts_map[pid].text for pid in parts_order if parts_map[pid].kind == "text"
                )

            ordered_parts = tuple(parts_map[pid] for pid in parts_order)
            end_t = time.monotonic()
            final_tok = max(
                estimate_tokens(final_text) if final_text else 0,
                metrics_end.token_count,
            )
            final_gen_elapsed = max(
                0.1,
                (end_t - gen_start) if gen_start is not None else metrics_end.duration_seconds,
            )
            final_avg_tok_s = (
                round(final_tok / final_gen_elapsed, 1)
                if final_tok > 0
                else metrics_end.tokens_per_second
            )
            final_metrics = MessageMetrics(
                duration_seconds=metrics_end.duration_seconds,
                thinking_seconds=metrics_end.thinking_seconds,
                token_count=final_tok,
                tokens_per_second=final_avg_tok_s,
                is_token_estimated=metrics_end.is_token_estimated,
                spark=metrics_end.spark,
            )
            if not ordered_parts and final_response is not None:
                converted = response_pair_to_records(
                    chat_id,
                    final_response,
                    start_ordinal=ordinal,
                    artifacts_dir=self._paths.artifacts_dir,
                )
                base_rec = converted[-1]
                assistant_record = MessageRecord(
                    id=base_rec.id,
                    chat_id=base_rec.chat_id,
                    ordinal=base_rec.ordinal,
                    role=base_rec.role,
                    text=base_rec.text,
                    parts=base_rec.parts,
                    sources=base_rec.sources,
                    artifacts=base_rec.artifacts,
                    attachments=base_rec.attachments,
                    research=base_rec.research,
                    metrics=final_metrics,
                    model=base_rec.model,
                    effort=base_rec.effort,
                    actions=base_rec.actions,
                    created_at=base_rec.created_at,
                )
            else:
                if final_response is not None and getattr(final_response, "sources", None):
                    sources = [source_to_record(s) for s in final_response.sources]
                if (
                    final_response is not None
                    and getattr(final_response, "artifacts", None)
                    and not artifacts
                ):
                    artifacts = [
                        artifact_to_record(a, self._paths.artifacts_dir)
                        for a in final_response.artifacts
                    ]
                final_research = (
                    research_to_record(getattr(final_response, "research", None)) or latest_research
                )
                open_st = self._chats._open_chats.get(chat_id)
                if (
                    open_st is not None
                    and open_st.summary.remote_id is None
                    and not open_st.summary.temporary
                ):
                    resolved_remote = getattr(open_st.handle, "remote_id", None) or getattr(
                        getattr(final_response, "chat", None), "remote_id", None
                    )
                    if (
                        isinstance(resolved_remote, str)
                        and resolved_remote
                        and not resolved_remote.startswith("branch_")
                    ):
                        now_ts = time.time()
                        await self._db.execute(
                            "UPDATE chats SET remote_id = ?, updated_at = ? WHERE id = ?",
                            (resolved_remote, now_ts, chat_id),
                        )
                        s = open_st.summary
                        open_st.summary = type(s)(
                            id=s.id,
                            account_key=s.account_key,
                            remote_id=resolved_remote,
                            title=s.title,
                            project_id=s.project_id,
                            temporary=s.temporary,
                            updated_at=now_ts,
                            synced_at=s.synced_at,
                        )
                msg_id = str(
                    getattr(final_response, "id", None)
                    or getattr(final_response, "remote_id", None)
                    or f"{chat_id}:a:{uuid.uuid4().hex[:10]}"
                )
                actions: list[str] = ["retry"]
                if final_research is not None:
                    actions.extend(
                        ("start_research", "pause_research", "cancel_research", "wait_research")
                    )
                if artifacts:
                    actions.append("download")
                assistant_record = MessageRecord(
                    id=msg_id,
                    chat_id=chat_id,
                    ordinal=ordinal,
                    role="assistant",
                    text=final_text,
                    parts=ordered_parts,
                    sources=tuple(sources),
                    artifacts=tuple(artifacts),
                    research=final_research,
                    metrics=final_metrics,
                    model=model_id,
                    effort=effort_final,
                    actions=tuple(actions),
                    created_at=time.time(),
                )

            if final_response is not None:
                self._recent_responses.put(f"{chat_id}::{assistant_record.id}", final_response)
            await self._chats.save_messages(chat_id, [assistant_record])
            self._schedule_tail_prepare(chat_id)
            yield StreamUpdate(
                kind="completed",
                chat_id=chat_id,
                message_id=assistant_record.id,
                message=assistant_record,
                duration_seconds=final_metrics.duration_seconds,
                thinking_seconds=final_metrics.thinking_seconds,
                token_count=final_metrics.token_count,
                tokens_per_second=final_metrics.tokens_per_second,
                is_token_estimated=final_metrics.is_token_estimated,
                metadata={"spark": list(final_metrics.spark)},
            )
        except Exception as exc:
            yield StreamUpdate(kind="error", chat_id=chat_id, error=str(exc))
            raise
        finally:
            if self._active_ops.get(chat_id) is op:
                self._active_ops.pop(chat_id, None)

    async def _resolve_response(self, chat_id: str, message_id: str) -> Any:
        key = f"{chat_id}::{message_id}"
        cached = self._recent_responses.get(key)
        if cached is not None:
            return cached
        summary, handle = await self._chats.ensure_handle(chat_id)
        del summary
        resp = await handle.get(message_id)
        if resp is None:
            raise NotFoundError(f"Unknown response message: {message_id}", code="message_not_found")
        self._recent_responses.put(key, resp)
        return resp

    async def start_research(
        self,
        chat_id: str,
        message_id: str,
        *,
        timeout: float | None = None,
    ) -> ResearchRecord | None:
        """Start/approve a prepared Deep Research plan on a response."""
        return await self._run_research_action(
            chat_id,
            message_id,
            "start_research",
            timeout=timeout,
        )

    async def pause_research(self, chat_id: str, message_id: str) -> ResearchRecord | None:
        """Pause an active Deep Research execution."""
        return await self._run_research_action(chat_id, message_id, "pause_research")

    async def cancel_research(self, chat_id: str, message_id: str) -> ResearchRecord | None:
        """Cancel an active Deep Research execution."""
        return await self._run_research_action(chat_id, message_id, "cancel_research")

    async def wait_research(
        self,
        chat_id: str,
        message_id: str,
        *,
        timeout: float | None = None,
    ) -> ResearchRecord | None:
        """Wait for Deep Research completion and persist updated response artifacts/sources."""
        return await self._run_research_action(
            chat_id,
            message_id,
            "wait_research",
            timeout=timeout,
        )

    async def _run_research_action(
        self,
        chat_id: str,
        message_id: str,
        method_name: str,
        *,
        timeout: float | None = None,
    ) -> ResearchRecord | None:
        resp = await self._resolve_response(chat_id, message_id)
        method = getattr(resp, method_name)
        kwargs: dict[str, Any] = {}
        if timeout is not None and method_name in {"start_research", "wait_research"}:
            kwargs["timeout"] = timeout
        result = await method(**kwargs)
        target_resp = result if hasattr(result, "research") or hasattr(result, "text") else resp
        research = research_to_record(getattr(target_resp, "research", None))

        existing = [m for m in await self._chats.get_all_messages(chat_id) if m.id == message_id]
        if existing:
            cur = existing[0]
            updated = MessageRecord(
                id=cur.id,
                chat_id=cur.chat_id,
                ordinal=cur.ordinal,
                role=cur.role,
                text=str(getattr(target_resp, "text", None) or cur.text),
                parts=cur.parts,
                sources=tuple(
                    source_to_record(s) for s in (getattr(target_resp, "sources", None) or ())
                )
                or cur.sources,
                artifacts=tuple(
                    artifact_to_record(a, self._paths.artifacts_dir)
                    for a in (getattr(target_resp, "artifacts", None) or ())
                )
                or cur.artifacts,
                research=research,
                model=cur.model,
                effort=cur.effort,
                actions=cur.actions,
                created_at=cur.created_at,
            )
            await self._chats.save_messages(chat_id, [updated])

        await self._events.emit(
            EventNames.RESEARCH_UPDATED,
            chat_id=chat_id,
            data={"message_id": message_id, "status": research.status if research else "unknown"},
        )
        return research

    async def close(self) -> None:
        """Cancel any active operations/tails and close the keyed concurrency limiter."""
        for task in list(self._tail_tasks.values()):
            task.cancel()
        if self._tail_tasks:
            await asyncio.gather(*self._tail_tasks.values(), return_exceptions=True)
        self._tail_tasks.clear()
        ops = list(self._active_ops.values())
        self._active_ops.clear()
        for op in ops:
            try:
                await op.cancel()
            except Exception:
                pass
        self._recent_responses.clear()
        await self._chat_limiter.aclose()
