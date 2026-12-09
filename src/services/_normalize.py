"""Shared normalization, SQLite row mapping, and inline-artifact disk offloading."""

from __future__ import annotations

import hashlib
import sqlite3
import time
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from webaiprovider import ResearchState, Response, Source, TextPart, ThinkingPart, ToolPart
from webaiprovider.resources.response.artifact import Artifact

from ..storage.files import atomic_write_bytes, sanitize_filename
from ..storage.sqlite import dumps_json, loads_json
from ..types import (
    ArtifactRecord,
    MessageMetrics,
    MessageRecord,
    PartKind,
    PartRecord,
    ResearchRecord,
    RoleLiteral,
    SourceRecord,
    UserAttachmentRecord,
)


def _count_cjk_chars(text: str) -> int:
    """Count CJK/Kana/Hangul ideographic characters using an ASCII fast path."""
    if not text or text.isascii():
        return 0
    return sum(
        1
        for ch in text
        if (
            "\u2e80" <= ch <= "\u9fff"
            or "\u3040" <= ch <= "\u30ff"
            or "\uac00" <= ch <= "\ud7af"
            or "\uff00" <= ch <= "\uffef"
        )
    )


def estimate_tokens(text: str) -> int:
    """Fast dependency-free token estimator for WebAI streams."""
    return _estimate_tokens_from_counts(len(text), len(text.split()), _count_cjk_chars(text))


def _estimate_tokens_from_counts(chars: int, words: int, cjk_chars: int = 0) -> int:
    if not chars:
        return 0
    non_cjk_chars = max(0, chars - cjk_chars)
    non_cjk_est = ((non_cjk_chars + 3) // 4 + int(words * 1.3) + 1) // 2 if non_cjk_chars else 0
    cjk_est = int(round(cjk_chars * 0.85))
    return max(1, non_cjk_est + cjk_est)


def extract_model_and_effort(model_obj: Any) -> tuple[str | None, str | None]:
    """Extract normalized (model_id, effort_id) from webaiprovider model objects or strings."""
    if model_obj is None:
        return None, None
    if isinstance(model_obj, str):
        return model_obj, None

    inner_model = getattr(model_obj, "model", None)
    inner_effort = getattr(model_obj, "effort", None)
    if inner_model is not None or inner_effort is not None:
        model_id = getattr(inner_model, "id", None) or (
            str(inner_model) if inner_model is not None else None
        )
        effort_id = getattr(inner_effort, "id", None) or (
            str(inner_effort) if inner_effort is not None else None
        )
        return model_id, effort_id

    if hasattr(model_obj, "model_id") and hasattr(model_obj, "id"):
        return str(model_obj.model_id), str(model_obj.id)
    if hasattr(model_obj, "id"):
        return str(model_obj.id), None
    return str(model_obj), None


def source_to_record(source: Source) -> SourceRecord:
    """Convert webaiprovider Source dataclass to frozen SourceRecord."""
    return SourceRecord(
        id=str(source.id),
        url=str(source.url),
        title=str(source.title or ""),
        snippet=str(source.snippet or ""),
        kind=str(source.kind or "web"),
        cited=bool(source.cited),
    )


def research_to_record(state: ResearchState | None) -> ResearchRecord | None:
    """Convert webaiprovider ResearchState to frozen ResearchRecord."""
    if state is None:
        return None
    status_val = state.status.value if hasattr(state.status, "value") else str(state.status)
    plan = getattr(state, "plan", None)
    steps: tuple[str, ...] = ()
    plan_id: str | None = None
    plan_title: str | None = None
    countdown: int | None = None
    if plan is not None:
        plan_id = getattr(plan, "plan_id", None)
        plan_title = getattr(plan, "title", None)
        raw_steps = getattr(plan, "steps", None) or ()
        steps = tuple(str(step) for step in raw_steps)
        countdown = getattr(plan, "countdown_seconds", None)
    return ResearchRecord(
        status=str(status_val),
        session_id=getattr(state, "session_id", None),
        plan_id=plan_id,
        plan_title=plan_title,
        plan_steps=steps,
        countdown_seconds=countdown,
        conversation_id=getattr(state, "conversation_id", None),
        message_id=getattr(state, "message_id", None),
    )


def artifact_to_record(artifact: Artifact, artifacts_dir: Path) -> ArtifactRecord:
    """Normalize Artifact metadata and offload inline content bytes directly to disk."""
    raw_content = getattr(artifact, "content", None)
    local_path: str | None = None
    size_bytes = getattr(artifact, "size", None)
    has_inline = raw_content is not None

    if raw_content is not None:
        payload = (
            raw_content.encode("utf-8") if isinstance(raw_content, str) else bytes(raw_content)
        )
        size_bytes = len(payload)
        digest = hashlib.sha256(payload).hexdigest()[:12]
        safe_id = sanitize_filename(str(artifact.id), fallback="artifact")
        safe_name = sanitize_filename(str(artifact.name), fallback="artifact.bin")
        dest = artifacts_dir / f"{safe_id}_{digest}_{safe_name}"
        if not dest.exists():
            atomic_write_bytes(dest, payload, mode=0o600)
        local_path = str(dest)

    return ArtifactRecord(
        id=str(artifact.id),
        kind=str(artifact.kind),
        name=str(artifact.name),
        mime_type=str(artifact.mime_type or "application/octet-stream"),
        size_bytes=size_bytes,
        download_url=getattr(artifact, "download_url", None),
        local_path=local_path,
        has_inline_content=has_inline,
        title=getattr(artifact, "title", None),
        width=getattr(artifact, "width", None),
        height=getattr(artifact, "height", None),
    )


def parts_to_records(
    parts: Iterable[Any] | None, *, fallback_text: str = ""
) -> tuple[PartRecord, ...]:
    """Convert webaiprovider ResponseParts into immutable PartRecord tuples."""
    records: list[PartRecord] = []
    if parts is not None:
        for index, part in enumerate(parts):
            kind: PartKind
            meta: dict[str, Any] = {}
            if isinstance(part, ThinkingPart) or getattr(part, "kind", None) == "thinking":
                kind = "thinking"
            elif isinstance(part, ToolPart) or getattr(part, "kind", None) == "tool":
                kind = "tool"
                raw_meta = getattr(part, "metadata", None)
                if isinstance(raw_meta, dict):
                    meta = dict(raw_meta)
                for attr in ("tool", "role", "content_type", "recipient"):
                    val = getattr(part, attr, None)
                    if val is not None and attr not in meta:
                        meta[attr] = val
            elif isinstance(part, TextPart) or getattr(part, "kind", None) == "text":
                kind = "text"
            else:
                kind = "text"
            text = str(getattr(part, "text", None) or getattr(part, "content", "") or "")
            part_id = str(getattr(part, "id", None) or f"{kind}_{index}")
            records.append(PartRecord(id=part_id, kind=kind, text=text, metadata=meta))
    if not records and fallback_text:
        records.append(PartRecord(id="text_0", kind="text", text=fallback_text))
    return tuple(records)


def response_pair_to_records(
    chat_id: str,
    response: Response,
    *,
    start_ordinal: int,
    artifacts_dir: Path,
    now: float | None = None,
) -> list[MessageRecord]:
    """Expand a webaiprovider Response (and optional user prompt Message) into ordered MessageRecords."""
    timestamp = now if now is not None else time.time()
    records: list[MessageRecord] = []
    ordinal = start_ordinal

    prompt_msg = getattr(response, "message", None)
    if prompt_msg is not None:
        prompt_text = str(getattr(prompt_msg, "content", "") or "")
        prompt_id = str(getattr(prompt_msg, "id", None) or f"{chat_id}:u:{ordinal}")
        raw_role = str(getattr(prompt_msg, "role", "user") or "user")
        role: RoleLiteral = (
            raw_role if raw_role in {"user", "assistant", "system", "tool"} else "user"
        )  # type: ignore[assignment]
        prompt_model, prompt_effort = extract_model_and_effort(getattr(prompt_msg, "model", None))
        records.append(
            MessageRecord(
                id=prompt_id,
                chat_id=chat_id,
                ordinal=ordinal,
                role=role,
                text=prompt_text,
                parts=parts_to_records(None, fallback_text=prompt_text),
                model=prompt_model,
                effort=prompt_effort,
                created_at=timestamp,
            )
        )
        ordinal += 1

    text = str(getattr(response, "text", None) or getattr(response, "content", "") or "")
    parts = parts_to_records(getattr(response, "parts", None), fallback_text=text)
    sources = tuple(source_to_record(src) for src in (getattr(response, "sources", None) or ()))
    artifacts = tuple(
        artifact_to_record(art, artifacts_dir)
        for art in (getattr(response, "artifacts", None) or ())
    )
    research = research_to_record(getattr(response, "research", None))
    model_id, effort_id = extract_model_and_effort(getattr(response, "model", None))
    resp_id = str(
        getattr(response, "id", None)
        or getattr(response, "remote_id", None)
        or f"{chat_id}:a:{ordinal}"
    )

    actions: list[str] = ["retry"]
    if research is not None:
        actions.extend(("start_research", "pause_research", "cancel_research", "wait_research"))
    if artifacts:
        actions.append("download")

    records.append(
        MessageRecord(
            id=resp_id,
            chat_id=chat_id,
            ordinal=ordinal,
            role="assistant",
            text=text,
            parts=parts,
            sources=sources,
            artifacts=artifacts,
            research=research,
            model=model_id,
            effort=effort_id,
            actions=tuple(actions),
            created_at=timestamp,
        )
    )
    return records


def message_record_to_row(msg: MessageRecord) -> tuple[Any, ...]:
    """Serialize a MessageRecord into the SQLite messages INSERT tuple."""
    parts_payload = [
        {
            "id": p.id,
            "kind": p.kind,
            "text": p.text,
            **({"metadata": p.metadata} if p.metadata else {}),
        }
        for p in msg.parts
    ]
    sources_payload = [
        {
            "id": s.id,
            "url": s.url,
            "title": s.title,
            "snippet": s.snippet,
            "kind": s.kind,
            "cited": s.cited,
        }
        for s in msg.sources
    ]
    artifacts_payload = [
        {
            "id": a.id,
            "kind": a.kind,
            "name": a.name,
            "mime_type": a.mime_type,
            "size_bytes": a.size_bytes,
            "download_url": a.download_url,
            "local_path": a.local_path,
            "has_inline_content": a.has_inline_content,
            "title": a.title,
            "width": a.width,
            "height": a.height,
        }
        for a in msg.artifacts
    ]
    research_payload = (
        {
            "status": msg.research.status,
            "session_id": msg.research.session_id,
            "plan_id": msg.research.plan_id,
            "plan_title": msg.research.plan_title,
            "plan_steps": list(msg.research.plan_steps),
            "countdown_seconds": msg.research.countdown_seconds,
            "conversation_id": msg.research.conversation_id,
            "message_id": msg.research.message_id,
        }
        if msg.research is not None
        else None
    )
    metrics_payload = (
        {
            "duration_seconds": msg.metrics.duration_seconds,
            "thinking_seconds": msg.metrics.thinking_seconds,
            "token_count": msg.metrics.token_count,
            "tokens_per_second": msg.metrics.tokens_per_second,
            "is_token_estimated": msg.metrics.is_token_estimated,
            "spark": list(msg.metrics.spark),
        }
        if msg.metrics is not None
        else None
    )
    attachments_payload = [
        {
            "id": att.id,
            "name": att.name,
            "local_path": att.local_path,
            "mime_type": att.mime_type,
            "size_bytes": att.size_bytes,
        }
        for att in msg.attachments
    ]
    return (
        msg.id,
        msg.chat_id,
        msg.ordinal,
        msg.role,
        msg.text,
        dumps_json(parts_payload),
        dumps_json(sources_payload),
        dumps_json(artifacts_payload),
        dumps_json(research_payload) if research_payload is not None else None,
        msg.model,
        msg.effort,
        dumps_json(list(msg.actions)),
        msg.created_at,
        dumps_json(metrics_payload) if metrics_payload is not None else None,
        dumps_json(attachments_payload),
    )


def row_to_message_record(row: sqlite3.Row) -> MessageRecord:
    """Hydrate a MessageRecord from a SQLite messages row."""
    raw_parts: Sequence[dict[str, Any]] = loads_json(row["parts_json"], default=[]) or []
    raw_sources: Sequence[dict[str, Any]] = loads_json(row["sources_json"], default=[]) or []
    raw_artifacts: Sequence[dict[str, Any]] = loads_json(row["artifacts_json"], default=[]) or []
    raw_research: dict[str, Any] | None = loads_json(row["research_json"], default=None)
    raw_actions: Sequence[str] = loads_json(row["actions_json"], default=[]) or []
    row_keys = row.keys()
    raw_metrics: dict[str, Any] | None = (
        loads_json(row["metrics_json"], default=None) if "metrics_json" in row_keys else None
    )
    raw_user_att: Sequence[dict[str, Any]] = (
        loads_json(row["user_attachments_json"], default=[])
        if "user_attachments_json" in row_keys
        else []
    ) or []

    parts = tuple(
        PartRecord(
            id=str(item.get("id", f"part_{idx}")),
            kind=(
                "thinking"
                if item.get("kind") == "thinking"
                else "tool"
                if item.get("kind") == "tool"
                else "text"
            ),
            text=str(item.get("text", "")),
            metadata=dict(item.get("metadata") or {})
            if isinstance(item.get("metadata"), dict)
            else {},
        )
        for idx, item in enumerate(raw_parts)
    )
    sources = tuple(
        SourceRecord(
            id=str(item.get("id", "")),
            url=str(item.get("url", "")),
            title=str(item.get("title", "")),
            snippet=str(item.get("snippet", "")),
            kind=str(item.get("kind", "web")),
            cited=bool(item.get("cited", False)),
        )
        for item in raw_sources
    )
    artifacts = tuple(
        ArtifactRecord(
            id=str(item.get("id", "")),
            kind=str(item.get("kind", "file")),
            name=str(item.get("name", "artifact")),
            mime_type=str(item.get("mime_type", "application/octet-stream")),
            size_bytes=item.get("size_bytes"),
            download_url=item.get("download_url"),
            local_path=item.get("local_path"),
            has_inline_content=bool(item.get("has_inline_content", False)),
            title=item.get("title"),
            width=item.get("width"),
            height=item.get("height"),
        )
        for item in raw_artifacts
    )
    research = (
        ResearchRecord(
            status=str(raw_research.get("status", "unknown")),
            session_id=raw_research.get("session_id"),
            plan_id=raw_research.get("plan_id"),
            plan_title=raw_research.get("plan_title"),
            plan_steps=tuple(str(s) for s in (raw_research.get("plan_steps") or ())),
            countdown_seconds=raw_research.get("countdown_seconds"),
            conversation_id=raw_research.get("conversation_id"),
            message_id=raw_research.get("message_id"),
        )
        if raw_research is not None
        else None
    )
    user_attachments = tuple(
        UserAttachmentRecord(
            id=str(item.get("id", "")),
            name=str(item.get("name", "attachment")),
            local_path=item.get("local_path"),
            mime_type=str(item.get("mime_type", "application/octet-stream")),
            size_bytes=item.get("size_bytes"),
        )
        for item in raw_user_att
    )
    metrics = (
        MessageMetrics(
            duration_seconds=float(raw_metrics.get("duration_seconds", 0.0)),
            thinking_seconds=raw_metrics.get("thinking_seconds"),
            token_count=int(raw_metrics.get("token_count", 0)),
            tokens_per_second=float(raw_metrics.get("tokens_per_second", 0.0)),
            is_token_estimated=bool(raw_metrics.get("is_token_estimated", True)),
            spark=tuple(float(v) for v in (raw_metrics.get("spark") or ())),
        )
        if raw_metrics is not None
        else None
    )
    raw_role = str(row["role"])
    role: RoleLiteral = (
        raw_role if raw_role in {"user", "assistant", "system", "tool"} else "assistant"
    )  # type: ignore[assignment]
    return MessageRecord(
        id=str(row["id"]),
        chat_id=str(row["chat_id"]),
        ordinal=int(row["ordinal"]),
        role=role,
        text=str(row["text"]),
        parts=parts,
        sources=sources,
        artifacts=artifacts,
        attachments=user_attachments,
        research=research,
        metrics=metrics,
        model=row["model"],
        effort=row["effort"],
        actions=tuple(str(a) for a in raw_actions),
        created_at=float(row["created_at"]),
    )
