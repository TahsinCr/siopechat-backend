"""Stream part accumulation, token-rate sparkline, and provisional record building."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from ..types import (
    ArtifactRecord,
    MessageMetrics,
    MessageRecord,
    PartKind,
    PartRecord,
    ResearchRecord,
    SourceRecord,
)
from ._normalize import _estimate_tokens_from_counts, extract_model_and_effort


@dataclass(slots=True)
class StreamPartBuffer:
    """Mutable accumulator for a single ordered streaming part (thinking, text, tool)."""

    kind: PartKind
    metadata: dict[str, Any] = field(default_factory=dict)
    chunks: list[str] = field(default_factory=list)
    chars: int = 0
    words: int = 0
    starts_word: bool = False
    ends_word: bool = False

    def append(self, text: str) -> int:
        if not text:
            return 0
        starts_word = not text[0].isspace()
        if not self.chars:
            self.starts_word = starts_word
        self.words += len(text.split()) - int(self.ends_word and starts_word)
        self.ends_word = not text[-1].isspace()
        self.chars += len(text)
        self.chunks.append(text)
        return len(text)

    def replace(self, text: str) -> int:
        previous_chars = self.chars
        self.chunks.clear()
        self.chars = self.words = 0
        self.starts_word = self.ends_word = False
        return max(0, self.append(text) - previous_chars)

    def snapshot(self, part_id: str) -> PartRecord:
        return PartRecord(part_id, self.kind, "".join(self.chunks), self.metadata)


class StreamAccumulator:
    """Tracks streamed parts, thinking/generation timings, sparkline samples, and media."""

    def __init__(
        self,
        chat_id: str,
        ordinal: int,
        fallback_model: Any,
        fallback_effort: str | None,
    ) -> None:
        self.chat_id = chat_id
        self.ordinal = ordinal
        self.fallback_model = fallback_model
        self.fallback_effort = fallback_effort
        self.parts: dict[str, StreamPartBuffer] = {}
        self.sources: list[SourceRecord] = []
        self.artifacts: list[ArtifactRecord] = []
        self.latest_research: ResearchRecord | None = None
        self.stream_start = time.monotonic()
        self.gen_start: float | None = None
        self.thinking_start: float | None = None
        self.thinking_elapsed: float | None = None
        self.last_bucket_t = self.stream_start
        self.bucket_chars = 0
        self.spark_samples: list[float] = []
        self.emitted_generation_end = False

    def mark_gen_start(self) -> None:
        if self.gen_start is None:
            now_t = time.monotonic()
            self.gen_start = now_t
            self.last_bucket_t = now_t

    def upsert_part(
        self,
        part_id: str | None,
        kind: PartKind,
        *,
        delta: str | None = None,
        text: str | None = None,
    ) -> int:
        self.mark_gen_start()
        resolved_id = part_id or str(kind)
        part = self.parts.get(resolved_id)
        if part is None:
            part = self.parts[resolved_id] = StreamPartBuffer(kind)
        part.kind = kind
        return part.replace(text) if text is not None else part.append(delta or "")

    def current_metrics(self) -> MessageMetrics:
        now_t = time.monotonic()
        duration = max(0.05, now_t - self.stream_start)
        gen_elapsed = max(0.1, (now_t - self.gen_start) if self.gen_start is not None else 0.1)
        chars = words = 0
        ends_word = False
        for part in self.parts.values():
            if part.chars:
                chars += part.chars
                words += part.words - int(ends_word and part.starts_word)
                ends_word = part.ends_word
        tok_count = _estimate_tokens_from_counts(chars, words)
        tok_s = tok_count / gen_elapsed if tok_count > 0 else 0.0
        return MessageMetrics(
            duration_seconds=round(duration, 2),
            thinking_seconds=round(self.thinking_elapsed, 2)
            if self.thinking_elapsed is not None
            else None,
            token_count=tok_count,
            tokens_per_second=round(tok_s, 1),
            is_token_estimated=True,
            spark=tuple(self.spark_samples),
        )

    def record_delta_rate(self, delta_chars: int, *, force: bool = False) -> None:
        self.bucket_chars += delta_chars
        now_t = time.monotonic()
        dt = now_t - self.last_bucket_t
        if dt >= 0.15 or (force and self.bucket_chars > 0):
            rate = max(0.0, (self.bucket_chars / 4.0) / max(dt, 0.05))
            self.spark_samples.append(round(rate, 1))
            if len(self.spark_samples) > 16:
                del self.spark_samples[:-16]
            self.last_bucket_t = now_t
            self.bucket_chars = 0

    def ordered_parts(self) -> tuple[PartRecord, ...]:
        return tuple(part.snapshot(pid) for pid, part in self.parts.items())

    def build_provisional_record(self, metrics: MessageMetrics) -> MessageRecord:
        snapshots = self.ordered_parts()
        body_text = "".join(part.text for part in snapshots if part.kind == "text")
        model_id, effort_id = extract_model_and_effort(self.fallback_model)
        actions: list[str] = ["retry"]
        if self.latest_research is not None:
            actions.extend(("start_research", "pause_research", "cancel_research", "wait_research"))
        if self.artifacts:
            actions.append("download")
        return MessageRecord(
            id=f"{self.chat_id}:a:{self.ordinal}",
            chat_id=self.chat_id,
            ordinal=self.ordinal,
            role="assistant",
            text=body_text,
            parts=snapshots,
            sources=tuple(self.sources),
            artifacts=tuple(self.artifacts),
            research=self.latest_research,
            metrics=metrics,
            model=model_id,
            effort=effort_id or self.fallback_effort,
            actions=tuple(actions),
            created_at=time.time(),
        )
