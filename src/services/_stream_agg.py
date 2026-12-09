"""Stream part accumulation, token-rate sparkline, and provisional record building."""

from __future__ import annotations

import time
from collections import deque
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
from ._normalize import _count_cjk_chars, _estimate_tokens_from_counts, extract_model_and_effort


@dataclass(slots=True)
class StreamPartBuffer:
    """Mutable accumulator for a single ordered streaming part (thinking, text, tool)."""

    kind: PartKind
    metadata: dict[str, Any] = field(default_factory=dict)
    chunks: list[str] = field(default_factory=list)
    chars: int = 0
    words: int = 0
    cjk_chars: int = 0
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
        self.cjk_chars += _count_cjk_chars(text)
        self.chunks.append(text)
        return len(text)

    def replace(self, text: str) -> int:
        previous_chars = self.chars
        self.chunks.clear()
        self.chars = self.words = self.cjk_chars = 0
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
        self.gen_end_t: float | None = None
        self.first_token_t: float | None = None
        self.first_chunk_tokens: int = 0
        self.last_token_t: float | None = None
        self.thinking_start: float | None = None
        self.thinking_elapsed: float | None = None
        self.last_bucket_t = self.stream_start
        self.bucket_chars = 0
        self.bucket_tokens = 0
        self.prev_total_tokens = 0
        self._rate_window: deque[tuple[float, int]] = deque()
        self._spark_ema: float | None = None
        self._live_tok_ema: float | None = None
        self.spark_samples: list[float] = []
        self.emitted_generation_end = False

    def mark_gen_start(self, now_t: float | None = None) -> None:
        if self.gen_start is None:
            ts = time.monotonic() if now_t is None else now_t
            self.gen_start = ts
            self.last_bucket_t = ts

    def mark_gen_end(self, now_t: float | None = None) -> None:
        if self.gen_end_t is None:
            self.gen_end_t = time.monotonic() if now_t is None else now_t

    def upsert_part(
        self,
        part_id: str | None,
        kind: PartKind,
        *,
        delta: str | None = None,
        text: str | None = None,
    ) -> int:
        resolved_id = part_id or str(kind)
        part = self.parts.get(resolved_id)
        if part is None:
            part = self.parts[resolved_id] = StreamPartBuffer(kind)
        part.kind = kind
        added = part.replace(text) if text is not None else part.append(delta or "")
        if part.chars > 0:
            self.mark_gen_start()
        return added

    def current_token_count(self) -> int:
        chars = words = cjk_chars = 0
        ends_word = False
        for part in self.parts.values():
            if part.chars:
                chars += part.chars
                words += part.words - int(ends_word and part.starts_word)
                cjk_chars += part.cjk_chars
                ends_word = part.ends_word
        return _estimate_tokens_from_counts(chars, words, cjk_chars)

    def _compute_avg_tok_s(self, total_tokens: int, now_t: float, *, final: bool = False) -> float:
        if total_tokens <= 0:
            return 0.0
        end_t = self.gen_end_t if (final and self.gen_end_t is not None) else now_t
        if self.first_token_t is not None:
            post_first = total_tokens - self.first_chunk_tokens
            span = end_t - self.first_token_t
            if post_first > 0 and span >= 0.25:
                return post_first / span
        elapsed = max(0.35, end_t - self.stream_start)
        if self.thinking_elapsed is not None and elapsed - self.thinking_elapsed >= 0.35:
            elapsed -= self.thinking_elapsed
        return total_tokens / max(0.35, elapsed)

    def _compute_live_tok_s(self, total_tokens: int, now_t: float) -> float:
        avg_rate = self._compute_avg_tok_s(total_tokens, now_t, final=False)
        cutoff = now_t - 2.5
        while len(self._rate_window) > 2 and self._rate_window[0][0] < cutoff:
            self._rate_window.popleft()
        live_rate = avg_rate
        if len(self._rate_window) >= 2:
            oldest_t, _oldest_tok = self._rate_window[0]
            w_span = self._rate_window[-1][0] - oldest_t
            if w_span >= 0.4:
                w_tokens = sum(tok for _, tok in list(self._rate_window)[1:])
                if w_tokens > 0:
                    window_rate = w_tokens / w_span
                    live_rate = 0.65 * window_rate + 0.35 * avg_rate
        if live_rate <= 0:
            return 0.0
        self._live_tok_ema = (
            live_rate
            if self._live_tok_ema is None
            else (0.5 * live_rate + 0.5 * self._live_tok_ema)
        )
        return self._live_tok_ema

    def current_metrics(self, *, final: bool = False) -> MessageMetrics:
        now_t = time.monotonic()
        end_t = self.gen_end_t if (final and self.gen_end_t is not None) else now_t
        duration = max(0.05, end_t - self.stream_start)
        tok_count = self.current_token_count()
        tok_s = (
            self._compute_avg_tok_s(tok_count, now_t, final=True)
            if final
            else self._compute_live_tok_s(tok_count, now_t)
        )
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

    def compute_final_metrics(self, final_tokens: int) -> MessageMetrics:
        """Finalize metrics using frozen generation bounds without post-stream wait skew."""
        end_t = self.gen_end_t if self.gen_end_t is not None else time.monotonic()
        duration = max(0.05, end_t - self.stream_start)
        tok_s = self._compute_avg_tok_s(final_tokens, end_t, final=True)
        return MessageMetrics(
            duration_seconds=round(duration, 2),
            thinking_seconds=round(self.thinking_elapsed, 2)
            if self.thinking_elapsed is not None
            else None,
            token_count=final_tokens,
            tokens_per_second=round(tok_s, 1),
            is_token_estimated=True,
            spark=tuple(self.spark_samples),
        )

    def record_delta_rate(self, delta_chars: int = 0, *, force: bool = False) -> None:
        now_t = time.monotonic()
        total_tokens = self.current_token_count()
        delta_tokens = max(0, total_tokens - self.prev_total_tokens)
        self.prev_total_tokens = total_tokens

        if delta_tokens > 0:
            self.mark_gen_start(now_t)
            if self.first_token_t is None:
                self.first_token_t = now_t
                self.first_chunk_tokens = delta_tokens
            self.last_token_t = now_t
            self._rate_window.append((now_t, delta_tokens))
            if len(self._rate_window) > 64:
                self._rate_window.popleft()

        self.bucket_chars += delta_chars
        self.bucket_tokens += delta_tokens
        dt = now_t - self.last_bucket_t
        should_emit = (dt >= 0.35 and self.bucket_tokens > 0) or (
            force and self.bucket_tokens >= 4 and dt >= 0.15
        )
        if should_emit:
            rate = max(0.0, self.bucket_tokens / max(dt, 0.1))
            smoothed = rate if self._spark_ema is None else (0.65 * rate + 0.35 * self._spark_ema)
            self._spark_ema = smoothed
            self.spark_samples.append(round(smoothed, 1))
            if len(self.spark_samples) > 32:
                del self.spark_samples[:-32]
            self.last_bucket_t = now_t
            self.bucket_chars = 0
            self.bucket_tokens = 0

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
