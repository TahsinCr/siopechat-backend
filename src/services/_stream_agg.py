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
    """Tracks streamed parts, multi-phase thinking/text timings, sparkline samples, and media."""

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
        self.gen_end_t: float | None = None
        self.thinking_seconds_total: float = 0.0
        self._thinking_active_since: float | None = None
        self.text_active_elapsed: float = 0.0
        self._text_phase_last_t: float | None = None
        self._text_resume_tokens: int = 0
        self._text_tokens_prev: int = 0
        self._rate_window: deque[tuple[float, int]] = deque()
        self._bucket_active_start: float = 0.0
        self._bucket_tokens: int = 0
        self._spark_ema: float | None = None
        self._live_tok_ema: float | None = None
        self.spark_samples: list[float] = []
        self.emitted_generation_end = False

    def begin_thinking(self, now_t: float | None = None) -> None:
        ts = time.monotonic() if now_t is None else now_t
        self.pause_text(ts)
        if self._thinking_active_since is None:
            self._thinking_active_since = ts

    def end_thinking(self, now_t: float | None = None) -> None:
        if self._thinking_active_since is not None:
            ts = time.monotonic() if now_t is None else now_t
            self.thinking_seconds_total += max(0.0, ts - self._thinking_active_since)
            self._thinking_active_since = None

    def pause_text(self, now_t: float | None = None) -> None:
        del now_t
        if self._text_phase_last_t is not None:
            self._text_phase_last_t = None
            self._bucket_active_start = self.text_active_elapsed
            self._bucket_tokens = 0

    def current_thinking_seconds(self, now_t: float | None = None) -> float | None:
        if self._thinking_active_since is None and self.thinking_seconds_total <= 0.0:
            return None
        total = self.thinking_seconds_total
        if self._thinking_active_since is not None:
            ts = time.monotonic() if now_t is None else now_t
            total += max(0.0, ts - self._thinking_active_since)
        return total

    def mark_gen_end(self, now_t: float | None = None) -> None:
        ts = time.monotonic() if now_t is None else now_t
        if self.gen_end_t is None:
            self.gen_end_t = ts
        self.end_thinking(ts)
        if self._text_phase_last_t is not None:
            self.text_active_elapsed += max(0.0, ts - self._text_phase_last_t)
            self._text_phase_last_t = None
        if self._bucket_tokens > 0:
            self.record_text_progress(force=True, now_t=ts)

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
        return part.replace(text) if text is not None else part.append(delta or "")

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

    def current_text_token_count(self) -> int:
        chars = words = cjk_chars = 0
        ends_word = False
        for part in self.parts.values():
            if part.kind == "text" and part.chars:
                chars += part.chars
                words += part.words - int(ends_word and part.starts_word)
                cjk_chars += part.cjk_chars
                ends_word = part.ends_word
        return _estimate_tokens_from_counts(chars, words, cjk_chars)

    def _compute_avg_tok_s(self, text_tokens: int, now_t: float, *, final: bool = False) -> float:
        if text_tokens <= 0:
            return 0.0
        active = self.text_active_elapsed
        if not final and self._text_phase_last_t is not None:
            active += max(0.0, now_t - self._text_phase_last_t)
        measured_tokens = max(0, text_tokens - self._text_resume_tokens)
        if measured_tokens > 0 and active >= 0.25:
            return measured_tokens / active
        end_t = self.gen_end_t if (final and self.gen_end_t is not None) else now_t
        think_s = self.current_thinking_seconds(end_t) or 0.0
        elapsed = max(0.35, (end_t - self.stream_start) - think_s)
        return text_tokens / elapsed

    def _compute_live_tok_s(self, text_tokens: int, now_t: float) -> float:
        if text_tokens <= 0:
            return 0.0
        avg_rate = self._compute_avg_tok_s(text_tokens, now_t, final=False)
        cutoff = self.text_active_elapsed - 2.5
        while len(self._rate_window) > 2 and self._rate_window[0][0] < cutoff:
            self._rate_window.popleft()
        live_rate = avg_rate
        if len(self._rate_window) >= 2:
            oldest_t, _ = self._rate_window[0]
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
        total_tok = self.current_token_count()
        text_tok = self.current_text_token_count()
        tok_s = (
            self._compute_avg_tok_s(text_tok, now_t, final=True)
            if final
            else self._compute_live_tok_s(text_tok, now_t)
        )
        think_s = self.current_thinking_seconds(end_t)
        return MessageMetrics(
            duration_seconds=round(duration, 2),
            thinking_seconds=round(think_s, 2) if think_s is not None else None,
            token_count=total_tok,
            tokens_per_second=round(tok_s, 1),
            is_token_estimated=True,
            spark=tuple(self.spark_samples),
        )

    def compute_final_metrics(
        self, final_total_tokens: int, *, text_tokens: int | None = None
    ) -> MessageMetrics:
        """Finalize metrics using active text generation bounds without wait/thinking skew."""
        end_t = self.gen_end_t if self.gen_end_t is not None else time.monotonic()
        duration = max(0.05, end_t - self.stream_start)
        resolved_text_tok = self.current_text_token_count() if text_tokens is None else text_tokens
        tok_s = self._compute_avg_tok_s(resolved_text_tok, end_t, final=True)
        think_s = self.current_thinking_seconds(end_t)
        return MessageMetrics(
            duration_seconds=round(duration, 2),
            thinking_seconds=round(think_s, 2) if think_s is not None else None,
            token_count=final_total_tokens,
            tokens_per_second=round(tok_s, 1),
            is_token_estimated=True,
            spark=tuple(self.spark_samples),
        )

    def record_text_progress(self, *, force: bool = False, now_t: float | None = None) -> None:
        ts = time.monotonic() if now_t is None else now_t
        self.end_thinking(ts)
        text_tokens = self.current_text_token_count()
        delta_tokens = max(0, text_tokens - self._text_tokens_prev)
        self._text_tokens_prev = text_tokens

        if delta_tokens > 0:
            if self._text_phase_last_t is None:
                # Anchor resume boundary without counting prior thinking/tool gap
                self._text_phase_last_t = ts
                self._text_resume_tokens += delta_tokens
                self._bucket_active_start = self.text_active_elapsed
            else:
                self.text_active_elapsed += max(0.0, ts - self._text_phase_last_t)
                self._text_phase_last_t = ts
                self._bucket_tokens += delta_tokens
            self._rate_window.append((self.text_active_elapsed, delta_tokens))
            if len(self._rate_window) > 64:
                self._rate_window.popleft()

        dt = self.text_active_elapsed - self._bucket_active_start
        should_emit = (dt >= 0.35 and self._bucket_tokens > 0) or (
            force and self._bucket_tokens >= 4 and dt >= 0.15
        )
        if should_emit:
            rate = max(0.0, self._bucket_tokens / max(dt, 0.1))
            smoothed = rate if self._spark_ema is None else (0.65 * rate + 0.35 * self._spark_ema)
            self._spark_ema = smoothed
            self.spark_samples.append(round(smoothed, 1))
            if len(self.spark_samples) > 32:
                del self.spark_samples[:-32]
            self._bucket_active_start = self.text_active_elapsed
            self._bucket_tokens = 0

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
