"""Deterministic, source-filtered replay of classified exchange prints.

Unlike the legacy MarketReplay, this path never falls back to candles and never merges venues.
"""
from __future__ import annotations

from dataclasses import replace
from typing import AsyncIterator, Awaitable, Callable

from orderflow_system.data.source_store import SourceTick, SourceTickStore


class SourceTickReplay:
    """Stream one exact source/instrument window without loading the full history into RAM."""

    def __init__(self, store: SourceTickStore, *, batch_size: int = 5000):
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        self.store = store
        self.batch_size = int(batch_size)

    async def iter_ticks(self, source_id: str, instrument: str,
                         start_ms: int, end_ms: int) -> AsyncIterator[SourceTick]:
        stream = self.store.iter_ticks(
            source_id, instrument, start_ms, end_ms, batch_size=self.batch_size
        )
        try:
            async for tick in stream:
                yield replace(tick, replay=True)
        finally:
            await stream.aclose()

    async def run(self, source_id: str, instrument: str, start_ms: int, end_ms: int,
                  on_tick: Callable[[SourceTick], Awaitable[None] | None]) -> int:
        """Replay at analysis speed; callback receives the original source provenance."""
        count = 0
        async for tick in self.iter_ticks(source_id, instrument, start_ms, end_ms):
            result = on_tick(tick)
            if hasattr(result, "__await__"):
                await result
            count += 1
        return count
