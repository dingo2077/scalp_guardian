from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Iterable

from .symbol_filters import SymbolFilters

log = logging.getLogger("wall_closer.order_book")


@dataclass
class WallCandidate:
    tick: int
    qty: float
    score: Decimal  # qty or notional


class OrderBook:
    """
    Local order book built from REST snapshot + WS depthUpdate diff stream.

    Uses price ticks (int) as keys to avoid float rounding issues.
    """

    def __init__(self, symbol: str, filters: SymbolFilters) -> None:
        self.symbol = symbol
        self.filters = filters

        self.bids: dict[int, float] = {}
        self.asks: dict[int, float] = {}

        self._snapshot_last_update_id: int | None = None
        self._ready = False
        self._buffer: list[dict[str, Any]] = []

        self.last_event_ts: float = 0.0
        self.last_snapshot_ts: float = 0.0
        self.stabilized: bool = False

    @property
    def ready(self) -> bool:
        return self._ready

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self._snapshot_last_update_id = None
        self._ready = False
        self._buffer.clear()
        self.last_event_ts = 0.0
        self.last_snapshot_ts = 0.0
        self.stabilized = False

    def load_snapshot(self, snapshot: dict[str, Any]) -> None:
        # snapshot fields: lastUpdateId, bids [[price, qty], ...], asks ...
        self.reset()
        last_id = int(snapshot["lastUpdateId"])
        self._snapshot_last_update_id = last_id
        for p, q in snapshot.get("bids", []):
            tick = self.filters.price_to_tick(Decimal(str(p)))
            qty = float(q)
            if qty > 0:
                self.bids[tick] = qty
        for p, q in snapshot.get("asks", []):
            tick = self.filters.price_to_tick(Decimal(str(p)))
            qty = float(q)
            if qty > 0:
                self.asks[tick] = qty

        self.last_snapshot_ts = time.time()
        self.last_event_ts = self.last_snapshot_ts
        self._ready = True
        self.stabilized = True  # snapshot is good enough to start

        # apply buffered events (if any) after snapshot
        if self._buffer:
            buffered = sorted(self._buffer, key=lambda e: int(e.get("u", 0)))
            self._buffer.clear()
            for ev in buffered:
                self._apply_update_relaxed(ev)

    def buffer_or_apply(self, event: dict[str, Any]) -> bool:
        """
        Returns True always (relaxed mode - we don't trigger resync from here).
        """
        self.last_event_ts = time.time()
        if not self._ready:
            self._buffer.append(event)
            return True
        self._apply_update_relaxed(event)
        return True

    def _apply_update_relaxed(self, event: dict[str, Any]) -> None:
        """
        Apply Binance depthUpdate in relaxed mode.
        Just apply whatever we get - for scalping wall detection this is good enough.
        """
        if self._snapshot_last_update_id is None:
            return

        final_update_id = int(event.get("u", -1))

        # if update is older than snapshot, ignore
        if final_update_id <= self._snapshot_last_update_id:
            return

        # Apply bids and asks updates
        for p, q in event.get("b", []):
            tick = self.filters.price_to_tick(Decimal(str(p)))
            qty = float(q)
            if qty == 0.0:
                self.bids.pop(tick, None)
            else:
                self.bids[tick] = qty
        for p, q in event.get("a", []):
            tick = self.filters.price_to_tick(Decimal(str(p)))
            qty = float(q)
            if qty == 0.0:
                self.asks.pop(tick, None)
            else:
                self.asks[tick] = qty

        self._snapshot_last_update_id = final_update_id

    def best_bid_ask(self) -> tuple[int, int] | None:
        if not self.bids or not self.asks:
            return None
        return max(self.bids.keys()), min(self.asks.keys())

    def mid_price(self) -> Decimal | None:
        ba = self.best_bid_ask()
        if not ba:
            return None
        bid_tick, ask_tick = ba
        bid = self.filters.tick_to_price(bid_tick)
        ask = self.filters.tick_to_price(ask_tick)
        return (bid + ask) / Decimal(2)

    def qty_at_tick(self, side: str, tick: int) -> float:
        if side == "BID":
            return float(self.bids.get(tick, 0.0))
        return float(self.asks.get(tick, 0.0))

    def iter_side_in_tick_range(self, side: str, lo_tick: int, hi_tick: int) -> Iterable[tuple[int, float]]:
        levels = self.bids if side == "BID" else self.asks
        for t, q in levels.items():
            if lo_tick <= t <= hi_tick:
                yield t, q
