from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


@dataclass
class Position:
    symbol: str
    amt: Decimal  # >0 long, <0 short
    entry_price: Decimal

    @property
    def side(self) -> str:
        return "LONG" if self.amt > 0 else "SHORT"

    @property
    def abs_qty(self) -> Decimal:
        return abs(self.amt)


@dataclass
class WallState:
    tick: int | None = None
    q0: float = 0.0
    metric: Decimal | None = None  # used for comparing re-definitions


@dataclass
class StopState:
    client_order_id: str | None = None
    side: str | None = None  # BUY or SELL
    stop_price: str | None = None
    quantity: str | None = None
    is_algo: bool = False  # True if placed via Algo Order API

