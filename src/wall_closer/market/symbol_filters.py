from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from typing import Any


@dataclass(frozen=True)
class SymbolFilters:
    symbol: str
    tick_size: Decimal
    step_size: Decimal

    def price_to_tick(self, price: Decimal) -> int:
        return int((price / self.tick_size).to_integral_value(rounding=ROUND_DOWN))

    def tick_to_price(self, tick: int) -> Decimal:
        return self.tick_size * Decimal(tick)

    def quantize_price(self, price: Decimal) -> Decimal:
        # round to valid tick (down for safety; stop price for long should not be above intended)
        return (price / self.tick_size).to_integral_value(rounding=ROUND_DOWN) * self.tick_size

    def quantize_qty(self, qty: Decimal) -> Decimal:
        return (qty / self.step_size).to_integral_value(rounding=ROUND_DOWN) * self.step_size

    def format_price(self, price: Decimal) -> str:
        p = self.quantize_price(price)
        return format(p.normalize(), "f")

    def format_qty(self, qty: Decimal) -> str:
        q = self.quantize_qty(qty)
        # Binance accepts plain decimal strings
        return format(q.normalize(), "f")


def parse_symbol_filters(exchange_info: dict[str, Any]) -> dict[str, SymbolFilters]:
    out: dict[str, SymbolFilters] = {}
    for s in exchange_info.get("symbols", []):
        symbol = s.get("symbol")
        if not symbol:
            continue
        tick_size = None
        step_size = None
        for f in s.get("filters", []):
            if f.get("filterType") == "PRICE_FILTER":
                tick_size = Decimal(str(f.get("tickSize")))
            if f.get("filterType") == "LOT_SIZE":
                step_size = Decimal(str(f.get("stepSize")))
        if tick_size and step_size:
            out[symbol] = SymbolFilters(symbol=symbol, tick_size=tick_size, step_size=step_size)
    return out

