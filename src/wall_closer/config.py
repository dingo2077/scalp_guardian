from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
import os

import yaml


@dataclass(frozen=True)
class BinanceConfig:
    base_url: str
    ws_base_url: str
    recv_window_ms: int
    depth_stream_suffix: str
    depth_snapshot_limit: int
    book_resync_sec: int


@dataclass(frozen=True)
class StrategyConfig:
    wall_range_pct: float
    wall_threshold_pct: float
    wall_metric: str  # qty | notional
    wall_zone_ticks: int
    auto_close_on_wall_break: bool
    max_active_symbols: int
    depth_stale_sec: float


@dataclass(frozen=True)
class StopLossConfig:
    enabled: bool
    ticks_behind_wall: int
    working_type: str  # CONTRACT_PRICE or MARK_PRICE


@dataclass(frozen=True)
class TelegramConfig:
    enabled: bool
    min_interval_sec: float
    bot_token: str | None
    chat_id: str | None


@dataclass(frozen=True)
class LoggingConfig:
    level: str


@dataclass(frozen=True)
class AppConfig:
    binance: BinanceConfig
    strategy: StrategyConfig
    stop_loss: StopLossConfig
    telegram: TelegramConfig
    logging: LoggingConfig


def _require(d: dict[str, Any], key: str) -> Any:
    if key not in d:
        raise KeyError(f"Missing config key: {key}")
    return d[key]


def load_config(path: str | Path) -> AppConfig:
    path = Path(path)
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}

    b = _require(raw, "binance")
    s = _require(raw, "strategy")
    sl = _require(raw, "stop_loss")
    tg = _require(raw, "telegram")
    lg = _require(raw, "logging")

    tg_token = os.getenv("TELEGRAM_BOT_TOKEN") or tg.get("bot_token")
    tg_chat_id = os.getenv("TELEGRAM_CHAT_ID") or tg.get("chat_id")

    return AppConfig(
        binance=BinanceConfig(
            base_url=str(_require(b, "base_url")),
            ws_base_url=str(_require(b, "ws_base_url")),
            recv_window_ms=int(_require(b, "recv_window_ms")),
            depth_stream_suffix=str(_require(b, "depth_stream_suffix")),
            depth_snapshot_limit=int(_require(b, "depth_snapshot_limit")),
            book_resync_sec=int(_require(b, "book_resync_sec")),
        ),
        strategy=StrategyConfig(
            wall_range_pct=float(_require(s, "wall_range_pct")),
            wall_threshold_pct=float(_require(s, "wall_threshold_pct")),
            wall_metric=str(_require(s, "wall_metric")),
            wall_zone_ticks=int(_require(s, "wall_zone_ticks")),
            auto_close_on_wall_break=bool(_require(s, "auto_close_on_wall_break")),
            max_active_symbols=int(_require(s, "max_active_symbols")),
            depth_stale_sec=float(_require(s, "depth_stale_sec")),
        ),
        stop_loss=StopLossConfig(
            enabled=bool(_require(sl, "enabled")),
            ticks_behind_wall=int(_require(sl, "ticks_behind_wall")),
            working_type=str(_require(sl, "working_type")),
        ),
        telegram=TelegramConfig(
            enabled=bool(_require(tg, "enabled")),
            min_interval_sec=float(_require(tg, "min_interval_sec")),
            bot_token=str(tg_token) if tg_token else None,
            chat_id=str(tg_chat_id) if tg_chat_id else None,
        ),
        logging=LoggingConfig(level=str(_require(lg, "level"))),
    )

