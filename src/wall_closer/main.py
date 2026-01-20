from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
from pathlib import Path
from decimal import Decimal
from typing import Any

try:
    from dotenv import load_dotenv  # type: ignore

    # Support both ".env" and "env" (some editors block direct creation of .env).
    load_dotenv(dotenv_path=os.getenv("DOTENV_PATH", ".env"), override=False)
    load_dotenv(dotenv_path="env", override=False)
except Exception:
    # .env is optional; env vars can be provided by the shell/system.
    pass

try:
    import uvloop  # type: ignore

    uvloop.install()
except Exception:
    pass

from .binance.rest import BinanceCredentials, BinanceFuturesREST
from .binance.ws import MarketStreamsWS, UserStreamWS
from .config import AppConfig, load_config
from .logging_setup import setup_logging
from .market.symbol_filters import parse_symbol_filters
from .notify.telegram import TelegramNotifier
from .state import Position
from .symbol_worker import SymbolWorker

log = logging.getLogger("wall_closer.main")


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--config", required=True)
    return p.parse_args()


def _pos_from_position_risk(item: dict[str, Any]) -> Position | None:
    symbol = str(item.get("symbol", ""))
    amt = Decimal(str(item.get("positionAmt", "0")))
    if amt == 0:
        return None
    entry = Decimal(str(item.get("entryPrice", "0")))
    return Position(symbol=symbol, amt=amt, entry_price=entry)


def _pos_from_account_update(p: dict[str, Any]) -> Position | None:
    symbol = str(p.get("s", ""))
    amt = Decimal(str(p.get("pa", "0")))
    if amt == 0:
        return None
    entry = Decimal(str(p.get("ep", "0")))
    return Position(symbol=symbol, amt=amt, entry_price=entry)


class Orchestrator:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.positions: dict[str, Position] = {}
        self.workers: dict[str, SymbolWorker] = {}
        self.filters_by_symbol: dict[str, Any] = {}

        self._market_ws: MarketStreamsWS | None = None
        self._user_ws: UserStreamWS | None = None
        self._listen_key: str | None = None
        self._stop = asyncio.Event()

    async def run(self) -> None:
        creds = BinanceCredentials.from_env()

        async with BinanceFuturesREST(self.cfg.binance.base_url, creds, self.cfg.binance.recv_window_ms) as rest:
            async with TelegramNotifier(
                enabled=self.cfg.telegram.enabled,
                bot_token=self.cfg.telegram.bot_token,
                chat_id=self.cfg.telegram.chat_id,
                min_interval_sec=self.cfg.telegram.min_interval_sec,
            ) as tg:
                # Exchange info -> tick/step sizes
                exch = await rest.exchange_info()
                self.filters_by_symbol = parse_symbol_filters(exch)
                log.info("Loaded filters for %d symbols", len(self.filters_by_symbol))

                # Start market WS (subscribe/unsubscribe will be used dynamically)
                async with MarketStreamsWS(self.cfg.binance.ws_base_url) as mws:
                    self._market_ws = mws
                    await mws.start(self._on_market_message)

                    # Create user listen key + start user WS
                    self._listen_key = await rest.create_listen_key()
                    async with UserStreamWS(self.cfg.binance.ws_base_url, self._listen_key) as uws:
                        self._user_ws = uws
                        await uws.start(lambda msg: self._on_user_message(msg, rest, tg))

                        keepalive_task = asyncio.create_task(
                            self._listen_key_keepalive(rest, tg), name="ListenKeyKeepalive"
                        )
                        heartbeat_task = asyncio.create_task(self._heartbeat(), name="Heartbeat")

                        # Startup recovery from REST
                        n = await self._bootstrap_from_rest(rest, tg)
                        log.info("Startup positions found: %d", n)

                        await tg.send("wall_price_closer started")
                        await self._stop.wait()

                        keepalive_task.cancel()
                        try:
                            await keepalive_task
                        except asyncio.CancelledError:
                            pass
                        except Exception:
                            pass

                        heartbeat_task.cancel()
                        try:
                            await heartbeat_task
                        except asyncio.CancelledError:
                            pass
                        except Exception:
                            pass

    def request_stop(self) -> None:
        self._stop.set()

    async def _bootstrap_from_rest(self, rest: BinanceFuturesREST, tg: TelegramNotifier) -> int:
        items = await rest.position_risk()
        n = 0
        for it in items:
            pos = _pos_from_position_risk(it)
            if not pos:
                continue
            await self._on_position_update(pos, rest, tg)
            n += 1
        return n

    async def _listen_key_keepalive(self, rest: BinanceFuturesREST, tg: TelegramNotifier) -> None:
        assert self._listen_key
        while not self._stop.is_set():
            await asyncio.sleep(25 * 60)  # 25 min
            try:
                await rest.keepalive_listen_key(self._listen_key)
            except Exception:
                log.exception("listenKey keepalive failed")
                await tg.send("WARNING: listenKey keepalive failed (see logs)")

    async def _on_user_message(self, msg: dict[str, Any], rest: BinanceFuturesREST, tg: TelegramNotifier) -> None:
        et = msg.get("e")
        if et == "ACCOUNT_UPDATE":
            acc = msg.get("a", {})
            for p in acc.get("P", []):
                pos = _pos_from_account_update(p)
                sym = str(p.get("s", ""))
                if pos is None:
                    # position closed
                    if sym in self.positions:
                        await self._on_position_closed(sym, rest, tg)
                else:
                    await self._on_position_update(pos, rest, tg)
        elif et == "ORDER_TRADE_UPDATE":
            # optional: can be used for extra notifications
            o = msg.get("o", {})
            sym = o.get("s")
            status = o.get("X")
            typ = o.get("o")
            if sym and status in ("FILLED", "CANCELED", "REJECTED", "EXPIRED"):
                await tg.send(f"[{sym}] order update: type={typ} status={status}")
        else:
            return

    async def _on_market_message(self, msg: dict[str, Any]) -> None:
        # depthUpdate event includes: e='depthUpdate', s=symbol
        if msg.get("e") != "depthUpdate":
            return
        sym = str(msg.get("s", ""))
        w = self.workers.get(sym)
        if w:
            await w.push_depth_event(msg)

    async def _on_position_update(self, pos: Position, rest: BinanceFuturesREST, tg: TelegramNotifier) -> None:
        sym = pos.symbol
        prev = self.positions.get(sym)
        self.positions[sym] = pos
        log.info("[%s] position update: side=%s qty=%s entry=%s", sym, pos.side, pos.abs_qty, pos.entry_price)

        if sym not in self.filters_by_symbol:
            await tg.send(f"[{sym}] ERROR: symbol filters not found in exchangeInfo")
            return

        if sym not in self.workers:
            if len(self.workers) >= int(self.cfg.strategy.max_active_symbols):
                await tg.send(f"[{sym}] WARNING: max_active_symbols reached; not starting monitor")
                return
            filters = self.filters_by_symbol[sym]
            worker = SymbolWorker(self.cfg, rest, tg, sym, filters)
            self.workers[sym] = worker
            await worker.update_position(pos)
            await worker.start()

            assert self._market_ws
            stream = f"{sym.lower()}{self.cfg.binance.depth_stream_suffix}"
            await self._market_ws.subscribe(stream)
            await tg.send(f"[{sym}] position opened: {pos.side} qty={pos.abs_qty} entry={pos.entry_price}")
        else:
            # update existing worker position size/entry
            await self.workers[sym].update_position(pos)
            if prev and prev.amt != pos.amt:
                await tg.send(f"[{sym}] position updated: qty={pos.abs_qty} entry={pos.entry_price}")

    async def _on_position_closed(self, sym: str, rest: BinanceFuturesREST, tg: TelegramNotifier) -> None:
        self.positions.pop(sym, None)
        w = self.workers.pop(sym, None)
        if w:
            await w.update_position(None)
            await w.stop()
        if self._market_ws:
            stream = f"{sym.lower()}{self.cfg.binance.depth_stream_suffix}"
            await self._market_ws.unsubscribe(stream)
        log.info("[%s] position closed", sym)
        await tg.send(f"[{sym}] position closed")

    async def _heartbeat(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(600)  # 10 minutes
            try:
                symbols = sorted(self.positions.keys())
                log.info("HEARTBEAT: positions=%d workers=%d symbols=%s", len(self.positions), len(self.workers), symbols)
                for sym, w in sorted(self.workers.items()):
                    st = w.status()
                    log.info(
                        "HEARTBEAT [%s] has_pos=%s side=%s qty=%s wall_tick=%s q0=%.4f stop=%s closing=%s depth_age=%s ready=%s",
                        sym,
                        st["has_position"],
                        st["side"],
                        st["qty"],
                        st["wall_tick"],
                        float(st["wall_q0"]),
                        st["stop_set"],
                        st["closing"],
                        st["depth_age_sec"],
                        st["book_ready"],
                    )
            except Exception:
                log.exception("Heartbeat error")


async def _main_async() -> None:
    args = _parse_args()
    cfg = load_config(args.config)
    log_dir = Path(args.config).resolve().parent / "logs"
    setup_logging(cfg.logging.level, log_dir=log_dir)
    log.info("auto_close_on_wall_break=%s", cfg.strategy.auto_close_on_wall_break)
    orch = Orchestrator(cfg)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, orch.request_stop)

    await orch.run()


def main() -> None:
    try:
        asyncio.run(_main_async())
    except KeyboardInterrupt:
        return
    except asyncio.CancelledError:
        # Can happen during shutdown/cancellation; treat as a clean exit.
        return


if __name__ == "__main__":
    main()

