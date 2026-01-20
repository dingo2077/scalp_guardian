from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from .config import AppConfig
from .binance.rest import BinanceFuturesREST
from .market.order_book import OrderBook
from .market.symbol_filters import SymbolFilters
from .notify.telegram import TelegramNotifier
from .state import Position, StopState, WallState

log = logging.getLogger("wall_closer.symbol_worker")


@dataclass
class SymbolRuntime:
    symbol: str
    filters: SymbolFilters
    book: OrderBook
    position: Position | None = None
    wall: WallState = field(default_factory=WallState)
    stop: StopState = field(default_factory=StopState)
    closing: bool = False
    last_stale_alert_ts: float = 0.0
    wall_seen_positive: bool = False
    last_book_resync_ts: float = 0.0
    last_wall_break_alert_ts: float = 0.0


class SymbolWorker:
    def __init__(
        self,
        cfg: AppConfig,
        rest: BinanceFuturesREST,
        tg: TelegramNotifier,
        symbol: str,
        filters: SymbolFilters,
    ) -> None:
        self._cfg = cfg
        self._rest = rest
        self._tg = tg
        self._rt = SymbolRuntime(symbol=symbol, filters=filters, book=OrderBook(symbol=symbol, filters=filters))
        self._q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=5000)
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    @property
    def symbol(self) -> str:
        return self._rt.symbol

    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def status(self) -> dict[str, Any]:
        pos = self._rt.position
        wall_tick = self._rt.wall.tick
        stop_set = bool(self._rt.stop.client_order_id)
        age = (time.time() - self._rt.book.last_event_ts) if self._rt.book.last_event_ts else None
        return {
            "symbol": self.symbol,
            "running": self.is_running(),
            "book_ready": self._rt.book.ready,
            "depth_age_sec": age,
            "has_position": bool(pos and pos.abs_qty != 0),
            "side": pos.side if pos else None,
            "qty": str(pos.abs_qty) if pos else None,
            "wall_tick": wall_tick,
            "wall_q0": self._rt.wall.q0,
            "closing": self._rt.closing,
            "stop_set": stop_set,
        }

    async def start(self) -> None:
        if self._task:
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name=f"SymbolWorker:{self.symbol}")

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
            self._task = None

    async def push_depth_event(self, ev: dict[str, Any]) -> None:
        if self._stop.is_set():
            return
        try:
            self._q.put_nowait(ev)
        except asyncio.QueueFull:
            # If we can't keep up, book becomes unreliable -> force resync by dropping.
            log.warning("Depth queue full for %s; dropping event", self.symbol)

    async def update_position(self, pos: Position | None) -> None:
        """
        Called by orchestrator (from user stream / startup REST).
        """
        prev = self._rt.position
        self._rt.position = pos
        if pos is None:
            # If position got closed by TP/limits/manual: remove our stop immediately.
            await self._cancel_our_stop_if_any()
            # position closed: worker may be stopped by orchestrator; but keep a note for safety
            self._rt.closing = False
            self._rt.wall = WallState()
            self._rt.stop = StopState()
        else:
            self._rt.closing = False
            # With closePosition=true, stop always closes entire position - no qty update needed

    async def _run(self) -> None:
        # Initial snapshot; if fails, we'll retry via periodic resync loop
        await self._resync_snapshot()
        await self._tg.send(f"[{self.symbol}] monitor started")

        resync_task = asyncio.create_task(self._periodic_resync(), name=f"BookResync:{self.symbol}")
        try:
            while not self._stop.is_set():
                # stale depth alert
                await self._maybe_alert_stale_depth()

                try:
                    ev = await asyncio.wait_for(self._q.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue

                # Apply depth event (relaxed mode - no sync check)
                self._rt.book.buffer_or_apply(ev)

                if not self._rt.book.ready:
                    continue
                # Do not use book for wall/trigger until it is stabilized after snapshot.
                if not self._rt.book.stabilized:
                    continue

                # Without position, no need to compute wall/trigger
                if not self._rt.position or self._rt.position.abs_qty == 0:
                    continue

                # Compute / update wall
                updated = self._compute_or_update_wall()
                if updated:
                    wall_price = self._rt.filters.tick_to_price(self._rt.wall.tick or 0)
                    self._rt.wall_seen_positive = False
                    await self._tg.send(
                        f"[{self.symbol}] wall={wall_price} Q0={self._rt.wall.q0:.4f} side={self._rt.position.side}"
                    )
                    if self._cfg.stop_loss.enabled:
                        await self._place_stop_once()

                # Trigger close if needed
                await self._maybe_trigger_close()
        finally:
            resync_task.cancel()
            try:
                await resync_task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

    async def _periodic_resync(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(max(5, int(self._cfg.binance.book_resync_sec)))
            if self._stop.is_set():
                return
            await self._resync_snapshot()

    async def _resync_snapshot(self) -> None:
        try:
            snap = await self._rest.depth_snapshot(self.symbol, limit=self._cfg.binance.depth_snapshot_limit)
            self._rt.book.load_snapshot(snap)
            self._rt.last_book_resync_ts = time.time()
        except Exception:
            log.exception("Snapshot resync failed for %s", self.symbol)
            await self._tg.send(f"[{self.symbol}] snapshot resync failed (see logs)")

    async def _maybe_alert_stale_depth(self) -> None:
        if not self._rt.position:
            return
        now = time.time()
        last = self._rt.book.last_event_ts
        if last and (now - last) > float(self._cfg.strategy.depth_stale_sec):
            # anti-spam: 10s per symbol
            if now - self._rt.last_stale_alert_ts > 10.0:
                self._rt.last_stale_alert_ts = now
                await self._tg.send(f"[{self.symbol}] ALERT: depth stream stale/lost (> {self._cfg.strategy.depth_stale_sec}s)")

    def _compute_or_update_wall(self) -> bool:
        """
        Returns True if wall was set/changed.
        """
        pos = self._rt.position
        if not pos:
            return False

        ba = self._rt.book.best_bid_ask()
        mid = self._rt.book.mid_price()
        if not ba or mid is None:
            return False

        bid_tick, ask_tick = ba
        mid_price = mid
        range_pct = Decimal(str(self._cfg.strategy.wall_range_pct))

        metric = self._cfg.strategy.wall_metric.lower()
        if metric not in ("qty", "notional"):
            metric = "qty"

        if pos.side == "LONG":
            side = "BID"
            lo_price = mid_price * (Decimal(1) - range_pct)
            lo_tick = self._rt.filters.price_to_tick(lo_price)
            hi_tick = bid_tick
        else:
            side = "ASK"
            hi_price = mid_price * (Decimal(1) + range_pct)
            lo_tick = ask_tick
            hi_tick = self._rt.filters.price_to_tick(hi_price)

        best: tuple[int, float, Decimal] | None = None
        candidates: list[tuple[int, float, Decimal]] = []
        for t, q in self._rt.book.iter_side_in_tick_range(side, lo_tick, hi_tick):
            if q <= 0:
                continue
            price = self._rt.filters.tick_to_price(t)
            score = Decimal(str(q)) if metric == "qty" else (price * Decimal(str(q)))
            candidates.append((t, q, score))
            if best is None or score > best[2] or (score == best[2] and self._prefer_tick(side, t, best[0])):
                best = (t, q, score)

        if best is None:
            return False

        t, q, score = best
        # Q0 should match the same definition as Q(t): sum over zone ticks
        zone = int(self._cfg.strategy.wall_zone_ticks)
        base_side = "BID" if pos.side == "LONG" else "ASK"
        q0 = 0.0
        for tt in range(int(t) - zone, int(t) + zone + 1):
            q0 += self._rt.book.qty_at_tick(base_side, tt)
        if self._rt.wall.tick is None:
            self._rt.wall.tick = t
            self._rt.wall.q0 = q0
            self._rt.wall.metric = score
            self._log_top_wall_candidates(side, candidates, metric)
            return True

        # redefine if a larger wall appears
        if self._rt.wall.metric is None or score > self._rt.wall.metric:
            self._rt.wall.tick = t
            self._rt.wall.q0 = q0
            self._rt.wall.metric = score
            self._log_top_wall_candidates(side, candidates, metric)
            return True

        return False

    def _log_top_wall_candidates(self, side: str, candidates: list[tuple[int, float, Decimal]], metric: str) -> None:
        if not candidates:
            return
        top = sorted(candidates, key=lambda x: x[2], reverse=True)[:5]
        parts: list[str] = []
        for t, q, score in top:
            p = self._rt.filters.tick_to_price(t)
            parts.append(f"{p} qty={q:.4f} score={score:.4f}")
        log.info("[%s] top walls (%s/%s): %s", self.symbol, side, metric, " | ".join(parts))

    def _prefer_tick(self, side: str, a: int, b: int) -> bool:
        # tie-breaker: prefer closer to mid (higher bid, lower ask)
        if side == "BID":
            return a > b
        return a < b

    async def _place_stop_once(self) -> None:
        pos = self._rt.position
        if not pos or self._rt.wall.tick is None:
            return
        # As requested: do NOT move/replace stop after it's been placed once.
        if self._rt.stop.client_order_id:
            return

        ticks = int(self._cfg.stop_loss.ticks_behind_wall)
        wall_tick = int(self._rt.wall.tick)

        if pos.side == "LONG":
            stop_tick = wall_tick - ticks
            stop_side = "SELL"
        else:
            stop_tick = wall_tick + ticks
            stop_side = "BUY"

        stop_price = self._rt.filters.tick_to_price(stop_tick)
        stop_price_s = self._rt.filters.format_price(stop_price)
        working_type = self._cfg.stop_loss.working_type

        cid = f"WPCSL_{self.symbol}_{int(time.time())}"[:36]
        try:
            # Use Algo Order API with closePosition=true (closes entire position)
            await self._rest.place_stop_market_close_position(
                symbol=self.symbol,
                side=stop_side,
                stop_price=stop_price_s,
                working_type=working_type,
                client_order_id=cid,
            )
            self._rt.stop.client_order_id = cid
            self._rt.stop.side = stop_side
            self._rt.stop.stop_price = stop_price_s
            self._rt.stop.quantity = "closePosition"
            self._rt.stop.is_algo = True
            await self._tg.send(f"[{self.symbol}] stop placed: {stop_side} stopPrice={stop_price_s} closePosition=true")
        except Exception as e:
            err_str = str(e)
            # -4130: stop/TP already exists in that direction - not an error, just skip
            if "-4130" in err_str:
                log.info("[%s] Stop already exists (closePosition order in direction), skipping", self.symbol)
                self._rt.stop.client_order_id = "EXTERNAL"  # mark as existing
                self._rt.stop.side = stop_side
                self._rt.stop.stop_price = stop_price_s
                self._rt.stop.is_algo = True
            else:
                log.exception("Failed to place stop for %s", self.symbol)
                await self._tg.send(f"[{self.symbol}] ERROR: failed to place stop: {e}")

    async def _cancel_our_stop_if_any(self) -> None:
        if not self._rt.stop.client_order_id:
            return
        try:
            if self._rt.stop.is_algo:
                await self._rest.cancel_algo_order(self.symbol, self._rt.stop.client_order_id)
            else:
                await self._rest.cancel_order_by_client_id(self.symbol, self._rt.stop.client_order_id)
            await self._tg.send(f"[{self.symbol}] stop cancelled")
        except Exception as e:
            # -2011 means "Unknown order sent" (already filled/cancelled); treat as benign
            if "-2011" in str(e):
                log.info("[%s] stop already gone (cancel skip): %s", self.symbol, e)
            else:
                log.exception("Failed to cancel stop for %s", self.symbol)
                await self._tg.send(f"[{self.symbol}] WARNING: failed to cancel stop (see logs)")
        finally:
            self._rt.stop = StopState()


    async def _maybe_trigger_close(self) -> None:
        pos = self._rt.position
        if not pos or self._rt.wall.tick is None:
            return
        if self._rt.closing:
            return
        # If book was recently resynced, avoid false triggers during stabilization.
        if (time.time() - self._rt.last_book_resync_ts) < 1.0:
            return

        zone = int(self._cfg.strategy.wall_zone_ticks)
        side = "BID" if pos.side == "LONG" else "ASK"
        q_now = 0.0
        for t in range(int(self._rt.wall.tick) - zone, int(self._rt.wall.tick) + zone + 1):
            q_now += self._rt.book.qty_at_tick(side, t)
        if q_now > 0.0:
            self._rt.wall_seen_positive = True
        thr = float(self._cfg.strategy.wall_threshold_pct) * float(self._rt.wall.q0)

        # Don't close before we've seen this wall as present at least once in a stabilized book.
        if not self._rt.wall_seen_positive:
            return

        if q_now <= 0.0 or q_now <= thr:
            if not self._cfg.strategy.auto_close_on_wall_break:
                return

            self._rt.closing = True
            wall_price = self._rt.filters.tick_to_price(self._rt.wall.tick)
            await self._tg.send(
                f"[{self.symbol}] TRIGGER close: q_now={q_now:.4f} q0={self._rt.wall.q0:.4f} wall={wall_price}"
            )

            # cancel all orders first (as requested). If it fails, still attempt close.
            try:
                await self._rest.cancel_all_orders(self.symbol)
                self._rt.stop.client_order_id = None
                await self._tg.send(f"[{self.symbol}] cancelled all open orders")
            except Exception:
                log.exception("cancel_all_orders failed for %s", self.symbol)
                await self._tg.send(f"[{self.symbol}] WARNING: cancel_all_orders failed (see logs)")

            close_side = "SELL" if pos.side == "LONG" else "BUY"
            try:
                qty_s = self._rt.filters.format_qty(pos.abs_qty)
                cid = f"WPCC_{self.symbol}_{int(time.time())}"[:36]
                await self._rest.place_market_reduce_close(self.symbol, close_side, qty_s, client_order_id=cid)
                await self._tg.send(f"[{self.symbol}] close sent: MARKET {close_side} qty={qty_s}")
            except Exception:
                log.exception("close market failed for %s", self.symbol)
                await self._tg.send(f"[{self.symbol}] ERROR: close market failed (see logs)")
                self._rt.closing = False

