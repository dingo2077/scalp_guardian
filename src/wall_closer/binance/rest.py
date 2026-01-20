from __future__ import annotations

import hashlib
import hmac
import logging
import os
import time
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import urlencode

import aiohttp
import orjson

log = logging.getLogger("wall_closer.binance.rest")


class BinanceAuthError(RuntimeError):
    pass


def _utc_ms() -> int:
    return int(time.time() * 1000)


def _sign(secret: str, query_string: str) -> str:
    return hmac.new(secret.encode("utf-8"), query_string.encode("utf-8"), hashlib.sha256).hexdigest()


@dataclass(frozen=True)
class BinanceCredentials:
    api_key: str
    api_secret: str

    @classmethod
    def from_env(cls) -> "BinanceCredentials":
        k = os.getenv("BINANCE_API_KEY")
        s = os.getenv("BINANCE_API_SECRET")
        if not k or not s:
            raise BinanceAuthError("Missing BINANCE_API_KEY / BINANCE_API_SECRET env vars")
        return cls(api_key=k, api_secret=s)


class BinanceFuturesREST:
    def __init__(self, base_url: str, creds: BinanceCredentials, recv_window_ms: int = 5000) -> None:
        self._base = base_url.rstrip("/")
        self._creds = creds
        self._recv_window_ms = recv_window_ms
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> "BinanceFuturesREST":
        self._session = aiohttp.ClientSession(json_serialize=lambda o: orjson.dumps(o).decode("utf-8"))
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._session:
            await self._session.close()

    @property
    def session(self) -> aiohttp.ClientSession:
        if not self._session:
            raise RuntimeError("REST session not initialized; use async context manager")
        return self._session

    def _headers(self) -> Mapping[str, str]:
        return {"X-MBX-APIKEY": self._creds.api_key}

    async def _public_get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = f"{self._base}{path}"
        async with self.session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            text = await resp.text()
            if resp.status >= 400:
                raise RuntimeError(f"HTTP {resp.status} GET {path}: {text}")
            return orjson.loads(text) if text else None

    async def _signed(self, method: str, path: str, params: dict[str, Any] | None = None) -> Any:
        params = dict(params or {})
        params["timestamp"] = _utc_ms()
        params["recvWindow"] = self._recv_window_ms
        qs = urlencode(params, doseq=True)
        sig = _sign(self._creds.api_secret, qs)
        url = f"{self._base}{path}?{qs}&signature={sig}"
        async with self.session.request(
            method,
            url,
            headers=self._headers(),
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            text = await resp.text()
            if resp.status >= 400:
                raise RuntimeError(f"HTTP {resp.status} {method} {path}: {text}")
            return orjson.loads(text) if text else None

    # --- endpoints ---
    async def exchange_info(self) -> Any:
        return await self._public_get("/fapi/v1/exchangeInfo")

    async def depth_snapshot(self, symbol: str, limit: int = 1000) -> Any:
        return await self._public_get("/fapi/v1/depth", {"symbol": symbol, "limit": limit})

    async def position_risk(self) -> Any:
        # returns list; each item includes positionAmt, entryPrice, symbol, etc.
        return await self._signed("GET", "/fapi/v2/positionRisk")

    async def open_orders(self, symbol: str) -> Any:
        return await self._signed("GET", "/fapi/v1/openOrders", {"symbol": symbol})

    async def cancel_all_orders(self, symbol: str) -> Any:
        return await self._signed("DELETE", "/fapi/v1/allOpenOrders", {"symbol": symbol})

    async def create_listen_key(self) -> str:
        url = f"{self._base}/fapi/v1/listenKey"
        async with self.session.post(url, headers=self._headers(), timeout=aiohttp.ClientTimeout(total=10)) as resp:
            text = await resp.text()
            if resp.status >= 400:
                raise RuntimeError(f"HTTP {resp.status} POST /fapi/v1/listenKey: {text}")
            data = orjson.loads(text)
            return str(data["listenKey"])

    async def keepalive_listen_key(self, listen_key: str) -> Any:
        url = f"{self._base}/fapi/v1/listenKey"
        async with self.session.put(
            url,
            headers=self._headers(),
            data={"listenKey": listen_key},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            text = await resp.text()
            if resp.status >= 400:
                raise RuntimeError(f"HTTP {resp.status} PUT /fapi/v1/listenKey: {text}")
            return orjson.loads(text) if text else None

    async def place_market_reduce_close(self, symbol: str, side: str, quantity: str, client_order_id: str | None = None) -> Any:
        params: dict[str, Any] = {
            "symbol": symbol,
            "side": side,  # BUY or SELL
            "type": "MARKET",
            "quantity": quantity,
            "reduceOnly": "true",
            "newOrderRespType": "RESULT",
        }
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        return await self._signed("POST", "/fapi/v1/order", params)

    async def place_stop_market(
        self,
        symbol: str,
        side: str,
        quantity: str,
        stop_price: str,
        working_type: str,
        client_order_id: str | None = None,
    ) -> Any:
        params: dict[str, Any] = {
            "symbol": symbol,
            "side": side,
            "type": "STOP_MARKET",
            "stopPrice": stop_price,
            "quantity": quantity,
            "reduceOnly": "true",
            "workingType": working_type,  # CONTRACT_PRICE or MARK_PRICE
        }
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        return await self._signed("POST", "/fapi/v1/order", params)

    async def place_stop_market_close_position(
        self,
        symbol: str,
        side: str,
        stop_price: str,
        working_type: str,
        client_order_id: str | None = None,
    ) -> Any:
        """
        Place STOP_MARKET with closePosition=true via Algo Order API.
        This will close the ENTIRE position when triggered, regardless of current size.
        Uses /fapi/v1/algoOrder with algoType=CONDITIONAL
        """
        params: dict[str, Any] = {
            "algoType": "CONDITIONAL",
            "symbol": symbol,
            "side": side,
            "positionSide": "BOTH",  # for one-way mode
            "type": "STOP_MARKET",
            "triggerPrice": stop_price,
            "closePosition": "true",
            "workingType": working_type,
        }
        if client_order_id:
            params["clientAlgoId"] = client_order_id
        
        return await self._signed("POST", "/fapi/v1/algoOrder", params)

    async def cancel_order_by_client_id(self, symbol: str, orig_client_order_id: str) -> Any:
        return await self._signed(
            "DELETE",
            "/fapi/v1/order",
            {"symbol": symbol, "origClientOrderId": orig_client_order_id},
        )

    async def cancel_algo_order(self, symbol: str, client_algo_id: str) -> Any:
        """Cancel an algo order by clientAlgoId."""
        return await self._signed(
            "DELETE",
            "/fapi/v1/algoOrder",
            {"symbol": symbol, "clientAlgoId": client_algo_id},
        )
