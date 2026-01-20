from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

import aiohttp
import orjson

log = logging.getLogger("wall_closer.binance.ws")


JsonDict = dict[str, Any]


def _json_dumps(obj: Any) -> str:
    return orjson.dumps(obj).decode("utf-8")


def _json_loads(s: str) -> Any:
    return orjson.loads(s)


@dataclass(frozen=True)
class WSConfig:
    ws_base_url: str


class MarketStreamsWS:
    """
    Market streams connection that supports SUBSCRIBE/UNSUBSCRIBE.

    Connects to: wss://fstream.binance.com/ws
    Sends: {"method":"SUBSCRIBE","params":["btcusdt@depth@100ms"],"id":1}
    Receives: depthUpdate events (and subscription acks).
    """

    def __init__(self, ws_base_url: str) -> None:
        self._ws_base_url = ws_base_url.rstrip("/")
        self._session: aiohttp.ClientSession | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._id = 0
        self._subscribed: set[str] = set()
        self._on_message: Callable[[JsonDict], Awaitable[None]] | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    async def __aenter__(self) -> "MarketStreamsWS":
        self._session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.stop()
        if self._session:
            await self._session.close()

    @property
    def session(self) -> aiohttp.ClientSession:
        if not self._session:
            raise RuntimeError("WS session not initialized; use async context manager")
        return self._session

    async def start(self, on_message: Callable[[JsonDict], Awaitable[None]]) -> None:
        if self._task:
            return
        self._on_message = on_message
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="MarketStreamsWS")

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
        if self._ws and not self._ws.closed:
            await self._ws.close()
        self._ws = None

    async def subscribe(self, stream: str) -> None:
        stream = stream.lower()
        if stream in self._subscribed:
            return
        self._subscribed.add(stream)
        await self._send({"method": "SUBSCRIBE", "params": [stream], "id": self._next_id()})

    async def unsubscribe(self, stream: str) -> None:
        stream = stream.lower()
        if stream not in self._subscribed:
            return
        self._subscribed.remove(stream)
        await self._send({"method": "UNSUBSCRIBE", "params": [stream], "id": self._next_id()})

    async def _send(self, msg: JsonDict) -> None:
        if not self._ws or self._ws.closed:
            # will be re-sent after reconnect by resubscribe logic in _run()
            return
        await self._ws.send_str(_json_dumps(msg))

    def _next_id(self) -> int:
        self._id += 1
        return self._id

    async def _connect(self) -> aiohttp.ClientWebSocketResponse:
        url = f"{self._ws_base_url}/ws"
        log.info("Connecting market WS: %s", url)
        return await self.session.ws_connect(url, heartbeat=20, timeout=10)

    async def _run(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                self._ws = await self._connect()
                backoff = 1.0

                # re-subscribe after reconnect
                if self._subscribed:
                    await self._send(
                        {"method": "SUBSCRIBE", "params": sorted(self._subscribed), "id": self._next_id()}
                    )

                async for msg in self._ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = _json_loads(msg.data)
                        if isinstance(data, dict) and "result" in data and "id" in data:
                            # subscribe ack
                            continue
                        if self._on_message and isinstance(data, dict):
                            await self._on_message(data)
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Market WS error; reconnecting")
            finally:
                if self._ws and not self._ws.closed:
                    await self._ws.close()
                self._ws = None

            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, 30.0)


class UserStreamWS:
    def __init__(self, ws_base_url: str, listen_key: str) -> None:
        self._ws_base_url = ws_base_url.rstrip("/")
        self._listen_key = listen_key
        self._session: aiohttp.ClientSession | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._on_message: Callable[[JsonDict], Awaitable[None]] | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    async def __aenter__(self) -> "UserStreamWS":
        self._session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.stop()
        if self._session:
            await self._session.close()

    @property
    def session(self) -> aiohttp.ClientSession:
        if not self._session:
            raise RuntimeError("WS session not initialized; use async context manager")
        return self._session

    async def start(self, on_message: Callable[[JsonDict], Awaitable[None]]) -> None:
        if self._task:
            return
        self._on_message = on_message
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="UserStreamWS")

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
        if self._ws and not self._ws.closed:
            await self._ws.close()
        self._ws = None

    async def _connect(self) -> aiohttp.ClientWebSocketResponse:
        # listenKey is sensitive; never log it.
        url = f"{self._ws_base_url}/ws/{self._listen_key}"
        log.info("Connecting user WS")
        return await self.session.ws_connect(url, heartbeat=20, timeout=10)

    async def _run(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                self._ws = await self._connect()
                backoff = 1.0
                async for msg in self._ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = _json_loads(msg.data)
                        if self._on_message and isinstance(data, dict):
                            await self._on_message(data)
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("User WS error; reconnecting")
            finally:
                if self._ws and not self._ws.closed:
                    await self._ws.close()
                self._ws = None

            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, 30.0)

