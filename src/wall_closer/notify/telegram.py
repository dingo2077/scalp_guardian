from __future__ import annotations

import logging
import time

import aiohttp
import orjson

log = logging.getLogger("wall_closer.telegram")


class TelegramNotifier:
    def __init__(self, enabled: bool, bot_token: str | None, chat_id: str | None, min_interval_sec: float = 1.0) -> None:
        self._enabled = enabled and bool(bot_token) and bool(chat_id)
        self._token = bot_token
        self._chat_id = chat_id
        self._min_interval_sec = float(min_interval_sec)
        self._last_sent_ts_by_key: dict[str, float] = {}
        self._session: aiohttp.ClientSession | None = None

        if enabled and not self._enabled:
            log.warning("Telegram enabled in config, but TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set")

    async def __aenter__(self) -> "TelegramNotifier":
        self._session = aiohttp.ClientSession(json_serialize=lambda o: orjson.dumps(o).decode("utf-8"))
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._session:
            await self._session.close()

    @property
    def session(self) -> aiohttp.ClientSession:
        if not self._session:
            raise RuntimeError("Telegram session not initialized; use async context manager")
        return self._session

    async def send(self, text: str) -> None:
        if not self._enabled:
            # Fallback: still emit important notifications to logs when Telegram is disabled.
            log.info("%s", text)
            return
        now = time.time()
        key = self._rate_limit_key(text)
        last = self._last_sent_ts_by_key.get(key, 0.0)
        if now - last < self._min_interval_sec:
            return
        self._last_sent_ts_by_key[key] = now

        assert self._token and self._chat_id
        url = f"https://api.telegram.org/bot{self._token}/sendMessage"
        payload = {"chat_id": self._chat_id, "text": text}
        try:
            async with self.session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status >= 400:
                    log.warning("Telegram send failed: HTTP %s %s", resp.status, await resp.text())
        except Exception:
            log.exception("Telegram send error")

    def _rate_limit_key(self, text: str) -> str:
        # Prefer per-symbol throttling: messages usually start with "[SYMBOL] ..."
        t = text.lstrip()
        if t.startswith("["):
            end = t.find("]")
            if 1 < end <= 20:
                sym = t[1:end]
                return f"sym:{sym}"
        return "global"
