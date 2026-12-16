"""Envío de mensajes y comandos de Telegram."""
import asyncio
import logging

import aiohttp

from config import Config

log = logging.getLogger("telegram")


class Telegram:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession):
        self.cfg, self.s = cfg, session
        self.url = f"{cfg.telegram_url}/bot{cfg.tg_token}"

    async def _call(self, method, payload, timeout=15):
        async with self.s.post(f"{self.url}/{method}", json=payload,
                               timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            return await r.json(content_type=None)

    async def send(self, text):
        for intento in range(3):
            try:
                j = await self._call("sendMessage", {
                    "chat_id": self.cfg.tg_chat, "text": text[:4000], "parse_mode": "HTML",
                    "disable_web_page_preview": True})
                if j.get("ok"):
                    return True
                log.error("Telegram rechazó el mensaje: %s", j.get("description"))
                await asyncio.sleep(j.get("parameters", {}).get("retry_after", 2))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - sin imprimir la URL (lleva el token)
                log.warning("Fallo enviando a Telegram: %s", type(e).__name__)
                await asyncio.sleep(2 * (intento + 1))
        return False

    async def listen(self, handler):
        """Atiende comandos solo del chat configurado."""
        offset, primero = None, True
        while True:
            try:
                payload = {"timeout": 0 if primero else 25}
                if primero:
                    payload["offset"] = -1      # descartar comandos antiguos
                elif offset is not None:
                    payload["offset"] = offset
                j = await self._call("getUpdates", payload, timeout=35)
                if not j.get("ok"):
                    await asyncio.sleep(10)
                    continue
                for u in j.get("result", []):
                    offset = u["update_id"] + 1
                    msg = u.get("message") or u.get("channel_post") or {}
                    if primero or str(msg.get("chat", {}).get("id")) != self.cfg.tg_chat:
                        continue
                    text = (msg.get("text") or "").strip()
                    if text.startswith("/"):
                        await handler(text.split()[0].split("@")[0].lower())
                primero = False
                await asyncio.sleep(1)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("getUpdates: %s", type(e).__name__)
                await asyncio.sleep(5)
