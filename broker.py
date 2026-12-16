"""Órdenes en BingX Perpetual Swap (firma HMAC SHA256 según la documentación oficial)."""
import asyncio
import hashlib
import hmac
import json
import logging
import math
import time

import aiohttp

from config import Config

log = logging.getLogger("broker")


class BingXError(RuntimeError):
    pass


def sign(secret: str, params: dict):
    """Cadena canónica ordenada (sin codificar) y su firma."""
    canonical = "&".join(f"{k}={params[k]}" for k in sorted(params))
    return canonical, hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()


def floor_to(x, decimals):
    m = 10 ** decimals
    return math.floor(x * m + 1e-9) / m


def ceil_to(x, decimals):
    m = 10 ** decimals
    return math.ceil(x * m - 1e-9) / m


def position_size(entry, stop, contract, risk_usdt, max_notional):
    """Cantidad para perder como máximo risk_usdt si salta el stop. 0 = no operable."""
    dist = abs(stop - entry)
    if dist <= 0 or entry <= 0:
        return 0.0
    qty = min(risk_usdt / dist, max_notional / entry)
    qty = floor_to(qty, int(contract.get("quantityPrecision", 3)))
    if qty < float(contract.get("tradeMinQuantity") or 0):
        return 0.0
    if qty * entry < float(contract.get("tradeMinUSDT") or 2):
        return 0.0
    return qty


class Broker:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession):
        self.cfg, self.s = cfg, session
        self.base = cfg.bingx_demo_url if cfg.demo else cfg.bingx_url
        self.hedge = True

    async def request(self, method, path, params=None):
        allp = {**(params or {}), "timestamp": int(time.time() * 1000), "recvWindow": 5000}
        canonical, signature = sign(self.cfg.secret_key, allp)
        headers = {"X-BX-APIKEY": self.cfg.api_key}
        url, body = self.base + path, None
        if method == "POST":
            headers["Content-Type"] = "application/x-www-form-urlencoded"
            body = f"{canonical}&signature={signature}"
        else:
            url += f"?{canonical}&signature={signature}"
        # Las escrituras NUNCA se reintentan: si hay duda, se consulta la posición.
        async with self.s.request(method, url, data=body, headers=headers,
                                  timeout=aiohttp.ClientTimeout(total=10)) as r:
            j = await r.json(content_type=None)
        if not isinstance(j, dict) or j.get("code") != 0:
            raise BingXError(f"BingX {j.get('code')}: {j.get('msg')}" if isinstance(j, dict) else "respuesta rara")
        return j.get("data")

    async def init(self):
        data = await self.request("GET", "/openApi/swap/v1/positionSide/dual")
        self.hedge = str(data.get("dualSidePosition")).lower() == "true"
        bal = await self.request("GET", "/openApi/swap/v3/user/balance")
        return ", ".join(f"{b.get('equity')} {b.get('asset')}" for b in bal or [])

    async def positions(self):
        """{(símbolo, lado): cantidad}"""
        data = await self.request("GET", "/openApi/swap/v2/user/positions")
        out = {}
        for p in data or []:
            amt = float(p.get("positionAmt") or 0)
            if amt == 0:
                continue
            side = p.get("positionSide", "BOTH")
            if side == "BOTH":
                side = "LONG" if amt > 0 else "SHORT"
            out[(p["symbol"], side)] = abs(amt)
        return out

    async def stop_orders(self, sym, side):
        data = await self.request("GET", "/openApi/swap/v2/trade/openOrders", {"symbol": sym})
        orders = data.get("orders", []) if isinstance(data, dict) else data or []
        close_side = "BUY" if side == "SHORT" else "SELL"
        return [o for o in orders if o.get("type") == "STOP_MARKET" and o.get("side") == close_side]

    async def open(self, sym, side, qty, stop):
        """Orden a mercado con stop adjunto. Devuelve texto de estado; lanza si no abre."""
        for s in ("SHORT", "LONG"):
            if (sym, s) in await self.positions():
                raise BingXError(f"ya hay posición {s} en {sym}; no la toco")
        lev_side = side if self.hedge else "BOTH"
        await self.request("POST", "/openApi/swap/v2/trade/leverage",
                           {"symbol": sym, "side": lev_side, "leverage": self.cfg.leverage})
        stop_json = json.dumps({"type": "STOP_MARKET", "stopPrice": stop,
                                "workingType": "CONTRACT_PRICE"}, separators=(",", ":"))
        order_error = None
        try:
            await self.request("POST", "/openApi/swap/v2/trade/order", {
                "symbol": sym, "side": "SELL" if side == "SHORT" else "BUY",
                "positionSide": side if self.hedge else "BOTH",
                "type": "MARKET", "quantity": qty, "stopLoss": stop_json})
        except Exception as e:  # noqa: BLE001 - puede haberse ejecutado igualmente
            order_error = e
        try:
            abierta = (sym, side) in await self.positions()
        except Exception:  # noqa: BLE001
            raise BingXError("RESULTADO DESCONOCIDO: revisa la posición y el stop en BingX")
        if not abierta:
            raise order_error or BingXError("la orden no dejó posición abierta")
        return await self._ensure_stop(sym, side, stop)

    async def _ensure_stop(self, sym, side, stop):
        try:
            for _ in range(3):              # el stop adjunto puede tardar en aparecer
                if await self.stop_orders(sym, side):
                    return "stop puesto en BingX ✅"
                await asyncio.sleep(1)
            qty = (await self.positions()).get((sym, side), 0)
            params = {"symbol": sym, "side": "BUY" if side == "SHORT" else "SELL",
                      "positionSide": side if self.hedge else "BOTH", "type": "STOP_MARKET",
                      "quantity": qty, "stopPrice": stop, "workingType": "CONTRACT_PRICE"}
            if not self.hedge:
                params["reduceOnly"] = "true"
            await self.request("POST", "/openApi/swap/v2/trade/order", params)
            return "stop puesto en BingX ✅"
        except Exception as e:  # noqa: BLE001
            log.error("No se pudo poner el stop en %s: %s", sym, e)
            await self.close(sym, side)
            raise BingXError(f"no se pudo poner el stop ({e}); posición CERRADA por seguridad")

    async def close(self, sym, side):
        qty = (await self.positions()).get((sym, side))
        if qty:
            params = {"symbol": sym, "side": "BUY" if side == "SHORT" else "SELL",
                      "positionSide": side if self.hedge else "BOTH",
                      "type": "MARKET", "quantity": qty}
            if not self.hedge:
                params["reduceOnly"] = "true"
            await self.request("POST", "/openApi/swap/v2/trade/order", params)
        await self.cancel_stops(sym, side)
        return bool(qty)

    async def cancel_stops(self, sym, side):
        try:
            for o in await self.stop_orders(sym, side):
                await self.request("DELETE", "/openApi/swap/v2/trade/order",
                                   {"symbol": sym, "orderId": o.get("orderId")})
        except Exception as e:  # noqa: BLE001
            log.warning("No se pudo cancelar el stop sobrante de %s: %s", sym, e)
