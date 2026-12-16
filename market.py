"""Datos: velas de BingX + delta real (Binance taker volume o trades de BingX en vivo)."""
import asyncio
import gzip
import json
import logging
import time
import uuid

import aiohttp

from config import TF_MS, Config
from strategy import Bar

log = logging.getLogger("market")


def now_ms() -> int:
    return int(time.time() * 1000)


class TradeFlow:
    """Delta real desde el WebSocket de trades de BingX, agrupado por vela."""

    def __init__(self, cfg: Config, session: aiohttp.ClientSession):
        self.cfg, self.s = cfg, session
        self.tf = TF_MS[cfg.tf]
        self.symbols = set()
        self.since = {}      # símbolo -> ms desde el que la suscripción está sin cortes
        self.buckets = {}    # símbolo -> {apertura_vela: [delta, volumen]}
        self.ws = None

    async def set_symbols(self, symbols):
        nuevos = set(symbols) - self.symbols
        viejos = self.symbols - set(symbols)
        self.symbols = set(symbols)
        for sym in viejos:
            self.since.pop(sym, None)
            self.buckets.pop(sym, None)
            await self._send(sym, "unsub")
        for sym in nuevos:
            await self._send(sym, "sub")

    async def _send(self, sym, kind):
        if self.ws is None or self.ws.closed:
            return
        try:
            await self.ws.send_str(json.dumps(
                {"id": str(uuid.uuid4()), "reqType": kind, "dataType": f"{sym}@trade"}))
            if kind == "sub":
                self.since[sym] = now_ms()
        except (ConnectionError, aiohttp.ClientError):
            self.since.pop(sym, None)

    def add_trade(self, sym, ts, qty, buyer_is_maker):
        bucket = ts - ts % self.tf
        velas = self.buckets.setdefault(sym, {})
        acc = velas.setdefault(bucket, [0.0, 0.0])
        acc[0] += -qty if buyer_is_maker else qty   # comprador maker = venta agresiva
        acc[1] += qty
        if len(velas) > 200:
            del velas[min(velas)]

    def get(self, sym, bucket):
        """(delta, volumen) solo si la vela se escuchó entera; si no, None."""
        since = self.since.get(sym)
        if since is None or since > bucket - 1000:
            return None
        acc = self.buckets.get(sym, {}).get(bucket)
        return (acc[0], acc[1]) if acc else None

    def handle(self, payload: str):
        msg = json.loads(payload)
        data_type = msg.get("dataType") or ""
        if not data_type.endswith("@trade"):
            return
        sym = data_type.split("@")[0]
        for tr in msg.get("data") or []:
            self.add_trade(sym, int(tr["T"]), float(tr["q"]), bool(tr["m"]))

    async def run(self):
        while True:
            if not self.symbols:        # todo llega por Binance
                await asyncio.sleep(5)
                continue
            try:
                async with self.s.ws_connect(self.cfg.bingx_ws, heartbeat=None) as ws:
                    self.ws = ws
                    for sym in list(self.symbols):
                        await self._send(sym, "sub")
                    log.info("WebSocket BingX conectado (%d símbolos)", len(self.symbols))
                    while True:
                        m = await ws.receive(timeout=30)
                        if m.type == aiohttp.WSMsgType.BINARY:
                            text = gzip.decompress(m.data).decode()
                        elif m.type == aiohttp.WSMsgType.TEXT:
                            text = m.data
                        else:
                            break
                        if text.strip().lower() == "ping":
                            await ws.send_str("Pong")
                            continue
                        try:
                            self.handle(text)
                        except (ValueError, KeyError, TypeError) as e:
                            log.warning("Mensaje WS ignorado: %s", e)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - reconectar siempre
                log.warning("WebSocket caído: %s", type(e).__name__)
            self.ws = None
            self.since.clear()      # tras un corte las velas en curso quedan incompletas
            await asyncio.sleep(3)


class Market:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession):
        self.cfg, self.s = cfg, session
        self.flow = TradeFlow(cfg, session)
        self.binance_symbols = set()
        self.contracts = {}
        self.coverage = []          # volumen WS / volumen de la vela
        self.wanted = set()
        self._sem = asyncio.Semaphore(6)

    async def _get(self, url, params=None):
        async with self._sem:
            async with self.s.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as r:
                if r.status != 200:
                    raise RuntimeError(f"HTTP {r.status} en {url.split('?')[0]}")
                return await r.json(content_type=None)

    async def bingx(self, path, params=None):
        j = await self._get(self.cfg.bingx_url + path, params)
        if j.get("code") != 0:
            raise RuntimeError(f"BingX {j.get('code')}: {j.get('msg')}")
        return j.get("data")

    async def load_contracts(self):
        data = await self.bingx("/openApi/swap/v2/quote/contracts")
        self.contracts = {
            c["symbol"]: c for c in data
            if c["symbol"].endswith("-USDT") and not c["symbol"].startswith("NC")  # sin TradFi
            and str(c.get("status", 1)) == "1" and str(c.get("apiStateOpen", "true")).lower() == "true"
        }

    async def pick_symbols(self):
        await self.load_contracts()
        if self.cfg.symbols != "TOP":
            pedidos = [x.strip() for x in self.cfg.symbols.split(",") if x.strip()]
            malos = [x for x in pedidos if x not in self.contracts]
            if malos:
                log.warning("Símbolos no disponibles en BingX: %s", malos)
            return [x for x in pedidos if x in self.contracts]
        tickers = await self.bingx("/openApi/swap/v2/quote/ticker")
        ranking = sorted((t for t in tickers if t["symbol"] in self.contracts),
                         key=lambda t: float(t.get("quoteVolume") or 0), reverse=True)
        return [t["symbol"] for t in ranking[:self.cfg.top_n]]

    async def init_source(self):
        """Comprueba si Binance responde desde este servidor (en muchas regiones da 451)."""
        self.binance_symbols = set()
        if self.cfg.data_source == "bingx":
            return "BingX (trades en vivo)"
        try:
            info = await self._get(self.cfg.binance_url + "/fapi/v1/exchangeInfo")
            self.binance_symbols = {s["symbol"] for s in info["symbols"] if s.get("status") == "TRADING"}
            return "Binance Futures (volumen taker real)"
        except Exception as e:  # noqa: BLE001
            if self.cfg.data_source == "binance":
                raise SystemExit(f"Binance no accesible desde este servidor: {e}")
            log.warning("Binance no accesible (%s). Uso trades de BingX.", e)
            return "BingX (trades en vivo; Binance bloqueado aquí)"

    def uses_binance(self, sym):
        return sym.replace("-", "") in self.binance_symbols

    async def set_symbols(self, symbols):
        self.wanted = set(symbols)
        await self.flow.set_symbols([s for s in symbols if not self.uses_binance(s)])

    async def klines(self, sym, tf, limit=120):
        """Velas CERRADAS de BingX (ascendentes)."""
        data = await self.bingx("/openApi/swap/v3/quote/klines",
                                {"symbol": sym, "interval": tf, "limit": limit})
        corte = now_ms() - TF_MS[tf]
        out = [Bar(int(k["time"]), float(k["open"]), float(k["high"]), float(k["low"]),
                   float(k["close"]), float(k["volume"]), None) for k in data or []]
        return sorted((b for b in out if b.t <= corte), key=lambda b: b.t)

    async def bars(self, sym, expected_t):
        """Velas BingX con el delta de la fuente. Devuelve [] si la última aún no está."""
        bars = [b for b in await self.klines(sym, self.cfg.tf) if b.t <= expected_t]
        if not bars or bars[-1].t != expected_t:
            return []
        if self.uses_binance(sym):
            try:
                raw = await self._get(self.cfg.binance_url + "/fapi/v1/klines",
                                      {"symbol": sym.replace("-", ""), "interval": self.cfg.tf, "limit": 130})
            except RuntimeError as e:
                if self.cfg.data_source == "auto" and any(f"HTTP {c}" in str(e) for c in (403, 418, 451)):
                    log.warning("Binance bloqueado en marcha: paso a trades de BingX")
                    self.binance_symbols = set()
                    await self.set_symbols(self.wanted)
                raise
            flujo = {int(k[0]): (float(k[5]), 2 * float(k[9]) - float(k[5])) for k in raw}
            for b in bars:
                b.vol, b.delta = flujo.get(b.t, (b.vol, None))
        else:
            for b in bars:
                acc = self.flow.get(sym, b.t)
                if acc and acc[1] > 0 and b.vol > 0:
                    cobertura = acc[1] / b.vol
                    if b.t == expected_t:
                        self.coverage = (self.coverage + [cobertura])[-200:]
                    if cobertura >= 0.7:            # si faltan trades, no se usa
                        b.delta = acc[0] / acc[1] * b.vol
        return bars

    async def last_prices(self):
        tickers = await self.bingx("/openApi/swap/v2/quote/ticker")
        return {t["symbol"]: float(t["lastPrice"]) for t in tickers}
