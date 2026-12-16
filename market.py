"""Datos: velas de BingX + delta real (Binance taker volume o trades de BingX en vivo).

Pensado para vigilar TODAS las monedas de BingX:
- Binance: 1 petición ligera por moneda y vela; las velas de BingX solo se piden si la moneda
  puede dar señal (delta fuerte + volumen).
- WebSocket de BingX: se reparte en varias conexiones y el delta se mide sin pedir nada.
"""
import asyncio
import gzip
import json
import logging
import time
import uuid
from collections import Counter

import aiohttp

from config import TF_MS, Config
from strategy import Bar, could_signal, min_bars

log = logging.getLogger("market")


def now_ms() -> int:
    return int(time.time() * 1000)


class Limiter:
    """Separa las peticiones para no pasar el límite del exchange."""

    def __init__(self, rps: float):
        self.gap = 1.0 / max(rps, 0.1)
        self.next = 0.0
        self.pause_until = 0.0

    async def wait(self):
        now = time.monotonic()
        start = max(now, self.next, self.pause_until)
        self.next = start + self.gap
        if start > now:
            await asyncio.sleep(start - now)

    def pause(self, secs: float):
        self.pause_until = max(self.pause_until, time.monotonic() + secs)


class TradeFlow:
    """Delta real desde el WebSocket de trades de BingX, agrupado por vela.

    Las monedas se reparten en conexiones de `ws_chunk` suscripciones cada una.
    """

    def __init__(self, cfg: Config, session: aiohttp.ClientSession):
        self.cfg, self.s = cfg, session
        self.tf = TF_MS[cfg.tf]
        self.chunk = max(1, cfg.ws_chunk)
        self.symbols = set()
        self.assign = {}     # símbolo -> nº de conexión
        self.wss = {}        # nº de conexión -> websocket abierto
        self.tasks = {}      # nº de conexión -> tarea
        self.since = {}      # símbolo -> ms desde el que la suscripción está sin cortes
        self.buckets = {}    # símbolo -> {apertura_vela: [delta, volumen]}

    async def set_symbols(self, symbols):
        nuevos = set(symbols) - self.symbols
        viejos = self.symbols - set(symbols)
        self.symbols = set(symbols)
        for sym in viejos:
            idx = self.assign.pop(sym, None)
            self.since.pop(sym, None)
            self.buckets.pop(sym, None)
            await self._send(sym, "unsub", idx)
        cuenta = Counter(self.assign.values())
        for sym in sorted(nuevos):
            idx = 0
            while cuenta[idx] >= self.chunk:
                idx += 1
            self.assign[sym] = idx
            cuenta[idx] += 1
            await self._send(sym, "sub")

    async def _send(self, sym, kind, idx=None):
        idx = self.assign.get(sym) if idx is None else idx
        ws = self.wss.get(idx)
        if ws is None or ws.closed:
            return
        try:
            await ws.send_str(json.dumps(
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

    def _mine(self, idx):
        return [s for s, i in self.assign.items() if i == idx]

    async def _run_shard(self, idx):
        while True:
            if not self._mine(idx):
                return
            try:
                async with self.s.ws_connect(self.cfg.bingx_ws, heartbeat=None) as ws:
                    self.wss[idx] = ws
                    mine = self._mine(idx)
                    for sym in mine:
                        await self._send(sym, "sub")
                        await asyncio.sleep(0.01)
                    log.info("WebSocket BingX #%d conectado (%d símbolos)", idx, len(mine))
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
                log.warning("WebSocket #%d caído: %s", idx, type(e).__name__)
            self.wss.pop(idx, None)
            for sym in self._mine(idx):     # tras un corte las velas en curso quedan incompletas
                self.since.pop(sym, None)
            await asyncio.sleep(3)

    async def run(self):
        try:
            while True:
                for idx in set(self.assign.values()):
                    t = self.tasks.get(idx)
                    if t is None or t.done():
                        self.tasks[idx] = asyncio.create_task(self._run_shard(idx))
                await asyncio.sleep(1)
        finally:
            for t in self.tasks.values():
                t.cancel()


class Market:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession):
        self.cfg, self.s = cfg, session
        self.flow = TradeFlow(cfg, session)
        self.binance_symbols = set()
        self.contracts = {}
        self.coverage = []          # volumen WS / volumen de la vela
        self.wanted = set()
        # Con 30 velas (+CVD) basta: peticiones más ligeras (peso 1 en Binance).
        self.need = min(max(cfg.params.cvd_len, min_bars(cfg.params)) + 5, 500)
        self._lim = {True: Limiter(cfg.binance_rps), False: Limiter(cfg.bingx_rps)}
        self._sem = {True: asyncio.Semaphore(20), False: asyncio.Semaphore(8)}

    async def _get(self, url, params=None):
        es_binance = url.startswith(self.cfg.binance_url)
        async with self._sem[es_binance]:
            await self._lim[es_binance].wait()
            async with self.s.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as r:
                if r.status != 200:
                    if r.status == 429:
                        try:
                            espera = float(r.headers.get("Retry-After", 5))
                        except ValueError:
                            espera = 5.0
                        self._lim[es_binance].pause(espera)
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
        """SYMBOLS=ALL (todas las de BingX), TOP (las N de más volumen) o una lista."""
        await self.load_contracts()
        modo = self.cfg.symbols
        if modo not in ("ALL", "TOP"):
            pedidos = [x.strip() for x in modo.split(",") if x.strip()]
            malos = [x for x in pedidos if x not in self.contracts]
            if malos:
                log.warning("Símbolos no disponibles en BingX: %s", malos)
            return [x for x in pedidos if x in self.contracts]
        tickers = await self.bingx("/openApi/swap/v2/quote/ticker")
        ranking = sorted(
            (t for t in tickers if t["symbol"] in self.contracts
             and float(t.get("quoteVolume") or 0) >= self.cfg.min_vol_usdt),
            key=lambda t: float(t.get("quoteVolume") or 0), reverse=True)
        symbols = [t["symbol"] for t in ranking]
        tope = self.cfg.top_n if modo == "TOP" else self.cfg.max_symbols
        return symbols[:tope] if tope else symbols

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

    async def _binance_flow(self, sym):
        """{apertura: (volumen, delta)} de Binance. Si Binance se bloquea, pasa a BingX."""
        try:
            raw = await self._get(self.cfg.binance_url + "/fapi/v1/klines",
                                  {"symbol": sym.replace("-", ""), "interval": self.cfg.tf,
                                   "limit": self.need})
        except RuntimeError as e:
            if self.cfg.data_source == "auto" and any(f"HTTP {c}" in str(e) for c in (403, 418, 451)):
                log.warning("Binance bloqueado en marcha: paso a trades de BingX")
                self.binance_symbols = set()
                await self.set_symbols(self.wanted)
            raise
        return {int(k[0]): (float(k[5]), 2 * float(k[9]) - float(k[5])) for k in raw}

    def _binance_candidate(self, flujo, expected_t):
        ts = sorted(t for t in flujo if t <= expected_t)[-20:]
        if len(ts) < 20:
            return False
        sma = sum(flujo[t][0] for t in ts) / 20
        vol, delta = flujo[expected_t]
        return could_signal(delta, vol, sma, self.cfg.params, self.cfg.direction)

    async def bars(self, sym, expected_t, full=False):
        """Velas BingX con el delta de la fuente.

        None  = descartada: no puede dar señal y no se pidió nada más a BingX.
        []    = la vela cerrada aún no está disponible.
        full=True obliga a traer todo (posiciones abiertas, avisos de absorción, muestras).
        """
        p = self.cfg.params
        flujo = None
        if self.uses_binance(sym):
            flujo = await self._binance_flow(sym)
            if expected_t not in flujo:
                return []
            if not full and not self._binance_candidate(flujo, expected_t):
                return None
        elif not full:
            acc = self.flow.get(sym, expected_t)
            if acc is None or not could_signal(acc[0], acc[1], None, p, self.cfg.direction):
                return None
        bars = [b for b in await self.klines(sym, self.cfg.tf, self.need) if b.t <= expected_t]
        if not bars or bars[-1].t != expected_t:
            return []
        if flujo is not None:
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
