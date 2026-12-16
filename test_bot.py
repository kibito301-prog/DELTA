"""Pruebas de la lógica y simulación completa contra BingX/Binance/Telegram falsos."""
import asyncio
import gzip
import hashlib
import hmac
import json
import os
import sys
import urllib.parse

from aiohttp import ClientSession, web

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import backtest  # noqa: E402
import main  # noqa: E402
from broker import Broker, position_size, sign  # noqa: E402
from config import Config  # noqa: E402
from market import Market, now_ms  # noqa: E402
from strategy import Bar, Params, features  # noqa: E402
from telegram import Telegram  # noqa: E402

TF = 180_000


def serie(last_t, delta=-2400.0):
    """40 velas laterales + techo + vela roja con delta -80% y volumen x3."""
    out = []
    for i in range(40):
        t = last_t - (40 - i) * TF
        hi = 101.0 if i == 38 else 100.5 - (39 - i) * 0.001
        out.append(Bar(t, 100, hi, 99.5, 100, 1000, 0.0))
    out.append(Bar(last_t, 100, 100.1, 99.0, 99.1, 3000, delta))
    return out


class Fake:
    def __init__(self, binance_status=200):
        self.binance_status = binance_status
        self.messages, self.orders, self.positions, self.stops = [], [], [], []
        self.secret = "s3cr3t"
        self.price = 99.1
        self.last_t = now_ms() // TF * TF - TF
        self.bars = serie(self.last_t)
        self.syms = ["BTC-USDT"]
        self.binance = ["BTCUSDT"]
        self.deltas = {}                 # delta de la última vela por moneda (por defecto, sin delta)
        self.kline_calls = []            # monedas pedidas a BingX en el marco de entrada

    def bars_for(self, sym):
        key = sym.replace("-USDT", "").replace("USDT", "")
        if key == "BTC":
            return self.bars
        return serie(self.last_t, self.deltas.get(key, 0.0))

    async def handler(self, r):
        p = r.path
        if p.startswith("/bot"):
            self.messages.append((await r.json()).get("text", ""))
            return web.json_response({"ok": True, "result": []})
        ok = lambda d: web.json_response({"code": 0, "data": d})  # noqa: E731
        if p.startswith("/fapi"):
            if self.binance_status != 200:
                return web.json_response({"msg": "restricted"}, status=self.binance_status)
            if p.endswith("exchangeInfo"):
                return web.json_response({"symbols": [{"symbol": s, "status": "TRADING"}
                                                      for s in self.binance]})
            return web.json_response([[b.t, b.o, b.h, b.l, b.c, b.vol, 0, 0, 0,
                                       (b.vol + b.delta) / 2] for b in self.bars_for(r.query["symbol"])])
        if p.endswith("contracts"):
            return ok([{"symbol": s, "status": 1, "apiStateOpen": "true", "pricePrecision": 2,
                        "quantityPrecision": 3, "tradeMinQuantity": 0.001, "tradeMinUSDT": 2}
                       for s in self.syms])
        if p.endswith("quote/ticker"):
            return ok([{"symbol": s, "lastPrice": str(self.price), "quoteVolume": str(1000 - i)}
                       for i, s in enumerate(self.syms)])
        if p.endswith("klines"):
            src = self.bars_for(r.query["symbol"])
            if r.query["interval"] != "15m":
                self.kline_calls.append(r.query["symbol"])
            if r.query["interval"] == "15m":
                step = 900_000
                end = now_ms() // step * step - step
                src = [Bar(end - (199 - i) * step, 0, 0, 0, 200 - i * 0.5, 1, 0) for i in range(200)]
            return ok([{"time": b.t, "open": b.o, "high": b.h, "low": b.l, "close": b.c,
                        "volume": b.vol} for b in src])
        # privados: comprobar firma
        raw = (await r.text()) if r.method == "POST" else r.query_string
        if r.method != "POST":
            raw = urllib.parse.unquote(raw)
        canonical, sig = raw.rsplit("&signature=", 1)
        assert sig == hmac.new(self.secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()
        q = dict(x.split("=", 1) for x in canonical.split("&"))
        if p.endswith("dual"):
            return ok({"dualSidePosition": True})
        if p.endswith("balance"):
            return ok([{"equity": "100", "asset": "VST"}])
        if p.endswith("positions"):
            return ok(self.positions)
        if p.endswith("leverage"):
            return ok({})
        if p.endswith("openOrders"):
            return ok({"orders": self.stops})
        if p.endswith("trade/order"):
            if r.method == "DELETE":
                self.stops.clear()
                return ok({})
            self.orders.append(q)
            if "stopLoss" in q:
                sl = json.loads(q["stopLoss"])
                self.positions = [{"symbol": q["symbol"], "positionSide": q["positionSide"],
                                   "positionAmt": q["quantity"]}]
                self.stops = [{"type": "STOP_MARKET", "side": "BUY", "orderId": 1,
                               "stopPrice": sl["stopPrice"]}]
            else:
                self.positions = []
            return ok({})
        return web.json_response({"code": 1, "msg": "?"}, status=404)


async def build(fake, tmp_path, **kw):
    app = web.Application()
    app.router.add_route("*", "/{x:.*}", fake.handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    url = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"
    kw.setdefault("symbols", "BTC-USDT")
    cfg = Config(tg_token="t", tg_chat="1", data_dir=str(tmp_path), bingx_url=url, bingx_demo_url=url,
                 binance_url=url, telegram_url=url, api_key="k", secret_key=fake.secret,
                 bingx_rps=1000, binance_rps=1000, **kw)
    cfg.validate()
    s = ClientSession()
    market, tg = Market(cfg, s), Telegram(cfg, s)
    broker = Broker(cfg, s) if cfg.auto_trade else None
    bot = main.Bot(cfg, market, broker, tg, main.State(cfg.data_dir))
    if broker:
        await broker.init()
    bot.source = await market.init_source()
    await bot.refresh_symbols()

    async def done():
        await s.close()
        await runner.cleanup()
    return bot, done


def test_features_replican_pine():
    bars = serie(TF * 100)
    f = features(bars, len(bars) - 1, Params())
    assert f.sell_strong and f.top_recent and f.recent_high == 101.0
    assert round(f.dpct) == -80 and not f.buy_strong


def test_firma_y_tamano():
    canonical, _ = sign("k", {"b": 2, "a": 1})
    assert canonical == "a=1&b=2"
    c = {"quantityPrecision": 3, "tradeMinQuantity": 0.001, "tradeMinUSDT": 2}
    assert position_size(100, 101, c, 1, 1000) == 1.0        # riesgo 1 USDT
    assert position_size(100, 101, c, 50, 100) == 1.0        # tope nocional
    assert position_size(100, 101, c, 0.001, 100) == 0.0     # bajo el mínimo


def test_solo_senales_entrada_y_salir(tmp_path):
    async def run():
        fake = Fake()
        bot, done = await build(fake, tmp_path)
        await bot.cycle(fake.last_t)
        pos = bot.state.open["BTC-USDT"]
        assert pos["side"] == "SHORT" and pos["stop"] == 101.0 and not pos["real"]
        assert "SHORT BTC-USDT" in fake.messages[-1] and "Binance" in fake.messages[-1]
        n = len(fake.messages)
        await bot.cycle(fake.last_t)                          # misma vela: nada nuevo
        assert len(fake.messages) == n
        nueva = fake.last_t + TF                              # vela verde fuerte -> SALIR
        fake.bars = fake.bars + [Bar(nueva, 99.1, 100.4, 99.1, 100.3, 3500, 2800.0)]
        import market
        real = market.now_ms
        market.now_ms = lambda: nueva + TF + 3000
        try:
            await bot.cycle(nueva)
        finally:
            market.now_ms = real
        assert not bot.state.open and "SALIR" in fake.messages[-1]
        assert bot.state.closed[-1]["r"] < 0
        await done()
    asyncio.run(run())


def test_auto_trade_abre_con_stop_y_cierra_por_stop(tmp_path):
    async def run():
        fake = Fake()
        bot, done = await build(fake, tmp_path, auto_trade=True)
        await bot.cycle(fake.last_t)
        order = fake.orders[0]
        assert order["side"] == "SELL" and order["positionSide"] == "SHORT"
        assert json.loads(order["stopLoss"])["stopPrice"] == 101.0
        assert bot.state.open["BTC-USDT"]["real"] and "DEMO" in fake.messages[-1]
        await bot.watch_once(check_positions=True)
        assert bot.state.open
        fake.price = 101.2
        await bot.watch_once(check_positions=False)
        assert not bot.state.open and not fake.positions and not fake.stops
        assert "STOP" in fake.messages[-1]
        await done()
    asyncio.run(run())


def test_cierre_externo_y_pausa(tmp_path):
    async def run():
        fake = Fake()
        bot, done = await build(fake, tmp_path, auto_trade=True)
        await bot.command("/pausa")
        await bot.cycle(fake.last_t)
        assert not bot.state.open and not fake.orders
        await bot.command("/reanudar")
        await bot.cycle(fake.last_t)
        fake.positions = []
        await bot.watch_once(check_positions=True)
        assert not bot.state.open and "CERRADA EN BINGX" in fake.messages[-1]
        await bot.command("/estado")
        await bot.command("/stats")
        assert "1 ops" in fake.messages[-1]
        await done()
    asyncio.run(run())


def test_binance_bloqueado_usa_websocket(tmp_path):
    async def run():
        fake = Fake(binance_status=451)
        bot, done = await build(fake, tmp_path)
        assert "BingX" in bot.source and bot.market.flow.symbols == {"BTC-USDT"}
        flow, t = bot.market.flow, fake.last_t
        await bot.cycle(t)
        assert not bot.state.open                            # sin cobertura no hay señal
        flow.since["BTC-USDT"] = t - 5000
        for qty, maker in ((2700, True), (300, False)):      # 90% ventas agresivas
            flow.handle(json.dumps({"dataType": "BTC-USDT@trade",
                                    "data": [{"T": t + 1000, "q": str(qty), "m": maker}]}))
        await bot.cycle(t)
        assert bot.state.open["BTC-USDT"]["side"] == "SHORT"
        assert "Dato: BingX" in fake.messages[-1]
        await done()
    asyncio.run(run())


def test_websocket_gzip_y_pong(tmp_path):
    async def run():
        got = {}

        async def ws_handler(r):
            ws = web.WebSocketResponse()
            await ws.prepare(r)
            got["sub"] = json.loads((await ws.receive()).data)
            await ws.send_bytes(gzip.compress(b"Ping"))
            got["pong"] = (await ws.receive()).data
            t = now_ms()
            await ws.send_bytes(gzip.compress(json.dumps(
                {"dataType": "BTC-USDT@trade", "data": [{"T": t, "q": "5", "m": False}]}).encode()))
            await asyncio.sleep(1)
            return ws

        app = web.Application()
        app.router.add_get("/ws", ws_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        async with ClientSession() as s:
            market = Market(Config(bingx_ws=f"http://127.0.0.1:{port}/ws"), s)
            await market.set_symbols(["BTC-USDT"])
            task = asyncio.create_task(market.flow.run())
            await asyncio.sleep(0.5)
            assert got["sub"]["dataType"] == "BTC-USDT@trade" and got["pong"] == "Pong"
            assert list(market.flow.buckets["BTC-USDT"].values()) == [[5.0, 5.0]]
            task.cancel()
        await runner.cleanup()
    asyncio.run(run())


def test_backtest_corre():
    text = "open_time,open,high,low,close,volume,a,b,c,taker\n" + "\n".join(
        f"{b.t},{b.o},{b.h},{b.l},{b.c},{b.vol},0,0,0,{(b.vol + b.delta) / 2}" for b in serie(TF * 1000))
    bars = backtest.parse_csv(text)
    bars.append(Bar(TF * 1001, 99.1, 101.5, 99.0, 101.2, 1000, 0.0))   # salta el stop
    trades = backtest.simulate(bars, Config(), "3m", False)
    assert len(trades) == 1 and trades[0] < -1


def test_prefiltro_no_descarta_nada_valido():
    from strategy import could_signal, entry_side
    p, bars = Params(), serie(TF * 100)
    i = len(bars) - 1
    f = features(bars, i, p)
    assert entry_side(bars, i, f, "short") and could_signal(bars[i].delta, bars[i].vol, 1100, p, "short")
    assert not could_signal(-100, 3000, 1100, p, "short")          # delta flojo
    assert not could_signal(-2400, 1000, 1100, p, "short")         # volumen bajo la media
    assert not could_signal(None, 3000, 1100, p, "short")
    assert could_signal(2400, 3000, 1100, p, "both") and not could_signal(2400, 3000, 1100, p, "short")


def test_todas_las_monedas_solo_pide_a_bingx_las_candidatas(tmp_path):
    async def run():
        fake = Fake()
        fake.syms = ["BTC-USDT", "ETH-USDT", "SOL-USDT", "DOGE-USDT"]
        fake.binance = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
        bot, done = await build(fake, tmp_path, symbols="ALL")
        assert sorted(bot.symbols) == sorted(fake.syms)
        assert bot.market.flow.symbols == {"DOGE-USDT"}        # solo la que no está en Binance
        await bot.cycle(fake.last_t)
        assert set(bot.state.open) == {"BTC-USDT"}
        assert "ETH-USDT" not in fake.kline_calls and "SOL-USDT" not in fake.kline_calls
        assert "BTC-USDT" in fake.kline_calls
        assert "analizadas" in bot.last_info and "2 descartadas" in bot.last_info
        await done()
    asyncio.run(run())


def test_filtros_de_lista_todas(tmp_path):
    async def run():
        fake = Fake()
        fake.syms = ["BTC-USDT", "ETH-USDT", "SOL-USDT"]
        bot, done = await build(fake, tmp_path, symbols="ALL", max_symbols=2)
        assert bot.symbols == ["BTC-USDT", "ETH-USDT"]          # las de más volumen
        bot2, done2 = await build(fake, tmp_path, symbols="ALL", min_vol_usdt=999.5)
        assert bot2.symbols == ["BTC-USDT"]
        await done()
        await done2()
    asyncio.run(run())


def test_las_mas_fuertes_se_abren_primero(tmp_path):
    async def run():
        fake = Fake()
        fake.syms = ["BTC-USDT", "ETH-USDT"]
        fake.binance = ["BTCUSDT", "ETHUSDT"]
        fake.deltas = {"ETH": -2800.0}                          # ETH -93% frente a BTC -80%
        bot, done = await build(fake, tmp_path, symbols="ALL", auto_trade=True, max_positions=1)
        await bot.cycle(fake.last_t)
        assert len(fake.orders) == 1 and fake.orders[0]["symbol"] == "ETH-USDT"
        assert set(bot.state.open) == {"BTC-USDT", "ETH-USDT"}
        assert bot.state.open["ETH-USDT"]["real"] and not bot.state.open["BTC-USDT"]["real"]
        await done()
    asyncio.run(run())


def test_max_senales_por_vela(tmp_path):
    async def run():
        fake = Fake()
        fake.syms = ["BTC-USDT", "ETH-USDT"]
        fake.binance = ["BTCUSDT", "ETHUSDT"]
        fake.deltas = {"ETH": -2800.0}
        bot, done = await build(fake, tmp_path, symbols="ALL", max_signals=1)
        await bot.cycle(fake.last_t)
        assert set(bot.state.open) == {"ETH-USDT"}
        await done()
    asyncio.run(run())


def test_websocket_reparte_en_fragmentos():
    async def run():
        from market import TradeFlow
        flow = TradeFlow(Config(ws_chunk=2), None)
        await flow.set_symbols(["A", "B", "C", "D", "E"])
        cuenta = {}
        for i in flow.assign.values():
            cuenta[i] = cuenta.get(i, 0) + 1
        assert sorted(cuenta.values()) == [1, 2, 2]
        hueco = flow.assign["A"]
        await flow.set_symbols(["B", "C", "D", "E", "F"])        # sale A, entra F
        assert "A" not in flow.assign and flow.assign["F"] == hueco
    asyncio.run(run())


def test_websocket_varias_conexiones():
    async def run():
        conexiones = []

        async def ws_handler(r):
            ws = web.WebSocketResponse()
            await ws.prepare(r)
            subs = []
            conexiones.append(subs)
            try:
                while True:
                    m = await ws.receive(timeout=1)
                    if m.type != 1:
                        break
                    subs.append(json.loads(m.data)["dataType"])
            except asyncio.TimeoutError:
                pass
            return ws

        app = web.Application()
        app.router.add_get("/ws", ws_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        async with ClientSession() as s:
            market = Market(Config(bingx_ws=f"http://127.0.0.1:{port}/ws", ws_chunk=2), s)
            await market.set_symbols(["A-USDT", "B-USDT", "C-USDT"])
            task = asyncio.create_task(market.flow.run())
            await asyncio.sleep(0.6)
            assert len(conexiones) == 2
            assert sorted(sum(conexiones, [])) == ["A-USDT@trade", "B-USDT@trade", "C-USDT@trade"]
            task.cancel()
            await asyncio.sleep(0.1)
        await runner.cleanup()
    asyncio.run(run())
