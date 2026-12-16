"""Delta Bot: señales a Telegram y (opcional) órdenes en BingX. Vigila todas las monedas."""
import asyncio
import datetime as dt
import html
import json
import logging
import os
import random
import statistics
import time

import aiohttp

import backtest
from broker import Broker, ceil_to, floor_to, position_size
from config import TF_MS, Config
from market import Market, now_ms
from strategy import entry_side, exit_by_delta, features, stop_crossed, trend_ok
from telegram import Telegram

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("bot")


def fmt(x):
    return f"{x:.8g}"


class State:
    def __init__(self, folder):
        os.makedirs(folder, exist_ok=True)
        self.path = os.path.join(folder, "state.json")
        self.open, self.closed, self.paused = {}, [], False
        try:
            with open(self.path, encoding="utf-8") as fh:
                d = json.load(fh)
            self.open, self.closed, self.paused = d["open"], d["closed"], d["paused"]
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError) as e:
            log.error("state.json ilegible (%s): empiezo de cero", e)

    def save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"open": self.open, "closed": self.closed[-500:], "paused": self.paused}, fh)
        os.replace(tmp, self.path)

    def today_r(self, only_real=False):
        ini = dt.datetime.now(dt.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        return sum(c["r"] for c in self.closed if c["ts"] >= ini and (c["real"] or not only_real))


class Bot:
    def __init__(self, cfg, market, broker, tg, state):
        self.cfg, self.market, self.broker, self.tg, self.state = cfg, market, broker, tg, state
        self.tf = TF_MS[cfg.tf]
        self.symbols, self.source = [], ""
        self.lock = asyncio.Lock()
        self.blocked = {}          # símbolo -> vela en la que salió (no reentra)
        self.htf_cache = {}
        self.last_cycle = None
        self.last_info = "aún ninguna"
        self.backtest_running = False
        self.coverage_warned = False

    # ───────── Entradas y salidas ─────────
    async def htf_closes(self, sym):
        ms = TF_MS[self.cfg.trend_tf]
        expected = now_ms() // ms * ms - ms
        cached = self.htf_cache.get(sym)
        if cached and cached[0] == expected:
            return cached[1]
        bars = await self.market.klines(sym, self.cfg.trend_tf, 200)
        closes = [b.c for b in bars]
        if bars and bars[-1].t == expected:
            self.htf_cache[sym] = (expected, closes)
        return closes

    async def evaluate(self, sym, bars):
        """Gestiona la posición abierta. Si hay señal de entrada válida, devuelve el candidato.

        Candidato = (fuerza, símbolo, lado, stop, vela, features). Se abre después, ordenados.
        """
        cfg, i = self.cfg, len(bars) - 1
        b, pos = bars[i], self.state.open.get(sym)
        f = features(bars, i, cfg.params)
        if pos:
            if b.t <= pos["bar"]:
                return None
            # El stop se vigila con el precio en vivo; esto cubre mechas entre dos consultas.
            if stop_crossed(pos["side"], b.h if pos["side"] == "SHORT" else b.l, pos["stop"]):
                await self.close(sym, pos["stop"], "STOP", bar_t=b.t)
            elif f and exit_by_delta(pos["side"], bars, i, f):
                await self.close(sym, b.c, "SALIR", f, bar_t=b.t)
            return None
        if f is None or self.blocked.get(sym) == b.t:
            return None
        if cfg.absorption and ((f.is_top and f.delta < 0) or (f.is_bot and f.delta > 0)):
            donde = "techo" if f.is_top and f.delta < 0 else "suelo"
            await self.tg.send(f"✖️ Absorción en {donde} · <b>{html.escape(sym)}</b> · delta {f.dpct:+.0f}%")
        sig = entry_side(bars, i, f, cfg.direction)
        if not sig or self.state.paused:
            return None
        side, stop = sig
        dist = abs(stop - b.c) / b.c * 100
        if not cfg.stop_min_pct <= dist <= cfg.stop_max_pct:
            log.info("%s %s descartada: stop a %.2f%%", sym, side, dist)
            return None
        if cfg.trend_filter and not trend_ok(side, await self.htf_closes(sym), cfg.trend_ema):
            log.info("%s %s descartada por tendencia %s", sym, side, cfg.trend_tf)
            return None
        return abs(f.dpct) * f.vol_ratio, sym, side, stop, b, f

    async def open(self, sym, side, bar, stop, f):
        cfg = self.cfg
        async with self.lock:
            decimals = int(self.market.contracts.get(sym, {}).get("pricePrecision", 6))
            stop = ceil_to(stop, decimals) if side == "SHORT" else floor_to(stop, decimals)
            entry, real, order = bar.c, False, "Solo señal (entra tú en BingX)"
            if cfg.auto_trade:
                price = (await self.market.last_prices()).get(sym, entry)
                n_real = sum(p["real"] for p in self.state.open.values())
                qty = position_size(price, stop, self.market.contracts.get(sym, {}),
                                    cfg.risk_usdt, cfg.max_notional)
                if stop_crossed(side, price, stop):
                    order = "Sin orden: el precio ya pasó el stop"
                elif n_real >= cfg.max_positions:
                    order = f"Sin orden: máximo {cfg.max_positions} posiciones"
                elif self.state.today_r(only_real=True) <= -cfg.max_day_loss_r:
                    order = f"Sin orden: límite diario de -{cfg.max_day_loss_r:g}R alcanzado"
                elif qty <= 0:
                    order = "Sin orden: tamaño inferior al mínimo de BingX (sube RIESGO_USDT)"
                else:
                    try:
                        status = await self.broker.open(sym, side, qty, stop)
                        entry, real = price, True
                        order = f"{'DEMO' if cfg.demo else 'REAL'}: {fmt(qty)} · {status}"
                    except Exception as e:  # noqa: BLE001
                        order = f"⚠️ Orden fallida: {html.escape(str(e))}"
            self.state.open[sym] = {"side": side, "entry": entry, "stop": stop, "bar": bar.t, "real": real}
            self.state.save()
        dist = abs(stop - entry) / entry * 100
        icon = "🔴" if side == "SHORT" else "🟢"
        cvd = "" if f.cvd is None else f"\nCVD {cfg.params.cvd_len}: {f.cvd:+,.0f}"
        await self.tg.send(
            f"{icon} <b>{side} {html.escape(sym)}</b> · {cfg.tf}\n"
            f"Entrada: <code>{fmt(entry)}</code>\nStop: <code>{fmt(stop)}</code> ({dist:.2f}%)\n"
            f"Delta: {f.dpct:+.0f}% · Volumen x{f.vol_ratio:.1f}{cvd}\n"
            f"Dato: {'Binance' if self.market.uses_binance(sym) else 'BingX'}\n{order}")

    async def close(self, sym, price, reason, f=None, already_closed=False, bar_t=None):
        async with self.lock:
            pos = self.state.open.get(sym)
            if not pos or time.time() - pos.get("fail_ts", 0) < 60:
                return
            note = ""
            if pos["real"] and self.broker:
                try:
                    if already_closed:
                        await self.broker.cancel_stops(sym, pos["side"])
                        note = "\nBingX: posición ya cerrada"
                    else:
                        done = await self.broker.close(sym, pos["side"])
                        note = "\nBingX: cerrada ✅" if done else "\nBingX: ya estaba cerrada"
                except Exception as e:  # noqa: BLE001 - se mantiene y se reintenta
                    pos["fail_ts"] = time.time()
                    await self.tg.send(f"🚨 <b>NO se pudo cerrar {html.escape(sym)}</b>: "
                                       f"{html.escape(str(e))}\nRevísala en BingX.")
                    return
            entry, stop, side = pos["entry"], pos["stop"], pos["side"]
            move = entry - price if side == "SHORT" else price - entry
            cost = self.cfg.fee_pct / 100 * (entry + price)
            risk = abs(stop - entry) or entry * 0.001
            r = (move - cost) / risk
            del self.state.open[sym]
            self.state.closed.append({"sym": sym, "r": r, "ts": time.time(), "real": pos["real"]})
            self.blocked[sym] = bar_t if bar_t is not None else now_ms() // self.tf * self.tf
            self.state.save()
        icon = {"STOP": "🟤 STOP", "SALIR": "🔵 SALIR"}.get(reason, "⚪ " + reason)
        delta = f"\nDelta: {f.dpct:+.0f}%" if f else ""
        await self.tg.send(
            f"<b>{icon} {side} {html.escape(sym)}</b>\n"
            f"Entrada <code>{fmt(entry)}</code> → salida ~<code>{fmt(price)}</code>\n"
            f"Resultado estimado: {move / entry * 100:+.2f}% · {r:+.2f}R neto{delta}{note}")

    # ───────── Bucles ─────────
    async def cycle(self, expected_t):
        t0 = time.time()
        cands, st = [], {"skip": 0, "falta": 0, "full": 0}
        full = set(self.state.open)                  # las posiciones abiertas se vigilan siempre
        if self.cfg.absorption:
            full |= set(self.symbols)
        # Pocas monedas de WebSocket se traen enteras para medir cuántos trades llegan.
        ws_syms = [s for s in self.symbols if not self.market.uses_binance(s) and s not in full]
        full |= set(random.sample(ws_syms, min(5, len(ws_syms))))

        async def one(sym):
            try:
                bars = await self.market.bars(sym, expected_t, full=sym in full)
                if bars is not None and not bars:
                    await asyncio.sleep(2)
                    bars = await self.market.bars(sym, expected_t, full=sym in full)
                if bars is None:
                    st["skip"] += 1
                elif not bars:
                    st["falta"] += 1
                    log.warning("%s: la vela cerrada aún no está disponible", sym)
                else:
                    st["full"] += 1
                    c = await self.evaluate(sym, bars)
                    if c:
                        cands.append(c)
            except Exception:  # noqa: BLE001 - un símbolo no para el resto
                log.exception("Error en %s", sym)

        await asyncio.gather(*(one(s) for s in sorted(set(self.symbols) | set(self.state.open))))
        # Las más fuertes primero: con límite de posiciones se queda con las mejores.
        cands.sort(key=lambda c: c[0], reverse=True)
        if self.cfg.max_signals:
            cands = cands[:self.cfg.max_signals]
        for _, sym, side, stop, b, f in cands:
            await self.open(sym, side, b, stop, f)
        self.last_cycle = time.time()
        self.last_info = (f"{len(self.symbols)} monedas · {st['skip']} descartadas · "
                          f"{st['full']} analizadas · {len(cands)} señales · {self.last_cycle - t0:.1f}s")
        log.info("Vela %s: %s", expected_t, self.last_info)
        cov = self.market.coverage
        if not self.coverage_warned and len(cov) >= 30 and statistics.median(cov) < 0.7:
            self.coverage_warned = True
            await self.tg.send("⚠️ Llegan pocos trades de BingX por WebSocket "
                               f"({statistics.median(cov) * 100:.0f}% del volumen): se pierden señales.")

    async def candle_loop(self):
        while True:
            boundary = (now_ms() // self.tf + 1) * self.tf
            await asyncio.sleep((boundary - now_ms()) / 1000 + self.cfg.close_delay)
            await self.cycle(boundary - self.tf)

    async def watch_once(self, check_positions):
        if not self.state.open:
            return
        abiertas = list(self.state.open.items())     # foto ANTES de consultar BingX
        prices = await self.market.last_prices()
        live = None
        if check_positions and self.broker and any(p["real"] for p in self.state.open.values()):
            live = await self.broker.positions()
        for sym, pos in abiertas:
            price = prices.get(sym)
            if price is None or self.state.open.get(sym) is not pos:
                continue
            if stop_crossed(pos["side"], price, pos["stop"]):
                await self.close(sym, price, "STOP")
            elif live is not None and pos["real"] and (sym, pos["side"]) not in live:
                cerca = abs(price - pos["stop"]) / pos["stop"] < 0.003
                await self.close(sym, pos["stop"] if cerca else price,
                                 "CERRADA EN BINGX (stop o manual)", already_closed=True)

    async def price_loop(self):
        n = 0
        while True:
            await asyncio.sleep(3)
            n += 1
            try:
                await self.watch_once(check_positions=n % 10 == 0)
            except Exception as e:  # noqa: BLE001
                log.warning("Vigilancia de stops: %s", e)

    async def refresh_symbols(self):
        symbols = await self.market.pick_symbols()
        if symbols:
            self.symbols = symbols
            await self.market.set_symbols(set(symbols) | set(self.state.open))

    async def symbol_loop(self):
        while True:
            await asyncio.sleep(max(300.0, self.cfg.refresh_h * 3600))
            try:
                antes = len(self.symbols)
                await self.refresh_symbols()
                if len(self.symbols) != antes:
                    log.info("Lista de monedas: %d → %d", antes, len(self.symbols))
            except Exception as e:  # noqa: BLE001
                log.warning("No se actualizó la lista de monedas: %s", e)

    # ───────── Comandos ─────────
    async def command(self, cmd):
        if cmd == "/estado":
            pos = "\n".join(f"• {p['side']} {s} @ {fmt(p['entry'])} · stop {fmt(p['stop'])}"
                            f"{' (orden)' if p['real'] else ''}" for s, p in self.state.open.items())
            cov = self.market.coverage
            extra = f"\nCobertura trades BingX: {statistics.median(cov) * 100:.0f}%" if cov else ""
            ago = "aún ninguna" if not self.last_cycle else f"hace {time.time() - self.last_cycle:.0f}s"
            await self.tg.send(
                f"{'⏸ PAUSADO' if self.state.paused else '▶️ Activo'} · {self.cfg.tf} · "
                f"{len(self.symbols)} monedas\nDato: {self.source}{extra}\n"
                f"Última vela: {ago}\nÚltimo análisis: {self.last_info}\n"
                f"{pos or 'Sin señales abiertas'}")
        elif cmd == "/stats":
            res = [c["r"] for c in self.state.closed]
            await self.tg.send(f"Hoy: {self.state.today_r():+.1f}R\nHistórico: {backtest.summary(res)}")
        elif cmd == "/pausa":
            self.state.paused = True
            self.state.save()
            await self.tg.send("⏸ Sin nuevas entradas. Las salidas y stops siguen activos.")
        elif cmd == "/reanudar":
            self.state.paused = False
            self.state.save()
            await self.tg.send("▶️ Entradas reanudadas.")
        elif cmd == "/backtest":
            if not self.backtest_running:
                self.backtest_running = True
                asyncio.create_task(self.run_backtest())
        else:
            await self.tg.send("Comandos: /estado /stats /pausa /reanudar /backtest")

    async def run_backtest(self):
        try:
            # El histórico viene de Binance: solo sirven las monedas que existen allí.
            syms = [s.replace("-", "") for s in self.symbols if self.market.uses_binance(s)][:5]
            if not syms:
                await self.tg.send("Backtest no disponible: Binance no es accesible desde este servidor.")
                return
            await self.tg.send("⏳ Backtest de 14 días en marcha (tarda unos minutos)…")
            text = await asyncio.to_thread(backtest.run, self.cfg, syms, 14)
            await self.tg.send(f"<pre>{html.escape(text)}</pre>")
        except Exception as e:  # noqa: BLE001
            await self.tg.send(f"Backtest fallido: {html.escape(str(e))}")
        finally:
            self.backtest_running = False


async def main():
    cfg = Config()
    cfg.validate()
    async with aiohttp.ClientSession() as session:
        market, tg = Market(cfg, session), Telegram(cfg, session)
        broker = Broker(cfg, session) if cfg.auto_trade else None
        state = State(cfg.data_dir)
        bot = Bot(cfg, market, broker, tg, state)
        account = ""
        if broker:
            account = f"\nCuenta {'DEMO' if cfg.demo else 'REAL'}: {await broker.init()}"
        bot.source = await market.init_source()
        await bot.refresh_symbols()
        if not bot.symbols:
            raise SystemExit("No hay símbolos válidos: revisa SYMBOLS")
        n_bin = sum(market.uses_binance(s) for s in bot.symbols)
        await tg.send(
            f"🤖 <b>Delta Bot arrancado</b> · {cfg.tf} · dirección {cfg.direction}\n"
            f"{len(bot.symbols)} monedas ({cfg.symbols}) · Binance {n_bin} · WebSocket BingX "
            f"{len(bot.symbols) - n_bin}\nDato: {bot.source}\n"
            f"Filtro {cfg.trend_tf} EMA{cfg.trend_ema}: {'sí' if cfg.trend_filter else 'no'}\n"
            f"Órdenes: {'ACTIVADAS' if cfg.auto_trade else 'desactivadas (solo señales)'}{account}")
        await asyncio.gather(market.flow.run(), bot.candle_loop(), bot.price_loop(),
                             bot.symbol_loop(), tg.listen(bot.command))


if __name__ == "__main__":
    asyncio.run(main())
