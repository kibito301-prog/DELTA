"""Backtest con datos reales de Binance Futures (incluyen volumen taker = delta real).

    python backtest.py --symbols BTCUSDT,ETHUSDT,SOLUSDT --days 30

Compara 1m / 3m / 5m, con y sin filtro de tendencia, descontando comisión y deslizamiento.
"""
import argparse
import csv
import datetime as dt
import io
import urllib.error
import urllib.request
import zipfile

from config import TF_MS, Config
from strategy import Bar, entry_side, exit_by_delta, features, min_bars, trend_ok

ARCHIVE = "https://data.binance.vision/data/futures/um/daily/klines"


def parse_csv(text):
    out = []
    for r in csv.reader(io.StringIO(text)):
        if not r or not r[0].isdigit():
            continue                                  # cabecera
        vol = float(r[5])
        out.append(Bar(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]),
                       vol, 2 * float(r[9]) - vol))
    return out


def download(symbol, tf, days):
    bars, hoy = [], dt.datetime.now(dt.timezone.utc).date()
    for n in range(days, 0, -1):
        d = hoy - dt.timedelta(days=n)
        url = f"{ARCHIVE}/{symbol}/{tf}/{symbol}-{tf}-{d}.zip"
        try:
            with urllib.request.urlopen(url, timeout=30) as r:
                z = zipfile.ZipFile(io.BytesIO(r.read()))
        except urllib.error.HTTPError as e:
            if e.code == 404:
                continue
            raise
        bars += parse_csv(z.read(z.namelist()[0]).decode())
    return bars


def simulate(bars, cfg, tf, use_trend, slippage_pct=0.02):
    """Lista de resultados en R (netos). Entrada al cierre de la vela de señal."""
    p, htf_ms = cfg.params, TF_MS[cfg.trend_tf]
    cost = (cfg.fee_pct + slippage_pct) / 100
    htf_closes, htf_bucket, last_close = [], None, None
    trades, pos = [], None
    for i, b in enumerate(bars):
        bucket = b.t - b.t % htf_ms
        if htf_bucket is not None and bucket != htf_bucket:
            htf_closes.append(last_close)
        htf_bucket, last_close = bucket, b.c
        if (b.t + TF_MS[tf]) % htf_ms == 0:           # la vela mayor cierra con esta
            htf_closes.append(b.c)
            htf_bucket = None
        if i < min_bars(p):
            continue
        f = features(bars, i, p)
        if f is None:
            continue
        if pos:
            side, entry, stop = pos
            price = None
            if side == "SHORT" and b.h > stop:
                price = max(stop, b.o)
            elif side == "LONG" and b.l < stop:
                price = min(stop, b.o)
            elif exit_by_delta(side, bars, i, f):
                price = b.c
            if price is not None:
                move = entry - price if side == "SHORT" else price - entry
                trades.append((move - cost * (entry + price)) / abs(stop - entry))
                pos = None
            continue                                  # como en Pine: no reentra en la misma vela
        sig = entry_side(bars, i, f, cfg.direction)
        if not sig:
            continue
        side, stop = sig
        dist = abs(stop - b.c) / b.c * 100
        if not cfg.stop_min_pct <= dist <= cfg.stop_max_pct:
            continue
        if use_trend and not trend_ok(side, htf_closes[-200:], cfg.trend_ema):
            continue
        pos = (side, b.c, stop)
    return trades


def summary(trades):
    if not trades:
        return "0 ops"
    gan = sum(t for t in trades if t > 0)
    per = -sum(t for t in trades if t < 0)
    pf = gan / per if per else float("inf")
    wins = sum(t > 0 for t in trades) / len(trades) * 100
    return (f"{len(trades)} ops · acierto {wins:.0f}% · media {sum(trades) / len(trades):+.2f}R"
            f" · total {sum(trades):+.1f}R · PF {pf:.2f}")


def run(cfg, symbols, days, tfs=("1m", "3m", "5m")):
    lines = [f"Backtest {days} días · {', '.join(symbols)} · dirección {cfg.direction}"]
    for tf in tfs:
        results = {True: [], False: []}
        velas = 0
        for sym in symbols:
            bars = download(sym, tf, days)
            velas += len(bars)
            for use_trend in results:
                results[use_trend] += simulate(bars, cfg, tf, use_trend)
        if not velas:
            lines.append(f"{tf}: sin datos")
            continue
        lines.append(f"{tf} sin filtro : {summary(results[False])}")
        lines.append(f"{tf} con filtro : {summary(results[True])}")
    lines.append("R = lo arriesgado por operación. Neto de comisión y deslizamiento.")
    return "\n".join(lines)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", default="BTCUSDT,ETHUSDT,SOLUSDT")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--tfs", default="1m,3m,5m")
    a = ap.parse_args()
    print(run(Config(), a.symbols.upper().split(","), a.days, a.tfs.split(",")))
