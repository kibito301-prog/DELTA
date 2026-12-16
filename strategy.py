"""Lógica del indicador Pine "Delta 1m · Entrada y Salida", portada a Python."""
from dataclasses import dataclass


@dataclass
class Bar:
    t: int          # apertura en ms
    o: float
    h: float
    l: float
    c: float
    vol: float      # volumen de la fuente de flujo
    delta: object   # float (compras agresivas - ventas agresivas) o None si no hay dato


@dataclass
class Params:
    thr: float = 30.0      # Delta fuerte (% del volumen)
    vol_mult: float = 1.2  # Volumen mínimo (x media de 20)
    look_hl: int = 20      # Techo / suelo de N velas
    zone_bars: int = 5     # El techo sigue válido N velas
    cvd_len: int = 60      # CVD: suma de N velas


@dataclass
class Features:
    dpct: float
    vol_ratio: float
    delta: float
    is_top: bool
    is_bot: bool
    top_recent: bool
    bot_recent: bool
    recent_high: float
    recent_low: float
    buy_strong: bool
    sell_strong: bool
    cvd: object


def min_bars(p: Params) -> int:
    return max(p.look_hl + p.zone_bars, 20) + 2


def _is_top(bars, j, n):
    return bars[j].h >= max(b.h for b in bars[j - n + 1:j + 1])


def _is_bot(bars, j, n):
    return bars[j].l <= min(b.l for b in bars[j - n + 1:j + 1])


def features(bars, i, p: Params):
    """Valores de la vela cerrada i. None si falta historia o el delta de esa vela."""
    if i < min_bars(p) - 1 or bars[i].delta is None:
        return None
    b = bars[i]
    dpct = b.delta / b.vol * 100 if b.vol > 0 else 0.0
    sma = sum(x.vol for x in bars[i - 19:i + 1]) / 20
    ratio = b.vol / sma if sma > 0 else 0.0
    vol_ok = sma > 0 and b.vol >= sma * p.vol_mult
    zone = range(i - p.zone_bars, i + 1)
    cvd = None
    if i + 1 >= p.cvd_len:
        ventana = [x.delta for x in bars[i + 1 - p.cvd_len:i + 1]]
        if all(d is not None for d in ventana):
            cvd = sum(ventana)
    return Features(
        dpct=dpct, vol_ratio=ratio, delta=b.delta,
        is_top=_is_top(bars, i, p.look_hl), is_bot=_is_bot(bars, i, p.look_hl),
        top_recent=any(_is_top(bars, j, p.look_hl) for j in zone),
        bot_recent=any(_is_bot(bars, j, p.look_hl) for j in zone),
        recent_high=max(bars[j].h for j in zone),
        recent_low=min(bars[j].l for j in zone),
        buy_strong=dpct >= p.thr and vol_ok,
        sell_strong=dpct <= -p.thr and vol_ok,
        cvd=cvd,
    )


def could_signal(delta, vol, sma, p: Params, direction: str) -> bool:
    """Condición NECESARIA de entrada (delta fuerte y, si hay media, volumen).

    Solo usa delta y volumen de la última vela, así que permite descartar una moneda
    sin pedir sus velas de precio. Nunca descarta algo que entry_side aceptaría.
    """
    if delta is None or vol <= 0:
        return False
    if sma is not None and not (sma > 0 and vol >= sma * p.vol_mult):
        return False
    dpct = delta / vol * 100
    return ((direction in ("short", "both") and dpct <= -p.thr)
            or (direction in ("long", "both") and dpct >= p.thr))


def entry_side(bars, i, f: Features, direction: str):
    """Devuelve ('SHORT'|'LONG', stop) o None."""
    b, prev = bars[i], bars[i - 1]
    if direction in ("short", "both") and f.top_recent and f.sell_strong and b.c < prev.l:
        return "SHORT", f.recent_high
    if direction in ("long", "both") and f.bot_recent and f.buy_strong and b.c > prev.h:
        return "LONG", f.recent_low
    return None


def exit_by_delta(side: str, bars, i, f: Features) -> bool:
    """Salida "SALIR": delta fuerte en contra que rompe la vela anterior."""
    b, prev = bars[i], bars[i - 1]
    if side == "SHORT":
        return f.buy_strong and b.c > prev.h
    return f.sell_strong and b.c < prev.l


def stop_crossed(side: str, price: float, stop: float) -> bool:
    return price > stop if side == "SHORT" else price < stop


def ema(values, n):
    if len(values) < n:
        return None
    k = 2 / (n + 1)
    e = sum(values[:n]) / n
    for v in values[n:]:
        e += k * (v - e)
    return e


def trend_ok(side: str, closes_htf, n: int) -> bool:
    """SHORT solo bajo la EMA del marco mayor; LONG solo por encima."""
    e = ema(closes_htf, n)
    if e is None:
        return False
    return closes_htf[-1] < e if side == "SHORT" else closes_htf[-1] > e
