"""
strategy.py  —  Keltner ATR Momentum  (entry logic, shared by bot + backtest)
═══════════════════════════════════════════════════════════════════════════════
ENTRY : Keltner (ATR) breakout trend-line flip.
  Bands  = EMA(period) ± mult*ATR(14)
  signal = +1 if close>upper, -1 if close<lower, else 0
  TrendLine ratchets: +1 -> max(low,prev); -1 -> min(high,prev); 0 -> hold
  iTrend = +1 if TrendLine rose, -1 if it fell, else hold
  LONG when iTrend flips -1 -> +1   |   SHORT when iTrend flips +1 -> -1
  ADX>=min regime filter (compute_adx) — only trade strong trends, skip chop.

EXIT (handled by the caller): ATR stop (entry∓sl_mult*ATR), 4 partial ATR
  take-profits (TP_ATR*tp_scale*ATR, exit 30/30/15/15%, 10% rides), reverse on
  the opposite signal.

Deployed config (regime-robust, BTC 15m, 2y): Keltner 20/2.5, SL 1.5xATR,
TP-scale 1.0, ADX>=18.
"""

from __future__ import annotations
import numpy as np
import pandas as pd

TP_ATR  = np.array([1.0, 2.0, 3.5, 5.0])          # TP ladder in ATR units
TP_FRAC = np.array([0.30, 0.30, 0.15, 0.15])      # exit fractions (10% rides)


def _flip_signals(close, high, low, upper, lower):
    """Trend-line ratchet + iTrend flip given breakout bands. Returns (buy, sell)."""
    n = len(close)
    buy  = np.zeros(n, dtype=bool)
    sell = np.zeros(n, dtype=bool)
    TL = 0.0
    it_prev = 0
    for i in range(n):
        if np.isnan(upper[i]):
            continue
        bbs = 1 if close[i] > upper[i] else (-1 if close[i] < lower[i] else 0)
        if bbs == 1:
            t = max(low[i], TL)
        elif bbs == -1:
            t = min(high[i], TL) if TL != 0.0 else high[i]
        else:
            t = TL
        it = 1 if t > TL else (-1 if t < TL else it_prev)
        if it_prev == -1 and it == 1:
            buy[i] = True
        elif it_prev == 1 and it == -1:
            sell[i] = True
        TL = t
        it_prev = it
    return buy, sell


def compute_atr(d15: pd.DataFrame, length: int = 14) -> np.ndarray:
    """Wilder ATR (volatility) — drives the Keltner bands and ATR stops/targets."""
    h = d15["high"].to_numpy(); l = d15["low"].to_numpy(); c = d15["close"].to_numpy()
    n = len(c); tr = np.zeros(n)
    for i in range(1, n):
        tr[i] = max(h[i]-l[i], abs(h[i]-c[i-1]), abs(l[i]-c[i-1]))
    tr[0] = h[0] - l[0]
    return pd.Series(tr).ewm(alpha=1/length, adjust=False).mean().to_numpy()


def compute_adx(d15: pd.DataFrame, length: int = 14) -> np.ndarray:
    """Wilder ADX (trend-strength) — regime filter: only trade when ADX >= min."""
    h = d15["high"].to_numpy(); l = d15["low"].to_numpy(); c = d15["close"].to_numpy()
    n = len(c); tr = np.zeros(n); pdm = np.zeros(n); mdm = np.zeros(n)
    for i in range(1, n):
        up = h[i] - h[i-1]; dn = l[i-1] - l[i]
        pdm[i] = up if (up > dn and up > 0) else 0.0
        mdm[i] = dn if (dn > up and dn > 0) else 0.0
        tr[i]  = max(h[i]-l[i], abs(h[i]-c[i-1]), abs(l[i]-c[i-1]))
    rma = lambda x: pd.Series(x).ewm(alpha=1/length, adjust=False).mean().to_numpy()
    atr = np.where(rma(tr) == 0, np.nan, rma(tr))
    pdi = 100 * rma(pdm) / atr; mdi = 100 * rma(mdm) / atr
    s = np.where((pdi + mdi) == 0, np.nan, pdi + mdi)
    return rma(np.nan_to_num(100 * np.abs(pdi - mdi) / s))


def compute_signals_atr(d15: pd.DataFrame, period: int, mult: float, atr_length: int = 14):
    """Keltner (ATR) breakout trend-flip. Bands = EMA(period) ± mult*ATR. Returns (buy, sell)."""
    close = d15["close"].to_numpy()
    ema = pd.Series(close).ewm(span=period, adjust=False).mean().to_numpy()
    atr = compute_atr(d15, atr_length)
    upper = ema + mult * atr
    lower = ema - mult * atr
    upper[:period] = np.nan; lower[:period] = np.nan      # warmup
    return _flip_signals(close, d15["high"].to_numpy(), d15["low"].to_numpy(), upper, lower)


def trend_weekend_filter(d15: pd.DataFrame, buy, sell, ema_thr: float = 0.5,
                         skip_weekend: bool = True, ema_period: int = 200):
    """Keep only trades aligned with the EMA200 trend (price > ema_thr% beyond it in
    the trade direction) and off weekends. Cuts the counter-trend losers."""
    c = d15["close"].to_numpy()
    ema = pd.Series(c).ewm(span=ema_period, adjust=False).mean().to_numpy()
    up = (c - ema) / c * 100
    b = buy & (up > ema_thr)
    s = sell & (-up > ema_thr)
    if skip_weekend:
        wd = (d15["ts"].dt.dayofweek <= 4).to_numpy()
        b = b & wd; s = s & wd
    return b, s


def tp_ladder_atr(entry: float, side: str, atr: float, tp_scale: float):
    """The 4 take-profit prices in ATR units (TP_ATR * tp_scale * ATR)."""
    d = TP_ATR * tp_scale * atr
    arr = entry + d if side == "long" else entry - d
    return [float(x) for x in arr]


def latest_signal_keltner(d15: pd.DataFrame, period: int, mult: float,
                          adx_min: float = 0, ema_thr: float = 0.0,
                          skip_weekend: bool = False) -> dict | None:
    """Live signal for the Keltner ATR-breakout entry on the last completed bar (index -2),
    gated by ADX, the EMA200 trend-alignment filter, and a weekend skip."""
    if len(d15) < period + 3:
        return None
    buy, sell = compute_signals_atr(d15, period, mult)
    if ema_thr or skip_weekend:
        buy, sell = trend_weekend_filter(d15, buy, sell, ema_thr, skip_weekend)
    i = len(d15) - 2
    if adx_min and not (compute_adx(d15)[i] >= adx_min):
        return None
    bar_ts = d15["ts"].iloc[i]
    if buy[i]:
        return {"side": "long", "bar_ts": bar_ts}
    if sell[i]:
        return {"side": "short", "bar_ts": bar_ts}
    return None
