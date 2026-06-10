"""
backtest.py  —  Keltner ATR Momentum strategy  |  backtest + dashboard
═══════════════════════════════════════════════════════════════════════════════
The deployed strategy (regime-robust over 2 years / all market conditions):

ENTRY : Keltner ATR-breakout trend-line flip  (EMA(period) ± mult*ATR), gated by
        an ADX regime filter (only trade when ADX >= min — skip chop).
EXIT  : 4 partial take-profits at ATR multiples [1,2,3.5,5]*tp_scale*ATR
        (exit 30/30/15/15%, 10% rides), ATR stop = entry ∓ sl_mult*ATR,
        reverse on the opposite signal.
FILL  : when a 15m bar spans more than one level, drill into its 1-minute
        candles to resolve which was hit first (stop-first within a 1m candle).

Default config (Keltner 20/2.5, SL 1.5xATR, TP x1.0, ADX>=18, 50% sizing).
"""
from __future__ import annotations
from pathlib import Path
import numpy as np
import pandas as pd

from phemex_md import MinuteBook, PhemexMarketData
from strategy import (compute_signals_atr, compute_adx, compute_atr,
                      trend_weekend_filter, TP_ATR, TP_FRAC)

ROOT     = Path(__file__).parent
DATA_DIR = ROOT / "data"
F_15M = DATA_DIR / "btc_15m.csv"
F_1M  = DATA_DIR / "btc_1m.csv"

LEVERAGE   = 20
INITIAL    = 1000.0
CACHE_DAYS = 730        # the 15m cache holds 2 years; the period selector slices it


# ── Data ─────────────────────────────────────────────────────────────────────
def load():
    d15 = pd.read_csv(F_15M); d15["ts"] = pd.to_datetime(d15["ts"], utc=True)
    d1m = None
    if F_1M.exists():
        d1m = pd.read_csv(F_1M); d1m["ts"] = pd.to_datetime(d1m["ts"], utc=True)
    return d15, d1m


# ── Event ordering within one 15m bar (uses 1m when ambiguous) ───────────────
def _events_long(mbook, ts_sec, lo15, hi15, sl, tps, hit):
    pend = [k for k in range(4) if not hit[k] and hi15 >= tps[k]]
    sl_in = lo15 <= sl
    if not pend and not sl_in:        return []
    if sl_in and not pend:            return [("SL", -1)]
    if pend and not sl_in:            return [("TP", k) for k in sorted(pend)]
    if not mbook.ok:                  return [("SL", -1)]
    s, e = mbook.slice(int(ts_sec)); ev = []; ptr = min(pend)
    for m in range(s, e):
        if mbook.low[m] <= sl:        ev.append(("SL", -1)); return ev
        while ptr < 4 and not hit[ptr] and mbook.high[m] >= tps[ptr]:
            ev.append(("TP", ptr)); ptr += 1
    ev.append(("SL", -1)); return ev


def _events_short(mbook, ts_sec, lo15, hi15, sl, tps, hit):
    pend = [k for k in range(4) if not hit[k] and lo15 <= tps[k]]
    sl_in = hi15 >= sl
    if not pend and not sl_in:        return []
    if sl_in and not pend:            return [("SL", -1)]
    if pend and not sl_in:            return [("TP", k) for k in sorted(pend)]
    if not mbook.ok:                  return [("SL", -1)]
    s, e = mbook.slice(int(ts_sec)); ev = []; ptr = min(pend)
    for m in range(s, e):
        if mbook.high[m] >= sl:       ev.append(("SL", -1)); return ev
        while ptr < 4 and not hit[ptr] and mbook.low[m] <= tps[ptr]:
            ev.append(("TP", ptr)); ptr += 1
    ev.append(("SL", -1)); return ev


# ── Simulation (ATR stop + ATR TP ladder + reversal) ─────────────────────────
def simulate(d15, buy, sell, mbook, sl_mult, tp_scale, atr,
             leverage=LEVERAGE, initial=INITIAL, i0=0, i1=None,
             record=False, position_pct=1.0):
    """SL = entry ∓ sl_mult*ATR ; TP ladder = entry ± TP_ATR*tp_scale*ATR."""
    h = d15["high"].to_numpy(); l = d15["low"].to_numpy(); c = d15["close"].to_numpy()
    # resolution-independent unix seconds (CSV loads as datetime64[us] in pandas 2.x)
    ts_sec = d15["ts"].values.astype("datetime64[s]").astype("int64")
    ts_dt  = d15["ts"].to_numpy()
    dates  = d15["ts"].dt.date.to_numpy()
    n = len(c)
    if i1 is None:
        i1 = n
    tp_atr = TP_ATR * tp_scale

    balance = peak = initial
    max_dd = 0.0
    pos = 0; E = 0.0; capital = 0.0; sl = 0.0
    tps = np.zeros(4); hit = [False]*4; remaining = 0.0; trade_gain = 0.0
    t_entry_idx = 0
    parts = []; trades = []; trade_log = []

    def book(frac, ret, idx):
        nonlocal balance, peak, max_dd, trade_gain
        gain = capital * leverage * frac * ret
        balance += gain; trade_gain += gain
        peak = max(peak, balance)
        if peak > 0:
            max_dd = max(max_dd, (peak - balance) / peak)
        parts.append((dates[idx], gain))

    def open_pos(direction, idx):
        nonlocal pos, E, capital, sl, tps, hit, remaining, trade_gain, t_entry_idx
        pos = direction; E = c[idx]; capital = balance * position_pct; trade_gain = 0.0
        hit = [False]*4; remaining = 1.0; t_entry_idx = idx
        a = atr[idx]
        if direction == 1:
            sl = E - sl_mult * a; tps = E + tp_atr * a
        else:
            sl = E + sl_mult * a; tps = E - tp_atr * a

    def record_trade(exit_idx, exit_price, tag):
        trades.append((pos, trade_gain))
        if record:
            pnl = trade_gain / (capital * leverage) if capital else 0.0
            trade_log.append({
                "dir":         "long" if pos == 1 else "short",
                "entry_price": float(E), "exit_price": float(exit_price),
                "entry_unix":  int(ts_sec[t_entry_idx]), "exit_unix": int(ts_sec[exit_idx]),
                "entry_ts":    pd.Timestamp(ts_dt[t_entry_idx]).isoformat(),
                "exit_ts":     pd.Timestamp(ts_dt[exit_idx]).isoformat(),
                "date":        dates[exit_idx], "month": pd.Timestamp(ts_dt[exit_idx]).strftime("%b %Y"),
                "pnl":         pnl, "lev_pnl": pnl * leverage,
                # label by NET outcome: a trade that banked partial TPs and ended
                # positive is a win ("TP"), even if the final 10% closed on the stop.
                "gain":        trade_gain,
                "exit":        ("TP" if trade_gain > 0 else tag),
                "balance":     balance,
            })

    def close_rest(price, idx, tag):
        nonlocal pos, remaining
        ret = (price - E)/E if pos == 1 else (E - price)/E
        book(remaining, ret, idx)
        record_trade(idx, price, tag)
        remaining = 0.0; pos = 0

    for i in range(i0, i1):
        if pos != 0:
            ev = _events_long(mbook, ts_sec[i], l[i], h[i], sl, tps, hit) if pos == 1 \
                 else _events_short(mbook, ts_sec[i], l[i], h[i], sl, tps, hit)
            for kind, k in ev:
                if kind == "TP":
                    ret = (tps[k]-E)/E if pos == 1 else (E-tps[k])/E
                    book(TP_FRAC[k], ret, i); hit[k] = True; remaining -= TP_FRAC[k]
                else:
                    ret = (sl-E)/E if pos == 1 else (E-sl)/E
                    book(remaining, ret, i)
                    record_trade(i, sl, "SL"); remaining = 0.0; pos = 0
                    break

        if buy[i]:
            if pos == -1: close_rest(c[i], i, "REV")
            if pos == 0:  open_pos(1, i)
        elif sell[i]:
            if pos == 1:  close_rest(c[i], i, "REV")
            if pos == 0:  open_pos(-1, i)

    m = _metrics(parts, trades, balance, initial, max_dd)
    if record:
        m["trade_log"] = trade_log
        m["initial"]   = initial
    return m


def _metrics(parts, trades, balance, initial, max_dd):
    if not trades:
        return {"trades": 0}
    pdf = pd.DataFrame(parts, columns=["date", "gain"])
    d_ret = pdf.groupby("date")["gain"].sum() / initial
    sharpe = float(d_ret.mean() / d_ret.std() * np.sqrt(252)) if d_ret.std() > 0 else 0.0
    tdf = pd.DataFrame(trades, columns=["dir", "gain"])
    wins = tdf["gain"] > 0
    gw = tdf.loc[wins, "gain"].sum(); gl = abs(tdf.loc[~wins, "gain"].sum())
    longs = tdf[tdf["dir"] == 1]; shorts = tdf[tdf["dir"] == -1]
    return {
        "trades": len(tdf), "win_rate": float(wins.mean()),
        "roi": (balance - initial)/initial, "end_bal": balance,
        "pf": (gw/gl) if gl else 999.0, "sharpe": sharpe, "max_dd": max_dd,
        "longs": len(longs), "shorts": len(shorts),
    }


# ── Dashboard summary / chart / monthly builders ─────────────────────────────
def build_summary(tdf, balance, initial, max_dd, leverage) -> dict:
    if tdf.empty:
        return {}
    wins   = tdf["pnl"] > 0
    losses = tdf["pnl"] < 0
    total  = len(tdf)
    wr     = float(wins.mean())
    roi    = (balance - initial) / initial
    gw     = tdf.loc[wins,   "gain"].sum()
    gl     = abs(tdf.loc[losses, "gain"].sum())
    pf     = gw / gl if gl else 999.0
    avg_w  = float(tdf.loc[wins,   "pnl"].mean()) if wins.any()   else 0
    avg_l  = float(tdf.loc[losses, "pnl"].mean()) if losses.any() else 0
    d_ret  = tdf.groupby("date")["gain"].sum() / initial
    sharpe = float(d_ret.mean() / d_ret.std() * np.sqrt(252)) if d_ret.std() > 0 else 0
    monthly_rois = []
    for month in tdf["month"].unique():
        g    = tdf[tdf["month"] == month]
        mst  = g["balance"].iloc[0] - g["gain"].iloc[0]
        if mst > 0:
            monthly_rois.append((g["balance"].iloc[-1] - mst) / mst)
    avg_monthly = float(np.mean(monthly_rois)) if monthly_rois else 0
    longs  = tdf[tdf["dir"] == "long"]; shorts = tdf[tdf["dir"] == "short"]
    return {
        "total_trades": total, "win_rate": wr, "roi": float(roi),
        "profit_factor": float(pf), "sharpe": float(sharpe), "max_drawdown": float(max_dd),
        "avg_monthly": avg_monthly, "start_balance": float(initial), "end_balance": float(balance),
        "avg_win": avg_w, "avg_loss": avg_l, "longs": int(len(longs)), "shorts": int(len(shorts)),
        "long_wr":  float((longs["pnl"]  > 0).mean()) if len(longs)  else 0,
        "short_wr": float((shorts["pnl"] > 0).mean()) if len(shorts) else 0,
        "start_date": str(tdf["date"].min()), "end_date": str(tdf["date"].max()),
        "leverage": leverage,
    }


def build_chart_data(df_15m, tdf, leverage) -> tuple:
    if df_15m["ts"].dt.tz is None:
        df_15m = df_15m.copy(); df_15m["ts"] = df_15m["ts"].dt.tz_localize("UTC")
    ohlcv = [{"time": int(r["ts"].timestamp()), "open": float(r["open"]), "high": float(r["high"]),
              "low": float(r["low"]), "close": float(r["close"])} for _, r in df_15m.iterrows()]
    markers = []
    if not tdf.empty:
        color_exit = {"TP": "#00d185", "SL": "#ff3b5c", "REV": "#f5a623"}
        for _, t in tdf.iterrows():
            d = t["dir"]; lp = t["pnl"] * leverage
            markers.append({"time": int(t["entry_unix"]),
                "position": "belowBar" if d == "long" else "aboveBar",
                "color": "#00d185" if d == "long" else "#ff3b5c",
                "shape": "arrowUp" if d == "long" else "arrowDown",
                "text": f"{'LONG' if d=='long' else 'SHORT'} ${t['entry_price']:,.0f}"})
            markers.append({"time": int(t["exit_unix"]),
                "position": "aboveBar" if d == "long" else "belowBar",
                "color": color_exit.get(t["exit"], "#8892a4"), "shape": "circle",
                "text": f"{t['exit']} {lp:+.1%}"})
    markers.sort(key=lambda x: x["time"])
    return ohlcv, markers


def build_monthly(tdf) -> list:
    rows = []
    if tdf.empty:
        return rows
    for month in tdf["month"].unique():
        g    = tdf[tdf["month"] == month]
        mst  = g["balance"].iloc[0] - g["gain"].iloc[0]
        rows.append({
            "month": month, "roi": float((g["balance"].iloc[-1] - mst) / mst) if mst > 0 else 0,
            "win_rate": float((g["pnl"] > 0).mean()), "trades": int(len(g)),
            "longs": int((g["dir"] == "long").sum()), "shorts": int((g["dir"] == "short").sum()),
        })
    return rows


# ── Dashboard adapter (used by app.py) ───────────────────────────────────────
def run_for_dashboard(settings: dict, refresh: bool = False) -> dict:
    """Run the Keltner ATR strategy and return the JSON shape the dashboard expects."""
    kp   = int(settings.get("kelt_period", 20))
    km   = float(settings.get("kelt_mult", 2.5))
    slm  = float(settings.get("atr_sl_mult", 1.5))
    txs  = float(settings.get("atr_tp_scale", 1.0))
    adxm = float(settings.get("adx_min", 18))
    ethr = float(settings.get("ema_trend_thr", 0.5))   # EMA200 trend-alignment filter
    swk  = bool(settings.get("skip_weekend", True))
    pos  = float(settings.get("position_pct", 0.5))
    lev  = int(settings.get("leverage", settings.get("backtest_lev", 10)))
    days = int(settings.get("days", 180))            # backtest WINDOW (sliced from cache)

    # The cache always holds the full 2 years; the period selector just slices it.
    md = PhemexMarketData("BTCUSDT")
    if refresh or not F_15M.exists():
        d15 = md.fetch("15m", days=CACHE_DAYS); d15.to_csv(F_15M, index=False)
    else:
        d15 = pd.read_csv(F_15M); d15["ts"] = pd.to_datetime(d15["ts"], utc=True)
    d1m = None
    if F_1M.exists():
        d1m = pd.read_csv(F_1M); d1m["ts"] = pd.to_datetime(d1m["ts"], utc=True)

    # Indicators on the FULL cache (correct warmup); backtest only the last `days`.
    mbook = MinuteBook(d1m)
    atr   = compute_atr(d15)
    buy, sell = compute_signals_atr(d15, kp, km)          # Keltner ATR-breakout entries
    if ethr or swk:                                        # EMA200 trend + weekend filter
        buy, sell = trend_weekend_filter(d15, buy, sell, ethr, swk)
    if adxm:                                               # ADX regime filter — skip chop
        keep = compute_adx(d15) >= adxm
        buy, sell = buy & keep, sell & keep
    n = len(d15); i0 = max(0, n - days * 96)              # 96 fifteen-min bars per day
    m = simulate(d15, buy, sell, mbook, slm, txs, atr,
                 leverage=lev, initial=1000.0, record=True, position_pct=pos, i0=i0)

    tdf = pd.DataFrame(m.get("trade_log", []))
    summary = build_summary(tdf, m["end_bal"], m["initial"], m["max_dd"], lev) if not tdf.empty else {}
    d15_win = d15.iloc[i0:].reset_index(drop=True)        # chart only the selected window
    ohlcv, markers = build_chart_data(d15_win, tdf, lev)
    monthly = build_monthly(tdf)

    trades = []
    if not tdf.empty:
        for _, t in tdf.iterrows():
            trades.append({
                "date":        str(t["date"]),
                "dir":         t["dir"],
                "entry_price": float(t["entry_price"]),
                "exit_price":  float(t["exit_price"]),
                "exit_type":   t["exit"],
                "pnl":         float(t["pnl"]),
                "lev_pnl":     float(t["lev_pnl"]),
                "balance":     float(t["balance"]),
            })
    return {"ohlcv": ohlcv, "markers": markers, "summary": summary,
            "monthly": monthly, "trades": trades}


if __name__ == "__main__":
    import json, os
    s = json.load(open(ROOT / "settings.json")) if os.path.exists(ROOT / "settings.json") else {}
    r = run_for_dashboard(s, refresh=False)["summary"]
    if r:
        print(f"Keltner ATR backtest ({r['start_date']} -> {r['end_date']}, {r['leverage']}x): "
              f"ROI {r['roi']*100:+.0f}%  WR {r['win_rate']*100:.0f}%  Sharpe {r['sharpe']:.2f}  "
              f"MaxDD {r['max_drawdown']*100:.0f}%  trades {r['total_trades']}")
