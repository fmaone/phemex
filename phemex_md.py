"""
phemex_md.py  —  Phemex Public Market Data  (klines + spot price)
─────────────────────────────────────────────────────────────────
Shared by bot.py (live signals) and backtest.py (historical data).

• No credentials required — uses Phemex public REST endpoints.
• Always reads from the LIVE public endpoint (api.phemex.com) for the best
  data quality, even when the bot is trading on the testnet/demo venue
  (testnet kline history is sparse and unreliable).

Endpoints (verified against the live API for the USDT-M perpetual BTCUSDT):
    GET /exchange/public/md/v2/kline/last   ?symbol=&resolution=&limit=   (recent, max 1000)
    GET /exchange/public/md/v2/kline/list   ?symbol=&resolution=&from=&to= (range, ~1000/page)

Both return REAL prices (as strings) for USDT-M symbols. A power-of-10
auto-calibration is kept as a safety net for any symbol that returns scaled
integers; for BTCUSDT it resolves to a divisor of 1 (no scaling).

Kline row format:
    [ ts(sec), resolution, lastClose, open, high, low, close, volume, turnover, ... ]
"""

from __future__ import annotations
import time
import requests
import numpy as np
import pandas as pd

# Live public data endpoint (best quality for both backtest + live signals)
PHEMEX_PUBLIC_BASE = "https://api.phemex.com"

# interval label → resolution in seconds
_RES = {
    "1m": 60, "5m": 300, "15m": 900, "30m": 1800,
    "1h": 3600, "4h": 14400, "1d": 86400,
}

_KLINE_LAST = "/exchange/public/md/v2/kline/last"   # most-recent N candles
_KLINE_LIST = "/exchange/public/md/v2/kline/list"   # historical from→to range

_PAGE_MAX   = 1000      # Phemex returns at most 1000 rows per request
_PAGE_PAUSE = 0.3       # seconds between paged requests (public rate limit)
# The /last endpoint only accepts these discrete `limit` values:
_ALLOWED_LIMITS = (5, 10, 50, 100, 500, 1000)


def _snap_limit(limit: int) -> int:
    """Round up to the nearest limit the /last endpoint accepts."""
    for v in _ALLOWED_LIMITS:
        if limit <= v:
            return v
    return _PAGE_MAX


class PhemexMarketData:
    """Public OHLCV fetcher with automatic price-scale calibration."""

    def __init__(self, symbol: str = "BTCUSDT", base: str = PHEMEX_PUBLIC_BASE):
        self.symbol = symbol
        self.base   = base
        self._scale: float | None = None   # price divisor, set on first fetch

    # ── raw requests ─────────────────────────────────────────────
    def _get(self, path: str, params: dict, retries: int = 4) -> list:
        # Phemex code 30001 = transient "please try again later" (rate limit) →
        # retry with exponential backoff. Code 30000 = invalid argument → fail fast.
        last_err = None
        for attempt in range(retries):
            r = requests.get(self.base + path, params=params, timeout=20)
            try:
                j = r.json()
            except ValueError:
                j = {}
            code = j.get("code")
            if r.status_code == 200 and code in (0, None):
                return ((j.get("data") or {}).get("rows", [])) or []
            if code == 30001:                    # rate limited — back off and retry
                last_err = "rate-limited (code 30001)"
                time.sleep(0.5 * (2 ** attempt))
                continue
            r.raise_for_status()
            raise RuntimeError(f"Phemex kline error: {code} {j.get('msg')}")
        raise RuntimeError(f"Phemex kline {path}: {last_err}")

    def _kline_last(self, resolution: int, limit: int) -> list:
        return self._get(_KLINE_LAST, {"symbol": self.symbol,
                                       "resolution": resolution, "limit": _snap_limit(limit)})

    def _kline_list(self, resolution: int, frm: int, to: int) -> list:
        return self._get(_KLINE_LIST, {"symbol": self.symbol,
                                       "resolution": resolution, "from": frm, "to": to})

    # ── price-scale calibration ──────────────────────────────────
    def _calibrate(self, raw_close: float) -> None:
        """Pick a power-of-10 divisor so BTC close lands in [1k, 2M] USD."""
        scale = self._scale or 1.0
        val   = raw_close / scale
        guard = 0
        while val < 1_000 and guard < 15:
            scale /= 10; val = raw_close / scale; guard += 1
        while val > 2_000_000 and guard < 15:
            scale *= 10; val = raw_close / scale; guard += 1
        self._scale = scale

    # ── public API ───────────────────────────────────────────────
    def fetch(self, interval: str, days: int | None = None,
              limit: int = 1000) -> pd.DataFrame:
        """
        Return a DataFrame [ts, open, high, low, close, volume].
        • days set   → paginate back `days` days (for backtests).
        • days None  → most-recent `limit` candles (for live signals).
        """
        if interval not in _RES:
            raise ValueError(f"Unsupported interval: {interval}")
        res  = _RES[interval]
        rows: list = []

        if days:
            now    = int(time.time())
            cursor = now - days * 86400
            seen: set = set()
            first  = True
            while cursor < now:
                if not first:
                    time.sleep(_PAGE_PAUSE)
                first = False
                end   = min(cursor + _PAGE_MAX * res, now)
                batch = self._kline_list(res, cursor, end)
                if not batch:
                    break
                last_ts = max(r[0] for r in batch)
                for row in batch:
                    if row[0] not in seen:
                        seen.add(row[0]); rows.append(row)
                if last_ts <= cursor:     # no forward progress — stop
                    break
                cursor = last_ts + res
        else:
            rows = self._kline_last(res, limit)

        if not rows:
            return pd.DataFrame(columns=["ts", "open", "high", "low", "close", "volume"])

        rows.sort(key=lambda r: r[0])
        if self._scale is None:
            self._calibrate(float(rows[-1][6]))   # index 6 = close
        s = self._scale

        data = [{
            "ts":     r[0],
            "open":   float(r[3]) / s,
            "high":   float(r[4]) / s,
            "low":    float(r[5]) / s,
            "close":  float(r[6]) / s,
            "volume": float(r[7]),     # relative volume only — scale irrelevant
        } for r in rows]

        df = pd.DataFrame(data)
        df["ts"] = pd.to_datetime(df["ts"], unit="s", utc=True)
        return df[["ts", "open", "high", "low", "close", "volume"]].copy()

    def price(self) -> float:
        """Latest BTC price (close of the most-recent 1m candle)."""
        rows = self._kline_last(_RES["1m"], limit=1)
        if not rows:
            return 0.0
        rows.sort(key=lambda r: r[0])
        if self._scale is None:
            self._calibrate(float(rows[-1][6]))
        return float(rows[-1][6]) / self._scale


# ═══════════════════════════════════════════════════════════════════════════════
#  MINUTE BOOK  —  1m drill index for precise intrabar SL/TP fill resolution
# ═══════════════════════════════════════════════════════════════════════════════
class MinuteBook:
    """
    Maps a 15m bar to its 1-minute candles so a backtest can resolve which of
    several price levels (stop / take-profits) was touched FIRST inside a bar.
    """
    def __init__(self, d1m: "pd.DataFrame | None"):
        if d1m is None or d1m.empty:
            self.ok = False
            return
        self.ok   = True
        # resolution-independent unix seconds (CSV loads as datetime64[us] in pandas 2.x)
        self.ts   = d1m["ts"].values.astype("datetime64[s]").astype("int64")
        self.high = d1m["high"].to_numpy()
        self.low  = d1m["low"].to_numpy()

    def slice(self, bar_ts_sec: int):
        s = np.searchsorted(self.ts, bar_ts_sec, "left")
        e = np.searchsorted(self.ts, bar_ts_sec + 900, "left")
        return s, e
