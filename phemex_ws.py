"""
phemex_ws.py  —  Phemex WebSocket Live Feed  (real-time klines + trades + account)
═══════════════════════════════════════════════════════════════════════════════
Replaces REST polling for live trading. Two engines:

  PhemexWSData     public market data — USDT-M perpetual channels (the `_p` suffix):
                     • kline_p.subscribe [symbol, 900]  -> 15m OHLCV, snapshot + live
                     • trade_p.subscribe [symbol]       -> tick-by-tick last price
                   Seeds history over REST (enough bars to warm up EMA200/ATR/ADX),
                   then keeps the candle buffer current from the socket and fires a
                   "bar closed" event at the close of every 15m candle.

  PhemexWSPrivate  account-order-position stream (aop_p) — real-time fills/position.
                   Credential-gated; the bot falls back to REST reconciliation if it
                   cannot authenticate, so correctness never depends on it.

Verified message formats (live, BTCUSDT):
  kline_p : {"kline_p":[[ts, 900, prevClose, open, high, low, close, vol, turn], ...]}
            -> real decimal prices (no scaling for USDT-M)
  trades_p: {"trades_p":[[ts_ns, "Buy"|"Sell", price, size], ...]}  (newest first)
"""

from __future__ import annotations

import hashlib
import hmac as _hmac
import json
import threading
import time
from typing import Callable, Optional

import numpy as np
import pandas as pd
import websocket   # websocket-client

from phemex_md import PhemexMarketData

WS_URL          = "wss://ws.phemex.com"                 # mainnet (public data + live private)
WS_URL_TESTNET  = "wss://testnet-api.phemex.com/ws"     # testnet/demo private stream
KLINE_RES_15M   = 900           # 15-minute resolution in seconds
PING_SECS       = 5             # Phemex drops idle sockets — app-level server.ping
MAX_BARS        = 2000          # rolling 15m buffer cap (>200 for EMA200 + warmup)


# ═══════════════════════════════════════════════════════════════════════════════
#  PUBLIC MARKET DATA  (kline_p + trade_p)
# ═══════════════════════════════════════════════════════════════════════════════
class PhemexWSData:
    """
    Real-time 15m candle buffer + last trade price for one USDT-M symbol.

    Usage:
        ws = PhemexWSData("BTCUSDT", seed_bars=1000, on_bar_close=cb)
        ws.start(); ws.wait_ready()
        df  = ws.df15()        # DataFrame [ts, open, high, low, close, volume]
        px  = ws.price()       # latest trade price (float)
        ws.wait_closed_bar(timeout=10)   # blocks until a 15m candle closes
    """

    def __init__(self, symbol: str = "BTCUSDT", seed_bars: int = 1000,
                 on_bar_close: Optional[Callable[[int], None]] = None):
        self.symbol       = symbol
        self.seed_bars    = seed_bars
        self.on_bar_close = on_bar_close

        self._md     = PhemexMarketData(symbol)        # REST seed + scale calibration
        self._bars: dict[int, list] = {}               # ts(sec) -> [o, h, l, c, v]
        self._cur_bucket: int = 0                       # ts of the forming 15m candle
        self._last_price: float = 0.0
        self._lock   = threading.Lock()

        self._ready      = threading.Event()           # history seeded + socket live
        self._connected  = threading.Event()
        self._bar_event  = threading.Event()           # set when a 15m candle closes
        self._last_closed_ts: int = 0

        self._ws: Optional[websocket.WebSocketApp] = None
        self._stop   = False
        self._thread: Optional[threading.Thread] = None
        self._pinger: Optional[threading.Thread] = None

    # ── lifecycle ────────────────────────────────────────────────────────────
    def start(self) -> None:
        self._seed_history()
        self._thread = threading.Thread(target=self._run, name="phemex-ws-data", daemon=True)
        self._thread.start()
        self._pinger = threading.Thread(target=self._ping_loop, name="phemex-ws-ping", daemon=True)
        self._pinger.start()

    def stop(self) -> None:
        self._stop = True
        try:
            if self._ws:
                self._ws.close()
        except Exception:
            pass

    def wait_ready(self, timeout: float = 30.0) -> bool:
        return self._ready.wait(timeout)

    # ── history seed (REST) ──────────────────────────────────────────────────
    def _seed_history(self) -> None:
        df = self._md.fetch("15m", limit=self.seed_bars)
        with self._lock:
            for _, r in df.iterrows():
                ts = int(pd.Timestamp(r["ts"]).timestamp())
                self._bars[ts] = [float(r["open"]), float(r["high"]),
                                  float(r["low"]), float(r["close"]), float(r["volume"])]
            if self._bars:
                self._cur_bucket = max(self._bars)
                self._last_price = self._bars[self._cur_bucket][3]

    # ── socket thread ────────────────────────────────────────────────────────
    def _run(self) -> None:
        while not self._stop:
            try:
                self._ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )
                # run_forever reconnects internally on drop; outer loop covers hard exits
                self._ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception:
                pass
            self._connected.clear()
            if not self._stop:
                time.sleep(3)   # backoff before reconnect

    def _on_open(self, ws) -> None:
        ws.send(json.dumps({"id": 1, "method": "kline_p.subscribe",
                            "params": [self.symbol, KLINE_RES_15M]}))
        ws.send(json.dumps({"id": 2, "method": "trade_p.subscribe",
                            "params": [self.symbol]}))
        self._connected.set()

    def _on_error(self, ws, err) -> None:   # noqa: D401
        pass

    def _on_close(self, ws, *a) -> None:
        self._connected.clear()

    def _ping_loop(self) -> None:
        while not self._stop:
            time.sleep(PING_SECS)
            if self._connected.is_set() and self._ws:
                try:
                    self._ws.send(json.dumps({"id": 0, "method": "server.ping", "params": []}))
                except Exception:
                    pass

    # ── message handling ─────────────────────────────────────────────────────
    def _on_message(self, ws, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if "kline_p" in msg:
            self._handle_kline(msg["kline_p"])
        elif "trades_p" in msg:
            self._handle_trades(msg["trades_p"])
        # subscription acks ({"result":{"status":"success"}}) and pongs ignored

    def _handle_kline(self, rows: list) -> None:
        """rows: [[ts, res, prevClose, open, high, low, close, vol, turn], ...]"""
        if not rows:
            return
        closed_ts = 0
        with self._lock:
            incoming_max = 0
            for r in rows:
                try:
                    ts = int(r[0])
                    self._bars[ts] = [float(r[3]), float(r[4]), float(r[5]),
                                      float(r[6]), float(r[7])]
                    incoming_max = max(incoming_max, ts)
                except (IndexError, ValueError, TypeError):
                    continue
            # trim buffer
            if len(self._bars) > MAX_BARS:
                for ts in sorted(self._bars)[:-MAX_BARS]:
                    del self._bars[ts]
            # candle-close detection: a strictly-newer bucket ⇒ prior bucket is final
            if self._ready.is_set() and incoming_max > self._cur_bucket:
                closed_ts = self._cur_bucket
                self._cur_bucket = incoming_max
                self._last_price = self._bars[incoming_max][3]
            elif incoming_max >= self._cur_bucket:
                self._cur_bucket = incoming_max
                self._last_price = self._bars[incoming_max][3]

        # first kline payload after connect ⇒ feed is live
        if not self._ready.is_set():
            self._ready.set()

        if closed_ts:
            self._last_closed_ts = closed_ts
            self._bar_event.set()
            if self.on_bar_close:
                try:
                    self.on_bar_close(closed_ts)
                except Exception:
                    pass

    def _handle_trades(self, rows: list) -> None:
        if not rows:
            return
        try:
            self._last_price = float(rows[0][2])   # newest trade price
        except (IndexError, ValueError, TypeError):
            pass

    # ── consumer API ─────────────────────────────────────────────────────────
    def df15(self) -> pd.DataFrame:
        """Current 15m buffer as [ts, open, high, low, close, volume] (ts = UTC datetime)."""
        with self._lock:
            items = sorted(self._bars.items())
        if not items:
            return pd.DataFrame(columns=["ts", "open", "high", "low", "close", "volume"])
        ts  = [t for t, _ in items]
        ohlcv = np.array([v for _, v in items], dtype=float)
        df = pd.DataFrame({
            "ts":     pd.to_datetime(ts, unit="s", utc=True),
            "open":   ohlcv[:, 0], "high": ohlcv[:, 1], "low": ohlcv[:, 2],
            "close":  ohlcv[:, 3], "volume": ohlcv[:, 4],
        })
        return df

    def price(self) -> float:
        with self._lock:
            return float(self._last_price)

    def wait_closed_bar(self, timeout: float) -> Optional[int]:
        """Block until a 15m candle closes (or timeout). Returns the closed bar ts or None."""
        if self._bar_event.wait(timeout):
            self._bar_event.clear()
            return self._last_closed_ts
        return None

    @property
    def connected(self) -> bool:
        return self._connected.is_set()


# ═══════════════════════════════════════════════════════════════════════════════
#  PRIVATE ACCOUNT-ORDER-POSITION STREAM  (aop_p) — real-time fills / position
# ═══════════════════════════════════════════════════════════════════════════════
class PhemexWSPrivate:
    """
    Authenticated stream of order/position updates for real-time fill tracking.

    Fail-safe: if auth or the socket fails, `position_qty()` returns None and the
    caller should reconcile over REST instead. Never raises into the bot loop.

    Auth (Phemex): user.auth ["API", key, HMAC_SHA256(secret, key+expiry), expiry]
    then aop_p.subscribe. Position rows arrive under "positions_p".
    """

    def __init__(self, api_key: str, api_secret: str, symbol: str = "BTCUSDT",
                 on_update: Optional[Callable[[dict], None]] = None,
                 ws_url: str = WS_URL):
        self.key       = api_key
        self.secret    = api_secret
        self.symbol    = symbol
        self.on_update = on_update
        self.ws_url    = ws_url   # testnet keys must auth on the testnet WS endpoint

        self._lock        = threading.Lock()
        self._pos_qty: Optional[float] = None   # signed; None = unknown (use REST)
        self._authed      = threading.Event()
        self._connected   = threading.Event()

        self._ws: Optional[websocket.WebSocketApp] = None
        self._stop   = False
        self._thread: Optional[threading.Thread] = None
        self._pinger: Optional[threading.Thread] = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="phemex-ws-aop", daemon=True)
        self._thread.start()
        self._pinger = threading.Thread(target=self._ping_loop, name="phemex-ws-aop-ping", daemon=True)
        self._pinger.start()

    def stop(self) -> None:
        self._stop = True
        try:
            if self._ws:
                self._ws.close()
        except Exception:
            pass

    def position_qty(self) -> Optional[float]:
        """Signed live position size, or None if the stream isn't authoritative yet."""
        with self._lock:
            return self._pos_qty

    @property
    def authed(self) -> bool:
        return self._authed.is_set()

    # ── socket ───────────────────────────────────────────────────────────────
    def _run(self) -> None:
        while not self._stop:
            try:
                self._ws = websocket.WebSocketApp(
                    self.ws_url,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_close=self._on_close,
                )
                self._ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception:
                pass
            self._connected.clear(); self._authed.clear()
            if not self._stop:
                time.sleep(3)

    def _on_open(self, ws) -> None:
        expiry = int(time.time()) + 120
        sig = _hmac.new(self.secret.encode(), f"{self.key}{expiry}".encode(),
                        hashlib.sha256).hexdigest()
        ws.send(json.dumps({"method": "user.auth", "id": 1,
                            "params": ["API", self.key, sig, expiry]}))
        self._connected.set()

    def _on_close(self, ws, *a) -> None:
        self._connected.clear(); self._authed.clear()

    def _ping_loop(self) -> None:
        while not self._stop:
            time.sleep(PING_SECS)
            if self._connected.is_set() and self._ws:
                try:
                    self._ws.send(json.dumps({"id": 0, "method": "server.ping", "params": []}))
                except Exception:
                    pass

    def _on_message(self, ws, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return
        # auth ack -> subscribe to account-order-position
        if msg.get("id") == 1 and (msg.get("result") or {}).get("status") == "success":
            self._authed.set()
            ws.send(json.dumps({"method": "aop_p.subscribe", "id": 2, "params": []}))
            return
        if "positions_p" in msg:
            for p in msg["positions_p"]:
                if p.get("symbol") != self.symbol:
                    continue
                try:
                    size = float(p.get("size", 0) or 0)
                    side = (p.get("side") or "").lower()
                    with self._lock:
                        self._pos_qty = -size if side == "sell" else size
                except (ValueError, TypeError):
                    pass
            if self.on_update:
                try:
                    self.on_update(msg)
                except Exception:
                    pass


# ── smoke test ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import sys
    io = sys.stdout
    ws = PhemexWSData("BTCUSDT", seed_bars=500)
    ws.start()
    print("seeding + connecting...", file=io)
    if not ws.wait_ready(30):
        print("WS did not become ready in 30s", file=io); sys.exit(1)
    df = ws.df15()
    print(f"ready: {len(df)} bars, last close ${df['close'].iloc[-1]:,.2f}, "
          f"live price ${ws.price():,.2f}", file=io)
    print("watching for live price updates (10s)...", file=io)
    for _ in range(5):
        time.sleep(2)
        print(f"  price=${ws.price():,.2f}  bars={len(ws.df15())}  connected={ws.connected}", file=io)
    ws.stop()
