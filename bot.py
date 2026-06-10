"""
bot.py  -  Keltner ATR Momentum  |  Phemex USDT-M Perpetual  |  Native Leverage
═══════════════════════════════════════════════════════════════════════════════
Strategy : BB-breakout trend-line flip + 4 partial take-profits (walk-forward
           validated on BTC 15m). Entry/signal logic in strategy.py.
Venue    : Phemex BTCUSDT linear (USDT-margined) perpetual.
Auth     : HMAC-SHA256 signed requests (Phemex OpenAPI).
Data     : Phemex WebSocket live feed via phemex_ws.py - REST-seeded 15m history
           (EMA200/ATR/ADX warmup) kept current from the socket; signals are
           evaluated at the CLOSE of every 15m candle. Real-time last price comes
           from the trade stream.
Exits    : native exchange orders - a Stop-Market (closeOnTrigger) for the SL and a
           4-rung Limit ladder for the take-profits, placed on entry so the exchange
           executes them in real time. Fills are tracked via the private aop_p WS
           stream (REST reconciliation as fallback).
Sizing   : `position_pct` of balance per trade × leverage (one-way "Merged" mode).

SETUP:
  1. Create API keys at https://phemex.com (live) or https://testnet.phemex.com (demo).
  2. Fill PHEMEX_API_KEY / PHEMEX_API_SECRET below (or via the dashboard).
  3. Set your BTCUSDT position mode to ONE-WAY (not Hedge) in the Phemex app.
  4. Start on DEMO (USE_TESTNET=True); flip to live only once you trust it.
  5. python bot.py

MODE MATRIX (orders are always real - no dry-run simulation):
  USE_TESTNET=True   -> Phemex DEMO  (testnet-api.phemex.com)  - safe sandbox
  USE_TESTNET=False  -> Phemex LIVE  (api.phemex.com)          -> ⚠ real money
"""

import hashlib
import hmac as _hmac
import json
import uuid
import time
import datetime
import logging
import sys
import os
import warnings

# Quiet startup noise BEFORE importing requests (the urllib3 version-mismatch
# warning fires at `import requests`) and force UTF-8 so non-ASCII never crashes
# logging on a legacy Windows (cp1252) console.
warnings.filterwarnings("ignore", message="urllib3")
warnings.filterwarnings("ignore", category=DeprecationWarning)
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

import requests

from phemex_ws import PhemexWSData, PhemexWSPrivate
import strategy as strat

# ═══════════════════════════════════════════════════════════════
#  CONFIGURATION
# ═══════════════════════════════════════════════════════════════

# ── Phemex API credentials ───────────────────────────────────
PHEMEX_API_KEY    = "your_api_key"       # from phemex.com / testnet.phemex.com
PHEMEX_API_SECRET = "your_api_secret"    # KEEP PRIVATE - used for HMAC signing

# ── Environment ──────────────────────────────────────────────
USE_TESTNET    = True    # True = Phemex DEMO (testnet), False = LIVE real money

_LIVE_BASE     = "https://api.phemex.com"
_TESTNET_BASE  = "https://testnet-api.phemex.com"
TRADE_BASE     = _TESTNET_BASE if USE_TESTNET else _LIVE_BASE

# ── Sizing ───────────────────────────────────────────────────
SYMBOL         = "BTCUSDT"
LEVERAGE       = 10            # native exchange leverage (+226%/2yr, Sharpe 3.15, 18% DD)
POSITION_PCT   = 0.50         # fraction of balance risked per trade
ENABLE_SHORTS  = True

# ── Strategy parameters (ATR entries + ATR exits, regime-robust over 2y) ──
KELT_PERIOD    = 20          # Keltner EMA period (ATR-band entry)
KELT_MULT      = 2.5         # Keltner band = EMA ± KELT_MULT*ATR
ATR_SL_MULT    = 1.5         # stop = entry ∓ ATR_SL_MULT*ATR
ATR_TP_SCALE   = 1.0         # scales the ATR TP ladder [1,2,3.5,5]*ATR
ADX_MIN        = 18          # ADX regime filter - skip chop
EMA_TREND_THR  = 0.5         # only trade WITH the EMA200 trend (>0.5% beyond it)
SKIP_WEEKEND   = True        # skip Sat/Sun (weekend trades win less)

# ── Timing ───────────────────────────────────────────────────
POLL_SECS      = 15
SEED_BARS   = 1000        # 15m candles (needs trend-line warmup)
QTY_STEP       = 0.001       # BTCUSDT order step size (and minimum)

# ═══════════════════════════════════════════════════════════════
#  LOAD SETTINGS FROM settings.json  (written by the dashboard)
# ═══════════════════════════════════════════════════════════════
_SETTINGS_FILE = os.path.join(os.path.dirname(__file__), "settings.json")
if os.path.exists(_SETTINGS_FILE):
    try:
        _cfg = json.load(open(_SETTINGS_FILE, encoding="utf-8"))
        if _cfg.get("phemex_api_key"):    PHEMEX_API_KEY    = _cfg["phemex_api_key"]
        if _cfg.get("phemex_api_secret"): PHEMEX_API_SECRET = _cfg["phemex_api_secret"]
        if "use_testnet"    in _cfg:   USE_TESTNET    = bool(_cfg["use_testnet"])
        if "leverage"       in _cfg:   LEVERAGE       = int(_cfg["leverage"])
        if "position_pct"   in _cfg:   POSITION_PCT   = float(_cfg["position_pct"])
        if "enable_shorts"  in _cfg:   ENABLE_SHORTS  = bool(_cfg["enable_shorts"])
        if "kelt_period"    in _cfg:   KELT_PERIOD    = int(_cfg["kelt_period"])
        if "kelt_mult"      in _cfg:   KELT_MULT      = float(_cfg["kelt_mult"])
        if "atr_sl_mult"    in _cfg:   ATR_SL_MULT    = float(_cfg["atr_sl_mult"])
        if "atr_tp_scale"   in _cfg:   ATR_TP_SCALE   = float(_cfg["atr_tp_scale"])
        if "adx_min"        in _cfg:   ADX_MIN        = float(_cfg["adx_min"])
        if "ema_trend_thr"  in _cfg:   EMA_TREND_THR  = float(_cfg["ema_trend_thr"])
        if "skip_weekend"   in _cfg:   SKIP_WEEKEND   = bool(_cfg["skip_weekend"])
        if "poll_secs"      in _cfg:   POLL_SECS      = int(_cfg["poll_secs"])
        TRADE_BASE = _TESTNET_BASE if USE_TESTNET else _LIVE_BASE
        del _cfg
    except Exception as _e:
        print(f"[bot] Warning: could not load settings.json - {_e}")

# ═══════════════════════════════════════════════════════════════
#  LOGGING
# ═══════════════════════════════════════════════════════════════
# Configure our own logger with a single stream handler and propagate=False so
# nothing double-emits (basicConfig + a library touching the root logger would
# otherwise print every line twice). Attach a FileHandler only when running
# standalone in a terminal - under the dashboard, app.py already redirects this
# process's stdout into bot.log, so a FileHandler would double-write.
_fmt = logging.Formatter("%(asctime)s  %(levelname)-8s  %(message)s", "%Y-%m-%d %H:%M:%S")
log = logging.getLogger("KeltnerBot")
log.setLevel(logging.INFO)
log.propagate = False
if not log.handlers:
    _sh = logging.StreamHandler(sys.stdout); _sh.setFormatter(_fmt); log.addHandler(_sh)
    if sys.stdout.isatty():
        _fh = logging.FileHandler("bot.log", encoding="utf-8"); _fh.setFormatter(_fmt)
        log.addHandler(_fh)

# Silence the websocket-client library's own INFO chatter ("Websocket connected")
logging.getLogger("websocket").setLevel(logging.WARNING)


# ═══════════════════════════════════════════════════════════════
#  PHEMEX TRADING API CLIENT  (signed)
# ═══════════════════════════════════════════════════════════════
class PhemexAPI:
    """
    Phemex contract REST API for USDT-M perpetuals.
    Signature = HEX(HMAC_SHA256(secret, URLPath + QueryString + expiry + body)).
    """

    def __init__(self, api_key: str, api_secret: str, base: str):
        self.key    = api_key
        self.secret = api_secret
        self.base   = base

    def _sign(self, path: str, query_str: str, expiry: int, body_str: str) -> str:
        msg = f"{path}{query_str}{expiry}{body_str}"
        return _hmac.new(self.secret.encode(), msg.encode(), hashlib.sha256).hexdigest()

    def _request(self, method: str, path: str,
                 query: dict | None = None, body: dict | None = None,
                 timeout: int = 15) -> dict:
        query     = query or {}
        query_str = "&".join(f"{k}={v}" for k, v in query.items())
        body_str  = json.dumps(body, separators=(",", ":")) if body is not None else ""
        expiry    = int(time.time()) + 60
        sig       = self._sign(path, query_str, expiry, body_str)

        headers = {
            "x-phemex-access-token":      self.key,
            "x-phemex-request-expiry":    str(expiry),
            "x-phemex-request-signature": sig,
            "Content-Type":               "application/json",
        }
        url  = self.base + path + (f"?{query_str}" if query_str else "")
        resp = requests.request(method, url, headers=headers,
                                data=body_str if body is not None else None, timeout=timeout)
        if resp.status_code not in (200, 201):
            raise RuntimeError(f"Phemex {method} {path} -> {resp.status_code}: {resp.text[:400]}")
        j = resp.json()
        if j.get("code") not in (0, None):
            raise RuntimeError(f"Phemex {method} {path} -> code={j.get('code')} {j.get('msg')}")
        return j

    # ── account ──────────────────────────────────────────────
    def get_balance(self) -> float:
        j    = self._request("GET", "/g-accounts/accountPositions", query={"currency": "USDT"})
        acct = (j.get("data") or {}).get("account") or {}
        bal  = acct.get("accountBalanceRv")
        return float(bal) if bal is not None else 0.0

    def get_position_qty(self) -> float:
        j = self._request("GET", "/g-accounts/accountPositions", query={"currency": "USDT"})
        for p in (j.get("data") or {}).get("positions", []):
            if p.get("symbol") == SYMBOL:
                size = float(p.get("size", 0) or 0)
                side = (p.get("side") or "").lower()
                return -size if side == "sell" else size
        return 0.0

    # ── position mode / leverage ─────────────────────────────
    def set_position_mode_oneway(self) -> dict:
        """Switch BTCUSDT to One-Way ('Merged') mode - required for the bot's orders
        (hedge mode rejects posSide 'Merged' with TE_ERR_INCONSISTENT_POS_MODE)."""
        return self._request("PUT", "/g-positions/switch-pos-mode-sync",
                             query={"symbol": SYMBOL, "currency": "USDT",
                                    "targetPosMode": "OneWay"})

    def set_leverage(self, lev: int) -> dict:
        """USDT-M leverage via leverageRr (positive = isolated, negative = cross)."""
        return self._request("PUT", "/g-positions/leverage",
                             query={"symbol": SYMBOL, "leverageRr": lev})

    # ── orders ───────────────────────────────────────────────
    def place_market(self, side: str, qty: float, reduce_only: bool = False) -> dict:
        body = {
            "symbol":      SYMBOL,
            "clOrdID":     uuid.uuid4().hex[:40],
            "side":        side,                # "Buy" | "Sell"
            "orderQtyRq":  f"{qty:.3f}",
            "ordType":     "Market",
            "timeInForce": "ImmediateOrCancel",
            "posSide":     "Merged",            # one-way mode
            "reduceOnly":  reduce_only,
        }
        return self._request("POST", "/g-orders", body=body)

    def place_limit(self, side: str, qty: float, price: float,
                    reduce_only: bool = True) -> dict:
        """Resting reduce-only LIMIT order - used for the take-profit ladder.
        priceRp = real (un-scaled) price for USDT-M; BTCUSDT tick = 0.1."""
        body = {
            "symbol":      SYMBOL,
            "clOrdID":     uuid.uuid4().hex[:40],
            "side":        side,
            "orderQtyRq":  f"{qty:.3f}",
            "ordType":     "Limit",
            "priceRp":     f"{price:.1f}",
            "timeInForce": "GoodTillCancel",
            "posSide":     "Merged",
            "reduceOnly":  reduce_only,
        }
        return self._request("POST", "/g-orders", body=body)

    def place_stop_market(self, side: str, qty: float, stop_price: float,
                          trigger: str = "ByLastPrice") -> dict:
        """Conditional STOP that closes the position at market on trigger.
        closeOnTrigger=True ⇒ closes the whole remaining position regardless of how
        many take-profit rungs have already filled. stopPxRp = real trigger price."""
        body = {
            "symbol":         SYMBOL,
            "clOrdID":        uuid.uuid4().hex[:40],
            "side":           side,
            "orderQtyRq":     f"{qty:.3f}",
            "ordType":        "Stop",
            "stopPxRp":       f"{stop_price:.1f}",
            "triggerType":    trigger,          # ByLastPrice | ByMarkPrice
            "timeInForce":    "ImmediateOrCancel",
            "posSide":        "Merged",
            "reduceOnly":     True,
            "closeOnTrigger": True,
        }
        return self._request("POST", "/g-orders", body=body)

    def cancel_all_orders(self) -> None:
        """Cancel all resting orders for the symbol - both active limits (TPs) and
        untriggered conditionals (the stop). Each leg is best-effort."""
        for q in ({"symbol": SYMBOL}, {"symbol": SYMBOL, "untriggered": "true"}):
            try:
                self._request("DELETE", "/g-orders/all", query=q)
            except Exception:
                pass


def _round_qty(qty: float) -> float:
    """Floor to the symbol step size."""
    return round(int(qty / QTY_STEP) * QTY_STEP, 3)


# ═══════════════════════════════════════════════════════════════
#  KELTNER ATR MOMENTUM BOT
# ═══════════════════════════════════════════════════════════════
class PhemexBot:

    def __init__(self):
        self.api  = PhemexAPI(PHEMEX_API_KEY, PHEMEX_API_SECRET, TRADE_BASE)
        self.data: PhemexWSData | None = None        # public WS feed (set in run())
        self.priv: PhemexWSPrivate | None = None     # private aop_p WS (live only)
        self.position: dict | None = None

    # ── auth / startup ───────────────────────────────────────
    def login(self) -> bool:
        if PHEMEX_API_KEY in ("", "your_api_key") or PHEMEX_API_SECRET in ("", "your_api_secret"):
            log.error("Set PHEMEX_API_KEY / PHEMEX_API_SECRET in the dashboard or bot.py "
                      f"({'DEMO/testnet' if USE_TESTNET else 'LIVE'} keys).")
            return False
        try:
            bal = self.api.get_balance()
            log.info(f"Phemex auth OK - USDT balance ${bal:,.2f}  "
                     f"({'TESTNET/DEMO' if USE_TESTNET else 'LIVE'})")
            try:
                self.api.set_position_mode_oneway()
                log.info(f"Position mode -> One-Way (Merged) on {SYMBOL}.")
            except Exception as e:
                log.warning(f"Could not set One-Way mode (continuing): {e}")
            try:
                self.api.set_leverage(LEVERAGE)
                log.info(f"Leverage set to {LEVERAGE}x (isolated) on {SYMBOL}.")
            except Exception as e:
                log.warning(f"Could not set leverage (continuing): {e}")
            return True
        except Exception as e:
            log.error(f"Auth failed: {e}")
            return False

    # ── market data / account ────────────────────────────────
    def get_price(self) -> float:
        """Real-time last price from the WebSocket trade feed."""
        try:
            return self.data.price() if self.data else 0.0
        except Exception as e:
            log.warning(f"Price error: {e}")
            return 0.0

    def get_balance(self) -> float:
        try:
            return self.api.get_balance()
        except Exception as e:
            log.error(f"get_balance error: {e}")
            return 0.0

    def _live_qty(self) -> float | None:
        """Signed live position size - prefers the private WS, falls back to REST.
        Returns None if neither source is authoritative (caller skips reconciliation)."""
        if self.priv and self.priv.authed:
            q = self.priv.position_qty()
            if q is not None:
                return q
        try:
            return self.api.get_position_qty()
        except Exception as e:
            log.warning(f"position read error: {e}")
            return None

    # ── order helpers ────────────────────────────────────────
    def _market_qty(self, side: str, qty: float, reduce_only: bool, tag: str) -> bool:
        """side = 'Buy' | 'Sell'.  Places a market order for `qty` BTC."""
        qty = _round_qty(qty)
        if qty < QTY_STEP:
            return False
        try:
            res = self.api.place_market(side, qty, reduce_only=reduce_only)
            log.info(f"  {tag}: {side} {qty:.3f} BTC -> code={res.get('code')}")
            return True
        except Exception as e:
            log.error(f"{tag} order error: {e}")
            return False

    def _place_exit_orders(self, side: str, qty: float, sl: float, tps: list,
                           tp_qty: list) -> None:
        """Place the exchange-native exits on entry: a Stop-Market for the SL plus a
        Limit ladder for the take-profits, so the exchange manages them in real time."""
        exit_side = "Sell" if side == "long" else "Buy"   # reduce-only direction
        # Take-profit ladder (resting reduce-only limits)
        for k in range(4):
            if tp_qty[k] < QTY_STEP:
                continue
            try:
                self.api.place_limit(exit_side, tp_qty[k], tps[k], reduce_only=True)
                log.info(f"  TP{k+1} limit set: {exit_side} {tp_qty[k]:.3f} @ ${tps[k]:,.1f}")
            except Exception as e:
                log.error(f"  TP{k+1} limit error: {e}")
        # Stop-loss (closeOnTrigger stop-market over the full qty)
        try:
            self.api.place_stop_market(exit_side, qty, sl)
            log.info(f"  SL stop set: {exit_side} {qty:.3f} @ ${sl:,.1f} (closeOnTrigger)")
        except Exception as e:
            log.error(f"  SL stop error: {e}")

    def _cancel_exits(self) -> None:
        """Cancel resting SL/TP orders (e.g. before a reversal or manual close)."""
        try:
            self.api.cancel_all_orders()
        except Exception as e:
            log.warning(f"  cancel orders error: {e}")

    # ── position management ──────────────────────────────────
    def open_position(self, side: str, price: float, atr: float):
        equity = self.get_balance()
        if equity <= 0:
            log.error("Zero equity - cannot open position."); return
        if atr <= 0:
            log.warning("ATR unavailable - skipping entry."); return
        notional = equity * POSITION_PCT * LEVERAGE
        qty = _round_qty(notional / price)
        if qty < QTY_STEP:
            log.warning(f"Sized qty {qty} below minimum {QTY_STEP} - skipping."); return
        api_side = "Buy" if side == "long" else "Sell"
        if not self._market_qty(api_side, qty, False, f"OPEN {side.upper()}"):
            log.error("  Order failed - position not opened."); return

        # ATR-adaptive stop & take-profit ladder -> placed as native exchange orders
        tps    = strat.tp_ladder_atr(price, side, atr, ATR_TP_SCALE)
        sl     = price - ATR_SL_MULT*atr if side == "long" else price + ATR_SL_MULT*atr
        tp_qty = [_round_qty(qty * f) for f in strat.TP_FRAC]
        self.position = {
            "side": side, "entry": price, "qty": qty, "remaining": qty,
            "tps": tps, "tp_qty": tp_qty, "hit": [False]*4, "sl": sl,
            "open_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }
        log.info(f"  OPENED {side.upper()}  entry=${price:,.2f}  qty={qty:.3f}  "
                 f"SL=${sl:,.2f}  TPs={[round(t,1) for t in tps]}  "
                 f"size={POSITION_PCT:.0%}x{LEVERAGE}x")
        self._place_exit_orders(side, qty, sl, tps, tp_qty)

    def reconcile_position(self, price: float) -> None:
        """Track exchange-managed exits. The SL/TP orders live on the exchange, so we
        only observe the resulting position size and update local state / log fills."""
        p = self.position
        if not p:
            return
        side = p["side"]

        # ── read the real position and detect exchange fills ──
        live = self._live_qty()
        if live is None:
            return                         # couldn't read - try again next tick
        size = abs(live)
        if size < QTY_STEP:
            # exchange fully closed us (stop hit, or final TP) - clean up + go flat
            raw = (price - p["entry"]) / p["entry"] if side == "long" \
                  else (p["entry"] - price) / p["entry"]
            log.info(f"  CLOSED {side.upper()} (exchange)  entry=${p['entry']:,.2f}  "
                     f"~exit=${price:,.2f}  raw~{raw:+.2%}  TPs_filled={sum(p['hit'])}/4")
            self._cancel_exits()           # cancel any still-resting legs
            self.position = None
            return
        # partial take-profit filled -> shrink remaining
        if size < p["remaining"] - QTY_STEP / 2:
            k = sum(p["hit"])
            if k < 4:
                p["hit"][k] = True
            log.info(f"  TP filled (exchange)  remaining {p['remaining']:.3f} -> {size:.3f}")
            p["remaining"] = size

    def close_all(self, price: float, reason: str):
        """Cancel resting exits, then market-close whatever remains."""
        p = self.position
        if not p:
            return
        side = p["side"]
        self._cancel_exits()
        api_side = "Sell" if side == "long" else "Buy"
        self._market_qty(api_side, p["remaining"], True, f"CLOSE ({reason})")
        raw = (price - p["entry"]) / p["entry"] if side == "long" \
              else (p["entry"] - price) / p["entry"]
        log.info(f"  CLOSED {side.upper()}  reason={reason}  entry=${p['entry']:,.2f}  "
                 f"exit=${price:,.2f}  raw={raw:+.2%}  TPs_hit={sum(p['hit'])}/4")
        self.position = None

    def _status(self, price: float):
        link = "ws" if (self.data and self.data.connected) else "OFFLINE"
        if not self.position:
            log.info(f"  FLAT  |  price=${price:,.2f}  [{link}]")
            return
        p   = self.position
        raw = (price - p["entry"]) / p["entry"] if p["side"] == "long" \
              else (p["entry"] - price) / p["entry"]
        log.info(f"  {p['side'].upper()}  entry=${p['entry']:,.2f}  price=${price:,.2f}  "
                 f"raw={raw:+.2%}  lev={raw*LEVERAGE:+.2%}  SL=${p['sl']:,.2f}  "
                 f"TPs_hit={sum(p['hit'])}/4  remaining={p['remaining']:.3f}  [{link}]")

    # ── main loop (WebSocket-driven) ─────────────────────────
    def run(self):
        venue = "TESTNET/DEMO" if USE_TESTNET else "LIVE"
        log.info("=" * 72)
        log.info("  KELTNER ATR MOMENTUM BOT  -  Phemex USDT-M Perpetual  -  WebSocket Live")
        log.info(f"  Keltner {KELT_PERIOD}/{KELT_MULT}  SL={ATR_SL_MULT}xATR  TPx{ATR_TP_SCALE}  "
                 f"ADX>={ADX_MIN:.0f}  size={POSITION_PCT:.0%}/trade  Leverage={LEVERAGE}x  "
                 f"VENUE={venue}")
        log.info("=" * 72)

        if not self.login():
            return

        # ── start the WebSocket market-data feed (REST-seeded history) ──
        self.data = PhemexWSData(SYMBOL, seed_bars=SEED_BARS)
        self.data.start()
        log.info(f"Seeding {SEED_BARS} 15m bars + connecting WebSocket...")
        if not self.data.wait_ready(40):
            log.error("WebSocket feed did not become ready in 40s - aborting.")
            return
        log.info(f"WS live - {len(self.data.df15())} bars buffered, "
                 f"price=${self.data.price():,.2f}. Signals fire at each 15m close.")

        # ── private order/position stream - real-time fill tracking ──
        # testnet keys must authenticate on the testnet WS endpoint
        from phemex_ws import WS_URL, WS_URL_TESTNET
        priv_url = WS_URL_TESTNET if USE_TESTNET else WS_URL
        self.priv = PhemexWSPrivate(PHEMEX_API_KEY, PHEMEX_API_SECRET, SYMBOL, ws_url=priv_url)
        self.priv.start()
        if self.priv.authed or self.priv._authed.wait(8):
            log.info("Private aop_p stream authenticated - real-time fill tracking on.")
        else:
            log.warning("Private WS not authenticated - using REST reconciliation for fills.")

        last_status_min = -1

        while True:
            try:
                # Wake on a 15m candle close (-> evaluate signal) or every POLL_SECS
                # (-> reconcile exits + status). Price/candles stream in the background.
                closed_ts = self.data.wait_closed_bar(timeout=POLL_SECS)
                price = self.get_price()
                if price <= 0:
                    if not self.data.connected:
                        log.warning("WS disconnected - reconnecting...")
                    time.sleep(2)
                    continue

                # ── reconcile exchange-managed exits every tick ──
                if self.position:
                    self.reconcile_position(price)

                # ── periodic status line ──
                now = datetime.datetime.now(datetime.timezone.utc)
                if now.minute != last_status_min:
                    self._status(price)
                    last_status_min = now.minute

                # ── SIGNAL - only at the close of a 15m candle ──
                if closed_ts is not None:
                    df15 = self.data.df15()
                    sig  = strat.latest_signal_keltner(df15, KELT_PERIOD, KELT_MULT, ADX_MIN,
                                                       EMA_TREND_THR, SKIP_WEEKEND)
                    bar  = datetime.datetime.fromtimestamp(closed_ts, datetime.timezone.utc).strftime("%m-%d %H:%M")
                    if not sig:
                        log.info(f"  bar {bar} closed @ ${price:,.2f} - no signal")
                    else:
                        atr_now = float(strat.compute_atr(df15)[-2])   # ATR at the signal bar
                        if sig["side"] == "short" and not ENABLE_SHORTS:
                            log.info(f"  bar {bar}: SHORT signal ignored (shorts disabled)")
                        else:
                            if self.position and self.position["side"] != sig["side"]:
                                log.info(f"  >> REVERSE -> {sig['side'].upper()}")
                                self.close_all(price, "REVERSE")
                            if self.position is None:
                                log.info(f"  >> ENTERING {sig['side'].upper()} (bar {bar})")
                                self.open_position(sig["side"], price, atr_now)

            except KeyboardInterrupt:
                log.info("Shutdown requested.")
                if self.position:
                    ans = input("Close open position now? [y/N]: ").strip().lower()
                    if ans == "y":
                        self.close_all(self.get_price(), "MANUAL_EXIT")
                if self.data:
                    self.data.stop()
                if self.priv:
                    self.priv.stop()
                break
            except Exception as e:
                log.error(f"Loop error: {e}", exc_info=True)
                time.sleep(10)


# ═══════════════════════════════════════════════════════════════
#  ENTRY POINT
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    PhemexBot().run()
