"""
app.py  —  Keltner ATR Bot  |  FastAPI Dashboard Backend
─────────────────────────────────────────────────────────────
Endpoints:
  GET  /                  dashboard UI (static/index.html)
  GET  /api/status        bot running status + live BTC price
  POST /api/bot/start     start bot.py as subprocess
  POST /api/bot/stop      stop bot subprocess
  GET  /api/settings      load settings.json
  POST /api/settings      save settings.json
  POST /api/backtest/run  run optimized backtest, return chart data
  WS   /ws                live log stream + status heartbeat
"""

from __future__ import annotations
import asyncio
import datetime
import json
import subprocess
import sys
from pathlib import Path
from typing import Optional, Set

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

ROOT          = Path(__file__).parent
STATIC_DIR    = ROOT / "static"
SETTINGS_FILE = ROOT / "settings.json"
LOG_FILE      = ROOT / "bot.log"
DATA_DIR      = ROOT / "data"

STATIC_DIR.mkdir(exist_ok=True)
DATA_DIR.mkdir(exist_ok=True)

# ── Default settings ───────────────────────────────────────────────────────────
DEFAULT_SETTINGS: dict = {
    # Phemex API
    "phemex_api_key":    "",
    "phemex_api_secret": "",
    # Mode  (orders are always real — DEMO when use_testnet, else LIVE)
    "use_testnet":    True,
    "enable_shorts":  True,
    # Sizing
    "leverage":       10,
    "position_pct":   0.5,        # fraction of balance risked per trade
    # Keltner ATR strategy (regime-robust over 2y, Keltner entry + ATR exits)
    "kelt_period":    20,         # Keltner EMA period
    "kelt_mult":      2.5,        # Keltner band = EMA ± mult*ATR
    "atr_sl_mult":    1.5,        # stop = entry ∓ mult*ATR
    "atr_tp_scale":   1.0,        # scales ATR TP ladder [1,2,3.5,5]*ATR
    "adx_min":        18,         # ADX regime filter
    "ema_trend_thr":  0.5,        # EMA200 trend-alignment filter (only trade with trend)
    "skip_weekend":   True,       # skip Sat/Sun
    # Timing
    "poll_secs":      15,
    # Backtest
    "backtest_days":  180,
    "backtest_lev":   10,
}


def load_settings() -> dict:
    if SETTINGS_FILE.exists():
        try:
            return {**DEFAULT_SETTINGS, **json.loads(SETTINGS_FILE.read_text("utf-8"))}
        except Exception:
            pass
    return dict(DEFAULT_SETTINGS)


def save_settings(patch: dict) -> None:
    current = load_settings()
    current.update(patch)
    SETTINGS_FILE.write_text(json.dumps(current, indent=2), encoding="utf-8")


# ── FastAPI setup ──────────────────────────────────────────────────────────────
app = FastAPI(title="Keltner ATR Bot Dashboard")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ── Bot process state ──────────────────────────────────────────────────────────
_bot_proc:   Optional[subprocess.Popen] = None
_bot_start:  Optional[datetime.datetime] = None


def _bot_running() -> bool:
    return _bot_proc is not None and _bot_proc.poll() is None


# ── WebSocket broadcast manager ────────────────────────────────────────────────
class _WSManager:
    def __init__(self):
        self._clients: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self._clients.add(ws)

    def drop(self, ws: WebSocket):
        self._clients.discard(ws)

    async def broadcast(self, msg: dict):
        dead = set()
        txt  = json.dumps(msg, default=str)
        for ws in list(self._clients):
            try:
                await ws.send_text(txt)
            except Exception:
                dead.add(ws)
        self._clients -= dead


_ws = _WSManager()
_log_pos: int = 0


async def _heartbeat():
    """Background task: push log lines + status to all WebSocket clients every second."""
    global _log_pos
    while True:
        await asyncio.sleep(1)
        if not _ws._clients:
            continue

        # Status ping
        running = _bot_running()
        uptime  = None
        if running and _bot_start:
            uptime = str(datetime.datetime.utcnow() - _bot_start).split(".")[0]
        await _ws.broadcast({"type": "status", "running": running, "uptime": uptime})

        # New log lines
        if LOG_FILE.exists():
            try:
                size = LOG_FILE.stat().st_size
                if size > _log_pos:
                    with open(LOG_FILE, "r", encoding="utf-8", errors="replace") as f:
                        f.seek(_log_pos)
                        chunk = f.read()
                    _log_pos = size
                    for line in chunk.splitlines():
                        if line.strip():
                            await _ws.broadcast({"type": "log", "line": line})
                elif size < _log_pos:
                    _log_pos = 0  # file was rotated/truncated
            except Exception:
                pass


@app.on_event("startup")
async def _startup():
    # Start streaming new log lines from the current end of the file, so we
    # don't re-broadcast the whole existing bot.log (the WS already sends the
    # last 150 lines on connect — re-streaming would duplicate them).
    global _log_pos
    if LOG_FILE.exists():
        _log_pos = LOG_FILE.stat().st_size
    asyncio.create_task(_heartbeat())


# ── Routes ─────────────────────────────────────────────────────────────────────
@app.get("/", include_in_schema=False)
async def root():
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/api/status")
async def api_status():
    running = _bot_running()
    uptime  = None
    if running and _bot_start:
        uptime = str(datetime.datetime.utcnow() - _bot_start).split(".")[0]

    price = None
    try:
        from phemex_md import PhemexMarketData
        price = PhemexMarketData("BTCUSDT").price()
    except Exception:
        pass

    s = load_settings()
    return {
        "running": running,
        "uptime":  uptime,
        "pid":     _bot_proc.pid if running else None,
        "price":   price,
        "mode":    "DEMO" if s.get("use_testnet", True) else "LIVE",
        "leverage": s.get("leverage", 10),
    }


@app.post("/api/bot/start")
async def api_start():
    global _bot_proc, _bot_start, _log_pos
    if _bot_running():
        return {"ok": False, "msg": "Bot is already running"}

    # settings.json already written by /api/settings — bot reads it on startup
    try:
        log_fh     = open(LOG_FILE, "a", encoding="utf-8")
        _bot_proc  = subprocess.Popen(
            [sys.executable, str(ROOT / "bot.py")],
            cwd=str(ROOT),
            stdout=log_fh, stderr=subprocess.STDOUT,
        )
        _bot_start = datetime.datetime.utcnow()
        return {"ok": True, "msg": f"Bot started (PID {_bot_proc.pid})", "pid": _bot_proc.pid}
    except Exception as e:
        return JSONResponse({"ok": False, "msg": str(e)}, status_code=500)


@app.post("/api/bot/stop")
async def api_stop():
    global _bot_proc, _bot_start
    if not _bot_running():
        _bot_proc = None
        return {"ok": True, "msg": "Bot is not running"}
    try:
        _bot_proc.terminate()
        try:
            _bot_proc.wait(timeout=6)
        except subprocess.TimeoutExpired:
            _bot_proc.kill()
        _bot_proc  = None
        _bot_start = None
        return {"ok": True, "msg": "Bot stopped"}
    except Exception as e:
        return JSONResponse({"ok": False, "msg": str(e)}, status_code=500)


@app.get("/api/settings")
async def api_get_settings():
    return load_settings()


@app.post("/api/settings")
async def api_post_settings(request: Request):
    try:
        data = await request.json()
        # Type-coerce numerics that arrive as strings
        for key, val in data.items():
            if isinstance(val, str):
                if val.lower() in ("true", "false"):
                    data[key] = val.lower() == "true"
                else:
                    try:
                        data[key] = int(val) if "." not in val else float(val)
                    except ValueError:
                        pass
        save_settings(data)
        return {"ok": True}
    except Exception as e:
        return JSONResponse({"ok": False, "msg": str(e)}, status_code=400)


@app.post("/api/backtest/run")
async def api_run_backtest(request: Request):
    body    = await request.json()
    refresh = bool(body.get("refresh", False))

    s = load_settings()
    # Allow per-request overrides (e.g. leverage slider in UI)
    for k in ("leverage", "position_pct", "days",
              "kelt_period", "kelt_mult", "atr_sl_mult", "atr_tp_scale", "adx_min"):
        if k in body:
            s[k] = body[k]
    s["leverage"] = int(s.get("backtest_lev", s.get("leverage", 15)))
    if "leverage" in body:
        s["leverage"] = int(body["leverage"])

    loop = asyncio.get_event_loop()
    try:
        result = await loop.run_in_executor(None, lambda: _bt_sync(s, refresh))
        return result
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


def _bt_sync(settings: dict, refresh: bool) -> dict:
    import backtest as bt
    return bt.run_for_dashboard(settings, refresh=refresh)


@app.get("/api/log/tail")
async def api_log_tail(n: int = 200):
    """Return last N lines of bot.log."""
    if not LOG_FILE.exists():
        return {"lines": []}
    try:
        lines = LOG_FILE.read_text(encoding="utf-8", errors="replace").splitlines()
        return {"lines": lines[-n:]}
    except Exception:
        return {"lines": []}


@app.delete("/api/log/clear")
async def api_log_clear():
    """Truncate bot.log."""
    global _log_pos
    try:
        LOG_FILE.write_text("", encoding="utf-8")
        _log_pos = 0
        return {"ok": True}
    except Exception as e:
        return JSONResponse({"ok": False, "msg": str(e)}, status_code=500)


# ── WebSocket ──────────────────────────────────────────────────────────────────
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await _ws.connect(ws)

    # Send last 150 log lines on connect
    if LOG_FILE.exists():
        try:
            lines = LOG_FILE.read_text(encoding="utf-8", errors="replace").splitlines()
            for line in lines[-150:]:
                if line.strip():
                    await ws.send_text(json.dumps({"type": "log", "line": line}))
        except Exception:
            pass

    try:
        while True:
            await ws.receive_text()   # keep-alive; client sends "ping" every 25s
    except WebSocketDisconnect:
        _ws.drop(ws)
