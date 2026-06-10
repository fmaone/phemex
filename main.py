"""
main.py  —  Keltner ATR Bot  |  Entry Point
────────────────────────────────────────────────
Usage:
  python main.py                  start dashboard on http://localhost:8770
  python main.py --port 8080      custom port
  python main.py --reload         dev mode (auto-restart on file changes)
  python main.py --no-browser     don't auto-open the browser
"""

import argparse
import threading
import time
import webbrowser


def _open_browser(port: int, delay: float = 1.5):
    time.sleep(delay)
    webbrowser.open(f"http://localhost:{port}")


if __name__ == "__main__":
    import uvicorn

    parser = argparse.ArgumentParser(description="Keltner ATR Bot Dashboard")
    parser.add_argument("--host",       default="0.0.0.0",  help="Bind host (default: 0.0.0.0)")
    parser.add_argument("--port",       type=int, default=8770, help="Port (default: 8770)")
    parser.add_argument("--reload",     action="store_true", help="Enable auto-reload (dev mode)")
    parser.add_argument("--no-browser", action="store_true", help="Don't open browser on start")
    args = parser.parse_args()

    # Auto-pick a free port if the requested one is taken (avoids landing on
    # another app already bound to it, e.g. a different bot's dashboard).
    import socket
    def _free(port):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            return s.connect_ex(("127.0.0.1", port)) != 0
    if not args.reload:                       # reload mode re-imports; skip the probe
        start = args.port
        while not _free(args.port) and args.port < start + 30:
            args.port += 1
        if args.port != start:
            print(f"  [port {start} busy — using {args.port} instead]")

    print()
    print("  +----------------------------------------------+")
    print("  |   ** KELTNER ATR BOT  --  Dashboard **       |")
    print(f"  |   URL : http://localhost:{args.port:<19} |")
    print("  |   Stop: Ctrl + C                            |")
    print("  +----------------------------------------------+")
    print()

    if not args.no_browser:
        threading.Thread(
            target=_open_browser, args=(args.port,), daemon=True
        ).start()

    uvicorn.run(
        "app:app",
        host=args.host,
        port=args.port,
        reload=args.reload,
        log_level="info",
    )
