import asyncio
import os
import threading
import time

from flask import Flask, jsonify

import scanner

app = Flask(__name__)

started_at = time.time()
scanner_thread: threading.Thread | None = None
scanner_lock = threading.Lock()


def _runner() -> None:
    try:
        asyncio.run(scanner.run_stream())
    except Exception as exc:
        print(f"[WORKER FATAL] {exc}")


def ensure_scanner_started() -> None:
    global scanner_thread
    with scanner_lock:
        if scanner_thread is None or not scanner_thread.is_alive():
            scanner_thread = threading.Thread(
                target=_runner,
                name="penny-scanner",
                daemon=True,
            )
            scanner_thread.start()
            print("[WEB] Background scanner thread started.")


# تشغيل الراصد تلقائياً عند إقلاع Gunicorn
ensure_scanner_started()


@app.route("/", methods=["GET"])
@app.route("/health", methods=["GET"])
def health():
    alive = scanner_thread is not None and scanner_thread.is_alive()
    return jsonify({
        "status": "ok",
        "service": "penny-momentum-web-service",
        "scanner_alive": alive,
        "uptime_sec": int(time.time() - started_at),
    }), 200


@app.route("/status", methods=["GET"])
def status():
    alive = scanner_thread is not None and scanner_thread.is_alive()
    return jsonify({
        "scanner_alive": alive,
        "trading_day": scanner.current_trading_day,
        "tracked_symbols": len(scanner.state),
        "feed": scanner.ALPACA_FEED,
        "min_price": scanner.MIN_PRICE,
        "max_price": scanner.MAX_PRICE,
        "rvol_mult": scanner.RVOL_MULT,
    }), 200


@app.route("/scan-now", methods=["POST", "GET"])
def scan_now():
    ensure_scanner_started()
    syms = scanner.fetch_auto_penny_watchlist()
    return jsonify({
        "status": "ok",
        "count": len(syms),
        "sample": syms[:25],
    }), 200


if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
