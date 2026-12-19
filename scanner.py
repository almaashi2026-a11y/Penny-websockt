import asyncio
import json
import os
import time
from collections import defaultdict, deque
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
import websockets

ALPACA_KEY = os.getenv("ALPACA_API_KEY", "").strip()
ALPACA_SECRET = os.getenv("ALPACA_SECRET_KEY", "").strip()
ALPACA_FEED = os.getenv("ALPACA_FEED", "iex").strip().lower()
WS_URL = f"wss://stream.data.alpaca.markets/v2/{ALPACA_FEED}"
DATA_BASE = "https://data.alpaca.markets/v2"

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# فلاتر الرصد التلقائي لأسهم البيني
MIN_PRICE = float(os.getenv("MIN_PRICE", "0.20"))
MAX_PRICE = float(os.getenv("MAX_PRICE", "15.0"))
MIN_VOLUME = int(os.getenv("MIN_VOLUME", "500000"))
MIN_GAP_PCT = float(os.getenv("MIN_GAP_PCT", "5.0"))
MAX_SYMBOLS = int(os.getenv("MAX_SYMBOLS", "120"))
REFRESH_SECONDS = int(os.getenv("REFRESH_SECONDS", "600"))

# فلاتر الزخم والاختراق
RVOL_MULT = float(os.getenv("RVOL_MULT", "2.5"))
BUY_POWER_MIN = float(os.getenv("BUY_POWER_MIN", "0.65"))
SQUEEZE_PCT = float(os.getenv("SQUEEZE_PCT", "8.0"))
COOLDOWN_SECONDS = int(os.getenv("COOLDOWN_SECONDS", "300"))
ALERT_MOMENTUM_BO = os.getenv("ALERT_MOMENTUM_BO", "false").strip().lower() == "true"

STATE_FILE = os.getenv("STATE_FILE", "state_cache.json")
NY_TZ = ZoneInfo("America/New_York")


def new_symbol_state() -> dict:
    return {
        "cum_pv": 0.0,
        "cum_vol": 0.0,
        "prev_close": None,
        "prev_vwap": None,
        "vols": deque(maxlen=20),
        "highs": deque(maxlen=10),
        "lows": deque(maxlen=10),
        "last_alerts": {},
    }


state = defaultdict(new_symbol_state)
current_trading_day = datetime.now(NY_TZ).strftime("%Y-%m-%d")


def save_state() -> None:
    payload = {
        "trading_day": current_trading_day,
        "symbols": {},
    }
    for sym, st in state.items():
        payload["symbols"][sym] = {
            "cum_pv": st["cum_pv"],
            "cum_vol": st["cum_vol"],
            "prev_close": st["prev_close"],
            "prev_vwap": st["prev_vwap"],
            "vols": list(st["vols"]),
            "highs": list(st["highs"]),
            "lows": list(st["lows"]),
            "last_alerts": st["last_alerts"],
        }
    tmp_path = f"{STATE_FILE}.tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp_path, STATE_FILE)
    except Exception as exc:
        print(f"[STATE SAVE ERROR] {exc}")


def load_state() -> None:
    global current_trading_day
    today_ny = datetime.now(NY_TZ).strftime("%Y-%m-%d")
    if not os.path.exists(STATE_FILE):
        current_trading_day = today_ny
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            payload = json.load(f)
        saved_day = payload.get("trading_day")
        if saved_day != today_ny:
            current_trading_day = today_ny
            print(f"[STATE] New trading day ({today_ny}), starting fresh VWAP.")
            return
        current_trading_day = saved_day
        for sym, raw in (payload.get("symbols") or {}).items():
            st = new_symbol_state()
            st["cum_pv"] = float(raw.get("cum_pv", 0.0))
            st["cum_vol"] = float(raw.get("cum_vol", 0.0))
            st["prev_close"] = raw.get("prev_close")
            st["prev_vwap"] = raw.get("prev_vwap")
            st["vols"] = deque(raw.get("vols", []), maxlen=20)
            st["highs"] = deque(raw.get("highs", []), maxlen=10)
            st["lows"] = deque(raw.get("lows", []), maxlen=10)
            st["last_alerts"] = raw.get("last_alerts", {})
            state[sym.upper()] = st
        print(f"[STATE] Restored {len(state)} symbols for {current_trading_day}.")
    except Exception as exc:
        print(f"[STATE LOAD ERROR] {exc}")
        current_trading_day = today_ny


def reset_if_new_day() -> None:
    global current_trading_day
    today_ny = datetime.now(NY_TZ).strftime("%Y-%m-%d")
    if today_ny != current_trading_day:
        state.clear()
        current_trading_day = today_ny
        save_state()
        print(f"[STATE] Reset for new trading day: {today_ny}")


def send_telegram(message: str) -> None:
    if not TELEGRAM_TOKEN or not CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    try:
        requests.post(
            url,
            json={
                "chat_id": CHAT_ID,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=6,
        )
    except Exception as exc:
        print(f"Telegram error: {exc}")


def fetch_auto_penny_watchlist() -> list[str]:
    headers = {
        "APCA-API-KEY-ID": ALPACA_KEY,
        "APCA-API-SECRET-KEY": ALPACA_SECRET,
    }
    try:
        act_resp = requests.get(
            f"{DATA_BASE}/stocks/most-actives",
            params={"by": "volume", "top": 200},
            headers=headers,
            timeout=10,
        )
        act_resp.raise_for_status()
        actives = [
            item.get("symbol", "").upper()
            for item in act_resp.json().get("most_actives", [])
            if item.get("symbol")
        ]
        if not actives:
            return []

        scored = []
        chunk_size = 100
        for i in range(0, min(len(actives), 300), chunk_size):
            chunk = actives[i:i + chunk_size]
            snap_resp = requests.get(
                f"{DATA_BASE}/stocks/snapshots",
                params={"symbols": ",".join(chunk), "feed": ALPACA_FEED},
                headers=headers,
                timeout=12,
            )
            if not snap_resp.ok:
                continue
            snaps = snap_resp.json()
            for sym, snap in snaps.items():
                bar = snap.get("dailyBar") or {}
                prev = snap.get("prevDailyBar") or {}
                price = float(bar.get("c") or (snap.get("latestTrade") or {}).get("p") or 0)
                vol = float(bar.get("v") or 0)
                prev_c = float(prev.get("c") or 0)
                gap_pct = ((price - prev_c) / prev_c * 100.0) if prev_c > 0 else 0.0

                if MIN_PRICE <= price <= MAX_PRICE and vol >= MIN_VOLUME and gap_pct >= MIN_GAP_PCT:
                    scored.append((vol * (1.0 + max(gap_pct, 0.0) / 10.0), sym.upper()))

        scored.sort(reverse=True)
        selected = [sym for _, sym in scored[:MAX_SYMBOLS]]
        print(f"[AUTO-SCAN] Selected {len(selected)} penny symbols.")
        return selected
    except Exception as exc:
        print(f"[AUTO-SCAN ERROR] {exc}")
        return []


def can_alert(symbol: str, sig_type: str) -> bool:
    now = time.time()
    last = state[symbol]["last_alerts"].get(sig_type, 0)
    if now - last >= COOLDOWN_SECONDS:
        state[symbol]["last_alerts"][sig_type] = now
        return True
    return False


def process_bar(bar: dict) -> None:
    reset_if_new_day()

    symbol = (bar.get("S") or "").upper()
    o = float(bar.get("o") or 0)
    h = float(bar.get("h") or 0)
    l = float(bar.get("l") or 0)
    c = float(bar.get("c") or 0)
    v = float(bar.get("v") or 0)
    if not symbol or v <= 0:
        return

    st = state[symbol]
    typical_price = (h + l + c) / 3.0
    st["cum_pv"] += typical_price * v
    st["cum_vol"] += v
    vwap = st["cum_pv"] / st["cum_vol"]

    avg_vol = (sum(st["vols"]) / len(st["vols"])) if len(st["vols"]) >= 5 else v
    rvol = v / avg_vol if avg_vol > 0 else 1.0

    candle_range = max(h - l, 0.0001)
    buy_power = (c - l) / candle_range
    is_buy_heavy = (buy_power >= BUY_POWER_MIN) and (c > o)

    has_history = len(st["highs"]) >= 5
    local_high = max(st["highs"]) if has_history else h
    local_low = min(st["lows"]) if has_history else l
    range_pct = ((local_high - local_low) / max(local_low, 0.0001)) * 100.0
    is_squeezed = has_history and (range_pct <= SQUEEZE_PCT)

    price_ok = MIN_PRICE <= c <= MAX_PRICE
    prev_c, prev_vwap = st["prev_close"], st["prev_vwap"]

    vwap_cross = (
        price_ok and prev_c is not None and prev_vwap is not None
        and prev_c <= prev_vwap and c > vwap and rvol >= RVOL_MULT and is_buy_heavy
    )
    momentum_bo = (
        price_ok and has_history and c > local_high and c > vwap
        and rvol >= RVOL_MULT and is_buy_heavy
    )
    explosive_setup = is_squeezed and momentum_bo

    st["vols"].append(v)
    st["highs"].append(h)
    st["lows"].append(l)
    st["prev_close"] = c
    st["prev_vwap"] = vwap

    sig_type, title = None, ""
    if explosive_setup:
        sig_type, title = "EXPLOSIVE", "🚀 <b>سهم قابل للانفجار (Squeeze + BO)</b>"
    elif vwap_cross:
        sig_type, title = "VWAP_CROSS", "⚡ <b>تقاطع قوي فوق VWAP + سيولة</b>"
    elif momentum_bo and ALERT_MOMENTUM_BO:
        sig_type, title = "MOMENTUM_BO", "🔥 <b>زخم وسيولة داخلة (اختراق)</b>"

    if sig_type and can_alert(symbol, sig_type):
        tv_link = f"https://www.tradingview.com/chart/?symbol={symbol}"
        msg = (
            f"{title}\n\n"
            f"• <b>السهم:</b> ${symbol}\n"
            f"• <b>السعر:</b> ${c:.4f}\n"
            f"• <b>VWAP:</b> ${vwap:.4f}\n"
            f"• <b>RVOL:</b> {rvol:.2f}x\n"
            f"• <b>قوة الشراء:</b> {buy_power * 100:.0f}%\n"
            f"• <b>حجم الشمعة:</b> {int(v):,}\n\n"
            f"🔗 <a href='{tv_link}'>فتح الشارت على TradingView</a>"
        )
        send_telegram(msg)
        save_state()


async def periodic_state_save_loop() -> None:
    while True:
        await asyncio.sleep(120)
        save_state()


async def refresh_subscriptions_loop(ws, active_syms: set[str]) -> None:
    while True:
        await asyncio.sleep(REFRESH_SECONDS)
        new_list = await asyncio.to_thread(fetch_auto_penny_watchlist)
        if not new_list:
            continue
        new_set = set(new_list)
        to_add = sorted(new_set - active_syms)
        to_remove = sorted(active_syms - new_set)

        if to_add:
            await ws.send(json.dumps({"action": "subscribe", "bars": to_add}))
        if to_remove:
            await ws.send(json.dumps({"action": "unsubscribe", "bars": to_remove}))

        active_syms.clear()
        active_syms.update(new_set)
        print(f"[SUB-SYNC] active={len(active_syms)} +{len(to_add)} -{len(to_remove)}")


async def run_stream() -> None:
    if not ALPACA_KEY or not ALPACA_SECRET:
        raise ValueError("يجب ضبط ALPACA_API_KEY و ALPACA_SECRET_KEY.")

    load_state()
    save_task = asyncio.create_task(periodic_state_save_loop())

    try:
        while True:
            refresh_task = None
            try:
                async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                    await ws.send(json.dumps({
                        "action": "auth",
                        "key": ALPACA_KEY,
                        "secret": ALPACA_SECRET,
                    }))
                    print("Auth:", await ws.recv())

                    initial = await asyncio.to_thread(fetch_auto_penny_watchlist)
                    active_syms = set(initial)
                    if active_syms:
                        await ws.send(json.dumps({"action": "subscribe", "bars": sorted(active_syms)}))
                        print(f"Initial auto-subscribe: {len(active_syms)} symbols")

                    refresh_task = asyncio.create_task(refresh_subscriptions_loop(ws, active_syms))

                    async for raw in ws:
                        for event in json.loads(raw):
                            if event.get("T") == "b":
                                process_bar(event)
                            elif event.get("T") == "error":
                                print("Stream error:", event)
            except Exception as exc:
                save_state()
                print(f"Stream error ({exc}), reconnecting in 5s...")
                await asyncio.sleep(5)
            finally:
                if refresh_task:
                    refresh_task.cancel()
    finally:
        save_task.cancel()
        save_state()


if __name__ == "__main__":
    asyncio.run(run_stream())
