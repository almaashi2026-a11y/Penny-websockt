import asyncio
import json
import os
import time
from collections import defaultdict, deque

import requests
import websockets

# --- الإعدادات من متغيرات البيئة ---
ALPACA_KEY = os.getenv("ALPACA_API_KEY", "").strip()
ALPACA_SECRET = os.getenv("ALPACA_SECRET_KEY", "").strip()
# للتغذية المجانية (IEX) أو المدفوعة (SIP)
ALPACA_FEED = os.getenv("ALPACA_FEED", "iex").strip().lower()
WS_URL = f"wss://stream.data.alpaca.markets/v2/{ALPACA_FEED}"

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# قائمة الأسهم المراقبة (يمكن تمريرها من متغير بيئة مفصولة بفاصلة)
RAW_SYMBOLS = os.getenv("WATCHLIST", "SOUN,BBAI,MARA,RIOT,PLUG").strip()
WATCHLIST = [s.strip().upper() for s in RAW_SYMBOLS.split(",") if s.strip()]

# فلاتر الزخم والسيولة
MIN_PRICE = float(os.getenv("MIN_PRICE", "0.10"))
MAX_PRICE = float(os.getenv("MAX_PRICE", "15.0"))
RVOL_MULT = float(os.getenv("RVOL_MULT", "2.5"))
BUY_POWER_MIN = float(os.getenv("BUY_POWER_MIN", "0.65"))
SQUEEZE_PCT = float(os.getenv("SQUEEZE_PCT", "8.0"))
COOLDOWN_SECONDS = int(os.getenv("COOLDOWN_SECONDS", "300"))

# حالة كل سهم في الذاكرة
state = defaultdict(lambda: {
    "cum_pv": 0.0,          # مجموع (السعر * الحجم) لحساب VWAP
    "cum_vol": 0.0,         # مجموع الحجم لحساب VWAP
    "prev_close": None,     # إغلاق الشمعة السابقة
    "prev_vwap": None,      # VWAP الشمعة السابقة
    "vols": deque(maxlen=20),
    "highs": deque(maxlen=10),
    "lows": deque(maxlen=10),
    "last_alerts": {},
})


def send_telegram(message: str) -> None:
    if not TELEGRAM_TOKEN or not CHAT_ID:
        print(f"[NO TG CONFIG] {message}")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {
        "chat_id": CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        requests.post(url, json=payload, timeout=5)
    except Exception as exc:
        print(f"Telegram error: {exc}")


def can_alert(symbol: str, sig_type: str) -> bool:
    now = time.time()
    last = state[symbol]["last_alerts"].get(sig_type, 0)
    if now - last >= COOLDOWN_SECONDS:
        state[symbol]["last_alerts"][sig_type] = now
        return True
    return False


def process_bar(bar: dict) -> None:
    """معالجة شمعة دقيقة (1m) قادمة لحظياً من WebSocket."""
    symbol = bar.get("S", "").upper()
    o = float(bar.get("o", 0))
    h = float(bar.get("h", 0))
    l = float(bar.get("l", 0))
    c = float(bar.get("c", 0))
    v = float(bar.get("v", 0))

    if not symbol or v <= 0:
        return

    st = state[symbol]

    # 1) تحديث VWAP التراكمي
    typical_price = (h + l + c) / 3.0
    st["cum_pv"] += typical_price * v
    st["cum_vol"] += v
    vwap = st["cum_pv"] / st["cum_vol"]

    # 2) حساب الحجم النسبي RVOL (مقارنة بمتوسط آخر 20 شمعة)
    avg_vol = (sum(st["vols"]) / len(st["vols"])) if len(st["vols"]) >= 5 else v
    rvol = v / avg_vol if avg_vol > 0 else 1.0

    # 3) تقدير قوة السيولة الشرائية داخل الشمعة
    candle_range = max(h - l, 0.0001)
    buy_power = (c - l) / candle_range
    is_buy_heavy = (buy_power >= BUY_POWER_MIN) and (c > o)

    # 4) فحص الانضغاط والاختراق المحلي (على آخر 10 شموع)
    has_history = len(st["highs"]) >= 5
    local_high = max(st["highs"]) if has_history else h
    local_low = min(st["lows"]) if has_history else l
    range_pct = ((local_high - local_low) / max(local_low, 0.0001)) * 100.0
    is_squeezed = has_history and (range_pct <= SQUEEZE_PCT)

    # فلتر السعر
    price_ok = MIN_PRICE <= c <= MAX_PRICE

    # --- شروط الإشارات ---
    prev_c = st["prev_close"]
    prev_vwap = st["prev_vwap"]

    vwap_cross = (
        price_ok
        and prev_c is not None
        and prev_vwap is not None
        and prev_c <= prev_vwap
        and c > vwap
        and rvol >= RVOL_MULT
        and is_buy_heavy
    )

    momentum_bo = (
        price_ok
        and has_history
        and c > local_high
        and c > vwap
        and rvol >= RVOL_MULT
        and is_buy_heavy
    )

    explosive_setup = is_squeezed and momentum_bo

    # تحديث الذاكرة للشمعة القادمة
    st["vols"].append(v)
    st["highs"].append(h)
    st["lows"].append(l)
    st["prev_close"] = c
    st["prev_vwap"] = vwap

    # --- إرسال التنبيه ---
    sig_type = None
    title = ""
    if explosive_setup:
        sig_type = "EXPLOSIVE"
        title = "🚀 <b>سهم قابل للانفجار (Squeeze + BO)</b>"
    elif vwap_cross:
        sig_type = "VWAP_CROSS"
        title = "⚡ <b>تقاطع قوي فوق VWAP + سيولة</b>"
    elif momentum_bo:
        sig_type = "MOMENTUM_BO"
        title = "🔥 <b>زخم وسيولة داخلة (اختراق)</b>"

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
        print(f"ALERT SENT: {symbol} | {sig_type} | price={c:.4f} | rvol={rvol:.2f}")


async def run_stream() -> None:
    if not ALPACA_KEY or not ALPACA_SECRET:
        raise ValueError("يجب ضبط ALPACA_API_KEY و ALPACA_SECRET_KEY في متغيرات البيئة.")

    while True:
        try:
            print(f"Connecting to {WS_URL} ...")
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                # 1) المصادقة
                await ws.send(json.dumps({
                    "action": "auth",
                    "key": ALPACA_KEY,
                    "secret": ALPACA_SECRET,
                }))
                print("Auth response:", await ws.recv())

                # 2) الاشتراك في شموع الدقيقة اللحظية (bars)
                await ws.send(json.dumps({
                    "action": "subscribe",
                    "bars": WATCHLIST,
                }))
                print(f"Subscribed to {len(WATCHLIST)} symbols: {WATCHLIST}")

                # 3) استقبال البيانات لحظياً
                async for raw in ws:
                    events = json.loads(raw)
                    for event in events:
                        if event.get("T") == "b":  # 'b' = Minute Bar
                            process_bar(event)
                        elif event.get("T") == "error":
                            print("Stream error:", event)
        except Exception as exc:
            print(f"Connection dropped ({exc}). Reconnecting in 5s...")
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(run_stream())
