#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
استراتيجية محمد 4 — سكان يومي على Binance Spot / USDT
الفريم: 1D | آخر شمعة يومية مقفولة

الشروط:
  1) الشمعة صعودية: Close > Open
  2) جسمها يغطي جسم الشمعة السابقة من تحت (Open <= Prev Body Bottom)
  3) الإغلاق فوق هاي الشمعة السابقة بالكامل (Close > Prev High)
  4) سحب سيولة من الشمعة السابقة: Low < PrevLow (كسر اللو بالذيل)

بيستخدم data-api.binance.vision (بيانات عامة) عشان يشتغل من سيرفرات GitHub.
بيبعت النتائج على تليجرام لو TELEGRAM_BOT_TOKEN و TELEGRAM_CHAT_ID موجودين.
"""

import argparse
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import ta

BASE_URL = os.environ.get("BINANCE_BASE", "https://data-api.binance.vision")
USER_AGENT = "moh4-scan/1.0 (+https://github.com)"
MAX_WORKERS = int(os.environ.get("MOH4_WORKERS", "10"))
OUT_FILE = "moh4_matches.csv"


def http_json(path, retries=4, timeout=25):
    url = BASE_URL + path
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last_err = e
            # 429 / 418 = rate limit، 5xx = مشكلة مؤقتة
            if e.code in (418, 429) or 500 <= e.code < 600:
                time.sleep(2 + attempt * 3)
                continue
            raise
        except Exception as e:  # network hiccup
            last_err = e
            time.sleep(1 + attempt * 2)
    raise last_err


def get_symbols():
    info = http_json("/api/v3/exchangeInfo")
    symbols = [
        s["symbol"]
        for s in info.get("symbols", [])
        if s.get("status") == "TRADING"
        and s.get("isSpotTradingAllowed") is True
        and s.get("quoteAsset") == "USDT"
        and ta.is_plain_usdt(s["symbol"])
    ]
    return sorted(symbols)


def scan_symbol(symbol, now_ms, sweep_mode, daily_mode="high"):
    try:
        klines = http_json(
            "/api/v3/klines?" + urllib.parse.urlencode(
                {"symbol": symbol, "interval": "1d", "limit": 25}
            )
        )
        if not klines or len(klines) < 2:
            return None

        # الشموع المقفولة فقط
        closed = [k for k in klines if int(k[6]) < now_ms]
        if len(closed) < 2:
            return None

        prev = closed[-2]
        last = closed[-1]

        po, ph, pl, pc = float(prev[1]), float(prev[2]), float(prev[3]), float(prev[4])
        o, h, l, c = float(last[1]), float(last[2]), float(last[3]), float(last[4])

        prev_body_top = max(po, pc)
        prev_body_bot = min(po, pc)

        bullish = c > o
        body_engulf = o <= prev_body_bot
        close_above_prev_high = c > ph
        swept_low = l < pl
        swept_high = h > ph

        # سحب سيولة SMC: كسر قاع سويّنغ سابق (آخر 10 شموع) والرجوع فوقه
        prior10 = closed[-11:-1] if len(closed) >= 11 else closed[:-1]
        swing_low_10 = min(float(k[3]) for k in prior10) if prior10 else pl
        deep_sweep = l < swing_low_10 and c > swing_low_10

        if sweep_mode == "low":
            sweep_ok = swept_low
        elif sweep_mode == "any":
            sweep_ok = swept_low or swept_high
        else:
            sweep_ok = True

        if daily_mode == "full4":
            ok = bullish and body_engulf and close_above_prev_high and sweep_ok
        else:
            # الوضع الافتراضي high = صعودية + إغلاق فوق هاي الشمعة السابقة
            ok = bullish and close_above_prev_high
        if not ok:
            return None

        open_time = datetime.fromtimestamp(int(last[0]) / 1000, tz=timezone.utc)
        change_pct = round(((c - o) / o) * 100, 2) if o else 0.0

        return {
            "symbol": symbol,
            "candle_date_utc": open_time.strftime("%Y-%m-%d"),
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "change_pct": change_pct,
            "prev_open": po,
            "prev_close": pc,
            "prev_high": ph,
            "prev_low": pl,
            "prev_body_top": prev_body_top,
            "prev_body_bot": prev_body_bot,
            "body_engulf": body_engulf,
            "close_above_prev_high": close_above_prev_high,
            "swept_prev_low": swept_low,
            "swept_prev_high": swept_high,
            "smc_sweep": bool(swept_low),
            "deep_sweep": bool(deep_sweep),
            "swing_low_10": swing_low_10,
            "quote_volume": float(last[7]),
            "trades": int(last[8]),
        }
    except Exception as e:
        print(f"WARN {symbol}: {e}", flush=True)
        return None


def closed_rows(symbol, interval, limit, now_ms):
    rows = http_json(
        "/api/v3/klines?"
        + urllib.parse.urlencode({"symbol": symbol, "interval": interval, "limit": limit})
    )
    return [k for k in rows if int(k[6]) < now_ms]


def enrich(m, now_ms):
    m["ta_score"] = 0
    m["ta_stars"] = ""
    m["ta_priority"] = "-"
    m["ta_reasons"] = ""
    m["entry"] = m["close"]
    m["stop"] = 0.0
    m["tp1"] = 0.0
    m["tp2"] = 0.0
    m["rr"] = 0.0
    m["rsi"] = 0.0
    m["atr_pct"] = 0.0
    try:
        daily = closed_rows(m["symbol"], "1d", 210, now_ms)
        h1 = closed_rows(m["symbol"], "1h", 210, now_ms)
        info = ta.technical_score(daily, h1)
        if not info:
            return m

        entry = m["close"]
        a = info["atr"]
        if a <= 0:
            a = entry * 0.02
        stop = min(m["low"], entry - 1.0 * a) * 0.999
        if stop >= entry:
            stop = entry - 1.5 * a
        risk = entry - stop
        tp1 = entry + 2.0 * a
        tp2 = entry + 4.0 * a
        rr = (tp1 - entry) / risk if risk > 0 else 0.0

        m.update(
            {
                "ta_score": info["score"],
                "ta_stars": info["stars"],
                "ta_priority": info["priority"],
                "ta_reasons": " | ".join(info["reasons"][:4]),
                "entry": round(entry, 10),
                "stop": round(stop, 10),
                "tp1": round(tp1, 10),
                "tp2": round(tp2, 10),
                "rr": round(rr, 2),
                "rsi": info["rsi"],
                "atr_pct": info["atr_pct"],
            }
        )
    except Exception as e:
        print(f"WARN ta {m['symbol']}: {e}", flush=True)
    return m


def btc_view(now_ms):
    try:
        d = closed_rows("BTCUSDT", "1d", 60, now_ms)
        h1 = closed_rows("BTCUSDT", "1h", 60, now_ms)
        closes = [float(k[4]) for k in d]
        h1c = [float(k[4]) for k in h1]
        price = float(h1[-1][4]) if h1 else closes[-1]
        e50 = ta.ema(closes, 50) if len(closes) >= 50 else ta.ema(closes, len(closes))
        e50h = ta.ema(h1c, 50)
        e200h = ta.ema(h1c, 200) if len(h1c) >= 200 else ta.ema(h1c, len(h1c))
        d_chg = (
            ((closes[-1] - closes[-2]) / closes[-2] * 100)
            if len(closes) >= 2 and closes[-2]
            else 0.0
        )
        return {
            "price": price,
            "daily_above": closes[-1] > e50,
            "daily_chg": round(d_chg, 2),
            "h1_trend": "صاعد" if e50h > e200h else "هابط",
        }
    except Exception:
        return None


def btc_line(v):
    if not v:
        return "₿ BTC: تعذر جلب البيانات"
    return (
        f"₿ BTC: {v['price']:,.0f}$ | 1D {'فوق' if v['daily_above'] else 'تحت'} EMA50 "
        f"({v['daily_chg']:+.2f}%) | 1H {v['h1_trend']}"
    )


def build_message(matches, sweep_mode, btc=None, daily_mode="high"):
    candle_date = (
        matches[0]["candle_date_utc"]
        if matches
        else datetime.now(timezone.utc).date().isoformat()
    )
    now_txt = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    high = sum(1 for m in matches if m.get("ta_score", 0) >= 70)
    mid = sum(1 for m in matches if 50 <= m.get("ta_score", 0) < 70)
    sweeps = sum(1 for m in matches if m.get("smc_sweep"))
    deeps = sum(1 for m in matches if m.get("deep_sweep"))
    lines = [
        "🔔 استراتيجية محمد 4 — إغلاق يومي",
        f"📅 الشمعة: {candle_date} | UTC {now_txt}",
        f"✅ العدد: {len(matches)} | ⭐⭐⭐ عالية: {high} | ⭐⭐ متوسطة: {mid}",
        f"💧 سحب لو الشمعة السابقة: {sweeps} | 🌊 سحب قاع 10 أيام: {deeps}",
        "──────────────",
    ]

    if not matches:
        lines.append("مفيش إشارات النهاردة.")
    else:
        for i, m in enumerate(matches, start=1):
            mark = "💧 " if m.get("smc_sweep") else ("🌊 " if m.get("deep_sweep") else "")
            lines.append(
                f"{i}) {mark}{m.get('ta_stars','')} {m['symbol']} | {m['close']:g} | "
                f"{m['change_pct']:+.2f}% | تقييم {m.get('ta_score',0)}"
            )
            lines.append(
                f"   دخول {ta.fmt_price(m['entry'])} | ستوب {ta.fmt_price(m['stop'])} | "
                f"هدف1 {ta.fmt_price(m['tp1'])} | هدف2 {ta.fmt_price(m['tp2'])} | RR {m['rr']:.1f}"
            )

    lines.append("──────────────")
    lines.append(btc_line(btc))
    lines.append("💧 سحب لو الشمعة السابقة | 🌊 سحب قاع 10 أيام (SMC) — علامات تمييز مش شرط")
    lines.append(f"1D | DailyMode {daily_mode} | SweepMode {sweep_mode} | Binance Spot USDT (USDT فقط)")
    return "\n".join(lines)


def send_telegram(token, chat_id, text, limit=3900):
    """بيبعت الرسالة، ولو طويلة بيقسّمها على أكتر من رسالة (حد تليجرام 4096)."""
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    chunks = []
    cur = ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > limit:
            if cur:
                chunks.append(cur)
            cur = line
        else:
            cur = f"{cur}\n{line}" if cur else line
    if cur:
        chunks.append(cur)

    for i, chunk in enumerate(chunks):
        payload = json.dumps(
            {
                "chat_id": str(chat_id),
                "text": chunk,
                "disable_web_page_preview": True,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={"Content-Type": "application/json; charset=utf-8"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=25) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        if not body.get("ok"):
            raise RuntimeError(f"Telegram error: {body}")
        print(f"TELEGRAM_CHUNK {i + 1}/{len(chunks)} sent", flush=True)
    return len(chunks)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--sweep-mode",
        choices=["low", "any", "none"],
        default="low",
        help="low (افتراضي) = كسر لو الشمعة السابقة، any = لو أو هاي، none = بدون شرط",
    )
    parser.add_argument("--no-telegram", action="store_true")
    parser.add_argument(
        "--daily-mode",
        choices=["high", "full4"],
        default="high",
        help="high (افتراضي) = صعودية + إغلاق فوق هاي السابقة | full4 = شروط محمد 4 كاملة",
    )
    args = parser.parse_args()

    now_ms = int(time.time() * 1000)
    symbols = get_symbols()
    print(
        f"TOTAL_USDT_SPOT={len(symbols)} SWEEP_MODE={args.sweep_mode} DAILY_MODE={args.daily_mode}",
        flush=True,
    )

    matches = []
    done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(scan_symbol, sym, now_ms, args.sweep_mode, args.daily_mode): sym
            for sym in symbols
        }
        for fut in as_completed(futures):
            done += 1
            res = fut.result()
            if res:
                matches.append(res)
            if done % 50 == 0:
                print(
                    f"PROGRESS {done}/{len(symbols)} matches={len(matches)}",
                    flush=True,
                )

    matches.sort(key=lambda m: m["quote_volume"], reverse=True)

    # تحليل فني لكل عملة + أولوية + دخول/ستوب/أهداف
    if matches:
        with ThreadPoolExecutor(max_workers=max(2, min(8, len(matches)))) as pool:
            list(pool.map(lambda m: enrich(m, now_ms), matches))
    matches.sort(
        key=lambda m: (
            m.get("ta_score", 0),
            bool(m.get("smc_sweep") or m.get("deep_sweep")),
            bool(m.get("smc_sweep")),
            m["quote_volume"],
        ),
        reverse=True,
    )
    print(f"TA_DONE enriched={len(matches)}", flush=True)

    fieldnames = [
        "symbol",
        "candle_date_utc",
        "open",
        "high",
        "low",
        "close",
        "change_pct",
        "prev_open",
        "prev_close",
        "prev_high",
        "prev_low",
        "prev_body_top",
        "prev_body_bot",
        "body_engulf",
        "close_above_prev_high",
        "swept_prev_low",
        "swept_prev_high",
        "smc_sweep",
        "deep_sweep",
        "swing_low_10",
        "quote_volume",
        "trades",
        "ta_score",
        "ta_priority",
        "ta_stars",
        "ta_reasons",
        "entry",
        "stop",
        "tp1",
        "tp2",
        "rr",
        "rsi",
        "atr_pct",
    ]
    with open(OUT_FILE, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(matches)

    print(f"RESULT_COUNT={len(matches)} SAVED={OUT_FILE}", flush=True)
    for m in matches:
        print(
            f"MATCH: {m['symbol']} | {m['candle_date_utc']} | close={m['close']:g} | "
            f"score={m.get('ta_score',0)} | sweep={'Y' if m.get('smc_sweep') else 'N'} | "
            f"entry={m['entry']:g} stop={m['stop']:g} "
            f"tp1={m['tp1']:g} tp2={m['tp2']:g} rr={m['rr']} | "
            f"QV={m['quote_volume']:,.0f}",
            flush=True,
        )

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

    if args.no_telegram:
        print("TELEGRAM_SKIPPED=flag", flush=True)
        return 0

    if not token or not chat_id:
        print("TELEGRAM_SKIPPED=missing_secrets", flush=True)
        return 1

    try:
        send_telegram(
            token,
            chat_id,
            build_message(matches, args.sweep_mode, btc_view(now_ms), args.daily_mode),
        )
        print("TELEGRAM_SENT=True", flush=True)
        return 0
    except Exception as e:
        print(f"TELEGRAM_ERROR={e}", flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
