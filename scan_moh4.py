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
    ]
    return sorted(symbols)


def scan_symbol(symbol, now_ms, sweep_mode):
    try:
        klines = http_json(
            "/api/v3/klines?" + urllib.parse.urlencode(
                {"symbol": symbol, "interval": "1d", "limit": 6}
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

        if sweep_mode == "low":
            sweep_ok = swept_low
        elif sweep_mode == "any":
            sweep_ok = swept_low or swept_high
        else:
            sweep_ok = True

        if not (bullish and body_engulf and close_above_prev_high and sweep_ok):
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
            "quote_volume": float(last[7]),
            "trades": int(last[8]),
        }
    except Exception as e:
        print(f"WARN {symbol}: {e}", flush=True)
        return None


def build_message(matches, sweep_mode):
    candle_date = matches[0]["candle_date_utc"] if matches else (
        datetime.now(timezone.utc).date().isoformat()
    )
    now_txt = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    lines = [
        "🔔 استراتيجية محمد 4 — إغلاق يومي",
        f"📅 الشمعة: {candle_date} | UTC {now_txt}",
        f"✅ عدد العملات: {len(matches)}",
        "──────────────",
    ]

    if not matches:
        lines.append("مفيش إشارات النهاردة.")
    else:
        for i, m in enumerate(matches[:15], start=1):
            sweep_txt = "لو+هاي" if m["swept_prev_high"] else "لو"
            lines.append(
                f"{i}) {m['symbol']} | {m['close']:g} | {m['change_pct']:+.2f}% | "
                f"QV {m['quote_volume']:,.0f} | سحب: {sweep_txt}"
            )
        if len(matches) > 15:
            lines.append(f"... +{len(matches) - 15} عملة كمان في الـCSV")

    lines.append("──────────────")
    lines.append(f"الفريم: 1D | SweepMode: {sweep_mode} | Binance Spot")
    return "\n".join(lines)


def send_telegram(token, chat_id, text):
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = json.dumps(
        {
            "chat_id": str(chat_id),
            "text": text,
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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--sweep-mode",
        choices=["low", "any", "none"],
        default="low",
        help="low (افتراضي) = كسر لو الشمعة السابقة، any = لو أو هاي، none = بدون شرط",
    )
    parser.add_argument("--no-telegram", action="store_true")
    args = parser.parse_args()

    now_ms = int(time.time() * 1000)
    symbols = get_symbols()
    print(f"TOTAL_USDT_SPOT={len(symbols)} SWEEP_MODE={args.sweep_mode}", flush=True)

    matches = []
    done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(scan_symbol, sym, now_ms, args.sweep_mode): sym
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
        "quote_volume",
        "trades",
    ]
    with open(OUT_FILE, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(matches)

    print(f"RESULT_COUNT={len(matches)} SAVED={OUT_FILE}", flush=True)
    for m in matches:
        print(
            f"MATCH: {m['symbol']} | {m['candle_date_utc']} | close={m['close']:g} | "
            f"sweptLow={m['swept_prev_low']} sweptHigh={m['swept_prev_high']} | "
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
        send_telegram(token, chat_id, build_message(matches, args.sweep_mode))
        print("TELEGRAM_SENT=True", flush=True)
        return 0
    except Exception as e:
        print(f"TELEGRAM_ERROR={e}", flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
