#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MOH4 - استراتيجية محمد 4 (فريم 5 دقائق) — نفس منطق MOH5 (1H) بالضبط
====================================================================

السوق: أعلى 100 عملة رابحة (24h) على Binance Spot USDT وقت المسح،
       من غير العملات المستقرة (ta.is_plain_usdt).

الشمعات (5m):
  1) شمعة قبل الإعداد (مرجع) = C1
  2) شمعة الإعداد (مقفولة) = C2:
     - خضراء: Close > Open
     - تقفل فوق هاي C1: Close2 > High1
     - سحبت سيولة: Low2 < Low1 (بعمق >= 0.1%)
     - الديل العلوي <= 15% من حجم الشمعة الكلي
     - قيمة تداول C2 >= 10,000 USDT
     - C1 مش Doji (High != Low)
  3) شمعة الـ5د اللي قفلت بعد C2 = C3:
     - التنبيه أول ما سعرها يلمس منطقة 40-60% من جسم C2.

بما إن المسح كل 5 دقائق، بنفحص C3 بعد ما تقفل (مفيش لمسة بتتفوت).
الفحص: كل 5 دقائق / 24 ساعة (GitHub Actions).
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

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

BASE_URL = os.environ.get("BINANCE_BASE", "https://data-api.binance.vision")
USER_AGENT = "moh4-scan/4.0"
TIMEFRAME = "5m"
STEP_MS = 5 * 60 * 1000
STATE_FILE = "moh4_state.json"
OUT_FILE = "moh4_matches.csv"
MAX_WORKERS = int(os.environ.get("MOH4_WORKERS", "8"))
TIMEOUT = 25

TOP_GAINERS_N = int(os.environ.get("MOH4_TOP_GAINERS_N", "100"))
MAX_UPPER_WICK_PCT = float(os.environ.get("MOH4_MAX_UPPER_WICK_PCT", "15"))
ZONE_LOW_PCT = float(os.environ.get("MOH4_ZONE_LOW_PCT", "40"))
ZONE_HIGH_PCT = float(os.environ.get("MOH4_ZONE_HIGH_PCT", "60"))
MIN_SWEEP_PCT = float(os.environ.get("MOH4_MIN_SWEEP_PCT", "0.1"))
MIN_C2_TURNOVER_USDT = float(os.environ.get("MOH4_MIN_C2_TURNOVER_USDT", "10000"))
EXCLUDE_C1_DOJI = os.environ.get("MOH4_EXCLUDE_C1_DOJI", "1") == "1"


def log(msg):
    line = f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)


def http_json(path, retries=4):
    url = BASE_URL + path
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code in (418, 429) or 500 <= e.code < 600:
                time.sleep(2 + attempt * 3)
                continue
            raise
        except Exception as e:
            last_err = e
            time.sleep(1 + attempt * 2)
    raise last_err


def fnum(v):
    try:
        return float(v)
    except Exception:
        return 0.0


def get_symbols():
    info = http_json("/api/v3/exchangeInfo")
    return {
        s["symbol"]
        for s in info.get("symbols", [])
        if s.get("status") == "TRADING"
        and s.get("isSpotTradingAllowed") is True
        and s.get("quoteAsset") == "USDT"
        and ta.is_plain_usdt(s["symbol"])
    }


def get_top_gainers(now_ms):
    """Top N 24h % gainers among Binance Spot USDT plain pairs at scan time."""
    valid = get_symbols()
    tickers = http_json("/api/v3/ticker/24hr")
    rows = []
    for t in tickers:
        sym = t.get("symbol", "")
        if sym not in valid:
            continue
        chg = fnum(t.get("priceChangePercent"))
        rows.append({
            "symbol": sym,
            "change_pct": round(chg, 2),
            "last_price": fnum(t.get("lastPrice")),
            "quote_volume_24h": fnum(t.get("quoteVolume")),
        })
    rows.sort(key=lambda x: x["change_pct"], reverse=True)
    return rows[:TOP_GAINERS_N]


def get_klines(symbol, interval, limit, start_time=None):
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    if start_time is not None:
        params["startTime"] = int(start_time)
    return http_json("/api/v3/klines?" + urllib.parse.urlencode(params))


def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"version": 4, "timeframe": TIMEFRAME, "setups": {}, "alerted": {}}


def save_state(state):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    os.replace(tmp, STATE_FILE)


def pack(k):
    return {
        "open_time": int(k[0]),
        "open": fnum(k[1]),
        "high": fnum(k[2]),
        "low": fnum(k[3]),
        "close": fnum(k[4]),
        "base_volume": fnum(k[5]),
        "close_time": int(k[6]),
    }


def ts_str(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def setup_key(symbol, c2_open_ms):
    return f"{symbol}|{ts_str(c2_open_ms)}"


def check_setup(gainer, now_ms):
    """C2 = last closed 5m, C1 = previous, C3 = closed 5m right after C2."""
    symbol = gainer["symbol"]
    try:
        rows = get_klines(symbol, TIMEFRAME, 6)
        closed = [k for k in rows if int(k[6]) < now_ms]
        if len(closed) < 3:
            return None
        c1, c2, c3 = pack(closed[-3]), pack(closed[-2]), pack(closed[-1])
        # ensure consecutive 5m candles
        if c2["open_time"] != c1["open_time"] + STEP_MS or c3["open_time"] != c2["open_time"] + STEP_MS:
            return None
        o1, h1, l1, c1c = c1["open"], c1["high"], c1["low"], c1["close"]
        o2, h2, l2, c2c = c2["open"], c2["high"], c2["low"], c2["close"]
        if o2 <= 0 or h2 <= l2:
            return None

        green = c2c > o2
        close_above_h1 = c2c > h1
        swept_l1 = l2 < l1
        total = h2 - l2
        upper_wick = h2 - max(o2, c2c)
        upper_wick_pct = (upper_wick / total) * 100 if total > 0 else 100.0
        small_upper_wick = upper_wick_pct <= MAX_UPPER_WICK_PCT

        if not (green and close_above_h1 and swept_l1 and small_upper_wick):
            return None

        if EXCLUDE_C1_DOJI and h1 == l1:
            return None
        sweep_pct = ((l1 - l2) / l1) * 100 if l1 else 0.0
        if sweep_pct < MIN_SWEEP_PCT:
            return None
        c2_turnover = c2["base_volume"] * ((o2 + h2 + l2 + c2c) / 4.0)
        if c2_turnover < MIN_C2_TURNOVER_USDT:
            return None

        body = c2c - o2
        zone_low = o2 + body * (ZONE_LOW_PCT / 100.0)
        zone_high = o2 + body * (ZONE_HIGH_PCT / 100.0)
        mid50 = o2 + body * 0.5

        return {
            "symbol": symbol,
            "change_pct_24h": gainer["change_pct"],
            "c1_time": ts_str(c1["open_time"]),
            "c2_time": ts_str(c2["open_time"]),
            "c3_time": ts_str(c3["open_time"]),
            "c2_open_ms": c2["open_time"],
            "c3_open_ms": c3["open_time"],
            "c1_high": h1, "c1_low": l1,
            "c2_open": o2, "c2_high": h2, "c2_low": l2, "c2_close": c2c,
            "upper_wick_pct": round(upper_wick_pct, 2),
            "sweep_pct": round(sweep_pct, 4),
            "c2_turnover_usdt": round(c2_turnover, 2),
            "zone_low": zone_low,
            "zone_high": zone_high,
            "mid50": mid50,
            "c3_low": c3["low"],
            "c3_high": c3["high"],
            "c3_close": c3["close"],
        }
    except Exception:
        return None


def touched_zone(setup, now_ms):
    """Find first 1m candle inside C3 (5m) that intersects the 40-60% zone."""
    try:
        c3_start = setup["c3_open_ms"]
        rows = get_klines(setup["symbol"], "1m", 10, start_time=c3_start)
        zlo, zhi = setup["zone_low"], setup["zone_high"]
        for k in rows:
            ot = int(k[0])
            if ot < c3_start or ot >= c3_start + STEP_MS:
                continue
            if int(k[6]) > now_ms + 1000:
                continue
            lo, hi, cl = fnum(k[3]), fnum(k[2]), fnum(k[4])
            if lo <= zhi and hi >= zlo:
                return {
                    "touch_time": ot if int(k[6]) > now_ms else int(k[6]),
                    "touch_low": lo,
                    "touch_high": hi,
                    "touch_close": cl,
                }
    except Exception:
        pass
    zlo, zhi = setup["zone_low"], setup["zone_high"]
    if min(setup["c3_low"], setup["c3_high"]) <= max(zlo, zhi) and max(setup["c3_low"], setup["c3_high"]) >= min(zlo, zhi):
        return {
            "touch_time": setup["c3_open_ms"] + STEP_MS,
            "touch_low": setup["c3_low"],
            "touch_high": setup["c3_high"],
            "touch_close": setup["c3_close"],
        }
    return None


def fmt(v):
    return ta.fmt_price(v)


def send_telegram(token, chat_id, text):
    if not token or not chat_id:
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = json.dumps({
        "chat_id": str(chat_id),
        "text": text,
        "disable_web_page_preview": True,
    }).encode("utf-8")
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            ok = bool(body.get("ok"))
            if not ok:
                log(f"TELEGRAM_ERR {body}")
            return ok
    except Exception as e:
        log(f"TELEGRAM_EXC {e}")
        return False


def build_alert(setup, touch, rank):
    zlo, zhi = setup["zone_low"], setup["zone_high"]
    tlo = fnum(touch.get("touch_low"))
    thi = fnum(touch.get("touch_high"))
    mid = fnum(setup["mid50"])
    touched_50 = (tlo <= mid <= thi) if (tlo and thi) else False
    near_50 = abs(fnum(touch.get("touch_close")) - mid) <= (abs(zhi - zlo) * 0.15) if zhi != zlo else False

    lines = [
        "🔔 MOH4 — رجوع لمنطقة 40-60% (5 دقائق)",
        f"العملة: {setup['symbol']}  (توب جينر #{rank} | 24h +{setup['change_pct_24h']:.2f}%)",
        f"شمعة الإعداد (5د): {setup['c2_time']} UTC",
        f"شمعة الاختبار (5د): {setup['c3_time']} UTC",
        "",
        "✅ شروط الإعداد (C2 مقابل C1):",
        f"- خضراء وأقفلت فوق هاي قبلها ({fmt(setup['c2_close'])} > {fmt(setup['c1_high'])})",
        f"- سحبت سيولة: لو C2 {fmt(setup['c2_low'])} تحت لو C1 {fmt(setup['c1_low'])} (سحب {setup['sweep_pct']:.2f}% ≥ {MIN_SWEEP_PCT:.1f}%)",
        f"- الديل العلوي: {setup['upper_wick_pct']:.2f}% (≤ {MAX_UPPER_WICK_PCT:.0f}%)",
        f"- حجم تداول C2: {setup['c2_turnover_usdt']:,.0f} USDT (≥ {MIN_C2_TURNOVER_USDT:,.0f})",
        "",
        "🎯 منطقة الاختبار (40-60% من جسم شمعة الإعداد):",
        f"- Open: {fmt(setup['c2_open'])}",
        f"- Close: {fmt(setup['c2_close'])}",
        f"- 40%: {fmt(zlo)}",
        f"- 50%: {fmt(mid)}" + ("  ✅ <<< لمس/قرب من 50%" if (touched_50 or near_50) else ""),
        f"- 60%: {fmt(zhi)}",
        "",
        f"📍 السعر لمس المنطقة (low={fmt(touch.get('touch_low'))} high={fmt(touch.get('touch_high'))} close={fmt(touch.get('touch_close'))})",
        f"⏰ وقت اللمس (UTC): {ts_str(int(touch.get('touch_time', 0)))}",
    ]
    if touched_50:
        lines.append("🔥 تأكيد إضافي: السعر لمس مستوى 50% من جسم شمعة الإعداد.")
    lines += [
        "",
        "الخطة: مراقبة reaction من المنطقة. (تنبيه آلي — ليس توصية مالية)",
    ]
    return "\n".join(lines)


def scan_once(send=True, force_alert=False):
    now_ms = int(time.time() * 1000)
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

    state = load_state()
    state.setdefault("setups", {})
    state.setdefault("alerted", {})
    state["last_run_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    state["timeframe"] = TIMEFRAME

    gainers = get_top_gainers(now_ms)
    rank_by_sym = {g["symbol"]: i for i, g in enumerate(gainers, 1)}
    log("TOP_GAINERS " + ", ".join(f"{i}.{g['symbol']}(+{g['change_pct']:.2f}%)" for i, g in enumerate(gainers, 1)))

    setups = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(check_setup, g, now_ms): g["symbol"] for g in gainers}
        for fu in as_completed(futs):
            r = fu.result()
            if r:
                setups.append(r)
    setups.sort(key=lambda x: rank_by_sym.get(x["symbol"], 99))
    log(f"SETUPS_FOUND={len(setups)}")

    for s in setups:
        state["setups"][setup_key(s["symbol"], s["c2_open_ms"])] = s

    fields = ["symbol", "change_pct_24h", "c1_time", "c2_time", "c3_time", "c1_high", "c1_low",
              "c2_open", "c2_high", "c2_low", "c2_close", "upper_wick_pct", "sweep_pct",
              "c2_turnover_usdt", "zone_low", "mid50", "zone_high", "c3_low", "c3_high", "c3_close"]
    with open(OUT_FILE, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(setups)

    alerts = 0
    for s in setups:
        k = setup_key(s["symbol"], s["c2_open_ms"])
        if state["alerted"].get(k) and not force_alert:
            continue
        touch = touched_zone(s, now_ms)
        if not touch:
            continue
        msg = build_alert(s, touch, rank_by_sym.get(s["symbol"], 0))
        log(f"ALERT {s['symbol']} zone {fmt(s['zone_low'])}-{fmt(s['zone_high'])} touch={fmt(touch.get('touch_close'))}")
        ok = True
        if send:
            ok = send_telegram(token, chat_id, msg)
            log(f"TELEGRAM_SENT={ok} symbol={s['symbol']}")
        else:
            print(msg)
        if ok:
            state["alerted"][k] = {
                "symbol": s["symbol"],
                "c2_time": s["c2_time"],
                "alerted_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                "touch_close": touch.get("touch_close"),
            }
            alerts += 1

    # keep 7 days of alerted keys (5m cadence)
    try:
        keep = {}
        cutoff = now_ms - 7 * 24 * 3600 * 1000
        for k, v in state.get("alerted", {}).items():
            t = v.get("c2_time")
            if t:
                tm = int(datetime.strptime(t, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp() * 1000)
                if tm >= cutoff:
                    keep[k] = v
        state["alerted"] = keep
    except Exception:
        pass

    save_state(state)
    log(f"DONE gainers={len(gainers)} setups={len(setups)} alerts={alerts}")
    return 0


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--no-telegram", action="store_true")
    p.add_argument("--force-alert", action="store_true")
    args = p.parse_args()
    return scan_once(send=not args.no_telegram, force_alert=args.force_alert)


if __name__ == "__main__":
    raise SystemExit(main())
