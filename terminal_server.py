"""Local TradingView-style Forex Terminal server (zero external dependencies).

Serves `terminal.html` and exposes JSON endpoints powered by `forex_scanner.py`
for scanning all 24 pairs, fetching 30m/1h/4h candles, and managing the shortlist.
"""

from __future__ import annotations

import base64
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import forex_scanner as fs

ROOT = Path(__file__).resolve().parent
SCAN_FILE = ROOT / "scan_shortlist.json"
SHORTLIST_FILE = ROOT / "user_shortlist.json"
PLACED_LIMITS_FILE = ROOT / "data" / "placed_limits.json"
ALERTS_FILE = ROOT / "data" / "price_alerts.json"
FLAGGED_FILE = ROOT / "data" / "flagged_pairs.json"
DRAWINGS_FILE = ROOT / "data" / "user_drawings.json"
WINNERS_DIR = ROOT / "data" / "ai_winners"
NEWS_CACHE_FILE = ROOT / "data" / "ff_news_cache.json"
NEWS_TTL_SEC = 3 * 24 * 3600
HTML_FILE = ROOT / "terminal.html"

_CANDLE_CACHE: dict[tuple[str, str], tuple[float, list[fs.Candle]]] = {}
_REFRESHING: set[tuple[str, str]] = set()
_CACHE_LOCK = threading.Lock()
_LIMITS_LOCK = threading.Lock()
_ALERTS_LOCK = threading.Lock()
_FLAGGED_LOCK = threading.Lock()
_DRAWINGS_LOCK = threading.Lock()
_NEWS_LOCK = threading.Lock()
_SENT_NEWS_ALERTS: set[str] = set()

_SYNCED_DOCS = {
    "placed_limits.json",
    "price_alerts.json",
    "flagged_pairs.json",
    "user_drawings.json",
    "user_shortlist.json",
    "scan_shortlist.json",
}
_FIRESTORE_LOCK = threading.Lock()
_FIRESTORE_DB = None
_FIRESTORE_INIT_DONE = False


def _get_firestore_db():
    global _FIRESTORE_DB, _FIRESTORE_INIT_DONE
    if _FIRESTORE_INIT_DONE:
        return _FIRESTORE_DB
    with _FIRESTORE_LOCK:
        if _FIRESTORE_INIT_DONE:
            return _FIRESTORE_DB
        _FIRESTORE_INIT_DONE = True
        try:
            import firebase_admin
            from firebase_admin import credentials, firestore

            cred_json = os.environ.get("FIREBASE_CREDENTIALS_JSON", "").strip()
            cred_path = os.environ.get("FIREBASE_CREDENTIALS_PATH", "").strip()
            if cred_json:
                cred = credentials.Certificate(json.loads(cred_json))
            elif cred_path and Path(cred_path).exists():
                cred = credentials.Certificate(cred_path)
            else:
                return None

            if not firebase_admin._apps:
                firebase_admin.initialize_app(cred)
            _FIRESTORE_DB = firestore.client()
            print("[Firebase] Firestore sync enabled.", flush=True)
        except Exception as exc:
            print(f"[Firebase] Disabled ({exc})", flush=True)
            _FIRESTORE_DB = None
        return _FIRESTORE_DB


def _firestore_load(filename: str):
    if filename not in _SYNCED_DOCS:
        return None
    db = _get_firestore_db()
    if db is None:
        return None
    try:
        doc_id = filename.removesuffix(".json")
        snap = db.collection("terminal_state").document(doc_id).get()
        if snap.exists:
            payload = (snap.to_dict() or {}).get("payload_json")
            if isinstance(payload, str) and payload:
                return json.loads(payload)
    except Exception as exc:
        print(f"[Firebase] Read error for {filename}: {exc}", flush=True)
    return None


def _firestore_save(filename: str, data) -> None:
    if filename not in _SYNCED_DOCS:
        return
    db = _get_firestore_db()
    if db is None:
        return
    try:
        doc_id = filename.removesuffix(".json")
        db.collection("terminal_state").document(doc_id).set(
            {
                "payload_json": json.dumps(data),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
        )
    except Exception as exc:
        print(f"[Firebase] Write error for {filename}: {exc}", flush=True)
_SENT_DAILY_NEWS_DIGEST: set[str] = set()
_SENT_PRICE_ALERTS: set[str] = set()
CACHE_TTL_SEC = 10.0


def _load_env_var(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if val:
        return val
    env_path = ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.startswith(f"{name}="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return ""


def _send_telegram(text: str) -> bool:
    token = _load_env_var("TELEGRAM_BOT_TOKEN")
    if not token:
        return False
    chat_id = _load_env_var("TELEGRAM_CHAT_ID")
    if not chat_id:
        try:
            with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/getUpdates", timeout=8) as r:
                updates = json.loads(r.read().decode("utf-8")).get("result") or []
            for u in reversed(updates):
                cid = (u.get("message") or u.get("channel_post") or {}).get("chat", {}).get("id")
                if cid:
                    chat_id = str(cid)
                    os.environ["TELEGRAM_CHAT_ID"] = chat_id
                    break
        except Exception:
            return False
    if not chat_id:
        return False
    try:
        payload = urllib.parse.urlencode({"chat_id": chat_id, "text": text}).encode("utf-8")
        req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=payload, method="POST")
        with urllib.request.urlopen(req, timeout=8) as resp:
            return resp.status == 200
    except Exception:
        return False


def _news_alert_loop() -> None:
    """Check every 30s: 7:00 AM IST daily High-Impact digest + 5-min pre-news Telegram alerts."""
    ist = timezone(timedelta(hours=5, minutes=30))
    while True:
        try:
            events = _get_high_impact_news()
            now_ist = datetime.now(ist)
            today_key = now_ist.strftime("%Y-%m-%d")
            if now_ist.hour == 7 and now_ist.minute < 10 and today_key not in _SENT_DAILY_NEWS_DIGEST:
                todays = []
                for ev in events:
                    ev_ist = datetime.fromtimestamp(ev["ts_ms"] / 1000, tz=ist)
                    if ev_ist.date() == now_ist.date():
                        t_str = ev_ist.strftime("%I:%M %p").lstrip("0")
                        todays.append((ev["ts_ms"], f"• {ev['country']} — {t_str} IST"))
                todays.sort(key=lambda x: x[0])
                msg = (
                    f"📅 High Impact News Today ({now_ist.strftime('%d %b')}):\n"
                    + ("\n".join(line for _, line in todays) if todays else "No High-Impact (Red) news today.")
                )
                if _send_telegram(msg):
                    _SENT_DAILY_NEWS_DIGEST.add(today_key)

            now_ms = int(time.time() * 1000)
            for ev in events:
                diff_ms = ev["ts_ms"] - now_ms
                if 0 < diff_ms <= 5 * 60 * 1000:
                    key = f"{ev['country']}|{ev['ts_ms']}"
                    if key not in _SENT_NEWS_ALERTS:
                        mins = max(1, int((diff_ms + 59999) // 60000))
                        t_local = datetime.fromtimestamp(ev["ts_ms"] / 1000, tz=ist).strftime("%I:%M %p").lstrip("0")
                        if _send_telegram(f"🔔 High Impact News ({ev['country']}) in ~{mins} min ({t_local} IST)"):
                            _SENT_NEWS_ALERTS.add(key)
        except Exception:
            pass
        time.sleep(30)


def _price_alert_loop() -> None:
    """Check every 60s: 0.65 Fib alert on scanned pairs, and 0.75 Fib reminder on placed limits."""
    while True:
        try:
            with _LIMITS_LOCK:
                limits_list = list(_load_placed_limits().values())
            placed_keys = {item.get("key") for item in limits_list if item.get("key")}

            scan_setups: list[dict] = []
            if SCAN_FILE.exists():
                try:
                    scan_setups = json.loads(SCAN_FILE.read_text(encoding="utf-8")).get("setups") or []
                except Exception:
                    scan_setups = []

            latest_price_by_pair: dict[tuple[str, str], float] = {}

            def _get_price(pair: str, tf: str) -> float | None:
                k = (pair, tf)
                if k in latest_price_by_pair:
                    return latest_price_by_pair[k]
                try:
                    bars = fetch_chart_candles(pair, tf, max_bars=10, use_cache=True)
                    if bars:
                        latest_price_by_pair[k] = bars[-1].close
                        return bars[-1].close
                except Exception:
                    return None
                return None

            # 1. Scanned + Placed Limit pairs reaching 0.65 Fib level
            combined_065 = list(scan_setups) + [item.get("setup") or {} for item in limits_list]
            for s in combined_065:
                pair, tf = s.get("pair"), s.get("timeframe")
                if not pair or not tf:
                    continue
                tp, sl = s.get("tp_000"), s.get("sl_100")
                if tp is None or sl is None:
                    continue
                price = _get_price(pair, tf)
                if price is None:
                    continue
                fib_65 = tp + 0.65 * (sl - tp)
                is_short = sl > tp
                reached_65 = (fib_65 <= price < sl) if is_short else (sl < price <= fib_65)
                if reached_65:
                    akey = f"065|{pair}|{tf}|{s.get('swing_extreme_ts')}"
                    if akey not in _SENT_PRICE_ALERTS:
                        if _send_telegram(f"📍 {pair} ({tf}) near entry (reached 0.65 Fib)"):
                            _SENT_PRICE_ALERTS.add(akey)

            # 2. Placed limits near 0.75 Fib level
            for item in limits_list:
                s = item.get("setup") or {}
                pair, tf = item.get("pair") or s.get("pair"), item.get("timeframe") or s.get("timeframe")
                if not pair or not tf:
                    continue
                tp, sl = s.get("tp_000"), s.get("sl_100")
                if tp is None or sl is None:
                    continue
                price = _get_price(pair, tf)
                if price is None:
                    continue
                fib_75 = tp + 0.75 * (sl - tp)
                tol = fs.pip_size(pair) * 5.0
                is_short = sl > tp
                near_75 = (fib_75 - tol <= price < sl) if is_short else (sl < price <= fib_75 + tol)
                if near_75:
                    akey = f"075|{pair}|{tf}|{item.get('placed_at')}"
                    if akey not in _SENT_PRICE_ALERTS:
                        if _send_telegram(f"⏳ {pair} ({tf}) is near 0.75 level — did you place the limits?"):
                            _SENT_PRICE_ALERTS.add(akey)

            # 3. Custom user price alerts
            with _ALERTS_LOCK:
                alerts = _load_alerts()
            if alerts:
                remaining_alerts = []
                changed = False
                for al in alerts:
                    pair = al.get("pair")
                    target = float(al.get("price", 0))
                    cond = al.get("condition", "above")
                    try:
                        bars = fetch_chart_candles(pair, "30m", max_bars=4, use_cache=True)
                    except Exception:
                        bars = []
                    if not bars:
                        remaining_alerts.append(al)
                        continue
                    last_bar = bars[-1]
                    hit = (last_bar.high >= target) if cond == "above" else (last_bar.low <= target)
                    if hit:
                        note_part = f" — {al['note']}" if al.get("note") else ""
                        _send_telegram(f"🔔 Price Alert: {pair} hit {target}{note_part}")
                        changed = True
                    else:
                        remaining_alerts.append(al)
                if changed:
                    with _ALERTS_LOCK:
                        _save_alerts(remaining_alerts)
        except Exception:
            pass
        time.sleep(60)


def _get_high_impact_news() -> list[dict]:
    """Fetch Forex Factory High-Impact (red) news once every 3 days and cache to disk."""
    with _NEWS_LOCK:
        cached_events: list[dict] = []
        if NEWS_CACHE_FILE.exists():
            try:
                cached = json.loads(NEWS_CACHE_FILE.read_text(encoding="utf-8"))
                cached_events = cached.get("events") or []
                if time.time() - float(cached.get("fetched_at", 0)) < NEWS_TTL_SEC:
                    return cached_events
            except Exception:
                pass
        try:
            req = urllib.request.Request(
                "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
                headers={"User-Agent": "Mozilla/5.0"},
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            events: list[dict] = []
            for item in raw:
                if item.get("impact") != "High":
                    continue
                country = str(item.get("country") or "").upper()
                date_str = str(item.get("date") or "")
                if not country or not date_str:
                    continue
                try:
                    dt = datetime.fromisoformat(date_str)
                    events.append({
                        "country": country,
                        "title": str(item.get("title") or "").strip(),
                        "ts_ms": int(dt.timestamp() * 1000),
                        "date": date_str,
                    })
                except Exception:
                    continue
            NEWS_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
            NEWS_CACHE_FILE.write_text(
                json.dumps({"fetched_at": time.time(), "events": events}, indent=2),
                encoding="utf-8",
            )
            return events
        except Exception:
            return cached_events


def _rate_chart_with_gemini(image_b64: str, setup: dict | None, pair: str, tf: str, entry_level: float, news_soon: bool) -> dict:
    """Rate a chart on-demand using Gemini Vision + 1 matching winning reference chart."""
    key = _load_env_var("GEMINI_API_KEY")
    if not key:
        raise ValueError("GEMINI_API_KEY not configured")

    direction = (setup or {}).get("direction", "")
    ref_file = WINNERS_DIR / ("win_long.png" if direction == "Long" else "win_short.png")
    if not ref_file.exists():
        ref_file = WINNERS_DIR / "win_short.png"

    prompt = (
        "You are an expert Forex trader grading a setup strictly against the user's LQ Grab + body-closure BOS + "
        "FVG (0.5 equilibrium) + 0.75/0.81 Fib strategy (learned from 15 winning reference setups).\n"
        "High score (8-10): Clear prior swing Liquidity Grab, strong impulsive directional displacement (NOT choppy overlapping bars), "
        "decisive BOS body closure, clean FVG/OB sitting at 0.75/0.81, clean structure.\n"
        "Low score / Reasons to avoid: Choppy sideways candles, weak/slow leg, single aggressive candle pushing 0.5->0.75, "
        "unclear liquidity sweep, already mitigated/chopped entry, or High-Impact news nearby.\n"
        f"Current Chart: {pair} ({tf}), Direction: {direction or 'Unknown'}, Entry Level: {entry_level}, "
        f"FVG: {(setup or {}).get('fvg_zone', 'N/A')}, Bars Waiting: {(setup or {}).get('bars_waiting', 'N/A')}, "
        f"High-Impact News Within 1h: {news_soon}.\n"
        "Image 1 is a reference WINNER example. Image 2 is the LIVE chart to grade.\n"
        "Return strict JSON: {\"score\": <1-10 int>, \"verdict\": \"TAKE\"|\"CAUTION\"|\"AVOID\", "
        "\"summary\": \"<1 concise sentence>\", \"reasons_to_avoid\": [\"<reason 1>\", ...]}"
    )

    parts: list[dict] = [{"text": prompt}]
    if image_b64:
        if ref_file.exists():
            ref_b64 = base64.b64encode(ref_file.read_bytes()).decode("ascii")
            parts.append({"inline_data": {"mime_type": "image/png", "data": ref_b64}})
        clean_b64 = image_b64.split(",", 1)[-1]
        mime = "image/jpeg" if "image/jpeg" in image_b64[:40] else "image/png"
        parts.append({"inline_data": {"mime_type": mime, "data": clean_b64}})
    elif setup:
        tp = float(setup.get("tp_000", 0) or 0)
        sl = float(setup.get("sl_100", 0) or 0)
        lp = float(setup.get("last_price", 0) or 0)
        ratio = ((lp - tp) / (sl - tp)) if sl != tp else 0.0
        parts[0]["text"] += (
            f"\nNo screenshot attached (background shortlist scan). Numeric metrics: "
            f"Last Price={lp}, TP(0.0)={tp}, SL(1.0)={sl}, Fib Ratio={ratio:.2f}, "
            f"Status={setup.get('status', '')}."
        )

    payload = json.dumps({
        "contents": [{"parts": parts}],
        "generationConfig": {"responseMimeType": "application/json", "temperature": 0.2},
    }).encode("utf-8")

    last_err = None
    for model in ("gemini-3.5-flash-lite", "gemini-flash-latest", "gemini-3.5-flash"):
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={key}"
        req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            text = raw["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(text)
            parsed["model"] = model
            return parsed
        except Exception as exc:
            last_err = exc
    raise RuntimeError(f"Gemini Vision failed: {last_err}")


def _refresh_candles(pair: str, tf: str) -> list[fs.Candle]:
    """Fetch fresh candles from Yahoo Finance and update RAM cache (1h also populates 2h & 4h)."""
    if tf in ("1h", "2h", "4h"):
        ticker = pair.replace("/", "") + "=X"
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval=1h&range=25d"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            data = json.loads(resp.read().decode("utf-8"))

        result = data["chart"]["result"][0]
        timestamps = result.get("timestamp") or []
        quote = result["indicators"]["quote"][0]
        opens = quote.get("open") or []
        highs = quote.get("high") or []
        lows = quote.get("low") or []
        closes = quote.get("close") or []

        h1_candles: list[fs.Candle] = []
        buckets_2h: dict[int, fs.Candle] = {}
        buckets_4h: dict[int, fs.Candle] = {}
        for ts, o, h, l, c in zip(timestamps, opens, highs, lows, closes):
            if None in (o, h, l, c):
                continue
            ts_ms = int(ts) * 1000
            fo, fh, fl, fc = float(o), float(h), float(l), float(c)
            h1_candles.append(fs.Candle(ts_ms, fo, fh, fl, fc))
            for step_ms, bmap in ((7_200_000, buckets_2h), (14_400_000, buckets_4h)):
                b_ms = (ts_ms // step_ms) * step_ms
                if b_ms not in bmap:
                    bmap[b_ms] = fs.Candle(b_ms, fo, fh, fl, fc)
                else:
                    prev = bmap[b_ms]
                    prev.high = max(prev.high, fh)
                    prev.low = min(prev.low, fl)
                    prev.close = fc

        h1_tail = h1_candles[-220:]
        h2_tail = [buckets_2h[k] for k in sorted(buckets_2h)][-220:]
        h4_tail = [buckets_4h[k] for k in sorted(buckets_4h)][-220:]
        ts_now = time.monotonic()
        with _CACHE_LOCK:
            _CANDLE_CACHE[(pair, "1h")] = (ts_now, h1_tail)
            _CANDLE_CACHE[(pair, "2h")] = (ts_now, h2_tail)
            _CANDLE_CACHE[(pair, "4h")] = (ts_now, h4_tail)
        if tf == "4h":
            return h4_tail
        if tf == "2h":
            return h2_tail
        return h1_tail

    candles = fs.fetch_candles(pair, tf, max_bars=220)
    with _CACHE_LOCK:
        _CANDLE_CACHE[(pair, tf)] = (time.monotonic(), candles)
    return candles


def _bg_refresh(pair: str, tf: str) -> None:
    key = (pair, tf)
    try:
        _refresh_candles(pair, tf)
    except Exception:
        pass
    finally:
        with _CACHE_LOCK:
            _REFRESHING.discard(key)


def fetch_chart_candles(pair: str, tf: str, max_bars: int = 220, use_cache: bool = True) -> list[fs.Candle]:
    """Stale-while-revalidate candle fetch: instant (<1ms) whenever cached."""
    now = time.monotonic()
    key = (pair, tf)
    if use_cache:
        with _CACHE_LOCK:
            hit = _CANDLE_CACHE.get(key)
            if hit:
                age = now - hit[0]
                if age >= CACHE_TTL_SEC and key not in _REFRESHING:
                    _REFRESHING.add(key)
                    threading.Thread(target=_bg_refresh, args=(pair, tf), daemon=True).start()
                return hit[1][-max_bars:]

    return _refresh_candles(pair, tf)[-max_bars:]


TERMINAL_TIMEFRAMES = ("4h", "2h", "1h", "30m")


def _scan_pair_all_tfs(pair: str) -> tuple[list[fs.Setup], list[str]]:
    found: list[fs.Setup] = []
    errs: list[str] = []
    for tf in ("1h", "30m"):
        try:
            candles = fetch_chart_candles(pair, tf, max_bars=220, use_cache=False)
            for fn in (fs.scan_bearish, fs.scan_bullish):
                res = fn(pair, tf, candles[-110:])
                if res:
                    found.append(res)
        except Exception as exc:
            errs.append(f"{pair} {tf}: {exc}")
    # 2h & 4h were already populated in _CANDLE_CACHE by the 1h fetch above!
    for tf in ("2h", "4h"):
        try:
            agg_candles = fetch_chart_candles(pair, tf, max_bars=220, use_cache=True)
            for fn in (fs.scan_bearish, fs.scan_bullish):
                res = fn(pair, tf, agg_candles[-110:])
                if res:
                    found.append(res)
        except Exception as exc:
            errs.append(f"{pair} {tf}: {exc}")
    return found, errs


def run_full_scan() -> dict:
    """Run parallel 24-pair scan (4h, 1h & 30m) and persist to scan_shortlist.json + Supabase."""
    setups: list[fs.Setup] = []
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {pool.submit(_scan_pair_all_tfs, pair): pair for pair in fs.FOREX_PAIRS}
        for fut in as_completed(futures):
            pair = futures[fut]
            try:
                f_setups, f_errs = fut.result()
                setups.extend(f_setups)
                errors.extend(f_errs)
            except Exception as exc:
                errors.append(f"{pair}: {exc}")

    setups.sort(key=lambda s: (s.distance_pips, s.bars_waiting))
    setup_list = [asdict(s) for s in setups]

    payload = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "total_pairs": len(fs.FOREX_PAIRS),
        "pairs": fs.FOREX_PAIRS,
        "setups": setup_list,
        "errors": errors,
    }
    SCAN_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def load_cached_scan() -> dict:
    if SCAN_FILE.exists():
        data = json.loads(SCAN_FILE.read_text(encoding="utf-8"))
        data.setdefault("pairs", fs.FOREX_PAIRS)
        return data
    return run_full_scan()


def load_shortlist(scan_data: dict) -> list[str]:
    if SHORTLIST_FILE.exists():
        return json.loads(SHORTLIST_FILE.read_text(encoding="utf-8"))
    seen: list[str] = []
    for s in scan_data.get("setups", []):
        if s.get("status") == "Pending @ 0.81" and s["pair"] not in seen:
            seen.append(s["pair"])
    return seen


def _load_json_file(path: Path, default):
    if path.exists():
        raw = path.read_text(encoding="utf-8").strip()
        if raw:
            data = json.loads(raw)
            if isinstance(data, type(default)):
                return data
    remote = _firestore_load(path.name)
    if remote is not None and isinstance(remote, type(default)):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(remote, indent=2), encoding="utf-8")
        return remote
    return default


def _save_json_file(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")
    _firestore_save(path.name, data)


def _load_placed_limits() -> dict[str, dict]:
    return _load_json_file(PLACED_LIMITS_FILE, {})


def _save_placed_limits(limits_map: dict[str, dict]) -> None:
    _save_json_file(PLACED_LIMITS_FILE, limits_map)


def _load_alerts() -> list[dict]:
    return _load_json_file(ALERTS_FILE, [])


def _save_alerts(alerts: list[dict]) -> None:
    _save_json_file(ALERTS_FILE, alerts)


class TerminalHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        return  # Keep console clean

    def _send_json(self, obj: object, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(obj, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        return json.loads(raw.decode("utf-8"))

    def _send_html(self, html_path: Path) -> None:
        body = html_path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/logo.png", "/favicon.ico"):
            logo_file = ROOT / "logo.png"
            if not logo_file.exists():
                self._send_json({"error": "logo.png missing"}, HTTPStatus.NOT_FOUND)
                return
            body = logo_file.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "image/png")
            self.send_header("Cache-Control", "public, max-age=0, must-revalidate")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/":
            if not HTML_FILE.exists():
                self._send_json({"error": "terminal.html missing"}, HTTPStatus.NOT_FOUND)
                return
            self._send_html(HTML_FILE)
            return

        if parsed.path == "/api/cached-scan":
            scan_data = load_cached_scan()
            scan_data["shortlist"] = load_shortlist(scan_data)
            self._send_json(scan_data)
            return

        if parsed.path == "/api/scan":
            scan_data = run_full_scan()
            pending_pairs: list[str] = []
            for s in scan_data["setups"]:
                if s["status"] == "Pending @ 0.81" and s["pair"] not in pending_pairs:
                    pending_pairs.append(s["pair"])
            SHORTLIST_FILE.write_text(json.dumps(pending_pairs, indent=2), encoding="utf-8")
            scan_data["shortlist"] = pending_pairs
            self._send_json(scan_data)
            return

        if parsed.path == "/api/candles":
            qs = urllib.parse.parse_qs(parsed.query)
            pair = qs.get("pair", ["EUR/USD"])[0]
            tf = qs.get("tf", ["30m"])[0]
            force = qs.get("force", ["0"])[0] == "1"
            if pair not in fs.FOREX_PAIRS or tf not in ("30m", "1h", "2h", "4h"):
                self._send_json({"error": "Invalid pair or timeframe"}, HTTPStatus.BAD_REQUEST)
                return
            try:
                candles = fetch_chart_candles(pair, tf, use_cache=not force)
                by_sec: dict[int, dict] = {}
                for c in candles:
                    t_sec = c.ts_ms // 1000
                    by_sec[t_sec] = {
                        "time": t_sec,
                        "open": c.open,
                        "high": c.high,
                        "low": c.low,
                        "close": c.close,
                    }
                bars = [by_sec[t] for t in sorted(by_sec)]
                setups: list[dict] = []
                for fn in (fs.scan_bearish, fs.scan_bullish):
                    res = fn(pair, tf, candles[-110:])
                    if res:
                        setups.append(asdict(res))
                self._send_json({
                    "pair": pair,
                    "tf": tf,
                    "precision": 3 if pair.endswith("JPY") else 5,
                    "bars": bars,
                    "setups": setups,
                })
            except Exception as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)
            return

        if parsed.path == "/api/limits":
            with _LIMITS_LOCK:
                limits = list(_load_placed_limits().values())
            self._send_json({"limits": limits})
            return

        if parsed.path == "/api/news":
            self._send_json({"events": _get_high_impact_news()})
            return

        if parsed.path == "/api/alerts":
            with _ALERTS_LOCK:
                alerts = _load_alerts()
            self._send_json({"alerts": alerts})
            return

        if parsed.path == "/api/sync":
            with _FLAGGED_LOCK:
                flagged = _load_json_file(FLAGGED_FILE, [])
            with _DRAWINGS_LOCK:
                drawings = _load_json_file(DRAWINGS_FILE, {})
            self._send_json({"flagged": flagged, "drawings": drawings})
            return

        self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/shortlist":
            data = self._read_json()
            pairs = [p for p in data.get("shortlist", []) if p in fs.FOREX_PAIRS]
            SHORTLIST_FILE.write_text(json.dumps(pairs, indent=2), encoding="utf-8")
            self._send_json({"shortlist": pairs})
            return

        try:
            if parsed.path == "/api/limits/place":
                data = self._read_json()
                setup = data.get("setup")
                if not isinstance(setup, dict) or not setup.get("pair") or not setup.get("timeframe"):
                    raise ValueError("setup must be a dict containing pair and timeframe")
                entry_level = round(float(data.get("entry_level", 0.81)), 2)
                if entry_level not in (0.75, 0.81):
                    raise ValueError("entry_level must be 0.75 or 0.81")
                placed_at = data.get("placed_at") or datetime.now(timezone.utc).isoformat()
                setup = dict(setup)
                tp_000 = float(setup.get("tp_000", 0) or 0)
                sl_100 = float(setup.get("sl_100", 0) or 0)
                digits = 3 if str(setup["pair"]).endswith("JPY") else 5
                entry_price = round(tp_000 + entry_level * (sl_100 - tp_000), digits)
                key = f"{setup['pair']}|{setup['timeframe']}"
                record = {
                    "key": key,
                    "pair": setup["pair"],
                    "timeframe": setup["timeframe"],
                    "direction": setup.get("direction", ""),
                    "entry_level": entry_level,
                    "entry_price": entry_price,
                    "sl_price": round(sl_100, digits),
                    "tp_price": round(tp_000, digits),
                    "lot_size": round(float(data.get("lot_size") or 0), 2),
                    "risk_amount": float(data.get("risk_amount") or 0),
                    "risk_currency": str(data.get("risk_currency") or "USD"),
                    "placed_at": placed_at,
                    "setup": setup,
                }
                with _LIMITS_LOCK:
                    limits_map = _load_placed_limits()
                    limits_map[key] = record
                    _save_placed_limits(limits_map)
                    limits = list(limits_map.values())
                self._send_json({"ok": True, "limits": limits})
                return

            if parsed.path == "/api/limits/remove":
                data = self._read_json()
                key = data.get("key")
                if not key and data.get("pair") and data.get("timeframe"):
                    key = f"{data['pair']}|{data['timeframe']}"
                if not key:
                    raise ValueError("key (or pair and timeframe) is required")
                with _LIMITS_LOCK:
                    limits_map = _load_placed_limits()
                    limits_map.pop(key, None)
                    _save_placed_limits(limits_map)
                    limits = list(limits_map.values())
                self._send_json({"ok": True, "limits": limits})
                return

            if parsed.path == "/api/alerts/add":
                data = self._read_json()
                pair = str(data.get("pair") or "").strip()
                if pair not in fs.FOREX_PAIRS:
                    raise ValueError("Invalid pair")
                price = float(data["price"])
                cond = data.get("condition")
                if cond not in ("above", "below"):
                    ref = float(data.get("ref_price", price))
                    cond = "above" if price >= ref else "below"
                alert_obj = {
                    "id": f"{int(time.time() * 1000)}_{pair.replace('/', '')}",
                    "pair": pair,
                    "price": price,
                    "condition": cond,
                    "note": str(data.get("note") or "").strip(),
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
                with _ALERTS_LOCK:
                    alerts = _load_alerts()
                    alerts.append(alert_obj)
                    _save_alerts(alerts)
                self._send_json({"ok": True, "alerts": alerts})
                return

            if parsed.path == "/api/alerts/remove":
                data = self._read_json()
                aid = str(data.get("id") or "")
                with _ALERTS_LOCK:
                    alerts = [a for a in _load_alerts() if a.get("id") != aid]
                    _save_alerts(alerts)
                self._send_json({"ok": True, "alerts": alerts})
                return

            if parsed.path == "/api/ai/rate":
                data = self._read_json()
                img = str(data.get("image_b64") or "")
                setup = data.get("setup")
                if not img and not setup:
                    raise ValueError("image_b64 or setup is required")
                pair = str(data.get("pair") or "")
                tf = str(data.get("tf") or "")
                res = _rate_chart_with_gemini(
                    img,
                    data.get("setup"),
                    pair,
                    tf,
                    float(data.get("entry_level", 0.81)),
                    bool(data.get("news_soon", False)),
                )
                limit_key = str(data.get("limit_key") or (f"{pair}|{tf}" if data.get("save_to_limit") else ""))
                if limit_key:
                    with _LIMITS_LOCK:
                        limits_map = _load_placed_limits()
                        if limit_key in limits_map:
                            limits_map[limit_key]["ai_rating"] = res
                            _save_placed_limits(limits_map)
                self._send_json({"ok": True, "result": res})
                return

            if parsed.path == "/api/flagged":
                data = self._read_json()
                raw = data.get("flagged", [])
                flagged = [str(k) for k in raw if isinstance(k, str) and "|" in k]
                with _FLAGGED_LOCK:
                    _save_json_file(FLAGGED_FILE, flagged)
                self._send_json({"ok": True, "flagged": flagged})
                return

            if parsed.path == "/api/drawings":
                data = self._read_json()
                with _DRAWINGS_LOCK:
                    drawings = _load_json_file(DRAWINGS_FILE, {})
                    if isinstance(data.get("drawings"), dict):
                        for k, v in data["drawings"].items():
                            if isinstance(k, str) and isinstance(v, list):
                                if v:
                                    drawings[k] = v
                                else:
                                    drawings.pop(k, None)
                    elif isinstance(data.get("key"), str) and isinstance(data.get("list"), list):
                        k = data["key"]
                        if data["list"]:
                            drawings[k] = data["list"]
                        else:
                            drawings.pop(k, None)
                    else:
                        raise ValueError("key+list or drawings dict required")
                    _save_json_file(DRAWINGS_FILE, drawings)
                self._send_json({"ok": True, "drawings": drawings})
                return
        except Exception as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)


def prewarm_cache() -> None:
    """Pre-warm all 24 pairs in background on startup so first clicks are instant."""
    with ThreadPoolExecutor(max_workers=6) as pool:
        for pair in fs.FOREX_PAIRS:
            pool.submit(_bg_refresh, pair, "1h")
            pool.submit(_bg_refresh, pair, "30m")


def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    host = os.environ.get("HOST", "0.0.0.0" if "PORT" in os.environ else "127.0.0.1")
    threading.Thread(target=prewarm_cache, daemon=True).start()
    threading.Thread(target=_news_alert_loop, daemon=True).start()
    threading.Thread(target=_price_alert_loop, daemon=True).start()
    server = ThreadingHTTPServer((host, port), TerminalHandler)
    print(f"Forex Terminal running at http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
        server.server_close()


if __name__ == "__main__":
    main()
