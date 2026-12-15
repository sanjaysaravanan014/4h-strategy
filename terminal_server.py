"""Local TradingView-style Forex Terminal server (zero external dependencies).

Serves `terminal.html` and exposes JSON endpoints powered by `forex_scanner.py`
for scanning all 24 pairs, fetching 1h/4h candles, and managing the shortlist.
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import forex_scanner as fs

ROOT = Path(__file__).resolve().parent
SCAN_FILE = ROOT / "scan_shortlist.json"
SHORTLIST_FILE = ROOT / "user_shortlist.json"
PLACED_LIMITS_FILE = ROOT / "data" / "placed_limits.json"
FLAGGED_FILE = ROOT / "data" / "flagged_pairs.json"
DRAWINGS_FILE = ROOT / "data" / "user_drawings.json"
NEWS_CACHE_FILE = ROOT / "data" / "ff_news_cache.json"
NEWS_TTL_SEC = 6 * 3600
HTML_FILE = ROOT / "terminal.html"

_CANDLE_CACHE: dict[tuple[str, str], tuple[float, list[fs.Candle]]] = {}
_REFRESHING: set[tuple[str, str]] = set()
_CACHE_LOCK = threading.Lock()
_LIMITS_LOCK = threading.Lock()
_NEWS_LOCK = threading.Lock()
_FLAGGED_LOCK = threading.Lock()
_DRAWINGS_LOCK = threading.Lock()

_SYNCED_DOCS = {
    "placed_limits.json",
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
CACHE_TTL_SEC = 10.0


def _refresh_candles(pair: str, tf: str) -> list[fs.Candle]:
    """Fetch fresh 1h data and aggregate 4h bars for the terminal."""
    if tf in ("1h", "4h"):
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
        buckets_4h: dict[int, fs.Candle] = {}
        for ts, o, h, l, c in zip(timestamps, opens, highs, lows, closes):
            if None in (o, h, l, c):
                continue
            ts_ms = int(ts) * 1000
            fo, fh, fl, fc = float(o), float(h), float(l), float(c)
            h1_candles.append(fs.Candle(ts_ms, fo, fh, fl, fc))
            b_ms = (ts_ms // 14_400_000) * 14_400_000
            if b_ms not in buckets_4h:
                buckets_4h[b_ms] = fs.Candle(b_ms, fo, fh, fl, fc)
            else:
                prev = buckets_4h[b_ms]
                prev.high = max(prev.high, fh)
                prev.low = min(prev.low, fl)
                prev.close = fc

        h1_tail = h1_candles[-220:]
        h4_tail = [buckets_4h[k] for k in sorted(buckets_4h)][-220:]
        ts_now = time.monotonic()
        with _CACHE_LOCK:
            _CANDLE_CACHE[(pair, "1h")] = (ts_now, h1_tail)
            _CANDLE_CACHE[(pair, "4h")] = (ts_now, h4_tail)
        if tf == "4h":
            return h4_tail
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


TERMINAL_TIMEFRAMES = ("4h", "1h")


def _scan_pair_all_tfs(pair: str) -> tuple[list[fs.Setup], list[str]]:
    found: list[fs.Setup] = []
    errs: list[str] = []
    for tf in ("1h",):
        try:
            candles = fetch_chart_candles(pair, tf, max_bars=220, use_cache=False)
            for fn in (fs.scan_bearish, fs.scan_bullish):
                res = fn(pair, tf, candles[-110:])
                if res:
                    found.append(res)
        except Exception as exc:
            errs.append(f"{pair} {tf}: {exc}")
    # 4h candles are aggregated from the 1h cache.
    for tf in ("4h",):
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
    """Run parallel 24-pair scan on 4h and 1h bars."""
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
        if s.get("status") == "Pending @ 0.75" and s["pair"] not in seen:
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


def _get_high_impact_news() -> list[dict]:
    """Fetch and cache high-impact events for the upcoming calendar week."""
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
            events = []
            now = datetime.now(timezone.utc).timestamp() * 1000
            week_end = now + 7 * 24 * 60 * 60 * 1000
            for item in raw:
                if item.get("impact") != "High":
                    continue
                country = str(item.get("country") or "").upper()
                date_str = str(item.get("date") or "")
                if not country or not date_str:
                    continue
                try:
                    dt = datetime.fromisoformat(date_str)
                    ts_ms = int(dt.timestamp() * 1000)
                    if now <= ts_ms <= week_end:
                        events.append({"country": country, "title": str(item.get("title") or "").strip(), "ts_ms": ts_ms, "date": date_str})
                except Exception:
                    continue
            NEWS_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
            NEWS_CACHE_FILE.write_text(json.dumps({"fetched_at": time.time(), "events": events}, indent=2), encoding="utf-8")
            return events
        except Exception:
            return cached_events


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
                if s["status"] == "Pending @ 0.75" and s["pair"] not in pending_pairs:
                    pending_pairs.append(s["pair"])
            SHORTLIST_FILE.write_text(json.dumps(pending_pairs, indent=2), encoding="utf-8")
            scan_data["shortlist"] = pending_pairs
            self._send_json(scan_data)
            return

        if parsed.path == "/api/candles":
            qs = urllib.parse.parse_qs(parsed.query)
            pair = qs.get("pair", ["EUR/USD"])[0]
            tf = qs.get("tf", ["1h"])[0]
            force = qs.get("force", ["0"])[0] == "1"
            if pair not in fs.FOREX_PAIRS or tf not in ("1h", "4h"):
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
                entry_level = 0.75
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


def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    host = os.environ.get("HOST", "0.0.0.0" if "PORT" in os.environ else "127.0.0.1")
    threading.Thread(target=prewarm_cache, daemon=True).start()
    server = ThreadingHTTPServer((host, port), TerminalHandler)
    print(f"Forex Terminal running at http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
        server.server_close()


if __name__ == "__main__":
    main()
