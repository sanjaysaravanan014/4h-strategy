"""Local TradingView-style Forex Terminal server (zero external dependencies).

Serves `terminal.html` and exposes JSON endpoints powered by `forex_scanner.py`
for scanning all 24 pairs, fetching 30m/1h/4h candles, and managing the shortlist.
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
HTML_FILE = ROOT / "terminal.html"

_CANDLE_CACHE: dict[tuple[str, str], tuple[float, list[fs.Candle]]] = {}
_REFRESHING: set[tuple[str, str]] = set()
_CACHE_LOCK = threading.Lock()
CACHE_TTL_SEC = 15.0


def _refresh_candles(pair: str, tf: str) -> list[fs.Candle]:
    """Fetch fresh candles from Yahoo Finance and update RAM cache (1h also populates 4h)."""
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
        buckets: dict[int, fs.Candle] = {}
        for ts, o, h, l, c in zip(timestamps, opens, highs, lows, closes):
            if None in (o, h, l, c):
                continue
            ts_ms = int(ts) * 1000
            fo, fh, fl, fc = float(o), float(h), float(l), float(c)
            h1_candles.append(fs.Candle(ts_ms, fo, fh, fl, fc))
            b_ms = (ts_ms // 14_400_000) * 14_400_000
            if b_ms not in buckets:
                buckets[b_ms] = fs.Candle(b_ms, fo, fh, fl, fc)
            else:
                prev = buckets[b_ms]
                prev.high = max(prev.high, fh)
                prev.low = min(prev.low, fl)
                prev.close = fc

        h1_tail = h1_candles[-220:]
        h4_tail = [buckets[k] for k in sorted(buckets)][-220:]
        ts_now = time.monotonic()
        with _CACHE_LOCK:
            _CANDLE_CACHE[(pair, "1h")] = (ts_now, h1_tail)
            _CANDLE_CACHE[(pair, "4h")] = (ts_now, h4_tail)
        return h4_tail if tf == "4h" else h1_tail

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


def fetch_twelvedata_candles(pair: str, tf: str, api_key: str, max_bars: int = 220) -> list[fs.Candle]:
    """Fetch clean Forex candles from Twelve Data for a single pair (60s RAM cache)."""
    if not api_key:
        raise ValueError("Missing Twelve Data API key. Set it in Settings (⚙) or TWELVEDATA_API_KEY.")

    cache_key = (f"td:{pair}", tf)
    now = time.monotonic()
    with _CACHE_LOCK:
        hit = _CANDLE_CACHE.get(cache_key)
        if hit and (now - hit[0]) < 60.0:
            return hit[1][-max_bars:]

    td_tf = {"30m": "30min", "1h": "1h", "4h": "4h"}[tf]
    qs = urllib.parse.urlencode({
        "symbol": pair,
        "interval": td_tf,
        "outputsize": str(max_bars),
        "timezone": "UTC",
        "apikey": api_key,
    })
    url = f"https://api.twelvedata.com/time_series?{qs}"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=12) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    if data.get("status") == "error" or "values" not in data:
        raise ValueError(data.get("message") or "Twelve Data error")

    candles: list[fs.Candle] = []
    for row in reversed(data["values"]):
        dt = datetime.strptime(row["datetime"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        candles.append(fs.Candle(
            int(dt.timestamp() * 1000),
            float(row["open"]),
            float(row["high"]),
            float(row["low"]),
            float(row["close"]),
        ))

    with _CACHE_LOCK:
        _CANDLE_CACHE[cache_key] = (time.monotonic(), candles)
    return candles[-max_bars:]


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


TERMINAL_TIMEFRAMES = ("4h", "1h", "30m")


def scan_pair_tf(pair: str, tf: str) -> list[fs.Setup]:
    candles = fetch_chart_candles(pair, tf, max_bars=220, use_cache=False)
    found: list[fs.Setup] = []
    for fn in (fs.scan_bearish, fs.scan_bullish):
        res = fn(pair, tf, candles[-110:])
        if res:
            found.append(res)
    return found


def run_full_scan() -> dict:
    """Run parallel 24-pair scan (4h, 1h & 30m) and persist to scan_shortlist.json."""
    setups: list[fs.Setup] = []
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {
            pool.submit(scan_pair_tf, pair, tf): (pair, tf)
            for pair in fs.FOREX_PAIRS
            for tf in TERMINAL_TIMEFRAMES
        }
        for fut in as_completed(futures):
            pair, tf = futures[fut]
            try:
                setups.extend(fut.result())
            except Exception as exc:
                errors.append(f"{pair} {tf}: {exc}")

    setups.sort(key=lambda s: (s.distance_pips, s.bars_waiting))
    payload = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "total_pairs": len(fs.FOREX_PAIRS),
        "pairs": fs.FOREX_PAIRS,
        "setups": [asdict(s) for s in setups],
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


class TerminalHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        return  # Keep console clean

    def _send_json(self, obj: object, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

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
            source = qs.get("source", ["yahoo"])[0]
            if pair not in fs.FOREX_PAIRS or tf not in ("30m", "1h", "4h"):
                self._send_json({"error": "Invalid pair or timeframe"}, HTTPStatus.BAD_REQUEST)
                return
            try:
                if source == "twelvedata":
                    td_key = (self.headers.get("X-TD-Key") or os.environ.get("TWELVEDATA_API_KEY", "")).strip()
                    candles = fetch_twelvedata_candles(pair, tf, td_key)
                else:
                    candles = fetch_chart_candles(pair, tf)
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

        self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/shortlist":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            data = json.loads(raw.decode("utf-8"))
            pairs = [p for p in data.get("shortlist", []) if p in fs.FOREX_PAIRS]
            SHORTLIST_FILE.write_text(json.dumps(pairs, indent=2), encoding="utf-8")
            self._send_json({"shortlist": pairs})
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
    server = ThreadingHTTPServer((host, port), TerminalHandler)
    print(f"Forex Terminal running at http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
        server.server_close()


if __name__ == "__main__":
    main()
