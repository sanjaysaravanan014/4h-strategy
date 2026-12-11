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

import analytics_coach as ac
import db_store
import forex_scanner as fs
import outcome_tracker as ot
import rejection_nlp as rn
import setup_metadata as sm

ROOT = Path(__file__).resolve().parent
SCAN_FILE = ROOT / "scan_shortlist.json"
SHORTLIST_FILE = ROOT / "user_shortlist.json"
PLACED_LIMITS_FILE = ROOT / "data" / "placed_limits.json"
NEWS_CACHE_FILE = ROOT / "data" / "ff_news_cache.json"
NEWS_TTL_SEC = 3 * 24 * 3600
HTML_FILE = ROOT / "terminal.html"
DASHBOARD_FILE = ROOT / "dashboard.html"
STORE = db_store.SupabaseStore()

_CANDLE_CACHE: dict[tuple[str, str], tuple[float, list[fs.Candle]]] = {}
_REFRESHING: set[tuple[str, str]] = set()
_CACHE_LOCK = threading.Lock()
_LIMITS_LOCK = threading.Lock()
_NEWS_LOCK = threading.Lock()
CACHE_TTL_SEC = 10.0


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
    # 4h was already populated in _CANDLE_CACHE by the 1h fetch above!
    try:
        h4_candles = fetch_chart_candles(pair, "4h", max_bars=220, use_cache=True)
        for fn in (fs.scan_bearish, fs.scan_bullish):
            res = fn(pair, "4h", h4_candles[-110:])
            if res:
                found.append(res)
    except Exception as exc:
        errs.append(f"{pair} 4h: {exc}")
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
    enriched_list: list[dict] = []
    for s in setups:
        raw = asdict(s)
        with _CACHE_LOCK:
            h4_hit = _CANDLE_CACHE.get((s.pair, "4h"))
        h4_bars = h4_hit[1] if h4_hit else None
        enriched_list.append(sm.enrich_setup(raw, h4_bars))

    payload = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "total_pairs": len(fs.FOREX_PAIRS),
        "pairs": fs.FOREX_PAIRS,
        "setups": enriched_list,
        "errors": errors,
    }
    SCAN_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    threading.Thread(target=STORE.upsert_setups_batch, args=(enriched_list,), daemon=True).start()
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


def _load_placed_limits() -> dict[str, dict]:
    if not PLACED_LIMITS_FILE.exists():
        return {}
    raw = PLACED_LIMITS_FILE.read_text(encoding="utf-8").strip()
    if not raw:
        return {}
    data = json.loads(raw)
    return data if isinstance(data, dict) else {}


def _save_placed_limits(limits_map: dict[str, dict]) -> None:
    PLACED_LIMITS_FILE.parent.mkdir(parents=True, exist_ok=True)
    PLACED_LIMITS_FILE.write_text(json.dumps(limits_map, indent=2), encoding="utf-8")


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
            if pair not in fs.FOREX_PAIRS or tf not in ("30m", "1h", "4h"):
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

        if parsed.path == "/dashboard":
            if not DASHBOARD_FILE.exists():
                self._send_json({"error": "dashboard.html missing"}, HTTPStatus.NOT_FOUND)
                return
            self._send_html(DASHBOARD_FILE)
            return

        if parsed.path == "/api/hitl/setups":
            qs = urllib.parse.parse_qs(parsed.query)
            state_f = qs.get("state", [None])[0]
            pair_f = qs.get("pair", [None])[0]
            tf_f = qs.get("tf", [None])[0]
            sess_f = qs.get("session", [None])[0]
            dir_f = qs.get("direction", [None])[0]
            rows = STORE.list_setups(state_f, pair_f, tf_f, sess_f, dir_f)
            self._send_json({"setups": rows})
            return

        if parsed.path == "/api/hitl/audit":
            qs = urllib.parse.parse_qs(parsed.query)
            sid = qs.get("setup_id", [""])[0]
            self._send_json({"audit": STORE.get_decision_audit(sid) if sid else []})
            return

        if parsed.path == "/api/hitl/outcomes":
            qs = urllib.parse.parse_qs(parsed.query)
            mode = qs.get("mode", [None])[0]
            self._send_json({"outcomes": STORE.list_outcomes(tracking_mode=mode)})
            return

        if parsed.path == "/api/hitl/analytics":
            qs = urllib.parse.parse_qs(parsed.query)
            filters = {k: qs[k][0] for k in ("pair", "timeframe", "session", "direction", "entry_level", "ai_theme", "date_from", "date_to") if k in qs and qs[k][0]}
            act = STORE.list_outcomes("ACTUAL")
            hyp = STORE.list_outcomes("HYPOTHETICAL")
            comp = ac.compare_accepted_vs_rejected(act, hyp, filters)
            patterns = ac.detect_patterns(act, hyp, ac.load_strategy_config().get("min_sample_for_proposals", 15))
            self._send_json({"comparison": comp, "patterns": patterns})
            return

        if parsed.path == "/api/hitl/proposals":
            self._send_json({"proposals": STORE.list_proposals()})
            return

        if parsed.path == "/api/hitl/configs":
            self._send_json({"configs": STORE.list_configs(), "active": ac.load_strategy_config()})
            return

        if parsed.path == "/api/hitl/health":
            self._send_json(STORE.health_status())
            return

        if parsed.path == "/api/limits":
            with _LIMITS_LOCK:
                limits = list(_load_placed_limits().values())
            self._send_json({"limits": limits})
            return

        if parsed.path == "/api/news":
            self._send_json({"events": _get_high_impact_news()})
            return

        if parsed.path == "/api/hitl/export":
            snap = {
                "setups": STORE.list_setups(limit=2000),
                "actual_outcomes": STORE.list_outcomes("ACTUAL"),
                "hypothetical_outcomes": STORE.list_outcomes("HYPOTHETICAL"),
                "configs": STORE.list_configs(),
                "proposals": STORE.list_proposals(),
            }
            body = json.dumps(snap, indent=2, default=str).encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Disposition", "attachment; filename=fx_hitl_export.json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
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
            if parsed.path == "/api/hitl/decision":
                data = self._read_json()
                sid = data["setup_id"]
                decision = data["decision"]
                reason = data.get("rejection_reason")
                note = data.get("additional_note")
                tag = data.get("user_tag")
                persisted = STORE.record_decision(sid, decision, reason, note, tag)
                if decision == "REJECTED" and reason and persisted:
                    theme = rn.classify_rejection(reason)
                    STORE.update_ai_theme(sid, theme, corrected=False)
                self._send_json({"ok": True, "persisted": persisted, "pending_outbox": STORE.pending_outbox_count()})
                return

            if parsed.path == "/api/hitl/edit-rejection":
                data = self._read_json()
                persisted = STORE.edit_rejection(data["setup_id"], data["rejection_reason"], data.get("additional_note"))
                if persisted:
                    theme = rn.classify_rejection(data["rejection_reason"])
                    STORE.update_ai_theme(data["setup_id"], theme, corrected=False)
                self._send_json({"ok": True, "persisted": persisted})
                return

            if parsed.path == "/api/hitl/tag":
                data = self._read_json()
                STORE.update_user_tag(data["setup_id"], data.get("user_tag"))
                self._send_json({"ok": True})
                return

            if parsed.path == "/api/hitl/theme":
                data = self._read_json()
                STORE.update_ai_theme(data["setup_id"], data["ai_theme"], corrected=True)
                self._send_json({"ok": True})
                return

            if parsed.path == "/api/hitl/sync-outcomes":
                updated = ot.sync_all_outcomes(STORE, lambda p, tf: fetch_chart_candles(p, tf, max_bars=220))
                self._send_json({"ok": True, "updated": updated})
                return

            if parsed.path == "/api/hitl/weekly-review":
                act = STORE.list_outcomes("ACTUAL")
                hyp = STORE.list_outcomes("HYPOTHETICAL")
                comp = ac.compare_accepted_vs_rejected(act, hyp)
                report = ac.generate_weekly_report(comp, hyp)
                self._send_json({"report": report, "comparison": comp})
                return

            if parsed.path == "/api/hitl/proposals/generate":
                all_rows = STORE.list_outcomes()
                cfg = ac.load_strategy_config()
                prop = ac.build_config_proposal(all_rows, cfg)
                if not prop or prop.get("insufficient_data"):
                    self._send_json({"ok": False, "proposal": prop})
                    return
                pid = STORE.save_proposal(prop["current_config"], prop["proposed_config"], prop["metrics"], prop["ai_summary"])
                self._send_json({"ok": True, "proposal_id": pid, "proposal": prop})
                return

            if parsed.path == "/api/hitl/proposals/decide":
                data = self._read_json()
                pid = int(data["proposal_id"])
                status = data["status"]
                STORE.decide_proposal(pid, status)
                if status == "APPROVED":
                    props = [p for p in STORE.list_proposals() if p["id"] == pid]
                    if props:
                        new_cfg = props[0]["proposed_config"]
                        ac.save_strategy_config(new_cfg)
                        STORE.save_config(new_cfg, note=f"Approved proposal #{pid}", activate=True)
                self._send_json({"ok": True, "status": status})
                return

            if parsed.path == "/api/hitl/configs/rollback":
                data = self._read_json()
                ver = int(data["version"])
                cfgs = [c for c in STORE.list_configs() if c["version"] == ver]
                if not cfgs:
                    self._send_json({"error": "Config version not found"}, HTTPStatus.NOT_FOUND)
                    return
                ac.save_strategy_config(cfgs[0]["config_json"])
                STORE.save_config(cfgs[0]["config_json"], note=f"Rollback to v{ver}", activate=True)
                self._send_json({"ok": True, "version": ver})
                return

            if parsed.path == "/api/hitl/backup":
                res = STORE.export_backup()
                self._send_json({"ok": True, "backup": res})
                return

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
                if not setup.get("setup_id") or "entry_075" not in setup or "session" not in setup:
                    with _CACHE_LOCK:
                        h4_hit = _CANDLE_CACHE.get((setup["pair"], "4h"))
                    h4_bars = h4_hit[1] if h4_hit else None
                    setup = sm.enrich_setup(setup, h4_bars)

                STORE.upsert_setup(setup)
                STORE.record_decision(setup["setup_id"], "ACCEPTED")

                key = f"{setup['pair']}|{setup['timeframe']}"
                record = {
                    "key": key,
                    "pair": setup["pair"],
                    "timeframe": setup["timeframe"],
                    "entry_level": entry_level,
                    "placed_at": placed_at,
                    "setup_id": setup["setup_id"],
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


def init_persistence() -> None:
    try:
        if STORE.dsn:
            STORE.ensure_schema()
            STORE.flush_outbox()
            if not STORE.list_configs():
                STORE.save_config(ac.load_strategy_config(), note="Initial baseline strategy_config.json", activate=True)
    except Exception as exc:
        print(f"[DB init warning] {exc}")


def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    host = os.environ.get("HOST", "0.0.0.0" if "PORT" in os.environ else "127.0.0.1")
    threading.Thread(target=init_persistence, daemon=True).start()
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
