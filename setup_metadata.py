"""Enriches detected setups with deterministic IDs, session windows, 0.75 Fib, and HTF confluence."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import db_store
import forex_scanner as fs


def classify_session(ts_ms: int) -> tuple[str, str]:
    """Return (session_name, session_end_utc_iso) for a setup timestamp in ms."""
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
    hr = dt.hour
    day_start = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    if hr < 7:
        return "Asian", (day_start + timedelta(hours=7)).isoformat()
    if hr < 12:
        return "London", (day_start + timedelta(hours=16)).isoformat()
    if hr < 16:
        return "London/NY Overlap", (day_start + timedelta(hours=21)).isoformat()
    if hr < 21:
        return "New York", (day_start + timedelta(hours=21)).isoformat()
    return "Late NY", (day_start + timedelta(days=1, hours=7)).isoformat()


def compute_htf_confluence(h4_candles: list[fs.Candle]) -> str:
    """Compute simple 4h trend bias using last close vs 20-bar 4h SMA."""
    if len(h4_candles) < 20:
        return "Unknown"
    sma20 = sum(c.close for c in h4_candles[-20:]) / 20.0
    last = h4_candles[-1].close
    if last > sma20:
        return "4h Bullish"
    if last < sma20:
        return "4h Bearish"
    return "4h Neutral"


def enrich_setup(raw: dict[str, Any], h4_candles: list[fs.Candle] | None = None) -> dict[str, Any]:
    """Build a permanent, validated setup dict ready for Supabase without altering scanner math."""
    pair = raw["pair"]
    p_unit = fs.pip_size(pair)
    sl = float(raw["sl_100"])
    tp = float(raw["tp_000"])
    digits = 3 if pair.endswith("JPY") else 5

    entry_075 = round(tp + 0.75 * (sl - tp), digits)
    range_pips = round(abs(sl - tp) / p_unit, 1)

    fvg_parts = str(raw["fvg_zone"]).split("-")
    fvg_pips = round(abs(float(fvg_parts[1]) - float(fvg_parts[0])) / p_unit, 1) if len(fvg_parts) == 2 else 0.0

    session_name, session_end = classify_session(int(raw["bos_ts"]))
    htf = compute_htf_confluence(h4_candles) if h4_candles else "Unknown"
    sid = db_store.make_setup_id(
        pair, raw["timeframe"], raw["direction"], int(raw["swing_extreme_ts"]), sl, tp
    )
    tv_symbol = pair.replace("/", "")

    return {
        **raw,
        "setup_id": sid,
        "entry_075": entry_075,
        "fvg_pips": fvg_pips,
        "range_pips": range_pips,
        "session": session_name,
        "session_end_utc": session_end,
        "htf_confluence": htf,
        "tv_url": f"https://www.tradingview.com/chart/?symbol=FX:{tv_symbol}",
    }
