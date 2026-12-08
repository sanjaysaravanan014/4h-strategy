"""Phase 6: Idempotent Actual vs. Hypothetical outcome monitor with LTF tie-breaking."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable

import db_store
import forex_scanner as fs


def _iso_from_ms(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat()


def _r_win(entry_level: float) -> float:
    return round(entry_level / (1.0 - entry_level), 2)


def evaluate_candles(
    tracker: dict,
    candles: list[fs.Candle],
    ltf_fetcher: Callable[[str, int, str], list[fs.Candle]] | None = None,
) -> dict:
    """Advance a single tracker row forward through new candles without look-ahead."""
    direction = tracker["direction"]
    entry_level = float(tracker["entry_level"])
    entry = float(tracker["entry_075"] if entry_level == 0.75 else tracker["entry_081"])
    sl = float(tracker["sl_100"])
    tp = float(tracker["tp_000"])
    status = tracker["status"]
    filled_at = tracker.get("filled_at")
    closed_at = tracker.get("closed_at")
    r_mult = tracker.get("r_multiple")
    last_ts = int(tracker.get("last_processed_candle_ts") or 0)
    start_ts = max(int(tracker["bos_ts"]), last_ts)

    future = [c for c in candles if c.ts_ms > start_ts]
    if not future:
        return {
            "status": status,
            "filled_at": str(filled_at) if filled_at else None,
            "closed_at": str(closed_at) if closed_at else None,
            "r_multiple": r_mult,
            "last_processed_candle_ts": last_ts,
        }

    for c in future:
        last_ts = c.ts_ms
        if status == "PENDING":
            hit_entry = (c.low <= entry <= c.high) if direction == "Long" else (c.low <= entry <= c.high)
            hit_sl = (c.low <= sl) if direction == "Long" else (c.high >= sl)
            hit_tp = (c.high >= tp) if direction == "Long" else (c.low <= tp)

            if hit_entry:
                status = "FILLED"
                filled_at = _iso_from_ms(c.ts_ms)
                # Check if SL/TP also touched on the exact same fill candle
                if hit_sl and hit_tp:
                    resolved = _resolve_ltf(tracker["pair"], tracker["timeframe"], c.ts_ms, direction, sl, tp, ltf_fetcher)
                    if resolved == "WIN":
                        status, closed_at, r_mult = "WIN", _iso_from_ms(c.ts_ms), _r_win(entry_level)
                    elif resolved == "LOSS":
                        status, closed_at, r_mult = "LOSS", _iso_from_ms(c.ts_ms), -1.0
                    else:
                        status, closed_at, r_mult = "AMBIGUOUS", _iso_from_ms(c.ts_ms), 0.0
                    break
                if hit_sl:
                    status, closed_at, r_mult = "LOSS", _iso_from_ms(c.ts_ms), -1.0
                    break
                if hit_tp:
                    status, closed_at, r_mult = "WIN", _iso_from_ms(c.ts_ms), _r_win(entry_level)
                    break
            elif hit_tp:
                status, closed_at, r_mult = "MISSED", _iso_from_ms(c.ts_ms), 0.0
                break
            elif hit_sl:
                status, closed_at, r_mult = "CANCELLED", _iso_from_ms(c.ts_ms), 0.0
                break

        elif status == "FILLED":
            hit_sl = (c.low <= sl) if direction == "Long" else (c.high >= sl)
            hit_tp = (c.high >= tp) if direction == "Long" else (c.low <= tp)
            if hit_sl and hit_tp:
                resolved = _resolve_ltf(tracker["pair"], tracker["timeframe"], c.ts_ms, direction, sl, tp, ltf_fetcher)
                if resolved == "WIN":
                    status, closed_at, r_mult = "WIN", _iso_from_ms(c.ts_ms), _r_win(entry_level)
                elif resolved == "LOSS":
                    status, closed_at, r_mult = "LOSS", _iso_from_ms(c.ts_ms), -1.0
                else:
                    status, closed_at, r_mult = "AMBIGUOUS", _iso_from_ms(c.ts_ms), 0.0
                break
            if hit_sl:
                status, closed_at, r_mult = "LOSS", _iso_from_ms(c.ts_ms), -1.0
                break
            if hit_tp:
                status, closed_at, r_mult = "WIN", _iso_from_ms(c.ts_ms), _r_win(entry_level)
                break

    if status == "PENDING" and tracker.get("session_end_utc"):
        try:
            sess_end = datetime.fromisoformat(str(tracker["session_end_utc"]).replace("Z", "+00:00"))
            latest_dt = datetime.fromtimestamp(last_ts / 1000, tz=timezone.utc)
            if latest_dt > sess_end:
                status = "EXPIRED"
                closed_at = _iso_from_ms(last_ts)
                r_mult = 0.0
        except Exception:
            pass

    return {
        "status": status,
        "filled_at": str(filled_at) if filled_at else None,
        "closed_at": str(closed_at) if closed_at else None,
        "r_multiple": r_mult,
        "last_processed_candle_ts": last_ts,
    }


def _resolve_ltf(
    pair: str,
    tf: str,
    candle_ts_ms: int,
    direction: str,
    sl: float,
    tp: float,
    ltf_fetcher: Callable[[str, int, str], list[fs.Candle]] | None,
) -> str | None:
    if not ltf_fetcher:
        return None
    sub_tf = "5m" if tf == "30m" else "15m"
    try:
        sub_bars = ltf_fetcher(pair, candle_ts_ms, sub_tf)
    except Exception:
        return None
    for b in sub_bars:
        hit_sl = (b.low <= sl) if direction == "Long" else (b.high >= sl)
        hit_tp = (b.high >= tp) if direction == "Long" else (b.low <= tp)
        if hit_sl and hit_tp:
            return None
        if hit_sl:
            return "LOSS"
        if hit_tp:
            return "WIN"
    return None


def sync_all_outcomes(
    store: db_store.SupabaseStore,
    candle_loader: Callable[[str, str], list[fs.Candle]],
) -> int:
    """Process all PENDING/FILLED trackers and persist updated states idempotently."""
    trackers = store.get_pending_trackers()
    cache: dict[tuple[str, str], list[fs.Candle]] = {}
    updated = 0

    for tr in trackers:
        key = (tr["pair"], tr["timeframe"])
        if key not in cache:
            try:
                cache[key] = candle_loader(tr["pair"], tr["timeframe"])
            except Exception:
                continue
        res = evaluate_candles(tr, cache[key])
        if res["last_processed_candle_ts"] > int(tr.get("last_processed_candle_ts") or 0) or res["status"] != tr["status"]:
            store.upsert_outcome(
                setup_id=tr["setup_id"],
                tracking_mode=tr["tracking_mode"],
                entry_level=float(tr["entry_level"]),
                status=res["status"],
                filled_at=res["filled_at"],
                closed_at=res["closed_at"],
                r_multiple=res["r_multiple"],
                last_processed_candle_ts=res["last_processed_candle_ts"],
            )
            updated += 1
    return updated
