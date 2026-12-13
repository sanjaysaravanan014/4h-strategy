"""Fast 24-pair Forex scanner for the LQ Grab + BOS + FVG (0.5) + 0.81 Fib strategy.

Uses only the Python standard library (zero pip installs) to fetch 1h and 30m
candles in parallel, apply all 4 mechanical rules, print a shortlist table, and
write `scan_shortlist.json` for zero-bloat Antigravity OpenMarket chart marking.
"""

from __future__ import annotations

import json
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

FOREX_PAIRS = [
    "EUR/USD", "USD/JPY", "GBP/USD", "CAD/JPY", "EUR/CAD", "AUD/NZD",
    "AUD/JPY", "AUD/CHF", "GBP/JPY", "USD/CAD", "GBP/AUD", "EUR/AUD",
    "EUR/CHF", "AUD/CAD", "AUD/USD", "CHF/JPY", "EUR/GBP", "EUR/NZD",
    "GBP/CAD", "GBP/CHF", "NZD/CAD", "NZD/JPY", "NZD/USD", "USD/CHF",
]

TIMEFRAMES = ("1h", "30m")


@dataclass
class Candle:
    ts_ms: int
    open: float
    high: float
    low: float
    close: float


@dataclass
class Setup:
    pair: str
    timeframe: str
    direction: str  # "Short" or "Long"
    lq_grab_level: float
    lq_grab_ts: int
    swing_extreme_ts: int
    bos_level: float
    bos_ts: int
    entry_081: float
    sl_100: float
    tp_000: float
    last_price: float
    distance_pips: float
    fvg_zone: str
    bars_waiting: int
    status: str
    bos_origin_ts: int = 0


def pip_size(pair: str) -> float:
    return 0.01 if pair.endswith("JPY") else 0.0001


def fetch_candles(pair: str, interval: str, max_bars: int = 110) -> list[Candle]:
    ticker = pair.replace("/", "") + "=X"
    url = (
        f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"
        f"?interval={interval}&range=5d"
    )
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

    candles: list[Candle] = []
    for ts, o, h, l, c in zip(timestamps, opens, highs, lows, closes):
        if None in (o, h, l, c):
            continue
        candles.append(Candle(ts * 1000, float(o), float(h), float(l), float(c)))
    return candles[-max_bars:]


def find_pivots(candles: list[Candle], left: int = 3, right: int = 3) -> tuple[list[int], list[int]]:
    highs: list[int] = []
    lows: list[int] = []
    for i in range(left, len(candles) - right):
        hi = candles[i].high
        lo = candles[i].low
        if all(candles[j].high <= hi for j in range(i - left, i + right + 1) if j != i):
            highs.append(i)
        if all(candles[j].low >= lo for j in range(i - left, i + right + 1) if j != i):
            lows.append(i)
    return highs, lows


def scan_bearish(pair: str, tf: str, candles: list[Candle]) -> Setup | None:
    if len(candles) < 15:
        return None
    p_highs, p_lows = find_pivots(candles)
    last_close = candles[-1].close
    p_unit = pip_size(pair)

    for idx_pos in range(len(p_highs) - 1, 0, -1):
        h2_idx = p_highs[idx_pos]
        if len(candles) - 1 - h2_idx > 65:
            break
        h2 = candles[h2_idx].high

        # Must sweep a real prior structural swing high with NO higher candle in between
        prior_highs = [i for i in p_highs[:idx_pos] if 4 <= h2_idx - i <= 45]
        swept = [
            i for i in prior_highs
            if candles[i].high < h2
            and not any(candles[k].high >= h2 for k in range(i + 1, h2_idx))
        ]
        if not swept:
            continue
        if any(candles[j].high > h2 for j in range(h2_idx + 1, len(candles))):
            continue  # SL already invalidated

        h1_idx = swept[-1]
        # Nearby prior structural low to break for BOS
        prior_lows = [i for i in p_lows if h1_idx - 30 <= i < h2_idx]
        if not prior_lows:
            continue
        bos_low_idx = min(prior_lows, key=lambda i: candles[i].low)
        bos_level = candles[bos_low_idx].low

        bos_candidates = [j for j in range(h2_idx + 1, len(candles)) if candles[j].close < bos_level]
        if not bos_candidates:
            continue
        bos_idx = bos_candidates[0]

        # Post-BOS swing low = 0% TP
        low_slice = range(h2_idx + 1, len(candles))
        sl_low_idx = min(low_slice, key=lambda j: candles[j].low)
        swing_low = candles[sl_low_idx].low
        if sl_low_idx < bos_idx:
            continue
        if (h2 - swing_low) / p_unit < 20.0:
            continue  # Skip tiny choppy ranges (< 20 pips)
        if sl_low_idx - h2_idx > 18 or (len(candles) - 1 - sl_low_idx) > 22:
            continue  # Skip slow/choppy legs or stale consolidation
        leg_sum = sum(candles[k].high - candles[k].low for k in range(h2_idx, sl_low_idx + 1)) or 1e-9
        if (h2 - swing_low) / leg_sum < 0.30:
            continue  # Skip overlapping/choppy displacement legs

        fib_50 = swing_low + 0.5 * (h2 - swing_low)
        entry_081 = swing_low + 0.81 * (h2 - swing_low)

        # Bearish FVG (>= 1.5 pips) must be present above 0.5 (including c2 = sl_low_idx)
        fvgs: list[tuple[float, float]] = []
        for k in range(h2_idx, min(sl_low_idx, len(candles) - 2)):
            c1, c3 = candles[k], candles[k + 2]
            if c3.high < c1.low and c1.low > fib_50 and (c1.low - c3.high) / p_unit >= 1.5:
                fvgs.append((c3.high, c1.low))
        if not fvgs:
            continue

        # Check if 0.81 was already tapped any time after BOS
        tapped_081 = any(candles[j].high >= entry_081 for j in range(bos_idx + 1, len(candles)))
        status = "Triggered/Active" if tapped_081 else "Pending @ 0.81"
        dist_pips = round(abs(entry_081 - last_close) / p_unit, 1)
        fvg_bot, fvg_top = fvgs[0]

        return Setup(
            pair=pair,
            timeframe=tf,
            direction="Short",
            lq_grab_level=round(candles[h1_idx].high, 5),
            lq_grab_ts=candles[h1_idx].ts_ms,
            swing_extreme_ts=candles[h2_idx].ts_ms,
            bos_level=round(bos_level, 5),
            bos_ts=candles[bos_idx].ts_ms,
            bos_origin_ts=candles[bos_low_idx].ts_ms,
            entry_081=round(entry_081, 5),
            sl_100=round(h2, 5),
            tp_000=round(swing_low, 5),
            last_price=round(last_close, 5),
            distance_pips=dist_pips,
            fvg_zone=f"{fvg_bot:.5f}-{fvg_top:.5f}",
            bars_waiting=len(candles) - 1 - sl_low_idx,
            status=status,
        )
    return None


def scan_bullish(pair: str, tf: str, candles: list[Candle]) -> Setup | None:
    if len(candles) < 15:
        return None
    p_highs, p_lows = find_pivots(candles)
    last_close = candles[-1].close
    p_unit = pip_size(pair)

    for idx_pos in range(len(p_lows) - 1, 0, -1):
        l2_idx = p_lows[idx_pos]
        if len(candles) - 1 - l2_idx > 65:
            break
        l2 = candles[l2_idx].low

        prior_lows = [i for i in p_lows[:idx_pos] if 4 <= l2_idx - i <= 45]
        swept = [
            i for i in prior_lows
            if candles[i].low > l2
            and not any(candles[k].low <= l2 for k in range(i + 1, l2_idx))
        ]
        if not swept:
            continue
        if any(candles[j].low < l2 for j in range(l2_idx + 1, len(candles))):
            continue  # SL already invalidated

        l1_idx = swept[-1]
        prior_highs = [i for i in p_highs if l1_idx - 30 <= i < l2_idx]
        if not prior_highs:
            continue
        bos_high_idx = max(prior_highs, key=lambda i: candles[i].high)
        bos_level = candles[bos_high_idx].high

        bos_candidates = [j for j in range(l2_idx + 1, len(candles)) if candles[j].close > bos_level]
        if not bos_candidates:
            continue
        bos_idx = bos_candidates[0]

        high_slice = range(l2_idx + 1, len(candles))
        sh_idx = max(high_slice, key=lambda j: candles[j].high)
        swing_high = candles[sh_idx].high
        if sh_idx < bos_idx:
            continue
        if (swing_high - l2) / p_unit < 20.0:
            continue  # Skip tiny choppy ranges (< 20 pips)
        if sh_idx - l2_idx > 18 or (len(candles) - 1 - sh_idx) > 22:
            continue  # Skip slow/choppy legs or stale consolidation
        leg_sum = sum(candles[k].high - candles[k].low for k in range(l2_idx, sh_idx + 1)) or 1e-9
        if (swing_high - l2) / leg_sum < 0.30:
            continue  # Skip overlapping/choppy displacement legs

        fib_50 = swing_high - 0.5 * (swing_high - l2)
        entry_081 = swing_high - 0.81 * (swing_high - l2)

        # Bullish FVG (>= 1.5 pips) must be present below 0.5 (including c2 = sh_idx)
        fvgs: list[tuple[float, float]] = []
        for k in range(l2_idx, min(sh_idx, len(candles) - 2)):
            c1, c3 = candles[k], candles[k + 2]
            if c3.low > c1.high and c1.high < fib_50 and (c3.low - c1.high) / p_unit >= 1.5:
                fvgs.append((c1.high, c3.low))
        if not fvgs:
            continue

        tapped_081 = any(candles[j].low <= entry_081 for j in range(bos_idx + 1, len(candles)))
        status = "Triggered/Active" if tapped_081 else "Pending @ 0.81"
        dist_pips = round(abs(last_close - entry_081) / p_unit, 1)
        fvg_bot, fvg_top = fvgs[0]

        return Setup(
            pair=pair,
            timeframe=tf,
            direction="Long",
            lq_grab_level=round(candles[l1_idx].low, 5),
            lq_grab_ts=candles[l1_idx].ts_ms,
            swing_extreme_ts=candles[l2_idx].ts_ms,
            bos_level=round(bos_level, 5),
            bos_ts=candles[bos_idx].ts_ms,
            bos_origin_ts=candles[bos_high_idx].ts_ms,
            entry_081=round(entry_081, 5),
            sl_100=round(l2, 5),
            tp_000=round(swing_high, 5),
            last_price=round(last_close, 5),
            distance_pips=dist_pips,
            fvg_zone=f"{fvg_bot:.5f}-{fvg_top:.5f}",
            bars_waiting=len(candles) - 1 - sh_idx,
            status=status,
        )
    return None


def scan_one(pair: str, tf: str) -> list[Setup]:
    candles = fetch_candles(pair, tf)
    found: list[Setup] = []
    for fn in (scan_bearish, scan_bullish):
        res = fn(pair, tf, candles)
        if res:
            found.append(res)
    return found


def main() -> None:
    setups: list[Setup] = []
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {
            pool.submit(scan_one, pair, tf): (pair, tf)
            for pair in FOREX_PAIRS
            for tf in TIMEFRAMES
        }
        for fut in as_completed(futures):
            pair, tf = futures[fut]
            try:
                setups.extend(fut.result())
            except Exception as exc:
                errors.append(f"{pair} {tf}: {exc}")

    setups.sort(key=lambda s: (s.distance_pips, s.bars_waiting))

    out_path = Path(__file__).with_name("scan_shortlist.json")
    payload = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "total_pairs": len(FOREX_PAIRS),
        "setups": [asdict(s) for s in setups],
        "errors": errors,
    }
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    print(f"Scanned {len(FOREX_PAIRS)} pairs x {len(TIMEFRAMES)} TFs -> {len(setups)} setup(s) found.")
    if setups:
        print(f"{'PAIR':<8} {'TF':<4} {'DIR':<6} {'ENTRY 0.81':<11} {'SL 1.0':<11} {'TP 0.0':<11} {'PIPS':<6} {'WAIT':<5} STATUS")
        print("-" * 82)
        for s in setups:
            print(
                f"{s.pair:<8} {s.timeframe:<4} {s.direction:<6} {s.entry_081:<11.5f} "
                f"{s.sl_100:<11.5f} {s.tp_000:<11.5f} {s.distance_pips:<6.1f} {s.bars_waiting:<5} {s.status}"
            )
    if errors:
        print(f"\nWarnings ({len(errors)}):", "; ".join(errors[:5]))
    print(f"\nSaved JSON -> {out_path}")


if __name__ == "__main__":
    main()
