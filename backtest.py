"""Walk-forward backtest for the 24-pair LQ Grab + BOS + FVG + 0.75/0.81 Fib strategy.

Uses Yahoo Finance maximum free history (~2 years / 730d for 1h -> 1h/2h/4h,
and 60d for 30m) with zero look-ahead bias.
"""

from __future__ import annotations

import json
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

import forex_scanner as fs


@dataclass
class TradeResult:
    pair: str
    tf: str
    direction: str
    entry_level: float
    status: str  # WIN, LOSS, AMBIGUOUS, UNFILLED
    r_mult: float


def fetch_yahoo_max(pair: str, interval: str, range_str: str) -> list[fs.Candle]:
    ticker = pair.replace("/", "") + "=X"
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval={interval}&range={range_str}"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    result = data["chart"]["result"][0]
    timestamps = result.get("timestamp") or []
    quote = result["indicators"]["quote"][0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    out: list[fs.Candle] = []
    for ts, o, h, l, c in zip(timestamps, opens, highs, lows, closes):
        if None in (o, h, l, c):
            continue
        out.append(fs.Candle(int(ts) * 1000, float(o), float(h), float(l), float(c)))
    return out


def aggregate_candles(candles: list[fs.Candle], hours: int) -> list[fs.Candle]:
    step_ms = hours * 3_600_000
    buckets: dict[int, fs.Candle] = {}
    for c in candles:
        b_ms = (c.ts_ms // step_ms) * step_ms
        if b_ms not in buckets:
            buckets[b_ms] = fs.Candle(b_ms, c.open, c.high, c.low, c.close)
        else:
            prev = buckets[b_ms]
            prev.high = max(prev.high, c.high)
            prev.low = min(prev.low, c.low)
            prev.close = c.close
    return [buckets[k] for k in sorted(buckets)]


def simulate_setup(
    pair: str,
    tf: str,
    setup: fs.Setup,
    future_bars: list[fs.Candle],
    entry_level: float,
) -> TradeResult:
    tp = setup.tp_000
    sl = setup.sl_100
    entry = tp + entry_level * (sl - tp)
    risk = abs(sl - entry)
    reward = abs(entry - tp)
    rr = (reward / risk) if risk > 0 else 0.0
    is_short = setup.direction == "Short"

    filled = False
    for bar in future_bars:
        if not filled:
            hit_sl = (bar.high >= sl) if is_short else (bar.low <= sl)
            hit_tp = (bar.low <= tp) if is_short else (bar.high >= tp)
            hit_entry = (bar.high >= entry) if is_short else (bar.low <= entry)
            if hit_entry:
                if hit_sl:
                    return TradeResult(pair, tf, setup.direction, entry_level, "AMBIGUOUS", 0.0)
                filled = True
                if hit_tp:
                    return TradeResult(pair, tf, setup.direction, entry_level, "AMBIGUOUS", 0.0)
            elif hit_sl or hit_tp:
                return TradeResult(pair, tf, setup.direction, entry_level, "UNFILLED", 0.0)
        else:
            hit_sl = (bar.high >= sl) if is_short else (bar.low <= sl)
            hit_tp = (bar.low <= tp) if is_short else (bar.high >= tp)
            if hit_sl and hit_tp:
                return TradeResult(pair, tf, setup.direction, entry_level, "AMBIGUOUS", 0.0)
            if hit_sl:
                return TradeResult(pair, tf, setup.direction, entry_level, "LOSS", -1.0)
            if hit_tp:
                return TradeResult(pair, tf, setup.direction, entry_level, "WIN", rr)

    return TradeResult(pair, tf, setup.direction, entry_level, "UNFILLED", 0.0)


def fetch_pair_data(pair: str) -> tuple[str, list[fs.Candle], list[fs.Candle]]:
    return pair, fetch_yahoo_max(pair, "1h", "730d"), fetch_yahoo_max(pair, "30m", "60d")


def backtest_pair_data(args: tuple[str, list[fs.Candle], list[fs.Candle]]) -> list[TradeResult]:
    pair, h1, m30 = args
    results: list[TradeResult] = []
    h2 = aggregate_candles(h1, 2)
    h4 = aggregate_candles(h1, 4)

    for tf, bars in (("4h", h4), ("2h", h2), ("1h", h1), ("30m", m30)):
        if len(bars) < 120:
            continue
        seen_setups: set[tuple[str, int]] = set()
        for i in range(110, len(bars) - 1):
            window = bars[i - 109 : i + 1]
            for fn in (fs.scan_bearish, fs.scan_bullish):
                s = fn(pair, tf, window)
                if not s or s.status != "Pending @ 0.81":
                    continue
                key = (s.direction, s.swing_extreme_ts)
                if key in seen_setups:
                    continue
                seen_setups.add(key)
                future = bars[i + 1 :]
                for lvl in (0.75, 0.81):
                    results.append(simulate_setup(pair, tf, s, future, lvl))
    return results


def summarize(trades: list[TradeResult]) -> dict:
    wins = [t for t in trades if t.status == "WIN"]
    losses = [t for t in trades if t.status == "LOSS"]
    ambig = [t for t in trades if t.status == "AMBIGUOUS"]
    closed = [t for t in trades if t.status in ("WIN", "LOSS")]
    total_r = sum(t.r_mult for t in closed)
    gross_win = sum(t.r_mult for t in wins)
    gross_loss = abs(sum(t.r_mult for t in losses))
    pf = (gross_win / gross_loss) if gross_loss > 0 else (999.0 if gross_win > 0 else 0.0)

    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    for t in closed:
        eq += t.r_mult
        peak = max(peak, eq)
        max_dd = max(max_dd, peak - eq)

    return {
        "setups": len(trades),
        "filled": len(closed) + len(ambig),
        "wins": len(wins),
        "losses": len(losses),
        "ambiguous": len(ambig),
        "win_rate": round((len(wins) / len(closed) * 100), 1) if closed else 0.0,
        "total_r": round(total_r, 2),
        "avg_r": round(total_r / len(closed), 2) if closed else 0.0,
        "profit_factor": round(pf, 2),
        "max_dd_r": round(max_dd, 2),
    }


def main() -> None:
    datasets: list[tuple[str, list[fs.Candle], list[fs.Candle]]] = []
    with ThreadPoolExecutor(max_workers=12) as pool:
        futs = {pool.submit(fetch_pair_data, p): p for p in fs.FOREX_PAIRS}
        for fut in as_completed(futs):
            pair = futs[fut]
            try:
                datasets.append(fut.result())
            except Exception as exc:
                print(f"[warn] {pair}: {exc}")

    all_results: list[TradeResult] = []
    with ProcessPoolExecutor() as pool:
        for res in pool.map(backtest_pair_data, datasets):
            all_results.extend(res)

    print("\n=== 24-Pair Walk-Forward Backtest (1h/2h/4h ~2y, 30m 60d) ===")
    summary_out: dict[str, dict] = {}
    for lvl in (0.75, 0.81):
        print(f"\n--- Entry @ {lvl} ---")
        print(f"{'TF':<6} {'Setups':>6} {'Filled':>6} {'Wins':>5} {'Loss':>5} {'Ambig':>5} {'Win%':>6} {'TotalR':>8} {'AvgR':>6} {'PF':>6} {'MaxDD':>7}")
        for tf in ("4h", "2h", "1h", "30m", "ALL"):
            sub = [t for t in all_results if t.entry_level == lvl and (tf == "ALL" or t.tf == tf)]
            st = summarize(sub)
            summary_out[f"{lvl}_{tf}"] = st
            print(
                f"{tf:<6} {st['setups']:>6} {st['filled']:>6} {st['wins']:>5} {st['losses']:>5} "
                f"{st['ambiguous']:>5} {st['win_rate']:>5.1f}% {st['total_r']:>7.2f}R {st['avg_r']:>5.2f}R "
                f"{st['profit_factor']:>6.2f} {st['max_dd_r']:>6.2f}R"
            )

    Path("backtest_results.json").write_text(json.dumps(summary_out, indent=2), encoding="utf-8")
    print("\nSaved summary to backtest_results.json")


if __name__ == "__main__":
    main()
