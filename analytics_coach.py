"""Phases 8-10: Performance analytics, pattern detection, Gemini coach, and proposals."""

from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path
from typing import Any

import rejection_nlp

CONFIG_PATH = Path(__file__).resolve().parent / "strategy_config.json"


def load_strategy_config() -> dict[str, Any]:
    if CONFIG_PATH.exists():
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    return {
        "version": 1,
        "min_range_pips": 20.0,
        "min_fvg_pips": 1.5,
        "max_leg_bars": 28,
        "max_bars_waiting": 22,
        "pivot_left": 3,
        "pivot_right": 3,
        "default_entry_level": 0.81,
        "skip_sessions": [],
        "min_sample_for_proposals": 15,
    }


def save_strategy_config(cfg: dict[str, Any]) -> None:
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2), encoding="utf-8")


def filter_outcomes(rows: list[dict[str, Any]], filters: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    if not filters:
        return rows
    out: list[dict[str, Any]] = []
    for r in rows:
        if filters.get("pair") and r.get("pair") != filters["pair"]:
            continue
        if filters.get("timeframe") and r.get("timeframe") != filters["timeframe"]:
            continue
        if filters.get("session") and r.get("session") != filters["session"]:
            continue
        if filters.get("direction") and r.get("direction") != filters["direction"]:
            continue
        if filters.get("entry_level") and float(r.get("entry_level", 0)) != float(filters["entry_level"]):
            continue
        if filters.get("ai_theme") and (r.get("ai_theme") or "OTHER") != filters["ai_theme"]:
            continue
        created = str(r.get("updated_at") or r.get("closed_at") or "")
        if filters.get("date_from") and created and created[:10] < filters["date_from"]:
            continue
        if filters.get("date_to") and created and created[:10] > filters["date_to"]:
            continue
        out.append(r)
    return out


def compute_metrics(rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(rows)
    closed = [r for r in rows if r.get("status") in ("WIN", "LOSS")]
    filled = [r for r in rows if r.get("status") in ("FILLED", "WIN", "LOSS", "AMBIGUOUS")]
    wins = [r for r in closed if r.get("status") == "WIN"]
    losses = [r for r in closed if r.get("status") == "LOSS"]

    r_vals = [float(r.get("r_multiple") or 0.0) for r in closed]
    total_r = round(sum(r_vals), 2)
    avg_r = round(total_r / len(closed), 2) if closed else 0.0
    win_rate = round((len(wins) / len(closed)) * 100.0, 1) if closed else 0.0

    gross_win = sum(float(r.get("r_multiple") or 0.0) for r in wins)
    gross_loss = abs(sum(float(r.get("r_multiple") or 0.0) for r in losses))
    profit_factor = round(gross_win / gross_loss, 2) if gross_loss > 0 else (round(gross_win, 2) if gross_win > 0 else 0.0)

    # Max drawdown in R chronologically
    ordered = sorted(closed, key=lambda x: str(x.get("closed_at") or x.get("updated_at") or x.get("id")))
    equity = 0.0
    peak = 0.0
    max_dd = 0.0
    for tr in ordered:
        equity += float(tr.get("r_multiple") or 0.0)
        peak = max(peak, equity)
        max_dd = max(max_dd, peak - equity)

    return {
        "total_setups": total,
        "filled_setups": len(filled),
        "closed_trades": len(closed),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": win_rate,
        "total_r": total_r,
        "avg_r": avg_r,
        "expectancy": avg_r,
        "profit_factor": profit_factor,
        "max_drawdown": round(max_dd, 2),
    }


def compare_accepted_vs_rejected(
    actual_rows: list[dict[str, Any]],
    hyp_rows: list[dict[str, Any]],
    filters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    act = filter_outcomes(actual_rows, filters)
    hyp = filter_outcomes(hyp_rows, filters)
    act_good = [r for r in act if r.get("user_tag") == "GOOD"]
    act_choppy = [r for r in act if r.get("user_tag") == "CHOPPY"]

    missed_profitable = sum(1 for r in hyp if r.get("status") == "WIN")
    avoided_losses = sum(1 for r in hyp if r.get("status") == "LOSS")

    return {
        "accepted_all": compute_metrics(act),
        "accepted_good": compute_metrics(act_good),
        "accepted_choppy": compute_metrics(act_choppy),
        "rejected_hypothetical": {
            **compute_metrics(hyp),
            "missed_profitable_opportunities": missed_profitable,
            "avoided_losing_trades": avoided_losses,
        },
        "rejection_themes": rejection_nlp.summarize_rejection_themes(hyp),
    }


def detect_patterns(actual_rows: list[dict[str, Any]], hyp_rows: list[dict[str, Any]], min_sample: int = 15) -> list[str]:
    findings: list[str] = []
    themes = rejection_nlp.summarize_rejection_themes(hyp_rows)
    for t in themes:
        if t["count"] >= min_sample:
            findings.append(
                f"Theme '{t['theme']}' rejected {t['count']}x -> {t['hyp_wins']}W / {t['hyp_losses']}L ({t['hyp_total_r']}R)."
            )
    if len(actual_rows) + len(hyp_rows) < min_sample:
        findings.append(f"Need at least {min_sample} tracked setups for statistically reliable pattern recommendations.")
    return findings


def generate_weekly_report(comparison: dict[str, Any], hyp_rows: list[dict[str, Any]]) -> str:
    """Python calculates all stats; Gemini free tier interprets them into a coaching report."""
    comments = [r.get("rejection_reason") for r in hyp_rows if r.get("rejection_reason")][:25]
    stats_payload = {"comparison": comparison, "sample_rejection_comments": comments}
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()

    if api_key:
        prompt = (
            "You are a quantitative trading coach. Based ONLY on these verified Python statistics and trader rejection notes, "
            "write a concise 7-point weekly review covering: (1) Strategy performance, (2) Acceptance vs Rejection stats, "
            "(3) Most common rejection themes, (4) Whether rejected setups would have been profitable, "
            "(5) Whether discretionary decisions improved results, (6) Potential behavioural biases, (7) Suggested experiments.\n\n"
            f"{json.dumps(stats_payload, indent=2)}"
        )
        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={api_key}"
        body = json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode("utf-8")
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            return data["candidates"][0]["content"]["parts"][0]["text"].strip()
        except Exception:
            pass

    a = comparison["accepted_all"]
    h = comparison["rejected_hypothetical"]
    return (
        f"1. Strategy Performance: Accepted {a['closed_trades']} closed ({a['win_rate']}% WR, {a['total_r']}R, PF {a['profit_factor']}).\n"
        f"2. Rejected Setups: {h['total_setups']} rejected ({h['win_rate']}% WR hypothetically, {h['total_r']}R).\n"
        f"3. Missed Winners vs Avoided Losses: {h['missed_profitable_opportunities']} missed winners, {h['avoided_losing_trades']} avoided losses.\n"
        f"4. Top Themes: {', '.join(t['theme'] for t in comparison['rejection_themes'][:3]) or 'None yet'}.\n"
        f"5. Tip: Set GEMINI_API_KEY in .env / Render for full AI behavioural coaching."
    )


def build_config_proposal(all_rows: list[dict[str, Any]], current_cfg: dict[str, Any]) -> dict[str, Any] | None:
    """Chronological train/out-of-sample validation for a candidate strategy_config.json proposal."""
    closed = sorted(
        [r for r in all_rows if r.get("status") in ("WIN", "LOSS")],
        key=lambda x: int(x.get("swing_extreme_ts") or 0),
    )
    min_sample = int(current_cfg.get("min_sample_for_proposals", 15))
    if len(closed) < min_sample:
        return {
            "insufficient_data": True,
            "sample_size": len(closed),
            "required": min_sample,
        }

    split = max(1, int(len(closed) * 0.6))
    oos = closed[split:]

    # Candidate: tighten max_bars_waiting & min_fvg_pips based on current config
    proposed = {
        **current_cfg,
        "version": int(current_cfg.get("version", 1)) + 1,
        "min_fvg_pips": round(float(current_cfg.get("min_fvg_pips", 1.5)) + 0.5, 1),
        "max_bars_waiting": max(10, int(current_cfg.get("max_bars_waiting", 22)) - 4),
    }

    def _passes(r: dict[str, Any], cfg: dict[str, Any]) -> bool:
        return (
            float(r.get("fvg_pips") or 0) >= float(cfg["min_fvg_pips"])
            and int(r.get("bars_waiting") or 0) <= int(cfg["max_bars_waiting"])
        )

    before_all = compute_metrics(closed)
    after_all = compute_metrics([r for r in closed if _passes(r, proposed)])
    before_oos = compute_metrics(oos)
    after_oos = compute_metrics([r for r in oos if _passes(r, proposed)])

    return {
        "insufficient_data": False,
        "current_config": current_cfg,
        "proposed_config": proposed,
        "metrics": {
            "sample_size": len(closed),
            "before_all": before_all,
            "after_all": after_all,
            "before_oos": before_oos,
            "after_oos": after_oos,
        },
        "ai_summary": (
            f"OOS Total R: {before_oos['total_r']}R -> {after_oos['total_r']}R "
            f"(WR {before_oos['win_rate']}% -> {after_oos['win_rate']}%, n={len(closed)})."
        ),
    }
