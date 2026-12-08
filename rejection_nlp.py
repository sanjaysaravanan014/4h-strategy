"""Phase 7: Rejection comment NLP/AI theme clustering (never overwrites verbatim user text)."""

from __future__ import annotations

import json
import os
import urllib.request
from collections import defaultdict
from typing import Any

THEME_RULES: list[tuple[str, tuple[str, ...]]] = [
    ("CHOPPY MARKET", ("choppy", "messy", "sideways", "range", "ranging", "unclear", "consolidation", "whipsaw", "ugly")),
    ("WEAK FVG", ("fvg", "imbalance", "gap", "small gap", "tiny gap", "no gap")),
    ("NO CLEAR SWEEP", ("sweep", "liquidity", "lq", "equal high", "equal low", "no grab")),
    ("HTF MISALIGNED", ("htf", "higher timeframe", "4h", "trend", "counter", "against", "daily", "bias")),
    ("LATE ENTRY / MOMENTUM", ("late", "momentum", "extended", "exhausted", "slow", "missed", "far")),
    ("WEAK STRUCTURE", ("structure", "bos", "weak", "break", "wick", "overall chart", "don't like", "dont like")),
]


def classify_comment_local(comment: str) -> str:
    """Group free-form manual rejection text into an interpretable theme locally."""
    low = comment.lower().strip()
    for theme, keywords in THEME_RULES:
        if any(kw in low for kw in keywords):
            return theme
    return "OTHER"


def classify_comment_gemini(comment: str, api_key: str) -> str | None:
    """Optional Gemini free-tier classification when GEMINI_API_KEY is configured."""
    if not api_key:
        return None
    themes = [t for t, _ in THEME_RULES] + ["OTHER"]
    prompt = (
        f"Classify this trader's manual rejection reason into exactly ONE of these labels: {', '.join(themes)}.\n"
        f"Comment: {comment!r}\nReply with ONLY the label."
    )
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={api_key}"
    body = json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        text = data["candidates"][0]["content"]["parts"][0]["text"].strip().upper()
        for t in themes:
            if t in text:
                return t
    except Exception:
        return None
    return None


def classify_rejection(comment: str) -> str:
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if api_key:
        res = classify_comment_gemini(comment, api_key)
        if res:
            return res
    return classify_comment_local(comment)


def summarize_rejection_themes(rejected_outcomes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate rejection themes against hypothetical outcomes."""
    buckets: dict[str, dict[str, Any]] = defaultdict(lambda: {
        "theme": "",
        "count": 0,
        "filled": 0,
        "hyp_wins": 0,
        "hyp_losses": 0,
        "hyp_total_r": 0.0,
        "sample_comments": [],
    })

    for row in rejected_outcomes:
        theme = row.get("ai_theme") or classify_comment_local(row.get("rejection_reason") or "")
        b = buckets[theme]
        b["theme"] = theme
        b["count"] += 1
        st = row.get("status")
        if st in ("FILLED", "WIN", "LOSS", "AMBIGUOUS"):
            b["filled"] += 1
        if st == "WIN":
            b["hyp_wins"] += 1
        elif st == "LOSS":
            b["hyp_losses"] += 1
        if row.get("r_multiple") is not None:
            b["hyp_total_r"] = round(b["hyp_total_r"] + float(row["r_multiple"]), 2)
        reason = row.get("rejection_reason")
        if reason and reason not in b["sample_comments"] and len(b["sample_comments"]) < 5:
            b["sample_comments"].append(reason)

    result = list(buckets.values())
    result.sort(key=lambda x: x["count"], reverse=True)
    return result
