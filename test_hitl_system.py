"""End-to-end tests for Phases 3-10: Enrichment, Session-long Rejection, Outcomes, NLP & Proposals."""

from __future__ import annotations

import unittest

import analytics_coach as ac
import db_store
import forex_scanner as fs
import outcome_tracker as ot
import rejection_nlp as rn
import setup_metadata as sm


class TestHITLSystem(unittest.TestCase):
    def test_setup_enrichment(self) -> None:
        raw = {
            "pair": "EUR/USD",
            "timeframe": "1h",
            "direction": "Long",
            "lq_grab_level": 1.08284,
            "lq_grab_ts": 1796407200000,
            "swing_extreme_ts": 1796612400000,
            "bos_level": 1.08589,
            "bos_ts": 1796637600000,
            "entry_081": 1.08309,
            "sl_100": 1.08190,
            "tp_000": 1.08814,
            "last_price": 1.08400,
            "distance_pips": 9.1,
            "fvg_zone": "1.08342-1.08507",
            "bars_waiting": 5,
            "status": "Pending @ 0.81",
        }
        e = sm.enrich_setup(raw)
        self.assertEqual(len(e["setup_id"]), 24)
        self.assertAlmostEqual(e["entry_075"], 1.08346, places=5)
        self.assertGreater(e["fvg_pips"], 10.0)
        self.assertGreater(e["range_pips"], 50.0)
        self.assertIn("tradingview.com", e["tv_url"])

    def test_outcome_tracker_win_and_ambiguous(self) -> None:
        tr = {
            "pair": "EUR/USD",
            "timeframe": "1h",
            "direction": "Long",
            "entry_level": 0.81,
            "entry_075": 1.0835,
            "entry_081": 1.0830,
            "sl_100": 1.0820,
            "tp_000": 1.0880,
            "status": "PENDING",
            "bos_ts": 1000,
            "last_processed_candle_ts": 0,
        }
        bars = [
            fs.Candle(2000, 1.0850, 1.0855, 1.0828, 1.0840),  # fills 0.81
            fs.Candle(3000, 1.0840, 1.0885, 1.0835, 1.0882),  # hits TP
        ]
        res = ot.evaluate_candles(tr, bars)
        self.assertEqual(res["status"], "WIN")
        self.assertEqual(res["r_multiple"], 4.26)

        # Both SL and TP on same candle without LTF -> AMBIGUOUS
        bars_amb = [fs.Candle(2000, 1.0850, 1.0890, 1.0810, 1.0850)]
        res_amb = ot.evaluate_candles(tr, bars_amb)
        self.assertEqual(res_amb["status"], "AMBIGUOUS")

    def test_rejection_nlp_clustering(self) -> None:
        self.assertEqual(rn.classify_comment_local("Market looks choppy and sideways"), "CHOPPY MARKET")
        self.assertEqual(rn.classify_comment_local("FVG is too small"), "WEAK FVG")
        self.assertEqual(rn.classify_comment_local("Higher timeframe 4h trend misaligned"), "HTF MISALIGNED")

    def test_accepted_vs_rejected_separation(self) -> None:
        act = [{"status": "WIN", "r_multiple": 4.26, "user_tag": "GOOD"}]
        hyp = [{"status": "LOSS", "r_multiple": -1.0, "rejection_reason": "Choppy", "ai_theme": "CHOPPY MARKET"}]
        comp = ac.compare_accepted_vs_rejected(act, hyp)
        self.assertEqual(comp["accepted_all"]["total_r"], 4.26)
        self.assertEqual(comp["rejected_hypothetical"]["total_r"], -1.0)
        self.assertEqual(comp["rejected_hypothetical"]["avoided_losing_trades"], 1)

    def test_live_supabase_rejection_persistence_and_audit(self) -> None:
        store = db_store.SupabaseStore()
        if not store.dsn:
            self.skipTest("DATABASE_URL not set")
        store.ensure_schema()
        raw = {
            "pair": "EUR/USD",
            "timeframe": "1h",
            "direction": "Long",
            "lq_grab_level": 1.0800,
            "lq_grab_ts": 1700000000000,
            "swing_extreme_ts": 1700003600000,
            "bos_level": 1.0850,
            "bos_ts": 1700007200000,
            "entry_081": 1.0810,
            "sl_100": 1.0800,
            "tp_000": 1.0860,
            "last_price": 1.0830,
            "distance_pips": 20.0,
            "fvg_zone": "1.0815-1.0835",
            "bars_waiting": 4,
            "status": "Pending @ 0.81",
        }
        e = sm.enrich_setup(raw)
        self.assertTrue(store.upsert_setup(e))
        self.assertTrue(store.record_decision(e["setup_id"], "REJECTED", "Price action is messy"))
        # Re-upserting same setup must NEVER reset decision_state back to UNREVIEWED
        self.assertTrue(store.upsert_setup(e))
        rows = [r for r in store.list_setups() if r["setup_id"] == e["setup_id"]]
        self.assertEqual(rows[0]["decision_state"], "REJECTED")
        self.assertEqual(rows[0]["rejection_reason"], "Price action is messy")
        # Editing preserves original in audit log
        self.assertTrue(store.edit_rejection(e["setup_id"], "No clear liquidity sweep"))
        audit = store.get_decision_audit(e["setup_id"])
        self.assertGreaterEqual(len(audit), 2)


if __name__ == "__main__":
    unittest.main()
