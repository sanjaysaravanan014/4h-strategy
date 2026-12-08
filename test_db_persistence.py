"""Tests for Phase 2: Supabase schema, validation, durable outbox, and backup verification."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import db_store


def sample_setup() -> dict:
    sid = db_store.make_setup_id("EUR/USD", "1h", "Long", 1796612400000, 1.08190, 1.08814)
    return {
        "setup_id": sid,
        "pair": "EUR/USD",
        "timeframe": "1h",
        "direction": "Long",
        "lq_grab_level": 1.08284,
        "lq_grab_ts": 1796407200000,
        "swing_extreme_ts": 1796612400000,
        "bos_level": 1.08589,
        "bos_ts": 1796637600000,
        "entry_075": 1.08346,
        "entry_081": 1.08309,
        "sl_100": 1.08190,
        "tp_000": 1.08814,
        "fvg_zone": "1.08342-1.08507",
        "fvg_pips": 16.5,
        "range_pips": 62.4,
        "bars_waiting": 10,
        "session": "London",
        "session_end_utc": "2026-12-08T16:00:00+00:00",
        "htf_confluence": "4h Bullish",
        "tv_url": "https://www.tradingview.com/chart/?symbol=FX:EURUSD",
    }


class TestPhase2Persistence(unittest.TestCase):
    def test_deterministic_setup_id(self) -> None:
        id1 = db_store.make_setup_id("EUR/USD", "1h", "Long", 1796612400000, 1.08190, 1.08814)
        id2 = db_store.make_setup_id("EUR/USD", "1h", "Long", 1796612400000, 1.08190000, 1.08814000)
        id3 = db_store.make_setup_id("EUR/USD", "30m", "Long", 1796612400000, 1.08190, 1.08814)
        self.assertEqual(id1, id2)
        self.assertNotEqual(id1, id3)

    def test_rejection_requires_manual_text(self) -> None:
        with self.assertRaises(ValueError):
            db_store.validate_decision_payload("REJECTED", "")
        with self.assertRaises(ValueError):
            db_store.validate_decision_payload("REJECTED", "   ")
        db_store.validate_decision_payload("REJECTED", "Price action is choppy.")
        db_store.validate_decision_payload("ACCEPTED", None)

    def test_outbox_retains_and_replays_writes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            outbox = Path(tmp) / "outbox.jsonl"
            store = db_store.SupabaseStore(dsn="", outbox_path=outbox)
            s = sample_setup()

            # DB offline -> writes queue cleanly into durable outbox
            self.assertFalse(store.upsert_setup(s))
            self.assertFalse(store.record_decision(s["setup_id"], "REJECTED", "No clear sweep"))
            self.assertEqual(store.pending_outbox_count(), 2)

            # Simulate DB recovery by mocking _apply_op
            applied: list[str] = []
            with patch.object(store, "_apply_op", side_effect=lambda op, _: applied.append(op)):
                count = store.flush_outbox()

            self.assertEqual(count, 2)
            self.assertEqual(applied, ["upsert_setup", "record_decision"])
            self.assertEqual(store.pending_outbox_count(), 0)

    def test_backup_checksum_verification(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "backup.json"
            content = json.dumps({"setups": [sample_setup()]})
            p.write_text(content, encoding="utf-8")
            digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
            self.assertTrue(db_store.SupabaseStore.verify_backup(p, digest))
            self.assertFalse(db_store.SupabaseStore.verify_backup(p, "badchecksum"))

    def test_schema_sql_present_and_nonempty(self) -> None:
        sql = db_store.SCHEMA_PATH.read_text(encoding="utf-8")
        for tbl in ("setups", "setup_decisions", "decision_audit_log", "trade_outcomes", "strategy_configs", "strategy_proposals", "backup_logs"):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {tbl}", sql)

    @unittest.skipUnless(os.environ.get("DATABASE_URL"), "DATABASE_URL not set in environment")
    def test_live_supabase_roundtrip(self) -> None:
        store = db_store.SupabaseStore()
        store.ensure_schema()
        health = store.health_status()
        self.assertTrue(health["connected"])


if __name__ == "__main__":
    unittest.main()
