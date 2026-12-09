"""Permanent Supabase PostgreSQL storage with retry outbox, backups, and recovery."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parent
SCHEMA_PATH = ROOT / "db" / "schema.sql"
DEFAULT_OUTBOX = ROOT / "db" / "write_outbox.jsonl"
DEFAULT_BACKUP_DIR = ROOT / "db" / "backups"


def _load_dotenv() -> None:
    env_file = ROOT / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


_load_dotenv()

VALID_TFS = {"4h", "1h", "30m"}
VALID_DIRS = {"Long", "Short"}
VALID_DECISIONS = {"ACCEPTED", "REJECTED"}
VALID_MODES = {"ACTUAL", "HYPOTHETICAL"}
VALID_STATUSES = {"PENDING", "FILLED", "WIN", "LOSS", "MISSED", "EXPIRED", "AMBIGUOUS", "CANCELLED"}


def make_setup_id(pair: str, timeframe: str, direction: str, swing_extreme_ts: int, sl_100: float, tp_000: float) -> str:
    """Deterministic setup ID so repeated scans never create duplicate setup cards."""
    raw = f"{pair}|{timeframe}|{direction}|{swing_extreme_ts}|{sl_100:.5f}|{tp_000:.5f}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def validate_setup_payload(s: dict[str, Any]) -> dict[str, Any]:
    required = (
        "setup_id", "pair", "timeframe", "direction",
        "lq_grab_level", "lq_grab_ts", "swing_extreme_ts",
        "bos_level", "bos_ts", "entry_075", "entry_081",
        "sl_100", "tp_000", "fvg_zone", "fvg_pips", "range_pips",
        "bars_waiting", "session", "session_end_utc", "tv_url",
    )
    for k in required:
        if k not in s or s[k] is None:
            raise ValueError(f"Missing required setup field: {k}")
    if s["timeframe"] not in VALID_TFS:
        raise ValueError(f"Invalid timeframe: {s['timeframe']}")
    if s["direction"] not in VALID_DIRS:
        raise ValueError(f"Invalid direction: {s['direction']}")
    return s


def validate_decision_payload(decision: str, rejection_reason: str | None) -> None:
    if decision not in VALID_DECISIONS:
        raise ValueError(f"Invalid decision: {decision}")
    if decision == "REJECTED" and (not rejection_reason or not rejection_reason.strip()):
        raise ValueError("Manual rejection reason text is required when rejecting a setup.")


class SupabaseStore:
    """Transactional PostgreSQL store backed by Supabase with durable local retry outbox."""

    def __init__(
        self,
        dsn: str | None = None,
        outbox_path: Path = DEFAULT_OUTBOX,
        backup_dir: Path = DEFAULT_BACKUP_DIR,
    ) -> None:
        self.dsn = dsn if dsn is not None else os.environ.get("DATABASE_URL", "").strip()
        self.outbox_path = outbox_path
        self.backup_dir = backup_dir
        self.last_successful_write: str | None = None
        self.last_error: str | None = None

    def _connect(self) -> psycopg.Connection:
        if not self.dsn:
            raise RuntimeError("DATABASE_URL is not configured")
        return psycopg.connect(self.dsn, row_factory=dict_row, connect_timeout=8, prepare_threshold=None)

    def _with_retry(self, fn: Callable[[psycopg.Connection], Any], retries: int = 3) -> Any:
        delay = 0.4
        last_exc: Exception | None = None
        for attempt in range(retries):
            try:
                with self._connect() as conn:
                    res = fn(conn)
                    self.last_successful_write = datetime.now(timezone.utc).isoformat()
                    self.last_error = None
                    return res
            except Exception as exc:
                last_exc = exc
                self.last_error = str(exc)
                if isinstance(exc, (psycopg.errors.ForeignKeyViolation, psycopg.errors.CheckViolation)):
                    raise
                if attempt < retries - 1:
                    time.sleep(delay)
                    delay *= 2
        raise last_exc  # type: ignore[misc]

    def ensure_schema(self) -> None:
        sql = SCHEMA_PATH.read_text(encoding="utf-8")

        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(sql)
            conn.commit()

        self._with_retry(_op)

    def _enqueue_outbox(self, op_name: str, payload: dict[str, Any]) -> None:
        self.outbox_path.parent.mkdir(parents=True, exist_ok=True)
        entry = {
            "queued_at": datetime.now(timezone.utc).isoformat(),
            "op": op_name,
            "payload": payload,
        }
        with self.outbox_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")

    def pending_outbox_count(self) -> int:
        if not self.outbox_path.exists():
            return 0
        return sum(1 for line in self.outbox_path.read_text(encoding="utf-8").splitlines() if line.strip())

    def flush_outbox(self) -> int:
        """Replay queued writes in FIFO order; stop on first failure without losing remaining items."""
        if not self.outbox_path.exists():
            return 0
        lines = [ln for ln in self.outbox_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if not lines:
            return 0

        applied = 0
        remaining: list[str] = []
        dead_path = self.outbox_path.with_name("dead_outbox.jsonl")
        for idx, ln in enumerate(lines):
            item = json.loads(ln)
            try:
                self._apply_op(item["op"], item["payload"])
                applied += 1
            except psycopg.errors.ForeignKeyViolation as exc:
                dead_path.parent.mkdir(parents=True, exist_ok=True)
                with dead_path.open("a", encoding="utf-8") as dfh:
                    dfh.write(json.dumps({"archived_at": datetime.now(timezone.utc).isoformat(), "error": str(exc), **item}) + "\n")
            except Exception:
                remaining = lines[idx:]
                break

        if remaining:
            self.outbox_path.write_text("\n".join(remaining) + "\n", encoding="utf-8")
        else:
            self.outbox_path.unlink(missing_ok=True)
        return applied

    def _apply_op(self, op_name: str, payload: dict[str, Any]) -> None:
        if op_name == "upsert_setup":
            self._exec_upsert_setup(payload)
        elif op_name == "record_decision":
            self._exec_record_decision(**payload)
        elif op_name == "edit_rejection":
            self._exec_edit_rejection(**payload)
        elif op_name == "upsert_outcome":
            self._exec_upsert_outcome(**payload)
        else:
            raise ValueError(f"Unknown outbox op: {op_name}")

    def upsert_setups_batch(self, setups: list[dict[str, Any]]) -> int:
        """Persist a full scan batch in a single transaction (falls back to outbox on error)."""
        if not setups:
            return 0
        for s in setups:
            validate_setup_payload(s)

        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO setups (
                        setup_id, pair, timeframe, direction,
                        lq_grab_level, lq_grab_ts, swing_extreme_ts,
                        bos_level, bos_ts, entry_075, entry_081, sl_100, tp_000,
                        fvg_zone, fvg_pips, range_pips, bars_waiting,
                        session, session_end_utc, htf_confluence, tv_url
                    ) VALUES (
                        %(setup_id)s, %(pair)s, %(timeframe)s, %(direction)s,
                        %(lq_grab_level)s, %(lq_grab_ts)s, %(swing_extreme_ts)s,
                        %(bos_level)s, %(bos_ts)s, %(entry_075)s, %(entry_081)s, %(sl_100)s, %(tp_000)s,
                        %(fvg_zone)s, %(fvg_pips)s, %(range_pips)s, %(bars_waiting)s,
                        %(session)s, %(session_end_utc)s, %(htf_confluence)s, %(tv_url)s
                    )
                    ON CONFLICT (setup_id) DO UPDATE SET
                        bars_waiting = EXCLUDED.bars_waiting,
                        htf_confluence = EXCLUDED.htf_confluence
                    """,
                    setups,
                )
            conn.commit()

        try:
            self.flush_outbox()
            self._with_retry(_op)
            return len(setups)
        except Exception:
            for s in setups:
                self._enqueue_outbox("upsert_setup", s)
            return 0

    def upsert_setup(self, setup: dict[str, Any]) -> bool:
        validate_setup_payload(setup)
        try:
            self.flush_outbox()
            self._exec_upsert_setup(setup)
            return True
        except Exception:
            self._enqueue_outbox("upsert_setup", setup)
            return False

    def _exec_upsert_setup(self, s: dict[str, Any]) -> None:
        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                # Never overwrite decision_state on conflict so rejections persist for the entire session & history
                cur.execute(
                    """
                    INSERT INTO setups (
                        setup_id, pair, timeframe, direction,
                        lq_grab_level, lq_grab_ts, swing_extreme_ts,
                        bos_level, bos_ts, entry_075, entry_081, sl_100, tp_000,
                        fvg_zone, fvg_pips, range_pips, bars_waiting,
                        session, session_end_utc, htf_confluence, tv_url
                    ) VALUES (
                        %(setup_id)s, %(pair)s, %(timeframe)s, %(direction)s,
                        %(lq_grab_level)s, %(lq_grab_ts)s, %(swing_extreme_ts)s,
                        %(bos_level)s, %(bos_ts)s, %(entry_075)s, %(entry_081)s, %(sl_100)s, %(tp_000)s,
                        %(fvg_zone)s, %(fvg_pips)s, %(range_pips)s, %(bars_waiting)s,
                        %(session)s, %(session_end_utc)s, %(htf_confluence)s, %(tv_url)s
                    )
                    ON CONFLICT (setup_id) DO UPDATE SET
                        bars_waiting = EXCLUDED.bars_waiting,
                        htf_confluence = EXCLUDED.htf_confluence
                    """,
                    s,
                )
            conn.commit()

        self._with_retry(_op)

    def record_decision(
        self,
        setup_id: str,
        decision: str,
        rejection_reason: str | None = None,
        additional_note: str | None = None,
        user_tag: str | None = None,
    ) -> bool:
        validate_decision_payload(decision, rejection_reason)
        payload = {
            "setup_id": setup_id,
            "decision": decision,
            "rejection_reason": rejection_reason,
            "additional_note": additional_note,
            "user_tag": user_tag,
        }
        try:
            self.flush_outbox()
            self._exec_record_decision(**payload)
            return True
        except Exception:
            self._enqueue_outbox("record_decision", payload)
            return False

    def _exec_record_decision(
        self,
        setup_id: str,
        decision: str,
        rejection_reason: str | None = None,
        additional_note: str | None = None,
        user_tag: str | None = None,
    ) -> None:
        tracking_mode = "ACTUAL" if decision == "ACCEPTED" else "HYPOTHETICAL"

        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE setups SET decision_state = %s WHERE setup_id = %s",
                    (decision, setup_id),
                )
                cur.execute(
                    """
                    INSERT INTO setup_decisions (setup_id, decision, rejection_reason, additional_note, user_tag)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (setup_id) DO UPDATE SET
                        decision = EXCLUDED.decision,
                        decided_at = NOW(),
                        rejection_reason = COALESCE(EXCLUDED.rejection_reason, setup_decisions.rejection_reason),
                        additional_note = COALESCE(EXCLUDED.additional_note, setup_decisions.additional_note),
                        user_tag = COALESCE(EXCLUDED.user_tag, setup_decisions.user_tag)
                    """,
                    (setup_id, decision, rejection_reason, additional_note, user_tag),
                )
                if decision == "REJECTED" and rejection_reason:
                    cur.execute(
                        """
                        INSERT INTO decision_audit_log (setup_id, previous_reason, new_reason, previous_note, new_note)
                        VALUES (%s, NULL, %s, NULL, %s)
                        """,
                        (setup_id, rejection_reason, additional_note),
                    )
                for lvl in (0.75, 0.81):
                    cur.execute(
                        """
                        INSERT INTO trade_outcomes (setup_id, tracking_mode, entry_level, status)
                        VALUES (%s, %s, %s, 'PENDING')
                        ON CONFLICT (setup_id, tracking_mode, entry_level) DO NOTHING
                        """,
                        (setup_id, tracking_mode, lvl),
                    )
            conn.commit()

        self._with_retry(_op)

    def edit_rejection(self, setup_id: str, new_reason: str, new_note: str | None = None) -> bool:
        validate_decision_payload("REJECTED", new_reason)
        payload = {"setup_id": setup_id, "new_reason": new_reason, "new_note": new_note}
        try:
            self.flush_outbox()
            self._exec_edit_rejection(**payload)
            return True
        except Exception:
            self._enqueue_outbox("edit_rejection", payload)
            return False

    def _exec_edit_rejection(self, setup_id: str, new_reason: str, new_note: str | None = None) -> None:
        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT rejection_reason, additional_note FROM setup_decisions WHERE setup_id = %s FOR UPDATE",
                    (setup_id,),
                )
                row = cur.fetchone()
                if not row:
                    raise ValueError(f"Decision not found for setup_id={setup_id}")
                cur.execute(
                    """
                    INSERT INTO decision_audit_log (setup_id, previous_reason, new_reason, previous_note, new_note)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (setup_id, row["rejection_reason"], new_reason, row["additional_note"], new_note),
                )
                cur.execute(
                    """
                    UPDATE setup_decisions
                    SET rejection_reason = %s, additional_note = %s
                    WHERE setup_id = %s
                    """,
                    (new_reason, new_note, setup_id),
                )
            conn.commit()

        self._with_retry(_op)

    def upsert_outcome(
        self,
        setup_id: str,
        tracking_mode: str,
        entry_level: float,
        status: str,
        filled_at: str | None,
        closed_at: str | None,
        r_multiple: float | None,
        last_processed_candle_ts: int,
    ) -> bool:
        if tracking_mode not in VALID_MODES:
            raise ValueError(f"Invalid tracking_mode: {tracking_mode}")
        if status not in VALID_STATUSES:
            raise ValueError(f"Invalid status: {status}")
        payload = {
            "setup_id": setup_id,
            "tracking_mode": tracking_mode,
            "entry_level": entry_level,
            "status": status,
            "filled_at": filled_at,
            "closed_at": closed_at,
            "r_multiple": r_multiple,
            "last_processed_candle_ts": last_processed_candle_ts,
        }
        try:
            self.flush_outbox()
            self._exec_upsert_outcome(**payload)
            return True
        except Exception:
            self._enqueue_outbox("upsert_outcome", payload)
            return False

    def _exec_upsert_outcome(
        self,
        setup_id: str,
        tracking_mode: str,
        entry_level: float,
        status: str,
        filled_at: str | None,
        closed_at: str | None,
        r_multiple: float | None,
        last_processed_candle_ts: int,
    ) -> None:
        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                # Never overwrite an already finalized terminal outcome (WIN/LOSS/MISSED/EXPIRED/AMBIGUOUS/CANCELLED)
                cur.execute(
                    """
                    INSERT INTO trade_outcomes (
                        setup_id, tracking_mode, entry_level, status,
                        filled_at, closed_at, r_multiple, last_processed_candle_ts
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (setup_id, tracking_mode, entry_level) DO UPDATE SET
                        status = CASE
                            WHEN trade_outcomes.status IN ('WIN','LOSS','MISSED','EXPIRED','AMBIGUOUS','CANCELLED')
                            THEN trade_outcomes.status
                            ELSE EXCLUDED.status
                        END,
                        filled_at = COALESCE(trade_outcomes.filled_at, EXCLUDED.filled_at),
                        closed_at = COALESCE(trade_outcomes.closed_at, EXCLUDED.closed_at),
                        r_multiple = COALESCE(trade_outcomes.r_multiple, EXCLUDED.r_multiple),
                        last_processed_candle_ts = GREATEST(trade_outcomes.last_processed_candle_ts, EXCLUDED.last_processed_candle_ts),
                        updated_at = NOW()
                    """,
                    (setup_id, tracking_mode, entry_level, status, filled_at, closed_at, r_multiple, last_processed_candle_ts),
                )
            conn.commit()

        self._with_retry(_op)

    def export_backup(self, export_dir: Path | None = None) -> dict[str, Any]:
        """Export all tables to JSON + CSV, compute SHA-256 checksum, verify, and log."""
        target_dir = export_dir or self.backup_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        tables = (
            "setups", "setup_decisions", "decision_audit_log",
            "trade_outcomes", "strategy_configs", "strategy_proposals",
        )

        def _fetch_all(conn: psycopg.Connection) -> dict[str, list[dict[str, Any]]]:
            snapshot: dict[str, list[dict[str, Any]]] = {}
            with conn.cursor() as cur:
                for tbl in tables:
                    cur.execute(f"SELECT * FROM {tbl}")
                    snapshot[tbl] = [dict(r) for r in cur.fetchall()]
            return snapshot

        snapshot = self._with_retry(_fetch_all)
        json_path = target_dir / f"fx_backup_{stamp}.json"
        serialized = json.dumps(snapshot, indent=2, default=str)
        json_path.write_text(serialized, encoding="utf-8")
        checksum = hashlib.sha256(serialized.encode("utf-8")).hexdigest()

        # Also write per-table CSV files
        csv_dir = target_dir / f"csv_{stamp}"
        csv_dir.mkdir(parents=True, exist_ok=True)
        row_counts: dict[str, int] = {}
        for tbl, rows in snapshot.items():
            row_counts[tbl] = len(rows)
            if rows:
                with (csv_dir / f"{tbl}.csv").open("w", newline="", encoding="utf-8") as fh:
                    writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
                    writer.writeheader()
                    writer.writerows(rows)

        verified = self.verify_backup(json_path, checksum)

        def _log_backup(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO backup_logs (destination, format, row_counts, checksum, verified)
                    VALUES (%s, %s, %s::jsonb, %s, %s)
                    """,
                    (str(json_path), "json+csv", json.dumps(row_counts), checksum, verified),
                )
            conn.commit()

        self._with_retry(_log_backup)
        return {"json_path": str(json_path), "csv_dir": str(csv_dir), "checksum": checksum, "verified": verified, "row_counts": row_counts}

    @staticmethod
    def verify_backup(json_path: Path, expected_checksum: str) -> bool:
        data = json_path.read_text(encoding="utf-8")
        actual = hashlib.sha256(data.encode("utf-8")).hexdigest()
        parsed = json.loads(data)
        return actual == expected_checksum and "setups" in parsed

    def restore_backup(self, json_path: Path) -> dict[str, int]:
        """Restore setups, decisions, and outcomes idempotently from a verified JSON backup."""
        snapshot = json.loads(json_path.read_text(encoding="utf-8"))
        restored = {"setups": 0, "decisions": 0, "outcomes": 0}
        for s in snapshot.get("setups", []):
            self._exec_upsert_setup(s)
            restored["setups"] += 1
        for d in snapshot.get("setup_decisions", []):
            self._exec_record_decision(
                setup_id=d["setup_id"],
                decision=d["decision"],
                rejection_reason=d.get("rejection_reason"),
                additional_note=d.get("additional_note"),
                user_tag=d.get("user_tag"),
            )
            restored["decisions"] += 1
        for o in snapshot.get("trade_outcomes", []):
            self._exec_upsert_outcome(
                setup_id=o["setup_id"],
                tracking_mode=o["tracking_mode"],
                entry_level=float(o["entry_level"]),
                status=o["status"],
                filled_at=o.get("filled_at"),
                closed_at=o.get("closed_at"),
                r_multiple=o.get("r_multiple"),
                last_processed_candle_ts=int(o.get("last_processed_candle_ts", 0)),
            )
            restored["outcomes"] += 1
        return restored

    def health_status(self) -> dict[str, Any]:
        status: dict[str, Any] = {
            "configured": bool(self.dsn),
            "connected": False,
            "last_successful_write": self.last_successful_write,
            "pending_failed_writes": self.pending_outbox_count(),
            "last_error": self.last_error,
            "last_backup": None,
            "backup_verified": False,
            "stored_setups": 0,
            "accepted_setups": 0,
            "rejected_setups": 0,
            "active_trackers": 0,
        }
        if not self.dsn:
            return status
        try:
            def _query(conn: psycopg.Connection) -> dict[str, Any]:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                            COUNT(*) AS total,
                            COUNT(*) FILTER (WHERE decision_state = 'ACCEPTED') AS accepted,
                            COUNT(*) FILTER (WHERE decision_state = 'REJECTED') AS rejected
                        FROM setups
                        """
                    )
                    counts = cur.fetchone() or {}
                    cur.execute(
                        "SELECT COUNT(*) AS active FROM trade_outcomes WHERE status IN ('PENDING', 'FILLED')"
                    )
                    active = cur.fetchone() or {}
                    cur.execute(
                        "SELECT created_at, verified FROM backup_logs ORDER BY id DESC LIMIT 1"
                    )
                    bkp = cur.fetchone()
                    return {"counts": counts, "active": active, "bkp": bkp}

            res = self._with_retry(_query, retries=1)
            status["connected"] = True
            status["stored_setups"] = int(res["counts"].get("total", 0))
            status["accepted_setups"] = int(res["counts"].get("accepted", 0))
            status["rejected_setups"] = int(res["counts"].get("rejected", 0))
            status["active_trackers"] = int(res["active"].get("active", 0))
            if res["bkp"]:
                status["last_backup"] = str(res["bkp"]["created_at"])
                status["backup_verified"] = bool(res["bkp"]["verified"])
        except Exception as exc:
            status["last_error"] = str(exc)
        return status

    def list_setups(
        self,
        decision_state: str | None = None,
        pair: str | None = None,
        timeframe: str | None = None,
        session: str | None = None,
        direction: str | None = None,
        limit: int = 300,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if decision_state:
            clauses.append("s.decision_state = %s")
            params.append(decision_state)
        if pair:
            clauses.append("s.pair = %s")
            params.append(pair)
        if timeframe:
            clauses.append("s.timeframe = %s")
            params.append(timeframe)
        if session:
            clauses.append("s.session = %s")
            params.append(session)
        if direction:
            clauses.append("s.direction = %s")
            params.append(direction)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)

        sql = f"""
            SELECT
                s.*,
                d.decided_at,
                d.rejection_reason,
                d.additional_note,
                d.ai_theme,
                d.ai_theme_corrected,
                d.user_tag
            FROM setups s
            LEFT JOIN setup_decisions d ON d.setup_id = s.setup_id
            {where}
            ORDER BY s.detected_at DESC
            LIMIT %s
        """

        def _op(conn: psycopg.Connection) -> list[dict[str, Any]]:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return [dict(r) for r in cur.fetchall()]

        return self._with_retry(_op)

    def get_decision_audit(self, setup_id: str) -> list[dict[str, Any]]:
        def _op(conn: psycopg.Connection) -> list[dict[str, Any]]:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM decision_audit_log WHERE setup_id = %s ORDER BY edited_at ASC, id ASC",
                    (setup_id,),
                )
                return [dict(r) for r in cur.fetchall()]

        return self._with_retry(_op)

    def update_ai_theme(self, setup_id: str, ai_theme: str, corrected: bool = False) -> None:
        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE setup_decisions
                    SET ai_theme = %s, ai_theme_corrected = %s
                    WHERE setup_id = %s
                    """,
                    (ai_theme, corrected, setup_id),
                )
            conn.commit()

        self._with_retry(_op)

    def update_user_tag(self, setup_id: str, user_tag: str | None) -> None:
        if user_tag is not None and user_tag not in ("GOOD", "CHOPPY"):
            raise ValueError("user_tag must be GOOD, CHOPPY, or None")

        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE setup_decisions SET user_tag = %s WHERE setup_id = %s",
                    (user_tag, setup_id),
                )
            conn.commit()

        self._with_retry(_op)

    def list_outcomes(self, tracking_mode: str | None = None, entry_level: float | None = None) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if tracking_mode:
            if tracking_mode not in VALID_MODES:
                raise ValueError(f"Invalid tracking_mode: {tracking_mode}")
            clauses.append("o.tracking_mode = %s")
            params.append(tracking_mode)
        if entry_level is not None:
            clauses.append("o.entry_level = %s")
            params.append(entry_level)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT
                o.*,
                s.pair, s.timeframe, s.direction,
                s.entry_075, s.entry_081, s.sl_100, s.tp_000,
                s.fvg_pips, s.range_pips, s.bars_waiting, s.session, s.htf_confluence,
                s.swing_extreme_ts, s.bos_ts, s.decision_state,
                d.rejection_reason, d.ai_theme, d.user_tag
            FROM trade_outcomes o
            JOIN setups s ON s.setup_id = o.setup_id
            LEFT JOIN setup_decisions d ON d.setup_id = o.setup_id
            {where}
            ORDER BY o.updated_at DESC, o.id DESC
        """

        def _op(conn: psycopg.Connection) -> list[dict[str, Any]]:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return [dict(r) for r in cur.fetchall()]

        return self._with_retry(_op)

    def get_pending_trackers(self) -> list[dict[str, Any]]:
        def _op(conn: psycopg.Connection) -> list[dict[str, Any]]:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        o.*,
                        s.pair, s.timeframe, s.direction,
                        s.entry_075, s.entry_081, s.sl_100, s.tp_000,
                        s.swing_extreme_ts, s.bos_ts, s.session_end_utc
                    FROM trade_outcomes o
                    JOIN setups s ON s.setup_id = o.setup_id
                    WHERE o.status IN ('PENDING', 'FILLED')
                    ORDER BY o.id ASC
                    """
                )
                return [dict(r) for r in cur.fetchall()]

        return self._with_retry(_op)

    def save_config(self, config_json: dict[str, Any], note: str = "", activate: bool = True) -> int:
        def _op(conn: psycopg.Connection) -> int:
            with conn.cursor() as cur:
                if activate:
                    cur.execute("UPDATE strategy_configs SET is_active = FALSE WHERE is_active = TRUE")
                cur.execute(
                    """
                    INSERT INTO strategy_configs (config_json, note, is_active)
                    VALUES (%s::jsonb, %s, %s)
                    RETURNING version
                    """,
                    (json.dumps(config_json), note, activate),
                )
                row = cur.fetchone()
            conn.commit()
            return int(row["version"])

        return self._with_retry(_op)

    def list_configs(self) -> list[dict[str, Any]]:
        def _op(conn: psycopg.Connection) -> list[dict[str, Any]]:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM strategy_configs ORDER BY version DESC")
                return [dict(r) for r in cur.fetchall()]

        return self._with_retry(_op)

    def save_proposal(
        self,
        current_config: dict[str, Any],
        proposed_config: dict[str, Any],
        metrics_json: dict[str, Any],
        ai_summary: str,
    ) -> int:
        def _op(conn: psycopg.Connection) -> int:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO strategy_proposals (current_config, proposed_config, metrics_json, ai_summary)
                    VALUES (%s::jsonb, %s::jsonb, %s::jsonb, %s)
                    RETURNING id
                    """,
                    (json.dumps(current_config), json.dumps(proposed_config), json.dumps(metrics_json), ai_summary),
                )
                row = cur.fetchone()
            conn.commit()
            return int(row["id"])

        return self._with_retry(_op)

    def list_proposals(self) -> list[dict[str, Any]]:
        def _op(conn: psycopg.Connection) -> list[dict[str, Any]]:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM strategy_proposals ORDER BY id DESC")
                return [dict(r) for r in cur.fetchall()]

        return self._with_retry(_op)

    def decide_proposal(self, proposal_id: int, status: str) -> None:
        if status not in ("APPROVED", "REJECTED", "COLLECT_MORE_DATA"):
            raise ValueError(f"Invalid proposal status: {status}")

        def _op(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE strategy_proposals SET status = %s, decided_at = NOW() WHERE id = %s",
                    (status, proposal_id),
                )
            conn.commit()

        self._with_retry(_op)
