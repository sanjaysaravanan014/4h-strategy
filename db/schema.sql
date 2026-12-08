-- Supabase PostgreSQL Schema for Human-in-the-Loop Forex Intelligence System
-- Preserves all historical setups, manual rejection explanations, audit logs,
-- strictly separated ACTUAL vs HYPOTHETICAL outcomes, and strategy config history.

CREATE TABLE IF NOT EXISTS setups (
    setup_id TEXT PRIMARY KEY,
    pair TEXT NOT NULL,
    timeframe TEXT NOT NULL CHECK (timeframe IN ('4h', '1h', '30m')),
    direction TEXT NOT NULL CHECK (direction IN ('Long', 'Short')),
    lq_grab_level DOUBLE PRECISION NOT NULL,
    lq_grab_ts BIGINT NOT NULL,
    swing_extreme_ts BIGINT NOT NULL,
    bos_level DOUBLE PRECISION NOT NULL,
    bos_ts BIGINT NOT NULL,
    entry_075 DOUBLE PRECISION NOT NULL,
    entry_081 DOUBLE PRECISION NOT NULL,
    sl_100 DOUBLE PRECISION NOT NULL,
    tp_000 DOUBLE PRECISION NOT NULL,
    fvg_zone TEXT NOT NULL,
    fvg_pips DOUBLE PRECISION NOT NULL,
    range_pips DOUBLE PRECISION NOT NULL,
    bars_waiting INTEGER NOT NULL,
    session TEXT NOT NULL,
    session_end_utc TIMESTAMPTZ NOT NULL,
    htf_confluence TEXT NOT NULL DEFAULT 'Unknown',
    tv_url TEXT NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    decision_state TEXT NOT NULL DEFAULT 'UNREVIEWED'
        CHECK (decision_state IN ('UNREVIEWED', 'ACCEPTED', 'REJECTED')),
    last_checked_candle_ts BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_setups_state_tf ON setups (decision_state, timeframe, detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_setups_pair_session ON setups (pair, session_end_utc DESC);

CREATE TABLE IF NOT EXISTS setup_decisions (
    setup_id TEXT PRIMARY KEY REFERENCES setups(setup_id) ON DELETE RESTRICT,
    decision TEXT NOT NULL CHECK (decision IN ('ACCEPTED', 'REJECTED')),
    decided_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    rejection_reason TEXT,
    additional_note TEXT,
    ai_theme TEXT,
    ai_theme_corrected BOOLEAN NOT NULL DEFAULT FALSE,
    user_tag TEXT CHECK (user_tag IS NULL OR user_tag IN ('GOOD', 'CHOPPY')),
    CONSTRAINT chk_manual_rejection_reason CHECK (
        decision <> 'REJECTED'
        OR (rejection_reason IS NOT NULL AND length(btrim(rejection_reason)) > 0)
    )
);

CREATE TABLE IF NOT EXISTS decision_audit_log (
    id BIGSERIAL PRIMARY KEY,
    setup_id TEXT NOT NULL REFERENCES setups(setup_id) ON DELETE RESTRICT,
    previous_reason TEXT,
    new_reason TEXT NOT NULL,
    previous_note TEXT,
    new_note TEXT,
    edited_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_setup ON decision_audit_log (setup_id, edited_at DESC);

CREATE TABLE IF NOT EXISTS trade_outcomes (
    id BIGSERIAL PRIMARY KEY,
    setup_id TEXT NOT NULL REFERENCES setups(setup_id) ON DELETE RESTRICT,
    tracking_mode TEXT NOT NULL CHECK (tracking_mode IN ('ACTUAL', 'HYPOTHETICAL')),
    entry_level DOUBLE PRECISION NOT NULL CHECK (entry_level IN (0.75, 0.81)),
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'FILLED', 'WIN', 'LOSS', 'MISSED', 'EXPIRED', 'AMBIGUOUS', 'CANCELLED')),
    filled_at TIMESTAMPTZ,
    closed_at TIMESTAMPTZ,
    r_multiple DOUBLE PRECISION,
    last_processed_candle_ts BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_outcome_mode_entry UNIQUE (setup_id, tracking_mode, entry_level)
);

CREATE INDEX IF NOT EXISTS idx_outcomes_status ON trade_outcomes (tracking_mode, status);

CREATE TABLE IF NOT EXISTS strategy_configs (
    version SERIAL PRIMARY KEY,
    config_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    note TEXT NOT NULL DEFAULT '',
    is_active BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS strategy_proposals (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    current_config JSONB NOT NULL,
    proposed_config JSONB NOT NULL,
    metrics_json JSONB NOT NULL,
    ai_summary TEXT,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'APPROVED', 'REJECTED', 'COLLECT_MORE_DATA')),
    decided_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS backup_logs (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    destination TEXT NOT NULL,
    format TEXT NOT NULL,
    row_counts JSONB NOT NULL,
    checksum TEXT NOT NULL,
    verified BOOLEAN NOT NULL DEFAULT FALSE
);
