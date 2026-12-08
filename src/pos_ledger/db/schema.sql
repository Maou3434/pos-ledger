CREATE TABLE IF NOT EXISTS events (
    ingest_seq BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    store_id TEXT NOT NULL,
    terminal_id TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    business_day DATE NOT NULL,
    payload JSONB NOT NULL,
    payload_hash TEXT NOT NULL,
    schema_version INT NOT NULL DEFAULT 1 CHECK (schema_version >= 1),
    batch_id UUID,
    terminal_seq BIGINT CHECK (terminal_seq IS NULL OR terminal_seq >= 0),
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_events_store_day
    ON events (store_id, business_day, ingest_seq);

CREATE TABLE IF NOT EXISTS store_daily_totals (
    store_id TEXT NOT NULL,
    business_day DATE NOT NULL,
    gross_sales_minor BIGINT NOT NULL DEFAULT 0,
    returns_minor BIGINT NOT NULL DEFAULT 0,
    voids_minor BIGINT NOT NULL DEFAULT 0,
    adjustments_minor BIGINT NOT NULL DEFAULT 0,
    net_total_minor BIGINT NOT NULL DEFAULT 0,
    is_closed BOOLEAN NOT NULL DEFAULT FALSE,
    closed_at_seq BIGINT,
    PRIMARY KEY (store_id, business_day),
    CHECK (gross_sales_minor >= 0 AND returns_minor >= 0 AND voids_minor >= 0)
);

CREATE TABLE IF NOT EXISTS day_adjustments (
    adjustment_id BIGSERIAL PRIMARY KEY,
    store_id TEXT NOT NULL,
    effective_business_day DATE NOT NULL,
    original_business_day DATE NOT NULL,
    source_event_id UUID NOT NULL UNIQUE,
    delta_minor BIGINT NOT NULL,
    CHECK (delta_minor <> 0)
);

CREATE INDEX IF NOT EXISTS idx_day_adjustments_store_eff
    ON day_adjustments (store_id, effective_business_day);

CREATE TABLE IF NOT EXISTS sales_index (
    sale_id UUID PRIMARY KEY,
    store_id TEXT NOT NULL,
    business_day DATE NOT NULL,
    amount_minor BIGINT,
    is_seen BOOLEAN NOT NULL DEFAULT FALSE,
    is_voided BOOLEAN NOT NULL DEFAULT FALSE,
    returned_minor BIGINT NOT NULL DEFAULT 0,
    CHECK (
        (amount_minor IS NULL OR amount_minor > 0)
        AND returned_minor >= 0
        AND (amount_minor IS NULL OR returned_minor <= amount_minor)
    )
);

CREATE TABLE IF NOT EXISTS parked_returns (
    return_id UUID PRIMARY KEY,
    sale_id UUID NOT NULL,
    store_id TEXT NOT NULL,
    business_day DATE NOT NULL,
    amount_minor BIGINT NOT NULL,
    resolved BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (amount_minor > 0)
);

CREATE INDEX IF NOT EXISTS idx_parked_returns_unresolved
    ON parked_returns (sale_id)
    WHERE NOT resolved;

CREATE TABLE IF NOT EXISTS gift_cards (
    card_id TEXT PRIMARY KEY,
    balance_minor BIGINT NOT NULL,
    leased_total_minor BIGINT NOT NULL DEFAULT 0,
    max_offline_overspend_minor BIGINT NOT NULL,
    per_store_offline_cap_minor BIGINT NOT NULL,
    flagged_overspend BOOLEAN NOT NULL DEFAULT FALSE,
    overspend_minor BIGINT NOT NULL DEFAULT 0,
    fallback_epoch INT NOT NULL DEFAULT 0,
    CHECK (
        leased_total_minor >= 0
        AND max_offline_overspend_minor >= 0
        AND per_store_offline_cap_minor >= 0
        AND overspend_minor >= 0
        AND fallback_epoch >= 0
    )
);

CREATE TABLE IF NOT EXISTS gift_card_leases (
    card_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    leased_minor BIGINT NOT NULL,
    spent_minor BIGINT NOT NULL DEFAULT 0,
    lease_id UUID NOT NULL,
    lease_epoch INT NOT NULL DEFAULT 1,
    PRIMARY KEY (card_id, store_id),
    CHECK (
        leased_minor > 0
        AND spent_minor >= 0
        AND spent_minor <= leased_minor
        AND lease_epoch >= 1
    )
);

CREATE TABLE IF NOT EXISTS gift_card_offline_usage (
    card_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    fallback_epoch INT NOT NULL,
    spent_minor BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (card_id, store_id, fallback_epoch),
    CHECK (fallback_epoch >= 0 AND spent_minor >= 0)
);

CREATE TABLE IF NOT EXISTS gift_card_overspends (
    overspend_id BIGSERIAL PRIMARY KEY,
    card_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    event_id UUID NOT NULL UNIQUE,
    overspend_minor BIGINT NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL,
    CHECK (overspend_minor > 0)
);

CREATE TABLE IF NOT EXISTS loyalty_accounts (
    account_id TEXT PRIMARY KEY,
    earned_total BIGINT NOT NULL DEFAULT 0,
    burned_total BIGINT NOT NULL DEFAULT 0,
    balance BIGINT NOT NULL DEFAULT 0,
    burn_frozen BOOLEAN NOT NULL DEFAULT FALSE,
    fraud_flagged BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (
        earned_total >= 0
        AND burned_total >= 0
        AND balance = earned_total - burned_total
    )
);

CREATE TABLE IF NOT EXISTS loyalty_negative_events (
    neg_id BIGSERIAL PRIMARY KEY,
    account_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    event_id UUID NOT NULL UNIQUE,
    resulting_balance BIGINT NOT NULL,
    fraud_flagged BOOLEAN NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    CHECK (resulting_balance < 0)
);

CREATE TABLE IF NOT EXISTS quarantined_events (
    quarantine_id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    store_id TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    detail TEXT NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    detected_at TIMESTAMPTZ NOT NULL,
    resolved BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_quarantined_events_store_resolved
    ON quarantined_events (store_id, resolved, detected_at);

CREATE TABLE IF NOT EXISTS scheduler_checkpoints (
    job_name TEXT PRIMARY KEY,
    last_closed_day DATE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS projection_snapshots (
    snapshot_seq BIGINT PRIMARY KEY,
    schema_version INT NOT NULL,
    totals_sha256 TEXT NOT NULL,
    state_blob BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
