-- =============================================================================
-- ZeroGEX Schema (Idempotent, minimal production footprint)
-- =============================================================================

-- Required symbol registry used by FK relationships.
CREATE TABLE IF NOT EXISTS symbols (
    symbol VARCHAR(10) PRIMARY KEY,
    name VARCHAR(100),
    asset_type VARCHAR(20) CHECK (asset_type IN ('EQUITY', 'INDEX', 'ETF')),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_symbols_active ON symbols(is_active) WHERE is_active = TRUE;

-- =============================================================================
-- REQUIRED CORE TABLES (kept as-is)
-- =============================================================================

CREATE TABLE IF NOT EXISTS underlying_quotes (
    symbol VARCHAR(10) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    open NUMERIC(12, 4) NOT NULL,
    high NUMERIC(12, 4) NOT NULL,
    low NUMERIC(12, 4) NOT NULL,
    close NUMERIC(12, 4) NOT NULL,
    up_volume BIGINT DEFAULT 0,
    down_volume BIGINT DEFAULT 0,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, timestamp)
);

CREATE INDEX IF NOT EXISTS idx_underlying_quotes_timestamp ON underlying_quotes(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_underlying_quotes_symbol_timestamp
    ON underlying_quotes(symbol, timestamp DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_uq_symbol') THEN
        ALTER TABLE underlying_quotes
        ADD CONSTRAINT fk_uq_symbol
        FOREIGN KEY (symbol) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'check_positive_prices') THEN
        ALTER TABLE underlying_quotes
        ADD CONSTRAINT check_positive_prices
        CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'check_high_low') THEN
        ALTER TABLE underlying_quotes
        ADD CONSTRAINT check_high_low
        CHECK (high >= low);
    END IF;
END $$;

-- Total volume traded during the bar, independent of the tick-test split.
--
-- up_volume/down_volume are a CLASSIFICATION (see the note on
-- underlying_buying_pressure below), and until now their sum was also the
-- only record of how much traded at all.  That conflated two different
-- facts, and the cost showed up at the vendor migration: ThetaData cannot
-- report a signed split, so every volume-derived view -- VWAP, opening
-- range, volume spikes -- would have gone dark along with the
-- classification, for want of a number the feed does supply.
--
-- NULL, not 0, and no DEFAULT: an absent volume is unknown, a zero volume
-- is a bar in which nothing traded, and the views distinguish them.  Rows
-- written before this column existed carry NULL and are read through
-- COALESCE(volume, up_volume + down_volume), so history keeps working.
ALTER TABLE underlying_quotes ADD COLUMN IF NOT EXISTS volume BIGINT;

-- =============================================================================
-- session_levels — captured pre-market + previous-session high/low
-- =============================================================================
-- One row per (symbol, ET trading date), written by the
-- ``src.jobs.session_levels`` capture job (systemd timer: every 5 min
-- through the 04:00-09:30 ET pre-market window plus a 10:00 ET finalize
-- pass).  Only non-index symbols (ETFs/equities such as SPY, QQQ) get
-- rows — cash indexes (SPX, NDX, …) have no pre-market print, so the
-- job skips them and ``/api/market/session-levels`` reports
-- ``is_index: true`` with null levels instead.
--
--   premarket_high/low     — high/low of the 04:00-09:30 ET pre-market
--                            session of ``trading_date``.  Updated live
--                            on each timer tick while the pre-market is
--                            in progress; final after the 09:30 open.
--   prev_session_high/low  — high/low of the previous trading day's
--                            regular session (09:30-16:00 ET; 09:30-13:00
--                            on NYSE half-days), including the closing
--                            auction print (the 16:00 bar's open — same
--                            asset-aware close rule get_session_closes
--                            applies for non-INDEX symbols).
--   *_source               — provenance: 'tradestation' (bars API),
--                            'underlying_quotes' (1-min bar aggregate),
--                            or 'tradestation+underlying_quotes' (union).
CREATE TABLE IF NOT EXISTS session_levels (
    symbol VARCHAR(10) NOT NULL,
    trading_date DATE NOT NULL,
    premarket_high NUMERIC(12, 4),
    premarket_low NUMERIC(12, 4),
    premarket_source VARCHAR(40),
    prev_session_date DATE,
    prev_session_high NUMERIC(12, 4),
    prev_session_low NUMERIC(12, 4),
    prev_session_source VARCHAR(40),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, trading_date),
    CHECK (premarket_high IS NULL OR premarket_low IS NULL OR premarket_high >= premarket_low),
    CHECK (prev_session_high IS NULL OR prev_session_low IS NULL OR prev_session_high >= prev_session_low)
);

CREATE INDEX IF NOT EXISTS idx_session_levels_symbol_date_desc
    ON session_levels(symbol, trading_date DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_session_levels_symbol') THEN
        ALTER TABLE session_levels
        ADD CONSTRAINT fk_session_levels_symbol
        FOREIGN KEY (symbol) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS option_chains (
    option_symbol VARCHAR(50) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    underlying VARCHAR(10) NOT NULL,
    strike NUMERIC(12, 4) NOT NULL,
    expiration DATE NOT NULL,
    option_type CHAR(1) NOT NULL,
    last NUMERIC(12, 4),
    bid NUMERIC(12, 4),
    ask NUMERIC(12, 4),
    mid NUMERIC(12, 4),
    volume BIGINT DEFAULT 0,
    open_interest BIGINT DEFAULT 0,
    ask_volume BIGINT DEFAULT 0,
    mid_volume BIGINT DEFAULT 0,
    bid_volume BIGINT DEFAULT 0,
    implied_volatility NUMERIC(8, 6),
    delta NUMERIC(8, 6),
    gamma NUMERIC(10, 8),
    theta NUMERIC(10, 6),
    vega NUMERIC(10, 6),
    charm NUMERIC(16, 8),
    vanna NUMERIC(16, 8),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (option_symbol, timestamp)
);

-- Backfill columns for option_chains tables that pre-date them.  Fresh
-- installs already get all columns from the CREATE TABLE above; this
-- block only runs ALTER on existing deployments.  ``ADD COLUMN IF NOT
-- EXISTS`` (PostgreSQL >= 9.6) collapses the previous nine separate
-- ``IF NOT EXISTS (SELECT ... information_schema.columns ...)`` DO
-- blocks into a single statement per column.
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS mid NUMERIC(12, 4);
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS ask_volume BIGINT DEFAULT 0;
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS mid_volume BIGINT DEFAULT 0;
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS bid_volume BIGINT DEFAULT 0;
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS implied_volatility NUMERIC(8, 6);
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS delta NUMERIC(8, 6);
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS gamma NUMERIC(10, 8);
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS theta NUMERIC(10, 6);
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS vega NUMERIC(10, 6);
-- Second-order dealer-hedging greeks (Phase 2/deferral). Wide NUMERIC so a
-- near-expiry charm spike cannot overflow the ingestion write.
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS charm NUMERIC(16, 8);
ALTER TABLE option_chains ADD COLUMN IF NOT EXISTS vanna NUMERIC(16, 8);

-- Column semantics (COMMENT ON is idempotent; safe to re-run).
-- ``volume`` and the three Lee-Ready classified flow columns share the
-- SAME contract: vendor SESSION-CUMULATIVE, resets to 0 at the cash
-- open, monotonic intraday.  Period (per-bucket) values for any of
-- them are derived via ``LAG()`` deltas inside the same ET session —
-- the canonical materialization lives in ``flow_contract_facts``.
-- Per-row invariant: ``ask_volume + mid_volume + bid_volume == volume``
-- modulo the opening-auction carve-out (09:30 ET bucket routes all
-- volume to ``mid_volume`` because the auction cross price is not
-- comparable to NBBO).  The ingestion writer maintains these as
-- session-cumulative running totals in a per-contract in-memory
-- accumulator and the upsert uses ``GREATEST`` on every monotonic
-- column for idempotent replace semantics.
COMMENT ON COLUMN option_chains.volume IS
    'Session-cumulative raw contract volume (resets at cash open, monotonic intraday). NOT per-minute. Use flow_contract_facts for period volume.';
COMMENT ON COLUMN option_chains.ask_volume IS
    'Session-cumulative Lee-Ready ask-side (buyer-initiated) classified volume. Resets at cash open, monotonic intraday. Per-bucket flow = LAG delta within the ET session.';
COMMENT ON COLUMN option_chains.mid_volume IS
    'Session-cumulative mid/indeterminate classified volume. Includes the opening-auction bucket in full. Resets at cash open, monotonic intraday.';
COMMENT ON COLUMN option_chains.bid_volume IS
    'Session-cumulative Lee-Ready bid-side (seller-initiated) classified volume. Resets at cash open, monotonic intraday. Per-bucket flow = LAG delta within the ET session.';

CREATE INDEX IF NOT EXISTS idx_option_chains_timestamp ON option_chains(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_option_chains_underlying ON option_chains(underlying);
CREATE INDEX IF NOT EXISTS idx_option_chains_expiration ON option_chains(expiration);
CREATE INDEX IF NOT EXISTS idx_option_chains_underlying_timestamp ON option_chains(underlying, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_option_chains_underlying_ts_gamma
    ON option_chains(underlying, timestamp DESC)
    WHERE gamma IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_option_chains_underlying_exp_strike ON option_chains(underlying, expiration, strike);
CREATE INDEX IF NOT EXISTS idx_option_chains_underlying_time_type_strike
    ON option_chains(underlying, timestamp DESC, option_type, strike);
CREATE INDEX IF NOT EXISTS idx_option_chains_underlying_option_symbol_timestamp
    ON option_chains(underlying, option_symbol, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_option_chains_option_symbol_timestamp
    ON option_chains(option_symbol, timestamp DESC);
-- Covering index for /api/option/quote: lets the planner satisfy
-- "WHERE underlying = $1 [optional filters] ORDER BY timestamp DESC LIMIT 1"
-- as an index-only scan when only `underlying` is supplied (the hot path)
-- and avoids heap fetches for the full SELECT list.
CREATE INDEX IF NOT EXISTS idx_option_chains_underlying_ts_quote_covering
    ON option_chains(underlying, timestamp DESC)
    INCLUDE (bid, ask, volume, open_interest, strike, expiration, option_type);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_oc_underlying') THEN
        ALTER TABLE option_chains
        ADD CONSTRAINT fk_oc_underlying
        FOREIGN KEY (underlying) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'option_type_check') THEN
        ALTER TABLE option_chains
        ADD CONSTRAINT option_type_check
        CHECK (option_type IN ('C', 'P'));
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'check_positive_strike') THEN
        ALTER TABLE option_chains
        ADD CONSTRAINT check_positive_strike
        CHECK (strike > 0);
    END IF;
END $$;

-- =============================================================================
-- option_chains_latest — maintained "latest quote per contract" cache.
--
-- ROLE
-- ----
-- The analytics-engine snapshot read needs the most recent quote per
-- option_symbol for the active universe (~2k contracts per underlying).
-- Computing this against option_chains via
--   SELECT DISTINCT ON (option_symbol) ... ORDER BY option_symbol, ts DESC
-- forces PostgreSQL to scan and sort the entire intraday rolling window
-- (~hundreds of MB for SPX) on every cycle, which blows past the buffer
-- pool on small instances and produces the DataFileRead contention that
-- triggered the 2026-05-26 incident.
--
-- This table holds ONE row per option_symbol, kept current by the
-- ingestion writer's dual-UPSERT (see src/ingestion/main_engine.py:
-- _OPTION_LATEST_UPSERT_SQL).  The analytics snapshot can then read
-- by indexed lookup instead of deduplicating history every cycle.
--
-- CONSISTENCY
-- -----------
--   * Rows are NEVER deleted by the writer.  Stale contracts (expired,
--     delisted) accumulate harmlessly; the analytics consumer filters
--     them out by `timestamp >= NOW() - INTERVAL '...'` and `expiration`
--     bounds in the snapshot WHERE clause.
--   * The ingestion UPSERT gates UPDATEs on
--     `EXCLUDED.timestamp >= option_chains_latest.timestamp` so an
--     out-of-order / retry write CANNOT clobber a newer row.  Same
--     guarantee as the history table's IS-DISTINCT-FROM guard.
--   * Idempotent under re-deploy: re-applying schema.sql is a no-op,
--     and the writer's UPSERT is safe to replay.
--
-- ACTIVATION (operator-facing — see also the commit message)
-- ----------
--   1. Apply schema (this file):  make schema-apply
--   2. Restart ingestion so it begins dual-writing:
--      sudo systemctl restart zerogex-oa-ingestion
--   3. Wait 5-30 minutes during RTH for the cache to populate (every
--      active contract re-quotes within minutes).  Verify:
--        SELECT underlying, COUNT(*), MAX(timestamp) AT TIME ZONE 'US/Eastern'
--        FROM option_chains_latest GROUP BY underlying;
--   4. Cut the analytics read path over by setting in .env:
--        ANALYTICS_USE_LATEST_CACHE=true
--      then restart analytics:
--        sudo systemctl restart zerogex-oa-analytics
--   5. Observe stage timings drop in
--        journalctl -u zerogex-oa-analytics -f
--      (snapshot stage should fall from ~100s to single-digit ms).
--
-- The analytics read path falls back to the historical DISTINCT ON
-- query when the cache returns zero rows, so flipping the flag too
-- early cannot leave the engine empty -- it will just behave like
-- the legacy path until the cache populates.
-- =============================================================================
CREATE TABLE IF NOT EXISTS option_chains_latest (
    option_symbol VARCHAR(50) PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,
    underlying VARCHAR(10) NOT NULL,
    strike NUMERIC(12, 4) NOT NULL,
    expiration DATE NOT NULL,
    option_type CHAR(1) NOT NULL,
    last NUMERIC(12, 4),
    bid NUMERIC(12, 4),
    ask NUMERIC(12, 4),
    mid NUMERIC(12, 4),
    volume BIGINT DEFAULT 0,
    open_interest BIGINT DEFAULT 0,
    ask_volume BIGINT DEFAULT 0,
    mid_volume BIGINT DEFAULT 0,
    bid_volume BIGINT DEFAULT 0,
    implied_volatility NUMERIC(8, 6),
    delta NUMERIC(8, 6),
    gamma NUMERIC(10, 8),
    theta NUMERIC(10, 6),
    vega NUMERIC(10, 6),
    charm NUMERIC(16, 8),
    vanna NUMERIC(16, 8),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Second-order dealer-hedging greeks (Phase 2/deferral) for existing deployments.
ALTER TABLE option_chains_latest ADD COLUMN IF NOT EXISTS charm NUMERIC(16, 8);
ALTER TABLE option_chains_latest ADD COLUMN IF NOT EXISTS vanna NUMERIC(16, 8);

-- Snapshot read path: WHERE underlying = $1 AND timestamp >= $2 AND gamma IS NOT NULL.
-- Partial index excludes contracts whose Greeks haven't been populated
-- yet (NULL gamma rows are unusable by the GEX calculation anyway).
CREATE INDEX IF NOT EXISTS idx_option_chains_latest_underlying_ts_gamma
    ON option_chains_latest (underlying, timestamp DESC)
    WHERE gamma IS NOT NULL;

-- Expiration roll-off filter applied to the snapshot read.
CREATE INDEX IF NOT EXISTS idx_option_chains_latest_underlying_expiration
    ON option_chains_latest (underlying, expiration);

-- Exact-contract lookup used by /api/option/contract to resolve
-- (underlying, strike, expiration, option_type) -> option_symbol.  The
-- previous resolve scanned 14 days of option_chains via
-- (underlying, timestamp DESC) and did a heap fetch per candidate row
-- to re-check strike/expiration/option_type -- for SPX this regularly
-- hit the 30s statement_timeout under load.  The latest cache holds one
-- row per contract, so this index turns the resolve into an O(log n)
-- probe.
CREATE INDEX IF NOT EXISTS idx_option_chains_latest_contract_lookup
    ON option_chains_latest (underlying, expiration, strike, option_type);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'option_chains_latest_option_type_check'
    ) THEN
        ALTER TABLE option_chains_latest
        ADD CONSTRAINT option_chains_latest_option_type_check
        CHECK (option_type IN ('C', 'P'));
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'option_chains_latest_positive_strike_check'
    ) THEN
        ALTER TABLE option_chains_latest
        ADD CONSTRAINT option_chains_latest_positive_strike_check
        CHECK (strike > 0);
    END IF;
END $$;

COMMENT ON TABLE option_chains_latest IS
    'Maintained "latest quote per option_symbol" cache.  One row per contract, kept current by the ingestion writer (dual-UPSERT alongside option_chains).  Read by the analytics snapshot when ANALYTICS_USE_LATEST_CACHE=true to avoid DISTINCT ON over option_chains history.  See schema.sql header for activation steps.';

-- =============================================================================
-- VIX rolling window of 5-minute bars — used by
-- /api/market/volatility?ticker=VIX (level score uses latest close;
-- momentum score needs a multi-bar window).
-- Populated by the ingestion engine's VIX poller.
-- =============================================================================
CREATE TABLE IF NOT EXISTS vix_bars (
    timestamp TIMESTAMPTZ PRIMARY KEY,
    open NUMERIC(10, 4),
    high NUMERIC(10, 4),
    low NUMERIC(10, 4),
    close NUMERIC(10, 4) NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_vix_bars_timestamp ON vix_bars(timestamp DESC);

-- =============================================================================
-- VXN rolling window of 5-minute bars — Nasdaq-100 sibling of vix_bars.
-- Used by /api/market/volatility?ticker=VXN.  Identical shape to vix_bars
-- so the same scoring code consumes either table; populated by the
-- ingestion engine's VXN poller (src/ingestion/vxn_ingester.py).
-- =============================================================================
CREATE TABLE IF NOT EXISTS vxn_bars (
    timestamp TIMESTAMPTZ PRIMARY KEY,
    open NUMERIC(10, 4),
    high NUMERIC(10, 4),
    low NUMERIC(10, 4),
    close NUMERIC(10, 4) NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_vxn_bars_timestamp ON vxn_bars(timestamp DESC);

-- =============================================================================
-- futures_quotes — rolling window of 1-minute CME equity-index futures bars.
-- =============================================================================
-- DISPLAY-ONLY substitute for a cash index outside the regular cash
-- session.  During the overnight futures window (18:00 ET -> next 09:30 ET)
-- the futures ingester (src/ingestion/futures_underlying_ingester.py)
-- streams the mapped continuous future (SPX->@ES, NDX->@NQ, ...) into this
-- table, and /api/market/quote + /api/market/historical read from here
-- (under the INDEX label) when should_display_future() is true.
--
-- This table NEVER feeds GEX / greeks / signals / settlement — those key
-- on underlying_quotes.symbol (the cash index).  Rows are pruned to a
-- rolling retention window (default 7 days), so this is not a durable
-- store; it exists purely to back the live/near-live display swap.
--
--   index_symbol   — the cash index the future stands in for (SPX, NDX, …);
--                    the key the API reads by.
--   future_symbol  — the TradeStation continuous-contract symbol actually
--                    streamed (@ES, @NQ, …); surfaced to the UI as the
--                    "showing futures: ES" badge (data_symbol).
CREATE TABLE IF NOT EXISTS futures_quotes (
    index_symbol VARCHAR(10) NOT NULL,
    future_symbol VARCHAR(16) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    open NUMERIC(12, 4) NOT NULL,
    high NUMERIC(12, 4) NOT NULL,
    low NUMERIC(12, 4) NOT NULL,
    close NUMERIC(12, 4) NOT NULL,
    up_volume BIGINT DEFAULT 0,
    down_volume BIGINT DEFAULT 0,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (index_symbol, timestamp),
    CONSTRAINT check_fq_positive_prices CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0),
    CONSTRAINT check_fq_high_low CHECK (high >= low)
);

CREATE INDEX IF NOT EXISTS idx_futures_quotes_timestamp ON futures_quotes(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_futures_quotes_index_symbol_timestamp
    ON futures_quotes(index_symbol, timestamp DESC);

-- =============================================================================
-- TradeStation API call counts per 5-minute UTC window.
-- Each ingestion process upserts its window count at window rollover; the
-- ON CONFLICT clause sums counts across processes that share the same window.
-- =============================================================================
CREATE TABLE IF NOT EXISTS tradestation_api_calls (
    window_start TIMESTAMPTZ PRIMARY KEY,
    call_count BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tradestation_api_calls_window_start
    ON tradestation_api_calls(window_start DESC);

CREATE TABLE IF NOT EXISTS gex_summary (
    underlying VARCHAR(10) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    max_gamma_strike NUMERIC(12, 4),
    max_gamma_value DOUBLE PRECISION,
    gamma_flip_point DOUBLE PRECISION,
    -- Raw nearest zero-crossing on the UN-DTE-weighted dealer gamma
    -- profile -- the "nearest crossing to spot" convention competitor
    -- dashboards publish.  gamma_flip_point applies a horizon-occupancy
    -- ramp (down-weighting near-dated 0DTE walls); this raw value drops
    -- that ramp, so near-dated walls can pull the crossing toward spot and
    -- it can sit much closer to spot than the structural flip.  SECONDARY
    -- reference only -- no structural-significance gate, so it can land on
    -- a near-spot noise crossing.  NULL when the profile is one-signed (no
    -- crossing) or degraded.
    gamma_flip_raw DOUBLE PRECISION,
    put_call_ratio DOUBLE PRECISION,
    max_pain DOUBLE PRECISION,
    total_call_volume BIGINT DEFAULT 0,
    total_put_volume BIGINT DEFAULT 0,
    total_call_oi BIGINT DEFAULT 0,
    total_put_oi BIGINT DEFAULT 0,
    total_net_gex DOUBLE PRECISION,
    -- Cumulative dealer net GEX sampled at the current spot (the value of
    -- the same low→high cumulative curve whose zero crossing is
    -- gamma_flip_point).  This is the regime-correct "dealer gamma here"
    -- figure; total_net_gex is the curve's endpoint (whole chain) and can
    -- carry the opposite sign when far-OTM strikes dominate the tail.
    net_gex_at_spot DOUBLE PRECISION,
    flip_distance DOUBLE PRECISION,
    local_gex DOUBLE PRECISION,
    convexity_risk DOUBLE PRECISION,
    -- Canonical Call/Put Wall strikes (industry-standard: maximum dollar
    -- gamma exposure on each side of spot, with nearest-to-spot tiebreaker).
    -- Computed by the Analytics Engine and consumed by all downstream
    -- endpoints / signals as the single source of record.  See
    -- src/analytics/walls.py.
    call_wall NUMERIC(12, 4),
    put_wall  NUMERIC(12, 4),
    -- Dollar-gamma magnitude at each wall strike (γ_aggregate × 100 × S² ×
    -- 0.01), the same scale as the strike-profile ``abs_dollar_gex``.
    -- Persisted so TradeWorkz can size positions by how large a wall is
    -- relative to its own history.  See src/analytics/walls.py.
    call_wall_strength DOUBLE PRECISION,
    put_wall_strength  DOUBLE PRECISION,
    -- Pin Strike: the reachable 0DTE strike with the strongest modeled
    -- POSITIVE (restoring) dealer gamma into expiration -- distinct from the
    -- walls/flip/max-pain/king-node above (it simulates spot AT each candidate
    -- strike, keeps only locally-concentrated positive gamma, and weights by
    -- reachability).  See src/analytics/pin_strike.py.  All four are NULL when
    -- no meaningful pin exists; pin_strike_reason then carries a REASON_* code
    -- (NO_0DTE_EXPIRATION / NO_POSITIVE_RESTORING_GAMMA / INSUFFICIENT_* /
    -- EXPIRED / PIN_SCORE_TOO_WEAK) and is NULL when a pin is present.
    -- pin_score is the raw maximum pin score (restoring_gex x reachability);
    -- pin_confidence is its dominance over all viable pins (0..1).
    pin_strike NUMERIC(12, 4),
    pin_score DOUBLE PRECISION,
    pin_confidence DOUBLE PRECISION,
    pin_strike_reason TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp)
);

CREATE INDEX IF NOT EXISTS idx_gex_summary_timestamp ON gex_summary(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_gex_summary_underlying ON gex_summary(underlying);
CREATE INDEX IF NOT EXISTS idx_gex_summary_underlying_timestamp ON gex_summary(underlying, timestamp DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_gex_summary_underlying') THEN
        ALTER TABLE gex_summary
        ADD CONSTRAINT fk_gex_summary_underlying
        FOREIGN KEY (underlying) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- Backfill columns for gex_summary tables that pre-date them.  The
-- canonical schema is the CREATE TABLE above; these statements only
-- run ALTER on existing deployments.  ``call_wall`` / ``put_wall`` are
-- populated by the Analytics Engine on each cycle (see
-- src/analytics/walls.py).  ``max_pain_by_expiration`` carries the
-- per-expiration breakdown that pairs with the scalar ``max_pain``
-- column (front-month value); see
-- src/analytics/main_engine.py:_calculate_max_pain.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS flip_distance DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS local_gex DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS convexity_risk DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS call_wall NUMERIC(12, 4);
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS put_wall NUMERIC(12, 4);
-- Dollar-gamma magnitude at each wall (see CREATE TABLE above / walls.py).
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS call_wall_strength DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS put_wall_strength DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS max_pain_by_expiration JSONB;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS net_gex_at_spot DOUBLE PRECISION;
-- Ladder rung (fraction of spot) the resolver used to land the
-- gamma_flip_point.  GAMMA_PROFILE_SPAN_LADDER[0] = default scan;
-- anything larger means the default rung had no qualifying interior
-- crossing and the ladder fell through to an expansion rung.  Surfaced
-- so the frontend can visually distinguish a default-rung flip (the
-- live regime level) from an expansion-rung flip (marginal — passed a
-- looser bar; treat with caution).  NULL pre-rollout / on unresolved
-- cycles.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS gamma_flip_span_used DOUBLE PRECISION;

-- Raw nearest zero-crossing on the un-DTE-weighted dealer gamma profile.
-- Secondary reference next to the structural gamma_flip_point; matches the
-- "nearest crossing" convention some competitor dashboards publish (the
-- horizon-occupancy ramp is dropped so near-dated walls can pull it toward
-- spot).  See src/analytics/main_engine.py::_calculate_gex_summary.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS gamma_flip_raw DOUBLE PRECISION;

-- Pin Strike: reachable 0DTE strike with the strongest modeled positive
-- (restoring) dealer gamma into expiration (see src/analytics/pin_strike.py
-- and the CREATE TABLE above).  All NULL when no meaningful pin exists;
-- pin_strike_reason then carries a REASON_* code and is NULL when a pin is
-- present.  Additive — existing rows backfill to NULL, existing consumers
-- ignore the new columns.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS pin_strike NUMERIC(12, 4);
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS pin_score DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS pin_confidence DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS pin_strike_reason TEXT;
-- When the analytics engine last wrote this row (server clock). ``timestamp``
-- is the chain bucket the snapshot was computed FROM, i.e. what the data are
-- as of; this is when the numbers were PRODUCED. The two differ by the cycle's
-- phase within the minute plus its own duration (26-59s measured in
-- production), and a sub-minute cadence rewrites the same minute row, so this
-- is also the only column that says a rewrite happened. NULL on rows that
-- predate the column. Not bumped by the no-op upsert guard: a recompute that
-- changed nothing leaves the row, and this, alone.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS computed_at TIMESTAMPTZ;
-- What the numbers are actually as of: the newest quote write the snapshot
-- read (max option_chains_latest.updated_at for the underlying at the
-- cycle's read). ``timestamp`` is the minute bucket the row is filed under,
-- which overstates a snapshot's age by the cycle's phase in the minute --
-- measured 26-59s in production while the quotes inside were under 5s old.
-- age_seconds and the v2 freshness grade are measured from this. NULL on
-- rows older than the column.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS data_as_of TIMESTAMPTZ;

-- Why a cycle published no gamma flip.  NULL when one WAS published (including
-- a carried-forward value -- a level was served, so there is nothing to
-- explain); a FLIP_REASON_* code from src/analytics/main_engine.py when the
-- resolver declined: NO_PROFILE / ONE_SIDED / EDGE_ONLY /
-- BEYOND_MAX_DISTANCE / BELOW_STRUCTURAL_FLOOR.  Same shape as
-- pin_strike_reason above, for the same reason.
--
-- A NULL gamma_flip_point is the resolver being honest, and three of those
-- codes describe a chain it read correctly and declined to fabricate a level
-- from.  Without this column all of them render as one em dash, which is also
-- what a broken feed renders as -- so an NDX blackout ran from 2026-07 to
-- 2026-09 looking exactly like a quiet session, and the only way to tell the
-- difference afterwards was to replay the stored chains one cycle at a time.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS gamma_flip_reason TEXT;

-- The price the Call/Put Walls were split on (src/analytics/walls.py,
-- step_wall_anchor): a sticky copy of spot that only moves once price closes
-- more than wall_break_buffer away from it, so a strike changes sides when
-- price breaks through it, not while price chops around it.  Price only --
-- the same anchor splits every expiration selection, which is why it is
-- stored once here and read back by the rewind chart and replay for any
-- scope.  wall_break_buffer is the distance in index/share points: the larger
-- of WALL_BREAK_MOVE_FRACTION of the typical 30-minute range and
-- WALL_BREAK_MIN_PCT of spot.  NULL on rows written before the columns
-- existed; readers then split on spot.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS wall_anchor DOUBLE PRECISION;
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS wall_break_buffer DOUBLE PRECISION;
-- The minute whose rows this row's walls were picked from (WallTracker): this
-- row's own timestamp on the minute price broke out or the WALL_REFRESH_MINUTES
-- clock ran out, otherwise the last such minute -- the walls are held, not
-- re-picked, while price lingers.  Price and clock only, so the rewind chart and
-- replay re-pick every expiration selection from the same minute.  NULL on rows
-- written before the column existed; readers then pick from the row's own minute.
ALTER TABLE gex_summary ADD COLUMN IF NOT EXISTS wall_refresh_ts TIMESTAMPTZ;
COMMENT ON COLUMN gex_summary.data_as_of IS
    'Newest option_chains_latest.updated_at the snapshot read; what the row is as of. timestamp is the minute bucket.';

-- Volume column semantics. ``total_call_volume`` and ``total_put_volume``
-- are per-snapshot session-cumulative aggregates summed across every
-- call/put contract in the snapshot universe at this row's timestamp
-- (see ``src/analytics/main_engine.py::_calculate_gex_summary``). Their
-- parent ``option_chains.volume`` column is session-cumulative (resets
-- 09:30 ET), so these aggregates inherit the same reset semantic.
-- NOT per-bucket deltas -- use ``flow_contract_facts`` /
-- ``flow_by_contract`` for windowed flow values.
COMMENT ON COLUMN gex_summary.total_call_volume IS
    'Snapshot session-cumulative call volume aggregated across every call contract in the snapshot universe. = SUM(option_chains.volume) over option_type=''C''. Resets at 09:30 ET with the underlying option_chains.volume. NOT a per-bucket delta.';
COMMENT ON COLUMN gex_summary.total_put_volume IS
    'Snapshot session-cumulative put volume aggregated across every put contract in the snapshot universe. = SUM(option_chains.volume) over option_type=''P''. Resets at 09:30 ET. NOT a per-bucket delta.';

CREATE TABLE IF NOT EXISTS gex_by_strike (
    underlying VARCHAR(10) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    strike NUMERIC(12, 4) NOT NULL,
    expiration DATE NOT NULL,
    total_gamma DOUBLE PRECISION,
    call_gamma DOUBLE PRECISION,
    put_gamma DOUBLE PRECISION,
    net_gex DOUBLE PRECISION,
    call_volume BIGINT DEFAULT 0,
    put_volume BIGINT DEFAULT 0,
    call_oi BIGINT DEFAULT 0,
    put_oi BIGINT DEFAULT 0,
    vanna_exposure DOUBLE PRECISION,
    charm_exposure DOUBLE PRECISION,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp, strike, expiration)
);

CREATE INDEX IF NOT EXISTS idx_gex_by_strike_timestamp ON gex_by_strike(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_gex_by_strike_underlying ON gex_by_strike(underlying);
CREATE INDEX IF NOT EXISTS idx_gex_by_strike_expiration ON gex_by_strike(expiration);
CREATE INDEX IF NOT EXISTS idx_gex_by_strike_underlying_timestamp_strike ON gex_by_strike(underlying, timestamp DESC, strike);
-- Covers /api/gex/strike-profile-timeseries with a single-expiration filter:
-- the endpoint JOINs gex_by_strike at ~window_units rep_ts values, then filters
-- on expiration; without an (underlying, expiration, timestamp) index PG has
-- to fetch every strike at each rep_ts and filter, fetching ~30x more rows
-- than necessary.  The composite leads with expiration so a single
-- expiration's full session window can be range-scanned in one go.
CREATE INDEX IF NOT EXISTS idx_gex_by_strike_underlying_expiration_timestamp
    ON gex_by_strike(underlying, expiration, timestamp DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_gex_strike_underlying') THEN
        ALTER TABLE gex_by_strike
        ADD CONSTRAINT fk_gex_strike_underlying
        FOREIGN KEY (underlying) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- Backfill split-by-type and dealer-sign columns on existing
-- gex_by_strike deployments.  Dealers are net short the book, so
-- dealer_charm_exposure / dealer_vanna_exposure are the negative of
-- the market-aggregate charm_exposure / vanna_exposure columns.
-- Downstream signals that want tradable "dealer hedging flow" should
-- read the dealer_* columns.
ALTER TABLE gex_by_strike ADD COLUMN IF NOT EXISTS call_charm_exposure DOUBLE PRECISION;
ALTER TABLE gex_by_strike ADD COLUMN IF NOT EXISTS put_charm_exposure DOUBLE PRECISION;
ALTER TABLE gex_by_strike ADD COLUMN IF NOT EXISTS call_vanna_exposure DOUBLE PRECISION;
ALTER TABLE gex_by_strike ADD COLUMN IF NOT EXISTS put_vanna_exposure DOUBLE PRECISION;
ALTER TABLE gex_by_strike ADD COLUMN IF NOT EXISTS dealer_charm_exposure DOUBLE PRECISION;
ALTER TABLE gex_by_strike ADD COLUMN IF NOT EXISTS dealer_vanna_exposure DOUBLE PRECISION;
ALTER TABLE gex_by_strike ADD COLUMN IF NOT EXISTS expiration_bucket VARCHAR(16);

-- Vanna/charm exposure unit bases (COMMENT ON is idempotent). Each is
-- the per-unit-perturbation dollar analog of GEX (γ·OI·100·S²·0.01,
-- "$ per 1% spot move"): vanna is "$ delta-hedge notional per 1
-- volatility point" (∂Δ/∂σ·OI·100·S·0.01 — one S only, since the vol
-- bump is an absolute 0.01, not ∝S), charm is "$ delta-hedge notional
-- drift per day" (∂Δ/∂t_perday·OI·100·S). They are DIFFERENT axes
-- (vol vs time) and must NOT be summed as raw dollars — consumers
-- normalize each field independently (see vanna_charm_flow).
COMMENT ON COLUMN gex_by_strike.vanna_exposure IS
    'Market-aggregate vanna: $ dealer delta-hedge notional change per 1 volatility point (vanna*OI*100*S*0.01). Different axis from charm; normalize per-field.';
COMMENT ON COLUMN gex_by_strike.charm_exposure IS
    'Market-aggregate charm: $ dealer delta-hedge notional drift per DAY (charm_per_day*OI*100*S). Different axis from vanna; normalize per-field.';
COMMENT ON COLUMN gex_by_strike.dealer_vanna_exposure IS
    'Dealer-sign vanna ($/vol-point), = -vanna_exposure. + => dealers buy underlying as IV rises.';
COMMENT ON COLUMN gex_by_strike.dealer_charm_exposure IS
    'Dealer-sign charm ($/day), = -charm_exposure. + => dealers buy underlying as time passes.';

-- ``call_volume`` and ``put_volume`` are per-(strike, expiration) sums
-- of the session-cumulative ``option_chains.volume`` taken at this row's
-- snapshot timestamp. They are snapshot aggregates, not per-bucket
-- deltas: between two consecutive rows for the same (strike, expiration)
-- they will be non-decreasing within the same session. See
-- ``src/analytics/main_engine.py::_calculate_gex_by_strike``.
COMMENT ON COLUMN gex_by_strike.call_volume IS
    'Snapshot session-cumulative call volume at this (strike, expiration). = SUM(option_chains.volume) across call contracts at this strike/expiration. Resets at 09:30 ET. NOT a per-bucket delta.';
COMMENT ON COLUMN gex_by_strike.put_volume IS
    'Snapshot session-cumulative put volume at this (strike, expiration). = SUM(option_chains.volume) across put contracts at this strike/expiration. Resets at 09:30 ET. NOT a per-bucket delta.';

-- =============================================================================
-- GEX profile (spot-shift dealer dollar-gamma curve)
-- =============================================================================
-- Stores the spot-shift dealer dollar-gamma curve that
-- `_gamma_exposure_profile` computes per Analytics cycle.  The curve is
-- a list of (hypothetical_price, dealer_dollar_gex) points and is the
-- shared primitive whose zero crossing is `gamma_flip_point` and whose
-- value at spot is `net_gex_at_spot` (both already persisted in
-- gex_summary).  Storing the full curve lets the frontend overlay the
-- GEX-profile line on the per-strike bars without the API recomputing
-- the BS gamma grid on every request.
--
-- The payload is stored as a JSONB array of objects:
--   [{"price": float, "gex": float}, ...]
-- with `price` ascending.  A typical profile has 40-100 points
-- (~3-6 KB per row).
CREATE TABLE IF NOT EXISTS gex_profile (
    underlying VARCHAR(10) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    spot_price NUMERIC(12, 4) NOT NULL,
    span_pct DOUBLE PRECISION,
    profile JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp)
);

CREATE INDEX IF NOT EXISTS idx_gex_profile_underlying_timestamp
    ON gex_profile(underlying, timestamp DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_gex_profile_underlying') THEN
        ALTER TABLE gex_profile
        ADD CONSTRAINT fk_gex_profile_underlying
        FOREIGN KEY (underlying) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- Forced Flow profile (Phase 2). Per-snapshot dealer forced-hedging curve
-- (dollars of stock dealers must trade to end the remaining session at each
-- spot level) plus the three derived levels. Modeled on gex_profile: the curve
-- is a price-ascending JSONB array [{"price": float, "flow": float}, ...] and
-- the row is keyed by (underlying, timestamp) so /forced-flow/* can serve it
-- without recomputing the reprice grid on every request. This is what makes the
-- forced-flow backtest possible. The existing gamma flip stays in gex_summary
-- and is not duplicated here.
CREATE TABLE IF NOT EXISTS forced_flow_profile (
    underlying VARCHAR(10) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    spot_price NUMERIC(12, 4) NOT NULL,
    span_pct DOUBLE PRECISION,
    session_days DOUBLE PRECISION,       -- horizon: calendar days to the cash close
    charm_flip DOUBLE PRECISION,         -- spot where time-decay hedging flips sign
    vanna_flip DOUBLE PRECISION,         -- spot where vol-driven hedging flips sign
    zero_flow_level DOUBLE PRECISION,    -- spot where total forced flow is zero
    close_charm_flow DOUBLE PRECISION,   -- $ dealers must trade by the close if spot holds (Bulletin headline)
    close_charm_flow_smooth DOUBLE PRECISION, -- smooth first-order charm only (drops the same-day expiry resolution)
    profile JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp)
);

-- Added after the table shipped; idempotent for existing deployments.
ALTER TABLE forced_flow_profile ADD COLUMN IF NOT EXISTS close_charm_flow DOUBLE PRECISION;
ALTER TABLE forced_flow_profile ADD COLUMN IF NOT EXISTS close_charm_flow_smooth DOUBLE PRECISION;

CREATE INDEX IF NOT EXISTS idx_forced_flow_profile_underlying_timestamp
    ON forced_flow_profile(underlying, timestamp DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_forced_flow_profile_underlying') THEN
        ALTER TABLE forced_flow_profile
        ADD CONSTRAINT fk_forced_flow_profile_underlying
        FOREIGN KEY (underlying) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- =============================================================================
-- Remove legacy/non-essential objects (safe cleanup during migration)
-- =============================================================================
DROP TABLE IF EXISTS data_quality_log CASCADE;
DROP TABLE IF EXISTS ingestion_metrics CASCADE;
DROP TABLE IF EXISTS data_retention_policy CASCADE;
DROP FUNCTION IF EXISTS cleanup_old_data();

-- =============================================================================
-- Shared utility
-- =============================================================================
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS update_symbols_updated_at ON symbols;
CREATE TRIGGER update_symbols_updated_at
    BEFORE UPDATE ON symbols
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_underlying_quotes_updated_at ON underlying_quotes;
CREATE TRIGGER update_underlying_quotes_updated_at
    BEFORE UPDATE ON underlying_quotes
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_option_chains_updated_at ON option_chains;
CREATE TRIGGER update_option_chains_updated_at
    BEFORE UPDATE ON option_chains
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_vix_bars_updated_at ON vix_bars;
CREATE TRIGGER update_vix_bars_updated_at
    BEFORE UPDATE ON vix_bars
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_futures_quotes_updated_at ON futures_quotes;
CREATE TRIGGER update_futures_quotes_updated_at
    BEFORE UPDATE ON futures_quotes
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_tradestation_api_calls_updated_at ON tradestation_api_calls;
CREATE TRIGGER update_tradestation_api_calls_updated_at
    BEFORE UPDATE ON tradestation_api_calls
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- =============================================================================
-- Base deltas
-- =============================================================================
-- ``option_chains_with_deltas`` is retained as a backward-compat view for
-- ad-hoc queries / dashboards.  ``volume_delta`` here is recomputed on
-- read via LAG() and is not the canonical flow value -- the engine writes
-- the buy/sell-classified flow facts to ``flow_contract_facts`` (defined
-- below).  New queries should read flow numbers from ``flow_contract_facts``
-- and only fall back to this view for raw OI delta or per-row enrichment
-- not stored elsewhere.
DROP VIEW IF EXISTS option_chains_with_deltas CASCADE;
CREATE VIEW option_chains_with_deltas AS
SELECT
    option_symbol,
    timestamp,
    underlying,
    strike,
    expiration,
    option_type,
    last,
    bid,
    ask,
    mid,
    volume,
    open_interest,
    ask_volume,
    mid_volume,
    bid_volume,
    COALESCE(
        GREATEST(
            volume - LAG(volume) OVER (
                PARTITION BY option_symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
                ORDER BY timestamp
            ),
            0
        ),
        0
    ) AS volume_delta,
    COALESCE(open_interest - LAG(open_interest) OVER (
        PARTITION BY option_symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
        ORDER BY timestamp
    ), 0) AS oi_delta,
    implied_volatility,
    delta,
    gamma,
    theta,
    vega,
    charm,
    vanna,
    updated_at
FROM option_chains;

-- =============================================================================
-- Canonical option flow facts + legacy rollup cache tables
-- =============================================================================
CREATE TABLE IF NOT EXISTS flow_contract_facts (
    timestamp TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(10) NOT NULL,
    option_symbol VARCHAR(50) NOT NULL,
    strike NUMERIC(12, 4) NOT NULL,
    expiration DATE NOT NULL,
    option_type CHAR(1) NOT NULL CHECK (option_type IN ('C', 'P')),
    volume_delta BIGINT NOT NULL,
    premium_delta NUMERIC(18, 2) NOT NULL,
    signed_volume BIGINT NOT NULL,
    signed_premium NUMERIC(18, 2) NOT NULL,
    buy_volume BIGINT NOT NULL DEFAULT 0,
    sell_volume BIGINT NOT NULL DEFAULT 0,
    buy_premium NUMERIC(18, 2) NOT NULL DEFAULT 0,
    sell_premium NUMERIC(18, 2) NOT NULL DEFAULT 0,
    implied_volatility NUMERIC(10, 6),
    delta NUMERIC(10, 6),
    underlying_price NUMERIC(12, 4),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (timestamp, symbol, option_symbol)
);

CREATE INDEX IF NOT EXISTS idx_flow_contract_facts_symbol_ts
    ON flow_contract_facts(symbol, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_flow_contract_facts_symbol_ts_strike
    ON flow_contract_facts(symbol, timestamp DESC, strike);
CREATE INDEX IF NOT EXISTS idx_flow_contract_facts_symbol_ts_exp
    ON flow_contract_facts(symbol, timestamp DESC, expiration);
CREATE INDEX IF NOT EXISTS idx_flow_contract_facts_symbol_ts_type
    ON flow_contract_facts(symbol, timestamp DESC, option_type);

-- Column semantics for flow_contract_facts. Every value column is a
-- PER-BUCKET DELTA (computed via LAG of option_chains.{volume,
-- ask_volume, bid_volume} within an ET-calendar-day partition; see
-- ``src/api/database.py::_do_refresh_flow_cache``). Sparse table: rows
-- exist only for buckets where ``volume_delta > 0`` (WHERE filter at
-- the INSERT site). The buy/sell split is EXTRAPOLATED so that
-- ``buy_volume + sell_volume == volume_delta`` (the mid-classified
-- portion from option_chains.mid_volume is redistributed across
-- buy/sell in proportion to ask_vol_delta:bid_vol_delta) --
-- ``buy_volume`` is NOT a direct copy of the option_chains ask_volume
-- delta.
COMMENT ON COLUMN flow_contract_facts.volume_delta IS
    'Per-bucket raw volume delta = option_chains.volume - LAG(option_chains.volume) within ET session, clamped to >= 0. Sparse: row exists only when delta > 0.';
COMMENT ON COLUMN flow_contract_facts.premium_delta IS
    'Per-bucket gross premium dollars = volume_delta * trade_price * 100. Sparse, same rows as volume_delta.';
COMMENT ON COLUMN flow_contract_facts.signed_volume IS
    'Per-bucket directional volume delta = +volume_delta for calls, -volume_delta for puts. Used for cross-type position-imbalance metrics.';
COMMENT ON COLUMN flow_contract_facts.signed_premium IS
    'Per-bucket directional premium dollars = signed_volume * trade_price * 100. Calls positive, puts negative.';
COMMENT ON COLUMN flow_contract_facts.buy_volume IS
    'Per-bucket buy-classified volume delta, EXTRAPOLATED to cover the full volume_delta (the mid-classified portion is redistributed pro-rata across buy/sell based on ask_vol_delta:bid_vol_delta). Invariant: buy_volume + sell_volume == volume_delta (modulo integer rounding). NOT equal to the option_chains ask_volume delta.';
COMMENT ON COLUMN flow_contract_facts.sell_volume IS
    'Per-bucket sell-classified volume delta, mirror of buy_volume (see buy_volume for the extrapolation contract).';
COMMENT ON COLUMN flow_contract_facts.buy_premium IS
    'Per-bucket buy-classified premium dollars = buy_volume * trade_price * 100.';
COMMENT ON COLUMN flow_contract_facts.sell_premium IS
    'Per-bucket sell-classified premium dollars = sell_volume * trade_price * 100.';

-- Unified 5-minute-bucketed flow rollup keyed by (type, strike, expiration).
-- Replaces the legacy flow_by_type / flow_by_strike / flow_by_expiration
-- cache tables, which have been consolidated into a single source of truth.
-- Each row stores DAY-TO-DATE cumulative values for one contract as of the
-- end of its 5-minute bucket. The session is aligned to TradeStation's RTH
-- window (09:30–16:15 ET), so cumulative counters reset at 09:30 ET.
DROP TABLE IF EXISTS flow_by_type CASCADE;
DROP TABLE IF EXISTS flow_by_strike CASCADE;
DROP TABLE IF EXISTS flow_by_expiration CASCADE;

CREATE TABLE IF NOT EXISTS flow_by_contract (
    timestamp TIMESTAMPTZ NOT NULL,
    symbol VARCHAR(10) NOT NULL,
    option_type CHAR(1) NOT NULL CHECK (option_type IN ('C', 'P')),
    strike NUMERIC(12, 4) NOT NULL,
    expiration DATE NOT NULL,
    raw_volume BIGINT NOT NULL DEFAULT 0,
    raw_premium NUMERIC(18, 2) NOT NULL DEFAULT 0,
    net_volume BIGINT NOT NULL DEFAULT 0,
    net_premium NUMERIC(18, 2) NOT NULL DEFAULT 0,
    underlying_price NUMERIC(12, 4),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (timestamp, symbol, option_type, strike, expiration)
);

-- Idempotent migration: add the new cumulative columns and drop legacy
-- bucket-sum columns on existing installations. Safe to run repeatedly.
ALTER TABLE flow_by_contract ADD COLUMN IF NOT EXISTS raw_volume BIGINT NOT NULL DEFAULT 0;
ALTER TABLE flow_by_contract ADD COLUMN IF NOT EXISTS raw_premium NUMERIC(18, 2) NOT NULL DEFAULT 0;
ALTER TABLE flow_by_contract ADD COLUMN IF NOT EXISTS net_volume BIGINT NOT NULL DEFAULT 0;
ALTER TABLE flow_by_contract ADD COLUMN IF NOT EXISTS net_premium NUMERIC(18, 2) NOT NULL DEFAULT 0;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS total_volume;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS total_premium;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS buy_volume;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS sell_volume;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS buy_premium;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS sell_premium;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS avg_iv;
ALTER TABLE flow_by_contract DROP COLUMN IF EXISTS avg_delta;

-- Column semantics for flow_by_contract. Each row is keyed on the
-- 5-minute bucket boundary and stores DAY-TO-DATE CUMULATIVE values per
-- contract through ``bucket_end``: i.e. SUM over flow_contract_facts
-- from 09:30 ET session open through bucket_end. Resets at 09:30 ET.
-- The per-bucket value for any of these can be recovered as a LAG-delta
-- within a (symbol, option_type, strike, expiration) partition ordered
-- by timestamp -- this is what the canonical ``flow_series_5min`` CTE
-- does (see ``src/flow_series_sql.py``).
COMMENT ON COLUMN flow_by_contract.raw_volume IS
    'Day-to-date cumulative raw volume per contract through bucket_end. = SUM(flow_contract_facts.volume_delta) from 09:30 ET session open. Resets at 09:30 ET. Per-bucket delta = LAG within (symbol, option_type, strike, expiration) partition.';
COMMENT ON COLUMN flow_by_contract.raw_premium IS
    'Day-to-date cumulative gross premium dollars per contract through bucket_end. = SUM(flow_contract_facts.premium_delta) from session open. Resets at 09:30 ET.';
COMMENT ON COLUMN flow_by_contract.net_volume IS
    'Day-to-date cumulative SIGNED volume (buys - sells) per contract through bucket_end. = SUM(flow_contract_facts.buy_volume - sell_volume) from session open. Resets at 09:30 ET.';
COMMENT ON COLUMN flow_by_contract.net_premium IS
    'Day-to-date cumulative SIGNED premium dollars (buys - sells) per contract through bucket_end. = SUM(flow_contract_facts.buy_premium - sell_premium) from session open. Resets at 09:30 ET.';

-- =============================================================================
-- flow_smart_money: DECOMMISSIONED (see docs/architecture/volume-tracking-review.md
-- section 4 item 3).  The table was a write-only artifact:
--   * the canonical /api/flow/smart-money endpoint and `make flow-smart-money`
--     CLI both read from flow_contract_facts directly,
--   * the only in-repo reader (a fallback path in unified_signal_engine) was
--     semantically broken (gross filtered notional, not signed net premium)
--     and never observed firing in pg_stat_statements,
--   * a dynamic audit (pg_stat_user_tables + pg_stat_statements) confirmed
--     zero external readers before the drop.
-- CASCADE drops the dependent index, FK constraint, and any legacy views
-- (flow_smart_money_1min / _5min / _15min / _1hr / _1day,
-- option_flow_smart_money) atomically.  Idempotent: subsequent
-- schema-apply runs are no-ops because the table is already absent.
DROP TABLE IF EXISTS flow_smart_money CASCADE;

CREATE INDEX IF NOT EXISTS idx_flow_by_contract_symbol_ts
    ON flow_by_contract(symbol, timestamp DESC);
-- idx_flow_by_contract_symbol_ts_strike intentionally omitted.
-- See `make flow-index-prune`: planner consistently prefers
-- idx_flow_by_contract_symbol_ts_type + heap recheck for strike
-- filters; the strike index was 55 MB (50% of all flow index storage)
-- for 0.001% of total scans. Existing deployments can drop it via
-- `make flow-index-prune CONFIRM=yes`.
CREATE INDEX IF NOT EXISTS idx_flow_by_contract_symbol_ts_exp
    ON flow_by_contract(symbol, timestamp DESC, expiration);
CREATE INDEX IF NOT EXISTS idx_flow_by_contract_symbol_ts_type
    ON flow_by_contract(symbol, timestamp DESC, option_type);
-- Covering index for the /api/flow/series `filtered` CTE: carries the
-- columns that CTE selects so a symbol + timestamp-range scan is
-- index-only and skips the ~3,000-page bitmap-heap-scan on
-- flow_by_contract (see database.py get_flow_series).
--
-- RETAINED post-snapshot. flow_series_5min superseded ONLY the
-- unfiltered read (it bypasses flow_by_contract entirely). Strike/
-- expiration-filtered reads still run the CTE, and the planner's best
-- plan for them is this index-only scan. A 2026-05-16 EXPLAIN (ANALYZE)
-- of the without-index fallbacks (flow_by_contract_pkey,
-- idx_flow_by_contract_symbol_ts{,_exp}) measured ~6x slower
-- strike-filtered and ~26x slower expiration-filtered reads
-- (27 ms -> ~700 ms), so the earlier gated decommission was abandoned
-- and this CREATE restored. The ~200 MB + write-amplification is the
-- deliberate price of keeping filtered reads fast; the
-- `flow-series-drop-covering-index` Makefile target is neutered so it
-- can't be re-dropped on the (disproven) "it's dead" premise.
CREATE INDEX IF NOT EXISTS idx_flow_by_contract_symbol_ts_series_covering
    ON flow_by_contract(symbol, timestamp DESC)
    INCLUDE (option_type, strike, expiration, raw_volume, net_volume, net_premium);

-- Pre-aggregated /api/flow/series snapshot. One row per (symbol,
-- bar_start) 5-minute bucket holding exactly what the get_flow_series
-- outer SELECT produces. The Analytics Engine UPSERTs the current
-- session's rows every cycle (mirrors how gex_summary is written) and
-- src/tools/flow_series_5min_backfill.py bootstraps history; the
-- unfiltered /api/flow/series read then SELECTs straight from here
-- instead of running the 8-CTE pipeline. Column types match the CTE's
-- emitted types so asyncpg decodes them identically (NUMERIC -> Decimal,
-- BIGINT -> int, float8 -> float). underlying_price mirrors
-- underlying_quotes.close (NUMERIC(12,4)); it is NULL-able because the
-- CTE's carry-forward yields NULL for bars before the first quote of a
-- session. is_synthetic flags carry-forward (no-flow) bars.
CREATE TABLE IF NOT EXISTS flow_series_5min (
    symbol            VARCHAR(10)  NOT NULL,
    bar_start         TIMESTAMPTZ  NOT NULL,
    call_premium_cum  NUMERIC,
    put_premium_cum   NUMERIC,
    call_volume_cum   BIGINT,
    put_volume_cum    BIGINT,
    net_volume_cum    BIGINT,   -- directional: (calls bought-sold) - (puts bought-sold); + = call-led/bullish
    raw_volume_cum    BIGINT,
    call_position_cum BIGINT,
    put_position_cum  BIGINT,
    net_premium_cum   NUMERIC,   -- directional: call_premium_cum - put_premium_cum; + = bullish
    put_call_ratio    DOUBLE PRECISION,
    underlying_price  NUMERIC(12, 4),
    contract_count    INTEGER,
    is_synthetic      BOOLEAN,
    created_at        TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, bar_start)
);
CREATE INDEX IF NOT EXISTS idx_flow_series_5min_symbol_bar
    ON flow_series_5min(symbol, bar_start DESC);

-- Intraday Gamma Regime series -- the Gamma Shift read at every 5-minute bar,
-- materialised so it can share a timeline with the Hedging Flow panel.
--
-- WHY THIS IS A TABLE AND NOT A QUERY. Each bar's reading is a diff of two
-- per-strike chains, and a chain is ~40-60 strikes x ~10-25 expirations. A
-- session computed on read is ~78 bars x up to ~1500 rows, per viewer, per
-- poll -- the same shape that took /api/gex/strike-profile-timeseries down on
-- 2026-08-21 (docs/runbooks/strike_profile_timeseries_stampede.md), where a
-- read too slow for its own guard returned empty, never populated its cache,
-- and every subsequent poll re-entered the identical work. The Analytics
-- Engine writes one row per bar per cycle instead, and the API range-scans
-- ~78 tiny rows.
--
-- Scores are RAW, in dollar-GEX units, exactly as gex_regime_session stores
-- them: z-scoring needs a trailing distribution of stored sessions, which is
-- the API layer's job and must not be frozen into history at write time.
--
-- Two independent lenses per bar (see src/analytics/gamma_regime_series.py):
--   anchored_* -- versus the session's first bar ("changed today")
--   rolling_*  -- versus N bars back      ("changing right now")
-- They do NOT sum. Both are proximity-weighted around the bar's own spot, so
-- the kernel re-centres each bar; summing bar-to-bar diffs would assert a
-- fixed kernel and match neither lens.
CREATE TABLE IF NOT EXISTS gamma_regime_5min (
    symbol                 VARCHAR(10)  NOT NULL,
    bar_start              TIMESTAMPTZ  NOT NULL,
    spot                   DOUBLE PRECISION,
    anchored_lean          DOUBLE PRECISION,
    anchored_stability     DOUBLE PRECISION,
    anchored_net_shift     DOUBLE PRECISION,
    anchored_gross_shift   DOUBLE PRECISION,
    -- NULL for the first rolling_bars of a session: no lookback exists yet.
    -- NULL rather than 0 so a chart cannot draw a measured "no change".
    rolling_lean           DOUBLE PRECISION,
    rolling_stability      DOUBLE PRECISION,
    rolling_net_shift      DOUBLE PRECISION,
    rolling_gross_shift    DOUBLE PRECISION,
    -- Proximity-kernel width actually used, in price units (display + audit).
    sigma_price            DOUBLE PRECISION,
    -- Weighted |dealer gamma| the change happened against: the bootstrap
    -- z-score denominator before any session history exists.
    near_spot_stock        DOUBLE PRECISION,
    strike_count           INTEGER,
    -- Spot-to-flip cushion. Only the RAW flip level is stored; distance,
    -- direction, rate and the secure/thin/crossing label are all derived at
    -- read time from this plus `spot` (see src/analytics/flip_cushion.py).
    -- Deliberate: the thresholds are the part most likely to be retuned, and
    -- deriving them on read means a retune reclassifies history instead of
    -- leaving every stored session labelled by whatever rule was live that
    -- day. NULL is meaningful -- the gamma profile had no zero crossing.
    --
    -- That last sentence is load-bearing, and until 2026-09 it was not quite
    -- true. The level came from whichever gex_summary row landed inside the
    -- bar's own five minutes, so a window that received NO row stored NULL
    -- too, and every consumer read it as "one-signed profile, no boundary".
    -- The writer now carries the last level measured EARLIER IN THE SAME
    -- SESSION across a window with no row, and writes NULL only where a row
    -- exists and reported no crossing (src/analytics/gamma_flip_carry.py).
    -- Whether a bar was measured or carried is NOT stored: gex_summary is
    -- retention-exempt, so the join answers it for as long as the bar exists,
    -- and retroactively -- which is what
    -- src/tools/gamma_flip_carry_healthcheck.py reports.
    gamma_flip             DOUBLE PRECISION,
    -- Typical 30-minute realized move, the yardstick the cushion state is
    -- classified against. Stored per bar rather than recomputed on read so a
    -- historical reading always shows the scale actually in force at the time;
    -- a fraction of spot was the earlier yardstick and adapted to price level
    -- but not to volatility, which made the same label mean different things
    -- on a quiet morning and a fast afternoon.
    typical_move_30m       DOUBLE PRECISION,
    -- Expirations that left the board since the comparison point, reported so
    -- a roll-off is never read as dealers shedding gamma.
    expired_expirations    DATE[],
    rolling_bars           SMALLINT,
    updated_at             TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, bar_start)
);
CREATE INDEX IF NOT EXISTS idx_gamma_regime_5min_symbol_bar
    ON gamma_regime_5min(symbol, bar_start DESC);

ALTER TABLE gamma_regime_5min ADD COLUMN IF NOT EXISTS gamma_flip DOUBLE PRECISION;
ALTER TABLE gamma_regime_5min ADD COLUMN IF NOT EXISTS typical_move_30m DOUBLE PRECISION;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_gamma_regime_5min_symbol') THEN
        ALTER TABLE gamma_regime_5min
        ADD CONSTRAINT fk_gamma_regime_5min_symbol
        FOREIGN KEY (symbol) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- Estimated hedging pressure per 5-minute bar -- the third of the three
-- series behind the Hedging Flow page, and the last one to get a table.
--
-- WHY THIS IS A TABLE, AND WHY THE REASON IS NOT THE USUAL ONE. The other two
-- snapshots on this page exist for cost: gamma_regime_5min because a bar is a
-- diff of two per-strike chains, flow_series_5min because its CTE walks
-- flow_by_contract with LAG-and-recumulate. Neither applies here -- the
-- hedging pipeline reads flow_contract_facts, whose values are already
-- per-bucket deltas, and it is the cheap one.
--
-- It exists for RETENTION. flow_contract_facts is in DB_MAINTAIN_TABLES, so
-- `make db-prune` deletes it at DATA_RETENTION_DAYS (90 by default, 60 on the
-- production deployment). A past session
-- recomputed from it therefore answers for that window and then comes back
-- empty, which on a chart is indistinguishable from a genuinely quiet day --
-- the worst available failure. Storing the finished bars lets a session
-- outlive the trades that produced it, the same move made for gex_summary and
-- underlying_quotes in 2026-08.
--
-- THEREFORE: this table is deliberately absent from DB_MAINTAIN_TABLES. Do
-- NOT add it -- doing so deletes exactly the history the dated permalinks
-- read. It is in DB_VACUUM_EXTRA_TABLES instead, which vacuums without
-- pruning. The cost of keeping it forever is ~78 bars x 2 scopes per symbol
-- per session: smaller than either table already exempted.
--
-- SCOPE. The live CTE accepts arbitrary strike/expiration filters, and a
-- snapshot cannot pre-compute an arbitrary filter -- which is why
-- flow_series_5min supersedes only the unfiltered read. The page offers
-- exactly one filter, though (a 0DTE toggle that resolves to the session's
-- own date), so both members of that closed set are materialised and the
-- toggle picks a scope. A session that was not an expiry has no '0dte' rows
-- at all, which is the same honest answer the live page gives rather than a
-- fabricated flat line. Any other filter still falls through to the CTE and
-- is still bounded by the prune window.
--
-- Column types match the CTE's emitted types so asyncpg decodes a snapshot
-- read and a live read identically (NUMERIC -> Decimal, float8 -> float).
CREATE TABLE IF NOT EXISTS hedging_flow_5min (
    symbol            VARCHAR(10)  NOT NULL,
    -- 'all' | '0dte'. See the SCOPE note above.
    scope             VARCHAR(8)   NOT NULL,
    bar_start         TIMESTAMPTZ  NOT NULL,
    -- USD of stock the delta-flat hedge implies, positive for BUYING. Split
    -- by the option type that PRODUCED the pressure, not by its direction:
    -- customers selling puts push the net positive and land in put_flow_usd.
    call_flow_usd     NUMERIC,
    put_flow_usd      NUMERIC,
    net_flow_usd      NUMERIC,
    cum_call_usd      NUMERIC,
    cum_put_usd       NUMERIC,
    cum_net_usd       NUMERIC,
    -- Share of the bar's traded volume in contract-minutes with ANY
    -- aggressor-classified print: coverage, not the classified share of
    -- prints, and rounding can put it slightly above 1. NULL when the bar
    -- traded nothing. A low ratio means the reading rests on a thin sample;
    -- stored rather than derived so a historical bar keeps the coverage it
    -- actually had.
    classified_ratio  DOUBLE PRECISION,
    -- Mirrors underlying_quotes.close on the 5-minute grid, unfiltered, so
    -- this series and /api/flow/series land on the same price at the same
    -- bar. NULL-able: the carry-forward yields NULL before a session's first
    -- quote.
    underlying_price  NUMERIC(12, 4),
    contract_count    INTEGER,
    -- Carry-forward (no-flow) bar rather than a measured zero.
    is_synthetic      BOOLEAN,
    created_at        TIMESTAMPTZ DEFAULT NOW(),
    updated_at        TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, scope, bar_start)
);
-- A dated read is (symbol, scope, window), which the primary key already
-- serves. This index is for the sessions listing, which groups a symbol's
-- whole history by ET date and never names a scope.
CREATE INDEX IF NOT EXISTS idx_hedging_flow_5min_symbol_bar
    ON hedging_flow_5min(symbol, bar_start DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_hedging_flow_5min_symbol') THEN
        ALTER TABLE hedging_flow_5min
        ADD CONSTRAINT fk_hedging_flow_5min_symbol
        FOREIGN KEY (symbol) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- Symbol FKs on the flow tables. Mirrors the pattern other tables use
-- (option_chains, gex_summary, gex_by_strike) so deleting a symbol
-- cascades through the flow rollups instead of leaving dangling rows.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_flow_contract_facts_symbol') THEN
        ALTER TABLE flow_contract_facts
        ADD CONSTRAINT fk_flow_contract_facts_symbol
        FOREIGN KEY (symbol) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_flow_by_contract_symbol') THEN
        ALTER TABLE flow_by_contract
        ADD CONSTRAINT fk_flow_by_contract_symbol
        FOREIGN KEY (symbol) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_flow_series_5min_symbol') THEN
        ALTER TABLE flow_series_5min
        ADD CONSTRAINT fk_flow_series_5min_symbol
        FOREIGN KEY (symbol) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- =============================================================================
-- Interval flow views removed — queries go directly to the 1-min cache tables.
-- Drop any existing views from prior installations.
-- =============================================================================

DROP VIEW IF EXISTS flow_by_type_1min CASCADE;
DROP VIEW IF EXISTS flow_by_type_5min CASCADE;
DROP VIEW IF EXISTS flow_by_type_15min CASCADE;
DROP VIEW IF EXISTS flow_by_type_1hr CASCADE;
DROP VIEW IF EXISTS flow_by_type_1day CASCADE;

DROP VIEW IF EXISTS flow_by_strike_1min CASCADE;
DROP VIEW IF EXISTS flow_by_strike_5min CASCADE;
DROP VIEW IF EXISTS flow_by_strike_15min CASCADE;
DROP VIEW IF EXISTS flow_by_strike_1hr CASCADE;
DROP VIEW IF EXISTS flow_by_strike_1day CASCADE;

DROP VIEW IF EXISTS flow_by_expiration_1min CASCADE;
DROP VIEW IF EXISTS flow_by_expiration_5min CASCADE;
DROP VIEW IF EXISTS flow_by_expiration_15min CASCADE;
DROP VIEW IF EXISTS flow_by_expiration_1hr CASCADE;
DROP VIEW IF EXISTS flow_by_expiration_1day CASCADE;

-- =============================================================================
-- Flow buying pressure + technicals views (kept)
-- =============================================================================

-- Rebuild the technicals/flow views atomically.  Each view is a
-- DROP + CREATE pair; without a surrounding transaction there is a
-- sub-second window during `make schema-apply` where the view does
-- not exist, and any concurrent reader (signals/API service mid-cycle)
-- gets `relation "..." does not exist`.  PostgreSQL has transactional
-- DDL, so wrapping the whole block makes the swap atomic: readers see
-- either the old or the new view, never a missing one.  ON_ERROR_STOP
-- semantics are preserved -- an error inside the block aborts the
-- transaction and psql still exits non-zero.
BEGIN;

DROP VIEW IF EXISTS underlying_daily_volume CASCADE;
CREATE VIEW underlying_daily_volume AS
SELECT
    symbol,
    DATE(timestamp AT TIME ZONE 'America/New_York') AS trade_date_et,
    -- Prefers the measured `volume` column, falling back to the tick-test
    -- split and counting a missing side as zero, so pre-column history keeps
    -- adding up. Must stay identical to the LATERAL in
    -- DatabaseManager.get_latest_quote -- tests/test_latest_quote_daily_volume.py
    -- asserts the two agree.
    SUM(COALESCE(volume, COALESCE(up_volume, 0) + COALESCE(down_volume, 0)))::bigint
        AS cumulative_daily_volume
FROM underlying_quotes
GROUP BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York');

DROP VIEW IF EXISTS underlying_buying_pressure CASCADE;
-- Tape-classified uptick/downtick volume from TradeStation's bar
-- stream (Lee-Ready-style classification on consolidated NBBO).
-- This is a TICK-TEST CLASSIFICATION, not actual trade-side
-- attribution: a 1k-share print between exchanges with NBBO churn
-- can land on either side depending on the order of bookkeeping
-- events.  Column and label naming reflects what's actually
-- measured -- the previous "Buying" / "Selling" labels overstated
-- the precision of the underlying TS feed.
CREATE VIEW underlying_buying_pressure AS
SELECT
    q.timestamp AT TIME ZONE 'America/New_York' AS time_et,
    q.timestamp,
    q.symbol,
    q.close AS price,
    (q.up_volume - q.down_volume)::bigint AS uptick_minus_downtick_vol,
    -- The 50 is for a bar in which nothing traded -- no ticks either way is
    -- genuinely balanced.  It is NOT for a feed that cannot classify at all:
    -- there the honest answer is that we do not know, and COALESCE alone
    -- would answer "50%, Neutral" with total confidence, forever, on a
    -- column nobody would think to re-check.  That is the failure this
    -- project has now found four times; see
    -- docs/compliance/signal-component-inert-gate-sweep-2026-09.md.
    CASE
        WHEN q.up_volume IS NULL OR q.down_volume IS NULL THEN NULL
        ELSE ROUND(COALESCE((q.up_volume::numeric / NULLIF((q.up_volume + q.down_volume), 0)) * 100, 50), 2)
    END AS uptick_vol_pct,
    CASE
        WHEN q.up_volume IS NULL OR q.down_volume IS NULL THEN '⚪ No Tick Data'
        WHEN (q.up_volume - q.down_volume) >= 50000 THEN '🟢 Strong Uptick Bias'
        WHEN (q.up_volume - q.down_volume) > 0 THEN '✅ Uptick Bias'
        WHEN (q.up_volume - q.down_volume) <= -50000 THEN '❌ Downtick Bias'
        ELSE '⚪ Neutral'
    END AS tick_bias,
    -- Backwards-compat aliases so existing Makefile / dashboard SQL
    -- keeps working.  New code should read the canonical names above.
    (q.up_volume - q.down_volume)::bigint AS vol,
    CASE
        WHEN q.up_volume IS NULL OR q.down_volume IS NULL THEN NULL
        ELSE ROUND(COALESCE((q.up_volume::numeric / NULLIF((q.up_volume + q.down_volume), 0)) * 100, 50), 2)
    END AS buy_pct,
    CASE
        WHEN q.up_volume IS NULL OR q.down_volume IS NULL THEN '⚪ No Tick Data'
        WHEN (q.up_volume - q.down_volume) >= 50000 THEN '🟢 Strong Uptick Bias'
        WHEN (q.up_volume - q.down_volume) > 0 THEN '✅ Uptick Bias'
        WHEN (q.up_volume - q.down_volume) <= -50000 THEN '❌ Downtick Bias'
        ELSE '⚪ Neutral'
    END AS momentum
FROM underlying_quotes q;

-- =============================================================================
-- Technicals views (Makefile + API)
-- =============================================================================
DROP VIEW IF EXISTS underlying_vwap_deviation CASCADE;
CREATE VIEW underlying_vwap_deviation AS
WITH base AS (
    SELECT
        symbol,
        timestamp,
        close AS price,
        -- Prefer the measured total; fall back to the tick-test split's sum
        -- for rows written before underlying_quotes.volume existed.  Both
        -- are the same quantity, and only one vendor supplies both.
        COALESCE(volume, up_volume + down_volume) AS volume,
        SUM(close * COALESCE(volume, up_volume + down_volume)) OVER (
            PARTITION BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
            ORDER BY timestamp
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cum_pv,
        SUM(COALESCE(volume, up_volume + down_volume)) OVER (
            PARTITION BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
            ORDER BY timestamp
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cum_vol
    FROM underlying_quotes
)
SELECT
    timestamp AT TIME ZONE 'America/New_York' AS time_et,
    timestamp,
    symbol,
    price,
    (cum_pv / NULLIF(cum_vol, 0))::numeric(12,4) AS vwap,
    ROUND(((price - (cum_pv / NULLIF(cum_vol, 0))) / NULLIF((cum_pv / NULLIF(cum_vol, 0)), 0) * 100)::numeric, 3) AS vwap_deviation_pct,
    volume,
    CASE
        -- No volume yet today (pre-open / halt): VWAP is undefined, so
        -- every price comparison below is NULL and would otherwise fall
        -- through to the ELSE and report a spurious bearish "Below VWAP".
        WHEN cum_vol IS NULL OR cum_vol = 0 THEN '⚪ No Volume'
        WHEN price > (cum_pv / NULLIF(cum_vol, 0)) * 1.002 THEN '🔥 Extended Above VWAP'
        WHEN price > (cum_pv / NULLIF(cum_vol, 0)) THEN '✅ Above VWAP'
        WHEN price < (cum_pv / NULLIF(cum_vol, 0)) * 0.998 THEN '🔥 Extended Below VWAP'
        ELSE '❌ Below VWAP'
    END AS vwap_position
FROM base;

DROP VIEW IF EXISTS opening_range_breakout CASCADE;
CREATE VIEW opening_range_breakout AS
WITH first_30min AS (
    SELECT
        symbol,
        DATE(timestamp AT TIME ZONE 'America/New_York') AS trade_date,
        MAX(high) AS orb_high,
        MIN(low) AS orb_low,
        MAX(high) - MIN(low) AS orb_range
    FROM underlying_quotes
    WHERE EXTRACT(HOUR FROM timestamp AT TIME ZONE 'America/New_York') = 9
      AND EXTRACT(MINUTE FROM timestamp AT TIME ZONE 'America/New_York') BETWEEN 30 AND 59
    GROUP BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
)
SELECT
    q.timestamp AT TIME ZONE 'America/New_York' AS time_et,
    q.timestamp,
    q.symbol,
    q.close AS current_price,
    orb.orb_high,
    orb.orb_low,
    orb.orb_range,
    ROUND(q.close - orb.orb_high, 2) AS distance_above_orb_high,
    ROUND(orb.orb_low - q.close, 2) AS distance_below_orb_low,
    ROUND((q.close - orb.orb_low) / NULLIF(orb.orb_range, 0) * 100, 1) AS orb_pct,
    CASE
        WHEN q.close > orb.orb_high THEN '🚀 ORB Breakout (Long)'
        WHEN q.close < orb.orb_low THEN '💥 ORB Breakdown (Short)'
        WHEN q.close >= orb.orb_high - 0.2 * (orb.orb_high - orb.orb_low) THEN '⚡ Near ORB High'
        WHEN q.close <= orb.orb_low + 0.2 * (orb.orb_high - orb.orb_low) THEN '⚡ Near ORB Low'
        ELSE '⏸️ Inside ORB'
    END AS orb_status,
    COALESCE(q.volume, q.up_volume + q.down_volume) AS volume
FROM underlying_quotes q
JOIN first_30min orb
  ON q.symbol = orb.symbol
 AND DATE(q.timestamp AT TIME ZONE 'America/New_York') = orb.trade_date;

DROP VIEW IF EXISTS unusual_volume_spikes CASCADE;
CREATE VIEW unusual_volume_spikes AS
WITH base AS (
    SELECT
        timestamp AT TIME ZONE 'America/New_York' AS time_et,
        timestamp,
        symbol,
        close AS price,
        up_volume,
        down_volume,
        COALESCE(volume, up_volume + down_volume) AS current_volume,
        -- Rolling baseline must NOT span the trading-day boundary: the
        -- opening 30 minutes are structurally 5-20x midday volume, so a
        -- window that reaches back into the prior session's close/after-
        -- hours bars makes volume_sigma fire "Extreme Spike" on every
        -- routine open. Partition by ET trading day (same convention as
        -- the cumulative VWAP window in underlying_vwap_deviation).
        AVG(COALESCE(volume, up_volume + down_volume)) OVER (
            PARTITION BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
            ORDER BY timestamp
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
        ) AS avg_volume,
        STDDEV_SAMP(COALESCE(volume, up_volume + down_volume)) OVER (
            PARTITION BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
            ORDER BY timestamp
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
        ) AS volume_stddev,
        -- NULL when the feed cannot classify, 50 only when nothing traded.
        -- Same reasoning as underlying_buying_pressure above.
        CASE
            WHEN up_volume IS NULL OR down_volume IS NULL THEN NULL
            ELSE ROUND(
                COALESCE(
                    up_volume::numeric / NULLIF((up_volume + down_volume)::numeric, 0) * 100,
                    50
                ),
                2
            )
        END AS buying_pressure_pct
    FROM underlying_quotes
)
SELECT
    time_et,
    timestamp,
    symbol,
    price,
    up_volume,
    down_volume,
    current_volume,
    COALESCE(avg_volume, 0)::numeric(18,2) AS avg_volume,
    ROUND(
        COALESCE((current_volume::numeric - avg_volume) / NULLIF(volume_stddev, 0), 0),
        2
    ) AS volume_sigma,
    ROUND(
        COALESCE(current_volume::numeric / NULLIF(avg_volume, 0), 1),
        2
    ) AS volume_ratio,
    buying_pressure_pct,
    CASE
        WHEN COALESCE((current_volume::numeric - avg_volume) / NULLIF(volume_stddev, 0), 0) >= 3
            THEN '🚨 Extreme Spike'
        WHEN COALESCE((current_volume::numeric - avg_volume) / NULLIF(volume_stddev, 0), 0) >= 2
            THEN '⚡ High Spike'
        WHEN COALESCE((current_volume::numeric - avg_volume) / NULLIF(volume_stddev, 0), 0) >= 1
            THEN '📈 Moderate Spike'
        ELSE '⚪ Normal'
    END AS volume_class
FROM base;

DROP VIEW IF EXISTS dealer_hedging_pressure CASCADE;
CREATE VIEW dealer_hedging_pressure AS
WITH latest_price AS (
    SELECT DISTINCT ON (symbol)
        symbol,
        timestamp,
        close AS current_price,
        -- Partition the LAG by ET trading day so the first bar of a
        -- session yields NULL (no prior intraday bar) instead of
        -- "today's open minus the prior session's close" -- an overnight
        -- gap mislabeled as a per-minute price change.
        close - LAG(close) OVER (
            PARTITION BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York')
            ORDER BY timestamp
        ) AS price_change
    FROM underlying_quotes
    ORDER BY symbol, timestamp DESC
),
latest_delta AS (
    -- ``expected_hedge_shares`` is the dealer's required delta-hedge
    -- position in shares: dealers are short the customer book, so dealer
    -- option delta = -SUM(customer_delta * OI * 100), and the share-hedge
    -- that flattens that delta is +SUM(customer_delta * OI * 100).
    -- A POSITIVE value => dealer is currently long shares as a hedge.
    -- A NEGATIVE value => dealer is currently short shares as a hedge.
    -- This is the static position level.  The dynamic hedge flow on a
    -- price move is governed by gamma, not delta -- see gex_summary.
    SELECT
        underlying AS symbol,
        SUM(delta * open_interest::numeric * 100) AS expected_hedge_shares
    FROM (
        SELECT DISTINCT ON (option_symbol)
            option_symbol,
            underlying,
            delta,
            open_interest,
            timestamp
        FROM option_chains
        WHERE timestamp >= NOW() - INTERVAL '10 minutes'
          AND delta IS NOT NULL
          AND open_interest > 0
        ORDER BY option_symbol, timestamp DESC
    ) t
    GROUP BY underlying
),
notional_scale AS (
    -- Per-symbol "what counts as a meaningful share count" baseline:
    -- ``current_price * 100`` is the dollar value of one share-hedge
    -- contract.  Using 10000 contracts ($1M notional on SPY at $100,
    -- $5.5M on SPX at $5500) as the meaningful threshold makes the
    -- label calibration scale across underlyings instead of
    -- saturating SPX while undercounting SPY.
    SELECT symbol, current_price * 100 * 10000 AS hedge_notional_threshold
    FROM latest_price
)
SELECT
    p.timestamp AT TIME ZONE 'America/New_York' AS time_et,
    p.timestamp,
    p.symbol,
    p.current_price,
    p.price_change,
    COALESCE(d.expected_hedge_shares, 0) AS expected_hedge_shares,
    -- Honest labeling: this column reports the dealer's CURRENT static
    -- hedge position direction, not "risk of forced hedging" (that's a
    -- function of gamma, not delta).  Threshold is symbol-aware via
    -- notional_scale so SPX/SPY use comparable bars.
    CASE
        WHEN COALESCE(d.expected_hedge_shares, 0) > ns.hedge_notional_threshold / NULLIF(p.current_price, 0)
            THEN '🟢 Dealer Long Hedge'
        WHEN COALESCE(d.expected_hedge_shares, 0) < -ns.hedge_notional_threshold / NULLIF(p.current_price, 0)
            THEN '🔴 Dealer Short Hedge'
        ELSE '⚪ Dealer Balanced Hedge'
    END AS hedge_pressure
FROM latest_price p
LEFT JOIN latest_delta d ON d.symbol::text = p.symbol::text
LEFT JOIN notional_scale ns ON ns.symbol::text = p.symbol::text;

DROP VIEW IF EXISTS gamma_exposure_levels CASCADE;
-- Per-strike dealer GEX in industry-standard "dollar gamma per 1% move"
-- units: γ × OI × 100 × S² × 0.01.  This matches the canonical formula
-- used by the analytics engine (src/analytics/main_engine.py:439) and
-- src/analytics/walls.py.  The previous version of this view used the
-- per-share-equivalent ``γ × OI × 100`` form, which differs from the
-- canonical persisted ``gex_by_strike.net_gex`` by a factor of S²/100
-- (~2,000x on SPY at $450, ~300,000x on SPX at $5500), and combined
-- that with a hardcoded ±$1M threshold that was uncalibrated for either
-- form.  This rewrite makes the view consistent with the rest of the
-- codebase and uses a per-symbol threshold derived from spot.
CREATE VIEW gamma_exposure_levels AS
WITH latest_spot AS (
    SELECT DISTINCT ON (symbol)
        symbol,
        close::numeric AS spot
    FROM underlying_quotes
    ORDER BY symbol, timestamp DESC
),
latest_options AS (
    SELECT DISTINCT ON (option_symbol)
        option_symbol,
        underlying,
        strike,
        option_type,
        gamma,
        open_interest
    FROM option_chains
    WHERE timestamp >= NOW() - INTERVAL '10 minutes'
      AND gamma IS NOT NULL
      AND open_interest > 0
    ORDER BY option_symbol, timestamp DESC
)
SELECT
    o.underlying,
    o.strike,
    -- Canonical formula: γ × OI × 100 × S² × 0.01.  Calls contribute
    -- positively, puts contribute negatively (modeled dealer convention:
    -- dealers net long calls, net short puts — a sign convention, not
    -- observed inventory).
    SUM(
        CASE
            WHEN o.option_type = 'C' THEN o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01
            ELSE -o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01
        END
    ) AS net_gex,
    SUM(ABS(o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01)) AS total_gex,
    -- Split columns carry the same signs as net_gex above: call_gex ≥ 0,
    -- put_gex ≤ 0, so call_gex + put_gex == net_gex.
    SUM(o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01) FILTER (WHERE o.option_type = 'C') AS call_gex,
    SUM(-o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01) FILTER (WHERE o.option_type = 'P') AS put_gex,
    COUNT(*) AS num_contracts,
    SUM(o.open_interest) AS total_oi,
    -- Per-symbol threshold: 0.1% of spot's notional × 1M-share scale.
    -- For SPY at $450, threshold is ~$2M GEX.  For SPX at $5500,
    -- threshold is ~$300M GEX.  Both correspond to "meaningful at this
    -- underlying's typical OI scale" rather than a single dollar number
    -- that saturates SPX and undercounts SPY.
    CASE
        WHEN SUM(
            CASE
                WHEN o.option_type = 'C' THEN o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01
                ELSE -o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01
            END
        ) > s.spot * s.spot * 0.1 THEN '🟢 Strong +GEX'
        WHEN SUM(
            CASE
                WHEN o.option_type = 'C' THEN o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01
                ELSE -o.gamma * o.open_interest::numeric * 100 * s.spot * s.spot * 0.01
            END
        ) < -(s.spot * s.spot * 0.1) THEN '🔴 Strong -GEX'
        ELSE '⚪ Neutral GEX'
    END AS gex_level
FROM latest_options o
JOIN latest_spot s ON s.symbol::text = o.underlying::text
GROUP BY o.underlying, o.strike, s.spot;

-- End of the atomic technicals/flow view rebuild (see BEGIN above).
COMMIT;

-- =============================================================================
-- Unified signal engine (v2)
-- =============================================================================

-- Clean up legacy v1 signaling tables on existing deployments.  Fresh
-- installs skip these (the tables never existed).  All production code
-- that wrote/read these was removed alongside this drop block; the
-- replacement is signal_scores / signal_trades / signal_component_scores
-- defined below.
DROP TABLE IF EXISTS trade_signals CASCADE;
DROP TABLE IF EXISTS signal_accuracy CASCADE;
DROP TABLE IF EXISTS position_optimizer_signals CASCADE;
DROP TABLE IF EXISTS position_optimizer_accuracy CASCADE;
DROP TABLE IF EXISTS signal_engine_trade_ideas CASCADE;
DROP TABLE IF EXISTS consolidated_trade_signals CASCADE;
DROP TABLE IF EXISTS consolidated_signal_accuracy CASCADE;
DROP TABLE IF EXISTS consolidated_position_accuracy CASCADE;

-- Authoritative definition. Column migrations below if needed.
CREATE TABLE IF NOT EXISTS signal_scores (
    underlying VARCHAR(10) NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    timestamp TIMESTAMPTZ NOT NULL,
    composite_score DOUBLE PRECISION NOT NULL,
    normalized_score DOUBLE PRECISION NOT NULL,
    direction VARCHAR(25) NOT NULL CHECK (direction IN ('trend_expansion', 'controlled_trend', 'chop_range', 'high_risk_reversal')),
    components JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp)
);

-- Migration: widen direction column and replace CHECK constraint to match MSI regime labels.
DO $$
BEGIN
    -- Drop old constraint (may contain stale bullish/bearish/neutral values).
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'signal_scores_direction_check'
          AND conrelid = 'signal_scores'::regclass
    ) THEN
        ALTER TABLE signal_scores DROP CONSTRAINT signal_scores_direction_check;
    END IF;

    -- Widen to VARCHAR(25) if currently narrower (covers any partially-migrated state).
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'signal_scores'
          AND column_name = 'direction'
          AND character_maximum_length IS NOT NULL
          AND character_maximum_length < 25
    ) THEN
        ALTER TABLE signal_scores ALTER COLUMN direction TYPE VARCHAR(25);
    END IF;

    -- Remap any rows written with the old bullish/bearish/neutral labels.
    UPDATE signal_scores
    SET direction = CASE direction
        WHEN 'bullish'  THEN 'trend_expansion'
        WHEN 'bearish'  THEN 'high_risk_reversal'
        WHEN 'neutral'  THEN 'chop_range'
        ELSE 'chop_range'
    END
    WHERE direction NOT IN ('trend_expansion', 'controlled_trend', 'chop_range', 'high_risk_reversal');

    -- Add updated constraint.
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'signal_scores_direction_check'
          AND conrelid = 'signal_scores'::regclass
    ) THEN
        ALTER TABLE signal_scores
            ADD CONSTRAINT signal_scores_direction_check
            CHECK (direction IN ('trend_expansion', 'controlled_trend', 'chop_range', 'high_risk_reversal'));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_signal_scores_underlying_ts
    ON signal_scores(underlying, timestamp DESC);

-- Covering index for the confluence-matrix outer read and any other
-- "latest N signal_scores rows" query.  signal_scores rows carry a fat
-- ``components`` JSONB column and only fit ~4 tuples per heap page; with
-- ``composite_score`` carried in the INCLUDE list the planner can
-- satisfy LIMIT-N scans with an Index Only Scan that never touches the
-- JSONB heap pages.  Build with ``CREATE INDEX CONCURRENTLY`` in
-- production via ``make db-add-signal-scores-composite-index``.
CREATE INDEX IF NOT EXISTS idx_signal_scores_underlying_ts_composite_covering
    ON signal_scores(underlying, timestamp DESC)
    INCLUDE (composite_score);

-- Aggressive autovacuum settings on the two confluence-matrix-feeding
-- tables: both are appended every scoring cycle, so the visibility map
-- ages out of date quickly and Index Only Scans degrade into heap
-- fetches on the newest rows (exactly the rows we read).  Lowering the
-- vacuum/analyze scale_factors keeps the VM current enough for IOS to
-- skip the heap and the planner's stats fresh enough that LIMIT
-- estimates are accurate.  Applied here for fresh installs; existing
-- deployments should apply via ``make db-tune-signal-tables-autovacuum``.
ALTER TABLE signal_scores SET (
    autovacuum_vacuum_scale_factor   = 0.02,
    autovacuum_vacuum_threshold      = 500,
    autovacuum_analyze_scale_factor  = 0.02,
    autovacuum_analyze_threshold     = 500
);

-- Authoritative definition. Column migrations below if needed.
CREATE TABLE IF NOT EXISTS signal_trades (
    id BIGSERIAL PRIMARY KEY,
    underlying VARCHAR(10) NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    signal_timestamp TIMESTAMPTZ NOT NULL,
    opened_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    closed_at TIMESTAMPTZ,
    status VARCHAR(12) NOT NULL CHECK (status IN ('open', 'closed')),
    direction VARCHAR(10) NOT NULL CHECK (direction IN ('bullish', 'bearish')),
    score_at_entry DOUBLE PRECISION NOT NULL,
    score_latest DOUBLE PRECISION,
    option_symbol VARCHAR(50) NOT NULL,
    option_type CHAR(1) NOT NULL CHECK (option_type IN ('C','P')),
    expiration DATE NOT NULL,
    strike NUMERIC(12,4) NOT NULL,
    entry_price NUMERIC(12,6) NOT NULL,
    current_price NUMERIC(12,6) NOT NULL,
    quantity_initial INTEGER NOT NULL,
    quantity_open INTEGER NOT NULL,
    realized_pnl NUMERIC(14,4) NOT NULL DEFAULT 0,
    unrealized_pnl NUMERIC(14,4) NOT NULL DEFAULT 0,
    total_pnl NUMERIC(14,4) NOT NULL DEFAULT 0,
    pnl_percent NUMERIC(12,4) NOT NULL DEFAULT 0,
    components_at_entry JSONB NOT NULL DEFAULT '{}'::jsonb,
    components_latest JSONB
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'signal_trades_status_check'
          AND conrelid = 'signal_trades'::regclass
    ) THEN
        ALTER TABLE signal_trades
            ADD CONSTRAINT signal_trades_status_check
            CHECK (status IN ('open', 'closed'));
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'signal_trades_direction_check'
          AND conrelid = 'signal_trades'::regclass
    ) THEN
        ALTER TABLE signal_trades
            ADD CONSTRAINT signal_trades_direction_check
            CHECK (direction IN ('bullish', 'bearish'));
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'signal_trades_option_type_check'
          AND conrelid = 'signal_trades'::regclass
    ) THEN
        ALTER TABLE signal_trades
            ADD CONSTRAINT signal_trades_option_type_check
            CHECK (option_type IN ('C','P'));
    END IF;

    -- Drop legacy unique constraint: trades are now independent (never add to existing).
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'uq_signal_trades_unique_signal'
          AND conrelid = 'signal_trades'::regclass
    ) THEN
        ALTER TABLE signal_trades
            DROP CONSTRAINT uq_signal_trades_unique_signal;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_signal_trades_underlying_open
    ON signal_trades(underlying, status, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_signal_trades_underlying_closed
    ON signal_trades(underlying, closed_at DESC)
    WHERE status = 'closed';

DROP TRIGGER IF EXISTS update_signal_scores_updated_at ON signal_scores;
CREATE TRIGGER update_signal_scores_updated_at
    BEFORE UPDATE ON signal_scores
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_signal_trades_updated_at ON signal_trades;
CREATE TRIGGER update_signal_trades_updated_at
    BEFORE UPDATE ON signal_trades
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Closed trades are immutable.
CREATE OR REPLACE FUNCTION prevent_closed_signal_trade_updates()
RETURNS TRIGGER AS $$
BEGIN
    IF OLD.status = 'closed' THEN
        RAISE EXCEPTION 'signal_trades row % is immutable after close', OLD.id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS lock_closed_signal_trade ON signal_trades;
CREATE TRIGGER lock_closed_signal_trade
    BEFORE UPDATE ON signal_trades
    FOR EACH ROW
    WHEN (OLD.status = 'closed')
    EXECUTE FUNCTION prevent_closed_signal_trade_updates();

-- ---------------------------------------------------------------------------
-- trade_bias_scores
-- Directional Trade Bias, computed backend-side each cycle by the Signals
-- Engine (see src/signals/trade_bias/). Distinct from the 0-100 Market State
-- Index in signal_scores: this is a SIGNED directional call (which way / how
-- convinced / — from Phase 3 — whether live price-action/flow/tape/momentum
-- overrode the gamma-based posture). Keyed by tenor so the 0DTE (intraday) and
-- multi-day (swing) reads can coexist; Phase 1 writes 'swing' only.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trade_bias_scores (
    underlying      VARCHAR(10)      NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    timestamp       TIMESTAMPTZ      NOT NULL,
    tenor           VARCHAR(16)      NOT NULL DEFAULT 'swing',
    bias_score      DOUBLE PRECISION NOT NULL,          -- signed [-100, 100]
    direction       VARCHAR(16)      NOT NULL,          -- long / short / neutral
    bias_code       VARCHAR(32)      NOT NULL,          -- BUY_DIPS / SELL_RIPS / FADE_* / RANGE_FADE / WAIT
    market_state    VARCHAR(32)      NOT NULL,          -- TREND_UP / TREND_DOWN / TRAP_* / CHOP / UNKNOWN
    state           VARCHAR(16)      NOT NULL DEFAULT 'baseline',  -- baseline / confirmed / divergent / override
    confidence      DOUBLE PRECISION NOT NULL,          -- [0, 100]
    override_active BOOLEAN          NOT NULL DEFAULT FALSE,
    payload         JSONB            NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ      DEFAULT NOW(),
    updated_at      TIMESTAMPTZ      DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp, tenor)
);

-- Latest-row and history lookups filter by (underlying, tenor) and order by
-- timestamp DESC.
CREATE INDEX IF NOT EXISTS idx_trade_bias_scores_latest
    ON trade_bias_scores (underlying, tenor, timestamp DESC);

-- ---------------------------------------------------------------------------
-- signal_component_scores
-- Stores each scoring component's individual score every cycle.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS signal_component_scores (
    underlying      VARCHAR(10)   NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    timestamp       TIMESTAMPTZ   NOT NULL,
    component_name  VARCHAR(50)   NOT NULL,
    -- Component output after clamping to [-1, +1].  Named `clamped_score`
    -- rather than `raw_score` because the scoring engine clamps before
    -- persisting; the pre-clamp "raw" value is never stored.
    clamped_score   DOUBLE PRECISION NOT NULL,
    weighted_score  DOUBLE PRECISION NOT NULL,  -- clamped_score * weight
    weight          DOUBLE PRECISION NOT NULL,
    context_values  JSONB         NOT NULL DEFAULT '{}'::jsonb,  -- inputs used
    created_at      TIMESTAMPTZ   DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp, component_name)
);

-- Migration helper: existing deployments still have the old `raw_score`
-- column.  Rename in place if we detect it.  Safe to re-run.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'signal_component_scores'
          AND column_name = 'raw_score'
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'signal_component_scores'
          AND column_name = 'clamped_score'
    ) THEN
        ALTER TABLE signal_component_scores RENAME COLUMN raw_score TO clamped_score;
    END IF;
END
$$;

-- Migration helper: trap_detection used to label its level fields
-- `resistance_level` / `support_level`, but the values it stores are
-- the *recently broken* levels (broken resistance sits below close,
-- broken support sits above).  Rename the JSON keys to make the
-- post-breakout convention explicit.  Idempotent: skips rows already
-- carrying the new keys.
UPDATE signal_component_scores
SET context_values = jsonb_set(
        context_values - 'resistance_level',
        '{broken_resistance_level}',
        context_values -> 'resistance_level',
        true
    )
WHERE component_name = 'trap_detection'
  AND context_values ? 'resistance_level';

UPDATE signal_component_scores
SET context_values = jsonb_set(
        context_values - 'support_level',
        '{broken_support_level}',
        context_values -> 'support_level',
        true
    )
WHERE component_name = 'trap_detection'
  AND context_values ? 'support_level';

CREATE INDEX IF NOT EXISTS idx_signal_component_scores_underlying_ts
    ON signal_component_scores(underlying, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_signal_component_scores_component
    ON signal_component_scores(component_name, timestamp DESC);

-- Covering index for the confluence-matrix read path.  The /api/signals/
-- {basic,advanced}/confluence-matrix endpoints scan recent rows for a
-- specific underlying, filter to N component names, and only need
-- ``clamped_score``.  With ``clamped_score`` carried in the INCLUDE list
-- and the filter columns in the key, the planner can satisfy the read
-- with an Index Only Scan and zero heap fetches — the JSONB
-- ``context_values`` column on the heap rows makes those fetches
-- disproportionately expensive otherwise.
--
-- Build with ``CREATE INDEX CONCURRENTLY`` in production to avoid locking
-- the writers; this schema entry serves fresh installs and idempotent
-- retries.
CREATE INDEX IF NOT EXISTS idx_signal_component_scores_underlying_ts_comp_clamped_covering
    ON signal_component_scores(underlying, timestamp DESC, component_name)
    INCLUDE (clamped_score);

-- Match the autovacuum tuning on signal_scores — same write profile,
-- same need to keep the visibility map current for IOS.
ALTER TABLE signal_component_scores SET (
    autovacuum_vacuum_scale_factor   = 0.02,
    autovacuum_vacuum_threshold      = 1000,
    autovacuum_analyze_scale_factor  = 0.02,
    autovacuum_analyze_threshold     = 1000
);

-- ---------------------------------------------------------------------------
-- signal_action_cards
-- Persists Action Cards emitted by the Playbook Engine.  One row per
-- non-STAND_DOWN Card.  Used for hysteresis (suppress re-emission of the
-- same pattern within its dwell window) and audit / backtesting.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS signal_action_cards (
    id                BIGSERIAL PRIMARY KEY,
    underlying        VARCHAR(10) NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    timestamp         TIMESTAMPTZ NOT NULL,
    pattern           VARCHAR(64) NOT NULL,
    action            VARCHAR(32) NOT NULL,
    tier              VARCHAR(8)  NOT NULL,
    direction         VARCHAR(20) NOT NULL,
    confidence        DOUBLE PRECISION NOT NULL,
    payload           JSONB       NOT NULL,
    created_at        TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_signal_action_cards_underlying_ts
    ON signal_action_cards(underlying, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_signal_action_cards_underlying_pattern_ts
    ON signal_action_cards(underlying, pattern, timestamp DESC);

-- ---------------------------------------------------------------------------
-- playbook_pattern_stats
-- Read-only output of the Playbook backtest harness (PR-14).  Each row
-- summarizes one (pattern, underlying, window) — hit rate, sample size,
-- MFE/MAE, and a proposed pattern_base derived from the empirical hit
-- rate.  Live patterns continue to use their hard-coded priors until a
-- follow-up PR explicitly promotes these numbers.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS playbook_pattern_stats (
    pattern           VARCHAR(64)   NOT NULL,
    underlying        VARCHAR(10)   NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    window_start      DATE          NOT NULL,
    window_end        DATE          NOT NULL,
    n_emitted         INTEGER       NOT NULL DEFAULT 0,
    n_resolved        INTEGER       NOT NULL DEFAULT 0,
    n_target_hit      INTEGER       NOT NULL DEFAULT 0,
    n_stop_hit        INTEGER       NOT NULL DEFAULT 0,
    n_time_exit       INTEGER       NOT NULL DEFAULT 0,
    hit_rate          DOUBLE PRECISION,
    avg_confidence    DOUBLE PRECISION,
    avg_mfe_pct       DOUBLE PRECISION,
    avg_mae_pct       DOUBLE PRECISION,
    proposed_base     DOUBLE PRECISION,
    -- Dollar economics — populated only by the option_pnl feed (touch is a
    -- proxy and has no real P&L). gross_win_pnl is the sum of winning trades'
    -- net_pnl; gross_loss_pnl is the absolute sum of losing trades' net_pnl
    -- (always ≥ 0). Net P&L, profit factor, expectancy, and avg win/loss are
    -- all derivable from these two + the counts already on the row.
    gross_win_pnl     DOUBLE PRECISION,
    gross_loss_pnl    DOUBLE PRECISION,
    -- Which harness produced this row: 'underlying_touch' (the conservative
    -- price-touch proxy) or 'option_pnl' (realized leg-level option P&L). Both
    -- can coexist for the same window; the live calibration store picks which
    -- to trust via SIGNALS_PATTERN_CALIBRATION_SOURCE.
    source            VARCHAR(24)   NOT NULL DEFAULT 'underlying_touch',
    computed_at       TIMESTAMPTZ   DEFAULT NOW(),
    PRIMARY KEY (pattern, underlying, window_start, window_end, source)
);

-- Backfill for installs created before the `source` column / 5-col PK existed.
ALTER TABLE playbook_pattern_stats
    ADD COLUMN IF NOT EXISTS source VARCHAR(24) NOT NULL DEFAULT 'underlying_touch';
-- Backfill for installs created before the dollar-economics columns existed.
-- Old rows stay NULL; the option_pnl feed populates them on its next refresh.
ALTER TABLE playbook_pattern_stats
    ADD COLUMN IF NOT EXISTS gross_win_pnl DOUBLE PRECISION;
ALTER TABLE playbook_pattern_stats
    ADD COLUMN IF NOT EXISTS gross_loss_pnl DOUBLE PRECISION;
-- Migrate the primary key from the original 4-column form to include `source`
-- so option_pnl rows can sit alongside underlying_touch rows for one window.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'playbook_pattern_stats_pkey'
          AND conrelid = 'playbook_pattern_stats'::regclass
          AND array_length(conkey, 1) = 4
    ) THEN
        ALTER TABLE playbook_pattern_stats DROP CONSTRAINT playbook_pattern_stats_pkey;
        ALTER TABLE playbook_pattern_stats
            ADD CONSTRAINT playbook_pattern_stats_pkey
            PRIMARY KEY (pattern, underlying, window_start, window_end, source);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_playbook_pattern_stats_underlying_window
    ON playbook_pattern_stats(underlying, window_end DESC);
CREATE INDEX IF NOT EXISTS idx_playbook_pattern_stats_source
    ON playbook_pattern_stats(source, underlying, window_end DESC);

-- ---------------------------------------------------------------------------
-- playbook_card_outcomes
-- The Playbook engine's report card: one row per trade idea, graded against
-- what the underlying did after it (src/signals/playbook/grading.py).
--
-- A published Card has card_id set. An idea the adaptive entry bar held back
-- has card_id NULL and held_back_reason set; it is graded the same way, so a
-- paused pattern can earn its way back. The adaptive gate
-- (src/signals/playbook/adaptive_gate.py) turns the graded rows into the
-- confidence each pattern needs per symbol, and the one-Card-per-idea gate
-- reads the latest row per pattern (src/signals/playbook/ideas.py).
--
-- outcome: pending until graded, then target_hit | stop_hit | time_exit,
-- or no_fill | no_data | unresolved | off_session | mispriced (not counted).
-- r_multiple: the result in units of the Card's risk (entry to stop); for a
-- Card whose stop is a loss on its option, in units of the premium at risk.
-- prior_move_pct: how far price had already moved the Card's way in the 30
-- minutes before it. is_repeat: a Card re-issued while the same idea was
-- still live; the record counts the idea once. payload: the Card a held-back
-- idea would have printed (a published Card's is in signal_action_cards); a
-- premium-stop Card is graded on its option, which takes the Card's legs.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS playbook_card_outcomes (
    id                BIGSERIAL PRIMARY KEY,
    card_id           BIGINT UNIQUE REFERENCES signal_action_cards(id) ON DELETE CASCADE,
    underlying        VARCHAR(10)      NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    pattern           VARCHAR(64)      NOT NULL,
    action            VARCHAR(32)      NOT NULL,
    tier              VARCHAR(8)       NOT NULL,
    direction         VARCHAR(20)      NOT NULL,
    confidence        DOUBLE PRECISION NOT NULL,
    issued_at         TIMESTAMPTZ      NOT NULL,
    held_back_reason  TEXT,
    is_repeat         BOOLEAN          NOT NULL DEFAULT FALSE,
    entry_price       DOUBLE PRECISION,
    entry_trigger     VARCHAR(16),
    target_price      DOUBLE PRECISION,
    stop_price        DOUBLE PRECISION,
    max_hold_minutes  INTEGER,
    prior_move_pct    DOUBLE PRECISION,
    outcome           VARCHAR(16)      NOT NULL DEFAULT 'pending',
    resolved_at       TIMESTAMPTZ,
    exit_price        DOUBLE PRECISION,
    mfe_pct           DOUBLE PRECISION,
    mae_pct           DOUBLE PRECISION,
    r_multiple        DOUBLE PRECISION,
    graded_at         TIMESTAMPTZ,
    created_at        TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    payload           JSONB
);

ALTER TABLE playbook_card_outcomes ADD COLUMN IF NOT EXISTS payload JSONB;

-- A held-back idea is written once per cycle that produces it; this keeps a
-- retried write from recording it twice.
CREATE UNIQUE INDEX IF NOT EXISTS uq_playbook_card_outcomes_held_back
    ON playbook_card_outcomes(underlying, pattern, issued_at)
    WHERE card_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_playbook_card_outcomes_pending
    ON playbook_card_outcomes(underlying, issued_at)
    WHERE outcome = 'pending';
CREATE INDEX IF NOT EXISTS idx_playbook_card_outcomes_pattern_ts
    ON playbook_card_outcomes(underlying, pattern, issued_at DESC);
CREATE INDEX IF NOT EXISTS idx_playbook_card_outcomes_issued
    ON playbook_card_outcomes(issued_at DESC);

-- ---------------------------------------------------------------------------
-- portfolio_snapshots (schema only — used in Part 2)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS portfolio_snapshots (
    underlying          VARCHAR(10)   NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    timestamp           TIMESTAMPTZ   NOT NULL,
    composite_score     DOUBLE PRECISION NOT NULL,
    normalized_score    DOUBLE PRECISION NOT NULL,
    direction           VARCHAR(25)   NOT NULL,
    target_contracts    INTEGER       NOT NULL DEFAULT 0,
    target_direction    VARCHAR(25)   NOT NULL DEFAULT 'neutral',
    target_strategy     VARCHAR(40),
    actual_contracts    INTEGER       NOT NULL DEFAULT 0,
    actual_direction    VARCHAR(25)   NOT NULL DEFAULT 'neutral',
    heat_pct            DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    action_taken        VARCHAR(40),   -- 'opened', 'closed', 'resized', 'held', 'cash'
    action_detail       JSONB         NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ   DEFAULT NOW(),
    PRIMARY KEY (underlying, timestamp)
);

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_underlying_ts
    ON portfolio_snapshots(underlying, timestamp DESC);

-- Migration: widen direction columns to hold MSI regime labels (up to 18 chars).
DO $$
DECLARE
    col TEXT;
BEGIN
    FOREACH col IN ARRAY ARRAY['direction', 'target_direction', 'actual_direction'] LOOP
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'portfolio_snapshots'
              AND column_name = col
              AND character_maximum_length IS NOT NULL
              AND character_maximum_length < 25
        ) THEN
            EXECUTE format('ALTER TABLE portfolio_snapshots ALTER COLUMN %I TYPE VARCHAR(25)', col);
        END IF;
    END LOOP;
END $$;

-- ---------------------------------------------------------------------------
-- signal_calibration
-- Walk-forward component weight & normalization calibration storage.
-- Rows here are optional — the scoring engine will fall back to env/defaults
-- when no calibration is present. All additions are idempotent so
-- redeploys are safe.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS signal_calibration (
    underlying      VARCHAR(10)   NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    component_name  VARCHAR(50)   NOT NULL,
    window_start    TIMESTAMPTZ   NOT NULL,
    window_end      TIMESTAMPTZ   NOT NULL,
    weight          DOUBLE PRECISION,
    norm_constant   DOUBLE PRECISION,
    hit_rate        DOUBLE PRECISION,
    sharpe          DOUBLE PRECISION,
    sample_size     INTEGER,
    metadata        JSONB         NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ   DEFAULT NOW(),
    updated_at      TIMESTAMPTZ   DEFAULT NOW(),
    PRIMARY KEY (underlying, component_name, window_start)
);

CREATE INDEX IF NOT EXISTS idx_signal_calibration_underlying_component
    ON signal_calibration(underlying, component_name, window_end DESC);

DROP TRIGGER IF EXISTS update_signal_calibration_updated_at ON signal_calibration;
CREATE TRIGGER update_signal_calibration_updated_at
    BEFORE UPDATE ON signal_calibration
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Supplemental index: speeds up per-component lookback queries used by the
-- new gex_gradient, dealer_delta_pressure, and vanna_charm_flow components.
CREATE INDEX IF NOT EXISTS idx_signal_component_scores_component_underlying_ts
    ON signal_component_scores(component_name, underlying, timestamp DESC);

-- ---------------------------------------------------------------------------
-- signal_events
-- Discrete edge-triggered events emitted when an independent signal's
-- ``triggered`` flag transitions false -> true (hysteresis-protected).
-- Consumers poll this table (or subscribe via Postgres LISTEN/NOTIFY or a
-- Redis mirror) instead of scraping the latest row from signal_component_scores.
-- Each event also receives a placeholder PNL column that a follow-up job
-- backfills at +30min / +60min / +120min horizons for hit-rate computation.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS signal_events (
    id              BIGSERIAL PRIMARY KEY,
    underlying      VARCHAR(10)   NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    timestamp       TIMESTAMPTZ   NOT NULL,
    signal_name     VARCHAR(64)   NOT NULL,
    direction       VARCHAR(16)   NOT NULL,  -- bullish / bearish / neutral / <signal_value>
    score           DOUBLE PRECISION NOT NULL,
    context_values  JSONB         NOT NULL DEFAULT '{}'::jsonb,
    close_at_emit   DOUBLE PRECISION,
    -- Forward-looking diagnostics populated by an offline job.
    close_30m       DOUBLE PRECISION,
    close_60m       DOUBLE PRECISION,
    close_120m      DOUBLE PRECISION,
    outcome_30m     VARCHAR(8),   -- 'win' / 'loss' / NULL
    outcome_60m     VARCHAR(8),
    outcome_120m    VARCHAR(8),
    created_at      TIMESTAMPTZ   DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_signal_events_name_ts
    ON signal_events(signal_name, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_signal_events_underlying_ts
    ON signal_events(underlying, timestamp DESC);

-- ---------------------------------------------------------------------------
-- component_normalizer_cache
-- Per-symbol, per-field rolling normalization constants.  The signal engine
-- refreshes the rows it consumes roughly every engine cycle (see
-- src/signals/unified_signal_engine.py).  Falls back to env-var defaults
-- on cold start or when a row is missing.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS component_normalizer_cache (
    underlying      VARCHAR(10)   NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    field_name      VARCHAR(64)   NOT NULL,
    window_days     INTEGER       NOT NULL DEFAULT 20,
    p05             DOUBLE PRECISION,
    p50             DOUBLE PRECISION,
    p95             DOUBLE PRECISION,
    std             DOUBLE PRECISION,
    sample_size     INTEGER,
    updated_at      TIMESTAMPTZ   DEFAULT NOW(),
    PRIMARY KEY (underlying, field_name)
);

-- Cleanup: remove dead normalizer rows for smart_money fields.  The
-- smart_money_volume_delta / smart_money_premium tier calibration that
-- consumed these rows was removed when flow_smart_money was
-- decommissioned (commit b67ff67) and the corresponding FieldSpec
-- entries in src/tools/normalizer_cache_refresh.py have been deleted.
-- Idempotent on subsequent runs (DELETE of zero rows is a no-op).
DELETE FROM component_normalizer_cache
 WHERE field_name IN ('smart_money_volume_delta', 'smart_money_premium');

-- =============================================================================
-- wall_break_stats
-- =============================================================================
-- Per-symbol measured odds that a gamma wall gives way once price reaches it.
--
-- The product draws call and put walls identically for every symbol, which
-- implies they mean the same thing.  Measured over mid-2026, they do not:
-- S&P walls (SPY, SPX) broke about 31% of the time within an hour of being
-- tested, Nasdaq walls (QQQ, NDX) closer to 48-50%.  That gap is a property
-- of the underlying index -- SPY and SPX agree despite $1 and $5 strike
-- ladders, as do QQQ and NDX -- so it cannot be presented as one number.
--
-- Granularity
--   * underlying        -- symbol
--   * side              -- 'call', 'put', or 'both' (the pooled curve)
--   * horizon_minutes   -- minutes after the test the probability refers to
--
-- The answer is deliberately a CURVE and not a rate.  "Does the wall break"
-- has no meaning without a clock: on SPX the same tests read 15.3% at a
-- thirty-minute horizon and 34.4% at sixty, on non-overlapping intervals.
-- Consumers must quote the horizon with the number.
--
-- break_prob is a Kaplan-Meier estimate, so tests that ran into the closing
-- bell before they could resolve still contribute for the time they WERE
-- observed rather than being discarded -- dropping them biases the estimate
-- away from the late-session tape, where 0DTE gamma is heaviest.
--
-- Refresh
--   Populated by src/tools/wall_break_stats_refresh.py, run nightly from the
--   zerogex-oa-wall-break-stats-refresh timer (04:55 ET, after the historical
--   stats refresh).  Idempotent UPSERT.
--
-- Methodology and measured results: docs/design/wall-break-odds.md
CREATE TABLE IF NOT EXISTS wall_break_stats (
    underlying      VARCHAR(10)      NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    side            VARCHAR(8)       NOT NULL,
    horizon_minutes SMALLINT         NOT NULL,
    break_prob      DOUBLE PRECISION,
    ci_low          DOUBLE PRECISION,
    ci_high         DOUBLE PRECISION,
    -- Observations still being watched at this horizon; small values here are
    -- why a probability can be present while remaining unreportable.
    at_risk         INTEGER,
    n_tests         INTEGER          NOT NULL,
    n_breaks        INTEGER          NOT NULL,
    n_censored      INTEGER          NOT NULL,
    window_sessions INTEGER          NOT NULL,
    window_start    DATE,
    window_end      DATE,
    -- False when the sample is too thin to publish; consumers must hide the
    -- figure rather than render a misleading one.
    reportable      BOOLEAN          NOT NULL DEFAULT FALSE,
    refreshed_at    TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (underlying, side, horizon_minutes)
);

CREATE INDEX IF NOT EXISTS idx_wall_break_stats_lookup
    ON wall_break_stats (underlying, side, horizon_minutes);


-- =============================================================================
-- gex_historical_stats
-- =============================================================================
-- Per-symbol historical distribution snapshots of headline GEX metrics
-- (total_net_gex and net_gex_at_spot).  The /api/gex/historical-context
-- endpoint reads from this table to surface "is the current dealer gamma
-- here unusual, elevated, or a record?" badges on the live MetricCards
-- and on the /gamma-pulse page.
--
-- Granularity
--   * underlying    — symbol
--   * metric        — 'total_net_gex' or 'net_gex_at_spot'
--   * window_label  — '30d' (rolling 30-calendar-day) or 'all_time'
--                     (everything since data started)
--   * tod_bucket    — 5-minute RTH bucket index (0 = 09:30-09:35 ET,
--                     1 = 09:35-09:40, ..., 77 = 15:55-16:00); -1 is the
--                     flat (all-day) distribution used as a fallback when
--                     a specific bucket has too few samples.
--
-- Refresh
--   Populated by src/tools/gex_historical_stats_refresh.py, run nightly
--   from the zerogex-oa-gex-historical-stats-refresh timer (04:35 ET,
--   just after the normalizer cache).  Idempotent UPSERT.
--
-- Records-vs-live
--   The endpoint compares the LIVE current value to ``max_value`` /
--   ``min_value`` in this table so a fresh record (today exceeded last
--   night's max) gets flagged in real time without waiting for tonight's
--   refresh.
CREATE TABLE IF NOT EXISTS gex_historical_stats (
    underlying    VARCHAR(10)   NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    metric        VARCHAR(32)   NOT NULL,
    window_label  VARCHAR(16)   NOT NULL,
    tod_bucket    SMALLINT      NOT NULL,
    p05           DOUBLE PRECISION,
    p25           DOUBLE PRECISION,
    p50           DOUBLE PRECISION,
    p75           DOUBLE PRECISION,
    p95           DOUBLE PRECISION,
    mean          DOUBLE PRECISION,
    std           DOUBLE PRECISION,
    min_value     DOUBLE PRECISION,
    max_value     DOUBLE PRECISION,
    sample_size   INTEGER       NOT NULL,
    refreshed_at  TIMESTAMPTZ   DEFAULT NOW(),
    PRIMARY KEY (underlying, metric, window_label, tod_bucket)
);

CREATE INDEX IF NOT EXISTS idx_gex_historical_stats_lookup
    ON gex_historical_stats(underlying, metric, window_label);

-- =============================================================================
-- Max-pain daily OI snapshot (derived cache)
-- =============================================================================
-- /api/max-pain/current serves a per-day max-pain rollup from these tables
-- instead of running the heavy multi-CTE recompute inline.  The background
-- loop (src/api/main.py:_max_pain_refresh_loop ->
-- DatabaseManager.refresh_max_pain_snapshots ->
-- _refresh_max_pain_snapshot) upserts them off the request path; the
-- endpoint then reads them back as a pure cache hit.  Both are 100% derived
-- state — safe to TRUNCATE, the next refresh cycle rebuilds them.
--
-- max_pain_oi_snapshot holds one row per (symbol, as_of_date) with the
-- chain-wide max pain plus a JSON rollup of every expiration.  The
-- ON CONFLICT (symbol, as_of_date) upsert in _refresh_max_pain_snapshot
-- relies on the primary key below.  ``created_at`` / ``updated_at`` are
-- never named in the writer's INSERT column list (``updated_at`` is set
-- only in the DO UPDATE branch), so both rely on the column DEFAULT.
-- Column shape mirrors the table that has run in production since
-- 2026-03-04 (created out-of-band before this file tracked it): all
-- payload columns NOT NULL — the writer's ``WHERE max_pain IS NOT NULL``
-- filter and the ``underlying`` CROSS JOIN guarantee presence — plus the
-- (symbol, as_of_date DESC) index backing the endpoint's
-- ``ORDER BY as_of_date DESC LIMIT 1`` read.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS max_pain_oi_snapshot (
    symbol            VARCHAR(10)   NOT NULL,
    as_of_date        DATE          NOT NULL,
    source_timestamp  TIMESTAMPTZ   NOT NULL,
    underlying_price  NUMERIC(12, 4) NOT NULL,
    max_pain          NUMERIC(12, 4) NOT NULL,
    difference        NUMERIC(12, 4) NOT NULL,
    expirations       JSONB         NOT NULL DEFAULT '[]'::jsonb,
    created_at        TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, as_of_date)
);

CREATE INDEX IF NOT EXISTS idx_max_pain_oi_snapshot_symbol_date
    ON max_pain_oi_snapshot(symbol, as_of_date DESC);

-- max_pain_oi_snapshot_expiration is the same data flattened
-- one-row-per-expiration so get_max_pain_current can read it back without
-- re-parsing the JSON rollup.  ON CONFLICT (symbol, as_of_date,
-- expiration) in the sync step relies on this composite primary key, which
-- also covers the endpoint's ``WHERE symbol = $1 AND as_of_date = $2
-- ORDER BY expiration`` read.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS max_pain_oi_snapshot_expiration (
    symbol                      VARCHAR(10)   NOT NULL,
    as_of_date                  DATE          NOT NULL,
    source_timestamp            TIMESTAMPTZ   NOT NULL,
    expiration                  DATE          NOT NULL,
    max_pain                    NUMERIC(12, 4) NOT NULL,
    difference_from_underlying  NUMERIC(12, 4) NOT NULL,
    strikes                     JSONB         NOT NULL DEFAULT '[]'::jsonb,
    created_at                  TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, as_of_date, expiration)
);

CREATE INDEX IF NOT EXISTS idx_max_pain_oi_snapshot_exp_symbol_exp
    ON max_pain_oi_snapshot_expiration(symbol, as_of_date DESC, expiration);

-- =============================================================================
-- Market Tide intraday snapshots (derived cache)
-- =============================================================================
-- /api/flow/market-tide serves the cross-symbol options-flow/gamma composite
-- from this table instead of recomputing it inline on every request.  The
-- off-process refresher (src/tools/market_tide_refresh.py ->
-- DatabaseManager.write_market_tide_snapshots) upserts one row per
-- (window_minutes, snapshot_ts) every 5 minutes through the cash session and
-- freezes the final row at the 16:00 ET close; the backfill tool
-- (src/tools/market_tide_backfill.py) seeds previous sessions the same way.
-- The endpoint then reads the most recent row per window as a pure cache hit,
-- so the metric stays populated (never "insufficient_data") after the cash
-- close — users keep seeing the previous session frozen at its close.  100%
-- derived state: safe to TRUNCATE, the next refresh/backfill rebuilds it.
--
-- Only PUBLISHABLE readings are stored (participation >= 60%, score NOT NULL),
-- so the endpoint's "latest row" is always a real reading rather than a
-- withheld one.  ``snapshot_ts`` is the compute anchor floored to the 5-minute
-- bucket (frozen at the 16:00 ET close after the session ends), which makes a
-- re-run at the same bucket an idempotent upsert.  ``session_date`` is the ET
-- cash-session date of the anchor (session grouping / freeze).  ``source_ts``
-- is the true (un-floored) anchor for provenance.  ``payload`` is the full
-- MarketTideResponse JSON the endpoint returns verbatim.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS market_tide_snapshots (
    snapshot_ts       TIMESTAMPTZ      NOT NULL,
    window_minutes    SMALLINT         NOT NULL,
    session_date      DATE             NOT NULL,
    score             DOUBLE PRECISION,
    label             VARCHAR(32)      NOT NULL,
    participation_pct DOUBLE PRECISION NOT NULL,
    source_ts         TIMESTAMPTZ      NOT NULL,
    payload           JSONB            NOT NULL,
    created_at        TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_minutes, snapshot_ts)
);

-- Endpoint read: ``WHERE window_minutes = $1 ORDER BY snapshot_ts DESC
-- LIMIT 1`` is served directly by the primary key (equality on the leading
-- column + backward scan).  The session index backs per-session lookups
-- (e.g. "the close row for a given trading day") used by the backfill and
-- any future history view.
CREATE INDEX IF NOT EXISTS idx_market_tide_snapshots_session
    ON market_tide_snapshots(session_date, window_minutes, snapshot_ts DESC);

-- =============================================================================
-- Per-user API keys
-- =============================================================================
-- Long-lived API keys for individual users.  Keys are stored as SHA-256
-- hashes (the raw secret is shown to the operator exactly once at issuance
-- time); the short ``prefix`` is kept in clear so a key can be referenced in
-- logs and the admin CLI without exposing the secret.
--
-- ``user_id`` is a free-form identifier owned by the operator (email,
-- username, integration name, ...).  No FK; we deliberately don't model a
-- ``users`` table here — the keys table *is* the source of truth.
--
-- Provision keys with: ``python -m src.api.admin_keys create <user_id> --name <label>``
-- =============================================================================
CREATE TABLE IF NOT EXISTS api_keys (
    id              BIGSERIAL     PRIMARY KEY,
    user_id         VARCHAR(128)  NOT NULL,
    name            VARCHAR(128)  NOT NULL,
    key_hash        CHAR(64)      NOT NULL UNIQUE,
    prefix          VARCHAR(16)   NOT NULL,
    scopes          TEXT[]        NOT NULL DEFAULT ARRAY[]::TEXT[],
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    last_used_at    TIMESTAMPTZ,
    revoked_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_api_keys_user_id ON api_keys(user_id);
CREATE INDEX IF NOT EXISTS idx_api_keys_active_hash
    ON api_keys(key_hash) WHERE revoked_at IS NULL;

-- =============================================================================
-- Durable per-key API usage counters (for usage-based billing & quotas)
-- =============================================================================
-- One row per (UTC day, caller, key, end-user), holding that day's request
-- and error totals.  Populated by the in-process UsageMeter
-- (src/api/usage.py), which aggregates requests in memory and flushes them
-- here on an interval with an increment-UPSERT.  That merge
-- (request_count = request_count + EXCLUDED.request_count) means N API
-- workers each flushing their own slice sum correctly into one row, so the
-- table is the cross-worker source of truth for how much each customer used.
--
-- Dimensions:
--   * ``caller_user_id`` — the authenticated key's owner (the B2B account).
--   * ``caller_key_id``  — which of that owner's keys was used (0 when the
--                          request came in on the static break-glass key or
--                          anonymously); supports per-key rotation/attribution.
--   * ``end_user_id``    — the website-attributed end-user from
--                          X-End-User-Token ('-' when absent); supports
--                          per-seat (B2B2C) billing.
-- Absent dimensions use the sentinels '-'/0 (never NULL) so every row has a
-- well-defined composite primary key for the UPSERT to conflict on.
CREATE TABLE IF NOT EXISTS api_usage_daily (
    day             DATE          NOT NULL,
    caller_user_id  VARCHAR(128)  NOT NULL DEFAULT '-',
    caller_key_id   BIGINT        NOT NULL DEFAULT 0,
    end_user_id     VARCHAR(256)  NOT NULL DEFAULT '-',
    request_count   BIGINT        NOT NULL DEFAULT 0,
    error_count     BIGINT        NOT NULL DEFAULT 0,
    first_seen_at   TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    last_seen_at    TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (day, caller_user_id, caller_key_id, end_user_id)
);

-- Per-customer usage over time (billing rollups, dashboards).
CREATE INDEX IF NOT EXISTS idx_api_usage_daily_caller
    ON api_usage_daily(caller_user_id, day);

-- =============================================================================
-- Daily ATM IV history (for iv_rank computation)
-- =============================================================================
-- One row per (underlying, trading_date) holding that day's ATM call IV.
-- Powers the iv_rank percentile in the signals engine
-- (src/signals/unified_signal_engine.py).  Replaces an earlier in-engine
-- 30-day GROUP BY over option_chains that consistently exceeded the
-- pool-wide DB_STATEMENT_TIMEOUT_MS: option_chains is 26GB and a 30-day
-- slice scans ~25% of heap pages even with the best index, because
-- implied_volatility isn't in any index (heap fetch mandatory per row).
--
-- This table is ~30 rows per symbol; the iv_rank read is a sub-ms scalar.
--
-- Writer: src/analytics/main_engine.py (UPSERTs once per analytics cycle
-- for the current trading day; older days are immutable once the next
-- day's row is written).  Backfill: src/tools/daily_atm_iv_backfill.py
-- seeds 30 days of history once at deploy time.
--
-- ``sample_count`` records how many option_chains rows the aggregate was
-- built from — used to suppress days where the chain wasn't fully ingested
-- (e.g. half-day holidays, ingestion outages).
-- =============================================================================
CREATE TABLE IF NOT EXISTS daily_atm_iv (
    underlying      VARCHAR(10)    NOT NULL,
    trading_date    DATE           NOT NULL,
    atm_call_iv     NUMERIC(8, 6)  NOT NULL,
    spot_price      NUMERIC(12, 4) NOT NULL,
    sample_count    INTEGER        NOT NULL DEFAULT 0,
    source_timestamp TIMESTAMPTZ   NOT NULL,
    created_at      TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (underlying, trading_date)
);

CREATE INDEX IF NOT EXISTS idx_daily_atm_iv_underlying_date
    ON daily_atm_iv(underlying, trading_date DESC);

-- =============================================================================
-- Daily quoted-spread / liquidity history (Spread Monitor)
-- =============================================================================
-- One row per (underlying, trading_date, option_type) summarising how wide
-- that day's option markets were quoted.  ``option_type`` is 'C', 'P', or
-- 'A' for the blended chain — three rows per symbol per day.  Medians do not
-- combine, so the blended row is STORED rather than derived from the other
-- two at read time.
--
-- Why a rollup rather than a live query: the question the Spread Monitor
-- exists to answer is comparative — "spreads have gone bonkers RECENTLY" —
-- and answering it from option_chains means scanning every minute bucket of
-- every session in the window.  This table is ~3 rows per symbol per day and
-- the trailing-window read is a sub-ms scalar, the same trade daily_atm_iv
-- makes for iv_rank.
--
-- Writer: src/analytics/main_engine.py (`_store_daily_spread_stats`, UPSERTed
-- once per analytics cycle for the current trading day, gated to the cash
-- session for the same post-close-drift reason daily_atm_iv is).  Backfill:
-- src/tools/daily_spread_stats_backfill.py seeds history from the ~90 days of
-- option_chains already on disk.
--
-- SCOPE COLUMNS ARE LOAD-BEARING.  ``dte_max`` and ``moneyness_band_pct``
-- record the filter the row was computed under.  A trailing percentile is
-- only meaningful against rows measured the same way, so the API compares
-- like with like and a scope change starts a new comparable series instead
-- of silently corrupting the old one.
--
-- ``median_relative_spread_pct`` is the headline: quoted width as a share of
-- the option's own mid.  ``*_bps_underlying`` is width in basis points of the
-- index level, which is the only one of these that is comparable ACROSS
-- symbols (SPX near 6,800 and NDX near 25,000 are not on one dollar scale).
-- ``zero_bid_pct`` carries the failure that has no width at all: a contract
-- quoted 0.00 x 2.40 has no market, and counting those separately is what
-- stops a chain looking tighter as its wings go untradeable.
-- =============================================================================
CREATE TABLE IF NOT EXISTS daily_spread_stats (
    underlying                   VARCHAR(10)      NOT NULL,
    trading_date                 DATE             NOT NULL,
    option_type                  CHAR(1)          NOT NULL,
    spot_price                   NUMERIC(12, 4)   NOT NULL,
    dte_max                      SMALLINT         NOT NULL,
    moneyness_band_pct           DOUBLE PRECISION NOT NULL,
    contract_count               INTEGER          NOT NULL DEFAULT 0,
    tradable_count               INTEGER          NOT NULL DEFAULT 0,
    two_sided_pct                DOUBLE PRECISION NOT NULL DEFAULT 0,
    zero_bid_pct                 DOUBLE PRECISION NOT NULL DEFAULT 0,
    crossed_or_locked_pct        DOUBLE PRECISION NOT NULL DEFAULT 0,
    median_spread                DOUBLE PRECISION,
    median_relative_spread_pct   DOUBLE PRECISION,
    p90_relative_spread_pct      DOUBLE PRECISION,
    median_spread_bps_underlying DOUBLE PRECISION,
    p90_spread_bps_underlying    DOUBLE PRECISION,
    total_open_interest          BIGINT           NOT NULL DEFAULT 0,
    total_volume                 BIGINT           NOT NULL DEFAULT 0,
    source_timestamp             TIMESTAMPTZ      NOT NULL,
    created_at                   TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    updated_at                   TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (underlying, trading_date, option_type)
);

-- Trailing-window read: ``WHERE underlying = $1 AND option_type = $2
-- ORDER BY trading_date DESC LIMIT $3`` — served by the primary key's
-- leading equality plus a backward scan on this index.
CREATE INDEX IF NOT EXISTS idx_daily_spread_stats_lookup
    ON daily_spread_stats(underlying, option_type, trading_date DESC);

-- =============================================================================
-- Intraday spread surface history (Spread Surface vs History)
-- =============================================================================
-- daily_spread_stats answers "are puts wider than usual today" and nothing
-- more: one row per (symbol, trading_date, option_type), with dte_max and
-- moneyness_band_pct recorded as the scope it happened to be measured under
-- rather than as dimensions you can vary.
--
-- The surface view asks three questions that row cannot answer:
--
--   * is the deterioration AT THE MONEY or out in the wings?
--   * is it only 0DTE, or the whole term structure?
--   * is it unusual FOR THIS TIME OF DAY?  (0DTE at 15:45 is not 0DTE at
--     10:00, and ranking one against the other manufactures an anomaly)
--
-- So this table stores the SAME statistic -- computed by the same
-- src/analytics/spread_stats.py functions, never a second SQL
-- reimplementation -- at the granularity those questions are asked in.
--
-- SCOPE COLUMNS ARE THE PRIMARY KEY, and that is the point. A percentile is
-- only meaningful against rows measured the same way, so the filter a row was
-- computed under travels with it and the read path matches on it exactly:
--
--   dte_scope     'u0'/'u1'/'u7'/'u30'  cumulative universes (the page's
--                                        "0DTE only / Through 1 / 7 / 30")
--                 'b0'/'b1'/'b2_3'/'b4_7'/'b8_30'  disjoint buckets, for the
--                                        by-expiry ranking
--   band_pct      2 / 5 / 10            half-width of the moneyness band;
--                                        filters CONTRACTS before bucketing,
--                                        matching what the live page does
--   money_bucket  'all'                 the whole band (summary + ranking)
--                 'm:<low>:<high>'      one slice of it (the strike curve)
--   bucket_start_min  minutes past ET midnight on a 30-minute grid; the
--                     time-of-day bucket the observation belongs to
--
-- Writer: src/analytics/main_engine.py writes the current bucket each cycle
-- from the snapshot already in memory, so it costs no extra query. Backfill:
-- src/tools/spread_surface_backfill.py seeds history from option_chains.
--
-- 100% derived state: safe to TRUNCATE, the backfill rebuilds it. Roughly
-- 110 rows per (symbol, day, time bucket, option type) -- about 700k rows for
-- four symbols over a quarter, which is small enough that the trailing-window
-- read is an index range scan.
-- =============================================================================
CREATE TABLE IF NOT EXISTS spread_surface_stats (
    underlying                 VARCHAR(10)      NOT NULL,
    trading_date               DATE             NOT NULL,
    bucket_start_min           SMALLINT         NOT NULL,
    option_type                CHAR(1)          NOT NULL,
    dte_scope                  VARCHAR(8)       NOT NULL,
    band_pct                   REAL             NOT NULL,
    money_bucket               VARCHAR(20)      NOT NULL,
    spot_price                 NUMERIC(12, 4)   NOT NULL,
    contract_count             INTEGER          NOT NULL DEFAULT 0,
    tradable_count             INTEGER          NOT NULL DEFAULT 0,
    two_sided_pct              DOUBLE PRECISION NOT NULL DEFAULT 0,
    zero_bid_pct               DOUBLE PRECISION NOT NULL DEFAULT 0,
    crossed_or_locked_pct      DOUBLE PRECISION NOT NULL DEFAULT 0,
    median_relative_spread_pct DOUBLE PRECISION,
    p90_relative_spread_pct    DOUBLE PRECISION,
    median_spread              DOUBLE PRECISION,
    source_timestamp           TIMESTAMPTZ      NOT NULL,
    created_at                 TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    updated_at                 TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (underlying, trading_date, bucket_start_min, option_type,
                 dte_scope, band_pct, money_bucket)
);

-- The trailing-window read: every prior session's reading for ONE scope at
-- ONE time-of-day bucket. Leading equality on the scope columns with
-- trading_date trailing, so the window is a contiguous range scan rather than
-- a filter over the whole symbol.
CREATE INDEX IF NOT EXISTS idx_spread_surface_scope_window
    ON spread_surface_stats(underlying, option_type, dte_scope, band_pct,
                            money_bucket, bucket_start_min, trading_date DESC);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'spread_surface_stats_option_type_check'
    ) THEN
        ALTER TABLE spread_surface_stats
        ADD CONSTRAINT spread_surface_stats_option_type_check
        CHECK (option_type IN ('C', 'P'));
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'spread_surface_stats_bucket_min_check'
    ) THEN
        ALTER TABLE spread_surface_stats
        ADD CONSTRAINT spread_surface_stats_bucket_min_check
        CHECK (bucket_start_min BETWEEN 0 AND 1439);
    END IF;
END $$;

COMMENT ON TABLE spread_surface_stats IS
    'Intraday quoted-spread history at (moneyness bucket x DTE scope x band x time-of-day). Powers "Spread Surface vs History": the historical median/band per strike slice, the percentile per expiry bucket, and time-of-day-matched comparison. Same reduction as daily_spread_stats (src/analytics/spread_stats.py), finer granularity. Derived state; safe to TRUNCATE.';
COMMENT ON COLUMN spread_surface_stats.bucket_start_min IS
    'Minutes past ET midnight, floored to a 30-minute grid. 0DTE spreads at 15:45 behave nothing like 0DTE at 10:00, so a percentile that ranks one against the other reports an anomaly that is really just the clock.';
COMMENT ON COLUMN spread_surface_stats.money_bucket IS
    'Either all (the whole band) or m:<low>:<high> for one slice of it. Keyed by the edge values rather than an index so that inserting an edge cannot silently re-point historical rows at a different part of the surface.';
COMMENT ON COLUMN spread_surface_stats.band_pct IS
    'Half-width of the moneyness band the contracts were filtered to BEFORE bucketing -- the same order the live page applies, so a narrow-band curve describes exactly the contracts the narrow-band summary describes.';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'daily_spread_stats_option_type_check'
    ) THEN
        ALTER TABLE daily_spread_stats
        ADD CONSTRAINT daily_spread_stats_option_type_check
        CHECK (option_type IN ('C', 'P', 'A'));
    END IF;
END $$;

COMMENT ON TABLE daily_spread_stats IS
    'Daily quoted-spread / liquidity rollup per (underlying, trading_date, option_type). option_type ''A'' is the blended chain, stored rather than derived because medians do not combine. 100% derived state: safe to TRUNCATE, the backfill rebuilds it from option_chains.';
COMMENT ON COLUMN daily_spread_stats.median_relative_spread_pct IS
    'Median quoted width as a percentage of the option mid — 100 * (ask - bid) / mid. The headline "how much of the premium is the toll" number.';
COMMENT ON COLUMN daily_spread_stats.median_spread_bps_underlying IS
    'Median quoted width in basis points of the underlying level — 10000 * (ask - bid) / spot. The cross-symbol comparable measure.';
COMMENT ON COLUMN daily_spread_stats.contract_count IS
    'Contracts in scope for the row. Load-bearing, not diagnostic: a session below SPREAD_STATS_MIN_CONTRACTS is an ingestion outage rather than a quiet market, and both the writers and the trailing-percentile read exclude it -- a median over 21 contracts must not stand beside one over 684 in the distribution today is ranked against.';
COMMENT ON COLUMN daily_spread_stats.zero_bid_pct IS
    'Share of contracts quoted with an offer but no bid. These have NO width by construction and are excluded from every median here; the count is the liquidity failure a width statistic cannot express. UNLIKE every other column in this table it is a MEAN ACROSS THE SESSION, read back from spread_surface_stats, not a snapshot of the cycle that wrote the row: the no-bid share is near zero all morning and climbs into the close, so a single late sample recorded the time of day as much as the session and carried 2.5x-11x the session mean variance. See src/analytics/surface_store.session_zero_bid_means.';

-- =============================================================================
-- BACKTESTING PLATFORM (see docs/design/backtesting-platform.md)
--
-- Four tables power the customer-facing backtester:
--   * option_chains_archive — durable, retention-EXEMPT copy of the minute
--     option_chains rows a backtest needs. The DB-maintenance prune job that
--     enforces DATA_RETENTION_DAYS (src/config.py:569) MUST skip this table;
--     it is the only place chain history older than 90 days survives.
--   * backtest_runs    — one row per run (spec + status + summary).
--   * backtest_trades  — one simulated trade per row.
--   * backtest_equity  — the equity curve, one point per closed trade.
-- =============================================================================

-- Durable archive of minute option-chain rows. Same shape as option_chains
-- plus archived_at; written by the nightly backtest-archive job (Phase 1.5)
-- and read by the engine for windows that have aged past live retention.
CREATE TABLE IF NOT EXISTS option_chains_archive (
    option_symbol        VARCHAR(50)    NOT NULL,
    timestamp            TIMESTAMPTZ    NOT NULL,
    underlying           VARCHAR(10)    NOT NULL,
    strike               NUMERIC(12, 4) NOT NULL,
    expiration           DATE           NOT NULL,
    option_type          CHAR(1)        NOT NULL,
    last                 NUMERIC(12, 4),
    bid                  NUMERIC(12, 4),
    ask                  NUMERIC(12, 4),
    mid                  NUMERIC(12, 4),
    implied_volatility   NUMERIC(8, 6),
    delta                NUMERIC(8, 6),
    gamma                NUMERIC(10, 8),
    theta                NUMERIC(10, 6),
    vega                 NUMERIC(10, 6),
    charm                NUMERIC(16, 8),
    vanna                NUMERIC(16, 8),
    archived_at          TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (option_symbol, timestamp)
);

-- Second-order dealer-hedging greeks (Phase 2/deferral) for existing archives.
ALTER TABLE option_chains_archive ADD COLUMN IF NOT EXISTS charm NUMERIC(16, 8);
ALTER TABLE option_chains_archive ADD COLUMN IF NOT EXISTS vanna NUMERIC(16, 8);

CREATE INDEX IF NOT EXISTS idx_option_chains_archive_underlying_ts
    ON option_chains_archive(underlying, timestamp);

-- One row per backtest run. ``spec`` is the validated BacktestSpec the user
-- submitted; ``summary`` holds the aggregate statistics once complete.
CREATE TABLE IF NOT EXISTS backtest_runs (
    id            BIGSERIAL    PRIMARY KEY,
    end_user      VARCHAR(128),
    underlying    VARCHAR(10)  NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    start_date    DATE         NOT NULL,
    end_date      DATE         NOT NULL,
    patterns      TEXT[]       NOT NULL DEFAULT '{}',
    spec          JSONB        NOT NULL,
    status        VARCHAR(12)  NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    progress      DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    summary       JSONB,
    error         TEXT,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    started_at    TIMESTAMPTZ,
    completed_at  TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_backtest_runs_user_created
    ON backtest_runs(end_user, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_backtest_runs_status
    ON backtest_runs(status, created_at DESC);

-- Shareable run reports: a random token that makes a completed run's result
-- publicly viewable (the "prove it" link). Mirrors backtest_configs.share_token;
-- minted on demand, unique when present. (Idempotent add for existing DBs.)
ALTER TABLE backtest_runs ADD COLUMN IF NOT EXISTS share_token VARCHAR(32);
CREATE UNIQUE INDEX IF NOT EXISTS idx_backtest_runs_share_token
    ON backtest_runs(share_token) WHERE share_token IS NOT NULL;

-- One simulated trade per row. ``outcome`` mirrors the playbook backtest
-- harness vocabulary (target_hit / stop_hit / time_exit / no_fill / no_data).
CREATE TABLE IF NOT EXISTS backtest_trades (
    id             BIGSERIAL    PRIMARY KEY,
    run_id         BIGINT       NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
    seq            INTEGER      NOT NULL,
    pattern        VARCHAR(64)  NOT NULL,
    direction      VARCHAR(20)  NOT NULL,
    tier           VARCHAR(8)   NOT NULL,
    option_symbol  VARCHAR(50)  NOT NULL,
    option_type    CHAR(1)      NOT NULL,
    strike         NUMERIC(12, 4),
    expiration     DATE,
    entered_at     TIMESTAMPTZ  NOT NULL,
    exited_at      TIMESTAMPTZ,
    entry_premium  NUMERIC(12, 6) NOT NULL,
    exit_premium   NUMERIC(12, 6),
    contracts      INTEGER      NOT NULL,
    gross_pnl      NUMERIC(14, 4) NOT NULL DEFAULT 0,
    commission     NUMERIC(14, 4) NOT NULL DEFAULT 0,
    net_pnl        NUMERIC(14, 4) NOT NULL DEFAULT 0,
    return_pct     NUMERIC(12, 4),
    outcome        VARCHAR(16)  NOT NULL,
    mfe_pct        DOUBLE PRECISION,
    mae_pct        DOUBLE PRECISION,
    hold_minutes   INTEGER
);

CREATE INDEX IF NOT EXISTS idx_backtest_trades_run_seq
    ON backtest_trades(run_id, seq);

-- Multi-leg structures (Phase 4): ``structure`` names the shape
-- (single / vertical / strangle / condor / …) and ``legs`` is the full per-leg
-- breakdown (option_symbol, right, side, strike, expiration, qty). The flat
-- option_symbol/strike/expiration columns above keep the *primary* (first) leg
-- for the blotter; ``legs`` carries the rest. Added via ALTER for existing
-- installs.
ALTER TABLE backtest_trades ADD COLUMN IF NOT EXISTS structure VARCHAR(32) NOT NULL DEFAULT 'single';
ALTER TABLE backtest_trades ADD COLUMN IF NOT EXISTS legs JSONB NOT NULL DEFAULT '[]'::jsonb;
-- Net position greeks at entry (Phase 5b): delta in share-equivalents, vega in
-- dollars per vol-point; signed (long adds, short subtracts).
ALTER TABLE backtest_trades ADD COLUMN IF NOT EXISTS net_delta DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE backtest_trades ADD COLUMN IF NOT EXISTS net_vega DOUBLE PRECISION NOT NULL DEFAULT 0;

-- Equity curve: one point per closed trade, in chronological order.
CREATE TABLE IF NOT EXISTS backtest_equity (
    run_id        BIGINT       NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
    seq           INTEGER      NOT NULL,
    t             TIMESTAMPTZ  NOT NULL,
    equity        NUMERIC(16, 4) NOT NULL,
    drawdown_pct  DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    PRIMARY KEY (run_id, seq)
);

-- Saved & shareable backtest configurations (Phase 6). A config is just a
-- named, validated BacktestSpec the user can reload into the form or hand to
-- someone else. ``share_token`` is a random URL-safe id minted at creation;
-- anyone holding it can load the spec read-only (clone into their own form),
-- without being able to enumerate or mutate the owner's other configs.
CREATE TABLE IF NOT EXISTS backtest_configs (
    id            BIGSERIAL    PRIMARY KEY,
    end_user      VARCHAR(128),
    name          VARCHAR(120) NOT NULL,
    underlying    VARCHAR(10)  NOT NULL,
    spec          JSONB        NOT NULL,
    share_token   VARCHAR(32)  UNIQUE,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_backtest_configs_user_updated
    ON backtest_configs(end_user, updated_at DESC);

-- Parameter sweeps (Phase 6). A sweep runs one base BacktestSpec across the
-- Cartesian product of one or two parameter axes; each grid cell is a normal
-- ``backtest_runs`` row (so it reuses the engine, worker, and persistence) tied
-- back via ``sweep_id`` and tagged with its ``sweep_cell`` overrides. ``axes``
-- records the swept params and their value lists for rendering the grid.
CREATE TABLE IF NOT EXISTS backtest_sweeps (
    id            BIGSERIAL    PRIMARY KEY,
    end_user      VARCHAR(128),
    underlying    VARCHAR(10)  NOT NULL,
    base_spec     JSONB        NOT NULL,
    axes          JSONB        NOT NULL,
    n_cells       INTEGER      NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_backtest_sweeps_user_created
    ON backtest_sweeps(end_user, created_at DESC);

-- A run may belong to a sweep: ``sweep_id`` links it to its parent and
-- ``sweep_cell`` records the per-cell parameter overrides ({param: value}).
-- Standalone runs leave both NULL; the Recent Runs list filters those in.
ALTER TABLE backtest_runs ADD COLUMN IF NOT EXISTS sweep_id BIGINT
    REFERENCES backtest_sweeps(id) ON DELETE CASCADE;
ALTER TABLE backtest_runs ADD COLUMN IF NOT EXISTS sweep_cell JSONB;
CREATE INDEX IF NOT EXISTS idx_backtest_runs_sweep ON backtest_runs(sweep_id, id);

-- ============================================================================
-- TradeWorkz™ multi-bot signaled-trading engine
-- ============================================================================
--
-- Wipes the legacy single-portfolio Signaled Trade surface and replaces it
-- with a per-bot competition. Each bot owns its own capital sleeve, position
-- book, immutable trade blotter, equity curve, daily rollup metrics, and
-- online ML calibration state. Followers are tracked per (end_user, bot) so
-- entry/exit notifications can fan out only to opted-in users.
--
-- Everything under this header is idempotent: legacy DROPs are gated on
-- IF EXISTS, new CREATEs use IF NOT EXISTS, ALTERs use ADD COLUMN IF NOT
-- EXISTS. Re-running the file on a fresh DB or on a partially-migrated DB
-- both converge to the same target state.

-- 9.1 Legacy Signaled-Trade blotter tables STAY IN PLACE.
--
-- Earlier drafts of this block wiped signal_trades / portfolio_snapshots
-- / signal_action_cards CASCADE, then relied on the CREATE TABLE IF NOT
-- EXISTS higher up in this file to recreate them empty on the next apply.
-- That was wrong for two reasons:
--   (a) schema.sql is applied on every deploy, so the wipe kept firing
--       on every rollout — no help for the "one-time migration" intent.
--   (b) The legacy MSI signal engine (zerogex-oa-signals.service) still
--       writes signal_scores / signal_component_scores / signal_events
--       (which /signal-score and /advanced-signals consume) AND writes
--       signal_trades / signal_action_cards on the same tick. Every
--       between-deploy window the tables came back empty, but the wipe
--       reset them again on the next schema-apply, so the service
--       error-logged "relation signal_trades does not exist" ~200x/hour.
-- Fix: don't wipe. The tables persist and accept writes.
--
-- NEVER TRUNCATE signal_action_cards. It is customer-facing: every public
-- /cards/<id> permalink, the daily Scorecard, the customer backtester and the
-- Playbook's graded record (playbook_card_outcomes, which cascades from it)
-- all read it. A TRUNCATE on 2026-09-24 wiped the entire card history, and the
-- only way back was the RDS point-in-time backup: restore one to a new
-- instance, then `make playbook-restore-cards FROM=<instance>` copies the
-- missing Cards and grades back under their old ids. signal_trades and
-- portfolio_snapshots are internal (the old /trading-signals page is now
-- TradeWorkz) and can be cleared on their own if ever needed.

-- 9.2 Bot registry — every TradeWorkz bot the engine can run.
CREATE TABLE IF NOT EXISTS tw_bots (
    id              VARCHAR(64)  PRIMARY KEY,
    display_name    VARCHAR(96)  NOT NULL,
    strategy_class  VARCHAR(96)  NOT NULL,
    tier            VARCHAR(12)  NOT NULL DEFAULT '0DTE'
                     CHECK (tier IN ('0DTE','1DTE','swing')),
    direction_mode  VARCHAR(20)  NOT NULL DEFAULT 'context',
    universe        VARCHAR(64)  NOT NULL DEFAULT 'SPY',
    tagline         VARCHAR(240),
    description     TEXT,
    is_public       BOOLEAN      NOT NULL DEFAULT TRUE,
    enabled         BOOLEAN      NOT NULL DEFAULT TRUE,
    params          JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_tw_bots_enabled ON tw_bots(enabled, tier);
CREATE INDEX IF NOT EXISTS idx_tw_bots_public ON tw_bots(is_public, enabled);

-- 9.3 Per-bot capital sleeve (admin-owned, one row per bot). The engine
--     slices TRADEWORKZ_FLEET_CAPITAL evenly across enabled bots at
--     provisioning time; admins can then override individual sleeves.
CREATE TABLE IF NOT EXISTS tw_bot_capital (
    bot_id            VARCHAR(64)  PRIMARY KEY REFERENCES tw_bots(id) ON DELETE CASCADE,
    starting_capital  NUMERIC(14,2) NOT NULL,
    current_capital   NUMERIC(14,2) NOT NULL,
    peak_capital      NUMERIC(14,2) NOT NULL,
    max_heat_pct      DOUBLE PRECISION NOT NULL DEFAULT 0.06,
    kelly_fraction    DOUBLE PRECISION NOT NULL DEFAULT 0.50,
    daily_kill_pct    DOUBLE PRECISION NOT NULL DEFAULT 0.02,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 9.4 Open positions (fast lookup for per-tick reconcile). One row per
--     bot per open position; on close the row is deleted and a matching
--     immutable tw_trades row is written in the same transaction.
CREATE TABLE IF NOT EXISTS tw_positions (
    id                 BIGSERIAL PRIMARY KEY,
    bot_id             VARCHAR(64) NOT NULL REFERENCES tw_bots(id) ON DELETE CASCADE,
    underlying         VARCHAR(10) NOT NULL,
    opened_at          TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    direction          VARCHAR(10) NOT NULL CHECK (direction IN ('bullish','bearish','neutral')),
    strategy_type      VARCHAR(40) NOT NULL,
    legs               JSONB       NOT NULL,
    entry_price        NUMERIC(12,6) NOT NULL,
    current_price      NUMERIC(12,6) NOT NULL,
    quantity_open      INTEGER     NOT NULL,
    unrealized_pnl     NUMERIC(14,4) NOT NULL DEFAULT 0,
    stop_price         NUMERIC(12,6),
    target_price       NUMERIC(12,6),
    time_stop_at       TIMESTAMPTZ,
    min_hold_until     TIMESTAMPTZ,
    wall_ref_price     NUMERIC(12,6),
    wall_ref_side      VARCHAR(10),
    entry_conviction   DOUBLE PRECISION,
    components_at_entry JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS idx_tw_positions_bot_open ON tw_positions(bot_id, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_tw_positions_underlying ON tw_positions(underlying, opened_at DESC);

-- 9.4.1 Scale-out ladder state (see docs/design/tradeworkz-exit-strategy.md).
-- A position in profit is harvested in tranches: take 50% at T1 (entry+0.90*R),
-- 50% of the remainder at T2 (entry+1.5*R), and ride the final ~25% under an S2
-- floor (entry+0.75*R) plus a premium give-back trail. R = target_price -
-- entry_spot. The three prices are FROZEN at entry so a later config change
-- never moves an open position's geometry. Partial takes book realized to
-- realized_pnl_booked / exit_tranches on THIS row and do not write tw_trades or
-- move capital; the final close writes one size-weighted consolidated trade so
-- Invariant A holds by construction. All columns nullable/defaulted so existing
-- rows migrate cleanly; an unarmed position (ladder disabled, non-directional,
-- no target, or below the min-contract floor) leaves the price columns NULL and
-- behaves exactly as the pre-ladder single-target exit.
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS entry_spot NUMERIC(12,6);
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS quantity_initial INTEGER;
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS t1_trigger_price NUMERIC(12,6);
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS s2_stop_price NUMERIC(12,6);
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS target2_price NUMERIC(12,6);
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS scale_stage SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS high_water_mark NUMERIC(12,6);
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS realized_pnl_booked NUMERIC(14,4) NOT NULL DEFAULT 0;
ALTER TABLE tw_positions ADD COLUMN IF NOT EXISTS exit_tranches JSONB NOT NULL DEFAULT '[]'::jsonb;

-- 9.5 Immutable trade blotter — every closed round-trip. Never updated after
--     insert. Serves both the leaderboard aggregates and the per-bot ML
--     calibrator's rolling win-rate windows.
CREATE TABLE IF NOT EXISTS tw_trades (
    id                 BIGSERIAL PRIMARY KEY,
    bot_id             VARCHAR(64) NOT NULL REFERENCES tw_bots(id) ON DELETE CASCADE,
    underlying         VARCHAR(10) NOT NULL,
    opened_at          TIMESTAMPTZ NOT NULL,
    closed_at          TIMESTAMPTZ NOT NULL,
    direction          VARCHAR(10) NOT NULL,
    strategy_type      VARCHAR(40) NOT NULL,
    legs               JSONB       NOT NULL,
    entry_price        NUMERIC(12,6) NOT NULL,
    exit_price         NUMERIC(12,6) NOT NULL,
    quantity           INTEGER     NOT NULL,
    realized_pnl       NUMERIC(14,4) NOT NULL,
    pnl_percent        NUMERIC(12,4) NOT NULL,
    outcome            VARCHAR(12) NOT NULL CHECK (outcome IN ('win','loss','scratch')),
    close_reason       VARCHAR(32) NOT NULL,
    entry_conviction   DOUBLE PRECISION,
    components_at_entry JSONB NOT NULL DEFAULT '{}'::jsonb,
    components_at_exit  JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS idx_tw_trades_bot_closed ON tw_trades(bot_id, closed_at DESC);
CREATE INDEX IF NOT EXISTS idx_tw_trades_underlying_closed ON tw_trades(underlying, closed_at DESC);

-- 9.6 Per-bot equity curve — one row per bot per session. Cheap to render
--     as a sparkline (30-day window = 30 rows/bot) and cheap to write EOD.
CREATE TABLE IF NOT EXISTS tw_equity_curve_daily (
    bot_id         VARCHAR(64)  NOT NULL REFERENCES tw_bots(id) ON DELETE CASCADE,
    session_date   DATE         NOT NULL,
    starting_nav   NUMERIC(14,2) NOT NULL,
    ending_nav     NUMERIC(14,2) NOT NULL,
    realized_pnl   NUMERIC(14,4) NOT NULL,
    unrealized_pnl NUMERIC(14,4) NOT NULL,
    heat_pct       DOUBLE PRECISION NOT NULL DEFAULT 0,
    n_trades       INTEGER      NOT NULL DEFAULT 0,
    PRIMARY KEY (bot_id, session_date)
);
CREATE INDEX IF NOT EXISTS idx_tw_equity_curve_bot ON tw_equity_curve_daily(bot_id, session_date DESC);

-- 9.7 Daily rollup metrics used by the leaderboard's sortable columns.
CREATE TABLE IF NOT EXISTS tw_bot_metrics_daily (
    bot_id           VARCHAR(64) NOT NULL REFERENCES tw_bots(id) ON DELETE CASCADE,
    session_date     DATE        NOT NULL,
    trades_count     INTEGER     NOT NULL DEFAULT 0,
    wins             INTEGER     NOT NULL DEFAULT 0,
    losses           INTEGER     NOT NULL DEFAULT 0,
    win_rate         DOUBLE PRECISION,
    avg_win_pnl      DOUBLE PRECISION,
    avg_loss_pnl     DOUBLE PRECISION,
    profit_factor    DOUBLE PRECISION,
    sharpe_20d       DOUBLE PRECISION,
    max_drawdown_pct DOUBLE PRECISION,
    PRIMARY KEY (bot_id, session_date)
);

-- 9.8 ML calibration state. Each bot maintains an online logistic-regression
--     model over its own feature vector (conviction, wall proximity, GEX
--     regime, VIX regime, time-of-day). The weights column is a JSONB of
--     {feature_name: weight_value} — updated after each trade close by the
--     nightly (or configurable-cadence) calibration worker.
CREATE TABLE IF NOT EXISTS tw_ml_state (
    bot_id             VARCHAR(64)  PRIMARY KEY REFERENCES tw_bots(id) ON DELETE CASCADE,
    n_samples          INTEGER      NOT NULL DEFAULT 0,
    n_wins             INTEGER      NOT NULL DEFAULT 0,
    hit_rate           DOUBLE PRECISION,
    confidence_base    DOUBLE PRECISION NOT NULL DEFAULT 0.50,
    confidence_threshold DOUBLE PRECISION NOT NULL DEFAULT 0.55,
    size_multiplier    DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    weights            JSONB        NOT NULL DEFAULT '{}'::jsonb,
    feature_mean       JSONB        NOT NULL DEFAULT '{}'::jsonb,
    feature_var        JSONB        NOT NULL DEFAULT '{}'::jsonb,
    last_win_rate_7d   DOUBLE PRECISION,
    last_win_rate_30d  DOUBLE PRECISION,
    last_profit_factor DOUBLE PRECISION,
    computed_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- 9.9 Followers — one row per (end_user, bot) opt-in. Mirrors the
--     backtest_configs end_user attribution pattern.
CREATE TABLE IF NOT EXISTS tw_bot_followers (
    end_user       VARCHAR(128) NOT NULL,
    bot_id         VARCHAR(64)  NOT NULL REFERENCES tw_bots(id) ON DELETE CASCADE,
    followed_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    channels       JSONB        NOT NULL DEFAULT '{"in_app":true}'::jsonb,
    min_confidence DOUBLE PRECISION DEFAULT 0.0,
    PRIMARY KEY (end_user, bot_id)
);
CREATE INDEX IF NOT EXISTS idx_tw_bot_followers_bot ON tw_bot_followers(bot_id, followed_at DESC);
CREATE INDEX IF NOT EXISTS idx_tw_bot_followers_user ON tw_bot_followers(end_user, followed_at DESC);

-- 9.10 Notifications log — delivery audit trail for entry/exit/adjust events.
CREATE TABLE IF NOT EXISTS tw_notifications_log (
    id           BIGSERIAL PRIMARY KEY,
    end_user     VARCHAR(128) NOT NULL,
    bot_id       VARCHAR(64)  NOT NULL REFERENCES tw_bots(id) ON DELETE CASCADE,
    event_type   VARCHAR(24)  NOT NULL,
    trade_id     BIGINT       REFERENCES tw_trades(id) ON DELETE SET NULL,
    position_id  BIGINT,
    channel      VARCHAR(16)  NOT NULL,
    status       VARCHAR(16)  NOT NULL,
    payload      JSONB        NOT NULL,
    error        TEXT,
    sent_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_tw_notifications_user_sent ON tw_notifications_log(end_user, sent_at DESC);
CREATE INDEX IF NOT EXISTS idx_tw_notifications_bot_sent ON tw_notifications_log(bot_id, sent_at DESC);

-- 9.11 Change log — dated engine/strategy inflection points, surfaced as
--      annotations on the performance-trend chart so a change and the curve
--      bending after it line up visually (see /tradeworkz/performance-trend).
--      Seeded below with the known inflections; add more via SQL as they ship.
CREATE TABLE IF NOT EXISTS tw_change_log (
    id           BIGSERIAL    PRIMARY KEY,
    change_date  DATE         NOT NULL,
    label        VARCHAR(120) NOT NULL,
    detail       TEXT,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (change_date, label)
);
CREATE INDEX IF NOT EXISTS idx_tw_change_log_date ON tw_change_log(change_date);

-- Initial seed (idempotent). Edit/extend as changes ship.
INSERT INTO tw_change_log (change_date, label, detail) VALUES
    ('2026-08-04', 'Exit ladder + condor rework + gates',
     'Scale-out ladder live; iron condor credit rework + max-loss sizing; reversion trend gate; fused trade_bias veto (floor 30).'),
    ('2026-08-05', 'Disabled-bot settlement + force-settle',
     'Engine manages/settles open positions of disabled bots; unpriceable 0DTE past time_stop force-settles; full fleet re-enabled.')
ON CONFLICT (change_date, label) DO NOTHING;

-- ============================================================================
-- daily_forecast (Phase 3: Gamma Forecast Card + 4 PM Receipt)
-- ============================================================================
-- One row per trading day per symbol. The morning writer fills the OPEN_*
-- columns at 07:00 ET and computes content_hash from the canonical payload;
-- the row is then immutable for that day (the writer refuses to overwrite
-- via the (symbol, date) primary key). The receipt writer fills the
-- RECEIPT_* columns at 16:05 ET from the day's actual session OHLC; the
-- immutability trigger prevents any later UPDATE from rewriting either
-- block. The schema deliberately mirrors what the public /forecast/{date}
-- page renders so the receipt is a faithful, falsifiable diff against the
-- morning's commitment — no quiet retroactive edits possible.

CREATE TABLE IF NOT EXISTS daily_forecast (
    symbol              VARCHAR(10) NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    date                DATE        NOT NULL,
    -- Morning snapshot — written at 07:00 ET, immutable thereafter.
    open_ts             TIMESTAMPTZ NOT NULL,
    open_spot           NUMERIC(12,4) NOT NULL,
    call_wall           NUMERIC(12,4),
    put_wall            NUMERIC(12,4),
    gamma_flip          NUMERIC(12,4),
    open_msi            NUMERIC(8,4),
    regime              VARCHAR(32) NOT NULL,  -- 'long_gamma' | 'short_gamma' | 'transition'
    projected_low       NUMERIC(12,4) NOT NULL,
    projected_high      NUMERIC(12,4) NOT NULL,
    projected_close     NUMERIC(12,4),
    pin_strike          NUMERIC(12,4),
    pin_tolerance       NUMERIC(10,4),          -- v1.2+: dynamic per-symbol pin threshold
    flagship_setup      JSONB,                 -- Playbook Action Card or null
    range_model         VARCHAR(32) NOT NULL,  -- e.g. 'heuristic_v1', 'heuristic_v1_2', 'quantile_v1'
    content_hash        TEXT        NOT NULL,
    -- v1.2 extension: raw-vs-corrected snapshots + input signals so we
    -- can grade both the heuristic AND the Layer-2 correction layer
    -- separately when receipts land.
    raw_projected_low   NUMERIC(12,4),
    raw_projected_high  NUMERIC(12,4),
    raw_pin_strike      NUMERIC(12,4),
    -- Snapshot of the v1.2 signal inputs (VIX/VXN, IV rank, ATR, top gamma
    -- nodes, calendar flags) + the calibration scalars applied at write
    -- time. JSONB so we can evolve the shape without another migration
    -- while receipts are still being collected.
    forecast_inputs     JSONB,
    -- v1.3: VIX-normalized chop/trend threshold captured at write time.
    -- Immutable — the receipt grader uses this specific number so a VIX
    -- shift between morning and close doesn't rewrite the grading rule.
    regime_move_threshold NUMERIC(8,6),
    -- v1.4 reframe: the gradeable claims that replace the pin/regime tiles on
    -- the card. ``regime`` above is retained (it conditions these) but is no
    -- longer surfaced as a headline claim. None of these forecast direction.
    expected_vol_state  VARCHAR(16),   -- 'compression' | 'normal' | 'expansion'
    expected_vol_ratio  NUMERIC(6,4),  -- predicted realized range / implied 1-day move
    implied_move        NUMERIC(12,4), -- VIX-implied 1-day $ move; the grader denominator
    flip_cross_prob     NUMERIC(5,4),  -- P(spot crosses the gamma flip today)
    level_touch_probs   JSONB,         -- {"call_wall": p, "put_wall": p} committed touch odds
    gravity_center      NUMERIC(12,4), -- max-gamma strike (long-gamma pull center; informational)
    -- Receipt — written at 16:05 ET, never rewritten.
    receipt_ts          TIMESTAMPTZ,
    actual_low          NUMERIC(12,4),
    actual_high         NUMERIC(12,4),
    actual_close        NUMERIC(12,4),
    range_respected     BOOLEAN,
    pin_hit             BOOLEAN,
    regime_correct      BOOLEAN,
    -- v1.2: independent verdicts on the raw (pre-correction) forecast so
    -- the calibration cron can compare correction effectiveness.
    raw_range_respected BOOLEAN,
    raw_pin_hit         BOOLEAN,
    setup_outcome       JSONB,
    -- v1.4 receipt verdicts for the new claims, graded on magnitude not
    -- direction. realized_vol_ratio = (actual_high - actual_low) / implied_move.
    realized_vol_ratio   NUMERIC(6,4),
    vol_state_correct    BOOLEAN,       -- realized volatility bucket == committed expected_vol_state
    flip_crossed         BOOLEAN,       -- did spot cross the committed gamma flip intraday
    level_touch_outcomes JSONB,         -- {"call_wall": bool, "put_wall": bool, "gamma_flip": bool}
    levels_brier         NUMERIC(6,4),  -- mean Brier score across the committed level/flip probabilities
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, date)
);

-- Idempotent additive migration for pre-v1.2 databases where daily_forecast
-- already exists without the extended columns. IF NOT EXISTS is 12+.
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS pin_tolerance       NUMERIC(10,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS raw_projected_low   NUMERIC(12,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS raw_projected_high  NUMERIC(12,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS raw_pin_strike      NUMERIC(12,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS forecast_inputs     JSONB;
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS raw_range_respected BOOLEAN;
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS raw_pin_hit         BOOLEAN;
-- v1.3: VIX-normalized regime threshold captured at write time so the
-- receipt grader uses the SAME threshold the morning writer committed to
-- (not whatever the current VIX happens to be at 4 PM).  A NULL value on
-- legacy pre-v1.3 rows falls back to the caller default in the grader.
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS regime_move_threshold NUMERIC(8,6);
-- v1.4 reframe columns (gradeable vol + level-odds claims).
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS expected_vol_state   VARCHAR(16);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS expected_vol_ratio   NUMERIC(6,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS implied_move         NUMERIC(12,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS flip_cross_prob      NUMERIC(5,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS level_touch_probs    JSONB;
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS gravity_center       NUMERIC(12,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS realized_vol_ratio   NUMERIC(6,4);
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS vol_state_correct    BOOLEAN;
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS flip_crossed         BOOLEAN;
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS level_touch_outcomes JSONB;
ALTER TABLE daily_forecast ADD COLUMN IF NOT EXISTS levels_brier         NUMERIC(6,4);

CREATE INDEX IF NOT EXISTS idx_daily_forecast_date_desc
    ON daily_forecast(date DESC);
CREATE INDEX IF NOT EXISTS idx_daily_forecast_symbol_date_desc
    ON daily_forecast(symbol, date DESC);

-- Immutability: the morning snapshot is set once on INSERT and the receipt
-- is set once when the morning row exists. Any UPDATE that tries to change
-- a non-null morning column to a different value — or a non-null receipt
-- column to a different value — raises. Allows NULL → value transitions
-- (the receipt-write path) but rejects value → value' rewrites.
CREATE OR REPLACE FUNCTION enforce_daily_forecast_immutability()
RETURNS TRIGGER AS $$
BEGIN
    -- Morning columns are immutable after the initial INSERT.
    IF OLD.open_ts          IS NOT NULL AND NEW.open_ts          IS DISTINCT FROM OLD.open_ts          THEN RAISE EXCEPTION 'daily_forecast.open_ts is immutable'; END IF;
    IF OLD.open_spot        IS NOT NULL AND NEW.open_spot        IS DISTINCT FROM OLD.open_spot        THEN RAISE EXCEPTION 'daily_forecast.open_spot is immutable'; END IF;
    IF OLD.projected_low    IS NOT NULL AND NEW.projected_low    IS DISTINCT FROM OLD.projected_low    THEN RAISE EXCEPTION 'daily_forecast.projected_low is immutable'; END IF;
    IF OLD.projected_high   IS NOT NULL AND NEW.projected_high   IS DISTINCT FROM OLD.projected_high   THEN RAISE EXCEPTION 'daily_forecast.projected_high is immutable'; END IF;
    IF OLD.regime           IS NOT NULL AND NEW.regime           IS DISTINCT FROM OLD.regime           THEN RAISE EXCEPTION 'daily_forecast.regime is immutable'; END IF;
    IF OLD.content_hash     IS NOT NULL AND NEW.content_hash     IS DISTINCT FROM OLD.content_hash     THEN RAISE EXCEPTION 'daily_forecast.content_hash is immutable'; END IF;
    -- v1.2 raw predictions are equally immutable — they're the "before
    -- correction" claim we grade separately from the corrected forecast.
    IF OLD.raw_projected_low  IS NOT NULL AND NEW.raw_projected_low  IS DISTINCT FROM OLD.raw_projected_low  THEN RAISE EXCEPTION 'daily_forecast.raw_projected_low is immutable'; END IF;
    IF OLD.raw_projected_high IS NOT NULL AND NEW.raw_projected_high IS DISTINCT FROM OLD.raw_projected_high THEN RAISE EXCEPTION 'daily_forecast.raw_projected_high is immutable'; END IF;
    IF OLD.forecast_inputs    IS NOT NULL AND NEW.forecast_inputs    IS DISTINCT FROM OLD.forecast_inputs    THEN RAISE EXCEPTION 'daily_forecast.forecast_inputs is immutable'; END IF;
    IF OLD.regime_move_threshold IS NOT NULL AND NEW.regime_move_threshold IS DISTINCT FROM OLD.regime_move_threshold THEN RAISE EXCEPTION 'daily_forecast.regime_move_threshold is immutable'; END IF;
    -- v1.4 committed claims are equally immutable once written.
    IF OLD.expected_vol_state IS NOT NULL AND NEW.expected_vol_state IS DISTINCT FROM OLD.expected_vol_state THEN RAISE EXCEPTION 'daily_forecast.expected_vol_state is immutable'; END IF;
    IF OLD.expected_vol_ratio IS NOT NULL AND NEW.expected_vol_ratio IS DISTINCT FROM OLD.expected_vol_ratio THEN RAISE EXCEPTION 'daily_forecast.expected_vol_ratio is immutable'; END IF;
    IF OLD.implied_move       IS NOT NULL AND NEW.implied_move       IS DISTINCT FROM OLD.implied_move       THEN RAISE EXCEPTION 'daily_forecast.implied_move is immutable'; END IF;
    IF OLD.level_touch_probs  IS NOT NULL AND NEW.level_touch_probs  IS DISTINCT FROM OLD.level_touch_probs  THEN RAISE EXCEPTION 'daily_forecast.level_touch_probs is immutable'; END IF;
    -- Receipt columns are immutable once written.
    IF OLD.receipt_ts       IS NOT NULL AND NEW.receipt_ts       IS DISTINCT FROM OLD.receipt_ts       THEN RAISE EXCEPTION 'daily_forecast.receipt_ts is immutable once set'; END IF;
    IF OLD.actual_close     IS NOT NULL AND NEW.actual_close     IS DISTINCT FROM OLD.actual_close     THEN RAISE EXCEPTION 'daily_forecast.actual_close is immutable once set'; END IF;
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS daily_forecast_immutable ON daily_forecast;
CREATE TRIGGER daily_forecast_immutable
    BEFORE UPDATE ON daily_forecast
    FOR EACH ROW
    EXECUTE FUNCTION enforce_daily_forecast_immutability();

-- ============================================================================
-- forecast_calibration_state (Phase 3.5: Layer 2 online correction)
-- ============================================================================
-- One row per symbol. Nightly job (forecast_calibrate) reads the trailing-20
-- receipts and shifts these scalars with a small learning rate so the
-- writer's Layer 1 output gets corrected before it goes into daily_forecast.
--
-- These are Bayesian residual corrections around the heuristic:
--   * band_width_mult:   scale factor on both half-bands (widen if the
--                        band has been getting broken too often)
--   * pin_tolerance_mult: scale factor on the pin-strike tolerance
--   * upside_lean:       additive tilt of the upper band; positive
--                        widens upside, negative tightens (range ±0.20)
--   * downside_lean:     additive tilt of the lower band, same range
--   * vol_range_basis_mult: re-centers the expected-range denominator used to
--                        grade the vol call.  A normal day's range is
--                        √(8/π)·implied × this scalar; the cron drifts it
--                        toward the symbol's trailing median realized range so
--                        the variance-risk premium is learned, not assumed.
--
-- Bounds are enforced in Python (calibration cron clamps before writing);
-- the schema just provides the storage + audit trail.
--
-- Not immutable: the whole point is that this table is rewritten each night.
CREATE TABLE IF NOT EXISTS forecast_calibration_state (
    symbol                  VARCHAR(10) PRIMARY KEY REFERENCES symbols(symbol) ON DELETE CASCADE,
    band_width_mult         NUMERIC(6,4) NOT NULL DEFAULT 1.0,
    pin_tolerance_mult      NUMERIC(6,4) NOT NULL DEFAULT 1.0,
    upside_lean             NUMERIC(6,4) NOT NULL DEFAULT 0.0,
    downside_lean           NUMERIC(6,4) NOT NULL DEFAULT 0.0,
    vol_range_basis_mult    NUMERIC(6,4) NOT NULL DEFAULT 1.0,
    -- Bookkeeping so we know how much data backed the current scalars
    -- and can trace the last update.  n_receipts_used tells the writer
    -- whether the corrections are "cold" (too few labels; apply
    -- conservatively) or "warm" (enough data to trust).
    n_receipts_used         INTEGER      NOT NULL DEFAULT 0,
    last_calibrated_ts      TIMESTAMPTZ,
    last_calibrated_summary JSONB,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Additive migration for pre-existing calibration tables: the vol-range basis
-- scalar was introduced with the range/σ grading fix.  DEFAULT 1.0 means an
-- un-migrated symbol grades on the pure Parkinson constant until the cron
-- learns its empirical center — a safe no-op, not a behavior change.
ALTER TABLE forecast_calibration_state
    ADD COLUMN IF NOT EXISTS vol_range_basis_mult NUMERIC(6,4) NOT NULL DEFAULT 1.0;

CREATE OR REPLACE FUNCTION touch_forecast_calibration_state()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS forecast_calibration_state_touch ON forecast_calibration_state;
CREATE TRIGGER forecast_calibration_state_touch
    BEFORE UPDATE ON forecast_calibration_state
    FOR EACH ROW
    EXECUTE FUNCTION touch_forecast_calibration_state();

-- ============================================================================
-- intraday_forecast (Phase 4: the re-anchored cone)
-- ============================================================================
-- ``daily_forecast`` commits one band before the open and grades it at 16:05.
-- This table is its intraday counterpart: every 15 minutes from 09:45 to
-- 15:30 ET the cone writer re-anchors on the current bar, re-reads the
-- current dealer surface, and commits a band + hold probability for each
-- horizon that can still complete before the bell.
--
-- GRAIN is one row per (symbol, forecast_ts, horizon_min) — one row, one
-- falsifiable claim.  Horizons are NOT packed into a JSONB blob on a shared
-- row: each is graded independently, and the reliability table buckets
-- across horizons, so they need to be joinable and indexable individually.
--
-- The same immutability discipline as daily_forecast, for the same reason.
-- A cone that re-forecasts intraday is exactly the kind of claim that would
-- be trivial to quietly improve after the fact — nudge an 11:00 band at
-- 12:30 once the tape has shown its hand and the track record becomes
-- fiction.  The trigger below makes that impossible at the storage layer
-- rather than by convention: committed columns are write-once, receipt
-- columns are write-once, and NULL -> value is the only legal transition.
--
-- ``band_low``/``band_high``/``sigma`` are stored exactly as published, and
-- ``hold_prob`` is computed from those rounded values (see
-- intraday_cone_model.compute_cone), so anyone can recompute the published
-- probability from the published band and reproduce it to the digit.

CREATE TABLE IF NOT EXISTS intraday_forecast (
    symbol          VARCHAR(10) NOT NULL REFERENCES symbols(symbol) ON DELETE CASCADE,
    session_date    DATE        NOT NULL,
    forecast_ts     TIMESTAMPTZ NOT NULL,
    horizon_min     SMALLINT    NOT NULL,
    -- When this claim matures.  Stored rather than derived so a grader can
    -- find due rows with an index scan instead of recomputing every row.
    target_ts       TIMESTAMPTZ NOT NULL,

    -- The commitment — immutable once written.
    anchor_spot     NUMERIC(12,4) NOT NULL,
    band_low        NUMERIC(12,4) NOT NULL,
    band_high       NUMERIC(12,4) NOT NULL,
    hold_prob       NUMERIC(5,4),
    sigma           NUMERIC(12,4) NOT NULL,

    -- The surface this cone was conditioned on, snapshotted at the fire.
    -- Kept per-row because the walls migrate through a session: a 10:00 cone
    -- and a 14:00 cone are conditioned on genuinely different structure, and
    -- grading either against "the day's levels" would grade the wrong claim.
    call_wall       NUMERIC(12,4),
    put_wall        NUMERIC(12,4),
    gamma_flip      NUMERIC(12,4),
    net_gex_at_spot NUMERIC(20,4),
    daily_sigma     NUMERIC(12,4),
    gamma_mult      NUMERIC(6,4),
    elapsed_min     SMALLINT,
    -- What the cone assumed about today's volatility, and where that came
    -- from ('measured' = median of prior graded sessions, 'committed' = the
    -- morning forecast's prediction, 'none' = no claim). Stored because
    -- twice the only way to establish what this model actually did was to
    -- invert the published bands by hand.
    vol_ratio_applied NUMERIC(6,4),
    vol_ratio_source  VARCHAR(16),

    model_version   VARCHAR(32) NOT NULL,
    content_hash    TEXT        NOT NULL,

    -- Receipt — written once the horizon matures, never rewritten.
    graded_at       TIMESTAMPTZ,
    -- Extremes over the OPEN interval (forecast_ts, target_ts].  The anchor
    -- bar is excluded: spot starts inside its own band by construction, so
    -- including it could only ever flatter the verdict.
    window_low      NUMERIC(12,4),
    window_high     NUMERIC(12,4),
    held            BOOLEAN,
    brier           NUMERIC(8,6),

    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, forecast_ts, horizon_min)
);

-- The grader's working set: claims that have matured but carry no verdict.
ALTER TABLE intraday_forecast ADD COLUMN IF NOT EXISTS vol_ratio_applied NUMERIC(6,4);
ALTER TABLE intraday_forecast ADD COLUMN IF NOT EXISTS vol_ratio_source  VARCHAR(16);

CREATE INDEX IF NOT EXISTS idx_intraday_forecast_ungraded
    ON intraday_forecast(target_ts)
    WHERE graded_at IS NULL;

-- The page's working set: one session's cones, newest fire first.
CREATE INDEX IF NOT EXISTS idx_intraday_forecast_session
    ON intraday_forecast(symbol, session_date, forecast_ts DESC);

-- The reliability table scans graded rows by horizon across many sessions.
CREATE INDEX IF NOT EXISTS idx_intraday_forecast_graded
    ON intraday_forecast(symbol, horizon_min, session_date DESC)
    WHERE graded_at IS NOT NULL;

-- Immutability: mirrors enforce_daily_forecast_immutability.  Committed
-- columns are set once on INSERT; receipt columns are set once when the
-- horizon matures.  NULL -> value is allowed (the grading path); any
-- value -> value' rewrite raises.
CREATE OR REPLACE FUNCTION enforce_intraday_forecast_immutability()
RETURNS TRIGGER AS $$
BEGIN
    IF OLD.anchor_spot IS NOT NULL AND NEW.anchor_spot IS DISTINCT FROM OLD.anchor_spot THEN RAISE EXCEPTION 'intraday_forecast.anchor_spot is immutable'; END IF;
    IF OLD.band_low    IS NOT NULL AND NEW.band_low    IS DISTINCT FROM OLD.band_low    THEN RAISE EXCEPTION 'intraday_forecast.band_low is immutable'; END IF;
    IF OLD.band_high   IS NOT NULL AND NEW.band_high   IS DISTINCT FROM OLD.band_high   THEN RAISE EXCEPTION 'intraday_forecast.band_high is immutable'; END IF;
    IF OLD.hold_prob   IS NOT NULL AND NEW.hold_prob   IS DISTINCT FROM OLD.hold_prob   THEN RAISE EXCEPTION 'intraday_forecast.hold_prob is immutable'; END IF;
    IF OLD.sigma       IS NOT NULL AND NEW.sigma       IS DISTINCT FROM OLD.sigma       THEN RAISE EXCEPTION 'intraday_forecast.sigma is immutable'; END IF;
    IF OLD.target_ts   IS NOT NULL AND NEW.target_ts   IS DISTINCT FROM OLD.target_ts   THEN RAISE EXCEPTION 'intraday_forecast.target_ts is immutable'; END IF;
    IF OLD.content_hash IS NOT NULL AND NEW.content_hash IS DISTINCT FROM OLD.content_hash THEN RAISE EXCEPTION 'intraday_forecast.content_hash is immutable'; END IF;
    -- Receipt columns are immutable once written.
    IF OLD.graded_at   IS NOT NULL AND NEW.graded_at   IS DISTINCT FROM OLD.graded_at   THEN RAISE EXCEPTION 'intraday_forecast.graded_at is immutable once set'; END IF;
    IF OLD.window_low  IS NOT NULL AND NEW.window_low  IS DISTINCT FROM OLD.window_low  THEN RAISE EXCEPTION 'intraday_forecast.window_low is immutable once set'; END IF;
    IF OLD.window_high IS NOT NULL AND NEW.window_high IS DISTINCT FROM OLD.window_high THEN RAISE EXCEPTION 'intraday_forecast.window_high is immutable once set'; END IF;
    IF OLD.held        IS NOT NULL AND NEW.held        IS DISTINCT FROM OLD.held        THEN RAISE EXCEPTION 'intraday_forecast.held is immutable once set'; END IF;
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS intraday_forecast_immutable ON intraday_forecast;
CREATE TRIGGER intraday_forecast_immutable
    BEFORE UPDATE ON intraday_forecast
    FOR EACH ROW
    EXECUTE FUNCTION enforce_intraday_forecast_immutability();


-- =============================================================================
-- Gamma Regime Shift — one stored read per session
-- =============================================================================
-- The Gamma Shift page answers "what changed, and what does it mean?".  The
-- meaning half is two scores (see src/analytics/regime_shift.py):
--
--   lean_raw       supportive (+) vs capping (-) — WHERE the change landed
--                  relative to spot.  A build below spot is a floor; the
--                  identical build above spot is a ceiling.
--   stability_raw  vol-suppressing (+) vs vol-amplifying (-) — how much
--                  dealer gamma NEAR SPOT moved, signed.
--
-- Both are stored RAW (dollar GEX per 1%, never clamped) because the z-score
-- denominator is the trailing standard deviation of these very columns:
-- storing a normalized value would freeze each row against whatever history
-- existed the day it was written, and a later backfill could never repair it.
-- The z / state / magnitude columns alongside them are the read AS OF the
-- last write, kept for cheap history rendering; anything that needs a
-- currently-correct z recomputes it from the raw column against the trailing
-- window.
--
-- Grain is one row per (underlying, session_date), upserted through the day
-- by src/tools/regime_session_refresh.py with the SINCE-OPEN read.  So
-- today's row always answers "how has today gone so far" and, once the
-- session closes and the refresh stops finding new data, it freezes into
-- "what that session was" — which is exactly what the history strip renders.
-- Backfilling is idempotent: the upsert is keyed on the grain and every
-- column is recomputed from gex_by_strike / gex_summary, which are immutable
-- once written.
--
-- The rolloff_* columns record how much dealer gamma was sitting in the
-- nearest expiration at the time of the read.  They live here rather than in
-- their own table because "is tonight's roll-off large?" is answered by the
-- percentile of rolloff_share against these same trailing rows — one table,
-- one trailing window, both questions.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gex_regime_session (
    underlying VARCHAR(10) NOT NULL,
    session_date DATE NOT NULL,

    -- The two snapshots the read differenced.  open_ts is the session-open
    -- anchor; close_ts is the freshest snapshot at write time (so it walks
    -- forward through the day and stops at the last one of the session).
    open_ts TIMESTAMPTZ,
    close_ts TIMESTAMPTZ,
    spot_open DOUBLE PRECISION,
    spot_close DOUBLE PRECISION,

    -- Raw two-axis scores + the unweighted totals behind the headline.
    lean_raw DOUBLE PRECISION,
    stability_raw DOUBLE PRECISION,
    net_shift DOUBLE PRECISION,
    gross_shift DOUBLE PRECISION,
    -- Kernel width used, in price units.  Persisted so a read can be audited
    -- (or recomputed) even after the default changes.
    sigma_price DOUBLE PRECISION,

    -- The classified read as of the last write.
    lean_z DOUBLE PRECISION,
    stability_z DOUBLE PRECISION,
    magnitude DOUBLE PRECISION,
    -- FIRMING | CAPPING | FRAGILE_BID | DETERIORATING | QUIET
    state TEXT,
    -- 'trailing' once there are enough stored sessions to trust their stdev,
    -- 'proxy' while bootstrapping off gex_historical_stats, 'none' when
    -- neither is available (the read then renders without a magnitude claim).
    normalization TEXT,

    -- Narrowest contiguous strike run carrying most of the change.
    -- band_resolved is false when the change is too diffuse to name a level;
    -- consumers must not quote low/high as a band in that case.
    band_low NUMERIC(12, 4),
    band_high NUMERIC(12, 4),
    band_share DOUBLE PRECISION,
    band_resolved BOOLEAN,

    -- Dealer gamma sitting in the nearest expiration at close_ts.
    -- rolloff_share is measured on ABSOLUTE gamma: a tranche that nets to
    -- zero because a call wall offsets a put wall is still a large tranche,
    -- because all of it leaves at the close.
    rolloff_expiration DATE,
    rolloff_net_gex DOUBLE PRECISION,
    rolloff_abs_gex DOUBLE PRECISION,
    rolloff_share DOUBLE PRECISION,
    chain_abs_gex DOUBLE PRECISION,

    -- Levels at both ends, so the history strip can explain a session
    -- without refetching two frames per row.
    gamma_flip_open DOUBLE PRECISION,
    gamma_flip_close DOUBLE PRECISION,
    call_wall_open NUMERIC(12, 4),
    call_wall_close NUMERIC(12, 4),
    put_wall_open NUMERIC(12, 4),
    put_wall_close NUMERIC(12, 4),

    -- Audit of what the diff actually compared.  expired_* is the tranche
    -- that vanished between the two snapshots and was deliberately EXCLUDED
    -- from the shift — booking it as a shed is the classic day-over-day GEX
    -- error and this column is the receipt that we did not.
    common_expiration_count INTEGER,
    expired_expiration_count INTEGER,
    expired_net_gex DOUBLE PRECISION,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (underlying, session_date)
);

-- The history strip and the trailing-sigma window both read
-- "latest N sessions for one symbol", which this serves as a single
-- backwards range scan.
CREATE INDEX IF NOT EXISTS idx_gex_regime_session_symbol_date
    ON gex_regime_session(underlying, session_date DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_gex_regime_session_underlying') THEN
        ALTER TABLE gex_regime_session
        ADD CONSTRAINT fk_gex_regime_session_underlying
        FOREIGN KEY (underlying) REFERENCES symbols(symbol) ON DELETE CASCADE;
    END IF;
END $$;

-- =============================================================================
-- Wall alerts — member alerts on Call/Put Wall hits, breaks and holds
-- =============================================================================
-- See docs/design/wall-alerts.md.  The detector service
-- (src/alerts/wall_alert_engine.py, unit zerogex-oa-wall-alerts) reads
-- gex_summary + underlying_quotes and writes only these four tables:
--
--   wall_alert_rules           what each member asked for: symbol, side, which
--                              events, minimum wall strength, sensitivity,
--                              channels.  Owned by the member through
--                              /api/alerts/walls/rules.
--   wall_alert_events          every event the detector found, whether or not
--                              anyone was subscribed: the record behind every
--                              delivery, and the history the sensitivity
--                              profiles are tuned against.
--   wall_alert_deliveries      the outbox, one row per (event, member, channel).
--                              in_app rows are born 'sent' (the feed IS the
--                              delivery); email / sms rows are born 'queued' and
--                              a worker drains them through
--                              /api/alerts/walls/internal/*.
--   wall_alert_detector_state  per-(symbol, stream) detector state, so a
--                              restart mid-session neither drops an open test
--                              nor re-alerts a hit.
--
-- A stream is a sensitivity profile at one touch tolerance (touch_bp, basis
-- points of the wall): each profile at its own band, plus each tolerance a
-- member may choose instead (src/alerts/config.py TOUCH_OPTIONS_BP).

CREATE TABLE IF NOT EXISTS wall_alert_rules (
    id                  BIGSERIAL    PRIMARY KEY,
    end_user            VARCHAR(128) NOT NULL,
    underlying          VARCHAR(10)  NOT NULL,
    -- 'call' | 'put' | 'both'
    side                VARCHAR(8)   NOT NULL,
    -- Which events of a wall test to alert: {"hit": bool, "break": bool, "hold": bool}.
    events              JSONB        NOT NULL DEFAULT '{"hit": true, "break": true, "hold": false}'::jsonb,
    -- Alert only when the wall's size percentile (vs the symbol's own 30-day,
    -- time-of-day-bucketed history, gex_historical_stats) is at least this.
    -- 0 = any wall.  A wall whose percentile is unknown never satisfies a
    -- floor above 0.
    min_strength_pctile SMALLINT     NOT NULL DEFAULT 0,
    -- Sensitivity profile: src/alerts/wall_detector.py PROFILES.
    profile             VARCHAR(16)  NOT NULL DEFAULT 'balanced',
    -- Touch tolerance in basis points of the wall (how close price must come
    -- for a hit), or NULL for Auto: the profile's own touch band.
    touch_bp            SMALLINT,
    -- {"in_app": bool, "email": bool, "sms": bool}; see src/alerts/config.py CHANNELS.
    channels            JSONB        NOT NULL DEFAULT '{"in_app": true}'::jsonb,
    enabled             BOOLEAN      NOT NULL DEFAULT TRUE,
    -- A "today only" alert: the last session (ET trading date) it runs in.
    -- NULL = every session until the member pauses or deletes it.
    expires_on          DATE,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    last_triggered_at   TIMESTAMPTZ,
    CONSTRAINT wall_alert_rules_side_chk CHECK (side IN ('call', 'put', 'both')),
    CONSTRAINT wall_alert_rules_pctile_chk CHECK (min_strength_pctile BETWEEN 0 AND 100),
    CONSTRAINT wall_alert_rules_profile_chk
        CHECK (profile IN ('responsive', 'balanced', 'conservative')),
    CONSTRAINT wall_alert_rules_touch_chk CHECK (touch_bp IS NULL OR touch_bp BETWEEN 1 AND 100)
);

CREATE INDEX IF NOT EXISTS idx_wall_alert_rules_user
    ON wall_alert_rules(end_user, created_at);
-- The fan-out lookup: enabled rules for one (symbol, profile).
CREATE INDEX IF NOT EXISTS idx_wall_alert_rules_match
    ON wall_alert_rules(underlying, profile) WHERE enabled;

CREATE TABLE IF NOT EXISTS wall_alert_events (
    id               BIGSERIAL        PRIMARY KEY,
    underlying       VARCHAR(10)      NOT NULL,
    session_date     DATE             NOT NULL,
    profile          VARCHAR(16)      NOT NULL,
    -- The stream's touch tolerance in basis points. 0 on rows written before
    -- touch tolerances existed (each was its profile's own band).
    touch_bp         SMALLINT         NOT NULL DEFAULT 0,
    side             VARCHAR(8)       NOT NULL,
    -- 'hit' | 'break' | 'hold'
    event_type       VARCHAR(8)       NOT NULL,
    wall_strike      NUMERIC(12, 4)   NOT NULL,
    -- Which test of this wall today (1 = first); with the rest of the key it
    -- makes a re-run of the same tape a no-op instead of a second alert.
    test_ordinal     SMALLINT         NOT NULL,
    -- Start of the 1-minute bar the event fired on.
    bar_ts           TIMESTAMPTZ      NOT NULL,
    price            DOUBLE PRECISION NOT NULL,
    strength         DOUBLE PRECISION,
    strength_pctile  DOUBLE PRECISION,
    -- Everything a channel renders from: src/alerts/wall_payload.py.
    payload          JSONB            NOT NULL,
    detected_at      TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    CONSTRAINT wall_alert_events_uq
        UNIQUE (underlying, session_date, profile, touch_bp, side, wall_strike, test_ordinal,
                event_type)
);

CREATE INDEX IF NOT EXISTS idx_wall_alert_events_symbol_detected
    ON wall_alert_events(underlying, detected_at DESC);
-- Retention prune.
CREATE INDEX IF NOT EXISTS idx_wall_alert_events_detected
    ON wall_alert_events(detected_at);

CREATE TABLE IF NOT EXISTS wall_alert_deliveries (
    id          BIGSERIAL    PRIMARY KEY,
    event_id    BIGINT       NOT NULL REFERENCES wall_alert_events(id) ON DELETE CASCADE,
    rule_id     BIGINT       REFERENCES wall_alert_rules(id) ON DELETE SET NULL,
    end_user    VARCHAR(128) NOT NULL,
    -- 'in_app' | 'email' | 'sms'
    channel     VARCHAR(16)  NOT NULL,
    -- 'queued' | 'sent' | 'failed' | 'cancelled'
    status      VARCHAR(16)  NOT NULL,
    error       TEXT,
    attempts    SMALLINT     NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    sent_at     TIMESTAMPTZ,
    -- in_app only: when the member saw it. Server-side, so the unread count
    -- agrees across every device and tab.
    read_at     TIMESTAMPTZ,
    CONSTRAINT wall_alert_deliveries_uq UNIQUE (event_id, end_user, channel),
    CONSTRAINT wall_alert_deliveries_status_chk
        CHECK (status IN ('queued', 'sent', 'failed', 'cancelled'))
);

-- The in-app feed: one member's rows on one channel, newest first.
CREATE INDEX IF NOT EXISTS idx_wall_alert_deliveries_feed
    ON wall_alert_deliveries(end_user, channel, created_at DESC);
-- The delivery workers' queue scan.
CREATE INDEX IF NOT EXISTS idx_wall_alert_deliveries_queue
    ON wall_alert_deliveries(channel, created_at) WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS idx_wall_alert_deliveries_event
    ON wall_alert_deliveries(event_id);

CREATE TABLE IF NOT EXISTS wall_alert_detector_state (
    underlying    VARCHAR(10)  NOT NULL,
    profile       VARCHAR(16)  NOT NULL,
    touch_bp      SMALLINT     NOT NULL DEFAULT 0,
    session_date  DATE         NOT NULL,
    state         JSONB        NOT NULL,
    -- Rewritten whenever the state changes, which during the session is at
    -- least once a minute: a stale updated_at mid-session means the service
    -- is not running.
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (underlying, profile, touch_bp)
);

-- Touch tolerances (2026-10): installs created before them get the column on
-- each table and the stream in the keys. Apply BEFORE restarting the service
-- and the API, or rule writes and event inserts fail against the old shape.
ALTER TABLE wall_alert_rules ADD COLUMN IF NOT EXISTS touch_bp SMALLINT;
ALTER TABLE wall_alert_events ADD COLUMN IF NOT EXISTS touch_bp SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE wall_alert_detector_state
    ADD COLUMN IF NOT EXISTS touch_bp SMALLINT NOT NULL DEFAULT 0;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'wall_alert_rules_touch_chk') THEN
        ALTER TABLE wall_alert_rules
            ADD CONSTRAINT wall_alert_rules_touch_chk
            CHECK (touch_bp IS NULL OR touch_bp BETWEEN 1 AND 100);
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'wall_alert_events_uq'
          AND conrelid = 'wall_alert_events'::regclass
          AND array_length(conkey, 1) = 7
    ) THEN
        ALTER TABLE wall_alert_events DROP CONSTRAINT wall_alert_events_uq;
        ALTER TABLE wall_alert_events
            ADD CONSTRAINT wall_alert_events_uq
            UNIQUE (underlying, session_date, profile, touch_bp, side, wall_strike, test_ordinal,
                    event_type);
    END IF;

    -- A pre-tolerance state row cannot be resumed by a stream detector (its
    -- version and key differ), so drop those with the old key; the service
    -- warms its streams up from the tape instead.
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'wall_alert_detector_state_pkey'
          AND conrelid = 'wall_alert_detector_state'::regclass
          AND array_length(conkey, 1) = 2
    ) THEN
        DELETE FROM wall_alert_detector_state WHERE touch_bp = 0;
        ALTER TABLE wall_alert_detector_state DROP CONSTRAINT wall_alert_detector_state_pkey;
        ALTER TABLE wall_alert_detector_state
            ADD CONSTRAINT wall_alert_detector_state_pkey
            PRIMARY KEY (underlying, profile, touch_bp);
    END IF;
END $$;

-- "Today only" alerts (2026-10): installs created before them get the column.
-- Apply BEFORE restarting the API and the wall-alerts service, or rule reads
-- and the fan-out fail against the old shape. Existing rules stay NULL: on
-- every day, as they always were.
ALTER TABLE wall_alert_rules ADD COLUMN IF NOT EXISTS expires_on DATE;

-- Engine handoff record (deploy/engine_box.sh, docs/runbooks/engine_box_split.md).
-- The engines (ThetaData terminal, ingestion, analytics, signals, wall alerts,
-- backtest worker) must run on exactly one box: ThetaData keeps one session
-- per account. `make engine-release` appends 'released' with the units it
-- stopped; `make engine-takeover` refuses unless the newest row is a
-- 'released' (or its own box already holds them), then appends 'took_over'.
-- A few rows per move, so nothing prunes it.
CREATE TABLE IF NOT EXISTS engine_box_handoffs (
    id      BIGSERIAL PRIMARY KEY,
    at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    host    TEXT NOT NULL,
    address TEXT,
    action  TEXT NOT NULL CHECK (action IN ('released', 'took_over')),
    units   TEXT
);
-- What the engines ran on the box that wrote the row: its git commit and a
-- fingerprint of its .env. `make engine-takeover` refuses to start different
-- code or settings, so a box prepared days before the cutover cannot quietly
-- undo the fixes deployed since. Written only by deploy/engine_box.sh, which
-- checks for both columns first, so no service restart depends on them. Empty
-- on rows written before they existed.
ALTER TABLE engine_box_handoffs ADD COLUMN IF NOT EXISTS code_commit TEXT;
ALTER TABLE engine_box_handoffs ADD COLUMN IF NOT EXISTS env_fingerprint TEXT;
