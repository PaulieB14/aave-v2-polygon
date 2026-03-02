-- =============================================================================
-- AAVE V2 Polygon — PostgreSQL Schema
-- Compatible with substreams-sink-sql (postgres engine)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Raw action events (append-only, one row per on-chain event)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_deposits (
    id                  VARCHAR PRIMARY KEY,        -- "{tx_hash}-{log_index}"
    tx_hash             VARCHAR(66)     NOT NULL,
    log_index           BIGINT          NOT NULL,
    block_number        BIGINT          NOT NULL,
    timestamp           BIGINT          NOT NULL,   -- unix seconds
    reserve             VARCHAR(42)     NOT NULL,   -- underlying token
    user_addr           VARCHAR(42)     NOT NULL,
    on_behalf_of        VARCHAR(42)     NOT NULL,
    amount              NUMERIC(78,0)   NOT NULL,   -- raw token units
    referral            INTEGER         NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_dep_reserve   ON aave_deposits (reserve);
CREATE INDEX IF NOT EXISTS idx_dep_user      ON aave_deposits (user_addr);
CREATE INDEX IF NOT EXISTS idx_dep_block     ON aave_deposits (block_number);
CREATE INDEX IF NOT EXISTS idx_dep_timestamp ON aave_deposits (timestamp);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_withdrawals (
    id                  VARCHAR PRIMARY KEY,
    tx_hash             VARCHAR(66)     NOT NULL,
    log_index           BIGINT          NOT NULL,
    block_number        BIGINT          NOT NULL,
    timestamp           BIGINT          NOT NULL,
    reserve             VARCHAR(42)     NOT NULL,
    user_addr           VARCHAR(42)     NOT NULL,
    to_addr             VARCHAR(42)     NOT NULL,
    amount              NUMERIC(78,0)   NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_wdl_reserve   ON aave_withdrawals (reserve);
CREATE INDEX IF NOT EXISTS idx_wdl_user      ON aave_withdrawals (user_addr);
CREATE INDEX IF NOT EXISTS idx_wdl_block     ON aave_withdrawals (block_number);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_borrows (
    id                  VARCHAR PRIMARY KEY,
    tx_hash             VARCHAR(66)     NOT NULL,
    log_index           BIGINT          NOT NULL,
    block_number        BIGINT          NOT NULL,
    timestamp           BIGINT          NOT NULL,
    reserve             VARCHAR(42)     NOT NULL,
    user_addr           VARCHAR(42)     NOT NULL,
    on_behalf_of        VARCHAR(42)     NOT NULL,
    amount              NUMERIC(78,0)   NOT NULL,
    interest_rate_mode  INTEGER         NOT NULL,   -- 1=stable 2=variable
    borrow_rate         NUMERIC(78,0)   NOT NULL,   -- ray (1e27)
    referral            INTEGER         NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_brw_reserve   ON aave_borrows (reserve);
CREATE INDEX IF NOT EXISTS idx_brw_user      ON aave_borrows (user_addr);
CREATE INDEX IF NOT EXISTS idx_brw_block     ON aave_borrows (block_number);
CREATE INDEX IF NOT EXISTS idx_brw_mode      ON aave_borrows (interest_rate_mode);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_repays (
    id                  VARCHAR PRIMARY KEY,
    tx_hash             VARCHAR(66)     NOT NULL,
    log_index           BIGINT          NOT NULL,
    block_number        BIGINT          NOT NULL,
    timestamp           BIGINT          NOT NULL,
    reserve             VARCHAR(42)     NOT NULL,
    user_addr           VARCHAR(42)     NOT NULL,
    repayer             VARCHAR(42)     NOT NULL,
    amount              NUMERIC(78,0)   NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rep_reserve ON aave_repays (reserve);
CREATE INDEX IF NOT EXISTS idx_rep_user    ON aave_repays (user_addr);
CREATE INDEX IF NOT EXISTS idx_rep_block   ON aave_repays (block_number);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_liquidations (
    id                              VARCHAR PRIMARY KEY,
    tx_hash                         VARCHAR(66)   NOT NULL,
    log_index                       BIGINT        NOT NULL,
    block_number                    BIGINT        NOT NULL,
    timestamp                       BIGINT        NOT NULL,
    collateral_asset                VARCHAR(42)   NOT NULL,
    debt_asset                      VARCHAR(42)   NOT NULL,
    user_addr                       VARCHAR(42)   NOT NULL,   -- liquidated user
    debt_to_cover                   NUMERIC(78,0) NOT NULL,
    liquidated_collateral_amount    NUMERIC(78,0) NOT NULL,
    liquidator                      VARCHAR(42)   NOT NULL,
    receive_a_token                 BOOLEAN       NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_liq_collateral ON aave_liquidations (collateral_asset);
CREATE INDEX IF NOT EXISTS idx_liq_debt       ON aave_liquidations (debt_asset);
CREATE INDEX IF NOT EXISTS idx_liq_user       ON aave_liquidations (user_addr);
CREATE INDEX IF NOT EXISTS idx_liq_liquidator ON aave_liquidations (liquidator);
CREATE INDEX IF NOT EXISTS idx_liq_block      ON aave_liquidations (block_number);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_flash_loans (
    id              VARCHAR PRIMARY KEY,
    tx_hash         VARCHAR(66)   NOT NULL,
    log_index       BIGINT        NOT NULL,
    block_number    BIGINT        NOT NULL,
    timestamp       BIGINT        NOT NULL,
    target          VARCHAR(42)   NOT NULL,   -- receiver contract
    initiator       VARCHAR(42)   NOT NULL,   -- caller
    asset           VARCHAR(42)   NOT NULL,
    amount          NUMERIC(78,0) NOT NULL,
    premium         NUMERIC(78,0) NOT NULL,   -- fee paid
    referral_code   INTEGER       NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_fl_asset     ON aave_flash_loans (asset);
CREATE INDEX IF NOT EXISTS idx_fl_initiator ON aave_flash_loans (initiator);
CREATE INDEX IF NOT EXISTS idx_fl_block     ON aave_flash_loans (block_number);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_rate_swaps (
    id              VARCHAR PRIMARY KEY,
    tx_hash         VARCHAR(66) NOT NULL,
    log_index       BIGINT      NOT NULL,
    block_number    BIGINT      NOT NULL,
    timestamp       BIGINT      NOT NULL,
    reserve         VARCHAR(42) NOT NULL,
    user_addr       VARCHAR(42) NOT NULL,
    new_rate_mode   INTEGER     NOT NULL    -- 1=stable 2=variable (the NEW mode)
);

CREATE INDEX IF NOT EXISTS idx_swap_reserve ON aave_rate_swaps (reserve);
CREATE INDEX IF NOT EXISTS idx_swap_user    ON aave_rate_swaps (user_addr);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_rebalances (
    id              VARCHAR PRIMARY KEY,
    tx_hash         VARCHAR(66) NOT NULL,
    log_index       BIGINT      NOT NULL,
    block_number    BIGINT      NOT NULL,
    timestamp       BIGINT      NOT NULL,
    reserve         VARCHAR(42) NOT NULL,
    user_addr       VARCHAR(42) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_reb_reserve ON aave_rebalances (reserve);
CREATE INDEX IF NOT EXISTS idx_reb_user    ON aave_rebalances (user_addr);

-- ---------------------------------------------------------------------------
-- Reserve rate history (every ReserveDataUpdated event — for charting)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_reserve_rate_history (
    id                      VARCHAR PRIMARY KEY,
    tx_hash                 VARCHAR(66)   NOT NULL,
    log_index               BIGINT        NOT NULL,
    block_number            BIGINT        NOT NULL,
    timestamp               BIGINT        NOT NULL,
    reserve                 VARCHAR(42)   NOT NULL,
    liquidity_rate          NUMERIC(78,0) NOT NULL,   -- ray
    stable_borrow_rate      NUMERIC(78,0) NOT NULL,   -- ray
    variable_borrow_rate    NUMERIC(78,0) NOT NULL,   -- ray
    liquidity_index         NUMERIC(78,0) NOT NULL,   -- ray
    variable_borrow_index   NUMERIC(78,0) NOT NULL    -- ray
);

CREATE INDEX IF NOT EXISTS idx_rrh_reserve ON aave_reserve_rate_history (reserve);
CREATE INDEX IF NOT EXISTS idx_rrh_block   ON aave_reserve_rate_history (block_number);
CREATE INDEX IF NOT EXISTS idx_rrh_ts      ON aave_reserve_rate_history (timestamp);

-- ---------------------------------------------------------------------------
-- Incentives
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_incentives_accrued (
    id              VARCHAR PRIMARY KEY,    -- tx_hash (one accrual per tx)
    tx_hash         VARCHAR(66)   NOT NULL,
    block_number    BIGINT        NOT NULL,
    timestamp       BIGINT        NOT NULL,
    user_addr       VARCHAR(42)   NOT NULL,
    amount          NUMERIC(78,0) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_inc_acc_user  ON aave_incentives_accrued (user_addr);
CREATE INDEX IF NOT EXISTS idx_inc_acc_block ON aave_incentives_accrued (block_number);

CREATE TABLE IF NOT EXISTS aave_incentives_claimed (
    id              VARCHAR PRIMARY KEY,
    tx_hash         VARCHAR(66)   NOT NULL,
    block_number    BIGINT        NOT NULL,
    timestamp       BIGINT        NOT NULL,
    user_addr       VARCHAR(42)   NOT NULL,
    to_addr         VARCHAR(42)   NOT NULL,
    amount          NUMERIC(78,0) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_inc_clm_user  ON aave_incentives_claimed (user_addr);
CREATE INDEX IF NOT EXISTS idx_inc_clm_block ON aave_incentives_claimed (block_number);

-- ---------------------------------------------------------------------------
-- Current reserve state (upserted; one row per reserve)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_reserves (
    address                 VARCHAR(42) PRIMARY KEY,
    -- Rates (from ReserveDataUpdated — ray = 1e27)
    liquidity_rate          NUMERIC(78,0),
    stable_borrow_rate      NUMERIC(78,0),
    variable_borrow_rate    NUMERIC(78,0),
    liquidity_index         NUMERIC(78,0),
    variable_borrow_index   NUMERIC(78,0),
    -- Config (from CollateralConfigurationChanged — bps)
    ltv                     NUMERIC(10,0),
    liquidation_threshold   NUMERIC(10,0),
    liquidation_bonus       NUMERIC(10,0),
    -- Token addresses
    a_token                 VARCHAR(42),
    stable_debt_token       VARCHAR(42),
    variable_debt_token     VARCHAR(42),
    interest_rate_strategy  VARCHAR(42),
    reserve_factor          NUMERIC(10,0),
    -- Flags
    borrowing_enabled       BOOLEAN NOT NULL DEFAULT FALSE,
    stable_rate_enabled     BOOLEAN NOT NULL DEFAULT FALSE,
    is_active               BOOLEAN NOT NULL DEFAULT FALSE,
    is_frozen               BOOLEAN NOT NULL DEFAULT FALSE,
    -- Metadata
    last_update_block       BIGINT,
    last_update_timestamp   BIGINT
);

-- ---------------------------------------------------------------------------
-- Lifetime totals per reserve (upserted; one row per reserve)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_reserve_totals (
    reserve             VARCHAR(42) PRIMARY KEY,
    deposits            NUMERIC(78,0) NOT NULL DEFAULT 0,
    deposit_count       BIGINT        NOT NULL DEFAULT 0,
    withdrawals         NUMERIC(78,0) NOT NULL DEFAULT 0,
    withdraw_count      BIGINT        NOT NULL DEFAULT 0,
    borrows             NUMERIC(78,0) NOT NULL DEFAULT 0,
    borrow_count        BIGINT        NOT NULL DEFAULT 0,
    stable_borrows      NUMERIC(78,0) NOT NULL DEFAULT 0,
    variable_borrows    NUMERIC(78,0) NOT NULL DEFAULT 0,
    repays              NUMERIC(78,0) NOT NULL DEFAULT 0,
    repay_count         BIGINT        NOT NULL DEFAULT 0,
    collateral_liquidated   NUMERIC(78,0) NOT NULL DEFAULT 0,
    debt_liquidated         NUMERIC(78,0) NOT NULL DEFAULT 0,
    liquidation_count       BIGINT        NOT NULL DEFAULT 0,
    flash_loans         NUMERIC(78,0) NOT NULL DEFAULT 0,
    flash_premiums      NUMERIC(78,0) NOT NULL DEFAULT 0,
    flash_loan_count    BIGINT        NOT NULL DEFAULT 0
);

-- ---------------------------------------------------------------------------
-- User collateral flags (upserted; one row per {user, reserve} pair)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_user_collateral (
    id                      VARCHAR PRIMARY KEY,    -- "{user}-{reserve}"
    user_addr               VARCHAR(42) NOT NULL,
    reserve                 VARCHAR(42) NOT NULL,
    use_as_collateral       BOOLEAN     NOT NULL DEFAULT FALSE,
    last_update_block       BIGINT,
    last_update_timestamp   BIGINT
);

CREATE INDEX IF NOT EXISTS idx_ucol_user    ON aave_user_collateral (user_addr);
CREATE INDEX IF NOT EXISTS idx_ucol_reserve ON aave_user_collateral (reserve);

-- ---------------------------------------------------------------------------
-- Useful views for dashboards
-- ---------------------------------------------------------------------------

-- Net flow per reserve (deposits minus withdrawals, borrows minus repays)
CREATE OR REPLACE VIEW v_reserve_net_flows AS
SELECT
    r.address                                           AS reserve,
    COALESCE(t.deposits, 0)    - COALESCE(t.withdrawals, 0) AS net_deposits,
    COALESCE(t.borrows, 0)     - COALESCE(t.repays, 0)     AS net_borrows,
    COALESCE(t.flash_loans, 0)                         AS flash_loan_volume,
    COALESCE(t.flash_premiums, 0)                      AS flash_revenue,
    COALESCE(t.collateral_liquidated, 0)               AS collateral_liquidated,
    t.deposit_count,
    t.borrow_count,
    t.liquidation_count,
    t.flash_loan_count
FROM aave_reserves r
LEFT JOIN aave_reserve_totals t ON r.address = t.reserve;

-- Latest rates converted from ray (1e27) to percentage
CREATE OR REPLACE VIEW v_reserve_rates_pct AS
SELECT
    address,
    ROUND(liquidity_rate::NUMERIC       / 1e25, 4) AS liquidity_apy_pct,
    ROUND(stable_borrow_rate::NUMERIC   / 1e25, 4) AS stable_borrow_apy_pct,
    ROUND(variable_borrow_rate::NUMERIC / 1e25, 4) AS variable_borrow_apy_pct,
    ltv::NUMERIC / 100                             AS ltv_pct,
    liquidation_threshold::NUMERIC / 100           AS liq_threshold_pct,
    is_active,
    is_frozen,
    borrowing_enabled,
    last_update_timestamp
FROM aave_reserves;

-- Flash loan leaderboard (top initiators by volume)
CREATE OR REPLACE VIEW v_flash_loan_leaderboard AS
SELECT
    initiator,
    COUNT(*)                AS flash_loan_count,
    SUM(amount)             AS total_volume,
    SUM(premium)            AS total_fees_paid,
    COUNT(DISTINCT asset)   AS unique_assets
FROM aave_flash_loans
GROUP BY initiator
ORDER BY total_volume DESC;

-- Liquidation leaderboard (top liquidators)
CREATE OR REPLACE VIEW v_liquidation_leaderboard AS
SELECT
    liquidator,
    COUNT(*)                              AS liquidation_count,
    SUM(liquidated_collateral_amount)     AS total_collateral_seized,
    COUNT(DISTINCT collateral_asset)      AS unique_collateral_assets,
    COUNT(DISTINCT debt_asset)            AS unique_debt_assets
FROM aave_liquidations
GROUP BY liquidator
ORDER BY liquidation_count DESC;
