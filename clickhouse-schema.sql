-- =============================================================================
-- AAVE V2 Polygon — ClickHouse Analytics Schema
-- Compatible with substreams-sink-sql (clickhouse engine)
-- Tuned for time-series analytics, rate OHLC, liquidation risk, and
-- flash loan pattern analysis.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Raw event tables — ReplacingMergeTree prevents duplicates on replay
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_deposits (
    id                  String,
    tx_hash             String,
    log_index           UInt64,
    block_number        UInt64,
    timestamp           DateTime,
    reserve             String,
    user_addr           String,
    on_behalf_of        String,
    amount              UInt256,
    referral            UInt32,
    -- Derived for partitioning
    date                Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (reserve, block_number, log_index)
SETTINGS index_granularity = 8192;

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_withdrawals (
    id              String,
    tx_hash         String,
    log_index       UInt64,
    block_number    UInt64,
    timestamp       DateTime,
    reserve         String,
    user_addr       String,
    to_addr         String,
    amount          UInt256,
    date            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (reserve, block_number, log_index);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_borrows (
    id                  String,
    tx_hash             String,
    log_index           UInt64,
    block_number        UInt64,
    timestamp           DateTime,
    reserve             String,
    user_addr           String,
    on_behalf_of        String,
    amount              UInt256,
    interest_rate_mode  UInt8,      -- 1=stable 2=variable
    borrow_rate         UInt256,    -- ray
    referral            UInt32,
    date                Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (reserve, block_number, log_index);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_repays (
    id              String,
    tx_hash         String,
    log_index       UInt64,
    block_number    UInt64,
    timestamp       DateTime,
    reserve         String,
    user_addr       String,
    repayer         String,
    amount          UInt256,
    date            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (reserve, block_number, log_index);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_liquidations (
    id                              String,
    tx_hash                         String,
    log_index                       UInt64,
    block_number                    UInt64,
    timestamp                       DateTime,
    collateral_asset                String,
    debt_asset                      String,
    user_addr                       String,
    debt_to_cover                   UInt256,
    liquidated_collateral_amount    UInt256,
    liquidator                      String,
    receive_a_token                 Bool,
    date                            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (collateral_asset, block_number, log_index);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_flash_loans (
    id              String,
    tx_hash         String,
    log_index       UInt64,
    block_number    UInt64,
    timestamp       DateTime,
    target          String,
    initiator       String,
    asset           String,
    amount          UInt256,
    premium         UInt256,
    referral_code   UInt32,
    date            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (asset, block_number, log_index);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_rate_swaps (
    id              String,
    tx_hash         String,
    log_index       UInt64,
    block_number    UInt64,
    timestamp       DateTime,
    reserve         String,
    user_addr       String,
    new_rate_mode   UInt8,
    date            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (reserve, block_number, log_index);

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_rebalances (
    id              String,
    tx_hash         String,
    log_index       UInt64,
    block_number    UInt64,
    timestamp       DateTime,
    reserve         String,
    user_addr       String,
    date            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (reserve, block_number, log_index);

-- ---------------------------------------------------------------------------
-- Rate history — core analytics table (every ReserveDataUpdated event)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_reserve_rate_history (
    id                      String,
    tx_hash                 String,
    log_index               UInt64,
    block_number            UInt64,
    timestamp               DateTime,
    reserve                 String,
    -- Rates stored as ray (1e27 = 100% APY equivalent)
    liquidity_rate          UInt256,
    stable_borrow_rate      UInt256,
    variable_borrow_rate    UInt256,
    liquidity_index         UInt256,
    variable_borrow_index   UInt256,
    date                    Date DEFAULT toDate(timestamp)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (reserve, timestamp, block_number)
SETTINGS index_granularity = 8192;

-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_incentives_accrued (
    id              String,
    tx_hash         String,
    block_number    UInt64,
    timestamp       DateTime,
    user_addr       String,
    amount          UInt256,
    date            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (user_addr, block_number);

CREATE TABLE IF NOT EXISTS aave_incentives_claimed (
    id              String,
    tx_hash         String,
    block_number    UInt64,
    timestamp       DateTime,
    user_addr       String,
    to_addr         String,
    amount          UInt256,
    date            Date DEFAULT toDate(timestamp)
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (user_addr, block_number);

-- ---------------------------------------------------------------------------
-- Reserve current state — ReplacingMergeTree, deduplicated by address
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_reserves (
    address                 String,
    liquidity_rate          UInt256 DEFAULT 0,
    stable_borrow_rate      UInt256 DEFAULT 0,
    variable_borrow_rate    UInt256 DEFAULT 0,
    liquidity_index         UInt256 DEFAULT 0,
    variable_borrow_index   UInt256 DEFAULT 0,
    ltv                     UInt64  DEFAULT 0,
    liquidation_threshold   UInt64  DEFAULT 0,
    liquidation_bonus       UInt64  DEFAULT 0,
    a_token                 String  DEFAULT '',
    stable_debt_token       String  DEFAULT '',
    variable_debt_token     String  DEFAULT '',
    interest_rate_strategy  String  DEFAULT '',
    reserve_factor          UInt64  DEFAULT 0,
    borrowing_enabled       Bool    DEFAULT false,
    stable_rate_enabled     Bool    DEFAULT false,
    is_active               Bool    DEFAULT false,
    is_frozen               Bool    DEFAULT false,
    last_update_block       UInt64  DEFAULT 0,
    last_update_timestamp   DateTime DEFAULT '1970-01-01'
) ENGINE = ReplacingMergeTree(last_update_block)
ORDER BY address;

-- ---------------------------------------------------------------------------
-- Reserve lifetime totals
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_reserve_totals (
    reserve             String,
    deposits            UInt256 DEFAULT 0,
    deposit_count       UInt64  DEFAULT 0,
    withdrawals         UInt256 DEFAULT 0,
    withdraw_count      UInt64  DEFAULT 0,
    borrows             UInt256 DEFAULT 0,
    borrow_count        UInt64  DEFAULT 0,
    stable_borrows      UInt256 DEFAULT 0,
    variable_borrows    UInt256 DEFAULT 0,
    repays              UInt256 DEFAULT 0,
    repay_count         UInt64  DEFAULT 0,
    collateral_liquidated   UInt256 DEFAULT 0,
    debt_liquidated         UInt256 DEFAULT 0,
    liquidation_count       UInt64  DEFAULT 0,
    flash_loans         UInt256 DEFAULT 0,
    flash_premiums      UInt256 DEFAULT 0,
    flash_loan_count    UInt64  DEFAULT 0
) ENGINE = ReplacingMergeTree()
ORDER BY reserve;

-- ---------------------------------------------------------------------------
-- User collateral flags
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS aave_user_collateral (
    id                      String,
    user_addr               String,
    reserve                 String,
    use_as_collateral       Bool    DEFAULT false,
    last_update_block       UInt64  DEFAULT 0,
    last_update_timestamp   DateTime DEFAULT '1970-01-01'
) ENGINE = ReplacingMergeTree(last_update_block)
ORDER BY (user_addr, reserve);

-- ===========================================================================
-- MATERIALIZED VIEWS
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- MV 1: Hourly rate OHLC per reserve
-- Tracks open/high/low/close for liquidity_rate and variable_borrow_rate
-- each hour. Feeds real-time APY charts.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS mv_hourly_rates_store (
    reserve                 String,
    hour                    DateTime,
    -- Liquidity rate (deposit APY)
    liq_rate_open           UInt256,
    liq_rate_high           UInt256,
    liq_rate_low            UInt256,
    liq_rate_close          UInt256,
    -- Variable borrow rate
    var_borrow_open         UInt256,
    var_borrow_high         UInt256,
    var_borrow_low          UInt256,
    var_borrow_close        UInt256,
    -- Stable borrow rate
    stable_borrow_open      UInt256,
    stable_borrow_high      UInt256,
    stable_borrow_low       UInt256,
    stable_borrow_close     UInt256,
    update_count            UInt64,
    last_block              UInt64
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (reserve, hour);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_hourly_rates
TO mv_hourly_rates_store
AS SELECT
    reserve,
    toStartOfHour(timestamp)            AS hour,
    -- Use argMin/argMax to find open/close, min/max for extremes
    argMinState(liquidity_rate, timestamp)        AS liq_rate_open,
    maxState(liquidity_rate)                      AS liq_rate_high,
    minState(liquidity_rate)                      AS liq_rate_low,
    argMaxState(liquidity_rate, timestamp)        AS liq_rate_close,
    argMinState(variable_borrow_rate, timestamp)  AS var_borrow_open,
    maxState(variable_borrow_rate)                AS var_borrow_high,
    minState(variable_borrow_rate)                AS var_borrow_low,
    argMaxState(variable_borrow_rate, timestamp)  AS var_borrow_close,
    argMinState(stable_borrow_rate, timestamp)    AS stable_borrow_open,
    maxState(stable_borrow_rate)                  AS stable_borrow_high,
    minState(stable_borrow_rate)                  AS stable_borrow_low,
    argMaxState(stable_borrow_rate, timestamp)    AS stable_borrow_close,
    countState()                                  AS update_count,
    maxState(block_number)                        AS last_block
FROM aave_reserve_rate_history
GROUP BY reserve, hour;

-- ---------------------------------------------------------------------------
-- MV 2: Daily deposit + borrow volumes per reserve
-- Powers "reserve overview" dashboards with rolling daily flows.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS mv_daily_volumes_store (
    reserve             String,
    day                 Date,
    deposit_volume      AggregateFunction(sum, UInt256),
    deposit_count       AggregateFunction(count, UInt64),
    withdrawal_volume   AggregateFunction(sum, UInt256),
    withdrawal_count    AggregateFunction(count, UInt64),
    borrow_volume       AggregateFunction(sum, UInt256),
    borrow_count        AggregateFunction(count, UInt64),
    repay_volume        AggregateFunction(sum, UInt256),
    repay_count         AggregateFunction(count, UInt64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (reserve, day);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_deposit_volumes
TO mv_daily_volumes_store
AS SELECT
    reserve,
    date            AS day,
    sumState(amount) AS deposit_volume,
    countState()     AS deposit_count,
    sumState(toUInt256(0)) AS withdrawal_volume,
    countState() AS withdrawal_count,
    sumState(toUInt256(0)) AS borrow_volume,
    countState() AS borrow_count,
    sumState(toUInt256(0)) AS repay_volume,
    countState() AS repay_count
FROM aave_deposits
GROUP BY reserve, day;

-- ---------------------------------------------------------------------------
-- MV 3: Daily flash loan analytics
-- Flash loan volume, fee revenue, and unique initiator count per asset/day.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS mv_daily_flash_loans_store (
    asset           String,
    day             Date,
    volume          AggregateFunction(sum, UInt256),
    fee_revenue     AggregateFunction(sum, UInt256),
    loan_count      AggregateFunction(count, UInt64),
    unique_initiators AggregateFunction(uniq, String)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (asset, day);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_flash_loans
TO mv_daily_flash_loans_store
AS SELECT
    asset,
    date                AS day,
    sumState(amount)    AS volume,
    sumState(premium)   AS fee_revenue,
    countState()        AS loan_count,
    uniqState(initiator) AS unique_initiators
FROM aave_flash_loans
GROUP BY asset, day;

-- ---------------------------------------------------------------------------
-- MV 4: Daily liquidation analytics
-- Tracks collateral seized, debt covered, and liquidator activity per day.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS mv_daily_liquidations_store (
    collateral_asset            String,
    debt_asset                  String,
    day                         Date,
    liquidation_count           AggregateFunction(count, UInt64),
    total_collateral_seized     AggregateFunction(sum, UInt256),
    total_debt_covered          AggregateFunction(sum, UInt256),
    unique_liquidators          AggregateFunction(uniq, String),
    unique_users_liquidated     AggregateFunction(uniq, String)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (collateral_asset, debt_asset, day);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_liquidations
TO mv_daily_liquidations_store
AS SELECT
    collateral_asset,
    debt_asset,
    date                                    AS day,
    countState()                            AS liquidation_count,
    sumState(liquidated_collateral_amount)  AS total_collateral_seized,
    sumState(debt_to_cover)                 AS total_debt_covered,
    uniqState(liquidator)                   AS unique_liquidators,
    uniqState(user_addr)                    AS unique_users_liquidated
FROM aave_liquidations
GROUP BY collateral_asset, debt_asset, day;

-- ---------------------------------------------------------------------------
-- MV 5: User borrowing behaviour (stable vs variable preference)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS mv_user_borrow_mode_store (
    user_addr           String,
    reserve             String,
    stable_borrow_count AggregateFunction(count, UInt64),
    variable_borrow_count AggregateFunction(count, UInt64),
    stable_volume       AggregateFunction(sum, UInt256),
    variable_volume     AggregateFunction(sum, UInt256)
) ENGINE = AggregatingMergeTree()
ORDER BY (user_addr, reserve);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_user_borrow_modes
TO mv_user_borrow_mode_store
AS SELECT
    user_addr,
    reserve,
    countStateIf(interest_rate_mode = 1)    AS stable_borrow_count,
    countStateIf(interest_rate_mode = 2)    AS variable_borrow_count,
    sumStateIf(amount, interest_rate_mode = 1)  AS stable_volume,
    sumStateIf(amount, interest_rate_mode = 2)  AS variable_volume
FROM aave_borrows
GROUP BY user_addr, reserve;

-- ---------------------------------------------------------------------------
-- MV 6: Rate-swap frequency (signals of market stress / opportunity)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS mv_rate_swap_daily_store (
    reserve         String,
    day             Date,
    to_stable       AggregateFunction(count, UInt64),
    to_variable     AggregateFunction(count, UInt64),
    unique_users    AggregateFunction(uniq, String)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (reserve, day);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_rate_swap_daily
TO mv_rate_swap_daily_store
AS SELECT
    reserve,
    date                                        AS day,
    countStateIf(new_rate_mode = 1)             AS to_stable,
    countStateIf(new_rate_mode = 2)             AS to_variable,
    uniqState(user_addr)                        AS unique_users
FROM aave_rate_swaps
GROUP BY reserve, day;

-- ===========================================================================
-- QUERY HELPERS (views that merge AggregatingMergeTree state)
-- ===========================================================================

-- Hourly rates readable view
CREATE VIEW IF NOT EXISTS v_hourly_rates AS
SELECT
    reserve,
    hour,
    argMinMerge(liq_rate_open)        AS liquidity_rate_open,
    maxMerge(liq_rate_high)           AS liquidity_rate_high,
    minMerge(liq_rate_low)            AS liquidity_rate_low,
    argMaxMerge(liq_rate_close)       AS liquidity_rate_close,
    argMinMerge(var_borrow_open)      AS var_borrow_rate_open,
    maxMerge(var_borrow_high)         AS var_borrow_rate_high,
    minMerge(var_borrow_low)          AS var_borrow_rate_low,
    argMaxMerge(var_borrow_close)     AS var_borrow_rate_close,
    countMerge(update_count)          AS rate_updates
FROM mv_hourly_rates_store
GROUP BY reserve, hour
ORDER BY reserve, hour;

-- Daily flash loan summary
CREATE VIEW IF NOT EXISTS v_daily_flash_loans AS
SELECT
    asset,
    day,
    sumMerge(volume)              AS total_volume,
    sumMerge(fee_revenue)         AS total_fees,
    countMerge(loan_count)        AS loan_count,
    uniqMerge(unique_initiators)  AS unique_initiators
FROM mv_daily_flash_loans_store
GROUP BY asset, day
ORDER BY asset, day;

-- Daily liquidation summary
CREATE VIEW IF NOT EXISTS v_daily_liquidations AS
SELECT
    collateral_asset,
    debt_asset,
    day,
    countMerge(liquidation_count)             AS liquidations,
    sumMerge(total_collateral_seized)         AS collateral_seized,
    sumMerge(total_debt_covered)              AS debt_covered,
    uniqMerge(unique_liquidators)             AS unique_liquidators,
    uniqMerge(unique_users_liquidated)        AS unique_victims
FROM mv_daily_liquidations_store
GROUP BY collateral_asset, debt_asset, day
ORDER BY day DESC, liquidations DESC;
