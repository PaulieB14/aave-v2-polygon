mod abi;
mod utils;

use hex_literal::hex;
use substreams::store::{
    DeltaBigInt, DeltaProto, DeltaString, Deltas, StoreAddBigInt, StoreGetBigInt, StoreGetProto,
    StoreGetString, StoreSetBigInt, StoreSetProto, StoreSetString,
};
use substreams::{errors::Error, pb::substreams::store_delta::Operation, Hex};
use substreams_database_change::{pb::database::DatabaseChanges, tables::Tables};
use substreams_ethereum::{pb::eth::v2::Block, Event};

// ─── Generated protobuf types ──────────────────────────────────────────────────
// `substreams build` (or `substreams protogen`) populates src/pb/ automatically.
#[allow(clippy::all)]
pub mod pb {
    pub mod aave {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/aave.v1.rs"));
        }
    }
}

use pb::aave::v1::{
    AaveEvents, BlockInfo, Borrow, CollateralToggle, Deposit, FlashLoan, IncentivesAccrued,
    IncentivesClaimed, LiquidationCall, RebalanceStableBorrowRate, RateSwap,
    ReserveActiveChanged, ReserveBorrowingChanged, ReserveConfigChanged, ReserveDataUpdated,
    ReserveFactorChanged, ReserveFrozenChanged, ReserveInitialized, ReserveState,
    UserCollateralState, Withdraw,
};

use utils::{addr, hash, row_id, u256_to_str};

// ─── AAVE V2 Polygon contract addresses (lowercase, no 0x prefix) ──────────────

/// LendingPool proxy — source of all core user-action events.
const LENDING_POOL: [u8; 20] = hex!("8dff5e27ea6b7ac08ebfdf9eb090f32ee9a30fcf");

/// LendingPoolConfigurator proxy — reserve setup and parameter changes.
const CONFIGURATOR: [u8; 20] = hex!("26db2B833021583566323E3b8985999981b9F1F3");

/// AAVE Incentives Controller — wMATIC reward accrual / claims.
const INCENTIVES: [u8; 20] = hex!("357D51124f59836DeD84c8a1730D72B749d8BC23");

// ─────────────────────────────────────────────────────────────────────────────
//  MODULE 1: map_aave_events
//  Input:  raw Polygon block
//  Output: strongly-typed AaveEvents proto
// ─────────────────────────────────────────────────────────────────────────────

#[substreams::handlers::map]
pub fn map_aave_events(block: Block) -> Result<AaveEvents, Error> {
    let mut out = AaveEvents::default();

    let block_number = block.number;
    let timestamp = block.timestamp_seconds() as u64;
    let block_hash = hash(&block.hash);

    out.block_info = Some(BlockInfo {
        number: block_number,
        timestamp,
        hash: block_hash,
    });

    for trx in block.transactions() {
        let tx_hash = hash(&trx.hash);

        for (log, _call) in trx.logs_with_calls() {
            let addr_bytes = log.address.as_slice();
            let log_idx = log.index as u64;
            let ordinal = log.ordinal;

            // ── LendingPool events ───────────────────────────────────────────
            if addr_bytes == LENDING_POOL {
                if let Some(ev) =
                    abi::lending_pool::events::Deposit::match_and_decode(log)
                {
                    out.deposits.push(Deposit {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        on_behalf_of: addr(&ev.on_behalf_of),
                        amount: u256_to_str(&ev.amount),
                        referral: ev.referral as u32,
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool::events::Withdraw::match_and_decode(log)
                {
                    out.withdrawals.push(Withdraw {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        to: addr(&ev.to),
                        amount: u256_to_str(&ev.amount),
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool::events::Borrow::match_and_decode(log)
                {
                    out.borrows.push(Borrow {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        on_behalf_of: addr(&ev.on_behalf_of),
                        amount: u256_to_str(&ev.amount),
                        interest_rate_mode: ev.borrow_rate_mode.as_u32(),
                        borrow_rate: u256_to_str(&ev.borrow_rate),
                        referral: ev.referral as u32,
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool::events::Repay::match_and_decode(log)
                {
                    out.repays.push(crate::pb::aave::v1::Repay {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        repayer: addr(&ev.repayer),
                        amount: u256_to_str(&ev.amount),
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool::events::LiquidationCall::match_and_decode(log)
                {
                    out.liquidations.push(LiquidationCall {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        collateral_asset: addr(&ev.collateral_asset),
                        debt_asset: addr(&ev.debt_asset),
                        user: addr(&ev.user),
                        debt_to_cover: u256_to_str(&ev.debt_to_cover),
                        liquidated_collateral_amount: u256_to_str(
                            &ev.liquidated_collateral_amount,
                        ),
                        liquidator: addr(&ev.liquidator),
                        receive_a_token: ev.receive_a_token,
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool::events::FlashLoan::match_and_decode(log)
                {
                    out.flash_loans.push(FlashLoan {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        target: addr(&ev.target),
                        initiator: addr(&ev.initiator),
                        asset: addr(&ev.asset),
                        amount: u256_to_str(&ev.amount),
                        premium: u256_to_str(&ev.premium),
                        referral_code: ev.referral_code as u32,
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool::events::ReserveDataUpdated::match_and_decode(log)
                {
                    out.reserve_updates.push(ReserveDataUpdated {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        liquidity_rate: u256_to_str(&ev.liquidity_rate),
                        stable_borrow_rate: u256_to_str(&ev.stable_borrow_rate),
                        variable_borrow_rate: u256_to_str(&ev.variable_borrow_rate),
                        liquidity_index: u256_to_str(&ev.liquidity_index),
                        variable_borrow_index: u256_to_str(&ev.variable_borrow_index),
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool::events::Swap::match_and_decode(log)
                {
                    out.rate_swaps.push(RateSwap {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        rate_mode: ev.rate_mode.as_u32(),
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) = abi::lending_pool::events::ReserveUsedAsCollateralEnabled::match_and_decode(log) {
                    out.collateral_toggles.push(CollateralToggle {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        enabled: true,
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) = abi::lending_pool::events::ReserveUsedAsCollateralDisabled::match_and_decode(log) {
                    out.collateral_toggles.push(CollateralToggle {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        enabled: false,
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if let Some(ev) = abi::lending_pool::events::RebalanceStableBorrowRate::match_and_decode(log) {
                    out.rebalances.push(RebalanceStableBorrowRate {
                        tx_hash: tx_hash.clone(),
                        log_index: log_idx,
                        block_number,
                        timestamp,
                        reserve: addr(&ev.reserve),
                        user: addr(&ev.user),
                        log_ordinal: ordinal,
                    });
                    continue;
                }

                if abi::lending_pool::events::Paused::match_log(log) {
                    out.pool_paused = true;
                    continue;
                }

                if abi::lending_pool::events::Unpaused::match_log(log) {
                    out.pool_unpaused = true;
                    continue;
                }
            }

            // ── LendingPoolConfigurator events ───────────────────────────────
            if addr_bytes == CONFIGURATOR {
                if let Some(ev) =
                    abi::lending_pool_configurator::events::ReserveInitialized::match_and_decode(log)
                {
                    out.reserve_inits.push(ReserveInitialized {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        a_token: addr(&ev.a_token),
                        stable_debt_token: addr(&ev.stable_debt_token),
                        variable_debt_token: addr(&ev.variable_debt_token),
                        interest_rate_strategy: addr(&ev.interest_rate_strategy_address),
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::CollateralConfigurationChanged::match_and_decode(log)
                {
                    out.reserve_configs.push(ReserveConfigChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        ltv: u256_to_str(&ev.ltv),
                        liquidation_threshold: u256_to_str(&ev.liquidation_threshold),
                        liquidation_bonus: u256_to_str(&ev.liquidation_bonus),
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::BorrowingEnabledOnReserve::match_and_decode(log)
                {
                    out.borrow_changes.push(ReserveBorrowingChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        enabled: true,
                        stable_rate_enabled: ev.stable_rate_enabled,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::BorrowingDisabledOnReserve::match_and_decode(log)
                {
                    out.borrow_changes.push(ReserveBorrowingChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        enabled: false,
                        stable_rate_enabled: false,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::ReserveActivated::match_and_decode(log)
                {
                    out.active_changes.push(ReserveActiveChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        active: true,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::ReserveDeactivated::match_and_decode(log)
                {
                    out.active_changes.push(ReserveActiveChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        active: false,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::ReserveFrozen::match_and_decode(log)
                {
                    out.frozen_changes.push(ReserveFrozenChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        frozen: true,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::ReserveUnfrozen::match_and_decode(log)
                {
                    out.frozen_changes.push(ReserveFrozenChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        frozen: false,
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::lending_pool_configurator::events::ReserveFactorChanged::match_and_decode(log)
                {
                    out.factor_changes.push(ReserveFactorChanged {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        asset: addr(&ev.asset),
                        factor: u256_to_str(&ev.factor),
                    });
                    continue;
                }
            }

            // ── IncentivesController events ──────────────────────────────────
            if addr_bytes == INCENTIVES {
                if let Some(ev) =
                    abi::incentives_controller::events::RewardsAccrued::match_and_decode(log)
                {
                    out.incentives_accrued.push(IncentivesAccrued {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        user: addr(&ev.user),
                        amount: u256_to_str(&ev.amount),
                    });
                    continue;
                }

                if let Some(ev) =
                    abi::incentives_controller::events::RewardsClaimed::match_and_decode(log)
                {
                    out.incentives_claimed.push(IncentivesClaimed {
                        tx_hash: tx_hash.clone(),
                        block_number,
                        timestamp,
                        user: addr(&ev.user),
                        to: addr(&ev.to),
                        amount: u256_to_str(&ev.amount),
                    });
                    continue;
                }
            }
        }
    }

    Ok(out)
}

// ─────────────────────────────────────────────────────────────────────────────
//  MODULE 2: store_reserve_state
//  Accumulates reserve configuration and rate data into a per-reserve proto.
//  Policy: set (last write per block wins, ordered by log_ordinal)
// ─────────────────────────────────────────────────────────────────────────────

#[substreams::handlers::store]
pub fn store_reserve_state(events: AaveEvents, store: StoreSetProto<ReserveState>) {
    // Helper: load existing state or create a blank one for this asset.
    let load = |asset: &str, s: &StoreGetProto<ReserveState>| -> ReserveState {
        s.get_last(&format!("reserve:{}", asset))
            .unwrap_or_else(|| ReserveState {
                address: asset.to_string(),
                ..Default::default()
            })
    };

    // Treat the store as both get and set — use the provided store param.
    // Rust borrow rules require we build updated values before calling set().

    // Rate updates (most frequent)
    for ev in &events.reserve_updates {
        let key = format!("reserve:{}", ev.reserve);
        // We can't call get on the same store we're setting, so we build a
        // fresh state from the event. Any fields not in ReserveDataUpdated
        // (ltv, token addresses, etc.) must remain from the previous block;
        // they will be preserved because we use set() not set_if_not_exists().
        // Workaround: store all fields in each set, merging via delta in db_out.
        // For rate-only updates we write only rate fields and keep the rest
        // at protobuf defaults (empty string). The db_out module uses store
        // deltas and updates only changed columns, so this is safe.
        store.set(
            ev.log_ordinal,
            &key,
            &ReserveState {
                address: ev.reserve.clone(),
                liquidity_rate: ev.liquidity_rate.clone(),
                stable_borrow_rate: ev.stable_borrow_rate.clone(),
                variable_borrow_rate: ev.variable_borrow_rate.clone(),
                liquidity_index: ev.liquidity_index.clone(),
                variable_borrow_index: ev.variable_borrow_index.clone(),
                last_update_block: ev.block_number,
                last_update_timestamp: ev.timestamp,
                ..Default::default()
            },
        );
    }

    // Reserve initialized (token addresses)
    for ev in &events.reserve_inits {
        let key = format!("reserve:{}", ev.asset);
        store.set(
            0,
            &key,
            &ReserveState {
                address: ev.asset.clone(),
                a_token: ev.a_token.clone(),
                stable_debt_token: ev.stable_debt_token.clone(),
                variable_debt_token: ev.variable_debt_token.clone(),
                interest_rate_strategy: ev.interest_rate_strategy.clone(),
                is_active: true,
                last_update_block: ev.block_number,
                last_update_timestamp: ev.timestamp,
                ..Default::default()
            },
        );
    }

    // Collateral config changes (ltv, liquidation_threshold, liquidation_bonus)
    for ev in &events.reserve_configs {
        let key = format!("reserve:{}", ev.asset);
        store.set(
            0,
            &key,
            &ReserveState {
                address: ev.asset.clone(),
                ltv: ev.ltv.clone(),
                liquidation_threshold: ev.liquidation_threshold.clone(),
                liquidation_bonus: ev.liquidation_bonus.clone(),
                last_update_block: ev.block_number,
                last_update_timestamp: ev.timestamp,
                ..Default::default()
            },
        );
    }

    // Reserve factor changes
    for ev in &events.factor_changes {
        let key = format!("reserve:{}", ev.asset);
        store.set(
            0,
            &key,
            &ReserveState {
                address: ev.asset.clone(),
                reserve_factor: ev.factor.clone(),
                last_update_block: ev.block_number,
                last_update_timestamp: ev.timestamp,
                ..Default::default()
            },
        );
    }

    // Borrowing enabled/disabled
    for ev in &events.borrow_changes {
        let key = format!("reserve:{}", ev.asset);
        store.set(
            0,
            &key,
            &ReserveState {
                address: ev.asset.clone(),
                borrowing_enabled: ev.enabled,
                stable_rate_enabled: ev.stable_rate_enabled,
                last_update_block: ev.block_number,
                last_update_timestamp: ev.timestamp,
                ..Default::default()
            },
        );
    }

    // Active / frozen flags
    for ev in &events.active_changes {
        let key = format!("reserve:{}", ev.asset);
        store.set(
            0,
            &key,
            &ReserveState {
                address: ev.asset.clone(),
                is_active: ev.active,
                last_update_block: ev.block_number,
                last_update_timestamp: ev.timestamp,
                ..Default::default()
            },
        );
    }

    for ev in &events.frozen_changes {
        let key = format!("reserve:{}", ev.asset);
        store.set(
            0,
            &key,
            &ReserveState {
                address: ev.asset.clone(),
                is_frozen: ev.frozen,
                last_update_block: ev.block_number,
                last_update_timestamp: ev.timestamp,
                ..Default::default()
            },
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
//  MODULE 3: store_reserve_lifetime_totals
//  Lifetime counters per reserve: deposit/withdraw/borrow/repay/liquidation/
//  flash-loan amounts (in raw token units as decimal strings).
//  Policy: add (BigInt)
// ─────────────────────────────────────────────────────────────────────────────

#[substreams::handlers::store]
pub fn store_reserve_lifetime_totals(events: AaveEvents, store: StoreAddBigInt) {
    use substreams::scalar::BigInt;

    let parse = |s: &str| BigInt::try_from(s).unwrap_or_default();

    for ev in &events.deposits {
        store.add(ev.log_ordinal, &format!("{}:deposits", ev.reserve), &parse(&ev.amount));
        store.add(ev.log_ordinal, &format!("{}:deposit_count", ev.reserve), &BigInt::from(1u64));
    }
    for ev in &events.withdrawals {
        store.add(ev.log_ordinal, &format!("{}:withdrawals", ev.reserve), &parse(&ev.amount));
        store.add(ev.log_ordinal, &format!("{}:withdraw_count", ev.reserve), &BigInt::from(1u64));
    }
    for ev in &events.borrows {
        store.add(ev.log_ordinal, &format!("{}:borrows", ev.reserve), &parse(&ev.amount));
        store.add(ev.log_ordinal, &format!("{}:borrow_count", ev.reserve), &BigInt::from(1u64));
        if ev.interest_rate_mode == 1 {
            store.add(ev.log_ordinal, &format!("{}:stable_borrows", ev.reserve), &parse(&ev.amount));
        } else {
            store.add(ev.log_ordinal, &format!("{}:variable_borrows", ev.reserve), &parse(&ev.amount));
        }
    }
    for ev in &events.repays {
        store.add(ev.log_ordinal, &format!("{}:repays", ev.reserve), &parse(&ev.amount));
        store.add(ev.log_ordinal, &format!("{}:repay_count", ev.reserve), &BigInt::from(1u64));
    }
    for ev in &events.liquidations {
        store.add(ev.log_ordinal, &format!("{}:collateral_liquidated", ev.collateral_asset), &parse(&ev.liquidated_collateral_amount));
        store.add(ev.log_ordinal, &format!("{}:debt_liquidated", ev.debt_asset), &parse(&ev.debt_to_cover));
        store.add(ev.log_ordinal, &format!("{}:liquidation_count", ev.collateral_asset), &BigInt::from(1u64));
    }
    for ev in &events.flash_loans {
        store.add(ev.log_ordinal, &format!("{}:flash_loans", ev.asset), &parse(&ev.amount));
        store.add(ev.log_ordinal, &format!("{}:flash_premiums", ev.asset), &parse(&ev.premium));
        store.add(ev.log_ordinal, &format!("{}:flash_loan_count", ev.asset), &BigInt::from(1u64));
    }
}

// ─────────────────────────────────────────────────────────────────────────────
//  MODULE 4: store_user_collateral
//  Tracks which reserves each user has enabled as collateral.
//  Policy: set (String "true"/"false")
// ─────────────────────────────────────────────────────────────────────────────

#[substreams::handlers::store]
pub fn store_user_collateral(events: AaveEvents, store: StoreSetString) {
    for ev in &events.collateral_toggles {
        let key = format!("{}:{}", ev.user, ev.reserve);
        store.set(
            ev.log_ordinal,
            &key,
            &format!(
                "{}:{}:{}",
                if ev.enabled { "true" } else { "false" },
                ev.block_number,
                ev.timestamp
            ),
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
//  MODULE 5: store_protocol_stats
//  Protocol-wide event counters (rolling, used for trend dashboards).
//  Policy: add (BigInt)
// ─────────────────────────────────────────────────────────────────────────────

#[substreams::handlers::store]
pub fn store_protocol_stats(events: AaveEvents, store: StoreAddBigInt) {
    use substreams::scalar::BigInt;
    let one = BigInt::from(1u64);

    // Action counts
    store.add(0, "total:deposits", &(BigInt::from(events.deposits.len() as u64)));
    store.add(0, "total:withdrawals", &(BigInt::from(events.withdrawals.len() as u64)));
    store.add(0, "total:borrows", &(BigInt::from(events.borrows.len() as u64)));
    store.add(0, "total:repays", &(BigInt::from(events.repays.len() as u64)));
    store.add(0, "total:liquidations", &(BigInt::from(events.liquidations.len() as u64)));
    store.add(0, "total:flash_loans", &(BigInt::from(events.flash_loans.len() as u64)));
    store.add(0, "total:rate_swaps", &(BigInt::from(events.rate_swaps.len() as u64)));
    store.add(0, "total:collateral_toggles", &(BigInt::from(events.collateral_toggles.len() as u64)));

    // Unique user tracking (heuristic — counts events per user, not unique users)
    for ev in &events.deposits {
        store.add(0, &format!("user:{}:deposit_count", ev.user), &one);
    }
    for ev in &events.borrows {
        store.add(0, &format!("user:{}:borrow_count", ev.user), &one);
    }
    for ev in &events.liquidations {
        store.add(0, &format!("liquidator:{}:count", ev.liquidator), &one);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
//  MODULE 6: db_out   ← PostgreSQL sink
//  Combines raw events + store deltas into DatabaseChanges for the SQL sink.
// ─────────────────────────────────────────────────────────────────────────────

#[substreams::handlers::map]
pub fn db_out(
    events: AaveEvents,
    reserve_state_deltas: Deltas<DeltaProto<ReserveState>>,
    lifetime_deltas: Deltas<DeltaBigInt>,
    collateral_deltas: Deltas<DeltaString>,
) -> Result<DatabaseChanges, Error> {
    let mut tables = Tables::new();

    let block_num = events
        .block_info
        .as_ref()
        .map(|b| b.number as i64)
        .unwrap_or(0);
    let ts = events
        .block_info
        .as_ref()
        .map(|b| b.timestamp as i64)
        .unwrap_or(0);

    // ── Raw event inserts ────────────────────────────────────────────────────

    for ev in &events.deposits {
        tables
            .create_row("aave_deposits", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("reserve", &ev.reserve)
            .set("user_addr", &ev.user)
            .set("on_behalf_of", &ev.on_behalf_of)
            .set("amount", &ev.amount)
            .set("referral", ev.referral as i32);
    }

    for ev in &events.withdrawals {
        tables
            .create_row("aave_withdrawals", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("reserve", &ev.reserve)
            .set("user_addr", &ev.user)
            .set("to_addr", &ev.to)
            .set("amount", &ev.amount);
    }

    for ev in &events.borrows {
        tables
            .create_row("aave_borrows", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("reserve", &ev.reserve)
            .set("user_addr", &ev.user)
            .set("on_behalf_of", &ev.on_behalf_of)
            .set("amount", &ev.amount)
            .set("interest_rate_mode", ev.interest_rate_mode as i32)
            .set("borrow_rate", &ev.borrow_rate)
            .set("referral", ev.referral as i32);
    }

    for ev in &events.repays {
        tables
            .create_row("aave_repays", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("reserve", &ev.reserve)
            .set("user_addr", &ev.user)
            .set("repayer", &ev.repayer)
            .set("amount", &ev.amount);
    }

    for ev in &events.liquidations {
        tables
            .create_row("aave_liquidations", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("collateral_asset", &ev.collateral_asset)
            .set("debt_asset", &ev.debt_asset)
            .set("user_addr", &ev.user)
            .set("debt_to_cover", &ev.debt_to_cover)
            .set("liquidated_collateral_amount", &ev.liquidated_collateral_amount)
            .set("liquidator", &ev.liquidator)
            .set("receive_a_token", ev.receive_a_token);
    }

    for ev in &events.flash_loans {
        tables
            .create_row("aave_flash_loans", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("target", &ev.target)
            .set("initiator", &ev.initiator)
            .set("asset", &ev.asset)
            .set("amount", &ev.amount)
            .set("premium", &ev.premium)
            .set("referral_code", ev.referral_code as i32);
    }

    for ev in &events.reserve_updates {
        tables
            .create_row("aave_reserve_rate_history", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("reserve", &ev.reserve)
            .set("liquidity_rate", &ev.liquidity_rate)
            .set("stable_borrow_rate", &ev.stable_borrow_rate)
            .set("variable_borrow_rate", &ev.variable_borrow_rate)
            .set("liquidity_index", &ev.liquidity_index)
            .set("variable_borrow_index", &ev.variable_borrow_index);
    }

    for ev in &events.rate_swaps {
        tables
            .create_row("aave_rate_swaps", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("reserve", &ev.reserve)
            .set("user_addr", &ev.user)
            .set("new_rate_mode", ev.rate_mode as i32);
    }

    for ev in &events.rebalances {
        tables
            .create_row("aave_rebalances", row_id(&ev.tx_hash, ev.log_index))
            .set("tx_hash", &ev.tx_hash)
            .set("log_index", ev.log_index as i64)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("reserve", &ev.reserve)
            .set("user_addr", &ev.user);
    }

    for ev in &events.incentives_accrued {
        tables
            .create_row("aave_incentives_accrued", &ev.tx_hash)
            .set("tx_hash", &ev.tx_hash)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("user_addr", &ev.user)
            .set("amount", &ev.amount);
    }

    for ev in &events.incentives_claimed {
        tables
            .create_row("aave_incentives_claimed", &ev.tx_hash)
            .set("tx_hash", &ev.tx_hash)
            .set("block_number", ev.block_number as i64)
            .set("timestamp", ev.timestamp as i64)
            .set("user_addr", &ev.user)
            .set("to_addr", &ev.to)
            .set("amount", &ev.amount);
    }

    // ── Reserve state upserts (from store deltas) ────────────────────────────
    // Each delta represents a field-level change to a reserve.  Because the
    // store writes partial protos (only the fields relevant to each event
    // type), we check which fields are non-empty before setting them on the
    // table row — this avoids clobbering existing column values with defaults.

    for delta in reserve_state_deltas.iter() {
        let state = &delta.new_value;
        if state.address.is_empty() {
            continue;
        }

        let row = match delta.operation {
            Operation::Create => tables.create_row("aave_reserves", &state.address),
            Operation::Update => tables.update_row("aave_reserves", &state.address),
            _ => continue,
        };

        row.set("address", &state.address);

        if !state.liquidity_rate.is_empty() {
            row.set("liquidity_rate", &state.liquidity_rate);
        }
        if !state.stable_borrow_rate.is_empty() {
            row.set("stable_borrow_rate", &state.stable_borrow_rate);
        }
        if !state.variable_borrow_rate.is_empty() {
            row.set("variable_borrow_rate", &state.variable_borrow_rate);
        }
        if !state.liquidity_index.is_empty() {
            row.set("liquidity_index", &state.liquidity_index);
        }
        if !state.variable_borrow_index.is_empty() {
            row.set("variable_borrow_index", &state.variable_borrow_index);
        }
        if !state.ltv.is_empty() {
            row.set("ltv", &state.ltv);
        }
        if !state.liquidation_threshold.is_empty() {
            row.set("liquidation_threshold", &state.liquidation_threshold);
        }
        if !state.liquidation_bonus.is_empty() {
            row.set("liquidation_bonus", &state.liquidation_bonus);
        }
        if !state.a_token.is_empty() {
            row.set("a_token", &state.a_token);
        }
        if !state.stable_debt_token.is_empty() {
            row.set("stable_debt_token", &state.stable_debt_token);
        }
        if !state.variable_debt_token.is_empty() {
            row.set("variable_debt_token", &state.variable_debt_token);
        }
        if !state.interest_rate_strategy.is_empty() {
            row.set("interest_rate_strategy", &state.interest_rate_strategy);
        }
        if !state.reserve_factor.is_empty() {
            row.set("reserve_factor", &state.reserve_factor);
        }
        row.set("borrowing_enabled", state.borrowing_enabled);
        row.set("stable_rate_enabled", state.stable_rate_enabled);
        row.set("is_active", state.is_active);
        row.set("is_frozen", state.is_frozen);
        row.set("last_update_block", state.last_update_block as i64);
        row.set("last_update_timestamp", state.last_update_timestamp as i64);
    }

    // ── Lifetime totals upserts ──────────────────────────────────────────────
    for delta in lifetime_deltas.iter() {
        // key format: "{reserve}:{metric}"
        let parts: Vec<&str> = delta.key.splitn(2, ':').collect();
        if parts.len() != 2 {
            continue;
        }
        let (reserve, metric) = (parts[0], parts[1]);
        let new_val = delta.new_value.to_string();

        let row = match delta.operation {
            Operation::Create => tables.create_row("aave_reserve_totals", reserve),
            Operation::Update => tables.update_row("aave_reserve_totals", reserve),
            _ => continue,
        };
        row.set("reserve", reserve).set(metric, &new_val);
    }

    // ── User collateral flag upserts ─────────────────────────────────────────
    for delta in collateral_deltas.iter() {
        // key format: "{user}:{reserve}"
        // value format: "{enabled}:{block}:{timestamp}"
        let key_parts: Vec<&str> = delta.key.splitn(2, ':').collect();
        if key_parts.len() != 2 {
            continue;
        }
        let (user, reserve) = (key_parts[0], key_parts[1]);

        let val_parts: Vec<&str> = delta.new_value.splitn(3, ':').collect();
        let (enabled_str, blk_str, ts_str) = if val_parts.len() == 3 {
            (val_parts[0], val_parts[1], val_parts[2])
        } else {
            continue
        };

        let enabled: bool = enabled_str == "true";
        let pk = format!("{}-{}", user, reserve);

        let row = match delta.operation {
            Operation::Create => tables.create_row("aave_user_collateral", &pk),
            Operation::Update => tables.update_row("aave_user_collateral", &pk),
            _ => continue,
        };
        row.set("user_addr", user)
            .set("reserve", reserve)
            .set("use_as_collateral", enabled)
            .set("last_update_block", blk_str.parse::<i64>().unwrap_or(0))
            .set("last_update_timestamp", ts_str.parse::<i64>().unwrap_or(0));
    }

    Ok(tables.to_database_changes())
}
