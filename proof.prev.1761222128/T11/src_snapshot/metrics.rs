// crates/ledger/src/metrics.rs
#![cfg(feature = "metrics")]

use once_cell::sync::Lazy;
use prometheus::{
    register_histogram, register_int_counter, register_int_gauge,
    Histogram, IntCounter, IntGauge,
};

//
// Existing batch-verify + supply metrics
//

pub static VERIFY_BATCH_OK: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("verify_batch_ok", "OK msgs in batch").unwrap());

pub static VERIFY_BATCH_FAIL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("verify_batch_fail", "Failed msgs in batch").unwrap());

pub static VERIFY_BATCH_DUR_MS: Lazy<Histogram> =
    Lazy::new(|| register_histogram!("verify_batch_dur_ms", "Batch verification time (ms)").unwrap());

pub static SUPPLY_NATIVE_MINT_TOTAL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("supply_native_mint_total", "Total native mints (units)").unwrap());

pub static SUPPLY_BRIDGE_MINT_TOTAL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("supply_bridge_mint_total", "Total bridge mints (units)").unwrap());

pub static SUPPLY_BURN_TOTAL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("supply_burn_total", "Total burns (units)").unwrap());

pub static SUPPLY_CIRCULATING: Lazy<IntGauge> =
    Lazy::new(|| register_int_gauge!("supply_circulating", "Circulating supply (units)").unwrap());

/// Observe a batch verify event (counts + duration timer).
pub fn observe_batch(ok: usize, fail: usize, _dur_ms: f64) {
    let _t = VERIFY_BATCH_DUR_MS.start_timer();
    VERIFY_BATCH_OK.inc_by(ok as u64);
    VERIFY_BATCH_FAIL.inc_by(fail as u64);
    drop(_t);
}

/// Update circulating supply gauge.
#[inline]
pub fn observe_supply(s: &crate::Supply) {
    let circ = s.circulating();
    SUPPLY_CIRCULATING.set(circ as i64);
}

//
// NEW: Block-level counters used by consensus.rs (T11)
//

/// Total number of blocks proposed by this node (or process).
pub static BLOCK_PROPOSED_TOTAL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("block_proposed_total", "Blocks proposed").unwrap());

/// Total number of blocks successfully applied to state.
pub static BLOCK_APPLIED_TOTAL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("block_applied_total", "Blocks applied").unwrap());

/// Total transactions included across all applied (or proposed) blocks.
pub static TXS_INCLUDED_TOTAL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("txs_included_total", "Transactions included in blocks").unwrap());

/// Sum of fees collected across all blocks (atoms / smallest unit).
pub static FEES_COLLECTED_TOTAL: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!("fees_collected_total", "Total fees collected (atoms)").unwrap());

/// Convenience: call when a block has been assembled/proposed (before apply).
#[inline]
pub fn observe_block_proposed(tx_count: u32, fee_total_atoms: u64) {
    BLOCK_PROPOSED_TOTAL.inc();
    TXS_INCLUDED_TOTAL.inc_by(tx_count as u64);
    FEES_COLLECTED_TOTAL.inc_by(fee_total_atoms);
}

/// Convenience: call after a block has been successfully applied to state.
#[inline]
pub fn observe_block_applied() {
    BLOCK_APPLIED_TOTAL.inc();
}
