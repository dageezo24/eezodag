#![cfg(feature = "metrics")]

use once_cell::sync::Lazy;
use prometheus::{
    register_histogram, register_int_counter, register_int_gauge,
    Histogram, HistogramOpts, IntCounter, IntGauge,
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
// Block-level counters used by consensus.rs (T11)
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

// NEW: block byte budget observability
pub static BLOCK_BYTES_USED: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!(
        "block_bytes_used",
        "Total bytes of txs included in blocks (sum across all blocks)"
    ).unwrap());

pub static BLOCK_BYTES_WASTED: Lazy<IntCounter> =
    Lazy::new(|| register_int_counter!(
        "block_bytes_wasted",
        "Total unutilized budget bytes across blocks (budget - used)"
    ).unwrap());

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

//
// New latency histograms for PR#2
//

/// Buckets for latency histograms in milliseconds.
fn ms_buckets() -> Vec<f64> {
    vec![1.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0]
}

/// Histogram for block proposal latency in milliseconds.
pub static BLOCK_PROPOSAL_DUR_MS: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("block_proposal_duration_ms", "Proposal latency (ms)")
        .buckets(ms_buckets());
    register_histogram!(opts).unwrap()
});

/// Histogram for block validation latency in milliseconds.
pub static VALIDATION_DUR_MS: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("validation_duration_ms", "Full validation latency (ms)")
        .buckets(ms_buckets());
    register_histogram!(opts).unwrap()
});

/// Histogram for state apply latency in milliseconds.
pub static STATE_APPLY_DUR_MS: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("state_apply_duration_ms", "State apply latency (ms)")
        .buckets(ms_buckets());
    register_histogram!(opts).unwrap()
});

/// Start a timer for block proposal latency.
#[inline]
pub fn start_proposal_timer() -> impl Drop { BLOCK_PROPOSAL_DUR_MS.start_timer() }

/// Start a timer for block validation latency.
#[inline]
pub fn start_validation_timer() -> impl Drop { VALIDATION_DUR_MS.start_timer() }

/// Start a timer for state apply latency.
#[inline]
pub fn start_apply_timer() -> impl Drop { STATE_APPLY_DUR_MS.start_timer() }

// NEW — persistence I/O timing
#[cfg(feature = "metrics")]
pub static PERSIST_WRITE_DUR_MS: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "persistence_write_duration_ms",
        "Total ms spent persisting blocks/headers to storage"
    ).unwrap()
});

#[cfg(feature = "metrics")]
pub static PERSIST_READ_DUR_MS: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "persistence_read_duration_ms",
        "Total ms spent reading blocks/headers from storage"
    ).unwrap()
});

#[cfg(feature = "metrics")]
pub static RECOVERY_DUR_MS: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "recovery_duration_ms",
        "Total ms spent on cold-start recovery"
    ).unwrap()
});

// --- T15.2 metrics ---
#[cfg(feature = "metrics")]
pub static SNAPSHOT_COUNT_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "snapshot_count_total",
        "Number of state snapshots taken"
    ).unwrap()
});

#[cfg(feature = "metrics")]
pub static REPLAY_BLOCKS_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "replay_blocks_total",
        "Blocks replayed during recovery"
    ).unwrap()
});

#[cfg(feature = "metrics")]
pub static STATE_SIZE_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    register_int_gauge!(
        "state_size_bytes",
        "Serialized size of the latest state snapshot in bytes"
    ).unwrap()
});