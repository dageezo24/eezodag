//! executor/types.rs
//! Core types for the node-side block executor (T54 – Parallel Executor).
//!
//! This file defines the minimal abstract interface used by both:
//!   • single-threaded executor (`single.rs`)
//!   • parallel executor (`parallel.rs`)
//!
//! Consensus runner will call `Executor::execute_block(...)`.

use std::time::Duration;

use eezo_ledger::{Block, SignedTx};

// =======================================================================
// T54 — PARALLEL EXECUTOR CORE TYPES
// =======================================================================

/// Input to the executor: a selected batch of mempool txs for this block.
#[derive(Debug)]
pub struct ExecInput {
    /// All signed txs chosen for this block.
    pub txs: Vec<SignedTx>,

    /// The height being built (for debug/logs only).
    pub height: u64,
}

impl ExecInput {
    pub fn new(txs: Vec<SignedTx>, height: u64) -> Self {
        Self { txs, height }
    }
}

/// Output produced by the executor after executing all txs.
#[derive(Debug)]
pub struct ExecOutcome {
    /// If all txs succeeded → `Ok(Block)`.
    /// Otherwise → `Err(String)` (executor-local error message).
    pub result: Result<Block, String>,

    /// How long execution took, including parallel scheduling.
    pub elapsed: Duration,

    /// Number of txs that ended up included in the block.
    pub tx_count: usize,
}

impl ExecOutcome {
    pub fn new(result: Result<Block, String>, elapsed: Duration, tx_count: usize) -> Self {
        Self { result, elapsed, tx_count }
    }
}

/// The abstract executor interface (simplified for DAG migration).
/// Legacy HotStuff executor has been removed.
/// This interface is retained for parallel executor compatibility.
/// Primary execution path: DAG runner → DagExecutorShim
pub trait Executor: Send + Sync {
    // Stub - not actively used (DAG shim bypasses this)
    fn execute_block(
        &self,
        input: ExecInput,
    ) -> ExecOutcome;
}