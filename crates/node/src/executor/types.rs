//! executor/types.rs
//! Core types for the node-side block executor (T54 – Parallel Executor).
//!
//! This file defines the minimal abstract interface used by both:
//!   • single-threaded executor (`single.rs`)
//!   • parallel executor (`parallel.rs`)
//!
//! Consensus runner will call `Executor::execute_block(...)`.

use std::time::Duration;

use eezo_ledger::SignedTx;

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
	
    // new: executor context used by STM to access state
    pub ctx: ExecCtx,
}

/// executor context (state handles needed by STM)
/// Uses std::sync::Mutex for synchronous locking (called from sync exec_hook)
#[derive(Clone, Debug)]
pub struct ExecCtx {
    pub accounts: std::sync::Arc<std::sync::Mutex<eezo_ledger::Accounts>>,
    pub supply:   std::sync::Arc<std::sync::Mutex<eezo_ledger::Supply>>,
}

impl ExecInput {
    pub fn new(txs: Vec<SignedTx>, height: u64, ctx: ExecCtx) -> Self {
        Self { txs, height, ctx }
    }
    /// Convenience constructor when you already have the raw handles.
    pub fn from_handles(
        txs: Vec<SignedTx>,
        height: u64,
        accounts: std::sync::Arc<std::sync::Mutex<eezo_ledger::Accounts>>,
        supply:   std::sync::Arc<std::sync::Mutex<eezo_ledger::Supply>>,
    ) -> Self {
        Self {
            txs,
            height,
            ctx: ExecCtx { accounts, supply },
        }
    }
}

impl ExecCtx {
    /// Build an ExecCtx from the two shared state handles.
    pub fn new(
        accounts: std::sync::Arc<std::sync::Mutex<eezo_ledger::Accounts>>,
        supply:   std::sync::Arc<std::sync::Mutex<eezo_ledger::Supply>>,
    ) -> Self {
        Self { accounts, supply }
    }
}

/// Output produced by the executor after executing all txs.
#[derive(Debug)]
pub struct ExecOutcome {
    /// If all txs succeeded → `Ok(Block)`.
    /// Otherwise → `Err(String)` (executor-local error message).
    pub result: Result<(), String>,

    /// How long execution took, including parallel scheduling.
    pub elapsed: Duration,

    /// Number of txs that ended up included in the block.
    pub tx_count: usize,
}

impl ExecOutcome {
    pub fn new(result: Result<(), String>, elapsed: Duration, tx_count: usize) -> Self {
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