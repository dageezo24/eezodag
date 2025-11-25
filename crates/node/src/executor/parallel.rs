//! executor/parallel.rs
//!
//! T54.1.3 — executor façade.
//! This file used to hold the wave scheduler. In EEZO v2 it becomes a
//! *thin delegator* that forwards to the Block-STM engine implemented in
//! `executor::stm` (MVCC + optimistic retries).
//! Keeping the public type `ParallelExecutor` minimizes churn to callers.

use std::time::Duration;
use crate::executor::{ExecInput, ExecOutcome, Executor};
use crate::executor::stm; // new module added in T54.1.3

/// Parallel executor using conflict-free wave scheduling.
pub struct ParallelExecutor {
    threads: usize,
}

impl ParallelExecutor {
    pub fn new(threads: usize) -> Self {
        Self { threads }
    }
}

/// T54.1.3: this executor now *delegates* to the Block-STM engine (executor::stm).
impl Executor for ParallelExecutor {
    fn execute_block(
        &self,
        input: ExecInput,
    ) -> ExecOutcome {
        // NOTE: `stm::apply_block_stm` is implemented in `executor/stm.rs`
        // and returns a fully formed `ExecOutcome` (block or error + timings).
        stm::apply_block_stm(self.threads, input)
    }
}