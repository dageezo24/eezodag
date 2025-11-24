//! executor/single.rs
//!
//! Single-threaded executor stub (legacy code removed).
//! DAG-BFT uses DagExecutorShim instead.

/// Simple single-threaded executor stub.
/// Legacy HotStuff code has been removed.
/// Use DAG runner with DagExecutorShim for block execution.
pub struct SingleExecutor;

impl SingleExecutor {
    pub fn new() -> Self {
        Self
    }
}

impl Default for SingleExecutor {
    fn default() -> Self {
        Self::new()
    }
}
