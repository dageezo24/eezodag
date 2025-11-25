// crates/node/src/dag_runner.rs
// A18: DAG-BFT Consensus Runner
//
// Replaces HotStuff consensus runner with DAG-backed BFT.
// Drives consensus by ordering DAG rounds and feeding bundles to executor shim.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::time::{interval, Duration};
use tokio::sync::Mutex;

use consensus_dag::{
    DagStore, OrderingEngine, DAWorker, DagExecutorShim,
    Round, OrderedBundle, VertexId, PayloadId, DagNode,
};
// ⚠️ NEW: Import concrete state types from eezo_ledger
use eezo_ledger::{Block, BlockHeader, Accounts, Supply}; 
use num_cpus; // Required for apply_block_stm threads

// ✅ PATCH 1: Import STM and necessary types
use crate::executor::{apply_block_stm, ExecCtx, ExecInput};
use eezo_ledger::SignedTx;

#[cfg(feature = "metrics")]
use crate::metrics::{bridge_emitted_inc, bridge_latest_set};

#[cfg(feature = "checkpoints")]
use eezo_ledger::checkpoints::{
    is_checkpoint_height, BridgeHeader, write_checkpoint_json_default,
};

// 🔥 Patch 1 — Replace the entire AppStateSTM trait
// Minimal interface the DAG runner needs from AppState:
// the concrete ledger state handles.
pub trait AppStateSTM: Send + Sync + 'static {
    fn accounts(&self) -> Arc<tokio::sync::Mutex<Accounts>>;
    fn supply(&self)   -> Arc<tokio::sync::Mutex<Supply>>;
}


/// DAG Runner Handle - replaces CoreRunnerHandle for DAG consensus
pub struct DagRunnerHandle {
    stop: Arc<AtomicBool>,
    // store JoinHandle behind a mutex'd Option so join() can borrow & take it once
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl DagRunnerHandle {
    /// Spawn the DAG runner with given tick interval (milliseconds)
    pub fn spawn<S>(
        tick_ms: u64,
        store: Arc<DagStore>,            // <- T54.1.3: Arc<RwLock<DagStore>> -> Arc<DagStore>
        ordering: Arc<OrderingEngine>,
        da_worker: Arc<DAWorker>,
        state: Arc<S>, // Added AppState for STM access
        checkpoint_dir: Option<std::path::PathBuf>,
    ) -> Self 
    where
        S: AppStateSTM,
        // 🔥 Patch 2: Deleted the following lines:
        // <S as AppStateSTM>::Accounts: eezo_ledger::state::Accounts + Clone,
        // <S as AppStateSTM>::Supply: eezo_ledger::state::Supply + Clone,
    {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();

        // Initialize the shim and set the execution hook
        let mut shim = DagExecutorShim::new(
            store.clone(),
            ordering.clone(),
            da_worker.clone(),
            10,
        );

        // ✅ PATCH 2: Create the execution hook right before shim is passed into spawn()
        // --------------------------------------------
        // NEW: Wire the STM executor into the DAG shim
        // --------------------------------------------
        let accounts = state.accounts();
        let supply   = state.supply();

        let exec_hook = std::sync::Arc::new(move |height: u64, txs: &[SignedTx]| -> Result<(), String> {
            // Note: ExecCtx::new now expects Arc<Mutex<...>>
            let ctx = ExecCtx::new(accounts.clone(), supply.clone());
            let input = ExecInput::new(txs.to_vec(), height, ctx);

            // threads: use number of cores (safe default)
            let outcome = apply_block_stm(num_cpus::get(), input);

            match outcome.result {
                Ok(()) => Ok(()),
                Err(e) => Err(format!("STM apply failed: {e}")),
            }
        });

        shim.set_exec_hook(exec_hook);
        
        let join_handle = tokio::spawn(async move {
            log::info!("DagRunner: starting (tick={}ms)", tick_ms);
            
            let mut ticker = interval(Duration::from_millis(tick_ms));
            let mut current_round = Round(0);
            let mut prev_hash = [0u8; 32]; // Genesis
            let mut block_height = 0u64;

            loop {
                ticker.tick().await;

                if stop_clone.load(Ordering::Relaxed) {
                    log::info!("DagRunner: stopping");
                    break;
                }

                // Try to order next round
                // A21-A22: No lock needed - DagStore uses internal DashMap
                if let Some(bundle) = ordering.try_order_round(&store, current_round) {

                    log::debug!(
                        "DagRunner: ordered round {} with {} vertices, {} txs",
                        bundle.round.as_u64(),
                        bundle.vertices.len(),
                        bundle.tx_count
                    );

                    // Process bundle through executor shim
                    match shim.process_bundle(bundle.clone(), prev_hash).await {
                        Ok(block) => {
                            block_height += 1;
                            prev_hash = block.header.hash(); // A21-A22: use hash() instead of block_hash()

                            log::info!(
                                "DagRunner: finalized block height={} round={} txs={}",
                                block_height,
                                bundle.round.as_u64(),
                                bundle.tx_count
                            );

                            // Emit checkpoint if needed
                            #[cfg(feature = "checkpoints")]
                            {
                                const CHECKPOINT_INTERVAL: u64 = 2048; // T54.1.2 A21-A22
                                if is_checkpoint_height(block_height, CHECKPOINT_INTERVAL) {
                                    if let Some(ref dir) = checkpoint_dir {
                                        emit_checkpoint(&block, block_height, dir);
                                    }
                                }
                            }

                            // Update round
                            current_round = current_round.next();
                        }
                        Err(e) => {
                            log::error!("DagRunner: bundle processing failed: {}", e);
                            // TODO: Retry logic - for now just continue
                        }
                    }
                } 
                // T54.1.3: Removed 'else { drop(store_guard); }' branch as locking is gone.

                // Handle DA timeouts
                let timed_out = da_worker.check_timeouts(10); // 10 sec timeout
                if !timed_out.is_empty() {
                    log::warn!("DagRunner: {} payloads timed out, retrying", timed_out.len());
                    
                    for payload_id in timed_out {
                        if let Some(_missing) = da_worker.retry_fetch(&payload_id) {
                            // In a real implementation, we'd request missing chunks from network
                            // For now, just log
                            log::debug!("DagRunner: retry fetch for payload {:?}", payload_id);
                        }
                    }
                }
            }

            log::info!("DagRunner: stopped");
        });

        Self { stop, join: Mutex::new(Some(join_handle)) }
    }

    /// Signal the runner to stop
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// Wait for the runner to finish
    pub async fn join(&self) {
        if let Some(handle) = self.join.lock().await.take() {
            let _ = handle.await;
        }
    }
}

/// Emit checkpoint for a finalized block
#[cfg(feature = "checkpoints")]
fn emit_checkpoint(block: &Block, height: u64, _dir: &std::path::Path) {
    // A21-A22: Updated to use new BridgeHeader fields
    let bridge_header = BridgeHeader::new(
        height,
        block.header.hash(),           // header_hash (not block_hash)
        [0u8; 32],                      // state_root_v2 (TODO: compute from state)
        block.header.tx_root,           // tx_root_v2
        block.header.timestamp_ms / 1000, // timestamp (convert ms to secs)
        2,                              // finality_depth (DAG-BFT: 2 rounds for safety)
    );

    match write_checkpoint_json_default(&bridge_header) {
        Ok(_) => {
            log::info!("DagRunner: emitted checkpoint height={}", height);
            
            #[cfg(feature = "metrics")]
            {
                bridge_emitted_inc();
                crate::metrics::bridge_latest_set(height);
            }
        }
        Err(e) => {
            log::error!("DagRunner: failed to emit checkpoint height={}: {}", height, e);
        }
    }
}

/// DAG status for /dag/status endpoint
#[derive(serde::Serialize)]
pub struct DagStatus {
    pub round_head: u64,
    pub vertices_ready: usize,
    pub inflight_payloads: usize,
    pub committed_vertices: usize,
}

impl DagStatus {
    pub fn from_components(
        store: &DagStore,
        current_round: Round,
        _da_worker: &DAWorker,
    ) -> Self {
        // Get ready vertices for current round
        let ready = store.get_ready_round(current_round);
        
        // Count total vertices in store (approximation via DashMap len)
        let committed_vertices = 0; // TODO: Add counter to DagStore
        
        // Count in-flight payloads (approximation)
        let inflight_payloads = 0; // TODO: Add method to DAWorker

        Self {
            round_head: current_round.as_u64(),
            vertices_ready: ready.len(),
            inflight_payloads,
            committed_vertices,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // ⚠️ NEW: Use concrete state types, not the old trait mock types
    // Note: MockAccounts/MockSupply imports are removed as they are no longer traits
    // and we're using the real structs wrapped in a Mutex.

    // Define a mock AppState for testing purposes
    struct MockAppState {
        // Use the concrete types wrapped in Mutex
        accounts: Arc<Mutex<Accounts>>, 
        supply: Arc<Mutex<Supply>>,
    }

    // ⚠️ NEW: Implement the new AppStateSTM trait
    impl AppStateSTM for MockAppState {
        fn accounts(&self) -> Arc<tokio::sync::Mutex<Accounts>> { self.accounts.clone() }
        fn supply(&self)   -> Arc<tokio::sync::Mutex<Supply>> { self.supply.clone() }
    }


    #[tokio::test]
    async fn test_dag_runner_stop() {
        // T54.1.3: Updated test setup to remove RwLock wrappers
        let (store, ordering, da_worker) = consensus_dag::initialize();
        
        let store_arc     = Arc::new(store);
        let ordering_arc  = Arc::new(ordering);
        let da_worker_arc = Arc::new(da_worker);

        // Mock state components: Initialize concrete state structs
        let mock_state = Arc::new(MockAppState {
            accounts: Arc::new(Mutex::new(Accounts::new())), 
            supply: Arc::new(Mutex::new(Supply::new())),
        });

        let handle = DagRunnerHandle::spawn(
            100, // 100ms tick
            store_arc,
            ordering_arc,
            da_worker_arc,
            mock_state, // Pass mock state
            None,
        );

        // Let it run briefly
        tokio::time::sleep(Duration::from_millis(250)).await;

        // Stop it
        handle.stop();
        handle.join().await;
    }
}