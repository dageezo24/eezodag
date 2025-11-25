// crates/node/src/dag_runner.rs
// A18: DAG-BFT Consensus Runner
//
// Replaces HotStuff consensus runner with DAG-backed BFT.
// Drives consensus by ordering DAG rounds and feeding bundles to executor shim.
// T54.1.4: Added vertex producer to inject mempool transactions into DAG.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::time::{interval, Duration};
use tokio::sync::{Mutex, RwLock};

use consensus_dag::{
    DagStore, OrderingEngine, DAWorker, DagExecutorShim, PayloadBuilder,
    Round, OrderedBundle, VertexId, PayloadId, DagNode, AuthorId,
};
// ⚠️ NEW: Import concrete state types from eezo_ledger
use eezo_ledger::{Block, BlockHeader, Accounts, Supply}; 
use num_cpus; // Required for apply_block_stm threads

// ✅ PATCH 1: Import STM and necessary types
use crate::executor::{apply_block_stm, ExecCtx, ExecInput};
use crate::mempool::SharedMempool;
use eezo_ledger::SignedTx;

#[cfg(feature = "metrics")]
use crate::metrics::{bridge_emitted_inc, bridge_latest_set};

#[cfg(feature = "checkpoints")]
use eezo_ledger::checkpoints::{
    is_checkpoint_height, BridgeHeader, write_checkpoint_json_default,
};

// Minimal interface the DAG runner needs from AppState:
// the concrete ledger state handles (using std::sync::Mutex for sync exec_hook).
pub trait AppStateSTM: Send + Sync + 'static {
    fn accounts(&self) -> Arc<std::sync::Mutex<Accounts>>;
    fn supply(&self)   -> Arc<std::sync::Mutex<Supply>>;
    /// Access to the shared mempool for vertex production
    fn mempool(&self) -> SharedMempool;
}


/// DAG Runner Handle - replaces CoreRunnerHandle for DAG consensus
pub struct DagRunnerHandle {
    stop: Arc<AtomicBool>,
    // store JoinHandle behind a mutex'd Option so join() can borrow & take it once
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
    // Shared current round for status endpoint
    current_round: Arc<RwLock<Round>>,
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
    {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();
        let current_round_shared = Arc::new(RwLock::new(Round(0)));
        let current_round_clone = current_round_shared.clone();

        // Initialize the shim and set the execution hook
        let mut shim = DagExecutorShim::new(
            store.clone(),
            ordering.clone(),
            da_worker.clone(),
            10,
        );

        // Wire the STM executor into the DAG shim
        let accounts = state.accounts();
        let supply   = state.supply();

        let exec_hook = std::sync::Arc::new(move |height: u64, txs: &[SignedTx]| -> Result<(), String> {
            let ctx = ExecCtx::new(accounts.clone(), supply.clone());
            let input = ExecInput::new(txs.to_vec(), height, ctx);
            let outcome = apply_block_stm(num_cpus::get(), input);

            match outcome.result {
                Ok(()) => Ok(()),
                Err(e) => Err(format!("STM apply failed: {e}")),
            }
        });

        shim.set_exec_hook(exec_hook);

        // Get mempool access for vertex production
        let mempool = state.mempool();
        
        // Author ID for this node - use EEZO_NODE_ID env var or generate deterministically
        // In production, this would be derived from the node's validator key
        let author_id = {
            let node_id_bytes: [u8; 32] = std::env::var("EEZO_NODE_ID")
                .ok()
                .and_then(|s| {
                    let trimmed = s.strip_prefix("0x").unwrap_or(&s);
                    hex::decode(trimmed).ok()
                })
                .and_then(|v| v.try_into().ok())
                .unwrap_or_else(|| {
                    // Default to a hash of hostname + PID for uniqueness
                    let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "default".to_string());
                    let pid = std::process::id();
                    let input = format!("{}:{}", hostname, pid);
                    *blake3::hash(input.as_bytes()).as_bytes()
                });
            AuthorId(node_id_bytes)
        };
        log::info!("DagRunner: using author_id={}", author_id);
        
        let join_handle = tokio::spawn(async move {
            log::info!("DagRunner: starting (tick={}ms)", tick_ms);
            
            let mut ticker = interval(Duration::from_millis(tick_ms));
            let mut current_round = Round(0);
            let mut prev_hash = [0u8; 32]; // Genesis
            let mut block_height = 0u64;
            let payload_builder = PayloadBuilder::new();
            
            // Target payload size (1MB default)
            let target_payload_bytes: usize = std::env::var("EEZO_DAG_BATCH_TARGET_BYTES")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(1_048_576);

            loop {
                ticker.tick().await;

                if stop_clone.load(Ordering::Relaxed) {
                    log::info!("DagRunner: stopping");
                    break;
                }

                // STEP 1: Produce a vertex from mempool transactions (T54.1.4)
                // This is the CRITICAL missing piece that connects mempool → DAG
                let peeked_txs = mempool.peek_by_bytes(target_payload_bytes).await;
                
                // Track tx hashes for later marking as included
                let peeked_hashes: Vec<crate::mempool::TxHash> = peeked_txs.iter()
                    .map(|tx_bytes| *blake3::hash(tx_bytes).as_bytes())
                    .collect();
                
                if !peeked_txs.is_empty() {
                    // Build payload from peeked transactions (raw bytes)
                    let (payload_bytes, payload_id) = payload_builder.build_payload(&peeked_txs);
                    
                    // Get parents from previous round (for round 0, no parents)
                    let parents: Vec<VertexId> = if current_round.as_u64() > 0 {
                        if let Some(prev_round) = current_round.prev() {
                            store.get_ready_round(prev_round)
                                .iter()
                                .map(|node| node.id)
                                .collect()
                        } else {
                            vec![]
                        }
                    } else {
                        vec![]
                    };
                    
                    // Create the DAG vertex
                    let timestamp = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs();
                    
                    let vertex = DagNode::new(
                        current_round,
                        parents,
                        payload_id,
                        author_id,
                        timestamp,
                    );
                    
                    // Store payload in DA worker cache (so executor can retrieve it)
                    da_worker.store_payload(payload_id, payload_bytes);
                    
                    // Store vertex in DAG store (uses interior mutability)
                    store.put_node(&vertex);
                    
                    log::info!(
                        "DagRunner: produced vertex id={} round={} txs={} payload_id={}",
                        vertex.id,
                        current_round.as_u64(),
                        peeked_txs.len(),
                        payload_id
                    );
                    
                    #[cfg(feature = "metrics")]
                    {
                        crate::metrics::EEZO_DAG_VERTICES_PRODUCED.inc();
                        crate::metrics::EEZO_DAG_TXS_IN_PAYLOAD.observe(peeked_txs.len() as f64);
                    }
                }

                // STEP 2: Try to order the current round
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
                            prev_hash = block.header.hash();

                            log::info!(
                                "DagRunner: finalized block height={} round={} txs={}",
                                block_height,
                                bundle.round.as_u64(),
                                bundle.tx_count
                            );
                            
                            // Pop the transactions we just committed from mempool
                            // Use the pre-computed hashes to mark the specific transactions
                            let committed = mempool.pop_batch(target_payload_bytes).await;
                            for entry in committed {
                                // Only mark as included if hash was in our peeked set
                                if peeked_hashes.contains(&entry.hash) {
                                    mempool.mark_included(&entry.hash, block_height, entry.bytes.len()).await;
                                }
                            }
                            
                            #[cfg(feature = "metrics")]
                            {
                                crate::metrics::EEZO_DAG_COMMITTED_VERTICES.inc_by(bundle.vertices.len() as u64);
                                // NOTE: EEZO_TXS_INCLUDED_TOTAL is incremented in STM executor per applied tx
                            }

                            // Emit checkpoint if needed
                            #[cfg(feature = "checkpoints")]
                            {
                                const CHECKPOINT_INTERVAL: u64 = 2048;
                                if is_checkpoint_height(block_height, CHECKPOINT_INTERVAL) {
                                    if let Some(ref dir) = checkpoint_dir {
                                        emit_checkpoint(&block, block_height, dir);
                                    }
                                }
                            }

                            // Advance round
                            current_round = current_round.next();
                            *current_round_clone.write().await = current_round;
                        }
                        Err(e) => {
                            log::error!("DagRunner: bundle processing failed: {}", e);
                        }
                    }
                }

                // STEP 3: Handle DA timeouts
                let timed_out = da_worker.check_timeouts(10);
                if !timed_out.is_empty() {
                    log::warn!("DagRunner: {} payloads timed out, retrying", timed_out.len());
                    
                    for payload_id in timed_out {
                        if let Some(_missing) = da_worker.retry_fetch(&payload_id) {
                            log::debug!("DagRunner: retry fetch for payload {:?}", payload_id);
                        }
                    }
                }
            }

            log::info!("DagRunner: stopped");
        });

        Self { 
            stop, 
            join: Mutex::new(Some(join_handle)),
            current_round: current_round_shared,
        }
    }

    /// Get current round (for status endpoint)
    pub async fn current_round(&self) -> Round {
        *self.current_round.read().await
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
    pub total_vertices: usize,
}

impl DagStatus {
    pub fn from_components(
        store: &DagStore,
        current_round: Round,
        da_worker: &DAWorker,
    ) -> Self {
        // Get ready vertices for current round
        let ready = store.get_ready_round(current_round);
        
        // Count total vertices in store
        let total_vertices = store.node_count();
        
        // Count in-flight payloads
        let inflight_payloads = da_worker.inflight_count();
        
        // Committed vertices is approximated by total - ready (already ordered)
        let committed_vertices = total_vertices.saturating_sub(ready.len());

        Self {
            round_head: current_round.as_u64(),
            vertices_ready: ready.len(),
            inflight_payloads,
            committed_vertices,
            total_vertices,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mempool::Mempool;
    // Use concrete state types for testing

    // Define a mock AppState for testing purposes
    struct MockAppState {
        accounts: Arc<std::sync::Mutex<Accounts>>, 
        supply: Arc<std::sync::Mutex<Supply>>,
        mempool: SharedMempool,
    }

    impl AppStateSTM for MockAppState {
        fn accounts(&self) -> Arc<std::sync::Mutex<Accounts>> { self.accounts.clone() }
        fn supply(&self)   -> Arc<std::sync::Mutex<Supply>> { self.supply.clone() }
        fn mempool(&self) -> SharedMempool { self.mempool.clone() }
    }


    #[tokio::test]
    async fn test_dag_runner_stop() {
        let (store, ordering, da_worker) = consensus_dag::initialize();
        
        let store_arc     = Arc::new(store);
        let ordering_arc  = Arc::new(ordering);
        let da_worker_arc = Arc::new(da_worker);

        // Mock state components with mempool
        let mock_state = Arc::new(MockAppState {
            accounts: Arc::new(std::sync::Mutex::new(Accounts::default())), 
            supply: Arc::new(std::sync::Mutex::new(Supply::default())),
            mempool: SharedMempool::new(Mempool::new(1000, 10_000_000, 100, 600)),
        });

        let handle = DagRunnerHandle::spawn(
            100, // 100ms tick
            store_arc,
            ordering_arc,
            da_worker_arc,
            mock_state,
            None,
        );

        // Let it run briefly
        tokio::time::sleep(Duration::from_millis(250)).await;

        // Stop it
        handle.stop();
        handle.join().await;
    }
}