# EEZO v2 Migration Plan: DAG-BFT + Block-STM

## Status: IN PROGRESS

## Completed

### ✅ A1: consensus-dag Crate Created
- Full type system (VertexId, PayloadId, Round, AuthorId, DagNode, OrderedBundle)
- Deterministic DAG store with GC
- Gossip message types
- Payload builder (stub)
- Ordering engine (Bullshark-style)
- DA worker for data availability
- Metrics infrastructure
- All tests passing

## Critical Issues Requiring Clarification

### 🚨 RQ-1: HotStuff Remnants (crates/ledger/src/consensus.rs)

**Found:** HotStuff-like structures at lines 77-100:
- `Proposal` struct
- `PreVote` struct
- `PreCommit` struct
- `ConsensusMsgCore` enum
- Comment on line 37: "T27: HotStuff-like pipeline"

**Question:** Should these be:
1. Gated behind `legacy-hotstuff` feature flag?
2. Removed entirely and replaced with DAG messaging?
3. Left as-is (not actively used)?

**Action Required:** Confirmation before deletion

### 🚨 RQ-2: Global Mutexes on Hot Paths (crates/ledger/src/block.rs)

**Found:** Multiple global locks in `BlockBuildContext` (lines 749-761):
- `locks: Vec<Mutex<()>>` - per-bucket shard locks
- `supply_lock: Mutex<()>` - **CRITICAL HOT PATH**
- `collected: Mutex<Vec<SignedTx>>` - **HOT PATH**
- `fee_total: Mutex<u128>` - **HOT PATH**
- `error_flag: Mutex<Option<TxStateError>>` - error tracking

**Required Changes (A9):**
```rust
// Replace with:
struct BlockBuildContext {
    // Per-thread atomics
    fee_local: Vec<AtomicU128>,          // One per thread
    supply_local: Vec<AtomicI128>,       // One per thread
    local_collected: Vec<Vec<SignedTx>>, // One per thread
    
    // Merge deterministically at finalize
}
```

**Impact:** High - affects every transaction execution path

## Remaining Work

### A2: DAG Store ✓ (Completed in A1)

### A3: DAG Gossip + Networking Layer
**Status:** STUB - Network integration needed
**Files:** 
- `crates/net/` - Add DAG message handlers
- `crates/consensus-dag/src/gossip.rs` - Already has message types

**TODO:**
- Integrate with existing network layer
- Add full length checks
- Add parent existence verification
- Wire up to P2P stack

### A4: DAG Payload Builder
**Status:** STUB - Mempool integration needed
**File:** `crates/consensus-dag/src/builder.rs`

**TODO:**
- Implement non-destructive `peek(N)` from mempool
- Target ~1MB batches (EEZO_DAG_BATCH_TARGET_BYTES)
- Compute blake3 payload digests
- Never drain mempool directly

### A5: DAG Ordering Layer
**Status:** BASIC - Needs validation
**File:** `crates/consensus-dag/src/order.rs`

**TODO:**
- Validate determinism with comprehensive tests
- Implement threshold-based finalization
- Add round advancement logic

### A6: DA Worker
**Status:** STUB - Network integration needed
**File:** `crates/consensus-dag/src/da_worker.rs`

**TODO:**
- Implement actual network payload requests
- Add chunk transmission logic
- Ensure executor waits for payloads
- Never finalize without full data

### A7: Replace Node Consensus Runner
**Status:** NOT STARTED - BLOCKS ON RQ-1
**File:** `crates/node/src/consensus_runner.rs`

**Required Changes:**
1. Remove/gate HotStuff logic:
   - `run_one_slot()` calls
   - Leader rotation
   - QC processing
   - Votes
   - Slot timers

2. Add DAGRunner:
```rust
struct DAGRunner {
    dag: DagStore,
    engine: OrderingEngine,
    worker: DAWorker,
}

impl DAGRunner {
    async fn run(&mut self, executor: &dyn Executor) {
        loop {
            if let Some(bundle) = self.engine.try_order_round(&self.dag, current_round) {
                executor.apply(bundle);
                ledger.finalize_block();
            }
        }
    }
}
```

**Blocked By:** RQ-1 resolution

### A8: Executor Rewrite: Block-STM
**Status:** NOT STARTED - HIGH RISK
**File:** `crates/node/src/executor/parallel.rs`

**Current Architecture:**
- Wave-based scheduling (Sealevel-style)
- `build_waves_greedy()` - conflict detection
- `compact_waves_prefix()` - wave optimization
- `apply_hybrid_balancing()` - load balancing
- Bucket-based locking

**Required Changes:**
1. **Remove:**
   - `build_waves_greedy()` (line 88)
   - `merge_prefix_if_clean()` (line 143)
   - `compact_waves_prefix()` (line 176)
   - `apply_hybrid_balancing()` (line 272)
   - Wave structures and barriers

2. **Add:**
   - `mvhashmap.rs` - Multi-version hashmap
   - `stm.rs` - Software Transactional Memory workers
   - Optimistic execution with validation
   - Retry logic on conflicts
   - Per-thread local buffers
   - Deterministic merge at finalize

**New Architecture:**
```rust
// mvhashmap.rs
struct MVHashMap<K, V> {
    versions: HashMap<K, Vec<(TxId, V)>>,  // Key -> [(tx_id, value)]
}

// stm.rs
struct STMWorker {
    thread_id: usize,
    read_set: HashMap<Key, Version>,
    write_set: HashMap<Key, Value>,
}

impl STMWorker {
    fn execute_tx(&mut self, tx: &SignedTx) -> Result<(), Conflict> {
        // Read from MVHashMap
        // Write to local buffer
        // Validate at commit
    }
    
    fn validate(&self) -> bool {
        // Check read-set for conflicts
    }
    
    fn retry_on_conflict(&mut self, tx: &SignedTx) {
        // Re-execute with updated versions
    }
}
```

**Risk:** VERY HIGH - complete rewrite of execution engine
**Determinism:** Must maintain exact same order as current executor
**Testing:** Requires extensive validation before deployment

### A9: Ledger Upgrade (Remove Global Locks)
**Status:** DESIGN PHASE - BLOCKS ON A8
**File:** `crates/ledger/src/block.rs`

**Required Changes:**
```rust
struct BlockBuildContext {
    // OLD (to remove):
    fee_total: Mutex<u128>,               // ❌
    supply_lock: Mutex<()>,               // ❌
    collected: Mutex<Vec<SignedTx>>,      // ❌
    locks: Vec<Mutex<()>>,                // ❌
    
    // NEW (to add):
    thread_count: usize,
    fee_local: Vec<AtomicU128>,           // ✅ One per thread
    supply_local: Vec<AtomicI128>,        // ✅ One per thread
    local_collected: Vec<Vec<SignedTx>>,  // ✅ One per thread
}

impl BlockBuildContext {
    fn finalize_deterministic(&mut self) -> Block {
        // 1. Merge fee_local[] in thread order
        let total_fee = (0..self.thread_count)
            .map(|i| self.fee_local[i].load(Ordering::SeqCst))
            .sum();
        
        // 2. Merge supply_local[] in thread order
        let total_supply_delta = (0..self.thread_count)
            .map(|i| self.supply_local[i].load(Ordering::SeqCst))
            .sum();
        
        // 3. Merge local_collected[] preserving thread order
        let mut all_txs = Vec::new();
        for i in 0..self.thread_count {
            all_txs.extend(self.local_collected[i].drain(..));
        }
        
        // Build block...
    }
}
```

**Critical:** Merge order MUST be deterministic (thread-id order)

### A10: GPU Signature Verification Pipeline
**Status:** NOT STARTED
**Files:** 
- `crates/node/src/sigpool.rs`
- `crates/crypto/src/`

**Required:**
- Batch CPU ML-DSA verify
- Batch GPU verify (wgpu or CUDA)
- Parity checks (CPU vs GPU must match exactly)
- CPU fallback on mismatch
- Metrics for GPU/CPU discrepancies

### A11: Testing Suite
**Status:** NOT STARTED

**Required Tests:**
1. `serial_equivalence_ok` - Executor determinism
2. `gpu_vs_cpu_parity_ok` - Signature verification parity
3. `order_is_total_ok` - DAG ordering determinism
4. `da_timeout_retry_ok` - DA worker resilience
5. `persistence_replay_ok` - Replay from genesis
6. `network_reorder_ok` - Network message reordering
7. `ledger_invariants_ok` - State consistency

### A12: Acceptance Criteria
**Status:** NOT STARTED

**Validation Steps:**
1. ✅ `cargo check --workspace --all-features` - Currently passing
2. ⏳ `cargo test --workspace --all-features`
3. ⏳ Determinism replay: `for i in {1..5}; do EEZO_TEST_SEED=42 cargo test -p consensus-dag order_is_total_ok; done`
4. ⏳ Metrics verification (old wave metrics removed, new STM + DAG metrics added)
5. ⏳ TPS benchmark > 600 TPS
6. ⏳ DAG pipeline deadlock check
7. ⏳ Executor retry rate < 20% under normal load

## Architecture Decision Points

### 1. HotStuff Removal Strategy
**Options:**
- A. Feature flag (`legacy-hotstuff`) - allows gradual migration
- B. Complete removal - cleaner but riskier
- C. Parallel systems - both DAG and HotStuff available

**Recommendation:** Option A - Feature flag for safety

### 2. Executor Migration Strategy
**Options:**
- A. In-place rewrite - faster but risky
- B. New executor alongside old - safer, allows comparison
- C. Gradual replacement - hybrid approach

**Recommendation:** Option B - New executor for validation

### 3. Lock Removal Strategy
**Options:**
- A. All at once - risky
- B. Per-lock incremental - safer
- C. New context type - allows comparison

**Recommendation:** Option C - New `LockFreeBlockBuildContext`

## Dependencies Graph

```
A1 (consensus-dag) ✅
  ├─> A2 (DAG Store) ✅
  ├─> A3 (Gossip) ⏳
  ├─> A4 (Builder) ⏳
  ├─> A5 (Ordering) ⏳
  └─> A6 (DA Worker) ⏳

RQ-1 Resolution (HotStuff) ⚠️
  └─> A7 (Consensus Runner) 🚫

A8 (Block-STM) 🚫 (HIGH RISK)
  └─> A9 (Lock Removal) 🚫

A10 (GPU Verify) 🔄 (Can work in parallel)

A11 (Testing) ⏳ (Needed throughout)
  └─> A12 (Acceptance) ⏳
```

## Risk Assessment

### 🔴 HIGH RISK (Breaking Changes)
- A8: Executor rewrite - Complete architecture change
- A9: Lock removal - Affects all transaction execution
- A7: Consensus runner replacement - Core consensus logic

### 🟡 MEDIUM RISK (Requires Validation)
- A3-A6: DAG components - New subsystems, extensive testing needed
- A10: GPU integration - Hardware-dependent, fallback needed

### 🟢 LOW RISK (Completed/Isolated)
- A1: consensus-dag crate - Isolated, well-tested ✅
- A11: Testing - Additive only
- A12: Validation - No code changes

## Recommended Next Steps

1. **Resolve RQ-1:** Get confirmation on HotStuff removal strategy
2. **Resolve RQ-2:** Confirm lock-free architecture approach
3. **Complete A3-A6:** Finish DAG infrastructure (safer changes)
4. **Implement A11 tests:** Set up test framework before major changes
5. **Prototype A8:** New executor in parallel (don't remove old one yet)
6. **Validate A8+A9:** Extensive testing before replacing old code
7. **Integrate A7:** Replace consensus runner only after validation
8. **Add A10:** GPU verification as final optimization

## Timeline Estimate

- **Phase 1** (A3-A6): 2-3 days - DAG infrastructure
- **Phase 2** (A11): 1-2 days - Test framework
- **Phase 3** (A8-A9): 5-7 days - Executor rewrite (HIGH RISK)
- **Phase 4** (A7): 2-3 days - Consensus integration
- **Phase 5** (A10): 3-4 days - GPU integration
- **Phase 6** (A12): 2-3 days - Final validation

**Total: 15-22 days** (for careful, validated approach)

## Notes

- All changes must maintain determinism
- State roots, checkpoints, and headers must remain compatible
- Prover/relay compatibility is non-negotiable
- No global locks on hot paths
- Extensive testing before deployment
