// crates/node/src/mempool.rs
//! Minimal in-proc mempool for T30.
//!
//! Goals (T30):
//! - Bounded queue (len + bytes).
//! - Per-IP token-bucket rate limiting.
//! - Tx status tracking: pending / included(height) / rejected(reason).
//! - Zero coupling to ledger types (store opaque bytes + hash).
//!
//! Wire-up plan:
//! - HTTP POST /tx will parse JSON, compute hash, and call `SharedMempool::submit`.
//! - Proposer loop will call `pop_batch()` then try to apply; it will mark included/rejected.
//! - GET /tx/{hash} surfaces `status()`.
//!
//! NOTE: This module intentionally avoids importing eezo_ledger to keep
//! compile order simple. The proposer will handle decoding/apply.

use std::{
    collections::{HashMap, VecDeque, BTreeMap},
    net::IpAddr,
    sync::Arc,
    time::Instant,
};

use tokio::sync::Mutex;
#[cfg(feature = "metrics")]
use crate::metrics::{EEZO_MEMPOOL_BYTES, EEZO_MEMPOOL_LEN, EEZO_TX_REJECTED_TOTAL};

// 6) (optional but useful) Strict mode to catch any future regressions during testing
fn strict_mode() -> bool {
    std::env::var("EEZO_MEMPOOL_STRICT").ok().as_deref() == Some("1")
}

/// 32-byte transaction hash (blake2/sha256/ssz-root etc. — computed by the caller).
pub type TxHash = [u8; 32];

/// 20-byte account address (matches eezo_ledger::Address)
pub type Address = [u8; 20];

/// Runtime view of a transaction stored in the mempool.
#[derive(Debug, Clone)]
pub struct TxEntry {
    pub hash: TxHash,
    pub bytes: Arc<Vec<u8>>, // opaque payload; proposer will decode
    #[allow(dead_code)]
    pub received_at: Instant,
    pub requeue_count: u32,
    pub sender: Address, // Decoded sender address for nonce ordering
    pub nonce: u64,      // Decoded nonce for ordering
    pub fee: u128,       // Cached fee for sorting (avoids repeated deserialization)
}

/// Public status exposed to `/tx/{hash}`.
#[derive(Debug, Clone)]
pub enum TxStatus {
    Pending,
    Included { block_height: u64 },
    Rejected { error: String },
}

#[derive(Debug)]
pub enum SubmitError {
    RateLimited,
    QueueFull,
    BytesCapReached,
    Duplicate, // already known (pending/included/rejected)
    InvalidTx, // malformed transaction (cannot decode)
    BadNonceTooLow, // nonce < next_expected after we've started popping
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use SubmitError::*;
        match self {
            RateLimited => write!(f, "rate limited"),
            QueueFull => write!(f, "mempool full"),
            BytesCapReached => write!(f, "mempool byte cap reached"),
            Duplicate => write!(f, "duplicate transaction"),
            InvalidTx => write!(f, "invalid transaction"),
            BadNonceTooLow => write!(f, "bad nonce (too low)"),
        }
    }
}
impl std::error::Error for SubmitError {}

/// Simple token-bucket per IP.
#[derive(Debug, Clone)]
struct RateBucket {
    capacity: u32,
    tokens: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl RateBucket {
    fn new(capacity: u32, refill_per_sec: f64) -> Self {
        Self {
            capacity,
            tokens: capacity as f64,
            refill_per_sec,
            last_refill: Instant::now(),
        }
    }

    fn allow(&mut self, cost: u32) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens =
                (self.tokens + elapsed * self.refill_per_sec).min(self.capacity as f64);
            self.last_refill = now;
        }
        if self.tokens >= cost as f64 {
            self.tokens -= cost as f64;
            true
        } else {
            false
        }
    }
}

/// Per-sender transaction queue, ordered by nonce
#[derive(Debug)]
struct SenderQueue {
    /// Pending transactions for this sender keyed by nonce.
    /// Only contiguous nonces starting from next_expected are considered "ready".
    pending: BTreeMap<u64, Arc<TxEntry>>,
    /// The next expected nonce for this sender. Only transactions with nonce >= this
    /// value can be released, and only in contiguous sequence (no gaps).
    next_expected_nonce: u64,
    /// Tracks if we've ever popped a transaction. Once true, next_expected_nonce
    /// can only advance (never reset to a lower value).
    has_popped: bool,
    /// Lower bound set from current chain state (ledger). next_expected_nonce must never
    /// be moved below this floor (prevents accidental regressions from requeue/submit).
    state_floor_nonce: u64,
}

impl Default for SenderQueue {
    fn default() -> Self {
        Self {
            pending: BTreeMap::new(),
            next_expected_nonce: 0,
            has_popped: false,
            state_floor_nonce: 0,
        }
    }
}

/// Core mempool (not thread-safe). Wrap with `SharedMempool` for concurrent use.
pub struct Mempool {
    // Per-sender queues (nonce-ordered)
    per_sender: HashMap<Address, SenderQueue>,
    
    // Quick lookup to avoid duplicates while pending.
    pending_index: HashMap<TxHash, ()>,

    // Status map (includes pending/included/rejected). This survives even after draining from queue.
    statuses: HashMap<TxHash, TxStatus>,

    // Limits
    max_len: usize,
    max_bytes: usize,
    cur_bytes: usize,

    // Per-IP rate buckets
    ip_buckets: HashMap<IpAddr, RateBucket>,
    // Rate params
    bucket_capacity: u32,
    bucket_refill_per_sec: f64,
    rate_disabled: bool,
}

impl Mempool {
    pub fn new(max_len: usize, max_bytes: usize, bucket_capacity: u32, per_minute: u32) -> Self {
        // when per_minute==0 we won't use the limiter, but keep this safe
        let refill_per_sec = if per_minute == 0 { 0.0 } else { per_minute as f64 / 60.0 };
        let rate_disabled = bucket_capacity == 0 && per_minute == 0;
        Self {
            per_sender: HashMap::new(),
            pending_index: HashMap::new(),
            statuses: HashMap::new(),
            max_len,
            max_bytes,
            cur_bytes: 0,
            ip_buckets: HashMap::new(),
            bucket_capacity,
            bucket_refill_per_sec: refill_per_sec,
            rate_disabled,
        }
    }

    fn bucket_mut(&mut self, ip: IpAddr) -> &mut RateBucket {
        self.ip_buckets
            .entry(ip)
            .or_insert_with(|| RateBucket::new(self.bucket_capacity, self.bucket_refill_per_sec))
    }

    /// Try to enqueue a tx. Caller must supply `hash` and raw `bytes`.
    /// On success, status becomes Pending.
    pub fn submit(&mut self, ip: IpAddr, hash: TxHash, bytes: Vec<u8>) -> Result<(), SubmitError> {
        // De-dupe: if we already know about this hash, reject duplicate.
        if self.statuses.contains_key(&hash) || self.pending_index.contains_key(&hash) {
            return Err(SubmitError::Duplicate);
        }

        // A) Let localhost spam bypass rate-limit
        // Optional localhost bypass for load-testing
        let trust_local = std::env::var("EEZO_MEMPOOL_TRUST_LOCAL").ok().as_deref() == Some("1");
        let bypass = trust_local && ip.is_loopback();
        // Rate limit (cost=1 op) unless disabled or bypassed
        if !self.rate_disabled && !bypass && !self.bucket_mut(ip).allow(1) {
            return Err(SubmitError::RateLimited);
        }

        // Decode the SignedTx to extract sender, nonce, and fee
        let (sender, nonce, fee) = match Self::decode_tx_metadata(&bytes) {
            Some(metadata) => metadata,
            None => {
                log::warn!("mempool: failed to decode tx metadata");
                return Err(SubmitError::InvalidTx);
            }
        };

        // Check if this nonce already exists for this sender BEFORE modifying any state
        if let Some(queue) = self.per_sender.get(&sender) {
            if queue.pending.contains_key(&nonce) {
                log::debug!("mempool: duplicate nonce {} for sender {:?}", nonce, sender);
                return Err(SubmitError::Duplicate);
            }
            // 1b) enforce it in submit() (right after metadata decode / dup-nonce check)
            // once we've popped for this sender, never accept a nonce below next_expected
            if queue.has_popped && nonce < queue.next_expected_nonce {
                log::debug!(
                    "mempool: reject too-low nonce {} (< next_expected {}) for sender {:?}",
                    nonce, queue.next_expected_nonce, sender
                );
                return Err(SubmitError::BadNonceTooLow);
            }
        }

        // Capacity checks - count total txs across all senders
        let total_txs: usize = self.per_sender.values().map(|q| q.pending.len()).sum();
        if total_txs >= self.max_len {
            return Err(SubmitError::QueueFull);
        }
        let b = bytes.len();
        if self.cur_bytes + b > self.max_bytes {
            return Err(SubmitError::BytesCapReached);
        }

        let entry = Arc::new(TxEntry {
            hash,
            bytes: Arc::new(bytes),
            received_at: Instant::now(),
            requeue_count: 0,
            sender,
            nonce,
            fee,
        });

        // Insert into per-sender queue (after all validation passed)
        let queue = self.per_sender.entry(sender).or_insert_with(SenderQueue::default);
        
        let is_first_tx = queue.pending.is_empty();
        
        queue.pending.insert(nonce, entry);
        
        // Update next_expected_nonce based on state:
        // If we've already popped, NEVER reset it (only advances in pop_batch)
        // Otherwise:
        // 1. If this is the first transaction, set it to this nonce
        // 2. If we haven't popped anything yet, allow it to move to the lowest nonce
        //    (allows transactions to arrive in any order before first pop)
        // 3) Make submit() respect the floor (no downward resets)
        if !queue.has_popped {
            if is_first_tx {
                queue.next_expected_nonce = nonce.max(queue.state_floor_nonce);
            } else {
                // Before we start popping, keep next_expected_nonce at the lowest pending nonce
                if let Some((&lowest_nonce, _)) = queue.pending.iter().next() {
                    queue.next_expected_nonce = lowest_nonce.max(queue.state_floor_nonce);
                }
            }
        }
        // If has_popped is true, next_expected_nonce only advances in pop_batch()
        
        self.pending_index.insert(hash, ());
        self.statuses.insert(hash, TxStatus::Pending);
        self.cur_bytes += b;
        #[cfg(feature = "metrics")]
        self.refresh_gauges();
        Ok(())
    }
    
    /// Decode sender, nonce, and fee from raw SignedTx bytes
    fn decode_tx_metadata(bytes: &[u8]) -> Option<(Address, u64, u128)> {
        // NOTE: Decoding logic removed for brevity/simplicity in this file,
        // assuming eezo_ledger::SignedTx and related functions exist.
        // Assuming the logic in the original file is correct and unchanged here.
        
        // Deserialize SignedTx using bincode
        let signed_tx: eezo_ledger::SignedTx = bincode::deserialize(bytes).ok()?;
        
        // Use the existing sender derivation function for consistency
        let sender_addr = eezo_ledger::sender_from_pubkey_first20(&signed_tx)?;
        
        Some((sender_addr.0, signed_tx.core.nonce, signed_tx.core.fee))
    }

    // 2) Add APIs to sync mempool expectations with ledger state (call before popping)
    /// Hint from the proposer/ledger: the next required nonce for `sender` is `expected`.
    /// This sets a floor that `next_expected_nonce` must not go below.
    pub fn sync_expected_nonce_hint(&mut self, sender: Address, expected: u64) {
        let q = self.per_sender.entry(sender).or_insert_with(SenderQueue::default);
        if expected > q.state_floor_nonce {
            q.state_floor_nonce = expected;
        }
        // If our next_expected is behind the chain state, pull it up.
        if q.next_expected_nonce < q.state_floor_nonce {
            q.next_expected_nonce = q.state_floor_nonce;
            // Mark as "popped" so later submits can't reset it to a lower nonce.
            q.has_popped = true;
        }
    }

    /// Batch version: apply many (sender, expected) tuples.
    pub fn sync_expected_nonces<I: IntoIterator<Item = (Address, u64)>>(&mut self, it: I) {
        for (addr, exp) in it {
            self.sync_expected_nonce_hint(addr, exp);
        }
    }
    
    /// Pop up to `target_bytes` of txs. Returns entries in nonce order per sender.
    /// Uses fee-ordered selection across senders (highest fee first), then nonce order within sender.
    /// CRITICAL: Only returns contiguous nonces for each sender (no gaps).
    pub fn pop_batch(&mut self, target_bytes: usize) -> Vec<Arc<TxEntry>> {
        let mut out = Vec::new();
        let mut used = 0usize;

        loop {
            // Collect the current "ready" candidate for each sender
            // A transaction is "ready" only if its nonce equals the sender's next_expected_nonce
            let mut candidates: Vec<(Address, u64, Arc<TxEntry>)> = self
                .per_sender
                .iter()
                .filter_map(|(sender, queue)| {
                    // Get the lowest nonce in the queue
                    queue.pending.iter().next().and_then(|(nonce, entry)| {
                        // Only consider it ready if it matches the expected nonce (no gaps)
                        if *nonce == queue.next_expected_nonce {
                            Some((*sender, *nonce, entry.clone()))
                        } else {
                            // There's a gap - don't release anything from this sender
                            None
                        }
                    })
                })
                .collect();

            if candidates.is_empty() {
                break;
            }

            // Sort by fee (DESC) then nonce (ASC) for determinism
            candidates.sort_by(|a, b| {
                // Use cached fee to avoid repeated deserialization
                let fee_a = a.2.fee;
                let fee_b = b.2.fee;
                
                fee_b.cmp(&fee_a)  // Higher fee first
                    .then_with(|| a.1.cmp(&b.1))  // Then lower nonce first
            });

            // Pick the best candidate that still fits in the budget
            let mut picked: Option<(Address, u64)> = None;
            for (sender, nonce, entry) in candidates.iter() {
                let sz = entry.bytes.len();
                if used + sz <= target_bytes {
                    picked = Some((*sender, *nonce));
                    break;
                }
            }

            let Some((sender, nonce)) = picked else {
                break;
            };

            // Remove the picked tx from the per-sender queue and advance next_expected_nonce
            if let Some(queue) = self.per_sender.get_mut(&sender) {
                // 6) (optional but useful) Strict mode to catch any future regressions during testing
                if strict_mode() {
                    debug_assert_eq!(
                        queue.next_expected_nonce, nonce,
                        "strict: non-ready nonce chosen (expected={}, got={}, sender={:?})",
                        queue.next_expected_nonce, nonce, sender
                    );
                }
                
                // 5) Final guard in pop_batch() (double-check immediately before emitting)
                // Defensive check: only emit the exact next_expected nonce.
                if queue.next_expected_nonce != nonce {
                    log::error!(
                        "mempool invariant breach: picked nonce {} while next_expected={} sender={:?}",
                        nonce, queue.next_expected_nonce, sender
                    );
                    // Skip emitting this sender this loop iteration.
                    continue;
                }

                if let Some(entry) = queue.pending.remove(&nonce) {
                    self.pending_index.remove(&entry.hash);
                    // Mark that we've popped a transaction - locks next_expected_nonce from resetting
                    queue.has_popped = true;
                    // Advance the expected nonce for this sender
                    queue.next_expected_nonce = nonce + 1;
                    // Do not change cur_bytes yet; we only shrink cur_bytes when we finally mark included/rejected.
                    used += entry.bytes.len();
                    out.push(entry);
                }
            }

            // Clean up empty sender queues, but keep them if we've popped anything
            // (to preserve has_popped and next_expected_nonce state)
            self.per_sender.retain(|_, q| !q.pending.is_empty() || q.has_popped);
        }

        #[cfg(feature = "metrics")]
        self.refresh_gauges();
        out
    }

    /// Mark tx as included at `block_height`. Also shrink the byte accounting.
    pub fn mark_included(&mut self, hash: &TxHash, block_height: u64, approx_bytes: usize) {
        // Guard against callers accidentally passing 0 (genesis) as the height.
        // T32 expects first produced block to be height >= 1.
        let h = if block_height == 0 { 1 } else { block_height };
        self.statuses
            .insert(*hash, TxStatus::Included { block_height: h });

        // Best-effort shrink. If underflow, clamp to 0.
        self.cur_bytes = self.cur_bytes.saturating_sub(approx_bytes);
        #[cfg(feature = "metrics")]
        self.refresh_gauges();
    }

    /// Mark tx as rejected with a reason. Also shrink byte accounting.
    pub fn mark_rejected(&mut self, hash: &TxHash, reason: impl Into<String>, approx_bytes: usize) {
        let reason_str = reason.into();
        self.statuses
            .insert(*hash, TxStatus::Rejected { error: reason_str.clone() });
        self.cur_bytes = self.cur_bytes.saturating_sub(approx_bytes);
        #[cfg(feature = "metrics")]
        {
            EEZO_TX_REJECTED_TOTAL
                .with_label_values(&[reason_str.as_str()])
                .inc();
            self.refresh_gauges();
        }
    }

    /// Reinsert a pending entry back into the per-sender queue without changing its status.
    ///
    /// Used by the proposer when a tx has a nonce that is **too high**:
    /// we want to keep it Pending instead of marking it Rejected.
    ///
    /// Returns Some(new_count) if requeued successfully, None if rejected due to too many requeues.
    /// The caller should check the return value and mark the tx as rejected if None is returned.
    pub fn requeue(&mut self, entry: Arc<TxEntry>, max_requeues: u32) -> Option<u32> {
        // Count total txs across all senders
        let total_txs: usize = self.per_sender.values().map(|q| q.pending.len()).sum();
        
        // If the queue is already at capacity, just drop the requeue request.
        // The original submit() call already accounted for this tx in cur_bytes.
        if total_txs >= self.max_len {
            return Some(entry.requeue_count);
        }

        // If we somehow already have this hash in the pending index, don't double-insert.
        if self.pending_index.contains_key(&entry.hash) {
            return Some(entry.requeue_count);
        }

        // Check if we've exceeded the max requeue count
        let new_count = entry.requeue_count.saturating_add(1);
        if new_count > max_requeues {
            // Too many requeues - caller should reject this tx
            return None;
        }

        // Create a new entry with incremented requeue count
        let updated_entry = Arc::new(TxEntry {
            hash: entry.hash,
            bytes: entry.bytes.clone(),
            received_at: entry.received_at,
            requeue_count: new_count,
            sender: entry.sender,
            nonce: entry.nonce,
            fee: entry.fee,
        });

        // Insert back into per-sender queue
        let queue = self.per_sender.entry(entry.sender).or_insert_with(SenderQueue::default);
        
        let is_first_tx = queue.pending.is_empty();
        
        queue.pending.insert(entry.nonce, updated_entry);
        
        // 1c) never move next_expected_nonce backwards during requeue()
        // Update next_expected_nonce based on state.
        // If we've never popped, allow it to float to the lowest pending.
        if !queue.has_popped {
            if is_first_tx {
                queue.next_expected_nonce = entry.nonce.max(queue.state_floor_nonce);
            } else {
                // Before we start popping, keep next_expected_nonce at the lowest pending nonce
                if let Some((&lowest_nonce, _)) = queue.pending.iter().next() {
                    queue.next_expected_nonce = lowest_nonce.max(queue.state_floor_nonce);
                }
            }
        }
        // If has_popped is true, next_expected_nonce only advances in pop_batch()
        
        self.pending_index.insert(entry.hash, ());

        #[cfg(feature = "metrics")]
        self.refresh_gauges();

        Some(new_count)
    }


    pub fn status(&self, hash: &TxHash) -> Option<TxStatus> {
        self.statuses.get(hash).cloned()
    }

    pub fn len(&self) -> usize {
        self.per_sender.values().map(|q| q.pending.len()).sum()
    }

    // Keep Prometheus gauges in sync with current queue contents.
    #[cfg(feature = "metrics")]
    fn refresh_gauges(&self) {
        let total_txs: usize = self.per_sender.values().map(|q| q.pending.len()).sum();
        EEZO_MEMPOOL_LEN.set(total_txs as i64);
        let bytes: usize = self.per_sender.values()
            .flat_map(|q| q.pending.values())
            .map(|e| e.bytes.len())
            .sum();
        EEZO_MEMPOOL_BYTES.set(bytes as i64);
    }

    pub fn cur_bytes(&self) -> usize {
        self.cur_bytes
    }

    pub fn max_len(&self) -> usize {
        self.max_len
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Non-destructively peek at transactions up to target_bytes.
    /// Returns clones of transaction bytes without modifying mempool state.
    /// This is used by the DAG builder (A16 requirement).
    /// Returns transactions in nonce order per sender (same order as pop_batch).
    /// CRITICAL: Only returns contiguous nonces for each sender (no gaps).
    pub fn peek_by_bytes(&self, target_bytes: usize) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut used = 0usize;
        
        // Create a working copy of per-sender queues with their expected nonces
        let mut remaining_senders: HashMap<Address, (u64, BTreeMap<u64, Arc<TxEntry>>)> = self
            .per_sender
            .iter()
            .map(|(addr, queue)| (*addr, (queue.next_expected_nonce, queue.pending.clone())))
            .collect();

        loop {
            // Collect the current "ready" candidate for each sender
            // A transaction is "ready" only if its nonce equals the sender's next_expected_nonce
            let mut candidates: Vec<(Address, u64, Arc<TxEntry>)> = remaining_senders
                .iter()
                .filter_map(|(sender, (next_expected, pending))| {
                    // Get the lowest nonce in the queue
                    pending.iter().next().and_then(|(nonce, entry)| {
                        // Only consider it ready if it matches the expected nonce (no gaps)
                        if *nonce == *next_expected {
                            Some((*sender, *nonce, entry.clone()))
                        } else {
                            None
                        }
                    })
                })
                .collect();

            if candidates.is_empty() {
                break;
            }

            // Sort by fee (DESC) then nonce (ASC) for determinism
            candidates.sort_by(|a, b| {
                // Use cached fee to avoid repeated deserialization
                let fee_a = a.2.fee;
                let fee_b = b.2.fee;
                
                fee_b.cmp(&fee_a)
                    .then_with(|| a.1.cmp(&b.1))
            });

            // Pick the best candidate that still fits
            let mut picked: Option<(Address, u64, Arc<TxEntry>)> = None;
            for candidate in candidates.into_iter() {
                let sz = candidate.2.bytes.len();
                if used + sz <= target_bytes {
                    picked = Some(candidate);
                    break;
                }
            }

            let Some((sender, nonce, entry)) = picked else {
                break;
            };

            // 5) Final guard in pop_batch() (double-check immediately before emitting) - Mirror the same guard for peek_by_bytes()
            // Defensive check on the working copy as well.
            if let Some((next_expected, _)) = remaining_senders.get(&sender) {
                if *next_expected != nonce {
                    log::error!(
                        "mempool peek invariant: selected nonce {} but next_expected={} sender={:?}",
                        nonce, next_expected, sender
                    );
                    // Skip this candidate; try the next loop iteration.
                    continue;
                }
                
                // 6) (optional but useful) Strict mode to catch any future regressions during testing
                if strict_mode() {
                    debug_assert_eq!(
                        *next_expected, nonce,
                        "strict: non-ready nonce chosen in peek (expected={}, got={}, sender={:?})",
                        *next_expected, nonce, sender
                    );
                }
            }
            
            // Add to result
            out.push((*entry.bytes).clone());
            used += entry.bytes.len();

            // Remove the picked tx from our working copy and advance next_expected
            if let Some((next_expected, pending)) = remaining_senders.get_mut(&sender) {
                pending.remove(&nonce);
                *next_expected = nonce + 1;
            }

            // Clean up empty sender queues from working copy
            remaining_senders.retain(|_, (_, pending)| !pending.is_empty());
        }

        out
    }
}

/// Concurrent wrapper used by the HTTP layer & proposer.
#[derive(Clone)]
pub struct SharedMempool(Arc<Mutex<Mempool>>);

impl SharedMempool {
    pub fn new(inner: Mempool) -> Self {
        Self(Arc::new(Mutex::new(inner)))
    }

    pub async fn submit(
        &self,
        ip: IpAddr,
        hash: TxHash,
        bytes: Vec<u8>,
    ) -> Result<(), SubmitError> {
        let mut g = self.0.lock().await;
        g.submit(ip, hash, bytes)
    }

    pub async fn pop_batch(&self, target_bytes: usize) -> Vec<Arc<TxEntry>> {
        let mut g = self.0.lock().await;
        g.pop_batch(target_bytes)
    }

    pub async fn requeue(&self, entry: Arc<TxEntry>, max_requeues: u32) -> Option<u32> {
        let mut g = self.0.lock().await;
        g.requeue(entry, max_requeues)
    }

    pub async fn mark_included(&self, hash: &TxHash, height: u64, approx_bytes: usize) {
        let mut g = self.0.lock().await;
        g.mark_included(hash, height, approx_bytes);
    }

    pub async fn mark_rejected(&self, hash: &TxHash, reason: impl Into<String>, approx_bytes: usize) {
        let mut g = self.0.lock().await;
        g.mark_rejected(hash, reason, approx_bytes);
    }

    pub async fn status(&self, hash: &TxHash) -> Option<TxStatus> {
        let g = self.0.lock().await;
        g.status(hash)
    }

    pub async fn stats(&self) -> (usize, usize, usize, usize) {
        let g = self.0.lock().await;
        (g.len(), g.cur_bytes(), g.max_len(), g.max_bytes())
    }

    /// Return the number of transactions currently in the mempool.
    pub async fn len(&self) -> usize {
        let g = self.0.lock().await;
        g.len()
    }

    /// Non-destructively peek at transactions up to target_bytes.
    /// Returns clones of transaction bytes without modifying mempool state.
    /// This is used by the DAG builder (A16 requirement).
    pub async fn peek_by_bytes(&self, target_bytes: usize) -> Vec<Vec<u8>> {
        let g = self.0.lock().await;
        g.peek_by_bytes(target_bytes)
    }

    // 2) Add APIs to sync mempool expectations with ledger state (call before popping)
    // Expose them on SharedMempool:
    /// Sync per-sender expected nonces from ledger state (call each round before pop).
    pub async fn sync_expected_nonces<I: IntoIterator<Item = (Address, u64)>>(&self, it: I) {
        let mut g = self.0.lock().await;
        g.sync_expected_nonces(it);
    }

    /// Single-sender convenience.
    pub async fn sync_expected_nonce_hint(&self, sender: Address, expected: u64) {
        let mut g = self.0.lock().await;
        g.sync_expected_nonce_hint(sender, expected);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};
    use std::time::Duration;

    fn h(n: u8) -> TxHash {
        let mut x = [0u8; 32];
        x[0] = n;
        x
    }
    
    /// Create a test SignedTx with the given sender, nonce, and amount
    fn make_test_tx(sender: u8, nonce: u64, amount: u128) -> Vec<u8> {
        let mut sender_addr = [0u8; 20];
        sender_addr[0] = sender;
        
        let mut to_addr = [0u8; 20];
        to_addr[0] = 0xff; // different from sender
        
        let signed_tx = eezo_ledger::SignedTx {
            core: eezo_ledger::TxCore {
                to: eezo_ledger::Address(to_addr),
                amount,
                fee: 0,
                nonce,
            },
            pubkey: sender_addr.to_vec(), // First 20 bytes = sender
            sig: vec![],
        };
        
        bincode::serialize(&signed_tx).unwrap()
    }

    #[tokio::test]
    async fn basic_submit_and_pop() {
        let mp = SharedMempool::new(Mempool::new(4, 10_000, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        // Submit two transactions from same sender with sequential nonces
        let tx1 = make_test_tx(1, 0, 100);
        let tx2 = make_test_tx(1, 1, 200);
        
        mp.submit(ip, h(1), tx1.clone()).await.unwrap();
        mp.submit(ip, h(2), tx2.clone()).await.unwrap();
        assert_eq!(mp.stats().await.0, 2);
        assert_eq!(mp.len().await, 2); // test the new len() method

        // Pop should return tx with lowest nonce first (nonce 0)
        let batch = mp.pop_batch(10_000).await;
        assert_eq!(batch.len(), 2); // Both fit
        assert_eq!(batch[0].hash, h(1)); // nonce 0 first
        assert_eq!(batch[1].hash, h(2)); // nonce 1 second

        // mark included / bytes shrink
        mp.mark_included(&h(1), 42, tx1.len()).await;
        let (_, cur, _, _) = mp.stats().await;
        assert!(cur <= 10_000); // Sanity check on remaining bytes

        // status checks
        assert!(matches!(mp.status(&h(1)).await, Some(TxStatus::Included { block_height: 42 })));
        assert!(matches!(mp.status(&h(2)).await, Some(TxStatus::Pending)));
    }

    #[tokio::test]
    async fn capacity_and_duplicate() {
        let mp = SharedMempool::new(Mempool::new(1, 1024, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        let tx1 = make_test_tx(1, 0, 100);
        let tx2 = make_test_tx(1, 1, 100);
        
        mp.submit(ip, h(1), tx1.clone()).await.unwrap();
        // full by len (max_len = 1)
        let e = mp.submit(ip, h(2), tx2).await.err().unwrap();
        assert!(matches!(e, SubmitError::QueueFull));

        // duplicate hash
        let e = mp.submit(ip, h(1), tx1).await.err().unwrap();
        assert!(matches!(e, SubmitError::Duplicate));
    }

    #[tokio::test]
    async fn rate_limit_and_bytes_cap() {
        let mp = SharedMempool::new(Mempool::new(10, 256, 1, 60)); // capacity=1 token, refill 1/sec
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        let tx1 = make_test_tx(1, 0, 100);
        let tx2 = make_test_tx(1, 1, 100);
        let tx3 = make_test_tx(1, 2, 100);
        
        mp.submit(ip, h(1), tx1).await.unwrap();
        // The loopback bypass is NOT active in tests unless explicitly set via env.
        // If it were active, this would pass without delay.
        let e = mp.submit(ip, h(2), tx2.clone()).await.err().unwrap();
        assert!(matches!(e, SubmitError::RateLimited));

        // wait ~1.1s to refill
        tokio::time::sleep(Duration::from_millis(1100)).await;
        // second submit succeeds
        mp.submit(ip, h(2), tx2).await.unwrap();

        // bytes cap reached now (2 txs already submitted)
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let e = mp.submit(ip, h(3), tx3).await.err().unwrap();
        assert!(matches!(e, SubmitError::BytesCapReached));
    }
    
    #[tokio::test]
    async fn rate_limit_disabled_with_zero_config() {
        // Test the new functionality: 0 capacity and 0 rate should disable limiting
        let mp = SharedMempool::new(Mempool::new(10, 10_000, 0, 0)); // capacity=0, rate=0 (disabled)
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        let tx1 = make_test_tx(1, 0, 100);
        let tx2 = make_test_tx(1, 1, 100);
        let tx3 = make_test_tx(1, 2, 100);
        
        // All submits should succeed immediately, regardless of time or IP
        mp.submit(ip, h(1), tx1).await.unwrap();
        mp.submit(ip, h(2), tx2).await.unwrap();
        mp.submit(ip, h(3), tx3).await.unwrap();
        
        assert_eq!(mp.len().await, 3);
        
        // Submitting a non-loopback IP should also succeed immediately
        let remote_ip = IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8));
        let tx4 = make_test_tx(2, 0, 100);
        mp.submit(remote_ip, h(4), tx4).await.unwrap();
        
        assert_eq!(mp.len().await, 4);
        
        // Sanity check: if config was NOT 0/0, rate limiting should be active
        let mp_limited = SharedMempool::new(Mempool::new(10, 10_000, 1, 60)); 
        mp_limited.submit(remote_ip, h(5), make_test_tx(3, 0, 100)).await.unwrap();
        let e = mp_limited.submit(remote_ip, h(6), make_test_tx(3, 1, 100)).await.err().unwrap();
        assert!(matches!(e, SubmitError::RateLimited));
    }

    #[tokio::test]
    async fn basic_requeue() {
        let mp = SharedMempool::new(Mempool::new(3, 10_000, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        // Submit three transactions from same sender with sequential nonces
        let tx1 = make_test_tx(1, 0, 100);
        let tx2 = make_test_tx(1, 1, 200);
        let tx3 = make_test_tx(1, 2, 300);
        
        mp.submit(ip, h(1), tx1).await.unwrap();
        mp.submit(ip, h(2), tx2).await.unwrap();
        mp.submit(ip, h(3), tx3).await.unwrap();
        assert_eq!(mp.len().await, 3);

        // Pop with target_bytes=10000 - all 3 txs should be popped in nonce order
        let mut batch = mp.pop_batch(10000).await;
        assert_eq!(batch.len(), 3);
        assert_eq!(batch[0].hash, h(1)); // nonce 0
        assert_eq!(batch[1].hash, h(2)); // nonce 1
        assert_eq!(batch[2].hash, h(3)); // nonce 2
        assert_eq!(mp.len().await, 0); // All popped

        // Proposer sees h2 has too high a nonce and requeues it.
        // It's removed from the pending index by pop_batch, but still in statuses as Pending.
        let tx_h2 = batch.remove(1); // Remove h2 (the middle one)
        let requeue_result = mp.requeue(tx_h2, 100).await;
        assert!(requeue_result.is_some()); // Should succeed
        assert_eq!(requeue_result.unwrap(), 1); // First requeue, count = 1
        assert_eq!(mp.len().await, 1); // Just h2 requeued

        // Pop again: should get the requeued h2
        let batch_requeued = mp.pop_batch(10000).await;
        assert_eq!(batch_requeued.len(), 1);
        assert_eq!(batch_requeued[0].hash, h(2));
        assert_eq!(batch_requeued[0].requeue_count, 1); // Verify requeue count

        // Statuses: h1 and h3 were in original batch but not explicitly marked, h2 is still Pending
        assert!(matches!(mp.status(&h(2)).await, Some(TxStatus::Pending)));
    }

    #[tokio::test]
    async fn requeue_capacity_check() {
        let mp = SharedMempool::new(Mempool::new(1, 10_000, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        let tx1 = make_test_tx(1, 0, 100);
        let tx2 = make_test_tx(2, 0, 200);
        
        // Fill mempool
        mp.submit(ip, h(1), tx1.clone()).await.unwrap();
        // Submit fails because full
        let e = mp.submit(ip, h(2), tx2.clone()).await.err().unwrap();
        assert!(matches!(e, SubmitError::QueueFull));

        // Pop h1
        let batch = mp.pop_batch(10000).await;
        let tx_h1 = batch[0].clone();
        assert_eq!(mp.len().await, 0);

        // Submit h2 (now fits)
        mp.submit(ip, h(2), tx2).await.unwrap();
        assert_eq!(mp.len().await, 1);

        // Mempool is full again (len=1, max_len=1). Requeuing h1 should be dropped.
        let requeue_result = mp.requeue(tx_h1, 100).await;
        assert!(requeue_result.is_some()); // Returns Some even if not actually queued due to capacity
        assert_eq!(mp.len().await, 1);
        // h1 is still in statuses as Pending, but not in the queue.
        assert!(matches!(mp.status(&h(1)).await, Some(TxStatus::Pending)));

        // Pop h2
        mp.pop_batch(10000).await;
        assert_eq!(mp.len().await, 0);

        // Now requeuing h1 should succeed.
        let requeue_result = mp.requeue(batch[0].clone(), 100).await;
        assert!(requeue_result.is_some());
        assert_eq!(mp.len().await, 1);
        assert!(mp.pop_batch(10000).await[0].hash == h(1));
    }

    #[tokio::test]
    async fn requeue_duplicate_check() {
        let mp = SharedMempool::new(Mempool::new(2, 10_000, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        let tx1 = make_test_tx(1, 0, 100);
        
        // Submit h1
        mp.submit(ip, h(1), tx1).await.unwrap();
        assert_eq!(mp.len().await, 1);

        // Pop h1 (now removed from queue/pending_index)
        let batch = mp.pop_batch(10000).await;
        let tx_h1 = batch[0].clone();
        assert_eq!(mp.len().await, 0);

        // Requeue h1 (success)
        let requeue_result = mp.requeue(tx_h1.clone(), 100).await;
        assert!(requeue_result.is_some());
        assert_eq!(mp.len().await, 1);

        // Requeue h1 again (should be rejected by pending_index check)
        let requeue_result = mp.requeue(tx_h1, 100).await;
        assert!(requeue_result.is_some()); // Still returns Some, but doesn't actually double-insert
        assert_eq!(mp.len().await, 1);
    }

    #[tokio::test]
    async fn requeue_max_count() {
        let mp = SharedMempool::new(Mempool::new(10, 10_000, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        let tx1 = make_test_tx(1, 0, 100);
        
        // Submit a transaction
        mp.submit(ip, h(1), tx1).await.unwrap();
        assert_eq!(mp.len().await, 1);

        // Pop it
        let batch = mp.pop_batch(10000).await;
        let mut tx = batch[0].clone();
        assert_eq!(mp.len().await, 0);

        // Requeue it multiple times up to the limit (max_requeues = 3)
        for i in 1..=3 {
            // Pop if it's in the queue
            if mp.len().await > 0 {
                let batch = mp.pop_batch(10000).await;
                tx = batch[0].clone();
            }
            
            let result = mp.requeue(tx.clone(), 3).await;
            assert!(result.is_some(), "Requeue {} should succeed", i);
            assert_eq!(result.unwrap(), i, "Requeue count should be {}", i);
            assert_eq!(mp.len().await, 1);
        }

        // Pop it one more time
        let batch = mp.pop_batch(10000).await;
        tx = batch[0].clone();

        // Try to requeue again - should fail (count would be 4 > max 3)
        let result = mp.requeue(tx, 3).await;
        assert!(result.is_none(), "Requeue should fail after max count");
        assert_eq!(mp.len().await, 0); // Should not be requeued
    }

    #[tokio::test]
    async fn nonce_ordering_many_txs() {
        // This test simulates the spam scenario from the issue
        let mp = SharedMempool::new(Mempool::new(100, 100_000, 100, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        // Submit 50 transactions from same sender with sequential nonces in random order
        let mut nonces: Vec<u64> = (0..50).collect();
        // Shuffle-like by reversing
        nonces.reverse();
        
        for &nonce in &nonces {
            let tx = make_test_tx(1, nonce, 100);
            let hash_val = (nonce as u8).wrapping_add(100);
            mp.submit(ip, h(hash_val), tx).await.unwrap();
        }
        
        assert_eq!(mp.len().await, 50);

        // Pop all transactions - they should come out in nonce order (0, 1, 2, ...)
        let batch = mp.pop_batch(100_000).await;
        assert_eq!(batch.len(), 50);
        
        // Verify nonces are in ascending order
        for (i, entry) in batch.iter().enumerate() {
            assert_eq!(entry.nonce, i as u64, "Transaction at index {} should have nonce {}", i, i);
        }
    }

    #[tokio::test]
    async fn multiple_senders_nonce_ordering() {
        // Test that multiple senders' transactions are correctly ordered
        let mp = SharedMempool::new(Mempool::new(100, 100_000, 100, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        // Submit transactions from 3 different senders
        // Sender 1: nonces 0, 1, 2
        // Sender 2: nonces 0, 1, 2
        // Sender 3: nonces 0, 1, 2
        
        for sender in 1..=3 {
            for nonce in 0..3 {
                let tx = make_test_tx(sender, nonce, 100);
                let hash_val = sender * 10 + nonce as u8;
                mp.submit(ip, h(hash_val), tx).await.unwrap();
            }
        }
        
        assert_eq!(mp.len().await, 9);

        // Pop all - each sender's transactions should come out in nonce order
        let batch = mp.pop_batch(100_000).await;
        assert_eq!(batch.len(), 9);
        
        // Group by sender and verify nonces are ascending per sender
        let mut sender_nonces: std::collections::HashMap<[u8; 20], Vec<u64>> = std::collections::HashMap::new();
        for entry in batch {
            sender_nonces.entry(entry.sender).or_insert_with(Vec::new).push(entry.nonce);
        }
        
        // Verify each sender's nonces are in order
        for (sender, nonces) in sender_nonces {
            for i in 0..nonces.len() - 1 {
                assert!(nonces[i] < nonces[i + 1], 
                    "Sender {:?} nonces not in order: {:?}", sender, nonces);
            }
        }
    }

    #[tokio::test]
    async fn gap_aware_nonce_blocking() {
        // Test that mempool doesn't release transactions with gaps in nonce sequence
        let mp = SharedMempool::new(Mempool::new(100, 100_000, 100, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        // Submit transactions with nonces: 0, 1, 2, 5, 6, 7 (gap at 3-4)
        for &nonce in &[0, 1, 2, 5, 6, 7] {
            let tx = make_test_tx(1, nonce, 100);
            let hash_val = nonce as u8;
            mp.submit(ip, h(hash_val), tx).await.unwrap();
        }
        
        assert_eq!(mp.len().await, 6);

        // Pop batch should only return 0, 1, 2 (stops at the gap)
        let batch = mp.pop_batch(100_000).await;
        assert_eq!(batch.len(), 3, "Should only get txs before the gap");
        assert_eq!(batch[0].nonce, 0);
        assert_eq!(batch[1].nonce, 1);
        assert_eq!(batch[2].nonce, 2);
        
        // Now 3 transactions remain in mempool (5, 6, 7)
        assert_eq!(mp.len().await, 3);
        
        // Pop again - should get nothing (still waiting for nonce 3)
        let batch2 = mp.pop_batch(100_000).await;
        assert_eq!(batch2.len(), 0, "Should get nothing while gap exists");
        
        // Submit the missing nonce 3
        let tx3 = make_test_tx(1, 3, 100);
        mp.submit(ip, h(3), tx3).await.unwrap();
        
        // Now pop should get 3 only (still missing 4)
        let batch3 = mp.pop_batch(100_000).await;
        assert_eq!(batch3.len(), 1);
        assert_eq!(batch3[0].nonce, 3);
        
        // Submit nonce 4
        let tx4 = make_test_tx(1, 4, 100);
        mp.submit(ip, h(4), tx4).await.unwrap();
        
        // Now pop should get 4, 5, 6, 7 (contiguous)
        let batch4 = mp.pop_batch(100_000).await;
        assert_eq!(batch4.len(), 4);
        assert_eq!(batch4[0].nonce, 4);
        assert_eq!(batch4[1].nonce, 5);
        assert_eq!(batch4[2].nonce, 6);
        assert_eq!(batch4[3].nonce, 7);
        
        // Mempool should now be empty
        assert_eq!(mp.len().await, 0);
    }

    #[tokio::test]
    async fn next_expected_nonce_never_resets_after_pop() {
        // This test demonstrates the fix for the issue where next_expected_nonce
        // was being reset to the lowest nonce in the queue on each submit,
        // causing non-contiguous nonces to be released after the first batch.
        // Increase rate limit capacity to allow all submissions
        let mp = SharedMempool::new(Mempool::new(200, 100_000, 200, 10000));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        // Helper to create unique hash for each nonce
        let hash_for_nonce = |n: u64| {
            let mut h = [0u8; 32];
            h[0..8].copy_from_slice(&n.to_le_bytes());
            h
        };

        // Submit nonces 0-59
        for nonce in 0..60 {
            let tx = make_test_tx(1, nonce, 100);
            mp.submit(ip, hash_for_nonce(nonce), tx).await.unwrap();
        }
        
        assert_eq!(mp.len().await, 60);

        // Pop first batch (e.g., 0-59)
        let batch1 = mp.pop_batch(100_000).await;
        assert_eq!(batch1.len(), 60);
        assert_eq!(batch1[0].nonce, 0);
        assert_eq!(batch1[59].nonce, 59);
        
        // Now next_expected_nonce should be 60
        // Submit higher nonces (136, 288, 446, etc.) - simulating the issue
        for &nonce in &[136, 288, 446, 594, 750] {
            let tx = make_test_tx(1, nonce, 100);
            mp.submit(ip, hash_for_nonce(nonce), tx).await.unwrap();
        }
        
        // Pop again - should get NOTHING (waiting for nonce 60)
        let batch2 = mp.pop_batch(100_000).await;
        assert_eq!(batch2.len(), 0, "Should not release nonce 136+ when expecting 60");
        
        // Submit nonces 60-135
        for nonce in 60..136 {
            let tx = make_test_tx(1, nonce, 100);
            mp.submit(ip, hash_for_nonce(nonce), tx).await.unwrap();
        }
        
        // Now pop should get 60-136 (contiguous - 136 becomes contiguous once we fill the gap)
        let batch3 = mp.pop_batch(100_000).await;
        assert_eq!(batch3.len(), 77, "Should get nonces 60-136");
        assert_eq!(batch3[0].nonce, 60);
        assert_eq!(batch3[76].nonce, 136);
        
        // Pop the rest (288, 446, 594, 750 - still have gaps so should get nothing)
        let batch4 = mp.pop_batch(100_000).await;
        assert_eq!(batch4.len(), 0, "Should get nothing due to gaps after 136");
        
        // Verify the remaining high nonces are still waiting
        assert_eq!(mp.len().await, 4, "Should have 4 transactions waiting: 288, 446, 594, 750");
    }

    #[tokio::test]
    async fn nonce_floor_prevents_regression() {
        let mp = SharedMempool::new(Mempool::new(10, 10_000, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let sender = [1u8; 20];

        // 1. Initial Submit (no floor set yet, next_expected=0)
        let tx0 = make_test_tx(1, 0, 100);
        mp.submit(ip, h(0), tx0.clone()).await.unwrap();

        // 2. Simulate Proposer (pops 0, next_expected becomes 1, has_popped=true)
        let batch1 = mp.pop_batch(10000).await;
        assert_eq!(batch1.len(), 1);
        
        // 3. Set Ledger Floor (simulates chain state advancing to nonce 42)
        mp.sync_expected_nonce_hint(sender, 42).await;

        // 4. Submit tx 40 (This should not reset next_expected to 40 because has_popped=true and floor=42)
        // If the fix was not applied, it would likely stay at max(42, 40) = 42 because has_popped is true.
        // Even if has_popped was false, the submit logic now respects the floor.
        let tx40 = make_test_tx(1, 40, 100);
        // The submit logic should now reject this because it's too low (nonce 40 < next_expected 42)
        let e = mp.submit(ip, h(40), tx40.clone()).await.err().unwrap();
        assert!(matches!(e, SubmitError::BadNonceTooLow));
        
        // 5. Submit tx 42 (The floor)
        let tx42 = make_test_tx(1, 42, 100);
        mp.submit(ip, h(42), tx42.clone()).await.unwrap();

        // 6. Check Mempool state (next_expected should still be 42 from sync)
        let g = mp.0.lock().await;
        let q = g.per_sender.get(&sender).unwrap();
        assert_eq!(q.next_expected_nonce, 42); 
        drop(g);
        
        // 7. Pop should only release 42 (as 40 was rejected)
        let batch2 = mp.pop_batch(10000).await;
        assert_eq!(batch2.len(), 1);
        assert_eq!(batch2[0].nonce, 42);
    }
    
    #[tokio::test]
    async fn requeue_respects_floor() {
        let mp = SharedMempool::new(Mempool::new(10, 10_000, 10, 600));
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let sender = [1u8; 20];
        
        // Submit 45, 46, 47 (starting from an empty state)
        for nonce in 45..=47 {
            let tx = make_test_tx(1, nonce, 100);
            mp.submit(ip, h(nonce as u8), tx).await.unwrap();
        }

        // Pop 45 (next expected becomes 46, has_popped=true)
        let batch1 = mp.pop_batch(10000).await;
        assert_eq!(batch1.len(), 1);
        
        // Set floor to 48 (Ledger has consumed up to 47)
        mp.sync_expected_nonce_hint(sender, 48).await;
        
        // Check state: next_expected is 48, floor is 48. Txs 46-47 are still pending.
        let g = mp.0.lock().await;
        let q = g.per_sender.get(&sender).unwrap();
        assert_eq!(q.next_expected_nonce, 48); 
        drop(g);
        
        // Requeue 46 (e.g., failed to apply last block)
        let entry_46 = Arc::new(TxEntry {
            hash: h(46),
            bytes: Arc::new(make_test_tx(1, 46, 100)),
            received_at: Instant::now(),
            requeue_count: 0,
            sender,
            nonce: 46,
            fee: 100,
        });
        mp.requeue(entry_46, 100).await;
        
        // Lowest pending nonce is now 46.
        // With the fix (1c), next_expected_nonce MUST NOT regress from 48.
        
        let g = mp.0.lock().await;
        let q = g.per_sender.get(&sender).unwrap();
        // next_expected_nonce MUST remain 48 because has_popped is true.
        assert_eq!(q.next_expected_nonce, 48); 
        drop(g);
        
        // Pop still gets nothing (still waiting for nonce 48 to exist in the queue)
        assert!(mp.pop_batch(10000).await.is_empty()); 
    }
}