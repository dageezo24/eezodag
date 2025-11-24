//! builder.rs — DAG Payload Builder
//!
//! Responsible for constructing transaction payloads for DAG vertices.
//! Uses non-destructive peek from mempool to avoid draining transactions.

use crate::types::PayloadId;
use std::env;

/// Target payload size in bytes (configurable via env)
pub fn target_payload_bytes() -> usize {
    env::var("EEZO_DAG_BATCH_TARGET_BYTES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_048_576) // 1MB default
}

/// PayloadBuilder: Constructs transaction batches for DAG vertices.
pub struct PayloadBuilder {
    #[allow(dead_code)]
    target_bytes: usize,
}

impl PayloadBuilder {
    pub fn new() -> Self {
        Self {
            target_bytes: target_payload_bytes(),
        }
    }

    /// Build a payload from available transactions.
    /// 
    /// CRITICAL: Must use non-destructive peek(N) from mempool.
    /// Never drain mempool directly - let executor handle that.
    ///
    /// Returns (payload_bytes, payload_id)
    pub fn build_payload(&self, _available_txs: &[Vec<u8>]) -> (Vec<u8>, PayloadId) {
        // TODO(A4): Implement actual payload building
        // For now, return empty payload
        let payload = Vec::new();
        let payload_id = PayloadId::compute(&payload);
        (payload, payload_id)
    }

    /// Compute payload digest without building full payload
    pub fn compute_digest(&self, payload: &[u8]) -> PayloadId {
        PayloadId::compute(payload)
    }
}

impl Default for PayloadBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_payload_builder() {
        let builder = PayloadBuilder::new();
        assert!(builder.target_bytes > 0);
    }

    #[test]
    fn test_compute_digest() {
        let builder = PayloadBuilder::new();
        let data = b"test transaction batch";
        
        let digest1 = builder.compute_digest(data);
        let digest2 = builder.compute_digest(data);
        
        // Should be deterministic
        assert_eq!(digest1, digest2);
    }
}
