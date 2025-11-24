//! da_worker.rs — Data Availability Worker
//!
//! Background worker for pulling and assembling transaction payloads.
//! Keeps consensus voting on HASHES only, with separate data plane.

use crate::types::PayloadId;
use std::collections::HashMap;
use std::sync::Arc;
use parking_lot::RwLock;

/// Maximum chunk size for payload transfer (256KB)
const MAX_CHUNK_SIZE: usize = 256 * 1024;

/// PayloadCache: Thread-safe cache for assembled payloads
#[derive(Clone)]
pub struct PayloadCache {
    /// PayloadId -> full payload bytes
    cache: Arc<RwLock<HashMap<PayloadId, Vec<u8>>>>,
}

impl PayloadCache {
    pub fn new() -> Self {
        Self {
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Store a complete payload
    pub fn put(&self, payload_id: PayloadId, data: Vec<u8>) {
        self.cache.write().insert(payload_id, data);
    }

    /// Retrieve a payload (if available)
    pub fn get(&self, payload_id: &PayloadId) -> Option<Vec<u8>> {
        self.cache.read().get(payload_id).cloned()
    }

    /// Check if payload is available
    pub fn has(&self, payload_id: &PayloadId) -> bool {
        self.cache.read().contains_key(payload_id)
    }

    /// Remove old payloads to free memory
    pub fn evict(&self, payload_ids: &[PayloadId]) {
        let mut cache = self.cache.write();
        for id in payload_ids {
            cache.remove(id);
        }
    }

    /// Get cache size
    pub fn len(&self) -> usize {
        self.cache.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.cache.read().is_empty()
    }
}

impl Default for PayloadCache {
    fn default() -> Self {
        Self::new()
    }
}

/// DAWorker: Background worker for data availability
pub struct DAWorker {
    cache: PayloadCache,
}

impl DAWorker {
    pub fn new() -> Self {
        Self {
            cache: PayloadCache::new(),
        }
    }

    /// Get the payload cache
    pub fn cache(&self) -> &PayloadCache {
        &self.cache
    }

    /// Split payload into chunks for transmission
    pub fn chunk_payload(&self, data: &[u8]) -> Vec<Vec<u8>> {
        data.chunks(MAX_CHUNK_SIZE)
            .map(|chunk| chunk.to_vec())
            .collect()
    }

    /// Reassemble chunks into full payload
    pub fn reassemble_chunks(&self, chunks: &[Vec<u8>]) -> Vec<u8> {
        chunks.concat()
    }

    /// Verify payload matches its ID
    pub fn verify_payload(&self, payload_id: &PayloadId, data: &[u8]) -> bool {
        PayloadId::compute(data) == *payload_id
    }

    /// Request a missing payload (stub for network integration)
    pub async fn request_payload(&self, _payload_id: PayloadId) -> Option<Vec<u8>> {
        // TODO(A6): Implement actual network request
        None
    }

    /// Wait for payload to become available (with timeout)
    pub async fn wait_for_payload(
        &self,
        payload_id: PayloadId,
        timeout_secs: u64,
    ) -> Option<Vec<u8>> {
        let start = tokio::time::Instant::now();
        let timeout = tokio::time::Duration::from_secs(timeout_secs);

        while start.elapsed() < timeout {
            if let Some(data) = self.cache.get(&payload_id) {
                return Some(data);
            }

            // Try to request from network
            if let Some(data) = self.request_payload(payload_id).await {
                // Verify before caching
                if self.verify_payload(&payload_id, &data) {
                    self.cache.put(payload_id, data.clone());
                    return Some(data);
                }
            }

            // Wait before retry
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }

        log::warn!("da_worker: timeout waiting for payload {}", payload_id);
        None
    }
}

impl Default for DAWorker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_payload_cache() {
        let cache = PayloadCache::new();
        let data = b"test payload".to_vec();
        let id = PayloadId::compute(&data);

        assert!(!cache.has(&id));
        cache.put(id, data.clone());
        assert!(cache.has(&id));

        let retrieved = cache.get(&id).unwrap();
        assert_eq!(retrieved, data);
    }

    #[test]
    fn test_chunk_and_reassemble() {
        let worker = DAWorker::new();
        let data = vec![42u8; 1_000_000]; // 1MB

        let chunks = worker.chunk_payload(&data);
        assert!(chunks.len() > 1);

        let reassembled = worker.reassemble_chunks(&chunks);
        assert_eq!(reassembled, data);
    }

    #[test]
    fn test_verify_payload() {
        let worker = DAWorker::new();
        let data = b"test data";
        let id = PayloadId::compute(data);

        assert!(worker.verify_payload(&id, data));
        assert!(!worker.verify_payload(&id, b"wrong data"));
    }

    #[test]
    fn test_cache_eviction() {
        let cache = PayloadCache::new();
        let data1 = b"payload1".to_vec();
        let data2 = b"payload2".to_vec();
        let id1 = PayloadId::compute(&data1);
        let id2 = PayloadId::compute(&data2);

        cache.put(id1, data1);
        cache.put(id2, data2);
        assert_eq!(cache.len(), 2);

        cache.evict(&[id1]);
        assert_eq!(cache.len(), 1);
        assert!(!cache.has(&id1));
        assert!(cache.has(&id2));
    }
}
