//! DAG-BFT Wire Protocol
//!
//! Network message types for DAG consensus:
//! - VertexAnn: Announce new DAG vertices
//! - ParentsReq/Resp: Request missing parents
//! - PayloadReq/Resp: Request transaction payloads in chunks
//!
//! All messages include strict length checks and validation.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;
use parking_lot::RwLock;

// Re-export types from consensus-dag
pub use consensus_dag::{VertexId, PayloadId, Round, AuthorId};

/// Maximum payload chunk size (256KB)
pub const MAX_CHUNK_SIZE: usize = 256 * 1024;

/// Maximum number of parents per vertex
pub const MAX_PARENTS: usize = 100;

/// Maximum number of vertices announced in one message
pub const MAX_VERTEX_BATCH: usize = 50;

/// Wire message types for DAG consensus
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DagWireKind {
    VertexAnn = 0,
    ParentsReq = 1,
    ParentsResp = 2,
    PayloadReq = 3,
    PayloadResp = 4,
}

/// Vertex announcement message
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VertexAnn {
    /// Unique vertex identifier
    pub id: VertexId,
    
    /// Round number
    pub round: Round,
    
    /// Parent vertex IDs
    pub parent_ids: Vec<VertexId>,
    
    /// Author of this vertex
    pub author: AuthorId,
}

impl VertexAnn {
    pub fn new(id: VertexId, round: Round, parent_ids: Vec<VertexId>, author: AuthorId) -> Self {
        Self { id, round, parent_ids, author }
    }

    /// Validate message sanity
    pub fn validate(&self) -> Result<(), String> {
        if self.parent_ids.len() > MAX_PARENTS {
            return Err(format!("too many parents: {} > {}", self.parent_ids.len(), MAX_PARENTS));
        }
        Ok(())
    }
}

/// Request for missing parents
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParentsReq {
    /// Vertex ID whose parents we need
    pub vertex_id: VertexId,
}

/// Response with parent vertex IDs
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParentsResp {
    /// Original vertex ID from request
    pub vertex_id: VertexId,
    
    /// List of parent IDs
    pub parent_ids: Vec<VertexId>,
}

impl ParentsResp {
    pub fn validate(&self) -> Result<(), String> {
        if self.parent_ids.len() > MAX_PARENTS {
            return Err(format!("too many parents: {} > {}", self.parent_ids.len(), MAX_PARENTS));
        }
        Ok(())
    }
}

/// Request for payload chunks
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PayloadReq {
    /// Payload identifier (blake3 hash)
    pub payload_id: PayloadId,
    
    /// Chunk index requested
    pub chunk_idx: u32,
}

/// Response with payload chunk
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PayloadResp {
    /// Payload identifier
    pub payload_id: PayloadId,
    
    /// Chunk index
    pub chunk_idx: u32,
    
    /// Total number of chunks
    pub total_chunks: u32,
    
    /// Chunk data
    pub data: Vec<u8>,
}

impl PayloadResp {
    pub fn validate(&self) -> Result<(), String> {
        if self.data.len() > MAX_CHUNK_SIZE {
            return Err(format!("chunk too large: {} > {}", self.data.len(), MAX_CHUNK_SIZE));
        }
        if self.chunk_idx >= self.total_chunks {
            return Err(format!("invalid chunk_idx: {} >= {}", self.chunk_idx, self.total_chunks));
        }
        Ok(())
    }
}

/// Generic DAG wire envelope
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct DagWireEnvelope {
    pub kind: u8,
    pub payload: Vec<u8>,
}

/// Encode a DAG message into wire format
pub fn encode_vertex_ann(msg: &VertexAnn) -> Result<DagWireEnvelope, String> {
    msg.validate()?;
    let payload = bincode::serialize(msg).map_err(|e| format!("encode failed: {}", e))?;
    Ok(DagWireEnvelope {
        kind: DagWireKind::VertexAnn as u8,
        payload,
    })
}

pub fn encode_parents_req(msg: &ParentsReq) -> Result<DagWireEnvelope, String> {
    let payload = bincode::serialize(msg).map_err(|e| format!("encode failed: {}", e))?;
    Ok(DagWireEnvelope {
        kind: DagWireKind::ParentsReq as u8,
        payload,
    })
}

pub fn encode_parents_resp(msg: &ParentsResp) -> Result<DagWireEnvelope, String> {
    msg.validate()?;
    let payload = bincode::serialize(msg).map_err(|e| format!("encode failed: {}", e))?;
    Ok(DagWireEnvelope {
        kind: DagWireKind::ParentsResp as u8,
        payload,
    })
}

pub fn encode_payload_req(msg: &PayloadReq) -> Result<DagWireEnvelope, String> {
    let payload = bincode::serialize(msg).map_err(|e| format!("encode failed: {}", e))?;
    Ok(DagWireEnvelope {
        kind: DagWireKind::PayloadReq as u8,
        payload,
    })
}

pub fn encode_payload_resp(msg: &PayloadResp) -> Result<DagWireEnvelope, String> {
    msg.validate()?;
    let payload = bincode::serialize(msg).map_err(|e| format!("encode failed: {}", e))?;
    Ok(DagWireEnvelope {
        kind: DagWireKind::PayloadResp as u8,
        payload,
    })
}

/// Decode a DAG wire envelope
pub fn decode_envelope(env: &DagWireEnvelope) -> Result<DagMessage, String> {
    match env.kind {
        0 => {
            let msg: VertexAnn = bincode::deserialize(&env.payload)
                .map_err(|e| format!("decode VertexAnn failed: {}", e))?;
            msg.validate()?;
            Ok(DagMessage::VertexAnn(msg))
        }
        1 => {
            let msg: ParentsReq = bincode::deserialize(&env.payload)
                .map_err(|e| format!("decode ParentsReq failed: {}", e))?;
            Ok(DagMessage::ParentsReq(msg))
        }
        2 => {
            let msg: ParentsResp = bincode::deserialize(&env.payload)
                .map_err(|e| format!("decode ParentsResp failed: {}", e))?;
            msg.validate()?;
            Ok(DagMessage::ParentsResp(msg))
        }
        3 => {
            let msg: PayloadReq = bincode::deserialize(&env.payload)
                .map_err(|e| format!("decode PayloadReq failed: {}", e))?;
            Ok(DagMessage::PayloadReq(msg))
        }
        4 => {
            let msg: PayloadResp = bincode::deserialize(&env.payload)
                .map_err(|e| format!("decode PayloadResp failed: {}", e))?;
            msg.validate()?;
            Ok(DagMessage::PayloadResp(msg))
        }
        _ => Err(format!("unknown DAG message kind: {}", env.kind)),
    }
}

/// Unified DAG message enum
#[derive(Clone, Debug)]
pub enum DagMessage {
    VertexAnn(VertexAnn),
    ParentsReq(ParentsReq),
    ParentsResp(ParentsResp),
    PayloadReq(PayloadReq),
    PayloadResp(PayloadResp),
}

/// Per-peer vertex deduplication tracker
pub struct VertexDedup {
    seen: Arc<RwLock<HashSet<VertexId>>>,
    max_size: usize,
}

impl VertexDedup {
    pub fn new(max_size: usize) -> Self {
        Self {
            seen: Arc::new(RwLock::new(HashSet::new())),
            max_size,
        }
    }

    /// Check if vertex was already seen from this peer
    pub fn mark_seen(&self, id: VertexId) -> bool {
        let mut seen = self.seen.write();
        
        // Prevent unbounded growth
        if seen.len() >= self.max_size {
            // Clear old entries (simple strategy: clear all when full)
            // In production, use LRU or round-based expiry
            seen.clear();
        }
        
        seen.insert(id)
    }

    /// Check without marking
    pub fn has_seen(&self, id: &VertexId) -> bool {
        self.seen.read().contains(id)
    }
}

/// Rate limiter for vertex announcements
pub struct VertexRateLimiter {
    tokens: Arc<RwLock<f64>>,
    capacity: f64,
    refill_per_sec: f64,
    last_update: Arc<RwLock<std::time::Instant>>,
}

impl VertexRateLimiter {
    pub fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            tokens: Arc::new(RwLock::new(capacity)),
            capacity,
            refill_per_sec,
            last_update: Arc::new(RwLock::new(std::time::Instant::now())),
        }
    }

    /// Check if we can accept N vertices
    pub fn allow(&self, count: usize) -> bool {
        self.refill();
        
        let mut tokens = self.tokens.write();
        let cost = count as f64;
        
        if *tokens >= cost {
            *tokens -= cost;
            true
        } else {
            false
        }
    }

    fn refill(&self) {
        let now = std::time::Instant::now();
        let mut last = self.last_update.write();
        let elapsed = now.duration_since(*last).as_secs_f64();
        
        if elapsed > 0.0 {
            let mut tokens = self.tokens.write();
            *tokens = (*tokens + elapsed * self.refill_per_sec).min(self.capacity);
            *last = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vertex_ann_encode_decode() {
        let ann = VertexAnn::new(
            VertexId([1u8; 32]),
            Round(5),
            vec![VertexId([2u8; 32])],
            AuthorId([3u8; 32]),
        );
        
        let env = encode_vertex_ann(&ann).unwrap();
        let decoded = decode_envelope(&env).unwrap();
        
        match decoded {
            DagMessage::VertexAnn(d) => {
                assert_eq!(d.id, ann.id);
                assert_eq!(d.round, ann.round);
            }
            _ => panic!("wrong message type"),
        }
    }

    #[test]
    fn test_payload_resp_validation() {
        let resp = PayloadResp {
            payload_id: PayloadId([1u8; 32]),
            chunk_idx: 0,
            total_chunks: 2,
            data: vec![42u8; 1000],
        };
        
        assert!(resp.validate().is_ok());
        
        // Test too large chunk
        let bad_resp = PayloadResp {
            payload_id: PayloadId([1u8; 32]),
            chunk_idx: 0,
            total_chunks: 1,
            data: vec![42u8; MAX_CHUNK_SIZE + 1],
        };
        
        assert!(bad_resp.validate().is_err());
    }

    #[test]
    fn test_vertex_dedup() {
        let dedup = VertexDedup::new(10);
        let id = VertexId([1u8; 32]);
        
        // First time should insert
        assert!(dedup.mark_seen(id));
        
        // Second time should return false (already seen)
        assert!(!dedup.mark_seen(id));
        
        assert!(dedup.has_seen(&id));
    }

    #[test]
    fn test_rate_limiter() {
        let limiter = VertexRateLimiter::new(10.0, 1.0);
        
        // Should allow up to capacity
        assert!(limiter.allow(5));
        assert!(limiter.allow(5));
        
        // Should reject when exhausted
        assert!(!limiter.allow(1));
        
        // Wait and refill
        std::thread::sleep(std::time::Duration::from_secs(2));
        assert!(limiter.allow(2));
    }
}
