// crates/ledger/src/consensus_api.rs

use crate::{Block, ConsensusError};

/// Minimal surface for any block producer (single or multi-node)
pub trait BlockProducer {
    fn propose_block(&mut self) -> Result<Block, ConsensusError>;
}

/// Minimal surface for block execution
pub trait BlockExecutor {
    fn preflight_and_apply(&mut self, blk: &Block) -> Result<(), ConsensusError>;
}

// Default impls for SingleNode by delegating to your existing methods
#[cfg(feature = "pq44-runtime")]
impl BlockProducer for crate::consensus::SingleNode {
    fn propose_block(&mut self) -> Result<Block, ConsensusError> {
        let (blk, _sum) = self.propose_block()?; // reuse your T10 method
        Ok(blk)
    }
}

#[cfg(feature = "pq44-runtime")]
impl BlockExecutor for crate::consensus::SingleNode {
    fn preflight_and_apply(&mut self, blk: &Block) -> Result<(), ConsensusError> {
        self.validate_and_apply(blk)
    }
}
