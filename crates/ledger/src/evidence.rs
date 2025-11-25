//! T4: Double-sign evidence container (legacy HotStuff - stub).
//! DAG-BFT uses different equivocation detection.

// use serde::{Deserialize, Serialize}; // unused here
use crate::tx::SigBytes;

/// step: 0=Proposal, 1=PreVote, 2=PreCommit (legacy)
#[derive(Clone, Debug)]
pub struct DoubleSignEvidence {
    pub height: u64,
    pub round: u32,
    pub step: u8,
    // Removed: SignedConsensusMsg fields (HotStuff specific)
    pub reporter_sig: SigBytes,
}
