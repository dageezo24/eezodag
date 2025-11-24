pub mod consensus;
pub mod consensus_sig;
pub mod cert_store;
pub mod evidence;
pub mod tx;
pub mod mempool;
pub mod verify_cache;
pub mod config;
pub mod supply;
pub mod address;
pub mod accounts;
pub mod tx_types;
pub mod tx_sig;
pub mod block;
pub mod consensus_api;

pub use consensus_api::{BlockProducer, BlockExecutor};
pub use config::{VerifyConfig, BatchVerifyCfg, SupplyCapCfg, FeeCfg};
pub use verify_cache::VerifyCache;
pub use supply::{Supply, SupplyError, MintSource};
pub use address::Address;
pub use accounts::{Account, Accounts};
pub use tx_types::{TxCore, SignedTx, TxStatelessError, tx_domain_bytes, validate_tx_shape};
pub use tx_sig::verify_signed_tx;
pub use tx::{TxWitness, TxStateError, validate_tx_stateful, apply_tx, sender_from_pubkey_first20};
pub use mempool::{admit_signed_tx, RejectReason, AdmissionOk};
pub use block::{
    Block, BlockHeader,
    AssembleError, assemble_block,
    BlockValidationError, validate_block,
    BlockApplyError, apply_block,
    header_domain_bytes, header_hash, validate_header, HeaderErr,
    encoded_len_ssz,
};
pub use consensus::{
    validate_consensus_batch,
    ConsensusError, SingleNode, SingleNodeCfg, SlotSummary,
};

// Re-export for benches / external callers
#[cfg(feature = "metrics")]
pub mod metrics;

#[cfg(not(feature = "metrics"))]
pub mod metrics_shim;

// When metrics feature is off, expose a unified `metrics` via the shim
#[cfg(not(feature = "metrics"))]
pub use self::metrics_shim as metrics;

#[cfg(feature = "pq44-runtime")]
pub mod pq44_runtime;

// NEW
#[cfg(feature = "persistence")]
pub mod persistence;

#[cfg(feature = "persistence")]
pub use crate::persistence::{Persistence, StateSnapshot};

#[cfg(feature = "persistence")]
pub use crate::config::PersistenceCfg;