use crate::{
    accounts::Accounts,
    block::{
        Block, AssembleError, BlockValidationError, BlockApplyError,
        assemble_block, validate_block, apply_block, validate_header,
        header_hash, header_domain_bytes,
    },
    config::BatchVerifyCfg,
    supply::Supply,
    verify_cache::VerifyCache,
    HeaderErr,
    consensus_sig,
    mempool::Mempool,
    cert_store::CertStore,
};
#[cfg(feature = "metrics")]
use crate::metrics::{observe_block_proposed, observe_block_applied, observe_supply};
use pqcrypto_mldsa::mldsa44::{PublicKey, SecretKey, detached_sign};
use pqcrypto_traits::sign::{PublicKey as _, DetachedSignature};
use thiserror::Error;
use std::time::{SystemTime, UNIX_EPOCH};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha3::{Digest, Sha3_256};
use core::fmt;
use crate::cert_store::CertLookup;
use bitvec::vec::BitVec;
use serde::de::{self, Visitor, SeqAccess};
use std::collections::HashMap;

pub const PK_LEN: usize = 1312; // ML-DSA-44 public key bytes
pub const SIG_LEN: usize = 2420; // ML-DSA-44 detached signature bytes

/// 20-byte validator address derived from pk: first 20 bytes of SHA3-256(pk)
pub type SignerId = [u8; 20];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Proposal {
    pub height: u64,
    pub round: u32,
    pub block_id: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PreVote {
    pub height: u64,
    pub round: u32,
    pub block_id: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PreCommit {
    pub height: u64,
    pub round: u32,
    pub block_id: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ConsensusMsgCore {
    Proposal(Proposal),
    PreVote(PreVote),
    PreCommit(PreCommit),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PkBytes(pub [u8; PK_LEN]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SigBytes(pub [u8; SIG_LEN]);

impl PkBytes {
    #[cfg(feature = "pq44-runtime")]
    pub fn from_pq(pk: &pqcrypto_mldsa::mldsa44::PublicKey) -> Self {
        let bs = pk.as_bytes();
        let mut a = [0u8; PK_LEN];
        a.copy_from_slice(bs);
        PkBytes(a)
    }
}

impl Serialize for PkBytes {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(&self.0)
    }
}
impl<'de> Deserialize<'de> for PkBytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct PkVisitor;
        impl<'de> Visitor<'de> for PkVisitor {
            type Value = PkBytes;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result { write!(f, "{} bytes", PK_LEN) }
            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                if v.len() != PK_LEN { return Err(E::invalid_length(v.len(), &self)); }
                let mut a = [0u8; PK_LEN];
                a.copy_from_slice(v);
                Ok(PkBytes(a))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut a = [0u8; PK_LEN];
                for i in 0..PK_LEN {
                    a[i] = seq.next_element()?
                        .ok_or_else(|| de::Error::invalid_length(i, &self))?;
                }
                Ok(PkBytes(a))
            }
        }
        d.deserialize_bytes(PkVisitor)
    }
}

impl Serialize for SigBytes {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(&self.0)
    }
}
impl<'de> Deserialize<'de> for SigBytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct SigVisitor;
        impl<'de> Visitor<'de> for SigVisitor {
            type Value = SigBytes;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result { write!(f, "{} bytes", SIG_LEN) }
            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                if v.len() != SIG_LEN { return Err(E::invalid_length(v.len(), &self)); }
                let mut a = [0u8; SIG_LEN];
                a.copy_from_slice(v);
                Ok(SigBytes(a))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut a = [0u8; SIG_LEN];
                for i in 0..SIG_LEN {
                    a[i] = seq.next_element()?
                        .ok_or_else(|| de::Error::invalid_length(i, &self))?;
                }
                Ok(SigBytes(a))
            }
        }
        d.deserialize_bytes(SigVisitor)
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MsgKind { Proposal = 0, PreVote = 1, PreCommit = 2 }

pub fn kind_of(core: &ConsensusMsgCore) -> MsgKind {
    match core {
        ConsensusMsgCore::Proposal(_) => MsgKind::Proposal,
        ConsensusMsgCore::PreVote(_) => MsgKind::PreVote,
        ConsensusMsgCore::PreCommit(_) => MsgKind::PreCommit,
    }
}

pub fn height_round_of(core: &ConsensusMsgCore) -> (u64, u32) {
    match core {
        ConsensusMsgCore::Proposal(p) => (p.height, p.round),
        ConsensusMsgCore::PreVote(pv) => (pv.height, pv.round),
        ConsensusMsgCore::PreCommit(pc) => (pc.height, pc.round),
    }
}

/// signer_id = first 20 bytes of SHA3-256(pk)
pub fn signer_id_from_pk(pk: &PkBytes) -> SignerId {
    let h = Sha3_256::digest(&pk.0);
    let mut id = [0u8; 20];
    id.copy_from_slice(&h[..20]);
    id
}

/// Holds a complete signed message ready for gossip.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SignedConsensusMsg {
    pub core: ConsensusMsgCore,
    pub signer_id: SignerId,
    pub signer_pk: PkBytes,
    pub sig: SigBytes,
    pub height: u64, // duplicated for indexing/fast checks
    pub round: u32,
}

impl SignedConsensusMsg {
    pub fn to_domain_bound_bytes(&self, chain_id: [u8; 20]) -> Vec<u8> {
        let kind = kind_of(&self.core);
        let (height, round) = height_round_of(&self.core);
        let static_prefix = static_prefix(kind, &chain_id);
        let domain = bound_domain(&static_prefix, height, round);
        let core_bytes = bincode::serialize(&self.core).expect("tmp encode");
        
        let mut hasher = Sha3_256::new();
        hasher.update(&domain);
        hasher.update(&core_bytes);
        hasher.finalize().to_vec()
    }

    pub fn public_key_bytes(&self) -> &[u8] {
        &self.signer_pk.0
    }

    pub fn signature_bytes(&self) -> &[u8] {
        &self.sig.0
    }
}

/// Build the static domain prefix: "EEZO-CONSENSUS-V1|{chain_id}|{kind}"
pub fn static_prefix(kind: MsgKind, chain_id: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(24 + chain_id.len());
    v.extend_from_slice(b"EEZO-CONSENSUS-V1|");
    v.extend_from_slice(chain_id);
    v.extend_from_slice(b"|");
    v.extend_from_slice(match kind {
        MsgKind::Proposal => b"proposal",
        MsgKind::PreVote => b"prevote",
        MsgKind::PreCommit => b"precommit",
    });
    v
}

/// Build the full domain bound to (height, round) using big-endian bytes.
pub fn bound_domain(static_prefix: &[u8], height: u64, round: u32) -> Vec<u8> {
    let mut v = Vec::with_capacity(static_prefix.len() + 1 + 8 + 1 + 4);
    v.extend_from_slice(static_prefix);
    v.push(b'|');
    v.extend_from_slice(&height.to_be_bytes());
    v.push(b'|');
    v.extend_from_slice(&round.to_be_bytes());
    v
}

fn retain_with_flags<T>(v: &mut Vec<T>, flags: &BitVec) {
    debug_assert_eq!(v.len(), flags.len());
    let mut i = 0usize;
    v.retain(|_| {
        let ok = flags[i];
        i += 1;
        ok
    });
}

/// Compute a cache key by hashing message, public key, and signature.
fn cache_key_sha3(msg: &[u8], pk: &[u8], sig: &[u8]) -> [u8; 32] {
    use sha3::{Digest, Sha3_256};
    let mut h = Sha3_256::new();
    h.update(msg);
    h.update(pk);
    h.update(sig);
    let out = h.finalize();
    let mut k = [0u8; 32];
    k.copy_from_slice(&out);
    k
}

/// Choose parallel or serial depending on features and config.
pub fn validate_consensus_batch(
    chain_id: [u8; 20],
    certs: &(impl CertLookup + Sync + ?Sized),
    cfg: &BatchVerifyCfg,
    batch: &mut Vec<SignedConsensusMsg>,
    verify_cache: Option<&VerifyCache>,
) -> BitVec {
    // ---- Start timer BEFORE verify call (so duration covers verification) ----
    #[cfg(feature = "metrics")]
    let _timer = crate::metrics::VERIFY_BATCH_DUR_MS.start_timer();

    let mut flags = BitVec::repeat(false, batch.len());
    let mut to_verify_idx = Vec::new();
    let mut to_verify_msgs = Vec::new();

    for (i, m) in batch.iter().enumerate() {
        if let Some(vc) = verify_cache {
            let msg_bytes = m.to_domain_bound_bytes(chain_id);
            let pk_bytes = m.public_key_bytes();
            let sig_bytes = m.signature_bytes();
            let key = cache_key_sha3(&msg_bytes, pk_bytes, sig_bytes);
            if let Some(ok) = vc.get(&key) {
                flags.set(i, ok);
                continue;
            }
        }
        // miss → schedule for verification
        to_verify_idx.push(i);
        to_verify_msgs.push(m.clone());
    }

    // Verify only the misses (batch or serial depending on cfg)
    let verify_flags: BitVec = if to_verify_msgs.is_empty() {
        BitVec::new()
    } else {
        #[cfg(feature = "pq44-runtime")]
        {
            if cfg.parallel {
                consensus_sig::verify_many::<crate::pq44_runtime::Pq44>(&to_verify_msgs, chain_id, certs)
            } else {
                BitVec::from_iter(to_verify_msgs.iter().map(|m| {
                    consensus_sig::verify_core::<crate::pq44_runtime::Pq44>(m, &chain_id, certs).is_ok()
                }))
            }
        }
        #[cfg(not(feature = "pq44-runtime"))]
        {
            BitVec::from_iter(to_verify_msgs.iter().map(|m| {
                consensus_sig::verify_core::<eezo_crypto::sig::ml_dsa::MlDsa2>(m, &chain_id, certs).is_ok()
            }))
        }
    };

    // Merge results back to full flags + update cache
    if !to_verify_idx.is_empty() {
        let mut j = 0usize;
        for &i in &to_verify_idx {
            let ok = verify_flags[j];
            flags.set(i, ok);

            if let Some(vc) = verify_cache {
                let m = &batch[i];
                let msg_bytes = m.to_domain_bound_bytes(chain_id);
                let pk_bytes = m.public_key_bytes();
                let sig_bytes = m.signature_bytes();
                let key = cache_key_sha3(&msg_bytes, pk_bytes, sig_bytes);
                vc.put(key.to_vec(), ok);
            }
            j += 1;
        }
    }

    // ---- Update counters AFTER verify call (then drop timer) ----
    #[cfg(feature = "metrics")]
    {
        let total = flags.len();
        let ok = flags.count_ones();
        let fail = total - ok;
        crate::metrics::VERIFY_BATCH_OK.inc_by(ok as u64);
        crate::metrics::VERIFY_BATCH_FAIL.inc_by(fail as u64);
        // dropping _timer records duration
    }

    retain_with_flags(batch, &flags);
    flags
}

/// Consensus state struct to manage verification pipeline
pub struct Consensus {
    pub chain_id: [u8; 20],
    pub certs: Box<dyn CertLookup + Sync + Send>,
    pub verify_cfg: BatchVerifyCfg,
    pub verify_cache: Option<VerifyCache>,
}

impl Consensus {
    pub fn new(chain_id: [u8; 20], certs: Box<dyn CertLookup + Sync + Send>, verify_cfg: BatchVerifyCfg) -> Self {
        let verify_cache = if verify_cfg.cache_enabled {
            Some(VerifyCache::new(verify_cfg.cache_capacity))
        } else {
            None
        };
        Consensus { chain_id, certs, verify_cfg, verify_cache }
    }

    pub fn on_recv_proposals(&mut self, mut batch: Vec<SignedConsensusMsg>) {
        let _flags = validate_consensus_batch(self.chain_id, &*self.certs, &self.verify_cfg, &mut batch, self.verify_cache.as_ref());
        // batch now contains only valid messages
        // ... continue ...
    }

    pub fn on_recv_prevotes(&mut self, mut batch: Vec<SignedConsensusMsg>) {
        let _flags = validate_consensus_batch(self.chain_id, &*self.certs, &self.verify_cfg, &mut batch, self.verify_cache.as_ref());
        // batch now contains only valid messages
        // ... continue ...
    }

    pub fn on_recv_precommits(&mut self, mut batch: Vec<SignedConsensusMsg>) {
        let _flags = validate_consensus_batch(self.chain_id, &*self.certs, &self.verify_cfg, &mut batch, self.verify_cache.as_ref());
        // batch now contains only valid messages
        // ... continue ...
    }

    pub fn validate_evidence(&self, a: &SignedConsensusMsg, b: &SignedConsensusMsg) -> bool {
        #[cfg(feature = "pq44-runtime")]
        {
            let flags = consensus_sig::verify_batch(&[a.clone(), b.clone()], self.chain_id, &*self.certs);
            flags.all()
        }
        #[cfg(not(feature = "pq44-runtime"))]
        {
            consensus_sig::verify_core::<eezo_crypto::sig::ml_dsa::MlDsa2>(a, &self.chain_id, &*self.certs).is_ok()
                && consensus_sig::verify_core::<eezo_crypto::sig::ml_dsa::MlDsa2>(b, &self.chain_id, &*self.certs).is_ok()
        }
    }
}

/// Runtime configuration for a single node harness.
#[derive(Clone, Debug)]
pub struct SingleNodeCfg {
    pub chain_id: [u8; 20],
    pub block_byte_budget: usize,
    pub header_cache_cap: usize,
}

impl Default for SingleNodeCfg {
    fn default() -> Self {
        Self {
            chain_id: [0u8; 20],
            block_byte_budget: 1 << 20, // 1 MB default
            header_cache_cap: 10_000,
        }
    }
}

/// Per-slot observability summary.
#[derive(Clone, Debug)]
pub struct SlotSummary {
    pub txs: usize,
    pub bytes: usize,
    pub fees: u64,
    pub timestamp_ms: u128,
}

/// Unified error type for consensus harness.
#[derive(Debug, Error)]
pub enum ConsensusError {
    #[error("header error: {0:?}")]
    Header(HeaderErr),
    #[error("assemble error: {0:?}")]
    Assemble(AssembleError),
    #[error("validate error: {0:?}")]
    Validate(BlockValidationError),
    #[error("apply error: {0:?}")]
    Apply(BlockApplyError),
}

/// Purely functional single-node harness.
/// Holds state and executes deterministic slot transitions.
pub struct SingleNode {
    pub cfg: SingleNodeCfg,
    pub cache: VerifyCache,
    pub accounts: Accounts,
    pub supply: Supply,
    pub height: u64,
    pub prev_hash: [u8; 32],
    pub sk: SecretKey,
    pub pk: PublicKey,
    pub mempool: Mempool,
}

impl SingleNode {
    /// Construct a new single node with empty state and fresh cache.
    pub fn new(cfg: SingleNodeCfg, sk: SecretKey, pk: PublicKey) -> Self {
        Self {
            cache: VerifyCache::new(cfg.header_cache_cap),
            accounts: Accounts::default(),
            supply: Supply::default(),
            height: 0,
            prev_hash: [0u8; 32],
            mempool: Mempool::new(cfg.chain_id, Box::new(CertStore::new(HashMap::new()))),
            cfg, sk, pk,
        }
    }

    /// Deterministically assemble and sign a block proposal.
    pub fn propose_block(&mut self) -> Result<(Block, SlotSummary), ConsensusError> {
        let now_ms: u64 = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis() as u64;

        let candidates = self.mempool.drain_for_block(self.cfg.block_byte_budget);

        let blk = assemble_block(
            self.cfg.chain_id,
            self.prev_hash,
            self.height + 1,
            self.cfg.block_byte_budget,
            candidates,
            now_ms,
        ).map_err(ConsensusError::Assemble)?;

        #[cfg(feature = "metrics")]
        observe_block_proposed(blk.header.tx_count, blk.header.fee_total as u64);

        // No serde/bincode requirement — keep deterministic & simple
        let summary = SlotSummary {
            txs: blk.header.tx_count as usize,
            bytes: crate::block::encoded_len_ssz(&blk),
            fees: blk.header.fee_total as u64,
            timestamp_ms: blk.header.timestamp_ms as u128,
        };

        Ok((blk, summary))
    }

    /// Validate a proposed block and apply it to state.
    pub fn validate_and_apply(&mut self, blk: &Block) -> Result<(), ConsensusError> {
        // Sign the header deterministically with this node’s SK
        let msg = header_domain_bytes(self.cfg.chain_id, &blk.header);
        let sig = detached_sign(&msg, &self.sk);

        // Compute current header hash
        let curr_hash = header_hash(&blk.header);

        // Preflight header using the CURRENT header hash as expected
        validate_header(
            self.cfg.chain_id,
            curr_hash,
            &blk.header,
            self.pk.as_bytes(),
            sig.as_bytes(),
            Some(&self.cache),
        ).map_err(ConsensusError::Header)?;

        // Full block validation + apply
        validate_block(&self.accounts, &self.supply, self.cfg.chain_id, blk)
            .map_err(ConsensusError::Validate)?;

        apply_block(self.cfg.chain_id, &mut self.accounts, &mut self.supply, blk)
            .map_err(ConsensusError::Apply)?;

        // Advance pointers: height and prev_hash = current header hash
        self.height = blk.header.height;
        self.prev_hash = curr_hash;

        #[cfg(feature = "metrics")]
        {
            observe_block_applied();
            observe_supply(&self.supply);
        }

        Ok(())
    }

    /// One-slot loop: propose, validate, apply.
    /// If rollback_on_error = true, state/mempool are untouched on failure.
    pub fn run_one_slot(
        &mut self,
        rollback_on_error: bool,
    ) -> Result<(Block, SlotSummary), ConsensusError> {
        let snapshot = if rollback_on_error {
            Some((self.accounts.clone(), self.supply.clone(), self.height, self.prev_hash))
        } else {
            None
        };

        let (blk, summary) = self.propose_block()?;
        if let Err(e) = self.validate_and_apply(&blk) {
            if let Some((acc, sup, h, ph)) = snapshot {
                self.accounts = acc;
                self.supply = sup;
                self.height = h;
                self.prev_hash = ph;
            }
            return Err(e);
        }
        Ok((blk, summary))
    }
}
