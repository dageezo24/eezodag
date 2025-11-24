use crate::{SignedTx, verify_signed_tx, Accounts, Supply, sender_from_pubkey_first20};
use crate::tx_types::{validate_tx_shape, TxStatelessError};
use crate::tx::{validate_tx_stateful, apply_tx, TxStateError};
use sha3::{Digest, Sha3_256};
use eezo_serde::ssz::encode_bytes;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockHeader {
    pub height: u64,
    pub prev_hash: [u8; 32],
    pub tx_root: [u8; 32],
    pub fee_total: u128,
    pub tx_count: u32,
    pub timestamp_ms: u64,
}

#[derive(Clone, Debug)]
pub struct Block {
    pub header: BlockHeader,
    pub txs: Vec<SignedTx>,
}

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum AssembleError {
    #[error("no transactions fit in the block")] Empty,
}

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum BlockValidationError {
    #[error("tx_root mismatch")]
    TxRootMismatch,
    #[error("fee_total mismatch (expected {expected}, got {got})")]
    FeeTotalMismatch { expected: u128, got: u128 },
    #[error("tx_count mismatch (expected {expected}, got {got})")]
    TxCountMismatch { expected: u32, got: u32 },
    #[error("bad signature at tx #{idx}")]
    BadSignature { idx: usize },
    #[error("stateless shape error at tx #{idx}: {err}")]
    Shape { idx: usize, err: TxStatelessError },
    #[error("invalid sender at tx #{idx}")]
    InvalidSender { idx: usize },
    #[error("stateful error at tx #{idx}: {err}")]
    Stateful { idx: usize, err: TxStateError },
}

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum BlockApplyError {
    #[error(transparent)]
    Invalid(#[from] BlockValidationError),
    #[error("stateful error at tx #{idx}: {err}")]
    Stateful { idx: usize, err: TxStateError },
    #[error("invalid sender at tx #{idx}")]
    InvalidSender { idx: usize },
}

fn hash256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha3_256::new();
    h.update(data);
    let out = h.finalize();
    let mut a = [0u8; 32];
    a.copy_from_slice(&out);
    a
}

// deterministic local encoding for size/hash
fn encode_signed_tx(tx: &SignedTx) -> Vec<u8> {
    let mut out = Vec::with_capacity(20 + 16 + 16 + 8 + 4 + tx.pubkey.len() + 4 + tx.sig.len());
    out.extend_from_slice(tx.core.to.as_bytes());
    out.extend_from_slice(&tx.core.amount.to_le_bytes());
    out.extend_from_slice(&tx.core.fee.to_le_bytes());
    out.extend_from_slice(&tx.core.nonce.to_le_bytes());
    out.extend_from_slice(&(tx.pubkey.len() as u32).to_le_bytes());
    out.extend_from_slice(&tx.pubkey);
    out.extend_from_slice(&(tx.sig.len() as u32).to_le_bytes());
    out.extend_from_slice(&tx.sig);
    out
}

fn ssz_encode_signed_tx(tx: &SignedTx) -> Vec<u8> {
    let mut out = Vec::new();
    // Fixed fields in TxCore
    out.extend_from_slice(tx.core.to.as_bytes());
    out.extend(&tx.core.amount.to_le_bytes());
    out.extend(&tx.core.fee.to_le_bytes());
    out.extend(&tx.core.nonce.to_le_bytes());
    // Variable: pubkey and sig
    out.extend(&encode_bytes(&tx.pubkey));
    out.extend(&encode_bytes(&tx.sig));
    out
}

fn ssz_encode_block(blk: &Block) -> Vec<u8> {
    let mut out = Vec::new();
    // Header: fixed size fields
    out.extend(&blk.header.height.to_le_bytes());
    out.extend(&blk.header.prev_hash);
    out.extend(&blk.header.tx_root);
    out.extend(&blk.header.fee_total.to_le_bytes());
    out.extend(&blk.header.tx_count.to_le_bytes());
    out.extend(&blk.header.timestamp_ms.to_le_bytes());
    // txs: variable list, with offsets (no length prefix for list, assuming fixed tx_count in header)
    let tx_count = blk.txs.len();
    let offset_size = tx_count * 4; // u32 offsets
    let offsets_start = out.len();
    out.resize(out.len() + offset_size, 0); // placeholders
    let mut current_offset = out.len() as u32;
    for (i, tx) in blk.txs.iter().enumerate() {
        let tx_bytes = ssz_encode_signed_tx(tx);
        out[offsets_start + i * 4..offsets_start + (i + 1) * 4].copy_from_slice(&current_offset.to_le_bytes());
        out.extend(&tx_bytes);
        current_offset += tx_bytes.len() as u32;
    }
    out
}

pub fn encoded_len_ssz(blk: &Block) -> usize {
    ssz_encode_block(blk).len()
}

pub fn tx_size_bytes(tx: &SignedTx) -> usize { ssz_encode_signed_tx(tx).len() }
fn tx_hash(tx: &SignedTx) -> [u8; 32] { hash256(&encode_signed_tx(tx)) }

pub fn txs_root(txs: &[SignedTx]) -> [u8; 32] {
    if txs.is_empty() {
        return [0u8; 32]; // canonical empty root
    }
    let mut cat = Vec::with_capacity(txs.len() * 32);
    for tx in txs {
        cat.extend_from_slice(&tx_hash(tx));
    }
    hash256(&cat)
}

// --- begin: public budget helpers for mempool & assembly to share ---
pub const HEADER_BUDGET_BYTES: usize = 120; // chain_id(20) + prev_hash(32) + height(8) + tx_root(32) + fee_total(16) + tx_count(4) + timestamp_ms(8)
// --- end: public budget helpers ---

// count only the block header fields in the fixed base
#[inline]
fn header_base_bytes() -> u64 {
    // chain_id(20) + prev_hash(32) + height(u64=8) + tx_root(32) + fee_total(u128=16) + tx_count(u32=4) + timestamp_ms(u64=8)
    (20 + 32 + 8 + 32 + 16 + 4 + 8) as u64 // = 120
}

// count only the core tx fields (no pubkey/sig) for budget purposes
#[inline]
fn tx_budget_bytes(tx: &SignedTx) -> u64 {
    tx_size_bytes(tx) as u64
}

/// Deterministic assembler over *already mempool-admitted* candidates.
/// Re-checks signature + stateless shape for safety.
pub fn assemble_block(
    chain_id: [u8; 20],
    prev_hash: [u8; 32],
    height: u64,
    max_bytes: usize,
    mut candidates: Vec<SignedTx>,
    now_ms: u64,
) -> Result<Block, AssembleError> {
    if max_bytes < header_base_bytes() as usize {
        return Err(AssembleError::Empty);
    }

    // fee/byte DESC, then nonce ASC, then hash ASC (stable tie-break)
    candidates.sort_by(|a, b| {
        let fa = (a.core.fee as f64) / (tx_size_bytes(a) as f64);
        let fb = (b.core.fee as f64) / (tx_size_bytes(b) as f64);
        fb.partial_cmp(&fa).unwrap()
            .then_with(|| a.core.nonce.cmp(&b.core.nonce))
            .then_with(|| tx_hash(a).cmp(&tx_hash(b)))
    });

    let mut used = header_base_bytes();
    let mut fee_total = 0u128;
    let mut picked = Vec::new();

    for tx in candidates.into_iter() {
        let need = tx_budget_bytes(&tx);
        if used + need > max_bytes as u64 {
            continue;
        }
        if !verify_signed_tx(chain_id, &tx) {
            continue;
        }
        if validate_tx_shape(&tx.core).is_err() {
            continue;
        }

        used += need;
        fee_total = fee_total.saturating_add(tx.core.fee);
        picked.push(tx);
    }

    let tx_root = txs_root(&picked);
    let header = BlockHeader {
        height,
        prev_hash,
        tx_root,
        fee_total,
        tx_count: picked.len() as u32,
        timestamp_ms: now_ms,
    };

    // NEW: budget observability
    #[cfg(feature = "metrics")]
    {
        let used_u64 = used; // includes header
        let hdr = header_base_bytes();
        let tx_used = used_u64.saturating_sub(hdr);
        let wasted = (max_bytes as u64).saturating_sub(used_u64);

        crate::metrics::BLOCK_BYTES_USED.inc_by(tx_used as u64);
        crate::metrics::BLOCK_BYTES_WASTED.inc_by(wasted as u64);
    }

    Ok(Block { header, txs: picked })
}

/// Full validation: header integrity, tx_count/fees, shape, PQC sigs, and stateful rules (dry-run).
pub fn validate_block(
    accounts: &Accounts,
    supply: &Supply,
    chain_id: [u8; 20],
    blk: &Block,
) -> Result<(), BlockValidationError> {
    // Header integrity
    let recomputed_root = txs_root(&blk.txs);
    if recomputed_root != blk.header.tx_root {
        return Err(BlockValidationError::TxRootMismatch);
    }

    let expected_fee_total: u128 = blk.txs.iter().map(|t| t.core.fee).sum();
    if expected_fee_total != blk.header.fee_total {
        return Err(BlockValidationError::FeeTotalMismatch {
            expected: expected_fee_total,
            got: blk.header.fee_total,
        });
    }

    let expected_tx_count = blk.txs.len() as u32;
    if expected_tx_count != blk.header.tx_count {
        return Err(BlockValidationError::TxCountMismatch {
            expected: expected_tx_count,
            got: blk.header.tx_count,
        });
    }

    // Use SHADOW copies so validation doesn't mutate live state
    let mut shadow_accounts = accounts.clone();
    let mut shadow_supply = supply.clone();

    // Tx-by-tx checks (stateless + stateful dry-run)
    for (i, tx) in blk.txs.iter().enumerate() {
        if let Err(err) = validate_tx_shape(&tx.core) {
            return Err(BlockValidationError::Shape { idx: i, err });
        }
        if !verify_signed_tx(chain_id, tx) {
            return Err(BlockValidationError::BadSignature { idx: i });
        }

        let sender = sender_from_pubkey_first20(tx)
            .ok_or(BlockValidationError::InvalidSender { idx: i })?;

        validate_tx_stateful(&shadow_accounts, sender, &tx.core)
            .map_err(|err| BlockValidationError::Stateful { idx: i, err })?;

        apply_tx(&mut shadow_accounts, &mut shadow_supply, sender, &tx.core)
            .map_err(|err| BlockValidationError::Stateful { idx: i, err })?;
    }

    Ok(())
}

/// Apply a previously validated block to state (balances, nonces, and fee burn).
pub fn apply_block(
    chain_id: [u8; 20],
    accounts: &mut Accounts,
    supply: &mut Supply,
    blk: &Block,
) -> Result<(), BlockApplyError> {
    // Always validate first for defense-in-depth
    validate_block(accounts, supply, chain_id, blk)?;

    // Apply each tx statefully (nonce, funds), then fees are burned as part of `apply_tx`
    for (i, tx) in blk.txs.iter().enumerate() {
        let sender = sender_from_pubkey_first20(tx)
            .ok_or(BlockApplyError::InvalidSender { idx: i })?;
        validate_tx_stateful(accounts, sender, &tx.core)
            .map_err(|err| BlockApplyError::Stateful { idx: i, err })?;
        apply_tx(accounts, supply, sender, &tx.core)
            .map_err(|err| BlockApplyError::Stateful { idx: i, err })?;
    }

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderErr {
    BadSig,
    HashMismatch,
    Replay,
}

/// Deterministic canonical bytes for header signing.
/// b"EEZO-BLOCK\0" || chain_id(20) || height(u64 LE) || prev_hash(32) || tx_root(32)
/// || fee_total(u128 LE) || tx_count(u32 LE) || timestamp_ms(u64 LE)
pub fn header_domain_bytes(chain_id: [u8; 20], h: &BlockHeader) -> Vec<u8> {
    let mut out = Vec::with_capacity(11 + 20 + 8 + 32 + 32 + 16 + 4 + 8);
    out.extend_from_slice(b"EEZO-BLOCK\0");
    out.extend_from_slice(&chain_id);
    out.extend_from_slice(&h.height.to_le_bytes());
    out.extend_from_slice(&h.prev_hash);
    out.extend_from_slice(&h.tx_root);
    out.extend_from_slice(&h.fee_total.to_le_bytes());
    out.extend_from_slice(&h.tx_count.to_le_bytes());
    out.extend_from_slice(&h.timestamp_ms.to_le_bytes());
    out
}

/// Deterministic header hash (domain-separated)
pub fn header_hash(h: &BlockHeader) -> [u8; 32] {
    let mut hasher = Sha3_256::new();
    hasher.update(b"EEZO-HDR\0");
    hasher.update(&h.height.to_le_bytes());
    hasher.update(&h.prev_hash);
    hasher.update(&h.tx_root);
    hasher.update(&h.fee_total.to_le_bytes());
    hasher.update(&h.tx_count.to_le_bytes());
    hasher.update(&h.timestamp_ms.to_le_bytes());
    let out = hasher.finalize();
    let mut h32 = [0u8; 32];
    h32.copy_from_slice(&out);
    h32
}

/// Validate a block header against an expected hash, PQC-signature, and replay cache.
/// Returns the computed hash on success.
pub fn validate_header(
    chain_id: [u8; 20],
    expected_hash: [u8; 32],
    header: &BlockHeader,
    proposer_pubkey: &[u8],
    signature: &[u8],
    cache: Option<&crate::verify_cache::VerifyCache>,
) -> Result<[u8; 32], HeaderErr> {
    let h = header_hash(header);
    if h != expected_hash {
        return Err(HeaderErr::HashMismatch);
    }

    if let Some(c) = cache {
        // Check replay *before* expensive work
        if c.get(&h).unwrap_or(false) {
            return Err(HeaderErr::Replay);
        }
    }

    // PQC verify (ML-DSA-44)
    #[cfg(feature = "pq44-runtime")]
    {
        use pqcrypto_mldsa::mldsa44::{verify_detached_signature, DetachedSignature, PublicKey};
        use pqcrypto_traits::sign::{DetachedSignature as _, PublicKey as _};

        let msg = header_domain_bytes(chain_id, header);

        match (PublicKey::from_bytes(proposer_pubkey), DetachedSignature::from_bytes(signature)) {
            (Ok(pk), Ok(sig)) => {
                if !verify_detached_signature(&sig, &msg, &pk).is_ok() {
                    return Err(HeaderErr::BadSig);
                }
            }
            _ => return Err(HeaderErr::BadSig),
        }
    }

    // On success, mark as seen
    if let Some(c) = cache {
        c.put(h.to_vec(), true);
    }

    // Non-PQ builds: hash/replay still enforced; signature skipped.
    Ok(h)
}