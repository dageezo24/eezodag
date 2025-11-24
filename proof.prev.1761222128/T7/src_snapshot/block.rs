// crates/ledger/src/block.rs
use crate::{SignedTx, verify_signed_tx};
use crate::tx_types::validate_tx_shape;
use sha3::{Digest, Sha3_256};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockHeader {
    pub height: u64,
    pub prev_hash: [u8; 32],
    pub tx_root: [u8; 32],
    pub fee_total: u128,
    pub tx_count: u32,
    pub timestamp_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Block {
    pub header: BlockHeader,
    pub txs: Vec<SignedTx>,
}

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum AssembleError {
    #[error("no transactions fit in the block")] Empty,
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

fn tx_size_bytes(tx: &SignedTx) -> usize { encode_signed_tx(tx).len() }
fn tx_hash(tx: &SignedTx) -> [u8; 32] { hash256(&encode_signed_tx(tx)) }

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
    // fee/byte DESC, then nonce ASC, then hash ASC (stable tie-break)
    candidates.sort_by(|a, b| {
        let fa = (a.core.fee as f64) / (tx_size_bytes(a) as f64);
        let fb = (b.core.fee as f64) / (tx_size_bytes(b) as f64);
        fb.partial_cmp(&fa).unwrap()
            .then_with(|| a.core.nonce.cmp(&b.core.nonce))
            .then_with(|| tx_hash(a).cmp(&tx_hash(b)))
    });

    let (mut bytes, mut fee_total) = (0usize, 0u128);
    let mut picked = Vec::new();

    for tx in candidates.into_iter() {
        let sz = tx_size_bytes(&tx);
        if bytes + sz > max_bytes { continue; }
        if !verify_signed_tx(chain_id, &tx) { continue; }
        if validate_tx_shape(&tx.core).is_err() { continue; }

        bytes += sz;
        fee_total = fee_total.saturating_add(tx.core.fee);
        picked.push(tx);
    }

    if picked.is_empty() { return Err(AssembleError::Empty); }

    // tx_root = sha3_256(concat(sha3_256(encode(tx_i))))
    let mut cat = Vec::with_capacity(picked.len() * 32);
    for tx in &picked { cat.extend_from_slice(&tx_hash(tx)); }
    let tx_root = hash256(&cat);

    let header = BlockHeader {
        height,
        prev_hash,
        tx_root,
        fee_total,
        tx_count: picked.len() as u32,
        timestamp_ms: now_ms,
    };
    Ok(Block { header, txs: picked })
}
