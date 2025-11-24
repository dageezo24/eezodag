// crates/ledger/src/tx.rs
use serde::{Deserialize, Serialize};

use crate::consensus::SigBytes;
use crate::{Accounts, Address, Supply, TxCore, tx_types::validate_tx_shape};

/// Minimal transaction witness container.
/// Flesh out later when we wire real tx verification.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TxWitness {
    /// 32-byte hash (tx hash or merkle root)
    pub payload_hash: [u8; 32],
    /// ML-DSA detached signatures over a bound domain (placeholder here)
    pub sigs: Vec<SigBytes>,
}

impl TxWitness {
    pub fn new(payload_hash: [u8; 32]) -> Self {
        Self { payload_hash, sigs: Vec::new() }
    }
    pub fn add_sig(&mut self, sig: SigBytes) {
        self.sigs.push(sig);
    }
    pub fn len(&self) -> usize { self.sigs.len() }
    pub fn is_empty(&self) -> bool { self.sigs.is_empty() }
}

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum TxStateError {
    #[error("invalid sender")]
    InvalidSender,
    #[error("bad nonce: expected {expected}, got {got}")]
    BadNonce { expected: u64, got: u64 },
    #[error("insufficient funds: have {have}, need {need}")]
    InsufficientFunds { have: u128, need: u128 },
}

/// TEMP helper: derive an Address from the first 20 bytes of the pubkey.
/// Replace with your canonical wallet address derivation later.
pub fn sender_from_pubkey_first20(tx: &crate::SignedTx) -> Option<Address> {
    if tx.pubkey.len() < 20 { return None; }
    let mut a = [0u8; 20];
    a.copy_from_slice(&tx.pubkey[..20]);
    Some(Address(a))
}

/// Pure stateful checks (balance/fees/nonce). Caller must already do shape + signature.
pub fn validate_tx_stateful(accts: &Accounts, sender: Address, core: &TxCore) -> Result<(), TxStateError> {
    // stateless shape guard (cheap sanity)
    validate_tx_shape(core).map_err(|_| TxStateError::InvalidSender)?; // reuse; error content not exposed here

    let acc = accts.get(&sender);
    // Nonce must be exactly previous + 1
    let expected = acc.nonce.saturating_add(1);
    if core.nonce != expected {
        return Err(TxStateError::BadNonce { expected, got: core.nonce });
    }

    // Balance must cover amount + fee
    let need = core.amount.saturating_add(core.fee);
    if acc.balance < need {
        return Err(TxStateError::InsufficientFunds { have: acc.balance, need });
    }
    Ok(())
}

/// Apply state changes (deduct sender amount+fee, increment nonce, credit receiver, burn fee)
pub fn apply_tx(accts: &mut Accounts, supply: &mut Supply, sender: Address, core: &TxCore) -> Result<(), TxStateError> {
    validate_tx_stateful(accts, sender, core)?;

    let need = core.amount.saturating_add(core.fee);

    // debit sender
    let mut s = accts.get(&sender);
    s.balance = s.balance.saturating_sub(need);
    s.nonce   = s.nonce.saturating_add(1);
    accts.put(sender, s);

    // credit receiver
    let mut r = accts.get(&core.to);
    r.balance = r.balance.saturating_add(core.amount);
    accts.put(core.to, r);

    // For now: burn the fee (operator policy; can redirect to reward pool later)
    supply.apply_burn(core.fee);

    Ok(())
}