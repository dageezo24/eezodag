use crate::{SignedTx, tx_domain_bytes};

#[cfg(feature = "pq44-runtime")]
pub fn verify_signed_tx(chain_id: [u8; 20], tx: &SignedTx) -> bool {
    use pqcrypto_mldsa::mldsa44::{PublicKey, DetachedSignature, verify_detached_signature};
    use pqcrypto_traits::sign::{PublicKey as _, DetachedSignature as _}; // brings `from_bytes`

    let msg = tx_domain_bytes(chain_id, &tx.core);

    let pk  = match PublicKey::from_bytes(&tx.pubkey) { Ok(pk) => pk, _ => return false };
    let sig = match DetachedSignature::from_bytes(&tx.sig) { Ok(s)  => s,  _ => return false };

    verify_detached_signature(&sig, &msg, &pk).is_ok()
}

#[cfg(not(feature = "pq44-runtime"))]
pub fn verify_signed_tx(_chain_id: [u8; 20], _tx: &SignedTx) -> bool { false }
