use eezo_ledger::{
    Accounts, Account, Address, TxCore, SignedTx,
    tx_domain_bytes, admit_signed_tx,
};

#[cfg(feature = "pq44-runtime")]
#[test]
fn mempool_admit_happy_path() {
    use pqcrypto_mldsa::mldsa44::{keypair, detached_sign};
    use pqcrypto_traits::sign::{PublicKey as _, DetachedSignature as _};

    let chain_id = [7u8; 20];
    
    // Generate keypair
    let (pk, sk) = keypair();
    
    // Derive sender address from the actual public key bytes (first 20 bytes)
    let sender_bytes: [u8; 20] = pk.as_bytes()[0..20].try_into().expect("public key should be at least 20 bytes");
    let sender = Address::from_bytes(sender_bytes);
    
    let recv = Address::from_bytes([2u8; 20]);

    let core = TxCore { to: recv, amount: 50, fee: 1, nonce: 1 };
    let msg = tx_domain_bytes(chain_id, &core);
    let sig = detached_sign(&msg, &sk);

    let tx = SignedTx {
        core: core.clone(),
        // Use the original public key bytes without modification
        pubkey: pk.as_bytes().to_vec(),
        sig: sig.as_bytes().to_vec(),
    };

    let mut accts = Accounts::default();
    accts.put(sender, Account { balance: 1_000, nonce: 0 });

    let ok = admit_signed_tx(chain_id, &accts, &tx).expect("should admit");
    assert_eq!(ok.sender, sender);
    assert_eq!(ok.core.nonce, 1);
}