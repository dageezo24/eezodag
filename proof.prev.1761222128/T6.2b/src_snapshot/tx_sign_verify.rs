#[cfg(feature = "pq44-runtime")]
#[test]
fn tx_sign_and_verify_roundtrip() {
    use eezo_ledger::{Address, TxCore, SignedTx, verify_signed_tx, tx_domain_bytes};
    use pqcrypto_mldsa::mldsa44::{keypair, detached_sign};
    use pqcrypto_traits::sign::{PublicKey as _, SecretKey as _, DetachedSignature as _};

    let chain_id = [9u8; 20];
    let core = TxCore { to: Address::from_bytes([0x11; 20]), amount: 12345, fee: 100, nonce: 7 };

    let (pk, sk) = keypair();
    let msg = tx_domain_bytes(chain_id, &core);
    let sig = detached_sign(&msg, &sk);

    let mut tx = SignedTx { core, pubkey: pk.as_bytes().to_vec(), sig: sig.as_bytes().to_vec() };
    assert!(verify_signed_tx(chain_id, &tx));

    // Corrupt one byte; should fail
    tx.sig[0] ^= 1;
    assert!(!verify_signed_tx(chain_id, &tx));
}
