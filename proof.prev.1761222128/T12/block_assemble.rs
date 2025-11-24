use eezo_ledger::{Address, TxCore, SignedTx, tx_types::tx_domain_bytes, block::{assemble_block, tx_size_bytes, HEADER_BUDGET_BYTES, encoded_len_ssz}};
#[cfg(feature = "pq44-runtime")]
use pqcrypto_mldsa::mldsa44::{keypair, detached_sign};
#[cfg(feature = "pq44-runtime")]
use pqcrypto_traits::sign::{PublicKey as _, DetachedSignature as _};

#[cfg(feature = "pq44-runtime")]
fn sign_tx(chain_id: [u8;20], core: TxCore) -> SignedTx {
    let (pk, sk) = keypair();
    let msg = tx_domain_bytes(chain_id, &core);
    let sig = detached_sign(&msg, &sk);
    SignedTx { core, pubkey: pk.as_bytes().to_vec(), sig: sig.as_bytes().to_vec() }
}

#[test]
#[cfg(feature = "pq44-runtime")]
fn block_assembly_deterministic_and_fee_ordered() {
    let chain_id = [0x11u8; 20];
    let prev = [0x33u8; 32];

    let t1 = sign_tx(chain_id, TxCore { to: Address::from_bytes([1;20]), amount: 10, fee: 1000, nonce: 0 });
    let t2 = sign_tx(chain_id, TxCore { to: Address::from_bytes([2;20]), amount: 10, fee: 500,  nonce: 0 });
    let t3 = sign_tx(chain_id, TxCore { to: Address::from_bytes([3;20]), amount: 10, fee: 1500, nonce: 0 });

    let cands = vec![t1, t2, t3];
    let blk1 = assemble_block(chain_id, prev, 42, 1_000_000, cands.clone(), 123456).unwrap();
    let blk2 = assemble_block(chain_id, prev, 42, 1_000_000, cands,         123456).unwrap();

    assert_eq!(blk1.header.tx_root, blk2.header.tx_root);
    assert_eq!(blk1.txs.len(), 3);
    assert!(blk1.txs[0].core.fee >= blk1.txs[1].core.fee);
    assert!(blk1.txs[1].core.fee >= blk1.txs[2].core.fee);
}

#[test]
#[cfg(feature = "pq44-runtime")]
fn block_respects_byte_budget() {
    let chain_id = [0x22u8; 20];
    let prev = [0x44u8; 32];
    let base = TxCore { to: Address::from_bytes([9;20]), amount: 1, fee: 1000, nonce: 0 };

    let mut cands = Vec::new();
    for n in 0..10u64 {
        let mut c = base.clone();
        c.nonce = n;
        cands.push(sign_tx(chain_id, c));
    }

    let example_sz = tx_size_bytes(&cands[0]);
    let budget = HEADER_BUDGET_BYTES + 5 * example_sz;
    let blk = assemble_block(chain_id, prev, 7, budget, cands, 999).unwrap();
    assert_eq!(blk.txs.len(), 5);
    assert_eq!(blk.header.tx_count as usize, blk.txs.len());
    assert!(encoded_len_ssz(&blk) <= budget, "block must respect byte limit");
}