use eezo_ledger::{
    Accounts, Supply, Address, Account,
    TxCore, SignedTx, tx_domain_bytes,
    BlockValidationError, BlockHeader, MintSource,
    validate_block, apply_block,
};
use pqcrypto_mldsa::mldsa44::{keypair, detached_sign};
use pqcrypto_traits::sign::{PublicKey as _, DetachedSignature as _};

fn mk_signed_tx(chain_id: [u8;20], to: Address, amount: u128, fee: u128, nonce: u64) -> SignedTx {
    let (pk, sk) = keypair();
    let core = TxCore { to, amount, fee, nonce };
    let msg = tx_domain_bytes(chain_id, &core);
    let sig = detached_sign(&msg, &sk);
    SignedTx { core, pubkey: pk.as_bytes().to_vec(), sig: sig.as_bytes().to_vec() }
}

#[test]
fn block_validate_and_apply_happy_path() {
    let chain_id = [0x11; 20];
    let mut accounts = Accounts::default();
    let mut supply = Supply::default();

    let to1 = Address::from_bytes([0x01; 20]);
    let to2 = Address::from_bytes([0x02; 20]);

    let tx1 = mk_signed_tx(chain_id, to1, 100, 5, 1);
    let sender1 = Address::from_bytes(tx1.pubkey[0..20].try_into().unwrap());
    accounts.put(sender1, Account { balance: 1_000_000, nonce: 0 });

    let tx2 = mk_signed_tx(chain_id, to2, 200, 7, 1);
    let sender2 = Address::from_bytes(tx2.pubkey[0..20].try_into().unwrap());
    accounts.put(sender2, Account { balance: 1_000_000, nonce: 0 });

    let hard_cap: u128 = 1_000_000_000_000;
    supply.apply_mint_checked(1_000_000, hard_cap, MintSource::Native).unwrap();

    let txs = vec![tx1, tx2];
    let fee_total: u128 = txs.iter().map(|t| t.core.fee).sum();
    let tx_count = txs.len() as u32;
    let tx_root = eezo_ledger::block::txs_root(&txs);

    let header = BlockHeader {
        height: 1,
        prev_hash: [0u8;32],
        tx_root,
        fee_total,
        tx_count,
        timestamp_ms: 12345,
    };
    let blk = eezo_ledger::block::Block { header, txs };

    validate_block(&accounts, &supply, chain_id, &blk).expect("valid block");
    apply_block(chain_id, &mut accounts, &mut supply, &blk).expect("applies");
}

#[test]
fn block_rejects_bad_sig() {
    let chain_id = [0x22; 20];
    let accounts = Accounts::default();
    let supply = Supply::default();
    let to = Address::from_bytes([0xAA; 20]);
    let mut tx = mk_signed_tx(chain_id, to, 50, 3, 1);
    tx.sig[0] ^= 0xFF;

    let txs = vec![tx];
    let header = BlockHeader {
        height: 1,
        prev_hash: [0u8;32],
        tx_root: eezo_ledger::block::txs_root(&txs),
        fee_total: 3,
        tx_count: 1,
        timestamp_ms: 1,
    };
    let blk = eezo_ledger::block::Block { header, txs };

    let err = validate_block(&accounts, &supply, chain_id, &blk).unwrap_err();
    assert!(matches!(err, BlockValidationError::BadSignature { .. }));
}

#[test]
fn block_rejects_header_mismatch() {
    let chain_id = [0x33; 20];
    let accounts = Accounts::default();
    let supply = Supply::default();
    let to = Address::from_bytes([7; 20]);
    let tx = mk_signed_tx(chain_id, to, 10, 1, 1);
    let txs = vec![tx];

    let header = BlockHeader {
        height: 5,
        prev_hash: [0u8;32],
        tx_root: [0u8;32],
        fee_total: 999,
        tx_count: 2,
        timestamp_ms: 42,
    };
    let blk = eezo_ledger::block::Block { header, txs };

    let err = validate_block(&accounts, &supply, chain_id, &blk).unwrap_err();
    match err {
        BlockValidationError::TxRootMismatch
        | BlockValidationError::FeeTotalMismatch { .. }
        | BlockValidationError::TxCountMismatch { .. } => {}
        _ => panic!("unexpected error: {err:?}"),
    }
}