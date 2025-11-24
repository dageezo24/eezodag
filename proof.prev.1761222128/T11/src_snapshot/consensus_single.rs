// crates/ledger/tests/consensus_single.rs

use eezo_ledger::{
    ConsensusError, HeaderErr,
    SingleNode, SingleNodeCfg,
    header_hash, // used to assert prev_hash remains consistent
};
use pqcrypto_mldsa::mldsa44::keypair;

fn fresh_node() -> SingleNode {
    let cfg = SingleNodeCfg {
        chain_id: [0xE0; 20],
        block_byte_budget: 1 << 20, // 1 MiB
        header_cache_cap: 1024,
    };
    let (pk, sk) = keypair();
    SingleNode::new(cfg, sk, pk)
}

#[test]
fn happy_path_empty_mempool_then_replay_rejected() {
    let mut node = fresh_node();

    // Slot 1: empty-mempool block is valid
    let (blk1, sum1) = node.run_one_slot(false).expect("slot1 ok");
    assert_eq!(blk1.header.height, 1);
    assert_eq!(sum1.txs, 0);
    assert!(sum1.timestamp_ms > 0);

    // After first apply, node.prev_hash should be header_hash(blk1.header)
    let h1 = node.height;
    let ph1 = node.prev_hash;
    assert_eq!(h1, 1);
    assert_eq!(ph1, header_hash(&blk1.header));

    // Replay: applying the same block again must trip header replay
    let err = node.validate_and_apply(&blk1).unwrap_err();
    match err {
        ConsensusError::Header(h) => assert_eq!(h, HeaderErr::Replay),
        other => panic!("expected HeaderErr::Replay, got: {:?}", other),
    }

    // Chain pointers unchanged after replay failure
    assert_eq!(node.height, h1);
    assert_eq!(node.prev_hash, ph1);
}

#[test]
fn rollback_on_error_preserves_pointers() {
    let mut node = fresh_node();

    // First slot applies fine
    let (blk1, _) = node.run_one_slot(false).expect("slot1 ok");
    assert_eq!(node.height, 1);
    let ph_after_1 = node.prev_hash;
    assert_eq!(ph_after_1, header_hash(&blk1.header));

    // Try to apply the same block again -> header replay error
    let err = node.validate_and_apply(&blk1).unwrap_err();
    matches!(err, ConsensusError::Header(_));

    // Pointers must remain unchanged (we don't compare Accounts/Supply structs)
    assert_eq!(node.height, 1);
    assert_eq!(node.prev_hash, ph_after_1);
}
