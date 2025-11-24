#![cfg(feature = "pq44-runtime")]
use proptest::prelude::*;
use eezo_ledger::{SingleNode, SingleNodeCfg};
use pqcrypto_mldsa::mldsa44::keypair;

prop_compose! {
    fn block_budget()(k in 4_096usize..131_072usize) -> usize { k }
}

fn fresh_node(budget: usize) -> SingleNode {
    let (pk, sk) = keypair();
    SingleNode::new(SingleNodeCfg {
        chain_id: [0xE0;20], block_byte_budget: budget, header_cache_cap: 1024
    }, sk, pk)
}

proptest! {
    #[test]
    fn tx_root_deterministic(budget in block_budget()) {
        let mut n1 = fresh_node(budget);
        let mut n2 = fresh_node(budget);

        // TODO: enqueue the same tx multiset in both nodes (different insertion order)
        // n1.mempool.enqueue_tx(...); n2.mempool.enqueue_tx(...);

        let (b1, _) = n1.run_one_slot(false).unwrap();
        let (b2, _) = n2.run_one_slot(false).unwrap();

        prop_assert_eq!(b1.header.tx_root, b2.header.tx_root);
    }
}
