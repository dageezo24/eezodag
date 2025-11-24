#![cfg(feature = "pq44-runtime")]
use proptest::prelude::*;
use eezo_ledger::{SingleNode, SingleNodeCfg};
use pqcrypto_mldsa::mldsa44::keypair;

prop_compose! {
    fn dummy_strategy()(x in 0..1) -> i32 { x }
}

fn node() -> SingleNode {
    let (pk, sk) = keypair();
    SingleNode::new(SingleNodeCfg {
        chain_id: [0xE0;20], block_byte_budget: 64*1024, header_cache_cap: 1024
    }, sk, pk)
}

proptest! {
    #[test]
    fn supply_conservation_holds(_dummy in dummy_strategy()) {
        let mut n = node();

        // Arrange: record initial circulating supply
        let circ_before = n.supply.circulating();

        // TODO: enqueue transfer-only txs (no mint/burn); run a slot
        let _ = n.run_one_slot(false).unwrap();

        // Assert: circulating supply unchanged
        prop_assert_eq!(circ_before, n.supply.circulating());
    }
}