#![cfg(feature = "pq44-runtime")]
use proptest::prelude::*;
use eezo_ledger::{SingleNode, SingleNodeCfg};
use pqcrypto_mldsa::mldsa44::keypair;

prop_compose! {
    fn slot_runs()(k in 1usize..5usize) -> usize { k }
}

fn node() -> SingleNode {
    let (pk, sk) = keypair();
    SingleNode::new(SingleNodeCfg {
        chain_id: [0xE0;20], block_byte_budget: 64*1024, header_cache_cap: 1024
    }, sk, pk)
}

proptest! {
    #[test]
    fn nonces_monotonic_across_applies(runs in slot_runs()) {
        let mut n = node();

        // TODO: enqueue several txs from same sender with nonces [0..k] and fees mixed
        // After run_one_slot, inspect Accounts to ensure nonce advanced = included tx count

        for _ in 0..runs {
            let _ = n.run_one_slot(false).unwrap();
        }

        // TODO: prop_assert!(n.accounts.get_nonce(sender) == expected_nonce);
    }
}
