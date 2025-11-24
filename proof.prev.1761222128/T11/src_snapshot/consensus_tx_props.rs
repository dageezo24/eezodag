#![cfg(feature = "pq44-runtime")]

use eezo_ledger::{SingleNode, SingleNodeCfg};
use pqcrypto_mldsa::mldsa44::keypair;

fn fresh_node_with_budget(budget: usize) -> SingleNode {
    let (pk, sk) = keypair();
    SingleNode::new(
        SingleNodeCfg {
            chain_id: [0xE0; 20],
            block_byte_budget: budget,
            header_cache_cap: 1024,
        },
        sk,
        pk,
    )
}

#[test]
#[ignore] // un-ignore when SignedTx builder + mempool drain exist
fn fee_ordering_is_deterministic() {
    let _node = fresh_node_with_budget(64 * 1024);
    // TODO: enqueue txs with fees [90, 50, 50, 10] and stable tie-break
    // let (blk, _sum) = node.run_one_slot(false).unwrap();
    // assert_eq!(blk.header.tx_count, 4);
    // assert_eq!(fees_of(&blk), vec![90, 50, 50, 10]);
}

#[test]
#[ignore] // un-ignore when drain_for_block returns real candidates
fn byte_budget_enforced() {
    let _node = fresh_node_with_budget(2 * 1024);
    // TODO: enqueue 1 big (~3 KiB) + 3 small (~600B)
    // let (blk, _sum) = node.run_one_slot(false).unwrap();
    // assert_eq!(blk.header.tx_count, 2); // example expectation
}