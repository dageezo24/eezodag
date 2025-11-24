#![cfg(feature = "pq44-runtime")]

use eezo_ledger::{
    SingleNode, SingleNodeCfg,
    block::{HEADER_BUDGET_BYTES, tx_size_bytes, encoded_len_ssz},
};
use pqcrypto_mldsa::mldsa44::keypair;
mod support;
use support::tx_build as tb;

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

// Helper to fund sender using the real API
fn fund_sender(node: &mut SingleNode, who: eezo_ledger::Address, amount: u128) {
    // Use the Supply API that exists in the crate
    node.supply
        .mint_native(&mut node.accounts, who, amount)
        .expect("mint");
}

#[test]
fn fee_ordering_is_deterministic() {
    let temp_builders = tb::new_many([0xE0; 20], 1);
    let temp_builder = &temp_builders[0];
    let sample = temp_builder.build(tb::addr(0xAB), 1, 1, 0);
    let small_sz = tx_size_bytes(&sample);
    let budget = HEADER_BUDGET_BYTES + 10 * small_sz;
    let mut node = fresh_node_with_budget(budget);
    let builders = tb::new_many([0xE0; 20], 4);
    let to = tb::addr(0xAB);

    // Pre-fund each independent sender
    for b in &builders {
        fund_sender(&mut node, b.sender(), 1_000_000_000_000);
    }

    // Enqueue transactions with fees [90, 50, 50, 10], nonce=1 for each sender
    let txs = vec![
        builders[0].build(to, 1, 90, 1),
        builders[1].build(to, 1, 50, 1),
        builders[2].build(to, 1, 50, 1),
        builders[3].build(to, 1, 10, 1),
    ];

    for tx in txs {
        node.mempool.enqueue_tx(tx);
    }

    let (blk, _sum) = node.run_one_slot(false).expect("slot runs");
    let fees: Vec<u128> = blk.txs.iter().map(|t| t.core.fee).collect();
    assert_eq!(fees, vec![90, 50, 50, 10], "fee-desc, stable tie-break preserved");
}

#[test]
fn byte_budget_enforced() {
    let temp_builders = tb::new_many([0xE0; 20], 1);
    let temp_builder = &temp_builders[0];
    let small = temp_builder.build(tb::addr(0xCD), 100, 1, 0);
    let small_sz = tx_size_bytes(&small);
    let budget = HEADER_BUDGET_BYTES + 2 * small_sz;
    let mut node = fresh_node_with_budget(budget);
    let builders = tb::new_many([0xE0; 20], 4);
    let to = tb::addr(0xCD);

    // Pre-fund each independent sender
    for b in &builders {
        fund_sender(&mut node, b.sender(), 1_000_000_000_000);
    }

    // Enqueue 4 transactions with decreasing fees, nonce=1 for each sender
    let txs = vec![
        builders[0].build(to, 1, 100, 1),
        builders[1].build(to, 1, 90, 1),
        builders[2].build(to, 1, 80, 1),
        builders[3].build(to, 1, 70, 1),
    ];

    for tx in txs {
        node.mempool.enqueue_tx(tx);
    }

    let (blk, _sum) = node.run_one_slot(false).expect("slot runs");
    assert_eq!(blk.header.tx_count, 2, "only two txs fit under the byte budget");
    assert!(encoded_len_ssz(&blk) <= budget, "block must respect byte limit");
}