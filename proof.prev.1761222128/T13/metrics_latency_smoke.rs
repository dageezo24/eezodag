#![cfg(feature = "pq44-runtime")]
#![cfg(feature = "metrics")]

use eezo_ledger::{SingleNode, SingleNodeCfg};
use pqcrypto_mldsa::mldsa44::keypair;
use prometheus::gather;

fn fresh_node() -> SingleNode {
    let (pk, sk) = keypair();
    SingleNode::new(
        SingleNodeCfg { chain_id: [0xE0;20], block_byte_budget: 64*1024, header_cache_cap: 1024 },
        sk, pk,
    )
}

#[test]
fn latency_histograms_observe_counts() {
    let mut node = fresh_node();
    // Run a couple of slots (empty mempool fine)
    let _ = node.run_one_slot(false);
    let _ = node.run_one_slot(false);

    // Pull metrics and assert histogram families exist and have samples
    let mf = gather();
    let mut seen = 0usize;
    for m in mf {
        let name = m.get_name();
        if name == "block_proposal_duration_ms" ||
           name == "validation_duration_ms" ||
           name == "state_apply_duration_ms" {
            // at least 1 observation (sum count > 0)
            assert!(m.get_metric().iter().any(|met| met.get_histogram().get_sample_count() > 0),
                    "histogram {name} has zero observations");
            seen += 1;
        }
    }
    assert_eq!(seen, 3, "expected 3 latency histograms");
}

#[cfg(feature = "metrics")]
#[test]
fn budget_counters_registered() {
    // Force registration of our Lazy counters:
    let _ = &*eezo_ledger::metrics::BLOCK_BYTES_USED;
    let _ = &*eezo_ledger::metrics::BLOCK_BYTES_WASTED;

    let names: Vec<String> = prometheus::gather()
        .iter()
        .map(|m| m.get_name().to_string())
        .collect();

    assert!(names.iter().any(|n| n == "block_bytes_used"), "missing block_bytes_used");
    assert!(names.iter().any(|n| n == "block_bytes_wasted"), "missing block_bytes_wasted");
}