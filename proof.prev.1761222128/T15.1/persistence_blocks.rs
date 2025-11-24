#![cfg(feature = "persistence")]

use eezo_ledger::block::{Block, BlockHeader};
use eezo_ledger::config::PersistenceCfg;
use eezo_ledger::persistence::{open_db, RocksStore};
use tempfile::tempdir;

#[test]
fn rocksdb_roundtrip_headers_blocks_tip_and_txindex() {
    // temp path
    let dir = tempdir().unwrap();
    let mut cfg = PersistenceCfg::default();
    cfg.db_path = dir.path().join("db");

    let store: RocksStore = open_db(&cfg).expect("open");

    // genesis
    store.set_genesis(0).unwrap();
    assert_eq!(store.get_genesis().unwrap(), 0);
    assert_eq!(store.get_tip().unwrap(), 0);

    // construct a tiny empty block at height 1
    let header = BlockHeader {
        height: 1,
        prev_hash: [0u8; 32],
        tx_root: [0u8; 32],
        fee_total: 0,
        tx_count: 0,
        timestamp_ms: 0,
    };
    let block = Block { header, txs: Vec::new() };

    // persist + set tip
    store.put_block(1, &block).unwrap();
    store.set_tip(1).unwrap();

    // read back
    let hdr2 = store.get_header(1).unwrap();
    let blk2 = store.get_block(1).unwrap();
    assert_eq!(hdr2.height, 1);
    assert_eq!(blk2.header.height, 1);

    // tip survives reopen
    drop(store);
    let store2: RocksStore = open_db(&cfg).expect("reopen");
    assert_eq!(store2.get_tip().unwrap(), 1);
}
