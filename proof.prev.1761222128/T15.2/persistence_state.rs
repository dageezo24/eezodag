#![cfg(feature = "persistence")]

use eezo_ledger::{Persistence, StateSnapshot, Accounts, Supply};

#[test]
fn snapshot_and_recover_roundtrip() {
    let db_path = tempfile::tempdir().unwrap();
    let p = Persistence::open_default(db_path.path()).unwrap();

    let accs = Accounts::default();
    let supply = Supply::default();

    // fake state changes
    // accs.apply_tx(...);
    // supply.apply_tx(...);

    let snap = StateSnapshot {
        height: 5,
        accounts: accs.clone(),
        supply: supply.clone(),
        state_root: [0u8; 32],
    };

    p.put_state_snapshot(&snap).unwrap();
    let (a2, s2) = p.recover_state(5).unwrap();
    assert_eq!(a2, accs);
    assert_eq!(s2, supply);
}