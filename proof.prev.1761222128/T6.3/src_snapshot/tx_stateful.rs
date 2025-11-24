use eezo_ledger::{
    Accounts, Account, Address, Supply,
    TxCore, validate_tx_stateful, apply_tx, TxStateError,
};

#[test]
fn apply_updates_balances_and_nonce_and_burns_fee() {
    let sender = Address::from_bytes([1u8; 20]);
    let recv   = Address::from_bytes([2u8; 20]);

    let mut accts = Accounts::default();
    accts.put(sender, Account { balance: 1_000, nonce: 0 });

    let core = TxCore { to: recv, amount: 400, fee: 10, nonce: 1 };
    let mut supply = Supply::default();

    // stateful check passes
    validate_tx_stateful(&accts, sender, &core).unwrap();

    // apply
    apply_tx(&mut accts, &mut supply, sender, &core).unwrap();

    let s = accts.get(&sender);
    let r = accts.get(&recv);
    assert_eq!(s.balance, 1_000 - 410);
    assert_eq!(s.nonce,   1);
    assert_eq!(r.balance, 400);

    // fee was burned; with 0 initial supply, circulating stays 0 due to saturating_sub
    assert_eq!(supply.circulating(), 0);
}

#[test]
fn rejects_insufficient_funds() {
    let sender = Address::from_bytes([3u8; 20]);
    let recv   = Address::from_bytes([4u8; 20]);

    let mut accts = Accounts::default();
    accts.put(sender, Account { balance: 100, nonce: 0 });

    let core = TxCore { to: recv, amount: 95, fee: 10, nonce: 1 }; // need 105 > 100
    let err = validate_tx_stateful(&accts, sender, &core).unwrap_err();
    assert!(matches!(err, TxStateError::InsufficientFunds { .. }));
}

#[test]
fn rejects_bad_nonce() {
    let sender = Address::from_bytes([5u8; 20]);
    let recv   = Address::from_bytes([6u8; 20]);

    let mut accts = Accounts::default();
    accts.put(sender, Account { balance: 1_000, nonce: 1 }); // expected next is 2

    let core = TxCore { to: recv, amount: 1, fee: 1, nonce: 1 };
    let err = validate_tx_stateful(&accts, sender, &core).unwrap_err();
    assert!(matches!(err, TxStateError::BadNonce { expected: 2, got: 1 }));
}
