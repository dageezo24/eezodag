use eezo_ledger::{Address, TxCore, validate_tx_shape, TxStatelessError};

#[test]
fn tx_shape_ok() {
    let core = TxCore {
        to: Address::from_bytes([7u8; 20]),
        amount: 100,
        fee: 1000,
        nonce: 1,
    };
    assert!(validate_tx_shape(&core).is_ok());
}

#[test]
fn tx_shape_rejects_zero_amount() {
    let core = TxCore {
        to: Address::from_bytes([0xAB; 20]),
        amount: 0,
        fee: 10,
        nonce: 0,
    };
    let err = validate_tx_shape(&core).unwrap_err();
    assert_eq!(err, TxStatelessError::AmountZero);
}
