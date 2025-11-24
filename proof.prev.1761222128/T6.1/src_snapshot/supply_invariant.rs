use eezo_ledger::{Supply, MintSource, SupplyError};

#[test]
fn cap_is_enforced_for_native_and_bridge() {
    let hard_cap: u128 = 1_000;
    let mut s = Supply::default();

    // Native mint within cap
    s.apply_mint_checked(400, hard_cap, MintSource::Native).unwrap();
    assert_eq!(s.circulating(), 400);

    // Bridge mint within remaining cap
    s.apply_mint_checked(500, hard_cap, MintSource::Bridge).unwrap();
    assert_eq!(s.circulating(), 900);

    // Burn frees capacity
    s.apply_burn(100);
    assert_eq!(s.circulating(), 800);

    // Now another 200 mint fits (→ 1000)
    s.apply_mint_checked(200, hard_cap, MintSource::Native).unwrap();
    assert_eq!(s.circulating(), 1000);

    // Any further mint should exceed cap
    let err = s.apply_mint_checked(1, hard_cap, MintSource::Bridge).unwrap_err();
    assert_eq!(err, SupplyError::CapExceeded);
}
