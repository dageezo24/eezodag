use crate::address::Address;

#[derive(Clone, Debug, Default)]
pub struct Account {
    pub balance: u128,
    pub nonce:   u64,
}

/// Minimal in-memory view (real storage will come in T6.3)
#[derive(Default)]
pub struct Accounts;
impl Accounts {
    pub fn get(&self, _addr: &Address) -> Account { Account::default() }
}
