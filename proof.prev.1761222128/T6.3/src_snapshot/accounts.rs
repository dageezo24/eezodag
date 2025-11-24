use crate::address::Address;
use std::collections::HashMap;

#[derive(Clone, Debug, Default)]
pub struct Account {
    pub balance: u128,
    pub nonce:   u64,
}

/// Simple in-memory map (backed storage comes later)
#[derive(Clone, Debug, Default)]
pub struct Accounts {
    inner: HashMap<Address, Account>,
}

impl Accounts {
    #[inline]
    pub fn get(&self, addr: &Address) -> Account {
        self.inner.get(addr).cloned().unwrap_or_default()
    }
    #[inline]
    pub fn put(&mut self, addr: Address, acct: Account) {
        self.inner.insert(addr, acct);
    }
}
