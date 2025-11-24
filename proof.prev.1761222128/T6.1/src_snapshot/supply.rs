#[derive(Clone, Debug, Default)]
pub struct Supply {
    /// Sum of all native issuance (e.g., block rewards or manual ops) – NOT including bridge mints
    pub native_mint_total: u128,
    /// Sum of all mints that came from external chains via the bridge (burn on source → mint on EEZO)
    pub bridge_mint_total: u128,
    /// Total burns on EEZO (both user burns and any redemption flows)
    pub burn_total: u128,
}

impl Supply {
    #[inline]
    pub fn circulating(&self) -> u128 {
        self.native_mint_total
            .saturating_add(self.bridge_mint_total)
            .saturating_sub(self.burn_total)
    }

    #[inline]
    pub fn can_mint(&self, amount: u128, hard_cap: u128) -> bool {
        self.circulating().saturating_add(amount) <= hard_cap
    }

    /// Enforce cap before adding a mint (returns Err if it would exceed cap).
    pub fn apply_mint_checked(
        &mut self,
        amount: u128,
        hard_cap: u128,
        source: MintSource,
    ) -> Result<(), SupplyError> {
        if !self.can_mint(amount, hard_cap) {
            return Err(SupplyError::CapExceeded);
        }
        match source {
            MintSource::Native => self.native_mint_total = self.native_mint_total.saturating_add(amount),
            MintSource::Bridge => self.bridge_mint_total = self.bridge_mint_total.saturating_add(amount),
        }
        Ok(())
    }

    /// Burn always decreases circulating supply (no cap check needed).
    pub fn apply_burn(&mut self, amount: u128) {
        self.burn_total = self.burn_total.saturating_add(amount);
    }
}

#[derive(Clone, Copy, Debug)]
pub enum MintSource { Native, Bridge }

#[derive(thiserror::Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupplyError {
    #[error("mint would exceed hard cap")]
    CapExceeded,
}
