//! executor/stm.rs — T54.1.3 Phase-A
//! Safe baseline executor: serial apply with metrics.
//! Next patch will upgrade this to MVCC workers (true Block-STM).

use std::time::Instant;

use crate::{
    executor::{ExecInput, ExecOutcome},
    metrics::{
        EEZO_EXEC_STM_ABORTS_TOTAL,
        EEZO_EXEC_STM_APPLY_BLOCK_MS,
        EEZO_EXEC_STM_COMMIT_MS,
    },
};

use eezo_ledger::{
    Accounts, Supply, Address,
    tx::{validate_tx_stateful, apply_tx},
    sender_from_pubkey_first20,
};

/// Synchronous STM executor - can be called from any context.
/// Uses std::sync::Mutex for state access (no async needed).
pub fn apply_block_stm(_threads: usize, input: ExecInput) -> ExecOutcome {
    let start = Instant::now();

    // Context (accounts/supply) is mandatory.
    let ctx = input.ctx;

    // Lock state synchronously
    let mut accounts_guard = match ctx.accounts.lock() {
        Ok(g) => g,
        Err(e) => {
            EEZO_EXEC_STM_ABORTS_TOTAL.inc();
            return ExecOutcome::new(
                Err(format!("Failed to lock accounts: {e}")),
                start.elapsed(),
                0,
            );
        }
    };
    let mut supply_guard = match ctx.supply.lock() {
        Ok(g) => g,
        Err(e) => {
            EEZO_EXEC_STM_ABORTS_TOTAL.inc();
            return ExecOutcome::new(
                Err(format!("Failed to lock supply: {e}")),
                start.elapsed(),
                0,
            );
        }
    };

    let accounts: &mut Accounts = &mut *accounts_guard;
    let supply:   &mut Supply   = &mut *supply_guard;

    let mut applied_count = 0usize;

    // Serial apply preserves correctness and determinism today.
    for tx in &input.txs {
        // derive sender from tx.pubkey (first 20 bytes)
        // For dev mode with empty pubkeys, use a default sender address
        let sender: Address = sender_from_pubkey_first20(tx)
            .unwrap_or_else(|| {
                // Dev mode: use zero address as sender (unsigned tx)
                Address([0u8; 20])
            });

        // For dev mode, skip validation if sender is zero address (unsigned tx)
        if sender != Address([0u8; 20]) {
            // stateful validation uses (&Accounts, sender, &TxCore)
            if let Err(e) = validate_tx_stateful(accounts, sender, &tx.core) {
                log::warn!("STM: skipping tx with validation error: {:?}", e);
                continue; // Skip invalid txs instead of aborting block
            }
        }
        
        // apply uses (&mut Accounts, &mut Supply, sender, &TxCore)
        if let Err(e) = apply_tx(accounts, supply, sender, &tx.core) {
            log::warn!("STM: skipping tx with apply error: {:?}", e);
            continue; // Skip failed txs instead of aborting block
        }
        
        applied_count += 1;
    }

    let elapsed = start.elapsed();
    EEZO_EXEC_STM_APPLY_BLOCK_MS.observe(elapsed.as_secs_f64() * 1000.0);
    // No distinct commit phase yet; keep metric continuity for dashboards.
    EEZO_EXEC_STM_COMMIT_MS.observe(0.0);

    log::info!(
        "STM: applied {}/{} txs in {:?}",
        applied_count,
        input.txs.len(),
        elapsed
    );

    // we only mutate state here; block assembly happens in the shim
    ExecOutcome::new(Ok(()), elapsed, applied_count)
}

/// Async version for compatibility (just calls sync version)
pub async fn apply_block_stm_async(input: ExecInput) -> ExecOutcome {
    apply_block_stm(0, input)
}