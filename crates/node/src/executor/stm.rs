//! executor/stm.rs — T54.1.3 Phase-A
//! Safe baseline executor: serial apply with metrics.
//! Next patch will upgrade this to MVCC workers (true Block-STM).

use std::time::{Duration, Instant};

use crate::{
    executor::{ExecInput, ExecOutcome},
    metrics::{
        EEZO_EXEC_STM_RETRIES_TOTAL,
        EEZO_EXEC_STM_CONFLICTS_TOTAL,
        EEZO_EXEC_STM_ABORTS_TOTAL,
        EEZO_EXEC_STM_APPLY_BLOCK_MS,
        EEZO_EXEC_STM_COMMIT_MS,
    },
};

use eezo_ledger::{
    Accounts, Supply, SignedTx, Address,
    tx::{validate_tx_stateful, apply_tx},
    sender_from_pubkey_first20,
};

/// Synchronous façade expected by callers. We run an async inner with block_on
/// so we can await the async mutexes on Accounts/Supply.
pub fn apply_block_stm(_threads: usize, input: ExecInput) -> ExecOutcome {
    let handle = tokio::runtime::Handle::current();
    handle.block_on(apply_block_stm_baseline_async(input))
}

/// Baseline deterministic executor (serial loop).
/// Returns ExecOutcome with timing + count; errors bubble as strings.
async fn apply_block_stm_baseline_async(input: ExecInput) -> ExecOutcome {
    let start = Instant::now();

    // Context (accounts/supply) is mandatory.
    let ctx = input.ctx;

    // Baseline: lock once; MVCC patch will replace with versioned snapshots.
    let mut accounts_guard = ctx.accounts.lock().await;
    let mut supply_guard   = ctx.supply.lock().await;

    let accounts: &mut Accounts = &mut *accounts_guard;
    let supply:   &mut Supply   = &mut *supply_guard;

    // Serial apply preserves correctness and determinism today.
    for tx in &input.txs {
        // derive sender from tx.pubkey (first 20 bytes)
        let sender: Address = match sender_from_pubkey_first20(tx) {
            Some(a) => a,
            None => {
                EEZO_EXEC_STM_ABORTS_TOTAL.inc();
                return ExecOutcome::new(
                    Err("sender_from_pubkey_first20: pubkey too short".to_string()),
                    start.elapsed(),
                    0,
                );
            }
        };

        // stateful validation uses (&Accounts, sender, &TxCore)
        if let Err(e) = validate_tx_stateful(accounts, sender, &tx.core) {
            EEZO_EXEC_STM_ABORTS_TOTAL.inc();
            return ExecOutcome::new(
                Err(format!("validate_tx_stateful: {e:?}")),
                start.elapsed(),
                0,
            );
        }
        // apply uses (&mut Accounts, &mut Supply, sender, &TxCore)
        if let Err(e) = apply_tx(accounts, supply, sender, &tx.core) {
            EEZO_EXEC_STM_ABORTS_TOTAL.inc();
            return ExecOutcome::new(
                Err(format!("apply_tx: {e:?}")),
                start.elapsed(),
                0,
            );
        }
    }

    let elapsed = start.elapsed();
    EEZO_EXEC_STM_APPLY_BLOCK_MS.observe(elapsed.as_secs_f64() * 1000.0);
    // No distinct commit phase yet; keep metric continuity for dashboards.
    EEZO_EXEC_STM_COMMIT_MS.observe(0.0);

    // we only mutate state here; block assembly happens in the shim
    ExecOutcome::new(Ok(()), elapsed, input.txs.len())
}