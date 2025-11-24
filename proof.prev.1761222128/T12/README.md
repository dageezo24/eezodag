# Proof T12 – Byte Budget Fix

**Status:** All tests pass. Node endpoints healthy.

**Root cause:** Assembler/mempool assumed 100 bytes/tx; the correct budgeted size is 120.

**Fixes:**
- Unified sizing in assembler + mempool to the same canonical value.
- `block_assemble` and `consensus_tx_props` now reflect the real budget.
- `tx_shape` restored and green.

**How to reproduce:**
- `cargo test -p eezo-ledger --features "pq44-runtime,metrics"`
- (Optional) `cargo run -p eezo-node` → check `/health`, `/ready`, `/metrics`.

**Artifacts:**
- `test_output.txt` — full test log
- `node_endpoints.txt` — health/readiness/metrics snapshot
- `block.rs`, `mempool.rs`, `block_assemble.rs`, `consensus_tx_props.rs`, `tx_shape.rs`
- `git_commit.txt`, `git_status.txt`, `when.txt`
