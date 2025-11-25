#!/usr/bin/env bash
set -euo pipefail

# Tunables
COUNT="${1:-5000}"
PARALLEL="${PARALLEL:-32}"

NODE="${NODE:-http://127.0.0.1:8080}"
FROM="${FROM_ADDR:-0x0000000000000000000000000000000000000000}"
TO="${TO_ADDR:-0xcafebabecafebabecafebabecafebabecafebabe}"
FAUCET_AMT="${FAUCET_AMT:-100000000}"

echo "[spam] NODE=$NODE FROM=$FROM TO=$TO COUNT=$COUNT PARALLEL=$PARALLEL"

# 1) Fund the sender
curl -s -X POST "$NODE/faucet" \
  -H "Content-Type: application/json" \
  -d "{\"to\":\"$FROM\",\"amount\":\"$FAUCET_AMT\"}" > /dev/null

# 2) Try to get starting nonce (best-effort). If endpoint missing/null, start at 0.
START_NONCE="$(curl -s "$NODE/account/$FROM" 2>/dev/null | jq -r '.nonce' 2>/dev/null || echo 0)"
if [ -z "$START_NONCE" ] || [ "$START_NONCE" = "null" ]; then START_NONCE=0; fi
echo "[spam] starting nonce = $START_NONCE"

# 3) Fire txs (flat JSON body) concurrently
export NODE TO START_NONCE
seq 0 $((COUNT-1)) | xargs -I{} -P "$PARALLEL" sh -c '
  N=$((START_NONCE + {}))
  curl -s -X POST "$NODE/tx" \
    -H "Content-Type: application/json" \
    -d "{\"to\":\"'"$TO"'\",\"amount\":1,\"nonce\":$N,\"fee\":0}" > /dev/null
'

echo "[spam] submitted $COUNT tx"
