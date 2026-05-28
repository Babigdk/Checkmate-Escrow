#!/usr/bin/env bash
set -euo pipefail

: "${CONTRACT_ID:?Set CONTRACT_ID to the deployed contract ID}"
: "${BACKFILL_START_LEDGER:?Set BACKFILL_START_LEDGER to the starting ledger}"

RPC_URL="${SOROBAN_RPC_URL:-https://soroban-testnet.stellar.org}"
DB_PATH="${BACKFILL_DB_PATH:-./ledger_backfill.sqlite}"

source "$HOME/.cargo/env"

cargo run --manifest-path services/ledger-backfill/Cargo.toml -- \
  --contract-id "$CONTRACT_ID" \
  --start-ledger "$BACKFILL_START_LEDGER" \
  --rpc-url "$RPC_URL" \
  --db-path "$DB_PATH"
