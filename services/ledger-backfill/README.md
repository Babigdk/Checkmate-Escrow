# Ledger Backfill Service

Backfills historical Soroban contract events from a configured start ledger into a local SQLite database. The database stores raw event payloads and checkpoint metadata so runs can resume safely without duplicating events.

## Usage

```bash
cargo run -p ledger-backfill -- \
  --contract-id <contract-id> \
  --start-ledger 2666666 \
  --rpc-url https://soroban-testnet.stellar.org \
  --db-path ./ledger_backfill.sqlite
```

The job uses the Soroban RPC `getEvents` endpoint, filters by contract ID, inserts each event as an idempotent record keyed by the RPC event ID, and updates the persisted checkpoint with the last cursor and processed ledger.
