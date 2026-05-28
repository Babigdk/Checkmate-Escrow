use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::{params, Connection, Error as SqlError};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RpcEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    pub ledger: u64,
    #[serde(rename = "ledgerClosedAt")]
    pub ledger_closed_at: String,
    #[serde(rename = "contractId")]
    pub contract_id: String,
    pub id: String,
    #[serde(rename = "operationIndex")]
    pub operation_index: u32,
    #[serde(rename = "transactionIndex")]
    pub transaction_index: u32,
    #[serde(rename = "txHash")]
    pub tx_hash: String,
    #[serde(rename = "inSuccessfulContractCall")]
    pub in_successful_contract_call: bool,
    pub topic: Vec<String>,
    pub value: String,
}

#[derive(Debug, Deserialize)]
pub struct RpcResponse {
    pub events: Vec<RpcEvent>,
    pub cursor: Option<String>,
    #[serde(default)]
    #[serde(rename = "latestLedger")]
    pub latest_ledger: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct RpcEnvelope {
    pub result: RpcResponse,
}

#[derive(Debug, Clone, Serialize)]
pub struct Checkpoint {
    pub contract_id: String,
    pub start_ledger: u64,
    pub last_processed_ledger: u64,
    pub current_cursor: Option<String>,
    pub total_events: u64,
    pub last_updated: String,
    pub latest_rpc_ledger: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct BackfillDatabase {
    path: PathBuf,
}

impl BackfillDatabase {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, SqlError> {
        let path = path.as_ref().to_path_buf();
        let db = Self { path };
        let conn = Connection::open(&db.path)?;
        db.init_schema(&conn)?;
        Ok(db)
    }

    fn init_schema(&self, conn: &Connection) -> Result<(), SqlError> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS contract_events (
                event_id TEXT PRIMARY KEY,
                contract_id TEXT NOT NULL,
                ledger INTEGER NOT NULL,
                ledger_closed_at TEXT NOT NULL,
                tx_hash TEXT NOT NULL,
                operation_index INTEGER NOT NULL,
                transaction_index INTEGER NOT NULL,
                in_successful_contract_call INTEGER NOT NULL,
                topic_json TEXT NOT NULL,
                value_json TEXT NOT NULL,
                raw_json TEXT NOT NULL,
                inserted_at TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_contract_events_contract_ledger ON contract_events(contract_id, ledger, event_id);
            CREATE TABLE IF NOT EXISTS backfill_checkpoint (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                contract_id TEXT NOT NULL,
                start_ledger INTEGER NOT NULL,
                last_processed_ledger INTEGER NOT NULL DEFAULT 0,
                current_cursor TEXT,
                total_events INTEGER NOT NULL DEFAULT 0,
                latest_rpc_ledger INTEGER,
                last_updated TEXT NOT NULL
            );
            INSERT OR IGNORE INTO backfill_checkpoint (id, contract_id, start_ledger, last_processed_ledger, current_cursor, total_events, latest_rpc_ledger, last_updated)
            VALUES (1, '', 0, 0, NULL, 0, NULL, '1970-01-01T00:00:00Z');",
        )?;

        Ok(())
    }

    pub fn reset(&self) -> Result<(), SqlError> {
        if self.path.exists() {
            std::fs::remove_file(&self.path)
                .map_err(|e| SqlError::InvalidPath(e.to_string().into()))?;
        }
        let conn = Connection::open(&self.path)?;
        self.init_schema(&conn)?;
        Ok(())
    }

    pub fn initialize_checkpoint(
        &self,
        contract_id: &str,
        start_ledger: u64,
        timestamp: &str,
    ) -> Result<(), SqlError> {
        let conn = Connection::open(&self.path)?;
        conn.execute(
            "UPDATE backfill_checkpoint SET contract_id = ?, start_ledger = ?, last_processed_ledger = ?, current_cursor = NULL, total_events = 0, latest_rpc_ledger = NULL, last_updated = ? WHERE id = 1",
            params![contract_id, start_ledger as i64, 0i64, timestamp],
        )?;
        Ok(())
    }

    pub fn load_checkpoint(&self) -> Result<Option<Checkpoint>, SqlError> {
        let conn = Connection::open(&self.path)?;
        let mut stmt = conn.prepare(
            "SELECT contract_id, start_ledger, last_processed_ledger, current_cursor, total_events, latest_rpc_ledger, last_updated FROM backfill_checkpoint WHERE id = 1",
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(Checkpoint {
                contract_id: row.get(0)?,
                start_ledger: row.get::<_, i64>(1)? as u64,
                last_processed_ledger: row.get::<_, i64>(2)? as u64,
                current_cursor: row.get(3)?,
                total_events: row.get::<_, i64>(4)? as u64,
                latest_rpc_ledger: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                last_updated: row.get(6)?,
            })
        })?;

        for row in rows {
            return Ok(Some(row?));
        }
        Ok(None)
    }

    pub fn ingest_events(
        &self,
        events: &[RpcEvent],
        checkpoint_timestamp: &str,
    ) -> Result<u64, SqlError> {
        let mut conn = Connection::open(&self.path)?;
        let tx = conn.transaction()?;

        let mut inserted = 0u64;
        for event in events {
            let topic_json = serde_json::to_string(&event.topic).map_err(|e| {
                SqlError::InvalidParameterName(format!("topic_json serialization failed: {e}"))
            })?;
            let raw_json = serde_json::to_string(event).map_err(|e| {
                SqlError::InvalidParameterName(format!("raw_json serialization failed: {e}"))
            })?;

            let rows = tx.execute(
                "INSERT OR IGNORE INTO contract_events (
                    event_id,
                    contract_id,
                    ledger,
                    ledger_closed_at,
                    tx_hash,
                    operation_index,
                    transaction_index,
                    in_successful_contract_call,
                    topic_json,
                    value_json,
                    raw_json,
                    inserted_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params![
                    event.id,
                    event.contract_id,
                    event.ledger as i64,
                    event.ledger_closed_at,
                    event.tx_hash,
                    event.operation_index as i64,
                    event.transaction_index as i64,
                    if event.in_successful_contract_call {
                        1
                    } else {
                        0
                    },
                    topic_json,
                    event.value,
                    raw_json,
                    checkpoint_timestamp,
                ],
            )?;
            if rows == 1 {
                inserted += 1;
            }
        }

        let max_ledger = events.iter().map(|event| event.ledger).max().unwrap_or(0);

        tx.execute(
            "UPDATE backfill_checkpoint SET last_processed_ledger = max(last_processed_ledger, ?), total_events = total_events + ?, latest_rpc_ledger = ?, last_updated = ? WHERE id = 1",
            params![max_ledger as i64, inserted as i64, max_ledger as i64, checkpoint_timestamp],
        )?;

        tx.commit()?;
        Ok(inserted)
    }

    pub fn update_cursor(
        &self,
        cursor: Option<&str>,
        latest_rpc_ledger: Option<u64>,
        timestamp: &str,
    ) -> Result<(), SqlError> {
        let conn = Connection::open(&self.path)?;
        conn.execute(
            "UPDATE backfill_checkpoint SET current_cursor = ?, latest_rpc_ledger = ?, last_updated = ? WHERE id = 1",
            params![cursor, latest_rpc_ledger.map(|v| v as i64), timestamp],
        )?;
        Ok(())
    }

    pub fn set_contract_metadata(
        &self,
        contract_id: &str,
        start_ledger: u64,
        timestamp: &str,
    ) -> Result<(), SqlError> {
        let conn = Connection::open(&self.path)?;
        conn.execute(
            "UPDATE backfill_checkpoint SET contract_id = ?, start_ledger = ?, last_updated = ? WHERE id = 1",
            params![contract_id, start_ledger as i64, timestamp],
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct EventSummary {
    pub event_id: String,
    pub contract_id: String,
    pub ledger: u64,
    pub tx_hash: String,
}

impl BackfillDatabase {
    pub fn list_recent_events(&self, limit: usize) -> Result<Vec<EventSummary>, SqlError> {
        let conn = Connection::open(&self.path)?;
        let mut stmt = conn.prepare(
            "SELECT event_id, contract_id, ledger, tx_hash FROM contract_events ORDER BY ledger DESC, event_id DESC LIMIT ?",
        )?;
        let rows = stmt.query_map([limit as i64], |row| {
            Ok(EventSummary {
                event_id: row.get(0)?,
                contract_id: row.get(1)?,
                ledger: row.get::<_, i64>(2)? as u64,
                tx_hash: row.get(3)?,
            })
        })?;

        rows.collect::<Result<Vec<_>, _>>()
    }
}

#[derive(Debug, Clone)]
pub struct DecodedEvent {
    pub event_id: String,
    pub event_type: String,
    pub topics: Vec<String>,
    pub value: String,
}

impl RpcEvent {
    pub fn decode_topics(&self) -> Vec<String> {
        self.topic
            .iter()
            .map(|encoded| {
                STANDARD
                    .decode(encoded)
                    .map(|bytes| String::from_utf8_lossy(&bytes).to_string())
                    .unwrap_or_else(|_| encoded.clone())
            })
            .collect()
    }

    pub fn decode_value(&self) -> String {
        STANDARD
            .decode(&self.value)
            .map(|bytes| String::from_utf8_lossy(&bytes).to_string())
            .unwrap_or_else(|_| self.value.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn sample_event() -> RpcEvent {
        RpcEvent {
            event_type: "contract".to_string(),
            ledger: 42,
            ledger_closed_at: "2026-05-28T00:00:00Z".to_string(),
            contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .to_string(),
            id: "0012345678-0000000000".to_string(),
            operation_index: 0,
            transaction_index: 0,
            tx_hash: "deadbeef".to_string(),
            in_successful_contract_call: true,
            topic: vec!["AA==".to_string()],
            value: "AA==".to_string(),
        }
    }

    #[test]
    fn rpc_envelope_decodes_into_payload() {
        let payload = r#"
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "events": [],
                "cursor": null,
                "latestLedger": 42
            }
        }
        "#;

        let envelope: RpcEnvelope = serde_json::from_str(payload).expect("decode RpcEnvelope");
        assert_eq!(envelope.result.latest_ledger, Some(42));
        assert!(envelope.result.events.is_empty());
    }

    #[test]
    fn duplicate_events_are_ignored() {
        let temp = TempDir::new().expect("temp dir");
        let db_path = temp.path().join("backfill.sqlite");
        let db = BackfillDatabase::open(&db_path).expect("db open");

        let event = sample_event();
        let inserted = db
            .ingest_events(&[event.clone()], "2026-05-28T00:00:00Z")
            .expect("insert");
        assert_eq!(inserted, 1);

        let duplicate = db
            .ingest_events(&[event], "2026-05-28T00:00:01Z")
            .expect("duplicate insert");
        assert_eq!(duplicate, 0);

        let checkpoint = db
            .load_checkpoint()
            .expect("checkpoint")
            .expect("checkpoint row");
        assert_eq!(checkpoint.total_events, 1);
        assert_eq!(checkpoint.last_processed_ledger, 42);
    }
}
