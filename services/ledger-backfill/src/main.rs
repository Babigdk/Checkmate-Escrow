use clap::Parser;
use ledger_backfill::{BackfillDatabase, RpcEnvelope, RpcEvent};
use std::error::Error;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(author, version, about)]
struct Cli {
    #[arg(long, help = "Contract ID to scan")]
    contract_id: String,

    #[arg(long, help = "Starting ledger sequence to scan from")]
    start_ledger: Option<u64>,

    #[arg(
        long,
        default_value = "https://soroban-testnet.stellar.org",
        help = "Soroban RPC URL"
    )]
    rpc_url: String,

    #[arg(
        long,
        default_value = "100",
        help = "Maximum number of events to fetch per RPC page"
    )]
    batch_size: u32,

    #[arg(
        long,
        default_value = "ledger_backfill.sqlite",
        help = "SQLite database path for checkpoints and event storage"
    )]
    db_path: PathBuf,

    #[arg(long, help = "Reset the SQLite database and start from scratch")]
    reset: bool,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("backfill failed: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    let db = BackfillDatabase::open(&cli.db_path)?;

    if cli.reset {
        db.reset()?;
    }

    let now =
        time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339)?;
    let checkpoint = db.load_checkpoint()?;
    let checkpoint = match checkpoint {
        Some(existing) => existing,
        None => {
            let start_ledger = cli
                .start_ledger
                .ok_or("start ledger is required on first run")?;
            db.initialize_checkpoint(&cli.contract_id, start_ledger, &now)?;
            db.load_checkpoint()?.expect("checkpoint row")
        }
    };

    let start_ledger = cli.start_ledger.unwrap_or(checkpoint.start_ledger);
    if checkpoint.contract_id.is_empty() || checkpoint.contract_id != cli.contract_id {
        db.set_contract_metadata(&cli.contract_id, start_ledger, &now)?;
    }

    let client = reqwest::Client::new();
    let mut cursor = checkpoint.current_cursor.clone();

    let mut request_start_ledger = Some(start_ledger);
    let mut empty_rounds = 0usize;

    loop {
        let mut request_body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getEvents",
            "params": {
                "limit": cli.batch_size,
            }
        });

        if let Some(cursor) = cursor.as_ref() {
            request_body["params"]["cursor"] = serde_json::Value::String(cursor.clone());
        } else if let Some(start_ledger) = request_start_ledger {
            request_body["params"]["startLedger"] = serde_json::Value::from(start_ledger);
        }

        eprintln!("RPC request body: {request_body}");
        let response = client.post(&cli.rpc_url).json(&request_body).send().await?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await?;
            return Err(format!("RPC error {status}: {body}").into());
        }

        let body = response.text().await?;
        let envelope: Result<RpcEnvelope, _> = serde_json::from_str(&body);
        let envelope = match envelope {
            Ok(envelope) => envelope,
            Err(err) => {
                eprintln!("RPC parse error: {err}");
                eprintln!("RPC body: {body}");
                return Err(err.into());
            }
        };
        let payload = envelope.result;
        let filtered: Vec<RpcEvent> = payload
            .events
            .into_iter()
            .filter(|event| event.contract_id == cli.contract_id)
            .collect();

        db.ingest_events(&filtered, &now)?;

        let latest_rpc_ledger = payload.latest_ledger;
        if let Some(latest) = latest_rpc_ledger {
            db.update_cursor(cursor.as_deref(), Some(latest), &now)?;
        }

        let next_cursor = payload.cursor.clone();
        if next_cursor == cursor && filtered.is_empty() {
            empty_rounds += 1;
        } else {
            empty_rounds = 0;
        }

        if empty_rounds >= 2 {
            break;
        }

        cursor = next_cursor;
        db.update_cursor(cursor.as_deref(), latest_rpc_ledger, &now)?;
        request_start_ledger = None;

        if filtered.is_empty() && cursor.is_none() {
            break;
        }
    }

    let final_checkpoint = db.load_checkpoint()?.expect("checkpoint row");
    println!("Backfill completed for {}", cli.contract_id);
    println!(
        "Processed {} events, checkpoint ledger {}",
        final_checkpoint.total_events, final_checkpoint.last_processed_ledger
    );
    Ok(())
}
