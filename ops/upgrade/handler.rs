// Compiled against either version of regional-agent by drill.py.
use regional_agent::{apply, inspect};
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use serde_json::{json, Value};
use std::io::{self, BufRead};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().expect("database path");
    let read_only = args.next().is_some_and(|flag| flag == "--read-only");
    let (mut db, behavior) = if read_only {
        (
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?,
            TransactionBehavior::Deferred,
        )
    } else {
        (Connection::open(path)?, TransactionBehavior::Immediate)
    };
    for line in io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let tx = db.transaction_with_behavior(behavior)?;
        let result = if request.is_null() {
            inspect(&tx)
        } else {
            apply(&tx, &request)
        };
        match result {
            Ok(value) => {
                tx.commit()?;
                println!("{value}");
            }
            Err(error) => println!("{}", json!({"handler_error": error})),
        }
    }
    Ok(())
}
