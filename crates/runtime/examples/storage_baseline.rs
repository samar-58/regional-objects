use regional_runtime::{Config, Registry, Runtime};
use rusqlite::Transaction;
use serde_json::{json, Value};
use std::{env, path::Path, time::Instant};

const OBJECTS: usize = 64;
const WARMUP: usize = 1024;
const SAMPLES: usize = 4096;

fn turn(tx: &Transaction<'_>, command: &Value) -> Result<Value, String> {
    let write = || -> rusqlite::Result<i64> {
        let event = command["event"].as_i64().expect("fixture event");
        if event == 0 {
            tx.execute_batch(
                "CREATE TABLE profile (object_id INTEGER NOT NULL PRIMARY KEY, policy_id INTEGER NOT NULL);
                 CREATE TABLE policy (id INTEGER NOT NULL PRIMARY KEY, step INTEGER NOT NULL);
                 INSERT INTO policy VALUES (0, 1), (1, 2), (2, 3), (3, 4);
                 CREATE TABLE steps (event_id INTEGER NOT NULL PRIMARY KEY, value INTEGER NOT NULL);
                 INSERT INTO steps VALUES (0, 0);",
            )?;
            let policy = command["policy"].as_i64().expect("fixture policy");
            tx.execute("INSERT INTO profile VALUES (0, ?)", [policy])?;
            return Ok(0);
        }
        let policy_id: i64 = tx.query_row(
            "SELECT policy_id FROM profile WHERE object_id = 0",
            [],
            |r| r.get(0),
        )?;
        let step: i64 = tx.query_row("SELECT step FROM policy WHERE id = ?", [policy_id], |r| {
            r.get(0)
        })?;
        let value: i64 = tx.query_row(
            "SELECT value FROM steps ORDER BY event_id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        let next = value + step;
        tx.execute("INSERT INTO steps VALUES (?, ?)", [event, next])?;
        Ok(next)
    };
    write()
        .map(|value| json!(value))
        .map_err(|error| error.to_string())
}

fn main() {
    let path = env::args_os()
        .nth(1)
        .expect("provide a private fixture path");
    assert!(!Path::new(&path).exists(), "fixture path already exists");
    let mut registry = Registry::empty();
    registry
        .register_fns("counter", turn, |_| Ok(Value::Null))
        .unwrap();
    let runtime = Runtime::open_worker(
        Path::new(&path),
        Config {
            registry,
            limits: Default::default(),
        },
    )
    .unwrap();
    let keys: Vec<_> = (0..OBJECTS)
        .map(|i| format!("counter/storage/{i}"))
        .collect();
    for (i, key) in keys.iter().enumerate() {
        let reply = runtime
            .send(key, "0", json!({"event": 0, "policy": i % 4}))
            .unwrap();
        assert_eq!(reply["reply"], 0);
    }
    let mut values = [0; OBJECTS];
    let mut samples = Vec::with_capacity(SAMPLES);
    let mut wall_start = Instant::now();
    for event in 1..=WARMUP + SAMPLES {
        let i = (event - 1) % OBJECTS;
        values[i] += i % 4 + 1;
        if event == WARMUP + 1 {
            wall_start = Instant::now();
        }
        let start = Instant::now();
        let (fresh, reply) = runtime
            .send_fresh(&keys[i], &event.to_string(), json!({"event": event}))
            .unwrap();
        if event > WARMUP {
            samples.push(start.elapsed());
        }
        assert!(fresh);
        assert_eq!(reply["reply"], values[i]);
    }
    let elapsed = wall_start.elapsed();
    let event = WARMUP + SAMPLES;
    let (fresh, reply) = runtime
        .send_fresh(
            &keys[OBJECTS - 1],
            &event.to_string(),
            json!({"event": event}),
        )
        .unwrap();
    assert!(!fresh);
    assert_eq!(reply["reply"], values[OBJECTS - 1]);
    samples.sort_unstable();
    let percentile_ms = |p: usize| samples[(SAMPLES * p).div_ceil(100) - 1].as_secs_f64() * 1000.0;
    println!(
        "{}",
        json!({
            "samples": samples.len(),
            "sqlite_version": rusqlite::version(),
            "p50_ms": percentile_ms(50),
            "p95_ms": percentile_ms(95),
            "p99_ms": percentile_ms(99),
            "commands_per_second": SAMPLES as f64 / elapsed.as_secs_f64()
        })
    );
}
