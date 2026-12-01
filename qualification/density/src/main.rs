//! Density drill driver.
//!
//! seed <db> [payload_bytes lanes]       reads batch end counts on stdin
//! recover <db> <count> [payload_bytes lanes]  fresh-process checks on stratified keys
//!
//! Without the optional arguments the drill sends payload-free requests from
//! one lane and checks 32 evenly spaced keys, as described in REPORT.md.
use regional_runtime::{Config, Runtime};
use serde_json::{json, Value};
use std::{
    env,
    io::{self, BufRead},
    path::Path,
    thread,
};

const DUE: i64 = 4_102_444_800;
const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn key(i: usize) -> String {
    format!("approval/density/{i:06}")
}

/// Deterministic per-key payload whose serialized JSON is exactly `bytes` long.
fn payload(i: usize, bytes: usize) -> Value {
    let mut x = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let head = json!({"kind": "density", "i": i, "pad": ""})
        .to_string()
        .len();
    let padding = bytes
        .checked_sub(head)
        .expect("payload too small for its JSON header");
    let pad: String = (0..padding)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            ALPHABET[(x & 63) as usize] as char
        })
        .collect();
    let v = json!({"kind": "density", "i": i, "pad": pad});
    assert_eq!(v.to_string().len(), bytes);
    v
}

fn command(i: usize, bytes: Option<usize>) -> Value {
    let mut c = json!({"type": "Request", "request_id": i.to_string(), "expires_at": DUE});
    if let Some(b) = bytes {
        c["payload"] = payload(i, b);
    }
    c
}

fn send(rt: &Runtime, i: usize, bytes: Option<usize>) {
    let k = key(i);
    let (fresh, receipt) = rt.send_fresh(&k, "request", command(i, bytes)).unwrap();
    assert!(fresh && receipt["status"] == "applied" && receipt["key"] == k);
}

/// 32 evenly spaced keys including both endpoints; with a payload, also the
/// first and last key of every lane residue and 32 pseudo-random keys.
fn samples(count: usize, stratified: Option<usize>) -> Vec<usize> {
    let mut out: Vec<usize> = (0..32).map(|n| n * (count - 1) / 31).collect();
    if let Some(lanes) = stratified {
        for lane in 0..lanes.min(count) {
            out.push(lane);
            out.push(lane + (count - 1 - lane) / lanes * lanes);
        }
        let mut x: u64 = 0x2545_F491_4F6C_DD1D;
        for _ in 0..32 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.push((x % count as u64) as usize);
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

fn main() {
    let args: Vec<_> = env::args().collect();
    let rt = Runtime::open_worker(Path::new(&args[2]), Config::default()).unwrap();
    let mut count = 0;
    if args[1] == "seed" {
        let bytes = args.get(3).map(|s| s.parse::<usize>().unwrap());
        let lanes = args.get(4).map_or(1, |s| s.parse::<usize>().unwrap());
        for line in io::stdin().lock().lines() {
            let end = line.unwrap().parse::<usize>().unwrap();
            if lanes == 1 {
                for i in count..end {
                    send(&rt, i, bytes);
                }
            } else {
                // Each lane owns the indices congruent to it, so keys are independent.
                thread::scope(|s| {
                    for lane in 0..lanes {
                        let rt = &rt;
                        s.spawn(move || {
                            for i in (count..end).filter(|i| i % lanes == lane) {
                                send(rt, i, bytes);
                            }
                        });
                    }
                });
            }
            count = end;
            println!("{count}");
        }
    } else {
        count = args[3].parse().unwrap();
        let bytes = args.get(4).map(|s| s.parse::<usize>().unwrap());
        assert!(rt.ready("approval").unwrap().is_empty());
        assert_eq!(rt.tick(DUE - 1).unwrap(), 0);
        let lanes = args.get(5).map_or(1, |s| s.parse::<usize>().unwrap());
        let picked = samples(count, bytes.map(|_| lanes));
        for &i in &picked {
            let k = key(i);
            let view = rt.inspect(&k).unwrap().unwrap();
            assert_eq!(view["request_id"], i.to_string());
            assert_eq!(view["status"], "pending");
            assert_eq!(view["generation"], 1);
            assert_eq!(view["expires_at"], DUE);
            if let Some(b) = bytes {
                assert_eq!(view["payload"], payload(i, b));
            }
            let receipt = rt.receipt(&k, "request").unwrap().unwrap();
            assert!(
                receipt["status"] == "applied" && receipt["key"] == k && receipt["revision"] == 1
            );
            let wake = rt.wake_state(&k).unwrap().unwrap();
            assert!(wake["pending"].is_null() && wake["next_alarm"] == DUE);
        }
        if bytes.is_some() {
            println!("checked {} keys: {:?}", picked.len(), picked);
        }
    }
}
