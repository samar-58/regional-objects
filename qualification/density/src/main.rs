use regional_runtime::{Config, Runtime};
use serde_json::json;
use std::{
    env,
    io::{self, BufRead},
    path::Path,
};

const DUE: i64 = 4_102_444_800;
fn key(i: usize) -> String {
    format!("approval/density/{i:06}")
}
fn main() {
    let args: Vec<_> = env::args().collect();
    let rt = Runtime::open_worker(Path::new(&args[2]), Config::default()).unwrap();
    let mut count = 0;
    if args[1] == "seed" {
        for line in io::stdin().lock().lines() {
            let end = line.unwrap().parse::<usize>().unwrap();
            for i in count..end {
                let k = key(i);
                let (fresh, receipt) = rt
                    .send_fresh(
                        &k,
                        "request",
                        json!({
                            "type":"Request","request_id":i.to_string(),"expires_at":DUE
                        }),
                    )
                    .unwrap();
                assert!(fresh && receipt["status"] == "applied" && receipt["key"] == k);
            }
            count = end;
            println!("{count}");
        }
    } else {
        count = args[3].parse().unwrap();
        assert!(rt.ready("approval").unwrap().is_empty());
        assert_eq!(rt.tick(DUE - 1).unwrap(), 0);
        for n in 0..32 {
            let i = n * (count - 1) / 31;
            let k = key(i);
            let view = rt.inspect(&k).unwrap().unwrap();
            assert_eq!(view["request_id"], i.to_string());
            assert_eq!(view["status"], "pending");
            let receipt = rt.receipt(&k, "request").unwrap().unwrap();
            assert!(
                receipt["status"] == "applied" && receipt["key"] == k && receipt["revision"] == 1
            );
            let wake = rt.wake_state(&k).unwrap().unwrap();
            assert!(wake["pending"].is_null() && wake["next_alarm"] == DUE);
        }
    }
}
