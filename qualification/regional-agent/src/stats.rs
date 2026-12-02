use serde_json::{json, Value};

/// Nearest-rank percentiles over microsecond samples, reported in ms.
pub fn summary(samples: &[u32]) -> Value {
    if samples.is_empty() {
        return json!({"n":0});
    }
    let mut v = samples.to_vec();
    v.sort_unstable();
    let n = v.len();
    let pick = |p: f64| {
        let rank = ((p / 100.0) * n as f64).ceil().max(1.0) as usize;
        v[rank.min(n) - 1] as f64 / 1000.0
    };
    let mean = v.iter().map(|&x| x as f64).sum::<f64>() / n as f64 / 1000.0;
    json!({
        "n": n,
        "p50_ms": round(pick(50.0)),
        "p90_ms": round(pick(90.0)),
        "p99_ms": round(pick(99.0)),
        "max_ms": round(v[n - 1] as f64 / 1000.0),
        "mean_ms": round(mean),
        // With fewer than 100 samples the nearest-rank p99 is the maximum.
        "p99_is_max": n < 100,
    })
}

pub fn round(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}
