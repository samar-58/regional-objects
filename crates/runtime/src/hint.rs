//! Encoding of the published due hint.
//!
//! The authority stores one optional `i64` per key. The runtime packs the next
//! alarm time and a pending-work flag into it so a scan alone discovers both
//! sleeping alarms and objects awaiting an external driver, without opening
//! any object database:
//!
//! | object state                  | hint          |
//! |-------------------------------|---------------|
//! | idle, no alarm                | `None`        |
//! | idle, next alarm at `t >= 0`  | `t`           |
//! | pending, no alarm             | `-1`          |
//! | pending, next alarm at `t`    | `-2 - t`      |
//!
//! Hence `due_keys(-1)` is exactly the pending set, `due_keys(now)` minus the
//! pending set is idle objects with an alarm due, and pending objects with an
//! alarm due are `due_keys(-2)` minus `due_keys(-3 - now)`.
//! Alarm times must lie in `0..=MAX_TIME`.

pub use regional_handler::alarms::MAX_TIME;

pub fn encode(pending: bool, alarm: Option<i64>) -> Option<i64> {
    match (pending, alarm) {
        (false, a) => a,
        (true, None) => Some(-1),
        (true, Some(t)) => Some(-2 - t),
    }
}

/// `(pending, next alarm)`.
pub fn decode(hint: Option<i64>) -> (bool, Option<i64>) {
    match hint {
        None => (false, None),
        Some(t) if t >= 0 => (false, Some(t)),
        Some(-1) => (true, None),
        Some(t) => (true, Some(-2 - t)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip() {
        for p in [false, true] {
            for a in [None, Some(0), Some(1), Some(MAX_TIME)] {
                assert_eq!(decode(encode(p, a)), (p, a));
            }
        }
    }
}
