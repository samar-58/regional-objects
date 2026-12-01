#![cfg(feature = "regional-store")]
//! Same turn protocol over the object-store authority (in-memory provider).

use std::sync::Arc;

use object_store::memory::InMemory;
use regional_runtime::{Config, RegionalStoreBackend, Runtime};
use regional_store::RegionalStore;
use serde_json::json;
use tempfile::tempdir;

#[test]
fn approval_and_alarm_over_regional_store() {
    let dir = tempdir().unwrap();
    let store = RegionalStore::new(Arc::new(InMemory::new()), "beta").unwrap();
    let backend = Arc::new(RegionalStoreBackend::new(store.clone(), 2, 16).unwrap());
    let key = "approval/acme/x";
    {
        let rt =
            Runtime::open_with_backend(backend.clone(), dir.path(), Config::default()).unwrap();
        let (fresh, r) = rt
            .send_fresh(
                key,
                "e1",
                json!({"type": "Request", "request_id": "r", "expires_at": 10}),
            )
            .unwrap();
        assert!(fresh);
        assert_eq!(r["revision"], 1);
    }
    // A second worker (fresh local dir, takes over) recovers the alarm.
    let rt = Runtime::open_with_backend(backend, dir.path(), Config::default()).unwrap();
    assert_eq!(rt.tick(9).unwrap(), 0);
    assert_eq!(rt.tick(10).unwrap(), 1);
    assert_eq!(rt.inspect(key).unwrap().unwrap()["status"], "expired");
    let (fresh, _) = rt
        .send_fresh(
            key,
            "e1",
            json!({"type": "Request", "request_id": "r", "expires_at": 10}),
        )
        .unwrap();
    assert!(!fresh);
}
