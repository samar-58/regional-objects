//! Ephemeral worker observations. Never used as authorization or a work lease.
//! All timestamps come from the receiving owner's monotonic clock.
use super::*;
use std::collections::HashMap;

const TTL: Duration = Duration::from_secs(15);
const MAX_WORKERS: usize = 128;

#[derive(Default)]
pub(super) struct Registry {
    pub(super) digest: Option<[u8; 32]>,
    workers: Mutex<HashMap<String, (Instant, Snapshot)>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    profile: String,
    image_digest: String,
    memory_mib: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    id: String,
    sequence: u64,
    slots: usize,
    occupied: usize,
    paused: bool,
    available_mib: Option<u32>,
    // A key is a tenant default or an exact object override. A null override
    // excludes a destination routed to a different pool on this worker.
    routes: HashMap<String, Option<Image>>,
    running: HashSet<String>,
    #[serde(default)]
    blocked: HashSet<String>,
    queued: Option<HashSet<String>>,
}

fn tenant(key: &str) -> Option<&str> {
    let (tenant, name) = key.strip_prefix("agent/")?.split_once('/')?;
    (valid(tenant) && (valid(name) || regional_jobs::is_scratch(name))).then_some(tenant)
}

fn hex(s: &str, length: usize) -> bool {
    s.len() == length
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

impl Snapshot {
    fn valid(&self) -> bool {
        hex(&self.id, 32)
            && self.sequence != 0
            && (1..=64).contains(&self.slots)
            && self.running.len() + self.blocked.len() <= self.occupied
            && self.occupied <= self.slots
            && self.running.iter().all(|key| tenant(key).is_some())
            && self.blocked.iter().all(|key| valid(key))
            && self.queued.as_ref().is_none_or(|keys| {
                keys.len() <= 512 && keys.iter().all(|key| tenant(key).is_some())
            })
            && (1..=512).contains(&self.routes.len())
            && self.routes.iter().all(|(key, image)| {
                (valid(key) || tenant(key).is_some())
                    && image.as_ref().is_none_or(|image| {
                        valid(&image.profile)
                            && hex(&image.image_digest, 64)
                            && image.memory_mib > 0
                    })
            })
    }
}

impl App {
    pub(super) fn set_heartbeat_token(&mut self, token: &str) -> io::Result<()> {
        let hash = <[u8; 32]>::from(Sha256::digest(token.as_bytes()));
        if !valid_token(token)
            || token.len() > 256
            || self.worker_digest == Some(hash)
            || self.credentials.iter().any(|c| c.digest == hash)
        {
            return Err(io::Error::other(
                "invalid or reused REGIONAL_HEARTBEAT_TOKEN",
            ));
        }
        self.health.digest = Some(hash);
        Ok(())
    }
}

pub(super) async fn receive(
    State(app): State<Arc<App>>,
    Json(snapshot): Json<Snapshot>,
) -> Api<StatusCode> {
    app.health.update(snapshot, Instant::now())?;
    Ok(StatusCode::NO_CONTENT)
}

impl Registry {
    fn update(&self, snapshot: Snapshot, now: Instant) -> Api<()> {
        if !snapshot.valid() {
            return Err(ApiError::bad_request("invalid worker heartbeat"));
        }
        let mut workers = self
            .workers
            .lock()
            .map_err(|_| ApiError::internal("worker health unavailable"))?;
        if let Some((_, old)) = workers.get(&snapshot.id) {
            // Duplicated deliveries must not extend liveness.
            if snapshot.sequence <= old.sequence {
                return Ok(());
            }
        } else if workers.len() >= MAX_WORKERS {
            workers.retain(|_, (at, _)| now.saturating_duration_since(*at) < TTL);
            if workers.len() >= MAX_WORKERS {
                return Err(ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "health_capacity",
                    "worker health registry full",
                    true,
                ));
            }
        }
        workers.insert(snapshot.id.clone(), (now, snapshot));
        Ok(())
    }

    pub(super) fn status(&self, dest: &str, profile: &str) -> Value {
        self.status_pinned(dest, profile, None)
    }

    pub(super) fn status_pinned(
        &self,
        dest: &str,
        profile: &str,
        image_digest: Option<&str>,
    ) -> Value {
        self.status_at(dest, profile, image_digest, Instant::now())
    }

    fn status_at(&self, dest: &str, profile: &str, pin: Option<&str>, now: Instant) -> Value {
        let mut result = json!({"status":"unknown","worker_available":null,
            "slots":null,"running":null,"queued":null,"image_digest":null});
        let Some(owner) = tenant(dest) else {
            return result;
        };
        let Ok(workers) = self.workers.lock() else {
            return result;
        };
        let (mut seen, mut free, mut slots, mut running) = (false, false, 0, 0);
        let mut images = HashSet::new();
        let (mut queued, mut complete) = (false, true);
        for (at, worker) in workers.values() {
            let image = worker.routes.get(dest).or_else(|| worker.routes.get(owner));
            let Some(Some(image)) = image else { continue };
            if image.profile != profile {
                continue;
            }
            seen = true;
            if now.saturating_duration_since(*at) >= TTL
                || worker.paused
                || pin.is_some_and(|p| p != image.image_digest)
            {
                continue;
            }
            slots += worker.slots;
            images.insert(&image.image_digest);
            // The scheduler admits at most one active turn per tenant per
            // process. Report pressure but never another object's identity.
            free |= worker.occupied < worker.slots
                && worker
                    .available_mib
                    .is_none_or(|free| image.memory_mib <= free)
                && !worker.blocked.contains(owner)
                && !worker.running.iter().any(|key| tenant(key) == Some(owner));
            running += usize::from(worker.running.contains(dest));
            match &worker.queued {
                Some(keys) => queued |= keys.contains(dest),
                None => complete = false,
            }
        }
        if seen {
            result["worker_available"] = json!(slots > 0);
            result["status"] = json!(if free {
                "available"
            } else if slots > 0 {
                "busy"
            } else {
                "unavailable"
            });
            result["slots"] = json!(slots);
        }
        if slots > 0 {
            result["running"] = json!(running);
            if complete || queued || running > 0 {
                result["queued"] = json!(usize::from(queued && running == 0));
            }
            if images.len() == 1 {
                result["image_digest"] = json!(images.iter().next());
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use tower::ServiceExt;

    const TARGET: &str = "agent/a/build";
    const TOKEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const REPORTER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const WORKER: &str = "cccccccccccccccccccccccccccccccc";

    fn sample() -> Value {
        json!({"id":TOKEN,"sequence":1,"slots":2,"occupied":0,"paused":false,
            "routes":{"a":{"profile":"busybox","image_digest":"1".repeat(64),"memory_mib":64},
                "agent/a/excluded":null,
                "agent/a/build":{"profile":"bun","image_digest":"2".repeat(64),"memory_mib":512}},
            "running":[],"queued":[]})
    }

    fn update(registry: &Registry, data: &Value, now: Instant) -> Api<()> {
        registry.update(serde_json::from_value(data.clone()).unwrap(), now)
    }

    #[test]
    fn health_is_scoped_to_destination_profile_and_latest_live_sample() {
        let registry = Registry::default();
        let mut data = sample();
        let t = Instant::now();
        let state = |key, profile| registry.status_at(key, profile, None, t);
        let unknown = state(TARGET, "bun");
        assert_eq!(unknown["status"], "unknown");
        assert!(unknown["worker_available"].is_null());
        update(&registry, &data, t).unwrap();
        assert_eq!(state(TARGET, "busybox"), unknown);
        assert_eq!(state("agent/a/excluded", "busybox"), unknown);
        assert_eq!(state("agent/b/build", "bun"), unknown);
        assert_eq!(
            state("agent/a/demo", "busybox")["image_digest"],
            "1".repeat(64)
        );
        assert_eq!(
            state(TARGET, "bun"),
            json!({"status":"available",
            "worker_available":true,"slots":2,"running":0,"queued":0,"image_digest":"2".repeat(64)})
        );

        data["sequence"] = json!(2);
        data["occupied"] = json!(1);
        data["running"] = json!(["agent/a/demo"]);
        data["queued"] = json!([TARGET, "agent/b/other"]);
        update(&registry, &data, t).unwrap();
        assert_eq!(
            state(TARGET, "bun"),
            json!({"status":"busy",
            "worker_available":true,"slots":2,"running":0,"queued":1,"image_digest":"2".repeat(64)})
        );
        assert_eq!(state("agent/a/demo", "busybox")["running"], 1);
        data["sequence"] = json!(3);
        data["running"] = json!([]);
        data["blocked"] = json!(["a"]);
        update(&registry, &data, t).unwrap();
        assert_eq!(state(TARGET, "bun")["status"], "busy");
        assert_eq!(state("agent/a/demo", "busybox")["running"], 0);
        // Neither replay nor reordering can prolong an expired registration.
        update(&registry, &data, t + TTL).unwrap();
        update(&registry, &sample(), t + TTL).unwrap();
        let expired = registry.status_at(TARGET, "bun", None, t + TTL);
        assert_eq!(expired["status"], "unavailable");
        assert_eq!(expired["worker_available"], false);
        assert!(expired["image_digest"].is_null());
        data["sequence"] = json!(4);
        data["paused"] = json!(true);
        update(&registry, &data, t + TTL).unwrap();
        assert_eq!(registry.status_at(TARGET, "bun", None, t + TTL), expired);
    }

    #[test]
    fn health_combines_distinct_workers_without_double_counting_queued_keys() {
        let registry = Registry::default();
        let mut data = sample();
        data["slots"] = json!(1);
        data["occupied"] = json!(1);
        data["queued"] = json!([TARGET]);
        let t = Instant::now();
        update(&registry, &data, t).unwrap();
        assert_eq!(registry.status(TARGET, "bun")["status"], "busy");
        data["id"] = json!(REPORTER);
        data["occupied"] = json!(0);
        data["running"] = json!([]);
        data["routes"][TARGET]["image_digest"] = json!("3".repeat(64));
        update(&registry, &data, t).unwrap();
        assert_eq!(
            registry.status(TARGET, "bun"),
            json!({"status":"available",
            "worker_available":true,"slots":2,"running":0,"queued":1,"image_digest":null})
        );
        data["sequence"] = json!(2);
        data["occupied"] = json!(1);
        data["running"] = json!([TARGET]);
        update(&registry, &data, t).unwrap();
        assert_eq!(registry.status(TARGET, "bun")["queued"], 0);
    }

    #[test]
    fn health_respects_remaining_guest_memory_and_the_queue_image_pin() {
        let registry = Registry::default();
        let mut data = sample();
        let now = Instant::now();
        data["available_mib"] = json!(64);
        update(&registry, &data, now).unwrap();
        assert_eq!(
            registry.status("agent/a/demo", "busybox")["status"],
            "available"
        );
        assert_eq!(registry.status(TARGET, "bun")["status"], "busy");
        let pin = "3".repeat(64);
        let pinned = || registry.status_pinned(TARGET, "bun", Some(&pin));
        assert_eq!(pinned()["status"], "unavailable");
        assert_eq!(pinned()["worker_available"], false);
        assert!(pinned()["image_digest"].is_null());

        data["id"] = json!(REPORTER);
        data["available_mib"] = json!(512);
        data["routes"][TARGET]["image_digest"] = json!(pin);
        update(&registry, &data, now).unwrap();
        assert_eq!(pinned()["status"], "available");
        assert_eq!(pinned()["slots"], 2);
        assert_eq!(pinned()["image_digest"], pin);
        assert_eq!(registry.status(TARGET, "bun")["slots"], 4);
        assert!(registry.status(TARGET, "bun")["image_digest"].is_null());
    }

    #[test]
    fn invalid_heartbeats_cannot_displace_active_profiles() {
        let registry = Registry::default();
        let t = Instant::now();
        for (field, value) in [
            (
                "routes",
                json!({"a": {"profile":"bun","image_digest":"junk","memory_mib":64}}),
            ),
            (
                "routes",
                json!({"a": {"profile":"bun","image_digest":"1".repeat(64),"memory_mib":0}}),
            ),
            ("slots", json!(0)),
            ("slots", json!(65)),
            (
                "running",
                json!(["agent/a/one", "agent/b/two", "agent/c/three"]),
            ),
            ("queued", json!(["agent/a/x/y"])),
            ("sequence", json!(0)),
        ] {
            let mut data = sample();
            data[field] = value;
            assert!(update(&registry, &data, t).is_err());
        }
        let mut data = sample();
        for id in 0..MAX_WORKERS {
            data["id"] = json!(format!("{id:032x}"));
            update(&registry, &data, t).unwrap();
        }
        assert!(update(&registry, &sample(), t).is_err());
        update(&registry, &sample(), t + TTL).unwrap();
        assert_eq!(registry.status_at(TARGET, "bun", None, t + TTL)["slots"], 2);
    }

    #[tokio::test]
    async fn heartbeat_credential_cannot_read_or_mutate_the_authority() {
        let dir = tempfile::tempdir().unwrap();
        for worker in [None, Some(WORKER)] {
            let mut app = App::new(
                Runtime::open_worker(&dir.path().join("authority"), Default::default()).unwrap(),
                vec![Entry::tenant("a", TOKEN)],
                Limits::default(),
                None,
                worker,
            )
            .unwrap();
            let admin = Arc::get_mut(&mut app).unwrap();
            for bad in ["short", TOKEN].into_iter().chain(worker) {
                assert!(admin.set_heartbeat_token(bad).is_err());
            }
            admin.set_heartbeat_token(REPORTER).unwrap();
            let api = router(app.clone());
            let post = |token| {
                api.clone().oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/internal/v1/heartbeat")
                        .header(AUTHORIZATION, format!("Bearer {token}"))
                        .header("Content-Type", "application/json")
                        .body(Body::from(sample().to_string()))
                        .unwrap(),
                )
            };
            assert_eq!(
                post(TOKEN).await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
            for token in [REPORTER].into_iter().chain(worker) {
                assert_eq!(post(token).await.unwrap().status(), StatusCode::NO_CONTENT);
            }
            assert_eq!(app.health.status(TARGET, "bun")["worker_available"], true);
            for path in ["/internal/v1/limits", "/v1/agent/build"] {
                let req = Request::builder()
                    .uri(path)
                    .header(AUTHORIZATION, format!("Bearer {REPORTER}"))
                    .body(Body::empty())
                    .unwrap();
                assert!(matches!(
                    api.clone().oneshot(req).await.unwrap().status(),
                    StatusCode::UNAUTHORIZED | StatusCode::NOT_FOUND
                ));
            }
        }
    }
}
