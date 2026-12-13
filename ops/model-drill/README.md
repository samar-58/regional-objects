# HTTP model drill

From the repository root run `python3 ops/model-drill/drill.py`. It requires Python 3, OpenSSL with `req -addext`, Rust and the locked Cargo dependencies in the local cache. It builds the production server and worker offline into `target/model-drill` with `regional-worker/http-model` enabled. Set `CARGO_TARGET_DIR=target` to reuse the workspace build directory.

The worker runs with `REGIONAL_MODEL=http` against a loopback HTTPS chat-completions fixture. The fixture reuses the sandbox drill's temporary CA and a certificate for 127.0.0.1. Only the worker process receives `SSL_CERT_FILE`. Manifests, product transport and machine trust settings are untouched. No external provider or real secret is used.

On each request the fixture checks the pinned host and path, bearer token, model name, 1024-token cap, JSON response mode, and system and user messages. It checks that the prompt advertises the workspace tools and `request_approval` for a tenant with no shell or GitHub capability. The fixture asks the model loop to write two files, list them, remove a literal prefix with `edit_file`, and read the edited file. The drill verifies the committed files and call order, then checks that the next model request contains the committed transcript with sorted workspace-relative paths and the edited content.

Three runs receive a 500, a malformed completion and a 307 to a second TLS origin. Each becomes a driver-audited unknown after exactly one request. The decoy origin receives no connection. The drill confirms that no unknown call is sent again after a restart.

The first worker uses the legacy single-provider settings bound to `demo` by `REGIONAL_MODEL_TENANT`. With no routing policy it must leave the authenticated but unconfigured `other` tenant's call pending and ready while completing the `demo` work. A replacement with the same settings and an explicit [host pool assignment](../../crates/worker/README.md#shared-queue-routing) for both tenants must cancel that pending call before claim and clear its wake.

The next worker keeps the assignment and reads a `REGIONAL_MODEL_CONFIG` file granting only `demo` access through a named token variable. It must cancel a new `other` run before claim, clear the wake and complete another `demo` file run. Neither denied call may become unknown or reach the provider. The drill requires exactly seven provider requests, checks that no ledger state contains the token, and checks that neither the token nor a transcript canary appears in server or worker output.

The ledger records `model request failed` for every provider failure, so the specific cause is not distinguishable after the fact. Live provider behaviour, streaming, provider charging after cancellation and production TLS roots need separate evidence.
