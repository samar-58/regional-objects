# Sandbox lost-reply drill

From the repository root run `python3 ops/sandbox-drill/drill.py`. The drill requires Python 3, OpenSSL with `req -addext`, Rust and the locked Cargo dependencies in the local cache. Both builds run offline.

The drill starts the regional server, SQLite runtime and two successive worker processes. The separate worker manifest compiles the repository's worker entry point and adapters with reqwest's native-root feature added. Only the drill worker receives SSL_CERT_FILE pointing at a temporary CA. The HTTPS fixture serves a certificate for 127.0.0.1. Production crate manifests and machine trust settings are untouched.

A tenant without a deployment gets the disabled-capability response. The enabled tenant first writes demo.txt via a scripted run. The fixture verifies that the next run stages its contents and submits the fixed command with the staging directory as its working directory. The fixture counts acceptance and closes the connection before sending a response. It initially reports an empty session. After the ledger shows unknown, the drill drains the worker, exposes a single finished fixture command and starts a fresh worker against the same database. Assertions cover command identity, exit code, logs, resolution actor, exactly one submission, deletion, confirmed absence and the cleared cleanup marker.

The provider simulates command completion without executing command text. The result covers the local provider protocol and recovery path. Live Daytona, remote isolation and production-binary custom CA support require separate evidence.

A second run cancels the agent through HTTP while the worker is stopped and the accepted command's outcome is unknown. The replacement worker deletes the sandbox, confirms its absence and clears the cleanup marker. The fixture verifies that the run stays cancelled and observes no further command lookup or submission.
