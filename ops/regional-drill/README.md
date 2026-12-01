# Regional process-loss drill

Run `ops/regional-drill/run.sh` from the repository root. Set `PYTHON` to select a Python interpreter with venv support. The script builds the locked Rust workspace's server and S3-enabled worker in a private target directory, installs Moto 5.1.17 into a temporary private virtual environment and runs a fresh loopback-only Moto server. Dependency installation may access package registries. The child processes receive synthetic signing values and a fresh bucket and prefix. Moto stores data in memory until teardown.

The first two HTTP servers and a paused scripted worker each qualify conditional writes on startup. The client SIGKILLs the accepting server immediately after the approval response, recovers that receipt from its peer, and retries the same event there. After queuing a text-only agent, the drill kills the two survivors, deletes all three local cache directories and waits past the approval deadline. A fresh server must expire the approval before the first object read. A fresh worker must discover the queued agent and complete one model call. Final assertions check the two approval history entries, receipt equality, and tenant-scoped HTTP responses.

The drill uses one approval and one agent, two tenant credentials, one worker slot, and the default per-server limits of eight global slots, two tenant slots, 20 requests per second per tenant and a burst of 40. Worker loss is staged before dispatch. The S3-compatible emulator stays alive throughout the outage.

The [pinned-binary rerun](pinned-rerun.json) recovered the receipt 12.1 ms after acknowledgment and completed in 19.31 s. All replacement processes use the same executables even if another build changes features in the workspace target directory.
