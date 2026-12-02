# Regional agent crash recovery drill

Run from the repository root with Rust's locked dependencies cached, Python 3, and OpenSSL. Install the local S3 emulator in a virtual environment.

```sh
python3 -m venv /tmp/ro-recovery-venv
/tmp/ro-recovery-venv/bin/pip install 'moto[server]==5.1.17'
/tmp/ro-recovery-venv/bin/python ops/agent-recovery/drill.py
```

A scripted HTTPS model asks for human approval. The drill kills the worker while it waits, starts a replacement with an empty cache, and approves the action. The simulated Daytona provider records the submission and holds its HTTP connection open. The drill kills the second worker at that barrier and replaces the server with a cold instance. All process state is recovered from the loopback S3 authority.

The operator discovers the interrupted call using its own credential and marks it unknown with an audited reason. The third worker retrieves the existing provider result and verifies deletion. The drill checks the original ingress receipt, operator and worker audit records, provider exit code, exactly one external command submission, and zero visibility across tenants. Generated credentials, temporary TLS trust, cache directories and emulator state are local to this run.

The printed times include replacement server startup and its storage qualification probe. They describe one local fault injection. The provider simulates acceptance and completion without executing commands. The benchmark and deployment qualification measure latency distributions and infrastructure guarantees separately.
