#!/usr/bin/env python3
"""Import source and cold fixture data, exercise a real mounted tree and restart both sides."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import tempfile

from guest_recovery import replicas
from smoke import AGENT, ROOT, child, loopback_port, request, require, send, wait_for


def exercise(work, backend, guest, binaries):
    token, worker_token = secrets.token_hex(32), secrets.token_hex(32)
    db = work / "artifacts.sqlite"
    config = work / "config.json"
    config.write_text(json.dumps({"embedded_v8": str(guest), "workspace_db": str(db),
                                  "tenants": ["fixture"]}))
    project = work / "project"
    shutil.copytree(ROOT / "crates/workspace/src", project / "src")
    (project / "input").write_bytes(b"pear\napple\n")
    (project / "binary").write_bytes(bytes(range(256)) * 1024)
    for n in range(32):
        directory = project / "vendor" / str(n)
        directory.mkdir(parents=True)
        for index in range(128):
            (directory / str(index)).write_bytes(f"{n}:{index}".encode().ljust(4096, b"x"))
    settings = {
        "REGIONAL_BACKEND": backend, "REGIONAL_DB": str(work / "authority.sqlite"),
        "REGIONAL_CREDENTIALS": json.dumps([{"tenant": "fixture", "token": token, "external_tools": True}]),
        "REGIONAL_WORKER_TOKEN": worker_token,
    }
    report = {"backend": backend, "coldFixtureFiles": 4096}
    with ExitStack() as storage:
        if backend == "log":
            settings.update(replicas(storage, work, binaries))
        for phase in ["edit", "resume", "corrupt"]:
            with ExitStack() as stack:
                port = loopback_port()
                owner = stack.enter_context(child([binaries / "regional-server"], work, env=dict(
                    settings, REGIONAL_BIND=f"127.0.0.1:{port}", REGIONAL_CACHE_DIR=str(work / phase))))
                wait_for("owner", lambda: request(port, "/internal/v1/limits", worker_token), [("owner", owner)])
                env = {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}",
                       "REGIONAL_WORKER_TOKEN": worker_token, "REGIONAL_GUEST_CONFIG": str(config),
                       "REGIONAL_MODEL": "external", "REGIONAL_WORKSPACE_METRICS": "1"}
                if phase == "edit":
                    out = subprocess.check_output([binaries / "regional-worker", "import-workspace",
                                                   "agent/fixture/demo", project], env=env, cwd=work)
                    report["import"] = json.loads(out)["artifacts"]
                    tools = [{"op": "exec", "command": "sort input > result && cat result"},
                             {"op": "edit_file", "path": "result", "old_text": "pear", "new_text": "plum"},
                             {"op": "exec", "command": "mkdir d && mv result d/result && chmod +x d/result && ln -s d/result link && cp binary d/bin && cat link"},
                             {"op": "read_file", "path": "d/result"}]
                elif phase == "resume":
                    require(request(port, AGENT, token)["workspace"] == previous, "cold root changed")
                    tools = [{"op": "exec", "command": "test -x d/result && cmp binary d/bin && cat link && rm link && head -c 3 src/lib.rs"},
                             {"op": "delete_file", "path": "d/bin"},
                             {"op": "write_file", "path": "x/y", "content": "native"},
                             {"op": "exec", "command": "test ! -e link && test ! -e d/bin && cat x/y"}]
                else:
                    with sqlite3.connect(db) as conn:
                        updated = conn.execute("UPDATE workspace_artifacts SET body=x'00' WHERE body=?",
                                               [b"native"]).rowcount
                        require(updated == 1, "missing fixture blob")
                    tools = [{"op": "exec", "command": "echo private > bad; cat x/y; true"}]
                batch = {"op": "run_tools", "run_id": phase, "tools": tools}
                receipt = send(port, token, AGENT, phase, batch)
                log = work / f"{phase}.log"
                log_file = stack.enter_context(log.open("wb"))
                workers = [stack.enter_context(child([binaries / "regional-worker"], work, env=env,
                                                       output=log_file)) for _ in range(2 if phase == "resume" else 1)]

                def complete():
                    state = request(port, AGENT, token)
                    return state if state["runs"][-1]["status"] != "active" else None

                state = wait_for("workspace run", complete, [("owner", owner)] + [("worker", w) for w in workers])
                require(send(port, token, AGENT, phase, batch) == receipt, "receipt changed")
                require(not state["files"], "inline workspace unexpectedly populated")
                results = [c["result"] for c in state["calls"] if c["run_id"] == phase]
                trace = [json.loads(line.removeprefix("workspace staging ")) for line in log.read_text().splitlines()
                         if line.startswith("workspace staging ")]
                report[phase] = {"generation": state["workspace"]["generation"], "staging": trace}
                if phase == "edit":
                    require(len(results) == 4 and results[0].get("text") == "apple\npear\n" and
                            results[2].get("text") == "apple\nplum\n" and results[3].get("content") == "apple\nplum\n",
                            f"edit failed {results} {log.read_text()}")
                    require(trace[0]["bytes_read"] == 11 and trace[0]["manifests_read"] == 1 and
                            trace[0]["new_objects"] == 2, f"unexpected first edit cost {trace}")
                elif phase == "resume":
                    require(results[0].get("text") == "apple\nplum\n//!" and results[3].get("text") == "native" and
                            all(r["ok"] for r in results), f"resume failed {results} {log.read_text()}")
                    require(state["workspace"]["generation"] == 8, "unexpected generation")
                else:
                    require(state["workspace"]["digest"] == previous["digest"] and results[0]["exit_code"] == 125,
                            f"corruption did not abort publication {results}")
                previous = state["workspace"]
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--embedded-v8", type=Path, default=ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-workspace-") as directory:
        print(json.dumps(exercise(Path(directory), args.backend, args.embedded_v8.resolve(strict=True),
                                  args.bin_dir.resolve()), indent=2))
