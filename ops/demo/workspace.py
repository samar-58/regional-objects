#!/usr/bin/env python3
"""Import source and cold fixture data, exercise a real mounted tree and restart both sides."""
import argparse
from contextlib import ExitStack, closing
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


def exercise(work, backend, guest, binaries, large):
    token, worker_token = secrets.token_hex(32), secrets.token_hex(32)
    db = work / "artifacts.sqlite"
    config = work / "config.json"
    project = work / "project"
    shutil.copytree(ROOT / "crates/workspace", project)
    layer = work / "dependencies"
    layer.mkdir()
    (layer / "version").write_text("shared")
    empty = work / "empty"
    empty.mkdir()
    file_bytes = 512 * 1024 if large else 4096
    (project / "input").write_bytes(b"pear\napple\n")
    (project / "binary").write_bytes(bytes(range(256)) * 1024)
    for n in range(32):
        directory = (layer if n < 16 else project / "data") / str(n)
        directory.mkdir(parents=True)
        for index in range(128):
            with (directory / str(index)).open("wb") as fixture:
                fixture.write(f"{n}:{index}".encode())
                fixture.truncate(file_bytes)
    settings = {
        "REGIONAL_BACKEND": backend, "REGIONAL_DB": str(work / "authority.sqlite"),
        "REGIONAL_CREDENTIALS": json.dumps([{"tenant": "fixture", "token": token, "external_tools": True}]),
        "REGIONAL_WORKER_TOKEN": worker_token,
    }
    report = {"backend": backend, "coldFixtureFiles": 4096, "coldFixtureBytes": 4096 * file_bytes}
    peer = "/v1/agent/peer"
    with ExitStack() as storage:
        if backend == "log":
            settings.update(replicas(storage, work, binaries))
        for phase in ["edit", "resume", "corrupt"]:
            if phase == "resume":
                # Both the old worker and the owner are down. Only a restored
                # artifact DB is available to the replacement workers.
                restored = work / "restored.sqlite"
                with closing(sqlite3.connect(db)) as source, closing(sqlite3.connect(restored)) as target:
                    source.backup(target)
                    require(target.execute("PRAGMA quick_check").fetchone() == ("ok",), "invalid backup")
                db.unlink()
                db = restored
                shutil.rmtree(project)
                shutil.rmtree(layer)
            config.write_text(json.dumps({"embedded_v8": str(guest), "workspace_db": str(db),
                                          "tenants": ["fixture"]}))
            with ExitStack() as stack:
                port = loopback_port()
                owner = stack.enter_context(child([binaries / "regional-server"], work, env=dict(
                    settings, REGIONAL_BIND=f"127.0.0.1:{port}", REGIONAL_CACHE_DIR=str(work / phase))))
                wait_for("owner", lambda: request(port, "/internal/v1/limits", worker_token), [("owner", owner)])
                env = {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}",
                       "REGIONAL_WORKER_TOKEN": worker_token, "REGIONAL_GUEST_CONFIG": str(config),
                       "REGIONAL_MODEL": "external", "REGIONAL_WORKSPACE_METRICS": "1"}
                if phase == "edit":
                    def run_import(*args):
                        out = subprocess.check_output([binaries / "regional-worker", *args], env=env, cwd=work)
                        return json.loads(out)

                    shared = run_import("import-layer", "fixture", layer)
                    mount = ["--layer", "vendor", shared["digest"]]
                    report["layer"] = shared["artifacts"]
                    report["import"] = run_import("import-workspace", "agent/fixture/demo", project, *mount)["artifacts"]
                    peer_stats = run_import("import-workspace", "agent/fixture/peer", empty, *mount)["artifacts"]
                    require(peer_stats["new_objects"] == 1, "mounted dependencies were copied")
                    tools = [{"op": "exec", "command": "sort input > result && cat result"},
                             {"op": "edit_file", "path": "result", "old_text": "pear", "new_text": "plum"},
                             {"op": "exec", "command": "mkdir d && mv result d/result && chmod +x d/result && ln -s d/result link && cp binary d/bin && cat link"},
                             {"op": "read_file", "path": "d/result"},
                             {"op": "read_file", "path": "vendor/version"},
                             {"op": "read_file", "path": "vendor/version"},
                             {"op": "write_file", "path": "vendor/version", "content": "private"}]
                elif phase == "resume":
                    require(request(port, AGENT, token)["workspace"] == previous, "cold root changed")
                    send(port, token, peer, "peer", {"op": "run_tools", "run_id": "peer",
                         "tools": [{"op": "exec", "command": "cat vendor/version"}]})
                    tools = [{"op": "exec", "command": "test -x d/result && cmp binary d/bin && cat link && rm link && head -c 3 src/lib.rs"},
                             {"op": "delete_file", "path": "d/bin"},
                             {"op": "write_file", "path": "x/y", "content": "native"},
                             {"op": "exec", "command": "test ! -e link && test ! -e d/bin && cat x/y vendor/version"}]
                else:
                    with closing(sqlite3.connect(db)) as conn, conn:
                        updated = conn.execute("UPDATE workspace_artifacts SET body=x'00' WHERE length(body)=6 AND body=?",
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
                    require(len(results) == 7 and all(r["ok"] for r in results) and results[0].get("text") == "apple\npear\n" and
                            results[2].get("text") == "apple\nplum\n" and results[3].get("content") == "apple\nplum\n",
                            f"edit failed {results} {log.read_text()}")
                    require(results[4]["content"] == results[5]["content"] == "shared" and
                            trace[5]["cache_hits"] == 3, f"shared cache failed {trace}")
                    require(trace[0]["bytes_read"] == 11 and trace[0]["manifests_read"] == 1 and
                            trace[0]["new_objects"] == 2, f"unexpected first edit cost {trace}")
                elif phase == "resume":
                    require(results[0].get("text") == "apple\nplum\n//!" and results[3].get("text") == "nativeprivate" and
                            all(r["ok"] for r in results), f"resume failed {results} {log.read_text()}")
                    require(state["workspace"]["generation"] == 11, "unexpected generation")

                    def peer_result():
                        return request(port, peer, token)["calls"][0].get("result")

                    result = wait_for("concurrent agent", peer_result, [("owner", owner)])
                    require(result["ok"] and result["text"] == "shared", f"layer isolation failed {result}")
                else:
                    require(state["workspace"]["digest"] == previous["digest"] and results[0]["exit_code"] == 125,
                            f"corruption did not abort publication {results}")
                previous = state["workspace"]
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--large", action="store_true", help="import 2 GiB of distinct cold file data")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--embedded-v8", type=Path, default=ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-workspace-") as directory:
        print(json.dumps(exercise(Path(directory), args.backend, args.embedded_v8.resolve(strict=True),
                                  args.bin_dir.resolve(), args.large), indent=2))
