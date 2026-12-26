#!/usr/bin/env python3
"""Install npm packages once and share them between agents. Uses the real registry.

One agent installs packages and saves its lockfile. Others start from the same
project and run at once, so only one install should happen. The rest checks that
an agent can add a package, that a broken lockfile does not lock it out, that
installed packages are never saved, and that nothing else is reachable.

Run inside a delegated cgroup:
    systemd-run --user --scope -p Delegate=yes python3 qualification/native/packages.py --bun-root DIR
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
from statistics import median
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "qualification/unkernel"), str(ROOT / "qualification/fleet")]
from durable_node import require  # noqa: E402
from jobs import TENANT, JobsDrill  # noqa: E402
from agents import busy_seconds  # noqa: E402
from run import child, request, send, wait_for  # noqa: E402

PROJECT = {
    "package.json": json.dumps({"name": "shop", "private": True, "scripts": {"build": "bun build src/main.tsx --outdir dist"},
                                "dependencies": {"react": "18.3.1", "react-dom": "18.3.1", "zod": "3.23.8"},
                                "devDependencies": {"typescript": "5.6.3", "@types/react": "18.3.12", "@types/react-dom": "18.3.1",
                                                    "@types/bun": "1.1.13", "vite": "5.4.11", "eslint": "9.15.0"}}),
    "src/main.tsx": 'import { renderToString } from "react-dom/server";\nimport { z } from "zod";\n'
                    'export const price = z.number().positive();\nconsole.log(renderToString(<b>{price.parse(7)}</b>));\n',
    "src/main.test.ts": 'import { expect, test } from "bun:test";\nimport { price } from "./main";\n'
                        'test("price", () => expect(price.safeParse(-1).success).toBe(false));\n',
    "tsconfig.json": json.dumps({"compilerOptions": {"jsx": "react-jsx", "strict": True, "noEmit": True,
                                                     "module": "esnext", "moduleResolution": "bundler",
                                                     "target": "esnext", "skipLibCheck": True, "types": ["bun"]},
                                 "include": ["src"]}),
}
CHECK = "bunx tsc -p . && bun test 2>&1 && bun run build 2>&1 | tail -3"


def cgroup():
    group = Path("/sys/fs/cgroup" + Path("/proc/self/cgroup").read_text().strip().split("::")[1])
    for name in ("supervisor", "guests"):
        (group / name).mkdir()
    (group / "supervisor/cgroup.procs").write_text(str(os.getpid()))
    for path in (group, group / "guests"):
        (path / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    return group / "guests"


def docker(args, work, files):
    """The same check with one container and one install per agent, eight at a time."""
    def one(i):
        folder = work / f"container-{i}"
        for path, text in files.items():
            (folder / path).parent.mkdir(parents=True, exist_ok=True)
            (folder / path).write_text(text)
        done = subprocess.run(["docker", "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}", "--env", "HOME=/tmp",
                               "--mount", f"type=bind,src={folder},dst=/work", "--workdir", "/work", "--entrypoint",
                               "/bin/sh", args.image, "-c", "bun install --frozen-lockfile >/dev/null 2>&1 && " + CHECK],
                              capture_output=True, text=True)
        require(done.returncode == 0 and "1 pass" in done.stdout, f"container failed: {done.stdout[-500:]}{done.stderr[-300:]}")
        used = subprocess.run(["du", "-sk", folder / "node_modules"], capture_output=True, text=True, check=True)
        return int(used.stdout.split()[0]) / 1024

    cpu, began = busy_seconds(), time.monotonic()
    with ThreadPoolExecutor(8) as pool:
        disk = sum(pool.map(one, range(args.agents)))
    return {"seconds": round(time.monotonic() - began, 1), "host_cpu_seconds": round(busy_seconds() - cpu, 1),
            "packages_mib": round(disk)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bun-root", type=Path, required=True)
    parser.add_argument("--agents", type=int, default=30)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--docker", action="store_true", help="also run the shared check in containers")
    parser.add_argument("--image", default="oven/bun:1.3.1")
    args = parser.parse_args()
    os.umask(0o077)
    bins = args.bin_dir.resolve(strict=True)
    guests = cgroup()  # Before starting anything else in this group.
    with tempfile.TemporaryDirectory(prefix="ro-packages-", ignore_cleanup_errors=True) as directory, ExitStack() as stack:
        work = Path(directory).resolve()
        drill = JobsDrill(work, SimpleNamespace(backend="sqlite", guest=None, bin_dir=bins, native=Path("/bin/busybox")))
        drill.settings["REGIONAL_LIMITS"] = json.dumps(dict(global_slots=128, tenant_slots=100, tenant_rps=2000,
                                                            tenant_burst=4000))
        del drill.config["busybox"]
        gateway = stack.enter_context(child([bins / "regional-registry"], work, env={
            "REGIONAL_REGISTRY_SOCKET": str(work / "registry.sock"), "REGIONAL_REGISTRY_CACHE": str(work / "npm")}))
        wait_for("gateway", lambda: (work / "registry.sock").exists() or None, [("gateway", gateway)])
        drill.config.update(
            toolchain=dict(name="bun", root=str(args.bun_root.resolve(strict=True))), command_seconds=120,
            linux_isolation=dict(cgroup_root=str(guests), memory_mib=1024, pids_max=256, cpu_percent=400),
            packages=dict(registry=str(work / "registry.sock"), cache=str(work / "packages")))
        drill.owner(stack, "packages")

        def project(name, files):
            folder = work / f"source-{name}"
            for path, text in files.items():
                (folder / path).parent.mkdir(parents=True, exist_ok=True)
                (folder / path).write_text(text)
            return folder

        def start(name, folder):
            drill.upload("import-workspace", f"agent/{TENANT}/{name}", folder)

        def run(name, command, serial=[0]):
            serial[0] += 1
            run_id, path = f"r{serial[0]}", f"/v1/agent/{name}"
            began = time.monotonic()
            send(drill.port, drill.token, path, run_id, {"op": "run_tools", "run_id": run_id, "tools": [
                {"op": "exec", "command": command}]})
            while (state := request(drill.port, f"{path}/runs/{run_id}", drill.token))["status"] == "active":
                require(time.monotonic() - began < 400, "a command timed out")
                time.sleep(0.05)
            result = state["calls"][0]["result"]
            return result["exit_code"], result["text"], time.monotonic() - began

        def saved(name):
            state = request(drill.port, f"/v1/agent/{name}", drill.token)
            root = state["workspace"]["digest"]
            return {path: drill.read_workspace_file(name, root, path).decode() for path in ("package.json", "bun.lock")}

        log = (work / "worker.log").open("wb")
        env = dict(drill.env(drill.port), REGIONAL_WORKSPACE_METRICS="1", REGIONAL_WORKERS="8", REGIONAL_TENANT_WORKERS="8")

        def installs():
            lines = [line for line in (work / "worker.log").read_text().splitlines() if line.startswith("workspace packages ")]
            return [json.loads(line.split(" ", 2)[2]) for line in lines]

        start("seed", project("seed", PROJECT))
        start("broken", project("broken", {**PROJECT, "bun.lock": "{ not a lockfile"}))
        worker = stack.enter_context(child([drill.binary], work, output=log, env=env))
        code, text, first = run("seed", "bun install 2>&1 | tail -2 && ls node_modules | wc -l")
        require(code == 0 and "packages installed" in text, f"the first install failed: {text}")
        locked = {**PROJECT, **saved("seed")}
        require("127.0.0.1" not in locked["bun.lock"], "the saved lockfile holds the private registry address")
        code, text, _ = run("seed", CHECK)
        require(code == 0 and "1 pass" in text, f"the saved lockfile did not bring packages back: {text}")

        code, text, _ = run("broken", "echo still usable")
        require(code == 0 and text.startswith("[packages were not installed]") and text.endswith("still usable\n"),
                f"a broken lockfile locked the agent out: {text}")
        code, text, _ = run("broken", "rm bun.lock && bun install 2>&1 | tail -1 && " + CHECK)
        require(code == 0 and "1 pass" in text, f"the agent could not repair its lockfile: {text}")

        code, text, _ = run("seed", "bun add is-odd@3.0.1 2>&1 | tail -1")
        require(code == 0 and "is-odd" in saved("seed")["package.json"], f"could not add a package: {text}")
        code, text, _ = run("seed", "bun -e 'console.log(require(\"is-odd\")(3))'")
        require((code, text) == (0, "true\n"), f"the added package is missing: {text}")
        probe = ("const t=async(n,u,o)=>console.log(n,await fetch(u,{...o,signal:AbortSignal.timeout(3000)}).then(r=>r.status,()=>'unreachable'));"
                 "await t('site','https://example.com');await t('address','http://1.1.1.1');"
                 "await t('publish','https://registry.npmjs.org/shop',{method:'PUT',body:'{}'});"
                 "await t('login','https://registry.npmjs.org/-/v1/login',{method:'POST'});"
                 "await t('package','https://registry.npmjs.org/react')")
        code, text, _ = run("seed", f'bun -e "{probe}"; echo broken > node_modules/react/index.js')
        require(text == "site unreachable\naddress unreachable\npublish 403\nlogin 403\npackage 200\n",
                f"the sandbox reached too much: {text}")
        code, text, _ = run("seed", CHECK)
        require(code == 0 and "1 pass" in text, f"one command changed another's packages: {text}")

        folder = project("shared", {**locked, "src/extra.ts": "export {};\n", "package.json": locked["package.json"].replace(
            '"name": "shop"', '"name": "shared"').replace('"name":"shop"', '"name":"shared"')})
        lock = (folder / "bun.lock").read_text().replace('"name": "shop"', '"name": "shared"')
        (folder / "bun.lock").write_text(lock)
        names = [f"agent-{i}" for i in range(args.agents)]
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda name: start(name, folder), names))
        before = len([i for i in installs() if i["installed"]])
        with ThreadPoolExecutor(args.agents) as pool:
            began, cpu = time.monotonic(), busy_seconds()
            results = list(pool.map(lambda name: run(name, CHECK), names))
            together, cpu = time.monotonic() - began, busy_seconds() - cpu
            require(all(code == 0 and "1 pass" in text for code, text, _ in results), f"a shared run failed: {results[0]}")
            again = list(pool.map(lambda name: run(name, "bun test 2>&1"), names))
            require(all(code == 0 for code, _, _ in again), "a later run failed")
        shared = len([i for i in installs() if i["installed"]]) - before
        require(shared == 1, f"{shared} installs for one lockfile")
        single = [run(name, "bun test 2>&1")[2] for name in names[:10]]

        # Lose the worker in the middle of an install. The next one starts over.
        fresh = {path: text.replace("shared", "fresh") for path, text in {
            **locked, "package.json": (folder / "package.json").read_text(), "bun.lock": lock}.items()}
        start("fresh", project("fresh", fresh))
        running = work / "packages/running"
        with ThreadPoolExecutor(1) as pool:
            result = pool.submit(run, "fresh", CHECK)
            wait_for("an install", lambda: any(running.glob("*/edits-*/output/upper")) or None, [("worker", worker)])
            worker.send_signal(signal.SIGKILL)
            worker.wait()
            stack.enter_context(child([drill.binary], work, output=log, env=env))
            code, text, recovered = result.result()
        require(code == 0 and "1 pass" in text, f"the retry failed: {text}")
        require(len(list(running.iterdir())) == 1, "the lost worker's files remain")

        layers = {p.stem: int(p.read_text()) for p in (work / "packages/layers").glob("*.size")}
        print(json.dumps({
            "agents": args.agents, "installs_for_all_agents": shared,
            "packages_mib_per_install": round(max(layers.values()) / 2**20, 1),
            "first_install_seconds": round(first, 1), "all_agents_checked_seconds": round(together, 1),
            "all_agents_host_cpu_seconds": round(cpu, 1), "recovered_from_lost_install_seconds": round(recovered, 1),
            "one_test_run_ms": round(median(single) * 1000),
            "npm_cache_mib": round(sum(p.stat().st_size for p in (work / "npm").iterdir()) / 2**20, 1),
            **({"docker": docker(args, work, {**locked, "package.json": (folder / "package.json").read_text(),
                                              "bun.lock": lock})} if args.docker else {})}, indent=2))


if __name__ == "__main__":
    main()
