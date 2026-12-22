"""Fixed, trusted Bun repair workload. No commands are accepted from external traces."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import time

PROJECT = {
    "count.ts": '''export function label(n: number) {
  return Number.isInteger(n) && n > 0 ? "count " + n : "invalid";
}
''',
    "count.test.ts": '''import { expect, test } from "bun:test";
import { label } from "./count";
test("zero", () => expect(label(0)).toBe("count 0"));
test("positive", () => expect(label(7)).toBe("count 7"));
test("negative", () => expect(label(-1)).toBe("invalid"));
test("fraction", () => expect(label(0.5)).toBe("invalid"));
''',
    "main.ts": 'import { label } from "./count";\nconsole.log(label(0));\n',
}
LATER = 'console.log("later");\n'
FIXED = PROJECT["count.ts"].replace("n > 0", "n >= 0")
BUN = "1.3.1"
TEST = f'test "$(bun --version)" = {BUN} && bun test'
BUILD = (TEST + " && bun build main.ts --target=bun --outfile=dist/app.js"
         " && bun dist/app.js > result.txt && sha256sum dist/app.js")
EXPECTED = b"count 0\n"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def manifest(count, seed, interval_ms, wait_ms, deadline_ms):
    if not (1 <= count <= 1000 and 0 <= seed < 2**32 and 0 <= interval_ms <= 600_000
            and 0 <= wait_ms < deadline_ms <= 600_000):
        raise ValueError("invalid workload parameters")
    return dict(version=1, seed=seed, projectSha256=sha(canonical(PROJECT)), bun=BUN,
                commands=[TEST, BUILD], expectedSha256=sha(EXPECTED),
                patchSha256=sha(FIXED.encode()), laterEditSha256=sha(LATER.encode()),
                retries=dict(client=0, maxAcceptedAttempt=1), deadlineMs=deadline_ms,
                waitMs=wait_ms, intervalMs=interval_ms,
                tasks=[dict(id=f"repair-{seed:08x}-{i:04d}", arrivalMs=i * interval_ms)
                       for i in range(count)])


class InvalidRepair(Exception):
    """Only fixed validation labels may appear in the public report."""


def check(valid, label):
    if not valid:
        raise InvalidRepair(label)


@contextmanager
def stage(row, name):
    row["stage"] = name
    start = time.monotonic()
    try:
        yield
    finally:
        row["stagesMs"][name] = round((time.monotonic() - start) * 1000, 3)


def submit(backend, folder, row, job_id, root, command):
    ticket = dict(id=job_id, head=root["digest"], command=command, image=backend.image)
    path = folder / (job_id + ".json")
    with path.open("xb") as output:
        output.write(canonical(ticket))
        output.flush()
        os.fsync(output.fileno())
    backend.submit(ticket)
    row.setdefault("admittedJobs", []).append(job_id)
    return path


def receipt(backend, path, row, deadline, broken):
    # Reload the saved input after the submitter's connection has closed.
    ticket = json.loads(path.read_bytes())
    job = backend.wait(ticket["id"], deadline)
    row["jobs"].append({k: job[k] for k in ("id", "attempt", "head", "status", "output", "source_current")})
    check(job["id"] == ticket["id"] and job["head"] == ticket["head"]
          and job["image_digest"] == ticket["image"] and job["attempt"] == 1
          and job["source_current"] is broken, "wrong job identity, attempt or freshness")
    check(job["status"] == ("failed" if broken else "succeeded")
          and job["result"]["exit_code"] == int(broken)
          and job["result"]["ok"] is (not broken), "unexpected job outcome")
    text = job["result"]["text"]
    if broken:
        check("(fail) zero" in text and "3 pass" in text and "1 fail" in text,
              "missing expected boundary failure")
    else:
        check("4 pass" in text and "0 fail" in text, "missing passing tests")
    return ticket, job


def exercise(backend, folder: Path, row, wait_ms, deadline):
    key = row["id"]
    with stage(row, "seed"):
        root = backend.snapshot()
        for i, (name, value) in enumerate(PROJECT.items()):
            root = backend.write(root, name, value, f"{key}-seed-{i}")
        row["input"] = root
    with stage(row, "submitBroken"):
        path = submit(backend, folder, row, key + "-broken", root, TEST)
    with stage(row, "observeBroken"):
        receipt(backend, path, row, deadline, True)
        check(backend.snapshot() == root, "failed test changed source")
    with stage(row, "decisionWait"):
        remaining = deadline - time.monotonic()
        if remaining <= wait_ms / 1000:
            raise TimeoutError
        time.sleep(wait_ms / 1000)
    with stage(row, "repair"):
        content = backend.read(root, "count.ts")
        check(content == PROJECT["count.ts"], "wrong source bytes")
        pinned = backend.write(root, "count.ts", FIXED, key + "-patch")
    with stage(row, "submitBuild"):
        path = submit(backend, folder, row, key + "-build", pinned, BUILD)
    with stage(row, "advanceSource"):
        newer = backend.write(pinned, "main.ts", LATER, key + "-advance")
    with stage(row, "reconnect"):
        ticket, job = receipt(backend, path, row, deadline, False)
    with stage(row, "verify"):
        root = job["output"]["digest"]
        check(backend.artifact(job["id"], root, "result.txt") == EXPECTED, "wrong artifact bytes")
        bundle = backend.artifact(job["id"], root, "dist/app.js")
        checksum = sha(bundle)
        check(bundle and re.search(rf"(?m)^{checksum}  dist/app\.js$", job["result"]["text"]),
              "bundle changed after execution")
        check(backend.submit(ticket) == job, "replay changed publication")
        check(backend.snapshot() == newer and backend.read(newer, "main.ts") == LATER
              and backend.read(newer, "count.ts") == FIXED, "lost later edit")
        row["bundleSha256"] = checksum
        row["final"] = newer
