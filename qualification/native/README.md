# Builds in the native guest

Does running real tools directly on Linux beat a container, without giving up recovery?

## Repairing a small project

Each repair runs a failing Bun test, fixes the source, then tests, bundles and runs the project. The [benchmark](../hetzner/README.md) checks every result, including that an edit made during the build survives.

| Per repair | CPU | Repairs per hour, one at a time |
| --- | ---: | ---: |
| Native guest | 138 ms | 14,461 |
| Docker, container kept running | 430 ms | 6,099 |
| Docker, container stopped after each command | 658 ms | 4,211 |

Measured on an Azure `Standard_D4as_v4` with 4 vCPUs, 16 GiB of RAM and Ubuntu 24.04. Each row is one run of 30 repairs, and all 90 were correct. CPU covers the server, worker and sandbox, or Docker, containerd and the container. An earlier run of 10 repairs on the same machine used 182 ms and 445 ms.

The embedded guest used 5,832 ms on this machine in an earlier run of 10 repairs. It runs the ARM64 build of Bun under emulation.

Raw results: [native](results/repair-native.json), [Docker kept running](results/repair-warm.json) and [Docker stopped](results/repair-stop.json). Their `gitHead` is the base of the test copy, which held uncommitted changes. The checksums identify the binaries that ran.

## Many agents that mostly wait

An agent spends most of its life waiting for a model. [agents.py](agents.py) keeps agents alive that each run a Bun test and bundle, wait about 10 seconds, and build again. Docker gets one container per agent, kept running.

| | Native, 100 agents | Docker, 100 agents | Native, 500 agents | Docker, 500 agents |
| --- | ---: | ---: | ---: | ---: |
| Build, median | 59 ms | 96 ms | 225 ms | 9,380 ms |
| Build, p95 | 113 ms | 145 ms | 453 ms | 12,309 ms |
| Builds finished | 407 | 405 | 1,974 | 1,225 |
| Host CPU per build | 55 ms | 121 ms | 72 ms | 146 ms |
| Extra memory while all agents wait | 23 MiB | 463 MiB | 32 MiB | 2,638 MiB |
| Extra memory while they work | 62 MiB | 527 MiB | 196 MiB | 4,775 MiB |

Same Azure machine as above, one 40-second run each. CPU and memory cover the whole host, including the test client. Memory is compared with a reading taken just before, and small runs varied by about 100 MiB, so treat the smaller figures as roughly that uncertain. These agents used small inline files. The native runs also saved a receipt and result for every build, which Docker did not.

Raw results: [native 100](results/agents-native-100.json), [Docker 100](results/agents-docker-100.json), [native 500](results/agents-native-500.json) and [Docker 500](results/agents-docker-500.json)

Those native agents each had their own tenant. With all 500 in one tenant and `REGIONAL_TENANT_WORKERS=8`, 1,980 builds finished with a 178 ms median. [Raw result](results/agents-native-500-one-tenant.json)

## Long, heavy work

When a job is nearly all computation, the sandbox has little left to save. Two agents each ran the same fixed amount of arithmetic on two threads, about 30 seconds per job.

| CPU per job | Run 1 | Run 2 |
| --- | ---: | ---: |
| Native | 56.1 s | 46.3 s |
| Docker | 45.5 s | 51.6 s |

The runs differ by more than the two systems do, so call it a tie. Four jobs each. Raw results: native [1](results/agents-burn-native-1.json) and [2](results/agents-burn-native-2.json), Docker [1](results/agents-burn-docker-1.json) and [2](results/agents-burn-docker-2.json)

[long.py](long.py) checks that long commands survive a server restart, a lost worker, cancellation and a timeout.

## Installing packages

[packages.py](packages.py) starts 30 agents on a React and TypeScript project with one lockfile. Each type-checks, tests and bundles it, eight at a time. Docker runs one container per agent, and each installs its own packages from the registry.

| 30 agents | Native | Docker |
| --- | ---: | ---: |
| Installs | 1 | 30 |
| Disk used by packages | 77 MiB | 2,030 MiB |
| Host CPU | 191 s | 222 s |
| Time until all finished | 48.5 s | 60.5 s |

One run on the same Azure machine. Most of the time is TypeScript, which costs both sides the same. Containers can share a download cache or a prepared image, which would narrow the gap. These did not. [Raw result](results/packages.json)

The drill also kills the worker during an install, adds a package, repairs a broken lockfile, and checks that a command can reach nothing but package downloads. It uses the real registry, so it is not in CI.

## Opening a large project

[scale.py](scale.py) runs a short job on a project of 5,000 files.

| Median job, submit to saved result | Embedded guest | Native guest |
| --- | ---: | ---: |
| First job on the project | 478 ms | 505 ms |
| Another job on the same revision | 431 ms | 43 ms |
| A job after editing one file | 446 ms | 53 ms |

The first row is a single job. The others are medians of ten.

## Saving the same thing

[parity.py](parity.py) runs 38 awkward commands in both guests, such as swapping directories, replacing a file with a link, and being killed partway through. Exit codes, text and the saved revision's digest must match. All 38 do. Hard links fail in the embedded guest and work here, so they are checked separately. CI runs this comparison.

## What this does not show

- One small project on one machine. It says nothing about large builds.
- The Docker control keeps its own records in SQLite, but has no replicated or shared storage. The native run used local SQLite too.
- The native guest and Docker both share the host kernel. This is not a comparison with hosted sandboxes, which usually isolate more strongly.

## Run it

```sh
cargo build --release --locked -p regional-server -p regional-worker -p regional-native-guest
python3 qualification/native/parity.py --native /bin/busybox
python3 qualification/native/scale.py --native /bin/busybox
systemd-run --user --scope -p Delegate=yes python3 qualification/native/agents.py native --bun-root DIR
python3 qualification/native/agents.py docker
```

The first two also need the [embedded guest](../../guests/embedded/README.md#build-and-exercise). The repair benchmark takes `native --bun-root DIR --guest-cgroup DIR`, with a [toolchain root](../../crates/native-guest/README.md#use-bun-node-or-python) and a delegated cgroup inside the benchmark's slice.
