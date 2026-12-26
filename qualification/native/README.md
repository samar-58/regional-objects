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

- One small project, one machine and one command at a time. It says nothing about large builds or many tenants building together.
- The Docker control keeps its own records in SQLite, but has no replicated or shared storage. The native run used local SQLite too.
- The native guest and Docker both share the host kernel. This is not a comparison with hosted sandboxes, which usually isolate more strongly.
- Package installs need a network, which neither side had.

## Run it

```sh
cargo build --release --locked -p regional-server -p regional-worker -p regional-native-guest
python3 qualification/native/parity.py --native /bin/busybox
python3 qualification/native/scale.py --native /bin/busybox
```

Both also need the [embedded guest](../../guests/embedded/README.md#build-and-exercise). The repair benchmark takes `native --bun-root DIR --guest-cgroup DIR`, with a [toolchain root](../../crates/native-guest/README.md#use-bun-node-or-python) and a delegated cgroup inside the benchmark's slice.
