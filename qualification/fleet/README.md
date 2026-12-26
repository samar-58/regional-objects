# Sleeping agents

How many agents can one machine hold, and how fast can it wake one?

The [benchmark](run.py) creates agents through the public API, each with its own file. It kills the server and worker, starts new ones and waits five seconds. It then picks random agents and times a shell command in a fresh sandbox for each. The command reads the agent's file and appends to it. The clock runs from sending the request until a polling client sees the saved result. Every reply and saved file is checked.

## Result

Apple M2 with 8 GiB of RAM, macOS, Low Power Mode, release builds, SQLite storage.

| Measure | 10,000 agents | 100,000 agents |
| --- | ---: | ---: |
| Server and worker memory while all agents sleep | 22 MiB | 18 MiB |
| Sandboxes running while all agents sleep | 0 | 0 |
| Disk per agent | 49 KiB | 49 KiB |
| Restart until the server answers | 0.27 s | 0.27 s |
| Wake, run and save, median | 372 ms | 639 ms |
| Wake, run and save, p95 | 381 ms | 1,666 ms |
| Wakes timed | 100 | 200 |

Raw results: [10,000](results/10k-m2.json) and [100,000](results/100k-m2.json)

The 100,000 run was uneven. Its first 50 wakes had a median near 390 ms, then a slow stretch raised the overall figures. The cause is unknown. The database was 4.6 GiB on a machine with 8 GiB of memory, and other work ran on the machine while the agents were being created. Each size was run once.

## Native guest on Linux

The [native guest](../../crates/native-guest/README.md) uses the kernel's own isolation instead of booting an emulated Linux for each command. Both guests ran the same commands on an Azure `Standard_D4as_v4` with 4 vCPUs, 16 GiB of RAM and Ubuntu 24.04.

| Measure | Embedded guest | Native guest |
| --- | ---: | ---: |
| Wake one of 10,000 agents, run and save, median | 423 ms | 30 ms |
| The same at p95 | 438 ms | 40 ms |
| CPU per wake, server and worker included | 412 ms | 13.5 ms |
| Saved commands per second, 32 busy tenants | 5.0 | 116 |

Each wake result is one run. The throughput runs lasted 30 seconds. A shorter 10-second run reached 141 commands per second, so expect some decline as agents collect history.

Raw results: [embedded wakes](results/10k-azure-embedded.json), [native wakes](results/10k-azure-native.json), [embedded throughput](results/throughput-azure-embedded.json) and [native throughput](results/throughput-azure-native.json)

```sh
cargo build --release --locked -p regional-server -p regional-worker -p regional-native-guest
python3 qualification/fleet/run.py --agents 10000 --wakes 300 --native /bin/busybox
python3 qualification/fleet/throughput.py --tenants 32 --seconds 30 --remote --native /bin/busybox
```

The native guest shares the host kernel, so the two are not equal security boundaries. These are short BusyBox commands on small files. They say nothing about builds, other runtimes or hosted sandboxes.

## What this does not show

- Agents woke one at a time over loopback, with no model calls. It says nothing about many agents waking together.
- The guest is a small BusyBox system. Larger toolchains start more slowly.
- Each agent holds one short file and a short history. Real agents use more disk.
- The restart keeps the operating system's file cache. It is not a machine reboot.

## Run it

```sh
npm ci --ignore-scripts --prefix guest-shell
cargo build --release --locked --manifest-path guests/embedded/Cargo.toml
cargo build --release --locked -p regional-server -p regional-worker
python3 qualification/fleet/run.py --agents 10000
```

It takes about three minutes and 500 MB of temporary disk. 100,000 agents take about 25 minutes and 5 GB. Use `--agents 300 --wakes 20` for a quick check.
