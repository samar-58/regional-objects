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
