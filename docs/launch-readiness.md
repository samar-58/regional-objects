# Regional Objects · Post-development verification and launch readiness

**17 December 2026 · Engineering review · macOS 26.0.1 arm64**

**Keep the current architecture for a source release and a trusted, single-host preview. Publish source after reviewing historical metadata and passing CI on the exact release candidate. Keep prebuilt guest images private.** Keep Chromium opt-in. A static screenshot can catch a broken layout, but the current pass condition can also accept an empty application.

| Release surface | Decision | Evidence needed to open it |
| --- | --- | --- |
| Source for the Rust runtime, local demo and custom object | Close to ready | MIT, reporting instructions and automated checks are in the proposed changes. Review historical metadata, merge the fixes, pass Linux CI and repeat the quickstart from the tag. |
| Personal Linux installation | Suitable for a private pilot after a deployment drill | Build the exact image, exercise the guest with seccomp, restart with the volume attached, restore both databases on a fresh host and rehearse rollback. |
| Prebuilt binaries or container images | Hold distribution | Resolve the license and corresponding-source obligations for each bundled component. Record component versions, image digests, notices and patch ownership. |
| Chromium static preview | Experimental, off by default | Qualify a reviewed browser image on the actual host. Require evidence that the expected application rendered before using it as an application release gate. |
| Shared hosting, untrusted tenants or high availability | Outside the first release | Establish resource isolation, scoped worker access, fair admission, sustained load, independent storage recovery and quorum-loss fencing. |

The release scope assumes one trusted operator who builds from source, controls the project code and holds the service credentials. A second operator with the same token can replace every workspace. A public source repository can support this deployment model while the hosted-service work proceeds separately. [Single-host guide](../ops/single-host.md) · [Platform boundaries](platform.md)

## What ran

The original verification covered `65050d6`, including a clean quickstart from its Git archive. The licensing and security follow-up used the working tree based on `13ff368`. After updating dependencies, the Rust workspace tests, formatting, strict Clippy, SDK tests and typecheck, and external MCP checks passed again. Both standalone qualification crates passed locked build checks. The other results below come from the original verification. The deployment script reads committed inputs. Repeat the checks on the exact release tag.

Local tools were Rust 1.100.0, Node 24.6.0, Bun 1.3.1, TypeScript 5.9.3 and Python 3.14. Cargo used reduced debug information and disabled incremental builds to limit disk use. The jobs drills used debug host binaries and an optimized embedded guest. Results below describe this machine.

| Check | Observed result | Coverage |
| --- | --- | --- |
| Clean quickstart | **5 of 5 passed** | Approval, tenant denial, durable file calls, parked approval resumed once, both processes killed and restarted, original receipts, online backup restore. [Smoke test](../ops/demo/smoke.py) |
| Rust workspace, locked, all features | **474 passed, 0 failed, 10 ignored** | Includes three scheduled-job HTTP restart tests, log and SQLite recovery, authorization, worker, workspace and preview validation. The ten exclusions are three long simulations or WAL workloads, six timing or benchmark cases and one configured S3 test. [CI](../.github/workflows/rust.yml) |
| Build and lint | **Passed** | Workspace and embedded formatting, strict all-target Clippy, standalone runtime tests, minimal server and worker checks, log-backed scoped scheduler test and dependency boundary inspection. |
| Embedded guest and shell | **4 Rust and 32 shell tests passed** | Release guest, isolation, preboot, runtime mounts, command deadlines, invalid paths, output bounds and environment separation. The Node-only shell run skipped four embedded cases. All four ran with the rebuilt binary. [Guest](../guests/embedded/README.md) |
| SDK and external agent | **32 tests, typecheck and 3 MCP checks passed** | Request validation, retry identity, cancellation, resumed jobs and pinned reads. The loopback MCP client edited files, cancelled a parked run, replayed its decision and recovered after restart. [SDK](../sdk/typescript/README.md) · [MCP](../ops/demo/external_agent.py) |
| Python operations and fixtures | **75 passed across nine suites** | Backup and tenant recovery 10, paired workspace and portable snapshots 20, package broker and Bun cache 25, Chromium packer and React fixture 8, launcher 12. The packaging test needs Git and passed in the checkout after skipping in the archive. |
| Upgrade drill | **3 checks passed** | Legacy agent inspection, first write, reconciliation, cleanup, preserved receipts and a separate legacy restore. Its scope is the agent fixture. [Upgrade drill](../ops/upgrade/README.md) |
| Jobs, SDK and process loss | **Passed on SQLite and local replicated log** | Authentication, policy denial, cancellation, duplicate and conflicting IDs, intentional nonzero exit, private edits, artifact retention, source freshness and restart. SQLite also restored a verified database pair. [Jobs](../qualification/unkernel/jobs.md) |
| Chromium harness | **2 tests and syntax check passed** | The test substitutes a fake browser pipe. The Rust server test constructs PNGs. These validate protocol and evidence handling. A reviewed browser image was unavailable for a fresh render. [Harness tests](../profiles/chromium/preview.test.mjs) |
| Docker | **Partial** | Default deployment context prepared and Compose configuration validated. The Docker daemon was unreachable. Linux image build, startup, cgroup behavior and volume recovery still need a target-host run. |

An earlier run of the Rust suite overlapped a second build that replaced the worker executable with a different feature set. Two worker tests failed. The complete rerun with a consistent all-features binary passed both. Use separate Cargo target directories for parallel build variants or finish the tests before another build writes the same binary. Formatting differences in the initial checkout had cleared by the committed revision.

### Crash recovery and what it guarantees

The recovery drill held attempt one's result after staging, killed the worker and owner, changed the source, waited for the lease to expire, and sent the old result while attempt two was active. Each backend rejected the stale result, committed **one** output from the original input, advanced the generation once and replayed both publication decisions after another restart. The original artifact contained the input once and the result correctly reported `source_current: false`. The log ran with two of three local replicas online. [Recovery drill](../qualification/unkernel/jobs_recovery.py)

| Time from admission acknowledgement to recovered completion | SQLite | Replicated log, 2 of 3 replicas online |
| --- | ---: | ---: |
| Initial working-tree drill | 35.97 s | 35.52 s |
| Repeat at `65050d6` | 35.60 s | 35.87 s |

The relay logged dropped connections during forced process death. All four drills passed the publication assertions. These are individual observations. The offline lease is 35 seconds and permits one replacement attempt. A 30-second recovery promise measured from immediate worker loss would be incompatible with waiting out a fresh lease. Measure detection, expiry, re-claim and actual execution separately before changing that timer. [Offline claims](../crates/agent/src/offline.rs) · [Service targets](beta.md)

An offline command can execute twice. Only the winning attempt can publish the workspace result. For an external effect with an uncertain outcome, retain its identity, inspect provider evidence and reconcile before retrying. [Effects and recovery](architecture.md)

## How a project should be verified after development

1. **Pin the edit.** Read the project digest and the scratch agent's digest and generation. Record any skipped import files. Call `verify-capabilities` for that project head, check the route, dependency cache and budget. A healthy worker may be busy. A missing heartbeat leaves availability unknown.
2. **Run the project's checks.** Persist a unique run ID and submit `POST /v1/agent/checks/workspace/verify` with the source, head, base and generation. A successful admission queues work. In a disposable fork, run the project's lint, types, tests and build in fail-fast order where supported. Use separate runs for independent stages that exceed the shared budget. A reviewed `bun-frozen` layer binds the exact manifest and lock bytes, disables lifecycle scripts and supplies dependencies offline. Record unsupported tools or dependencies explicitly.
3. **Resolve the result by ID.** Poll with backoff. A lost reply calls for a receipt and report lookup using the original ID. A 409 can indicate stale inputs or a busy destination. Refresh the relevant state before resubmitting. A 422 denotes unsupported capabilities. Enforce a client wait limit and cancel pending work if needed. A failed command can still publish useful scratch diagnostics.
4. **Tie evidence to the build.** Require the matching ID and source head, completed status, successful exit, `ok: true` and `source_current: true`. Collect the exact `output.digest` before recycling the build agent. Submit any preview against that output while it is still current. A later scratch edit can leave a build report with a null output. Fetch earlier artifacts by their retained roots.
5. **Decide what can ship.** Recheck the original digest immediately before presenting a pass or promoting an artifact. Preserve the build command, dependency and image pins, logs, verdicts, screenshots and checksums outside bounded history. A source change requires a fresh check. Handle cancellation, expiry, missing evidence and unsupported stages explicitly. For a defect, preserve the failed report, repair in the project, rebuild under a fresh ID and verify both reports still resolve to their own images.

Ordinary commands have a 20-second guest budget shared with any installation, 4 KiB command and result-text limits, and an 8 KiB request limit. Long installs, workspace monorepos, native add-ons and arbitrary registry access exceed the verified Bun path. The agent keeps up to 32 detailed recent runs. Full host CI remains necessary for projects outside those limits. [Verification API and examples](project-verification.md) · [Dependency preparation](package-broker.md)

## Chromium today

**The default Rust object runtime has no browser dependency.** The embedded guest uses V8 to run the Unkernel WebAssembly kernel. The optional browser profile adds Node and a separate Chromium executable inside the disposable Linux guest. Enabling V8 alone does not install or launch Chrome. [Embedded host](../guests/embedded/README.md) · [Profile](../profiles/chromium/toolchain.json)

1. The operator prepares reviewed Linux arm64 binaries, libraries and fonts against a pinned Debian disk. The packer adds the first-party launcher and harness, creates `chromium.img` and emits a size and SHA-256 pin. The worker verifies image integrity. The operator chooses the browser bytes and owns security updates. [Packer](../ops/prepare_chromium_profile.py) · [Worker](../crates/worker/src/guest.rs)
2. A separate verifier such as `screens` accepts a preview tied to a passing build ID and digest. The owner checks the original project and forks only the selected tree. Prefer `dist`, `out`, `build` or `public`. Selecting `.` exposes the complete build tree to the preview. [Admission and reporting](../crates/server/src/workspace/verify.rs)
3. Node controls one headless browser per attempt using Chrome DevTools Protocol over private pipes. It intercepts requests at `https://preview.invalid` and serves local files. The guest has no external network device. Downloads and service workers are blocked. The launcher passes `--no-sandbox` inside the guest, so the outer isolation boundary is essential. Never transplant those flags into a native host launcher. [Driver](../profiles/chromium/preview.mjs)
4. The driver creates a fresh context for each of **375 × 800, 768 × 800 and 1280 × 800**. It waits for load and fonts, inspects layout in an isolated JavaScript world, records exceptions, console errors, clipping and horizontal overflow, then captures viewport PNGs. Rendering uses CPU, light mode, reduced motion, desktop input and scale factor 1. The narrow width exercises responsive CSS with desktop input. WebGL is disabled.
5. The owner reads the report from the committed output, matches the run and build, verifies three ordered paths, decodes each PNG, checks dimensions and SHA-256, and combines those checks with source freshness, exit status and diagnostics. Bounds include 4 MiB per PNG and 64 KiB for the report. The command has 25 seconds, the supervisor 30 seconds, guest CPU 30 seconds and the attempt lease 35 seconds. [Evidence reader](../crates/verification/src/browser.rs) · [Limits](project-verification.md#experimental-static-previews)

### What a passing screenshot misses

| Gap | Consequence | Smallest useful improvement |
| --- | --- | --- |
| A correctly sized solid PNG passes the simulated server fixture. | A blank app or delayed hydration can look successful. | Require a project-specific visible ready marker and expected state. Add a delayed-render negative fixture. Use pixel probes as supporting evidence. [Server test](../crates/server/src/tests.rs#L2730) |
| Layout is measured before animation cleanup. | Reported clipping can describe a different frame from the PNG. | Settle fonts, visible images and animations first. Check stable geometry before and after capture. Return an unstable result if the page moves. |
| All widths use desktop semantics. | Touch, virtual keyboards, mobile viewport behavior, scrolling, inaccessible controls and broken interactions can escape detection. | Name this coverage “static responsive preview”. Add explicit device settings and bounded interaction assertions for applications that need them. |
| Verification depends on routing for the first claim. The stricter initial profile, image and queue-deadline checks are conditional on a generic job. | A deployment mistake can select an unintended initial executor or leave a check pending. | Reuse the durable job claim checks and queue expiry for verifiers. Persist actual execution identity and reject mismatches before launch. [Claim logic](../crates/agent/src/offline.rs#L160) |
| A completed report reopens and decodes its PNGs on reads. | Repeated polling can consume owner CPU and storage reads. | Measure terminal read cost first. If material, cache validated evidence by immutable root, run, build and validator version. Recheck authorization, retention and source freshness on every response. |

### Performance evidence and the architecture decision

The 15 December React fixture recorded one local run per backend, including worker startup. The preview accounted for 66% and 76% of the two measured stage totals. For this fixture, the first performance experiment should time browser launch, script execution and capture separately.

| Historical macOS arm64 run | Install, four tests and build | Preview | Sum of stage times |
| --- | ---: | ---: | ---: |
| SQLite | 12.83 s | 24.66 s | 37.49 s |
| Local three-replica log | 6.79 s | 21.59 s | 28.38 s |

Both produced identical bundle and corresponding screenshot hashes. The fixture also checked the React title and pixels. The repair drill detected a narrow-screen overflow, clipping, console error and blocked external image, then verified the fix. These measurements predate the reviewed change. They provide neither a latency percentile nor an isolated comparison of storage engines. End-to-end elapsed time and the guest command timer start at different points. [React evidence](../qualification/unkernel/react-verification.md)

The current direct driver avoids a measured Playwright import cost of about 24 guest CPU seconds in one emulated experiment. The browser guest has 512 MiB of Linux RAM. The local run used a 1,100 MiB host RSS guard, which is a configured ceiling. Reserve additional host resources for the worker, owner and caches. Keep previews disabled on a 512 MB service. [Browser image and diagnostics](../guests/embedded/README.md#local-browser-image)

**For the initial release**, retain one SQLite owner, the matching artifact database, one supervised worker and disposable guests. Preserve the claim, receipt and publication protocol. The personal launcher shares one slot across logical pools, so a preview can delay both shells and builds. Make preview an explicit action after a successful build. If demand warrants it, move browser work to a separately budgeted worker with an exact route and shared, verified artifact access. Start with one browser attempt at a time. Avoid sharing browser processes or profiles across jobs. BusyBox preboot is specific to short shells. [Launcher](../ops/railway/start.py) · [Admission budgets](worker-budget.md) · [Preboot evidence](../qualification/unkernel/preboot.md)

**When interactive checks become a product requirement**, benchmark a separate native Linux worker with a pinned Playwright and Chromium pair, Chromium's browser sandbox enabled, private namespaces, denied egress, cgroup limits and a fresh sandbox per attempt. Keep the owner and existing build workers unchanged at the service boundary. The native design is proposed. A speedup still needs measurement.

Use the same fixture and host for both executors. Test delayed hydration, click **Open**, toggle **Check mobile layout**, verify counts 6 → 3 → 2, introduce a phone-only defect, repair it and retrieve each run's evidence after restart. Include wrong images, blank or swapped captures, cancelled runs, resource exhaustion and stale results. A reasonable proposed canary is 30 cold and 100 warm runs followed by eight hours of mixed builds and previews. Record queue, launch, navigation, render, capture, publish, peak charged memory and teardown separately. Require zero false passes, duplicate publications, cross-run state or surviving children. Proposed targets are healthy p95 below 30 seconds from claim to publication, cancellation cleanup p95 below two seconds and at least 25% memory headroom. These are future acceptance criteria.

## Release gates and operating procedure

### Before opening the source

- **Licensing.** Original source and documentation use [MIT](../LICENSE). The source checkout contains build instructions for third-party guest assets. The embedded executable includes Linux and BusyBox bytes. Keep binary and container distribution on hold until the exact source, scripts, configuration, notices and combination of licenses have been reviewed. [Third-party terms](../THIRD_PARTY.md) · [Contribution guide](../CONTRIBUTING.md)
- **Credentials and privacy.** The seven remote branches and eight pull request heads contained 286 commits. Including local refs brought the review to 379 commits and 1,700 distinct file revisions. Gitleaks scanned history, commit messages and exported file contents. The only findings were two synthetic test values. [Exceptions](../.gitleaks.toml) match each exact value and test path. The [density log](../qualification/density/payload-progress.jsonl) and [hot object log](../qualification/v2-commit/results/hot-object-round5.txt) now use relative paths. Earlier commits retain local paths, author names and email addresses. Review those identifiers and any new refs before opening the repository. A clean scan cannot establish that every private detail has been removed.
- **Dependencies.** The unfiltered OSV scan of ten lockfiles initially found six vulnerability advisories. Updates to serde_json, object_store with quick-xml, and MCP's Zod cleared all six locally. Three unmaintained transitive dependencies remain. Revisit chrono, humantime and paste before the [notice exceptions](../.github/osv-scanner.toml) expire on 17 March 2027. Check Dependabot on the default branch after merging, including the high-severity [Zod alert](https://github.com/advisories/GHSA-mrhx-c7xc-m3w5). The lockfile scan excludes the guest OS, downloaded binaries and container base images.
- **Reporting and automation.** Confirm the [security policy](../SECURITY.md) contact works. Enable GitHub private vulnerability reporting and check secret scanning and push protection when the repository becomes public. Run the [security workflow](../.github/workflows/security.yml) on the final refs. Its history scan covers the checkout available to the runner. Review any additional pull request refs separately.
- **Release engineering** pin one candidate SHA and run both Linux jobs with locked inputs. Include the quickstart and custom object restart tests, then verify the public tag from an empty checkout. Store the SHA, toolchain, OS, image digests, enabled features, skipped cases and reports together. The workflow currently exercises a fake Chromium pipe. Add a real browser qualification job only for releases advertising that profile. [Workflow](../.github/workflows/rust.yml)

### Before supporting a self-hosted installation

| Exercise | Pass condition |
| --- | --- |
| Fresh Linux install | Prepare from committed source, build the image, run Compose with a generated secret and fresh persistent volume. Verify the mandatory guest probe, UID drop, loopback binding, HTTPS at any external proxy, `/ready`, invalid-token denial, a real command and its pinned output. Verify unavailable profiles fail clearly. |
| Restart and resource pressure | Kill owner and worker before and after publication. Reconnect by ID, verify one output and the same receipt. Exercise cancellation, full disk, memory and PID limits, a hung child, container restart and host reboot. Require no private writes after failure and no surviving children. The personal launcher shares host limits and has no per-guest cgroup budget. |
| Backup and restore | Stop admissions, drain or cancel, fence every writer, capture authority and artifacts together, protect the trusted pin independently and transfer the backup off-host. Verify and restore to a fresh directory on a separate machine. Compare roots, file bytes, receipts, pending alarms and a cold job. Record the latest recovered write and elapsed recovery time. A one-database smoke restore covers only the simpler demo. |
| Upgrade and rollback | Rehearse old data → new reader → first new write → restart → recovery. Keep the prior image and a verified pre-upgrade pair. Fence writes and reconcile later work before reverting. The new replicated-log `TurnBatch` uses tag 2. The `3845bd9` decoder recognizes only 0 and 1. Gate mixed-version deployment and direct downgrade on explicit compatibility tests. [Log codec](../crates/log/src/entry.rs) · [Writer](../crates/runtime/src/log_backend.rs#L463) |
| Routine operations | Alert on backup age, oldest queued work, unavailable workers, retries, unknown effects, late alarms, guest kills and disk growth. The launcher's volume warning starts at 75% used and critical at 90%. Alerts alone cannot prevent an oversized write. Test token rotation, graceful drain and recovery from a missing or damaged volume. |

Use one writer per restored volume. A ready HTTP endpoint alone cannot prove a worker will run the requested profile. The personal configuration exposes the workspace and shell flow. Generic job queues require their own provisioning. [Deployment](../ops/single-host.md) · [Launcher limits](../ops/railway/README.md) · [Paired backup and recovery](portable-storage.md) · [Jobs setup](jobs.md)

### Before making capacity or availability claims

The prior five-minute warm-ingress run accepted 191.6 openings/s with tenant p99 upper bounds of 353.6 and 388.9 ms, 269 conflicts and 3,666 skipped arrivals. All 32 sampled receipts matched. The proposed joint gate of 200 openings/s and p99 under 250 ms remains open. Repeat the same trace on an idle host against the previous and candidate commits. Compare successful closes, queue age, tail latency, I/O, memory and recovered receipts. The new group commits, memory-backed SQLite and coalesced log writes need this comparison before assigning them a performance benefit. [Ingress results](../qualification/results/README.md)

A historical 60-minute log run passed its short validation. The stored eight-hour result contains no report. All five stored full endurance summaries ended under the disk-reserve guard. Repeat on an always-awake host with room above the harness's 20 GiB reserve. Keep every skipped arrival and unsuccessful request in the report. Test independent replica hosts, loss of quorum, stale ownership, restoration of the artifact store and isolation under mixed tenants before promising failover. [Soak](../qualification/soak/README.md) · [Eight-hour record](../qualification/soak/results/eight-hours.json) · [Endurance](../qualification/endurance/README.md)

## Repeat the verification

Use a clean checkout and the [CI workflow](../.github/workflows/rust.yml) for exact package installs, Linux sandbox flags and Python suites. Run feature variants sequentially within a Cargo target directory.

```sh
python3 -B ops/demo/smoke.py
cargo fmt --all --check
cargo clippy --workspace --all-features --all-targets --locked -- -D warnings
cargo test --workspace --all-features --locked --no-fail-fast
cargo test --locked -p scheduled-job
python3 -B ops/upgrade/drill.py
bun run --cwd sdk/typescript test
bunx typescript@5.9.3 --project sdk/typescript/tsconfig.json
node --test profiles/chromium/preview.test.mjs
```

After installing the locked guest dependency and building the embedded release guest for the host, repeat the real job and fault drills. Use the mandatory sandbox build in Linux CI.

```sh
REGIONAL_TEST_GUEST_BIN="$PWD/guests/embedded/target/release/regional-embedded-guest" bun run --cwd guest-shell test
cargo build --locked -p regional-worker -p regional-server -p regional-replica --features regional-worker/log,regional-server/log
python3 -B qualification/unkernel/jobs.py --bin-dir target/debug --backend sqlite --sdk
python3 -B qualification/unkernel/jobs.py --bin-dir target/debug --backend log --sdk
python3 -B qualification/unkernel/jobs_recovery.py --bin-dir target/debug --backend sqlite
python3 -B qualification/unkernel/jobs_recovery.py --bin-dir target/debug --backend log
```

For real browser testing, prepare the reviewed images and release binaries, then run the [broken and repaired page drill](../qualification/unkernel/browser_verification.py) and [React build and render drill](../qualification/unkernel/react-verification.md#repeat-the-check) on each supported backend. Archive the actual reports, image pins and screenshots. Stop new preview admissions and drain or cancel outstanding attempts before removing a profile or rotating its image.
