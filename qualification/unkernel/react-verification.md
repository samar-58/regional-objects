# Offline React DOM build and browser render

The [verification drill](react_verification.py) tests and bundles a small [React 19.1.1 DOM app](fixtures/react) with Bun 1.3.1 in the offline Linux arm64 guest. With `--browser`, it then renders the bundle in the pinned Chromium profile at every preview width. The original project workspace must keep its digest and generation through every check.

## Local qualification on 15 December 2026

The SQLite owner and three-replica log each passed the offline install, four tests and production build, both with and without the optional browser stage. The browser runs used the [direct Chromium profile](../../guests/embedded/README.md#local-browser-image) with a 1,100 MiB RSS guard on macOS arm64. Both runs preserved the source digest and generation and produced identical bundles and screenshots.

| Backend | Install, test and build | Preview | Browser errors, overflow or clipping |
| --- | ---: | ---: | ---: |
| SQLite | 12.83 s | 24.66 s | 0 |
| Three-replica log | 6.79 s | 21.59 s | 0 |

Each time measures one admitted check through its completed report, including worker startup. These are single local runs. Requalify under deployment resource limits before enabling a browser worker.

| Viewport | PNG bytes | SHA-256 |
| --- | ---: | --- |
| 375 × 800 | 40,007 | `fb26a6e160d34d8eb2c992d8c626b30565bd5209056d86ccb6344437f8b2b62f` |
| 768 × 800 | 45,820 | `b77b999ae735a86959983972f80e3c5c0d5b6014f3c35fb225dfe6a38d8c68d1` |
| 1280 × 800 | 48,195 | `7f1d06ab19b63f522f6763f611227d8e56f6c60dd157553647d5bce5379e56cd` |

The [repair drill](browser_verification.py) also passed on both backends. The broken mobile page reported horizontal overflow, clipped text, a console error and a blocked external image. A corrected build passed all widths. The drill checks that browser storage starts empty at each width, verifies all six screenshot digests and reloads the first report after the verifier is reused.

## What the drill checks

The fixture is a release checklist. It has a header with progress, filter buttons, six task cards and a summary of open tasks by area. React DOM's `createRoot` and `flushSync` commit the page before the load event. React 19 hoists the component's `<title>` into the document head. `index.html` has no static title or remote assets. The page reports a console error if the number of rendered cards is wrong.

The build check installs seven pinned npm archives on a fork with a frozen lock, the copyfile backend and lifecycle scripts disabled. The guest command checks for loopback-only networking, a skipped postinstall hook and no existing `dist`. It then runs `bun test`, bundles `main.jsx` with `--target=browser --format=iife --production` and copies `index.html` into `dist`. The drill requires four passing tests.

- The task helpers filter, count and toggle tasks without mutating them.
- `react-dom/server` renders all six cards, the hoisted title and the resolved source link.
- `@jridgewell/resolve-uri` resolves to 3.0.0 directly and to 3.1.3 inside `@jridgewell/trace-mapping`. This is the original scoped multiple-version case.
- React and React DOM are both 19.1.1, with Scheduler 0.26.0.

The bundle must match SHA-256 `6fbf31cd205a1346b869591b526db9acb10104687d76e179b49d383010c50fd0` (196,261 bytes).

With `--browser`, a separate `browser` verifier previews only the build's `dist` tree. Requests stay offline. Each render must meet the following checks.

- captures at 375, 768 and 1280 pixels
- the title `Release checklist - 3 of 6 done` at every width, which proves React committed
- no horizontal overflow, clipped text or console and page errors
- screenshots that read back with the reported SHA-256 and differ between widths
- 800-pixel-high PNGs that are not blank

The [PNG probe](png_probe.py) decodes each screenshot with the standard library. The React-rendered header colour `#23395b` must cover at least 5% of the pixels, and so must the body colour. No single colour may cover more than 90%. A capture also needs at least 32 distinct colours, which antialiased text provides. On macOS the browser worker gets the 1,100 MiB RSS limit from the [browser drill](browser_verification.py).

## Repeat the check

Follow the [Bun preparation steps](durable-bun.md#reproduce) through the toolchain build. Use the matching embedded guest and prepared `$work/tools` directory. Build the release binaries with log support using `cargo build --release --locked -p regional-worker -p regional-server -p regional-replica --features regional-server/log,regional-worker/log`. On the trusted preparation machine, stage these public archives in a private directory. The [cache importer](../../ops/prepare_bun_cache.py) checks each SHA-512 digest against the [lockfile](fixtures/react/bun.lock) and verifies the extracted package identity before calling the worker. Only these staging commands need registry access.

```sh
archives=$(mktemp -d)
mkdir "$archives/@jridgewell"
for spec in react-19.1.1 react-dom-19.1.1 scheduler-0.26.0; do
  curl -fsS "https://registry.npmjs.org/${spec%-*}/-/$spec.tgz" -o "$archives/$spec.tgz"
done
for spec in resolve-uri-3.0.0 resolve-uri-3.1.3 sourcemap-codec-1.6.0 trace-mapping-0.3.31; do
  curl -fsS "https://registry.npmjs.org/@jridgewell/${spec%-*}/-/$spec.tgz" \
    -o "$archives/@jridgewell/$spec.tgz"
done
for backend in sqlite log; do
  python3 -B qualification/unkernel/react_verification.py "$work/tools" "$archives" --backend "$backend"
done
```

To add the browser stage, prepare a Chromium image as described in [Chromium profile](../../guests/embedded/README.md#chromium-profile). Save the packer's JSON output, then pass it with `--browser`. The drill hard-links `chromium.img` and `debian.erofs` into its temporary directory and copies them only if linking fails.

```sh
python3 -B ops/prepare_chromium_profile.py /reviewed/browser /opt/regional/chromium > "$work/chromium.json"
for backend in sqlite log; do
  python3 -B qualification/unkernel/react_verification.py "$work/tools" "$archives" \
    --backend "$backend" --browser "$work/chromium.json"
done
```

The fixture and probe tests run without a worker, guest or network.

```sh
python3 -B -m unittest qualification/unkernel/test_react_fixture.py
```

## React DOM peer metadata

The checked-in Bun 1.3.1 lock includes React DOM's unmodified `"peerDependencies": { "react": "^19.1.1" }`. The importer requires a matching locked version declared directly in the root workspace's dependencies. It rejects missing peers, versions outside the range and nested locations that shadow the root. Supported constraints use full stable numeric versions with exact, caret, tilde or comparison operators. Space-separated comparisons must all hold within a branch. Separate alternatives with `||`.

## Supported lock entries

Use a single-project Bun v1 text lock. Keep each reviewed unscoped archive at `name-version.tgz` and each scoped archive at `@scope/name-version.tgz` under the archive directory. Use a real directory for the scope. The importer accepts stable numeric versions, lowercase npm names, default registry entries, ordinary dependencies and the peer constraints above. A nested location must point to a locked parent declaring that dependency. Repeated locations for an identical package and version reuse one cache entry if the dependency metadata and integrity agree. Different versions get separate entries.

The existing limits remain 256 lock entries, 8 MiB per file and 64 MiB across expanded tar streams. The importer rejects aliases, linked packages, custom registries, optional dependencies or peers, platform tags and native `.node` files. It never downloads packages or runs project code. To use an approved cache in a deployment, follow the [verification setup](../../docs/project-verification.md#operator-setup) for that tenant and scratch agent.

Vite, Next.js and interaction testing in the browser are outside this drill.
