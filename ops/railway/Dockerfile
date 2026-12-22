# Build only the two pinned SDK assets needed by the embedded host.
FROM node:24-bookworm-slim AS sdk
WORKDIR /sdk
COPY guest-shell/package.json guest-shell/package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund

FROM rust:1.100.0-bookworm AS build
WORKDIR /src
ENV CARGO_BUILD_JOBS=3 CARGO_PROFILE_RELEASE_STRIP=debuginfo
COPY guests/embedded/Cargo.* guests/embedded/build.rs guests/embedded/
COPY guests/embedded/src/ guests/embedded/src/
COPY crates/profiles/ crates/profiles/
COPY profiles/ profiles/
COPY guest-shell/src/ guest-shell/src/
COPY --from=sdk /sdk/node_modules/unkernel/dist/unkernel.wasm guest-shell/node_modules/unkernel/dist/
COPY --from=sdk /sdk/node_modules/unkernel/dist/_chunks/core.mjs guest-shell/node_modules/unkernel/dist/_chunks/
RUN cargo build --locked --release --features require-linux-sandbox --manifest-path guests/embedded/Cargo.toml && \
    mkdir /out && cp guests/embedded/target/release/regional-embedded-guest /out/
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
COPY crates/ crates/
COPY examples/ examples/
RUN cargo build --locked --release --no-default-features -p regional-server -p regional-worker && \
    cp target/release/regional-server target/release/regional-worker /out/

FROM python:3.13-slim-bookworm
COPY LICENSE THIRD_PARTY.md /usr/share/doc/regional-objects/
COPY --from=sdk /sdk/node_modules/unkernel/LICENSE /sdk/node_modules/unkernel/LICENSE-MIT /sdk/node_modules/unkernel/THIRD-PARTY.md /usr/share/doc/regional-objects/unkernel/
# The guest embeds its trusted V8 startup snapshot and needs no Cargo source tree.
COPY --from=build /out/ /usr/local/bin/
# Exercise the final filesystem without relying on a builder's Cargo cache.
RUN echo '{"command":"echo ready","files":{}}' | regional-embedded-guest --wasm-baseline-only
COPY ops/railway/ /app/
COPY ops/local_snapshot.py ops/workspace_inventory.py ops/workspace_snapshot.py ops/workspace_restore.py /app/maintenance/
RUN chmod 755 /app && chmod 444 /app/start.py
ENTRYPOINT ["python3", "-I", "-u", "/app/start.py"]
