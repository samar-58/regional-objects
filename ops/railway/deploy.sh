#!/usr/bin/env bash
# Build a private Docker context from committed sources, optionally for Railway.
set -euo pipefail
repo="$(git rev-parse --show-toplevel)"
if [[ $# == 0 ]]; then
  context="$(mktemp -d)"
elif [[ $# == 2 && $1 == --prepare && -n $2 ]]; then
  context=$2
  [[ "$context" == /* ]] || context="$PWD/$context"
  # Never overlay or clean up a caller's existing directory.
  mkdir -m 700 -- "$context"
else
  echo "Usage: $0 [--prepare NEW_DIRECTORY]" >&2
  exit 2
fi
trap 'rm -rf -- "$context"' EXIT
cd "$repo"
git archive HEAD -- Cargo.toml Cargo.lock src crates examples profiles \
  guest-shell/package.json guest-shell/package-lock.json guest-shell/src \
  guests/embedded/Cargo.toml guests/embedded/Cargo.lock guests/embedded/build.rs \
  guests/embedded/src ops/railway/Dockerfile ops/railway/start.py ops/railway/stage.py \
  ops/local_snapshot.py ops/workspace_inventory.py ops/workspace_snapshot.py ops/workspace_restore.py \
  | tar -xf - -C "$context"
python3 -I "$context/ops/railway/stage.py"
cp "$context/ops/railway/Dockerfile" "$context/Dockerfile"
if [[ $# != 0 ]]; then
  trap - EXIT
  printf 'Prepared Docker context at %s\n' "$context"
  exit 0
fi
bunx @railway/cli@5.81.1 up "$context" --path-as-root -s runtime -e production \
  --detach --message "Personal runtime $(git rev-parse --short HEAD)"
