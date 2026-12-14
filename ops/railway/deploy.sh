#!/usr/bin/env bash
# Deploy the committed runtime sources to the linked personal Railway project.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
context="$(mktemp -d)"
trap 'rm -rf -- "$context"' EXIT
git archive HEAD -- Cargo.toml Cargo.lock src crates examples profiles \
  guest-shell/package.json guest-shell/package-lock.json guest-shell/src \
  guests/embedded/Cargo.toml guests/embedded/Cargo.lock \
  guests/embedded/src ops/railway/Dockerfile ops/railway/start.py ops/railway/stage.py \
  | tar -xf - -C "$context"
python3 -I "$context/ops/railway/stage.py"
cp "$context/ops/railway/Dockerfile" "$context/Dockerfile"
bunx @railway/cli@5.81.1 up "$context" --path-as-root -s runtime -e production \
  --detach --message "Personal runtime $(git rev-parse --short HEAD)"
