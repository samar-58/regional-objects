#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")/../.."
venv=$(mktemp -d)
trap 'rm -rf "$venv"' EXIT
"${PYTHON:-python3}" -m venv "$venv"
"$venv/bin/python" -m pip -q install 'moto[server]==5.1.17'
cargo build --locked -p regional-server -p regional-worker --features regional-worker/s3,regional-worker/scripted-model --target-dir "$venv/build"
"$venv/bin/python" ops/regional-drill/drill.py "$venv/build/debug"
