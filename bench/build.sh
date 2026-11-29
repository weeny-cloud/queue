#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
arch=$(docker info --format '{{.Architecture}}')
case "$arch" in aarch64|arm64) arch=arm64;;x86_64|amd64) arch=amd64;;*) exit 1;;esac
mkdir -p "$root/target"
docker run --rm -v "$root:/src" -v wq-builder-registry:/usr/local/cargo/registry -v "wq-builder-$arch:/build" -e CARGO_TARGET_DIR=/build -w /src rust:1-slim-bookworm@sha256:bb875b0f8ce726053e259034848c471840e96bfe591fd52556178ae9a05e6126 sh -ec '
 cargo build --release --locked --features bench-segments
 cp /build/release/weeny-queue /src/target/queue-linux-bench
 cargo build --release --locked --no-default-features
 cp /build/release/weeny-queue /src/target/weeny-queue-journal-linux-'"$arch"'
 cargo build --release --locked
 cp /build/release/weeny-queue /src/target/weeny-queue-linux-'"$arch"
(cd "$root/bench" && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -o ../target/queue-bench-linux .)

