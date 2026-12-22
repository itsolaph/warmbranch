#!/usr/bin/env bash
# Builds static x86_64-unknown-linux-musl WarmBranch binaries (host service,
# guest service, and coordinator CLI) inside Docker and emits one-layer
# tarballs for `crane append`.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT_DIR/target/dist}"
mkdir -p "$OUT_DIR"

echo "==> Building static musl binaries (warmbranch-host, warmbranch-guest, warmbranch) via Docker"
docker build \
  -f "$ROOT_DIR/deploy/Dockerfile.musl" \
  --target builder \
  -t warmbranch-musl-builder:local \
  "$ROOT_DIR"

cid="$(docker create warmbranch-musl-builder:local)"
work="$(mktemp -d)"
cleanup() {
  rm -rf "$work"
  docker rm -f "$cid" >/dev/null 2>&1 || true
}
trap cleanup EXIT

for bin in warmbranch-host warmbranch-guest warmbranch; do
  docker cp "$cid:/src/target/x86_64-unknown-linux-musl/release/$bin" "$OUT_DIR/$bin"
  chmod 755 "$OUT_DIR/$bin"
done

for bin in warmbranch-host warmbranch-guest; do
  mkdir -p "$work/$bin/bin"
  cp "$OUT_DIR/$bin" "$work/$bin/bin/$bin"
  tar -C "$work/$bin" --owner=0 --group=0 -cf "$OUT_DIR/$bin.tar" bin
done

ls -lh "$OUT_DIR"/warmbranch*.tar "$OUT_DIR"/warmbranch-host "$OUT_DIR"/warmbranch-guest "$OUT_DIR"/warmbranch
file "$OUT_DIR/warmbranch-host" "$OUT_DIR/warmbranch-guest" "$OUT_DIR/warmbranch" || true
