#!/usr/bin/env bash
# Downloads the kind binary into ./bin when it is not already there.
# Usage: get-kind.sh v0.33.0
set -euo pipefail
version="$1"
root="$(cd "$(dirname "$0")/.." && pwd)"
if [ -x "$root/bin/kind" ] && "$root/bin/kind" version | grep -q "kind ${version} "; then
  exit 0
fi
arch="$(uname -m)"
case "$arch" in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; esac
os="$(uname -s | tr '[:upper:]' '[:lower:]')"
echo "Downloading kind ${version} for ${os}-${arch} into ./bin"
mkdir -p "$root/bin"
curl -fsSLo "$root/bin/kind" "https://github.com/kubernetes-sigs/kind/releases/download/${version}/kind-${os}-${arch}"
chmod +x "$root/bin/kind"
