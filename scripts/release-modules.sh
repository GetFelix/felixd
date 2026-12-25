#!/usr/bin/env bash
# Build the library workloads as the components `felixd run` takes, reproducibly.
#   scripts/release-modules.sh <out-dir>
# Writes <name>.wasm for each. Like release-build.sh, builds from a clean export
# of HEAD in a throwaway directory, so the bytes do not depend on the checkout path.
set -euo pipefail

modules=(threshold summary latest route dedupe changes mask validate join)
out=$(mkdir -p "${1:?output dir}" && cd "$1" && pwd)
repo=$(git rev-parse --show-toplevel)

# Resolved, so the remapped prefix matches what rustc sees behind a symlink.
work=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$work"' EXIT
mkdir "$work/src" "$work/core"
git -C "$repo" archive HEAD | tar -x -C "$work/src"

cargo_home=${CARGO_HOME:-$HOME/.cargo}
rustup_home=${RUSTUP_HOME:-$HOME/.rustup}
export CARGO_INCREMENTAL=0

packages=()
for name in "${modules[@]}"; do packages+=(--package "$name"); done
(
  cd "$work/src/workloads"
  RUSTFLAGS="--remap-path-prefix=$work=/build \
--remap-path-prefix=$cargo_home=/cargo \
--remap-path-prefix=$rustup_home=/rustup" \
  CARGO_TARGET_DIR="$work/target" \
    cargo build --release --locked --target wasm32-unknown-unknown "${packages[@]}"
)
for name in "${modules[@]}"; do
  cp "$work/target/wasm32-unknown-unknown/release/$name.wasm" "$work/core/"
done

(cd "$work/src" && CARGO_TARGET_DIR="$work/host" \
  cargo run --quiet --locked -p felixd-runtime --example package_workloads -- \
  "$work/core" "$out" "${modules[@]}")
