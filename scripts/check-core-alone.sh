#!/usr/bin/env bash
# Builds felixd-core as another project would use it for felixd's record
# formats: a crate of its own that depends on it by path, with a lock file
# resolved from scratch, not felixd's. Fails if that cannot resolve, as with
# an exact pin of a yanked version, or if it pulls in the agent, the runtime
# or an async runtime.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
# Under the repository, so rust-toolchain.toml applies, and a workspace of its
# own, so felixd's lock file does not.
dir="$root/target/core-alone"
rm -rf "$dir"
mkdir -p "$dir/src"
cat > "$dir/Cargo.toml" <<TOML
[package]
name = "core-alone"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
felixd-core = { path = "$root/crates/core" }

[workspace]
TOML
cat > "$dir/src/main.rs" <<'RS'
//! Writes an output record and reads it back with felixd-core alone.
use felixd_core::output::{self, OutputHeader};

fn main() {
    let header = OutputHeader {
        input_offset: 7,
        index: 0,
    };
    let bytes = output::encode(header, 3, b"hello");
    let record = output::decode(&bytes).expect("an output record");
    let (written, addressed) = record.output().expect("an output");
    assert_eq!(written.header, header);
    assert_eq!(written.epoch, 3);
    assert_eq!(addressed.payload, b"hello");
    println!("felixd-core decodes its own records alone");
}
RS
cd "$dir"
cargo generate-lockfile
cargo run --quiet
tree="$(cargo tree --edges normal --prefix none)"
for crate in felixd-agent felixd-runtime tokio wasmtime felix-client; do
  if grep -q "^$crate " <<<"$tree"; then
    echo "felixd-core pulls in $crate" >&2
    exit 1
  fi
done
