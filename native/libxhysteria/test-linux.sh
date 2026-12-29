#!/usr/bin/env bash
set -euo pipefail

native_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH='' cd -- "$native_dir/../.." && pwd)

cd "$repo_dir"
target_dir=${CARGO_TARGET_DIR:-"$native_dir/target"}
cargo test --locked --features engine --manifest-path "$native_dir/Cargo.toml"
cargo clippy --locked --all-targets --features engine --manifest-path "$native_dir/Cargo.toml" -- -D warnings
cargo build --locked --release --features engine --lib --manifest-path "$native_dir/Cargo.toml"
cargo build --locked --features probe --bins --manifest-path "$native_dir/Cargo.toml"
target_dir=$(CDPATH='' cd -- "$target_dir" && pwd)
native_hash=$(sha256sum "$target_dir/release/libxhysteria.a")
native_hash=${native_hash%% *}
bash "$native_dir/link-go.sh" "$target_dir/release" "${OBJCOPY:-objcopy}" \
    env XHYS_PROBE="${XHYS_PROBE:-$target_dir/debug/xhys-probe}" \
    XHYS_ECHO="${XHYS_ECHO:-$target_dir/debug/xhys-echo}" \
    CGO_ENABLED=1 go test -race -tags 'xhysteria_native xhysteria_interop' \
    -ldflags="-buildid=xhysteria-$native_hash" \
    ./transport/internet/xhysteria ./transport/internet/hysteria ./native/libxhysteria/interop -count=1 -timeout=180s
