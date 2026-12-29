#!/usr/bin/env bash
set -euo pipefail

release=${1:?Rust release directory required}
release=${release%/}
objcopy=${2:?objcopy executable required}
shift 2
if (( $# == 0 )); then
    printf 'A linker command is required.\n' >&2
    exit 1
fi

# Go recursively validates every library below each #cgo -L directory. Give
# it only the final staticlib, never Cargo's deps/ or build/ directories.
archive="$release/libxhysteria.a"
# Keep the cgo input checkout-local even with an external CARGO_TARGET_DIR.
native_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
case "/$release" in
    */aarch64-linux-android/release) target_dir="$native_dir/target/aarch64-linux-android" ;;
    *) target_dir="$native_dir/target" ;;
esac
link_dir="$target_dir/release/go-link"
mkdir -p -- "$link_dir"
# Publish atomically. In particular, never strip Cargo's hard-linked archive
# in place, even when objcopy or the Go command fails.
tmp=$(mktemp -d "$link_dir/.tmp.XXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
"$objcopy" --remove-section=.llvmbc --remove-section=.llvmcmd \
    "$archive" "$tmp/libxhysteria.a"
mv -f -- "$tmp/libxhysteria.a" "$link_dir/libxhysteria.a"
"$@"
