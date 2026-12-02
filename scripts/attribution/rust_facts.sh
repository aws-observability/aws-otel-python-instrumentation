#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# Collect what scan_rust.py needs to attribute the Rust standard library linked into cp-utility. Run from
# tools/cp-utility in the Rust image the Dockerfile builds it with (see rust_attribution.sh).
# Usage: rust_facts.sh <rust-target-triple> <out-dir>
set -euo pipefail
TARGET=$1
OUT=$2
mkdir -p "$OUT"

# The features the prebuilt rust-std component is built with. scan_rust.py fails if the binary links a crate this
# feature set doesn't explain, so a missing feature can't go unnoticed.
STD_FEATURES=std/backtrace,std/panic-unwind,std/std_detect_file_io,std/std_detect_dlsym_getauxval
rustup component add rust-src
LIBRARY="$(rustc --print sysroot)/lib/rustlib/src/rust/library"
(cd "$LIBRARY" && RUSTC_BOOTSTRAP=1 cargo tree -p std -e normal --target "$TARGET" --locked --features "$STD_FEATURES" \
  --prefix none -f '{p}') | sort -u > "$OUT/std-tree.txt"
(cd "$LIBRARY" && RUSTC_BOOTSTRAP=1 cargo metadata --format-version 1 --locked --filter-platform "$TARGET" \
  --features "$STD_FEATURES") > "$OUT/std-metadata.json"
echo "$LIBRARY" > "$OUT/library-dir"
rustc --print sysroot > "$OUT/sysroot"
rustc --version > "$OUT/rustc-version"

# Rebuild with symbols and line tables kept. Debug info doesn't change codegen, so this twin links exactly the code
# that ships; its DWARF lists every crate the stripped binary contains, including code that was fully inlined.
CARGO_TARGET_DIR=/tmp/cp-utility-twin CARGO_PROFILE_RELEASE_STRIP=false CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
  cargo build --release --locked --target "$TARGET"
twin="/tmp/cp-utility-twin/$TARGET/release/cp-utility"
objdump --dwarf=rawline "$twin" | grep -o '/rust/deps/[A-Za-z0-9_.-]*' | sort -u > "$OUT/linked-deps.txt"
# No grep -q: it would exit early, SIGPIPE nm, and fail the pipeline even on a match.
if nm -C "$twin" | grep 'core::unicode::unicode_data' > /dev/null; then touch "$OUT/links-unicode-data"; fi
echo "rust_facts: $(wc -l < "$OUT/std-tree.txt") std tree lines, $(wc -l < "$OUT/linked-deps.txt") linked crates" >&2
