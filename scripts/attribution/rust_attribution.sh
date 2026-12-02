#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# Attribute what ships inside the cp-utility binary (/bin/cp in the image), in DEPENDENCY_ATTRIBUTION's format.
# Runs inside the Rust image the Dockerfile builds cp-utility with; generate_dependency_attribution.sh starts it.
# Usage: rust_attribution.sh <cp-utility source dir, read-only> > out.json   (logs go to stderr)
#   - crates.io dependencies of cp-utility: cargo-about (tools/cp-utility/about.toml ignores dev/build dependencies,
#     which never reach the binary)
#   - the Rust standard library, the crates it uses, libunwind and musl, all statically linked: scan_rust.py
set -euo pipefail
SRC=$1
HERE=$(cd "$(dirname "$0")" && pwd)
CARGO_ABOUT_VERSION=0.9.3
case "$(uname -m)" in
  x86_64) CARGO_ABOUT_SHA256=3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4 ;;
  aarch64) CARGO_ABOUT_SHA256=eb4d9ff6ebd2518152a8308729431a04b3836e71d2bd5ead7aea69f91a71162e ;;
  *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
TARGET=$(uname -m)-unknown-linux-musl
WORK=$(mktemp -d)
cp -r "$SRC" "$WORK/cp-utility"
cd "$WORK/cp-utility"

# Prebuilt cargo-about, pinned by hash (its releases have no signed attestations).
RELEASES=https://github.com/EmbarkStudios/cargo-about/releases/download
curl -sSfL -o "$WORK/cargo-about.tgz" \
  "$RELEASES/$CARGO_ABOUT_VERSION/cargo-about-$CARGO_ABOUT_VERSION-$(uname -m)-unknown-linux-musl.tar.gz"
echo "$CARGO_ABOUT_SHA256  $WORK/cargo-about.tgz" | sha256sum -c - > /dev/null
tar -xzf "$WORK/cargo-about.tgz" -C "$WORK"
CARGO_ABOUT=$(find "$WORK" -name cargo-about -type f -perm -u+x | head -1)
"$CARGO_ABOUT" generate --locked --fail --format json > "$WORK/crates.json"

rustup target add "$TARGET" >&2
"$HERE/rust_facts.sh" "$TARGET" "$WORK/facts" >&2
python3 "$HERE/scan_rust.py" "$WORK/facts" "$WORK/std.json"

python3 - "$WORK/crates.json" "$WORK/std.json" <<'EOF'
import json, sys

with open(sys.argv[1], encoding="utf-8") as f:
    about = json.load(f)
deps = []
for crate in about["crates"]:
    p = crate["package"]
    if p["name"] == "cp-utility":  # first-party
        continue
    texts = [lic["text"] for lic in about["licenses"]
             if any(u["crate"]["name"] == p["name"] and u["crate"]["version"] == p["version"] for u in lic["used_by"])]
    deps.append({"Name": p["name"], "Version": p["version"], "License": crate["license"],
                 "URL": p.get("repository") or "UNKNOWN", "Author": ", ".join(p.get("authors") or []),
                 "LicenseText": "\n\n".join(dict.fromkeys(texts)) or "UNKNOWN", "NoticeText": "UNKNOWN"})
with open(sys.argv[2], encoding="utf-8") as f:
    for d in json.load(f):
        d.pop("Ecosystem")
        deps.append({**d, "NoticeText": "UNKNOWN"})
json.dump(deps, sys.stdout, indent=1, sort_keys=True)
print(f"rust_attribution: {len(deps)} entries", file=sys.stderr)
EOF
