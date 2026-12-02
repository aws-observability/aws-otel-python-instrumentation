#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# Regenerate attribution/DEPENDENCY_ATTRIBUTION: the third-party code bundled in the Docker image and Lambda layer.
# Needs docker and jq; everything else runs in the images the Dockerfile builds with. See attribution/README.md.
set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
REPO_ROOT="$( cd "$SCRIPT_DIR/.." && pwd )"
WORK_DIR="$REPO_ROOT/.temp_attribution"
OUTPUT_FILE="$REPO_ROOT/attribution/DEPENDENCY_ATTRIBUTION"
TEMP_FILE="$WORK_DIR/attribution.json"
IMAGE_TAG=adot-python-attribution-build

cleanup() {
    echo "Cleaning up..."
    rm -rf "$WORK_DIR"
}

trap cleanup EXIT
rm -rf "$WORK_DIR" && mkdir -p "$WORK_DIR"

# Python dependencies: scan exactly what the Docker image installs (its "build" stage, after the gRPC removal),
# rather than a local install, which would differ in Python version and removed packages. The Lambda layer (Python
# 3.14) installs a subset of these, so this list covers both artifacts; the layer's release check confirms it.
echo "Building the Docker image's install stage..."
docker build --quiet --target build -t "$IMAGE_TAG" "$REPO_ROOT" > /dev/null

echo "Generating dependency attribution..."
TEMP_PYTHON="$WORK_DIR/python.json"
TEMP_RUST="$WORK_DIR/rust.json"
docker run --rm -v "$REPO_ROOT:/repo:ro" "$IMAGE_TAG" \
    /repo/scripts/attribution/python_attribution.sh /operator-build/workspace > "$TEMP_PYTHON"

# Generate Rust attribution for cp-utility (/bin/cp in the image), in the Rust image the Dockerfile builds it with.
echo "Generating Rust dependency attribution for cp-utility..."
RUST_IMAGE=$(awk '$1 == "FROM" && $3 == "AS" && $4 == "builder" { print $2 }' "$REPO_ROOT/Dockerfile")
docker run --rm -v "$REPO_ROOT:/repo:ro" "$RUST_IMAGE" \
    /repo/scripts/attribution/rust_attribution.sh /repo/tools/cp-utility > "$TEMP_RUST"

# Combine Python and Rust dependencies
jq -s 'add | sort_by(.Name)' "$TEMP_PYTHON" "$TEMP_RUST" > "$TEMP_FILE"

if [ -f "$OUTPUT_FILE" ]; then
    echo "Merging with existing attribution..."
    # Merge: Index by Name@Version, preserve License/NoticeText/LicenseText from old file when new value is UNKNOWN,
    # allowing manual replacement if pip-license cannot find data.
    # Version changes trigger full refresh. Removes stale entries.
    jq -s -f "$SCRIPT_DIR/attribution/merge.jq" "$OUTPUT_FILE" "$TEMP_FILE" > "${TEMP_FILE}.merged"
    mv "${TEMP_FILE}.merged" "$TEMP_FILE"
fi

echo "Applying Apache-2.0 license text where applicable..."
# Sometimes pip-license struggles to find license text specifically for Apache-2.0/Apache Software License, give it
# a hand when this happens.
# The repository's own LICENSE is the Apache-2.0 text, so no download is needed.
jq --sort-keys --rawfile apacheLicense "$REPO_ROOT/LICENSE" '
    map(
        if ((.License == "Apache-2.0" or .License == "Apache Software License") and (.LicenseText == "UNKNOWN" or .LicenseText == null or .LicenseText == "")) then
            .LicenseText = $apacheLicense
        else
            .
        end
    )
' "$TEMP_FILE" > "${TEMP_FILE}.final"
mv "${TEMP_FILE}.final" "$OUTPUT_FILE"

echo "Dependency attribution generated at: $OUTPUT_FILE ($(jq length "$OUTPUT_FILE") entries)"
