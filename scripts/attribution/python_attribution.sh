#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# List the third-party Python packages installed in a directory, in DEPENDENCY_ATTRIBUTION's format.
# Runs inside the Docker image's "build" stage; generate_dependency_attribution.sh starts it.
# Usage: python_attribution.sh <site-packages dir> > out.json   (logs go to stderr)
set -euo pipefail
SITE=$1
HERE=$(cd "$(dirname "$0")" && pwd)
TOOLS=$(mktemp -d)

# pip-licenses runs from its own hash-pinned virtual environment, so its packages aren't mixed into the scan.
python3 -m venv "$TOOLS"
"$TOOLS/bin/pip" install --quiet --disable-pip-version-check --no-deps --require-hashes -r "$HERE/requirements.txt" >&2

# pathshim.sh points pip-licenses at <site> without running anything from it.
# aws-opentelemetry-distro is first-party, so it isn't listed.
PL_TARGET="$SITE" "$TOOLS/bin/pip-licenses" --python "$HERE/pathshim.sh" \
    --format=json --with-urls --with-authors --with-license-file --with-notice-file --no-license-path \
    --ignore-packages aws-opentelemetry-distro > "$TOOLS/pip-licenses.json"
python3 -I "$HERE/python_license_texts.py" "$TOOLS/pip-licenses.json" "$SITE" /dev/stdout
