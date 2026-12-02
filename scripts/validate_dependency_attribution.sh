#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
set -e

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
REPO_ROOT="$( cd "$SCRIPT_DIR/.." && pwd )"
ATTRIBUTION_FILE="$REPO_ROOT/attribution/DEPENDENCY_ATTRIBUTION"
# Shown in messages relative to the repository root, the same on every machine.
ATTRIBUTION_NAME=attribution/DEPENDENCY_ATTRIBUTION

usage() {
    echo "Usage: $0 <license-config.yml>"
    echo "Example: $0 .github/allowed-licenses.yml"
    exit 1
}

if [ $# -ne 1 ]; then
    usage
fi

CONFIG_FILE="$1"

if [ ! -f "$CONFIG_FILE" ]; then
    echo "Error: Config file not found: $CONFIG_FILE"
    exit 1
fi

if [ ! -f "$ATTRIBUTION_FILE" ]; then
    echo "Error: Attribution file not found: $ATTRIBUTION_NAME"
    echo "Run ./scripts/generate_dependency_attribution.sh first"
    exit 1
fi

echo "Validating dependency licenses..."

# Checks every license string, including SPDX expressions such as "MIT OR Apache-2.0", against the allow list.
if python3 "$SCRIPT_DIR/attribution/check_licenses.py" "$CONFIG_FILE" "$ATTRIBUTION_FILE"; then
    echo "✅ All dependency licenses are valid and allowed"
    exit 0
else
    echo "To resolve UNKNOWN licenses:"
    echo "  1. Manually add license information to $ATTRIBUTION_NAME"
    echo "     (kept on regeneration while the version is unchanged)"
    echo "  2. Ensure package metadata includes license info"
    echo ""
    echo "To resolve disallowed licenses:"
    echo "  1. Open a Distribution Review ticket with OSPO; once the license is approved for this product, add it to"
    echo "     allow-licenses in $CONFIG_FILE, or"
    echo "  2. Remove dependency, or"
    echo "  3. Find alternative with allowed license"
    exit 1
fi
