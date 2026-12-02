#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# Release gate: check that a built artifact's attribution/DEPENDENCY_ATTRIBUTION lists every package it ships.
# Usage: check_shipped.sh --layer <layer.zip>
#        check_shipped.sh --image <image ref>   (checks linux/amd64 and linux/arm64)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

case "${1:-}" in
  --layer)
    unzip -q "$2" 'python/*' 'attribution/*' -d "$WORK"
    python3 -I "$HERE/compare_shipped.py" "$WORK/python" "$WORK/attribution/DEPENDENCY_ATTRIBUTION"
    ;;
  --image)
    for arch in amd64 arm64; do
      echo "linux/$arch:"
      # The image is FROM scratch with no command; docker create needs one but never runs it.
      cid=$(docker create --platform "linux/$arch" "$2" /bin/cp)
      mkdir -p "$WORK/$arch"
      docker cp "$cid:/autoinstrumentation" "$WORK/$arch/site"
      docker cp "$cid:/attribution" "$WORK/$arch/attribution"
      docker rm "$cid" > /dev/null
      python3 -I "$HERE/compare_shipped.py" "$WORK/$arch/site" "$WORK/$arch/attribution/DEPENDENCY_ATTRIBUTION"
    done
    ;;
  *)
    echo "Usage: $0 --layer <layer.zip> | --image <image ref>" >&2
    exit 2
    ;;
esac
