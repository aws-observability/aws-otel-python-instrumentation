#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# Flag third-party code a PR copies into the repository without updating attribution/SOURCE_CODE_COMPLIANCE.
# Usage: check_copied_code.sh <base-ref>   (run from the repository root)
#        check_copied_code.sh --all        lists every tracked file that looks copied, to check against the file
# Heuristic: a newly added file whose header names a copyright holder other than Amazon, or a well-known vendored
# file such as the Gradle wrapper. A person still writes the SOURCE_CODE_COMPLIANCE entry.
set -euo pipefail
COPYRIGHT_LINE='(Copyright|COPYRIGHT)( ?\([cC]\)| ?©)? +([0-9]{4}|The |[A-Z])|SPDX-FileCopyrightText'
COMPLIANCE=attribution/SOURCE_CODE_COMPLIANCE
if [ "${1:-}" = --all ]; then
  files=$(git ls-files)
else
  BASE=$(git merge-base "${1:?usage: check_copied_code.sh <base-ref> | --all}" HEAD)
  if ! git diff --quiet "$BASE" HEAD -- "$COMPLIANCE"; then
    echo "$COMPLIANCE is updated in this PR"
    exit 0
  fi
  files=$(git diff --name-only --diff-filter=A "$BASE" HEAD)
fi

flagged=()
while IFS= read -r file; do
  case "$file" in
    # License and notice texts are not code.
    attribution/* | *LICENSE* | *NOTICE* | *COPYING* | *COPYRIGHT*) continue ;;
    # This script, whose pattern would match itself.
    scripts/attribution/check_copied_code.sh) continue ;;
    */gradlew | gradlew | */gradlew.bat | gradlew.bat | */gradle-wrapper.jar)
      flagged+=("$file (Gradle wrapper)"); continue ;;
  esac
  if [ ! -f "$file" ] || ! grep -Iq . "$file"; then
    continue  # deleted or binary
  fi
  # A copyright line ("Copyright 2020, OpenTelemetry Authors", "Copyright (C) ...", "SPDX-FileCopyrightText: ..."),
  # not prose that mentions copyright.
  holder=$(head -n 30 "$file" | grep -E "$COPYRIGHT_LINE" |
    grep -viE 'amazon\.com|amazon web services' | head -1 || true)
  if [ -n "$holder" ]; then
    flagged+=("$file: $(echo "$holder" | sed -E 's/^[[:space:]#*/;-]*//' | cut -c1-100)")
  fi
done <<< "$files"

if [ ${#flagged[@]} -eq 0 ]; then
  echo "No copied third-party code detected"
  exit 0
fi
if [ "${1:-}" = --all ]; then
  echo "${#flagged[@]} files look like copied third-party code. Check that each is in $COMPLIANCE:"
  printf '  %s\n' "${flagged[@]}"
  exit 0
fi
echo "::error::This PR adds files that look like copied third-party code, but doesn't update $COMPLIANCE:"
printf '  %s\n' "${flagged[@]}"
echo "Add an entry for each to $COMPLIANCE: project, version, link, license text, and a note if you modified it."
exit 1
