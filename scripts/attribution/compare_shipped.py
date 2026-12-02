# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Check that every third-party Python package an artifact contains is listed in the DEPENDENCY_ATTRIBUTION it ships.

Usage: python3 -I compare_shipped.py <site-packages dir> <DEPENDENCY_ATTRIBUTION>
Compares names and versions only, from each *.dist-info/METADATA; nothing in the directory is imported. Exits 1 if a
package is missing or listed at another version. Extra entries are fine: one file covers both the image and the
Lambda layer, and the layer installs a subset.
"""

import email.parser
import json
import os
import re
import sys

FIRST_PARTY = {"aws-opentelemetry-distro"}


def norm(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def shipped_packages(site):
    packages = {}
    for entry in sorted(os.listdir(site)):
        if entry.endswith(".dist-info"):
            with open(os.path.join(site, entry, "METADATA"), encoding="utf-8", errors="replace") as f:
                meta = email.parser.Parser().parse(f, headersonly=True)
            if norm(meta["Name"]) not in FIRST_PARTY:
                packages[norm(meta["Name"])] = (meta["Name"], meta["Version"])
    return packages


def main(site, attribution_path):
    with open(attribution_path, encoding="utf-8") as f:
        listed = {norm(d["Name"]): d["Version"] for d in json.load(f)}
    shipped = shipped_packages(site)
    missing = [f"{name} {version}" for key, (name, version) in shipped.items() if key not in listed]
    wrong = [
        f"{name}: ships {version}, listed {listed[key]}"
        for key, (name, version) in shipped.items()
        if key in listed and listed[key] != version
    ]
    for problem, items in (("not listed", missing), ("listed at another version", wrong)):
        for item in items:
            print(f"ERROR: shipped package {problem}: {item}")
    if missing or wrong:
        print(
            "The artifact's DEPENDENCY_ATTRIBUTION doesn't match what it ships. Regenerate it with "
            "scripts/generate_dependency_attribution.sh, commit it, and rebuild before releasing."
        )
        return 1
    print(f"OK: all {len(shipped)} shipped third-party Python packages are attributed")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
