# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""License checks behind validate_dependency_attribution.sh. Stdlib only.

Usage: python3 check_licenses.py <allow-licenses config.yml> <DEPENDENCY_ATTRIBUTION>
Prints the findings; exits 1 if any dependency has an unknown or disallowed license.
"""

import json
import os
import re
import sys
from pathlib import Path

# Weak copyleft: pre-approved for unmodified redistribution, but the source must be made available.
SOURCE_AVAILABILITY = re.compile(r"(MPL|EPL|CDDL|LGPL)-|Mozilla Public License", re.IGNORECASE)


def load_allowed(config_path):
    """The `allow-licenses:` list of a dependency-review-config style file."""
    return load_allowed_text(Path(config_path).read_text(encoding="utf-8"))


def load_allowed_text(text):
    allowed, in_list = [], False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped == "allow-licenses:":
            in_list = True
        elif in_list and stripped.startswith("- "):
            allowed.append(stripped[2:].strip().strip("'\""))
        elif in_list and stripped and not stripped.startswith("#"):
            in_list = False
    return allowed


def split_top_level(expr, operator):
    """Split expr on " AND " or " OR " where it isn't inside parentheses."""
    parts, depth, start, separator = [], 0, 0, f" {operator} "
    for i, char in enumerate(expr):
        depth += {"(": 1, ")": -1}.get(char, 0)
        if depth == 0 and expr.startswith(separator, i):
            parts.append(expr[start:i])
            start = i + len(separator)
    return parts + [expr[start:]]


def satisfies(expr, allowed):
    """Whether an SPDX expression is allowed: one side of an OR is enough, every part of an AND must be allowed, and
    AND binds tighter than OR. "X WITH exception" must be on the list as written. `allowed` is lowercased."""
    expr = expr.strip()
    if expr.lower() in allowed:
        return True
    for operator, combine in (("OR", any), ("AND", all)):
        parts = split_top_level(expr, operator)
        if len(parts) > 1:
            return combine(satisfies(part, allowed) for part in parts)
    if expr.startswith("(") and expr.endswith(")"):
        return satisfies(expr[1:-1], allowed)
    return False


def is_allowed(license_string, allowed):
    """An allowlist entry (including pip's free-text names such as "MIT License") or an SPDX expression the list
    satisfies. pip joins several classifiers with ";", and every part must be allowed. Cargo's legacy "MIT/Apache-2.0"
    means "MIT OR Apache-2.0". A blank string is never allowed."""
    allowed = {a.lower() for a in allowed}

    def one(part):
        if "/" in part and " " not in part:
            part = part.replace("/", " OR ")
        return satisfies(part, allowed)

    parts = [p.strip() for p in license_string.split(";") if p.strip()]
    return license_string.strip().lower() in allowed or (bool(parts) and all(one(p) for p in parts))


def ticket_draft(disallowed):
    """Markdown to paste into a Distribution Review ticket: each package, where it comes from, and its license."""
    lines = [
        "### Distribution Review ticket draft",
        "",
        "These dependencies are bundled in the ADOT Python Docker image and/or Lambda layer under licenses that are "
        "not pre-approved for distribution. Add each package's download link (e.g. its PyPI or crates.io page for "
        "this version) before filing.",
        "",
        "| Package | Version | License | Project URL |",
        "|---|---|---|---|",
    ]
    lines += [f"| {d['Name']} | {d['Version']} | {d['License']} | {d.get('URL', '')} |" for d in disallowed]
    return "\n".join(lines) + "\n"


def write_ticket_draft(disallowed):
    draft = ticket_draft(disallowed)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:  # In GitHub Actions, put the draft on the job's summary page.
        with open(summary, "a", encoding="utf-8") as f:
            f.write(draft)
        print("A Distribution Review ticket draft is on this job's summary page.\n")
    else:
        print(draft)


def main(config_path, attribution_path):
    allowed = load_allowed(config_path)
    deps = sorted(json.loads(Path(attribution_path).read_text(encoding="utf-8")), key=lambda d: d["Name"].lower())
    unknown = [d for d in deps if d["License"] == "UNKNOWN" or d["LicenseText"] == "UNKNOWN"]
    disallowed = [d for d in deps if d["License"] != "UNKNOWN" and not is_allowed(d["License"], allowed)]
    source = [d for d in deps if d not in disallowed and SOURCE_AVAILABILITY.search(d["License"])]

    if unknown:
        print(f"❌ Found {len(unknown)} dependencies with UNKNOWN license information:\n")
        for d in unknown:
            text = "Present" if d["LicenseText"] != "UNKNOWN" else "UNKNOWN"
            print(f"  • {d['Name']} ({d['Version']}): License={d['License']}, LicenseText={text}")
        print()
    if disallowed:
        print(f"❌ Found {len(disallowed)} dependencies with disallowed licenses:\n")
        for d in disallowed:
            print(f"  • {d['Name']} ({d['Version']}): {d['License']}")
        print()
        write_ticket_draft(disallowed)
    if source:
        print("ℹ️  Weak copyleft: allowed unmodified, but the release must make the source available")
        print("   (a link to the exact version's source and a source archive):\n")
        for d in source:
            print(f"  • {d['Name']} ({d['Version']}): {d['License']}")
        print()
    return 1 if unknown or disallowed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
