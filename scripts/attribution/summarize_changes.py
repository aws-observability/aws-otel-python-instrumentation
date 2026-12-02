# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Summarize how DEPENDENCY_ATTRIBUTION changed, as Markdown for a PR description or job summary.

Usage: python3 summarize_changes.py <old DEPENDENCY_ATTRIBUTION> <new DEPENDENCY_ATTRIBUTION>
Either file may be "-" for an empty list (e.g. when the file is new).
"""

import json
import sys


def load(path):
    if path == "-":
        return {}
    with open(path, encoding="utf-8") as f:
        return {d["Name"]: d for d in json.load(f)}


def summarize(old, new):
    rows = []
    for name in sorted(old.keys() | new.keys(), key=str.lower):
        before, after = old.get(name), new.get(name)
        if before is None:
            rows.append(("added", name, "", f"{after['Version']} ({after['License']})"))
        elif after is None:
            rows.append(("removed", name, f"{before['Version']} ({before['License']})", ""))
        elif before["License"] != after["License"]:
            rows.append(
                (
                    "**license changed**",
                    name,
                    f"{before['Version']} ({before['License']})",
                    f"{after['Version']} ({after['License']})",
                )
            )
        elif before["Version"] != after["Version"]:
            rows.append(("version changed", name, before["Version"], after["Version"]))
        elif before["LicenseText"] != after["LicenseText"] or before["NoticeText"] != after["NoticeText"]:
            rows.append(("license text changed", name, before["Version"], after["Version"]))
    if not rows:
        return "No changes to bundled third-party dependencies."
    lines = ["| Change | Dependency | Before | After |", "|---|---|---|---|"]
    lines += [f"| {change} | {name} | {before} | {after} |" for change, name, before, after in rows]
    return "\n".join(lines)


if __name__ == "__main__":
    print(summarize(load(sys.argv[1]), load(sys.argv[2])))
