# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import python_license_texts

SCRIPTS = Path(__file__).resolve().parent.parent


def dep(name, version="1.0", **fields):
    entry = {"Name": name, "Version": version, "License": "MIT", "LicenseText": "t", "NoticeText": "UNKNOWN"}
    entry.update(fields)
    return entry


class Merge(unittest.TestCase):
    """merge.jq, which keeps manual fixes in the committed file when a fresh scan reports UNKNOWN."""

    def merge(self, committed, scanned):
        with tempfile.TemporaryDirectory() as root:
            paths = []
            for name, data in (("committed.json", committed), ("scanned.json", scanned)):
                Path(root, name).write_text(json.dumps(data), encoding="utf-8")
                paths.append(str(Path(root, name)))
            out = subprocess.run(
                ["jq", "-s", "-f", str(SCRIPTS / "merge.jq"), *paths], capture_output=True, text=True, check=True
            ).stdout
        return {e["Name"]: e for e in json.loads(out)}

    def test_manual_fix_kept_while_version_is_unchanged(self):
        merged = self.merge(
            [dep("a", License="BSD-2-Clause", LicenseText="fixed")],
            [dep("a", License="UNKNOWN", LicenseText="UNKNOWN")],
        )
        self.assertEqual((merged["a"]["License"], merged["a"]["LicenseText"]), ("BSD-2-Clause", "fixed"))

    def test_new_version_drops_manual_fix(self):
        merged = self.merge([dep("a", License="BSD-2-Clause")], [dep("a", "2.0", License="UNKNOWN")])
        self.assertEqual(merged["a"]["License"], "UNKNOWN")

    def test_scan_wins_when_known_and_removed_packages_drop(self):
        merged = self.merge([dep("a"), dep("gone")], [dep("a", License="Apache-2.0"), dep("new")])
        self.assertEqual(merged["a"]["License"], "Apache-2.0")
        self.assertEqual(sorted(merged), ["a", "new"])


class LicenseTexts(unittest.TestCase):
    def run_main(self, files):
        with tempfile.TemporaryDirectory() as root:
            info = Path(root, "site", "packaging-1.0.dist-info")
            (info / "licenses").mkdir(parents=True)
            (info / "METADATA").write_text("Metadata-Version: 2.1\nName: packaging\nVersion: 1.0\n", encoding="utf-8")
            for name, text in files.items():
                (info / "licenses" / name).write_text(text, encoding="utf-8")
            Path(root, "in.json").write_text(
                json.dumps([dep("packaging", LicenseText="first file only")]), encoding="utf-8"
            )
            python_license_texts.main(Path(root, "in.json"), Path(root, "site"), Path(root, "out.json"))
            return json.loads(Path(root, "out.json").read_text(encoding="utf-8"))[0]["LicenseText"]

    def test_every_license_file_is_kept(self):
        text = self.run_main({"LICENSE": "see both", "LICENSE.APACHE": "apache", "LICENSE.BSD": "bsd"})
        for part in ("--- LICENSE ---\nsee both", "--- LICENSE.APACHE ---\napache", "--- LICENSE.BSD ---\nbsd"):
            self.assertIn(part, text)

    def test_single_license_file_keeps_pip_licenses_text(self):
        self.assertEqual(self.run_main({"LICENSE": "only"}), "first file only")


if __name__ == "__main__":
    unittest.main()
