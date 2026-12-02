# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
import unittest.mock
from pathlib import Path

import check_licenses
import compare_shipped
import summarize_changes

SCRIPTS = Path(__file__).resolve().parent.parent


def dep(name, version="1.0", license_="MIT", text="t"):
    return {
        "Name": name,
        "Version": version,
        "License": license_,
        "LicenseText": text,
        "NoticeText": "UNKNOWN",
        "URL": "https://example.com",
        "Author": "a",
    }


class CompareShipped(unittest.TestCase):
    def check(self, installed, listed):
        with tempfile.TemporaryDirectory() as root:
            for name, version in installed:
                d = Path(root, "site", f"{name}-{version}.dist-info")
                d.mkdir(parents=True)
                (d / "METADATA").write_text(
                    f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n", encoding="utf-8"
                )
            Path(root, "attr.json").write_text(json.dumps(listed), encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()) as out:
                code = compare_shipped.main(os.path.join(root, "site"), os.path.join(root, "attr.json"))
        return code, out.getvalue()

    def test_match_ignores_first_party_and_extra_entries(self):
        code, _ = self.check([("certifi", "1.0"), ("aws-opentelemetry-distro", "0.1")], [dep("certifi"), dep("extra")])
        self.assertEqual(code, 0)

    def test_missing_and_wrong_version_fail(self):
        code, out = self.check([("certifi", "2.0"), ("six", "1.0")], [dep("certifi", "1.0")])
        self.assertEqual(code, 1)
        self.assertIn("not listed: six 1.0", out)
        self.assertIn("certifi: ships 2.0, listed 1.0", out)

    def test_names_are_normalized(self):
        self.assertEqual(self.check([("typing_extensions", "1.0")], [dep("typing-extensions")])[0], 0)


class Summarize(unittest.TestCase):
    def test_each_kind_of_change(self):
        old = {d["Name"]: d for d in [dep("bumped"), dep("relicensed"), dep("gone"), dep("retexted")]}
        new = {
            d["Name"]: d
            for d in [
                dep("bumped", "2.0"),
                dep("relicensed", license_="PSF-2.0"),
                dep("new"),
                dep("retexted", text="other"),
            ]
        }
        out = summarize_changes.summarize(old, new)
        self.assertIn("| version changed | bumped | 1.0 | 2.0 |", out)
        self.assertIn("| **license changed** | relicensed | 1.0 (MIT) | 1.0 (PSF-2.0) |", out)
        self.assertIn("| removed | gone | 1.0 (MIT) |  |", out)
        self.assertIn("| added | new |  | 1.0 (MIT) |", out)
        self.assertIn("| license text changed | retexted |", out)

    def test_no_changes(self):
        self.assertIn("No changes", summarize_changes.summarize({"a": dep("a")}, {"a": dep("a")}))


class TicketDraft(unittest.TestCase):
    def test_draft_lists_package_version_license_and_url(self):
        draft = check_licenses.ticket_draft([dep("typing_extensions", "4.16.0", "PSF-2.0")])
        self.assertIn("| typing_extensions | 4.16.0 | PSF-2.0 | https://example.com |", draft)

    def test_draft_goes_to_job_summary_in_actions(self):
        with tempfile.TemporaryDirectory() as root:
            summary = Path(root, "summary.md")
            with unittest.mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary)}):
                with contextlib.redirect_stdout(io.StringIO()):
                    check_licenses.write_ticket_draft([dep("x", license_="GPL-3.0-only")])
            self.assertIn("Distribution Review ticket draft", summary.read_text(encoding="utf-8"))


class CopiedCode(unittest.TestCase):
    def run_check(self, files, update_compliance=False, args=("main~1",)):
        with tempfile.TemporaryDirectory() as root:
            git = ["git", "-C", root, "-c", "user.name=t", "-c", "user.email=t@t"]
            subprocess.run(git + ["init", "-q", "-b", "main"], check=True)
            Path(root, "attribution").mkdir()
            Path(root, "attribution", "SOURCE_CODE_COMPLIANCE").write_text("copied code\n", encoding="utf-8")
            subprocess.run(git + ["add", "-A"], check=True)
            subprocess.run(git + ["commit", "-qm", "base"], check=True)
            for name, content in files.items():
                Path(root, name).parent.mkdir(parents=True, exist_ok=True)
                Path(root, name).write_text(content, encoding="utf-8")
            if update_compliance:
                Path(root, "attribution", "SOURCE_CODE_COMPLIANCE").write_text(
                    "copied code\nnew entry\n", encoding="utf-8"
                )
            subprocess.run(git + ["add", "-A"], check=True)
            subprocess.run(git + ["commit", "-qm", "pr"], check=True)
            result = subprocess.run(
                [str(SCRIPTS / "check_copied_code.sh"), *args], cwd=root, capture_output=True, text=True, check=False
            )
        return result.returncode, result.stdout

    def test_flags_copied_upstream_file(self):
        code, out = self.run_check({"src/patch.py": "# Copyright The OpenTelemetry Authors\nx = 1\n"})
        self.assertEqual(code, 1)
        self.assertIn("src/patch.py", out)

    def test_flags_gnu_and_spdx_copyright_headers(self):
        files = {
            "src/gnu.c": "/* Copyright (C) 2009 Free Software Foundation, Inc. */\n",
            "src/reuse.py": "# SPDX-FileCopyrightText: 2023 Example Contributors\n",
            "src/nospace.js": "// Copyright(c) 2020 Example Inc.\n",
            "src/upper.h": "/* COPYRIGHT (C) 2009 Example Corp. */\n",
        }
        code, out = self.run_check(files)
        self.assertEqual(code, 1)
        for name in files:
            self.assertIn(name, out)

    def test_flags_gradle_wrapper(self):
        self.assertEqual(self.run_check({"perf/gradlew": "#!/bin/sh\n"})[0], 1)

    def test_amazon_code_and_license_texts_pass(self):
        code, _ = self.run_check(
            {
                "src/new.py": "# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.\n",
                "vendor/rust-LICENSE-MIT": "Copyright (c) The Rust Project Contributors\n",
                "src/doc.py": '"""Licensor shall mean the copyright owner."""\n',
            }
        )
        self.assertEqual(code, 0)

    def test_passes_when_compliance_file_is_updated(self):
        code, _ = self.run_check({"src/patch.py": "# Copyright The OpenTelemetry Authors\n"}, update_compliance=True)
        self.assertEqual(code, 0)

    def test_all_lists_copied_files_even_when_attributed(self):
        files = {"src/patch.py": "# Copyright The OpenTelemetry Authors\n", "src/new.py": "# Copyright Amazon.com\n"}
        code, out = self.run_check(files, update_compliance=True, args=("--all",))
        self.assertEqual(code, 0)
        self.assertIn("1 files look like copied", out)
        self.assertIn("src/patch.py", out)


if __name__ == "__main__":
    unittest.main()
