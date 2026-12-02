# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import os
import tempfile
import unittest

import scan_rust


def write(path, text=""):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


class FakeToolchain:
    """A facts directory shaped like rust_facts.sh output, with one in-tree and one crates.io crate."""

    def __init__(self, root, rustc="1.89.0", linked=("gimli-0.32.0",), unicode=True):
        self.facts = os.path.join(root, "facts")
        sysroot = os.path.join(root, "sysroot")
        library = os.path.join(sysroot, "lib/rustlib/src/rust/library")
        registry = os.path.join(root, "registry")
        write(os.path.join(library, "std/Cargo.toml"))
        write(os.path.join(library, "compiler-builtins/LICENSE.txt"), "compiler-builtins license")
        write(os.path.join(library, "compiler-builtins/compiler-builtins/Cargo.toml"))
        write(os.path.join(registry, "gimli-0.32.0/Cargo.toml"))
        write(os.path.join(registry, "gimli-0.32.0/LICENSE-MIT"), "gimli MIT text")
        for name in ("Apache-2.0.txt", "LLVM-exception.txt", "Unicode-3.0.txt"):
            write(os.path.join(sysroot, "share/doc/rust/licenses", name), name)
        packages = [
            {
                "name": "std",
                "version": "0.0.0",
                "license": "MIT OR Apache-2.0",
                "manifest_path": os.path.join(library, "std/Cargo.toml"),
            },
            {
                "name": "compiler_builtins",
                "version": "0.1.160",
                "license": "MIT AND Apache-2.0 WITH LLVM-exception",
                "manifest_path": os.path.join(library, "compiler-builtins/compiler-builtins/Cargo.toml"),
            },
            {
                "name": "gimli",
                "version": "0.32.0",
                "license": "MIT OR Apache-2.0",
                "authors": ["A"],
                "repository": "https://github.com/gimli-rs/gimli",
                "manifest_path": os.path.join(registry, "gimli-0.32.0/Cargo.toml"),
            },
        ]
        write(os.path.join(self.facts, "std-metadata.json"), json.dumps({"packages": packages}))
        write(
            os.path.join(self.facts, "std-tree.txt"),
            "\n".join(
                [
                    f"compiler_builtins v0.1.160 ({library}/compiler-builtins/compiler-builtins)",
                    "gimli v0.32.0",
                    f"std v0.0.0 ({library}/std)",
                    f"std v0.0.0 ({library}/std) (*)",
                ]
            ),
        )
        write(os.path.join(self.facts, "linked-deps.txt"), "\n".join(f"/rust/deps/{c}" for c in linked))
        write(os.path.join(self.facts, "library-dir"), library)
        write(os.path.join(self.facts, "sysroot"), sysroot)
        write(os.path.join(self.facts, "rustc-version"), f"rustc {rustc} (29483883e 2025-08-04)")
        if unicode:
            write(os.path.join(self.facts, "links-unicode-data"))


class ScanRust(unittest.TestCase):
    def scan(self, **kwargs):
        with tempfile.TemporaryDirectory() as root:
            facts = FakeToolchain(root, **kwargs).facts
            scan_rust.main(facts, os.path.join(root, "out.json"))
            with open(os.path.join(root, "out.json"), encoding="utf-8") as f:
                return {d["Name"]: d for d in json.load(f)}

    def test_attributes_std_crates_and_static_code(self):
        deps = self.scan()
        self.assertEqual(deps["gimli"]["LicenseText"], "--- LICENSE-MIT ---\ngimli MIT text")
        # An in-tree crate under its own license is listed separately, with the license file of its workspace.
        self.assertEqual(deps["compiler_builtins"]["LicenseText"], "--- LICENSE.txt ---\ncompiler-builtins license")
        self.assertIn("Rust standard library (std)", deps)
        self.assertEqual(deps["musl libc"]["Version"], "1.2.3")
        self.assertEqual(deps["LLVM libunwind (linked by Rust std)"]["License"], "Apache-2.0 WITH LLVM-exception")
        self.assertEqual(deps["Unicode Character Database tables (Rust core::unicode)"]["License"], "Unicode-3.0")

    def test_unicode_entry_only_when_linked(self):
        self.assertFalse(any("Unicode" in n for n in self.scan(unicode=False)))

    def test_fails_when_binary_links_unattributed_crate(self):
        with self.assertRaises(SystemExit) as err:
            self.scan(linked=("gimli-0.32.0", "addr2line-0.25.0"))
        self.assertIn("addr2line", str(err.exception))

    def test_fails_on_unverified_musl_version(self):
        with self.assertRaises(SystemExit) as err:
            self.scan(rustc="1.95.0")
        self.assertIn("musl", str(err.exception))


if __name__ == "__main__":
    unittest.main()
