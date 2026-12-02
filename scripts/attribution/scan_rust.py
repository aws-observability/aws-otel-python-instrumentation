# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Attribute the code statically linked into the shipped cp-utility binary.

Usage: python3 scan_rust.py <facts-dir> <out.json>

<facts-dir> comes from rust_facts.sh. Covers the Rust standard library, the crates.io crates std depends on, LLVM
libunwind and musl. cp-utility's own crates.io dependencies, if any, come from cargo-about (rust_attribution.sh).
"""

import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
STATIC = os.path.join(HERE, "static")
LICENSE_FILE = re.compile(r"^(LICEN[CS]E|COPYING|NOTICE|COPYRIGHT|AUTHORS)", re.IGNORECASE)
TREE_LINE = re.compile(r"^(\S+) v(\S+)(?: \((/[^)]*)\))?")
# musl bundled with each Rust toolchain's *-unknown-linux-musl target. Add an entry only after checking the
# toolchain's self-contained libc.a; an unknown toolchain fails the build rather than guessing.
MUSL_FOR_RUST = {"1.89.0": "1.2.3"}


def read(*path):
    with open(os.path.join(*path), encoding="utf-8", errors="replace") as f:
        return f.read().strip()


def license_files(directory, stop):
    """License texts in a crate directory, or its nearest parent up to <stop> (in-tree workspace crates)."""
    while True:
        names = sorted(
            n for n in os.listdir(directory) if LICENSE_FILE.match(n) and os.path.isfile(os.path.join(directory, n))
        )
        if names or os.path.realpath(directory) == os.path.realpath(stop) or directory == "/":
            return "\n\n".join(f"--- {n} ---\n{read(directory, n)}" for n in names)
        directory = os.path.dirname(directory)


def entry(ecosystem, name, version, license_, url, author, text):
    return {
        "Ecosystem": ecosystem,
        "Name": name,
        "Version": version,
        "License": license_,
        "URL": url,
        "Author": author,
        "LicenseText": text or "UNKNOWN",
    }


def main(facts, out_file):
    library = read(facts, "library-dir")
    rustc = read(facts, "rustc-version").split()[1]
    meta = {(p["name"], p["version"]): p for p in json.loads(read(facts, "std-metadata.json"))["packages"]}
    tree = set()
    for line in read(facts, "std-tree.txt").splitlines():
        m = TREE_LINE.match(line)
        if m:
            tree.add((m.group(1), m.group(2)))

    rust_text = (
        f"--- LICENSE-MIT ---\n{read(STATIC, 'rust-LICENSE-MIT')}\n\n--- LICENSE-APACHE ---\n"
        f"{read(STATIC, 'rust-LICENSE-APACHE')}"
    )
    deps, std_members, registry = [], [], set()
    for name, version in sorted(tree):
        p = meta[(name, version)]
        crate_dir = os.path.dirname(p["manifest_path"])
        if crate_dir.startswith(library):
            if p["license"] == "MIT OR Apache-2.0":
                std_members.append(name)  # Rust project code under the project's own license
                continue
            text = license_files(crate_dir, library) or rust_text
            deps.append(
                entry(
                    "cargo",
                    name,
                    version,
                    p["license"],
                    "https://github.com/rust-lang/rust",
                    "The Rust Project Contributors",
                    text,
                )
            )
        else:
            registry.add((name.replace("-", "_"), version))
            deps.append(
                entry(
                    "cargo",
                    name,
                    version,
                    p["license"],
                    p.get("repository") or "",
                    ", ".join(p.get("authors") or []),
                    license_files(crate_dir, crate_dir),
                )
            )
    deps.append(
        entry(
            "cargo",
            f"Rust standard library ({', '.join(std_members)})",
            rustc,
            "MIT OR Apache-2.0",
            "https://github.com/rust-lang/rust",
            "The Rust Project Contributors",
            rust_text,
        )
    )

    toolchain_licenses = os.path.join(read(facts, "sysroot"), "share", "doc", "rust", "licenses")
    deps.append(
        entry(
            "static",
            "LLVM libunwind (linked by Rust std)",
            rustc,
            "Apache-2.0 WITH LLVM-exception",
            "https://github.com/llvm/llvm-project",
            "LLVM Project",
            read(toolchain_licenses, "Apache-2.0.txt") + "\n\n" + read(toolchain_licenses, "LLVM-exception.txt"),
        )
    )
    if rustc not in MUSL_FOR_RUST:
        sys.exit(f"scan_rust: no verified musl version for Rust {rustc}; check the toolchain's libc.a and add it")
    musl = MUSL_FOR_RUST[rustc]
    deps.append(
        entry(
            "static",
            "musl libc",
            musl,
            "MIT",
            "https://musl.libc.org",
            "Rich Felker, et al.",
            read(STATIC, f"musl-{musl}-COPYRIGHT"),
        )
    )
    if os.path.exists(os.path.join(facts, "links-unicode-data")):
        deps.append(
            entry(
                "static",
                "Unicode Character Database tables (Rust core::unicode)",
                rustc,
                "Unicode-3.0",
                "https://www.unicode.org/license.txt",
                "Unicode, Inc.",
                read(toolchain_licenses, "Unicode-3.0.txt"),
            )
        )

    # Cross-check: every crates.io crate the binary's debug info names must be attributed.
    linked = set()
    for line in read(facts, "linked-deps.txt").splitlines():
        name, _, version = line.strip().rpartition("/")[2].rpartition("-")
        linked.add((name.replace("-", "_"), version))
    missing = sorted(linked - registry)
    if missing:
        sys.exit(f"scan_rust: binary links crates missing from std's dependency tree (check STD_FEATURES): {missing}")

    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(deps, f, indent=1, sort_keys=True)
    print(f"scan_rust: {len(deps)} entries; {len(linked)} linked crates.io crates all attributed", file=sys.stderr)


if __name__ == "__main__":
    main(*sys.argv[1:3])
