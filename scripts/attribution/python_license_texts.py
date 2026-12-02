# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Give each pip-licenses entry the text of every license file its package ships, not just the first.

Usage: python3 -I python_license_texts.py <pip-licenses.json> <site-packages dir> <out.json>
pip-licenses keeps only the first license file, so a package such as packaging (LICENSE pointing to LICENSE.APACHE and
LICENSE.BSD) would lose the texts that matter. Reads files only; nothing under the site directory is imported.
"""

import email.parser
import json
import os
import re
import sys

LICENSE_FILE = re.compile(r"^(LICEN[CS]E|COPYING|COPYRIGHT|AUTHORS)", re.IGNORECASE)


def norm(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def main(pip_licenses_json, site, out_file):
    files_by_package = {}
    for entry in os.listdir(site):
        if not entry.endswith(".dist-info"):
            continue
        dist_info = os.path.join(site, entry)
        with open(os.path.join(dist_info, "METADATA"), encoding="utf-8", errors="replace") as f:
            name = email.parser.Parser().parse(f, headersonly=True)["Name"]
        files_by_package[norm(name)] = sorted(
            os.path.join(root, f) for root, _, names in os.walk(dist_info) for f in names if LICENSE_FILE.match(f)
        )
    with open(pip_licenses_json, encoding="utf-8") as f:
        deps = json.load(f)
    for dep in deps:
        files = files_by_package.get(norm(dep["Name"]), [])
        if len(files) > 1:
            texts = []
            for path in files:
                with open(path, encoding="utf-8", errors="replace") as f:
                    texts.append(f"--- {os.path.basename(path)} ---\n{f.read().strip()}")
            dep["LicenseText"] = "\n\n".join(texts)
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(deps, f, indent=1, sort_keys=True)


if __name__ == "__main__":
    main(*sys.argv[1:4])
