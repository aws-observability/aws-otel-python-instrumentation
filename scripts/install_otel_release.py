#!/usr/bin/env python3
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Move every installed OpenTelemetry package to another core/contrib release, in place.

Used by the ``*-otel-latest`` tox environments to run the distro tests against a newer OpenTelemetry than the one
aws-opentelemetry-distro pins. Packages are grouped by the version they currently share:

- the version of ``opentelemetry-api`` (core: api, sdk, exporters, proto, propagators, ...) moves to ``--core``;
- the version of ``opentelemetry-instrumentation`` (contrib and the ``0.x`` core packages) moves to ``--contrib``;
- packages on their own version line (e.g. opentelemetry-sdk-extension-aws) are left alone.

``latest`` upgrades the group to the newest release on the index instead of a fixed version.

pip warns that aws-opentelemetry-distro's pins are no longer satisfied; that is the point of the exercise.
"""

import argparse
import subprocess
import sys
from importlib.metadata import distributions


def _installed_opentelemetry():
    found = {}
    for dist in distributions():
        name = (dist.metadata["Name"] or "").lower().replace("_", "-")
        if name.startswith("opentelemetry-"):
            found[name] = dist.version
    return found


def _requirements(installed, core, contrib):
    core_from = installed.get("opentelemetry-api")
    contrib_from = installed.get("opentelemetry-instrumentation")
    if not core_from or not contrib_from:
        sys.exit("opentelemetry-api and opentelemetry-instrumentation must be installed first")
    requirements = []
    for name, current in sorted(installed.items()):
        if current == core_from:
            target = core
        elif current == contrib_from:
            target = contrib
        else:
            print(f"keeping {name}=={current} (own version line)")
            continue
        requirements.append(name if target == "latest" else f"{name}=={target}")
    return requirements


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--core", required=True, help="opentelemetry-api/sdk version, or 'latest'")
    parser.add_argument("--contrib", required=True, help="opentelemetry-instrumentation version, or 'latest'")
    args = parser.parse_args()

    requirements = _requirements(_installed_opentelemetry(), args.core, args.contrib)
    command = [sys.executable, "-m", "pip", "install", "--upgrade", *requirements]
    print("running:", " ".join(command), flush=True)
    subprocess.check_call(command)

    for name, version in sorted(_installed_opentelemetry().items()):
        print(f"{name}=={version}")


if __name__ == "__main__":
    main()
