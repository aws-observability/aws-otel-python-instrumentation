#!/bin/bash
# Copies the CloudWatch plugin's span metrics processor into the distro, which bundles it for CLOUDWATCH_APM_MODE.
# Run from the repository root after changing any of these files in cloudwatch-plugin-otel.
set -euo pipefail

src="cloudwatch-plugin-otel/src/plugins/opentelemetry/cloudwatch"
dst="aws-opentelemetry-distro/src/amazon/opentelemetry/distro/_vendor/cloudwatch_plugin"

if [ ! -d "$src" ] || [ ! -d "$dst" ]; then
  echo "Please run from the aws-otel-python-instrumentation directory"
  exit 1
fi

cp "$src/version.py" "$dst/version.py"
for file in __init__.py _constants.py connector.py; do
  cp "$src/span_metrics/$file" "$dst/span_metrics/$file"
done
echo "Copied the span metrics processor of cloudwatch-plugin-otel into $dst"
