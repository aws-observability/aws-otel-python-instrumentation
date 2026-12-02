#!/bin/sh
set -e
# Remove the copies even when the build fails.
trap 'rm -rf ./aws-opentelemetry-distro ./attribution' EXIT

rm -rf build
rm -rf ./aws-opentelemetry-distro ./attribution
cp -r ../../aws-opentelemetry-distro ./
# Copied-code and dependency attribution ship in the layer (see attribution/README.md).
cp -r ../../attribution ./
mkdir -p build
docker build --progress plain -t aws-opentelemetry-python-layer .
docker run --rm -v "$(pwd)/build:/out" aws-opentelemetry-python-layer