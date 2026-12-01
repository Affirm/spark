#!/usr/bin/env bash
# Reads the "language" answer and uploads the matching pipeline steps.
set -euo pipefail

LANGUAGE=$(buildkite-agent meta-data get "language")

case "$LANGUAGE" in
  python) FILE="tools/spark_build_pipeline/python.yml" ;;
  kotlin) FILE="tools/spark_package_build/pipeline.yml" ;;
  *) echo "Unknown language: '$LANGUAGE' (expected python or kotlin)" >&2; exit 1 ;;
esac

buildkite-agent annotate --style info --context "language" "Build language: **${LANGUAGE^^}**"
echo "--- :pipeline: Uploading $FILE"
buildkite-agent pipeline upload "$FILE"
