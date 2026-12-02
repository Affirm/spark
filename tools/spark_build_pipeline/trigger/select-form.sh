#!/usr/bin/env bash
# Uploads the parameters form for the selected language. The form ends with a step that triggers the child build.
set -euo pipefail

LANGUAGE=$(buildkite-agent meta-data get "language")

case "$LANGUAGE" in
  python) FILE="tools/spark_build_pipeline/trigger/python-form.yml" ;;
  kotlin) FILE="tools/spark_build_pipeline/trigger/kotlin-form.yml" ;;
  *) echo "Unknown language: '$LANGUAGE' (expected python or kotlin)" >&2; exit 1 ;;
esac

buildkite-agent annotate --style info --context "language" "Build language: **${LANGUAGE^^}**"
echo "--- :pipeline: Uploading $FILE"
buildkite-agent pipeline upload "$FILE"
