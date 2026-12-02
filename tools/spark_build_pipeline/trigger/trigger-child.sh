#!/usr/bin/env bash
# Reads the language and the form answers from build metadata, validates them, and uploads one `trigger` step for
# the matching child pipeline. The child build's message is "[KOTLIN] Spark 3.5.1 affirm.dev2" (or [PYTHON]), and
# the answers are passed as build.meta_data, so the child's build-only steps read them with `meta-data get`.
#
# Child pipelines (override with env vars on the pipeline):
#   KOTLIN_CHILD_PIPELINE  default spark-test-kotlin-build-child
#   PYTHON_CHILD_PIPELINE  default spark-test-python-build-child
# The child checks out this build's branch and commit, so it finds the build-only step files below.
set -euo pipefail

LANGUAGE=$(buildkite-agent meta-data get "language")
get() { buildkite-agent meta-data get "$1" --default ""; }

# Values are validated before they are written into YAML (no quotes, `$`, or newlines can get through).
require() { # name value regex
  [ -n "$2" ] || { echo "Missing required value: $1" >&2; exit 1; }
  [[ "$2" =~ $3 ]] || { echo "Invalid value for $1: '$2'" >&2; exit 1; }
}
optional() { # name value regex
  [ -z "$2" ] || require "$1" "$2" "$3"
}
q() { local v=${1//\'/\'\'}; v=${v//\$/\$\$}; printf "'%s'" "$v"; }  # YAML single-quoted, `$` escaped for upload

VERSION_RE='^[0-9A-Za-z._-]+$'
SHA_RE='^[0-9a-f]{40}$'

SPARK_VERSION=$(get spark-version)
AFFIRM_VERSION=$(get affirm-version)
require spark-version "$SPARK_VERSION" "$VERSION_RE"
require affirm-version "$AFFIRM_VERSION" "$VERSION_RE"

META=()   # "key<TAB>value" pairs passed to the child
add() { [ -z "$2" ] || META+=("$1"$'\t'"$2"); }

case "$LANGUAGE" in
  kotlin)
    TAG="KOTLIN"; EMOJI=":kotlin:"
    CHILD="${KOTLIN_CHILD_PIPELINE:-spark-test-kotlin-build-child}"
    COMMIT=$(get commit); UPLOAD=$(get upload); JAVA=$(get java-version); MVN=$(get mvn-flags)
    require commit "$COMMIT" "$SHA_RE"
    require upload "$UPLOAD" '^(yes|no)$'
    optional java-version "$JAVA" '^[0-9]+$'
    optional mvn-flags "$MVN" '^[-A-Za-z0-9._=:, ]+$'
    add commit "$COMMIT"; add upload "$UPLOAD"; add java-version "$JAVA"; add mvn-flags "$MVN"
    [ "$UPLOAD" = "yes" ] && PUBLISH=" (PUBLISH)" || PUBLISH=" (dry run)"
    ;;
  python)
    TAG="PYTHON"; EMOJI=":python:"
    CHILD="${PYTHON_CHILD_PIPELINE:-spark-test-python-build-child}"
    APPLY=$(get apply-commit); BASE=$(get base-image); JAVA=$(get java-version)
    require apply-commit "$APPLY" "$SHA_RE"
    optional base-image "$BASE" '^[A-Za-z0-9._/:@-]+$'
    optional java-version "$JAVA" '^[0-9]+$'
    add apply-commit "$APPLY"; add base-image "$BASE"; add java-version "$JAVA"
    PUBLISH=""
    ;;
  *) echo "Unknown language: '$LANGUAGE'" >&2; exit 1 ;;
esac

add spark-version "$SPARK_VERSION"; add affirm-version "$AFFIRM_VERSION"; add language "$LANGUAGE"

MESSAGE="[$TAG] Spark $SPARK_VERSION affirm.$AFFIRM_VERSION$PUBLISH"
buildkite-agent annotate --style info --context "build-info" "**[$TAG]** Spark $SPARK_VERSION affirm.$AFFIRM_VERSION, triggering \`$CHILD\`"

{
  echo "steps:"
  echo "  - trigger: $(q "$CHILD")"
  echo "    label: $(q "$EMOJI $MESSAGE")"
  echo "    async: false"
  echo "    build:"
  echo "      message: $(q "$MESSAGE")"
  echo "      branch: $(q "$BUILDKITE_BRANCH")"
  echo "      commit: $(q "$BUILDKITE_COMMIT")"
  echo "      meta_data:"
  for kv in "${META[@]}"; do
    echo "        $(q "${kv%%$'\t'*}"): $(q "${kv#*$'\t'}")"
  done
} | tee /dev/stderr | buildkite-agent pipeline upload
