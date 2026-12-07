#!/usr/bin/env bash
#
# Build the Affirm Spark 4.0.1 distribution (stock Spark + Iceberg on the executors + a single
# AWS SDK v2 version) and, optionally, upload it to the Affirm Artifactory.
#
# Runs on a Thor or a laptop. Needs: JDK 17 or newer (JAVA_HOME or `java` on PATH), git, curl,
# tar, unzip, and sha1sum/sha256sum (or shasum). A first build downloads Maven and the
# dependencies and takes a long time (tens of minutes).
#
# Safe by default: without --upload this builds, verifies and PRINTS what it would upload.
#
# Examples
#   # build + verify only
#   dev/affirm-build-and-publish.sh --name hadoop3-affirm.iceberg-1.10.1.dev1
#
#   # verify and dry-run an already built tarball
#   dev/affirm-build-and-publish.sh --skip-build --tarball spark-4.0.1-bin-hadoop3-affirm.iceberg-1.10.1.dev1.tgz
#
#   # build, verify and upload (read the key from the environment; never pass it as an argument)
#   export ARTIFACTORY_TOKEN=...          # identity token / API key with write access to generic-local
#   dev/affirm-build-and-publish.sh --name hadoop3-affirm.iceberg-1.10.1.dev1 --upload
#
#   # build and verify, then leave a copy for testing (no Artifactory contact at all)
#   dev/affirm-build-and-publish.sh --name hadoop3-affirm.test1 --copy-only --copy-to /workspace/spark-tarballs
#   dev/affirm-build-and-publish.sh --skip-build --tarball spark-4.0.1-bin-hadoop3-affirm.test1.tgz \
#       --copy-only --copy-to user@host:/some/dir        # scp target
#
# Options
#   --name NAME        tarball suffix: spark-<spark version>-bin-<NAME>.tgz (required to build)
#   --tarball FILE     an already built tarball (with --skip-build)
#   --skip-build       verify (and copy/upload) an existing tarball
#   --profiles "..."   Maven profiles (default: -Pkubernetes -Pyarn -Phive -Phive-thriftserver)
#   --copy-to DEST     after verification copy the tarball, its .sha256 and its MUST_MATCH_VERSIONS to DEST,
#                      a directory or an scp target (host:dir)
#   --copy-only        stop after the copy: do not contact Artifactory
#   --upload           upload to Artifactory (needs ARTIFACTORY_TOKEN); without it the upload stage is a dry run
#
# The must-match library versions (Spark, Scala, Iceberg, Hadoop) are pinned in dev/must-match-versions.properties;
# the build fails if the distribution or the pom disagrees, and the tarball gets a MUST_MATCH_VERSIONS file.
#
# Environment
#   ARTIFACTORY_TOKEN      required for --upload. Sent as `Authorization: Bearer <token>`.
#   ARTIFACTORY_USER       optional. If set, the token is sent as basic-auth password for this user.
#   ARTIFACTORY_AUTH       optional: "bearer" (default), "basic" (needs ARTIFACTORY_USER) or "apikey"
#                          (legacy `X-JFrog-Art-Api` header).
#   ARTIFACTORY_URL        default https://generic.affirm-build.com/artifactory
#   ARTIFACTORY_PATH       default generic-local/affirm-spark   (the path the Kotlin image Dockerfile reads)
#
# The tarball name is spark-<spark version>-bin-<name>.tgz. Published names are permanent: this
# script refuses to overwrite a name that already exists in Artifactory.

set -euo pipefail
set +x   # never trace: the token must not reach a log

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SPARK_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

NAME=""
TARBALL=""
DO_BUILD=1
DO_UPLOAD=0
COPY_TO=""
COPY_ONLY=0
PROFILES="-Pkubernetes -Pyarn -Phive -Phive-thriftserver"
ARTIFACTORY_URL="${ARTIFACTORY_URL:-https://generic.affirm-build.com/artifactory}"
ARTIFACTORY_PATH="${ARTIFACTORY_PATH:-generic-local/affirm-spark}"
ARTIFACTORY_AUTH="${ARTIFACTORY_AUTH:-bearer}"

usage() {
  awk 'NR >= 3 && /^#/ { sub(/^# ?/, ""); print; next } NR >= 3 { exit }' "$0"
  exit "${1:-2}"
}

die() { echo "error: $*" >&2; exit 1; }
say() { echo "==> $*"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --name) NAME="${2:-}"; shift 2 ;;
    --tarball) TARBALL="${2:-}"; shift 2 ;;
    --skip-build) DO_BUILD=0; shift ;;
    --upload) DO_UPLOAD=1; shift ;;
    --copy-to) COPY_TO="${2:-}"; shift 2 ;;
    --copy-only) COPY_ONLY=1; shift ;;
    --profiles) PROFILES="${2:-}"; shift 2 ;;
    -h|--help) usage 0 ;;
    *) echo "unknown argument: $1" >&2; usage 2 ;;
  esac
done

# ---------------------------------------------------------------- versions from the pom
pom_prop() {
  grep -oE "<$1>[^<]+</$1>" "$SPARK_ROOT/pom.xml" | head -1 | sed -E "s|</?$1>||g"
}
# the first <version> in the pom is the parent's (org.apache:apache); read the project's own
SPARK_VERSION="$(sed -n '/<artifactId>spark-parent_/,/<\/version>/p' "$SPARK_ROOT/pom.xml" | grep -m1 -oE '<version>[^<]+</version>' | sed -E 's|</?version>||g')"
ICEBERG_VERSION="$(pom_prop iceberg.version)"
AWS_SDK_VERSION="$(pom_prop aws.java.sdk.v2.version)"
HADOOP_VERSION="$(pom_prop hadoop.version)"
[ -n "$SPARK_VERSION" ] && [ -n "$ICEBERG_VERSION" ] && [ -n "$AWS_SDK_VERSION" ] && [ -n "$HADOOP_VERSION" ] \
  || die "could not read versions from $SPARK_ROOT/pom.xml"

# ---------------------------------------------------------------- tools
sha_of() { # $1 = algorithm (1|256), $2 = file
  if command -v "sha$1sum" >/dev/null 2>&1; then "sha$1sum" "$2" | cut -d' ' -f1
  elif command -v shasum >/dev/null 2>&1; then shasum -a "$1" "$2" | cut -d' ' -f1
  else die "need sha$1sum or shasum"; fi
}

preflight() {
  for t in git curl tar unzip; do command -v "$t" >/dev/null 2>&1 || die "missing tool: $t"; done
  if [ "$DO_BUILD" = 1 ]; then
    local java_bin="${JAVA_HOME:+$JAVA_HOME/bin/}java"
    command -v "$java_bin" >/dev/null 2>&1 || die "no java found (set JAVA_HOME to a JDK 17 or newer)"
    local major
    major="$("$java_bin" -version 2>&1 | head -1 | sed -E 's/.*version "([0-9]+)[."].*/\1/')"
    [ "${major:-0}" -ge 17 ] 2>/dev/null || die "JDK 17 or newer is required (found: $("$java_bin" -version 2>&1 | head -1))"
    say "java: $("$java_bin" -version 2>&1 | head -1)"
  fi
}

# ---------------------------------------------------------------- build
build() {
  [ -n "$NAME" ] || die "--name is required to build (the tarball is spark-$SPARK_VERSION-bin-<name>.tgz)"
  say "building spark-$SPARK_VERSION-bin-$NAME.tgz (profiles: $PROFILES)"
  export MAVEN_OPTS="${MAVEN_OPTS:--Xss128m -Xmx6g -XX:ReservedCodeCacheSize=512m}"
  ( cd "$SPARK_ROOT" && ./dev/make-distribution.sh --name "$NAME" --tgz $PROFILES -DskipTests )
  TARBALL="$SPARK_ROOT/spark-$SPARK_VERSION-bin-$NAME.tgz"
  [ -f "$TARBALL" ] || die "build finished but $TARBALL was not produced"
  add_manifest
}

# Writes MUST_MATCH_VERSIONS (the pins, checked against the built jars) into the tarball.
add_manifest() {
  say "adding MUST_MATCH_VERSIONS to $(basename "$TARBALL")"
  local tmp top
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/affirm-spark-manifest.XXXXXX")"
  tar -xzf "$TARBALL" -C "$tmp"
  top="$(find "$tmp" -mindepth 1 -maxdepth 1 -type d | head -1)"
  [ -n "$top" ] || die "tarball is empty"
  bash "$SPARK_ROOT/dev/check-must-match-versions.sh" "$top/jars" --write-manifest "$top/MUST_MATCH_VERSIONS" \
    || die "the distribution does not carry the pinned must-match versions"
  tar -czf "$TARBALL.tmp" -C "$tmp" "$(basename "$top")" && mv "$TARBALL.tmp" "$TARBALL"
  rm -rf "$tmp"
}

# ---------------------------------------------------------------- verify
verify() {
  [ -f "$TARBALL" ] || die "tarball not found: $TARBALL"
  say "verifying $TARBALL"
  local tmp; tmp="$(mktemp -d "${TMPDIR:-/tmp}/affirm-spark-verify.XXXXXX")"
  tar -xzf "$TARBALL" -C "$tmp"
  local dist; dist="$(find "$tmp" -mindepth 1 -maxdepth 1 -type d | head -1)"
  [ -n "$dist" ] || die "tarball is empty"
  local jars="$dist/jars" fail=0

  need_jar() { # $1 = glob under jars/
    if ls "$jars"/$1 >/dev/null 2>&1; then echo "  ok   $(basename "$(ls "$jars"/$1 | head -1)")"
    else echo "  FAIL missing jars/$1"; fail=1; fi
  }
  need_jar "spark-core_2.13-$SPARK_VERSION.jar"
  need_jar "spark-kubernetes_2.13-$SPARK_VERSION.jar"
  need_jar "iceberg-spark-runtime-4.0_2.13-$ICEBERG_VERSION.jar"
  need_jar "iceberg-aws-bundle-$ICEBERG_VERSION.jar"
  need_jar "hadoop-aws-$HADOOP_VERSION.jar"
  need_jar "bundle-$AWS_SDK_VERSION.jar"
  need_jar "spark-hadoop-cloud_2.13-$SPARK_VERSION.jar"

  local n_bundle; n_bundle="$(ls "$jars"/bundle-*.jar 2>/dev/null | wc -l | tr -d ' ')"
  if [ "$n_bundle" != "1" ]; then echo "  FAIL expected exactly one bundle-*.jar, found $n_bundle"; fail=1; else echo "  ok   exactly one AWS SDK bundle jar"; fi
  if ls "$jars"/bundle-2.24.6.jar >/dev/null 2>&1; then echo "  FAIL hadoop-aws's transitive bundle-2.24.6.jar is present"; fail=1; fi

  for f in kubernetes/dockerfiles/spark/entrypoint.sh python/pyspark python/lib bin sbin; do
    if [ -e "$dist/$f" ]; then echo "  ok   $f"; else echo "  FAIL missing $f (the DT image Dockerfile moves it)"; fail=1; fi
  done

  echo "  --- must-match versions (dev/check-must-match-versions.sh)"
  if ! bash "$SPARK_ROOT/dev/check-must-match-versions.sh" "$jars" --pom "$SPARK_ROOT/pom.xml"; then fail=1; fi
  if [ -f "$dist/MUST_MATCH_VERSIONS" ]; then echo "  ok   MUST_MATCH_VERSIONS manifest present"
  else echo "  note: no MUST_MATCH_VERSIONS manifest in this tarball (built before the pins check)"; fi

  echo "  --- AWS SDK single-version audit (dev/check-aws-sdk-jars.sh, expected $AWS_SDK_VERSION)"
  if ! bash "$SPARK_ROOT/dev/check-aws-sdk-jars.sh" "$jars" "$AWS_SDK_VERSION"; then fail=1; fi

  rm -rf "$tmp"
  [ "$fail" = 0 ] || die "verification failed; nothing will be uploaded"
  say "verification passed"
}

# ---------------------------------------------------------------- upload
# Credentials go to curl on stdin as a config file, so they never appear in the process list.
curl_auth_config() {
  case "$ARTIFACTORY_AUTH" in
    bearer) printf 'header = "Authorization: Bearer %s"\n' "$ARTIFACTORY_TOKEN" ;;
    basic)  [ -n "${ARTIFACTORY_USER:-}" ] || die "ARTIFACTORY_AUTH=basic needs ARTIFACTORY_USER"
            printf 'user = "%s:%s"\n' "$ARTIFACTORY_USER" "$ARTIFACTORY_TOKEN" ;;
    apikey) printf 'header = "X-JFrog-Art-Api: %s"\n' "$ARTIFACTORY_TOKEN" ;;
    *) die "unknown ARTIFACTORY_AUTH: $ARTIFACTORY_AUTH (use bearer, basic or apikey)" ;;
  esac
}

upload() {
  local file base url sha1 sha256 size code
  # fail fast, before hashing a >1 GB file or touching the network
  if [ "$DO_UPLOAD" = 1 ] && [ -z "${ARTIFACTORY_TOKEN:-}" ]; then die "--upload needs ARTIFACTORY_TOKEN in the environment"; fi
  file="$TARBALL"; base="$(basename "$file")"
  url="$ARTIFACTORY_URL/$ARTIFACTORY_PATH/$base"
  sha1="$(sha_of 1 "$file")"; sha256="$(sha_of 256 "$file")"
  size="$(wc -c < "$file" | tr -d ' ')"

  say "target: $url"
  echo "  size:   $size bytes"
  echo "  sha1:   $sha1"
  echo "  sha256: $sha256"

  # Read-only existence check (the repository allows anonymous reads on the Affirm network).
  code="$(curl -sS -o /dev/null -w '%{http_code}' -I "$url" || echo 000)"
  case "$code" in
    200) die "$base already exists in Artifactory; published names are permanent. Pick a new --name." ;;
    404) echo "  target does not exist yet (HTTP 404): ok" ;;
    000) die "could not reach $ARTIFACTORY_URL (are you on the Affirm network / VPN?)" ;;
    *)   echo "  note: existence check returned HTTP $code; continuing" ;;
  esac

  if [ "$DO_UPLOAD" != 1 ]; then
    say "dry run: nothing uploaded. Re-run with --upload (and ARTIFACTORY_TOKEN set) to publish."
    return 0
  fi
  [ -n "${ARTIFACTORY_TOKEN:-}" ] || die "--upload needs ARTIFACTORY_TOKEN in the environment"

  say "uploading ..."
  curl_auth_config | curl -sS --fail-with-body -K - -X PUT \
      -H "X-Checksum-Sha1: $sha1" -H "X-Checksum-Sha256: $sha256" \
      -T "$file" "$url" > /dev/null \
    || die "upload failed (HTTP error above). The token needs write access to $ARTIFACTORY_PATH (generic-local-writers)."

  say "verifying the uploaded artifact"
  local info; info="$(curl_auth_config | curl -sS --fail-with-body -K - "$ARTIFACTORY_URL/api/storage/$ARTIFACTORY_PATH/$base")" \
    || die "uploaded, but could not read it back"
  echo "$info" | grep -q "$sha256" || die "uploaded, but Artifactory's sha256 does not match the local file"
  say "uploaded and checksum-verified: $url"
  echo "Use it in a DT's build-config.yaml as:  spark_package: $base"
}

# ---------------------------------------------------------------- copy for testing
copy_out() {
  [ -n "$COPY_TO" ] || return 0
  local base sha256 tmp
  base="$(basename "$TARBALL")"; sha256="$(sha_of 256 "$TARBALL")"
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/affirm-spark-copy.XXXXXX")"
  echo "$sha256  $base" > "$tmp/$base.sha256"
  tar -xzOf "$TARBALL" --wildcards '*/MUST_MATCH_VERSIONS' > "$tmp/$base.MUST_MATCH_VERSIONS" 2>/dev/null || rm -f "$tmp/$base.MUST_MATCH_VERSIONS"
  case "$COPY_TO" in
    *:*) command -v scp >/dev/null 2>&1 || die "scp not found"
         scp -q "$TARBALL" "$tmp"/* "$COPY_TO/" || die "scp to $COPY_TO failed" ;;
    *)   mkdir -p "$COPY_TO" && cp "$TARBALL" "$tmp"/* "$COPY_TO/" ;;
  esac
  rm -rf "$tmp"
  say "copied $base (sha256 $sha256) and its .sha256 / .MUST_MATCH_VERSIONS files to $COPY_TO"
  echo "  to try it: tar -xzf $base, then bin/spark-shell; or serve the directory (python3 -m http.server) and"
  echo "  fetch it from an image build. Nothing was uploaded to Artifactory."
}

# ---------------------------------------------------------------- main
preflight
if [ "$DO_BUILD" = 1 ]; then
  build
else
  [ -n "$TARBALL" ] || die "--skip-build needs --tarball <path>"
fi
verify
copy_out
if [ "$COPY_ONLY" = 1 ]; then say "copy-only: Artifactory not contacted"; exit 0; fi
upload
