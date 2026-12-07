#!/usr/bin/env bash
#
# Check that a Spark distribution carries the must-match library versions pinned in
# dev/must-match-versions.properties, and that the pom still agrees with those pins.
#
# Usage: dev/check-must-match-versions.sh <jars-dir> [--pom <pom.xml>] [--write-manifest <file>]
#   <jars-dir>          the distribution's jars/ directory (or a Spark home: its jars/ is used)
#   --pom <pom.xml>     also compare the pom properties with the pins (default: the repository's pom.xml)
#   --write-manifest F  write the pins, with their criticality, to F (the distribution's MUST_MATCH_VERSIONS)
#
# Exit status 0 when everything matches, 1 otherwise.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PINS="$SCRIPT_DIR/must-match-versions.properties"
POM="$SCRIPT_DIR/../pom.xml"
JARS="${1:-}"; shift || true
MANIFEST=""
while [ $# -gt 0 ]; do
  case "$1" in
    --pom) POM="${2:-}"; shift 2 ;;
    --write-manifest) MANIFEST="${2:-}"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[ -n "$JARS" ] || { sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
[ -d "$JARS/jars" ] && JARS="$JARS/jars"
[ -d "$JARS" ] || { echo "not a directory: $JARS" >&2; exit 2; }

pin() { grep -E "^$1=" "$PINS" | head -1 | cut -d= -f2; }
pom_prop() { grep -oE "<$1>[^<]+</$1>" "$POM" | head -1 | sed -E "s|</?$1>||g"; }
SPARK_PIN="$(pin spark)"; SCALA_PIN="$(pin scala)"; HADOOP_PIN="$(pin hadoop)"; ICEBERG_PIN="$(pin iceberg)"
fail=0

check_jar() { # key, criticality, glob prefix, suffix, expected
  local key=$1 crit=$2 prefix=$3 expected=$4
  local found; found="$(ls "$JARS" | sed -nE "s/^${prefix}([0-9][^/]*)\.jar$/\1/p" | head -1)"
  if [ "$found" = "$expected" ]; then echo "  ok   $key ($crit) $found"
  else echo "  FAIL $key ($crit): distribution has '${found:-none}', pin is $expected"; fail=1; fi
}
echo "must-match versions in $JARS"
check_jar spark   P0 'spark-core_2\.13-'                        "$SPARK_PIN"
check_jar scala   P0 'scala-library-'                           "$SCALA_PIN"
check_jar hadoop  P1 'hadoop-client-api-'                       "$HADOOP_PIN"
check_jar iceberg P1 'iceberg-spark-runtime-[0-9.]+_2\.13-'     "$ICEBERG_PIN"

if [ -f "$POM" ]; then
  echo "pom properties in $POM"
  check_pom() { # key, property, expected
    local found; found="$(pom_prop "$2")"
    if [ "$found" = "$3" ]; then echo "  ok   $1 <$2>$found"
    else echo "  FAIL $1: pom has <$2>${found:-none}, pin is $3"; fail=1; fi
  }
  check_pom scala scala.version "$SCALA_PIN"
  check_pom hadoop hadoop.version "$HADOOP_PIN"
  check_pom iceberg iceberg.version "$ICEBERG_PIN"
fi

if [ -n "$MANIFEST" ] && [ "$fail" = 0 ]; then
  {
    echo "# Versions that must match the driver (written by dev/check-must-match-versions.sh)"
    echo "spark=$SPARK_PIN  # P0"
    echo "scala=$SCALA_PIN  # P0"
    echo "hadoop=$HADOOP_PIN  # P1"
    echo "iceberg=$ICEBERG_PIN  # P1"
  } > "$MANIFEST"
  echo "  wrote $MANIFEST"
fi
[ "$fail" = 0 ] || { echo "must-match check FAILED"; exit 1; }
echo "must-match check passed"
