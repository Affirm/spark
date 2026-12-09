#!/usr/bin/env bash
# Offline test of Phase 3b (--scala-version) of build-spark-package.sh: the phase is extracted from the script
# and run against a fake tarball and a fake Maven layout (file://). Needs bash, tar, curl, sha1sum.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
T="$(mktemp -d)"; trap 'rm -rf "$T"' EXIT
OLD=2.13.16; NEW=2.13.18; SPARK_VERSION=4.0.1; COMMIT=0000000000000000000000000000000000000000
D="$T/work/spark-$SPARK_VERSION-bin-hadoop3-affirm.t"; mkdir -p "$D/jars"
for a in scala-library scala-reflect scala-compiler; do echo "old $a" > "$D/jars/$a-$OLD.jar"; done
echo x > "$D/jars/spark-core_2.13-$SPARK_VERSION.jar"
BUILT_PACKAGE="spark-$SPARK_VERSION-bin-hadoop3-affirm.t.tgz"
tar -czf "$T/work/$BUILT_PACKAGE" -C "$T/work" "$(basename "$D")"
M="$T/maven/org/scala-lang"
for a in scala-library scala-reflect scala-compiler; do
  mkdir -p "$M/$a/$NEW"; echo "new $a" > "$M/$a/$NEW/$a-$NEW.jar"
  sha1sum "$M/$a/$NEW/$a-$NEW.jar" | cut -d' ' -f1 > "$M/$a/$NEW/$a-$NEW.jar.sha1"
done
# Phase 3b only
sed -n '/^# --- Phase 3b/,/^    echo "OK: repacked as/p' "$HERE/build-spark-package.sh" > "$T/phase.sh"; echo fi >> "$T/phase.sh"
run() { ( cd "$T/work"; SCALA_VERSION="$NEW" SCALA_MAVEN_BASE="file://$T/maven" SPARK_VERSION=$SPARK_VERSION COMMIT=$COMMIT \
          BUILT_PACKAGE=$BUILT_PACKAGE PACKAGE="spark-$SPARK_VERSION-bin-hadoop3-affirm.t.scala$NEW.tgz" bash -e "$T/phase.sh" ); }

run > "$T/out.log" 2>&1 || { cat "$T/out.log"; exit 1; }
OUT="$T/work/spark-$SPARK_VERSION-bin-hadoop3-affirm.t.scala$NEW.tgz"
tar -tzf "$OUT" | grep -q "scala-library-$NEW.jar" || { echo "FAIL new jar missing"; exit 1; }
! tar -tzf "$OUT" | grep -q "scala-library-$OLD.jar" || { echo "FAIL old jar present"; exit 1; }
tar -tzf "$OUT" | grep -q REPACKED-SCALA.txt || { echo "FAIL note missing"; exit 1; }
echo "ok: repack"
echo bad > "$M/scala-reflect/$NEW/scala-reflect-$NEW.jar.sha1"; rm -f "$OUT"
if run > "$T/bad.log" 2>&1; then echo "FAIL bad sha1 accepted"; exit 1; fi
grep -q "sha1 mismatch" "$T/bad.log" || { cat "$T/bad.log"; echo "FAIL wrong error"; exit 1; }
echo "ok: sha1 mismatch rejected"
