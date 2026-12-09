#!/usr/bin/env bash
# Offline test of `affirm-build-and-publish.sh --scala-version`: fake tarball + fake Maven layout (file://).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
T="$(mktemp -d)"; trap 'rm -rf "$T"' EXIT
pom() { grep -oE "<$1>[^<]+</$1>" "$ROOT/pom.xml" | head -1 | sed -E "s|</?$1>||g"; }
SV="$(sed -n '/<artifactId>spark-parent_/,/<\/version>/p' "$ROOT/pom.xml" | grep -m1 -oE '<version>[^<]+</version>' | sed -E 's|</?version>||g')"
IV="$(pom iceberg.version)"; AV="$(pom aws.java.sdk.v2.version)"; HV="$(pom hadoop.version)"
OLD=2.13.16; NEW=2.13.18
D="$T/spark-$SV-bin-t"; mkdir -p "$D/jars" "$D/kubernetes/dockerfiles/spark" "$D/python/lib" "$D/bin" "$D/sbin" "$D/python/pyspark"
touch "$D/kubernetes/dockerfiles/spark/entrypoint.sh"
for j in spark-core_2.13-$SV spark-kubernetes_2.13-$SV iceberg-spark-runtime-4.0_2.13-$IV iceberg-aws-bundle-$IV hadoop-aws-$HV bundle-$AV spark-hadoop-cloud_2.13-$SV; do echo x > "$D/jars/$j.jar"; done
# the AWS audit reads the SDK version embedded in the iceberg bundle
mkdir -p "$T/b/META-INF/maven/software.amazon.awssdk/x"; echo "version=$AV" > "$T/b/META-INF/maven/software.amazon.awssdk/x/pom.properties"
rm -f "$D/jars/iceberg-aws-bundle-$IV.jar"; (cd "$T/b" && zip -qr "$D/jars/iceberg-aws-bundle-$IV.jar" META-INF)
for a in scala-library scala-reflect scala-compiler; do echo "old $a" > "$D/jars/$a-$OLD.jar"; done
tar -czf "$T/in.tgz" -C "$T" "spark-$SV-bin-t"
M="$T/maven/org/scala-lang"
for a in scala-library scala-reflect scala-compiler; do
  mkdir -p "$M/$a/$NEW"; echo "new $a" > "$M/$a/$NEW/$a-$NEW.jar"
  (command -v sha1sum >/dev/null && sha1sum "$M/$a/$NEW/$a-$NEW.jar" || shasum -a 1 "$M/$a/$NEW/$a-$NEW.jar") | cut -d' ' -f1 > "$M/$a/$NEW/$a-$NEW.jar.sha1"
done
run() { SCALA_MAVEN_BASE="file://$T/maven" "$ROOT/dev/affirm-build-and-publish.sh" --skip-build --tarball "$T/in.tgz" "$@"; }

run --scala-version $NEW --copy-only > "$T/out.log" 2>&1 || { cat "$T/out.log"; exit 1; }
OUT="$T/in.scala$NEW.tgz"; [ -f "$OUT" ] || { echo "FAIL no output tarball"; exit 1; }
tar -tzf "$OUT" | grep -q "scala-library-$NEW.jar" || { echo "FAIL new jar missing"; exit 1; }
! tar -tzf "$OUT" | grep -q "scala-library-$OLD.jar" || { echo "FAIL old jar still present"; exit 1; }
tar -tzf "$OUT" | grep -q REPACKED-SCALA.txt || { echo "FAIL note missing"; exit 1; }
echo "ok: repack"

# bad sha1 must fail
echo bad > "$M/scala-reflect/$NEW/scala-reflect-$NEW.jar.sha1"; rm -f "$OUT"
if run --scala-version $NEW --copy-only > "$T/bad.log" 2>&1; then echo "FAIL bad sha1 accepted"; exit 1; fi
grep -q "sha1 mismatch" "$T/bad.log" || { cat "$T/bad.log"; echo "FAIL wrong error"; exit 1; }
echo "ok: sha1 mismatch rejected"

# bad version string must fail
if run --scala-version 3.3.1 --copy-only > "$T/v.log" 2>&1; then echo "FAIL bad version accepted"; exit 1; fi
echo "ok: non-2.13 version rejected"
