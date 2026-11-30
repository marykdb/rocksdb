#!/usr/bin/env bash
# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under both the GPLv2 (found in the
# COPYING file in the root directory) and Apache 2.0 License
# (found in the LICENSE.Apache file in the root directory).

set -euo pipefail

version=$(awk '/^#define ROCKSDB_(MAJOR|MINOR|PATCH) / { print $3 }' include/rocksdb/version.h | paste -sd . -)
artifact="rocksdbjni-$version"
mkdir -p release
make -C java JAVAC_ARGS='--release 8' javadocs
make ROCKSDB_JAVA_VERSION="$version" rocksdbjava_javadocs_jar rocksdbjava_sources_jar
cp "java/target/$artifact-javadoc.jar" "java/target/$artifact-sources.jar" release/

libraries=(
  librocksdbjni-linux{32,64}{,-musl}.so
  librocksdbjni-linux-{aarch64,ppc64le,riscv64,s390x}{,-musl}.so
  librocksdbjni-osx-{arm64,x86_64}.jnilib
  librocksdbjni-win64.dll
)
diff -u <(printf '%s\n' "${libraries[@]}" | LC_ALL=C sort) \
  <(find jni-output -maxdepth 1 -type f -printf '%f\n' | LC_ALL=C sort)

jar cf "release/$artifact.jar" -C java/target/classes org -C java HISTORY-JAVA.md -C java HISTORY-CPP.md -C jni-output .
for library in "${libraries[@]}"; do
  classifier=${library#librocksdbjni-}
  classifier=${classifier%.*}
  case "$classifier" in
    osx-*) continue ;;
    linux-*) continue ;;
  esac
  jar cf "release/$artifact-$classifier.jar" -C java/target/classes org -C java HISTORY-JAVA.md \
    -C java HISTORY-CPP.md -C jni-output "$library"
done
jar cf "release/$artifact-osx.jar" -C java/target/classes org -C java HISTORY-JAVA.md -C java HISTORY-CPP.md \
  -C jni-output librocksdbjni-osx-arm64.jnilib -C jni-output librocksdbjni-osx-x86_64.jnilib

javac -cp "release/$artifact.jar" -d "${RUNNER_TEMP:-/tmp}" .github/scripts/MarykJniSmoke.java
java -Xcheck:jni -Djava.library.path=. -cp "release/$artifact.jar:${RUNNER_TEMP:-/tmp}" MarykJniSmoke "$version"

cat > "release/$artifact.pom" <<POM
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>io.maryk.rocksdb</groupId>
  <artifactId>rocksdbjni</artifactId>
  <version>$version</version>
  <name>RocksDB JNI</name>
  <description>Maryk build of the RocksDB Java API and bundled native libraries</description>
  <url>https://github.com/marykdb/rocksdb</url>
  <licenses>
    <license>
      <name>Apache License 2.0</name>
      <url>https://www.apache.org/licenses/LICENSE-2.0</url>
    </license>
    <license>
      <name>GNU General Public License, version 2</name>
      <url>https://www.gnu.org/licenses/old-licenses/gpl-2.0.html</url>
    </license>
  </licenses>
  <developers>
    <developer>
      <name>Maryk</name>
      <url>https://maryk.io</url>
    </developer>
  </developers>
  <scm>
    <connection>scm:git:https://github.com/marykdb/rocksdb.git</connection>
    <developerConnection>scm:git:ssh://git@github.com/marykdb/rocksdb.git</developerConnection>
    <url>https://github.com/marykdb/rocksdb</url>
    <tag>maryk-jni-v$version</tag>
  </scm>
</project>
POM
(cd release && sha256sum ./*.jar ./*.pom > SHA256SUMS)
