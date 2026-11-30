#!/usr/bin/env bash
# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under both the GPLv2 (found in the
# COPYING file in the root directory) and Apache 2.0 License
# (found in the LICENSE.Apache file in the root directory).

set -euo pipefail

platform=$1
library=$2
case "$platform" in
  manylinux)
    if [[ "$library" == librocksdbjni-linux32.so ]]; then
      archive=zulu8.98.0.201-ca-jdk8.0.514-linux_i686.tar.gz
      curl --fail --silent --show-error --location --retry 3 "https://cdn.azul.com/zulu/bin/$archive" -o "/tmp/$archive"
      echo "9363f5d4fd71cc9f2e6304870d34d8756b6aa3bd7c458f818f06559b4d3a480d  /tmp/$archive" | sha256sum --check
      mkdir -p /opt/maryk-jdk
      tar -xzf "/tmp/$archive" --strip-components=1 -C /opt/maryk-jdk
      export PATH="/opt/maryk-jdk/bin:$PATH"
    else
      dnf install -y java-17-openjdk-devel
    fi
    ;;
  debian)
    apt-get update
    apt-get install -y --no-install-recommends build-essential cmake curl git file openjdk-21-jdk-headless
    ;;
  alpine)
    jdk=openjdk17
    case "$library" in
      librocksdbjni-linux32-musl.so) jdk=openjdk8 ;;
      librocksdbjni-linux-riscv64-musl.so) jdk=openjdk21 ;;
    esac
    apk add --no-cache bash build-base cmake curl file git linux-headers openssl "$jdk"
    ;;
  macos) ;;
  *) exit 2 ;;
esac

if [[ "$platform" != macos ]]; then
  git config --global --add safe.directory "$PWD"
  export JAVA_HOME
  JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")
fi

mirror=https://github.com/meta/rocksdb/releases/download/third-party-deps
export ZLIB_DOWNLOAD_PREFIX="$mirror/zlib-"
export BZIP2_DOWNLOAD_PREFIX="$mirror/bzip2-"
export SNAPPY_DOWNLOAD_PREFIX="$mirror/snappy-"
export LZ4_DOWNLOAD_PREFIX="$mirror/lz4-"
export ZSTD_DOWNLOAD_PREFIX="$mirror/zstd-"
export DEPS_URL="$mirror"
export PORTABLE=1 ROCKSDB_DISABLE_JEMALLOC=1 ROCKSDB_USE_IO_URING=0
export AUTO_CLEAN=1 DISABLE_WARNING_AS_ERROR=1

javac_version=$(javac -version 2>&1)
java_flags='-source 8 -target 8'
if [[ "$javac_version" != 'javac 1.8.'* ]]; then
  java_flags='--release 8'
fi

# Older glibc build images ship curl without --retry-all-errors.
make_args=(JAVAC_ARGS="$java_flags" 'CURL_DOWNLOAD=curl --fail --location --retry 3')
if [[ "$platform" == macos ]]; then
  arch=${library#librocksdbjni-osx-}
  make -j3 J=3 "${make_args[@]}" "rocksdbjavastaticosx_arch_${arch%.jnilib}"
else
  static_flags='-pthread -lrt -ldl -static-libstdc++ -static-libgcc'
  make -j4 J=4 "${make_args[@]}" ROCKSDBJNILIB="$library" \
    JAVA_STATIC_LDFLAGS="$static_flags -Wl,-Bstatic -latomic -Wl,-Bdynamic" rocksdbjavastatic
fi

mkdir -p jni-output
cp "java/target/$library" jni-output/
file "jni-output/$library"
jar cf jni-output/smoke.jar -C java/target/classes org -C jni-output "$library"
javac -cp jni-output/smoke.jar -d jni-output .github/scripts/MarykJniSmoke.java
version=$(awk '/^#define ROCKSDB_(MAJOR|MINOR|PATCH) / { print $3 }' include/rocksdb/version.h | paste -sd . -)
java -Xcheck:jni -Djava.library.path=. -cp jni-output/smoke.jar:jni-output MarykJniSmoke "$version"
rm jni-output/smoke.jar jni-output/MarykJniSmoke.class
