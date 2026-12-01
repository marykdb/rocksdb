#!/usr/bin/env bash
# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under both the GPLv2 (found in the
# COPYING file in the root directory) and Apache 2.0 License
# (found in the LICENSE.Apache file in the root directory).

set -euo pipefail

platform=$1
library=$2
mode=${3:-build}

smoke_test() {
  local version
  version=$(awk '/^#define ROCKSDB_(MAJOR|MINOR|PATCH) / { print $3 }' include/rocksdb/version.h | paste -sd . -)
  java -Xcheck:jni -Djava.library.path=. -cp jni-output/smoke.jar:jni-output MarykJniSmoke "$version"
  rm jni-output/smoke.jar jni-output/MarykJniSmoke.class
}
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
    apt-get install -y --no-install-recommends openjdk-21-jdk-headless
    ;;
  alpine)
    jdk=openjdk17
    case "$library" in
      librocksdbjni-linux32-musl.so) jdk=openjdk8 ;;
      librocksdbjni-linux-riscv64-musl.so) jdk=openjdk21 ;;
    esac
    apk add --no-cache "$jdk"
    if [[ "$mode" != smoke ]]; then
      apk add --no-cache build-base cmake curl file git linux-headers openssl perl
    fi
    ;;
  cross|macos) ;;
  *) exit 2 ;;
esac

if [[ "$mode" == smoke ]]; then
  smoke_test
  exit 0
fi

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

downloader="bash $PWD/.github/scripts/download-maryk-jni-dependency.sh"
make_args=(JAVAC_ARGS="$java_flags" CURL_DOWNLOAD="$downloader")
static_flags='-pthread -lrt -ldl -static-libstdc++ -static-libgcc -Wl,-Bstatic -latomic -Wl,-Bdynamic'

# These are the highest required glibc symbol versions in the official 11.8.1
# distribution. Target them explicitly where the runner uses a newer libc.
glibc_floor=
zig_arch=
case "$library" in
  librocksdbjni-linux64.so)
    glibc_floor=2.17
    zig_arch=x86_64
    ;;
  librocksdbjni-linux-aarch64.so)
    glibc_floor=2.17
    zig_arch=aarch64
    ;;
  librocksdbjni-linux-ppc64le.so|librocksdbjni-linux-ppc64le-musl.so)
    glibc_floor=2.22
    zig_arch=powerpc64le
    ;;
  librocksdbjni-linux-riscv64.so|librocksdbjni-linux-riscv64-musl.so)
    # Zig names the rv64gc baseline CPU model differently from GCC.
    export PORTABLE=baseline_rv64
    glibc_floor=2.30
    zig_arch=riscv64
    ;;
  librocksdbjni-linux-s390x.so|librocksdbjni-linux-s390x-musl.so)
    glibc_floor=2.17
    zig_arch=s390x
    ;;
  librocksdbjni-linux32.so)
    glibc_floor=2.28
    ;;
esac
if [[ -n "$zig_arch" ]]; then
  if [[ "$library" == *-musl.so ]]; then
    glibc_floor=
    zig_target="$zig_arch-linux-musl"
  else
    zig_target="$zig_arch-linux-gnu.$glibc_floor"
  fi

  zig_host=$(uname -m)
  case "$zig_host" in
    x86_64) zig_sha=02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239 ;;
    aarch64) zig_sha=958ed7d1e00d0ea76590d27666efbf7a932281b3d7ba0c6b01b0ff26498f667f ;;
    *) echo "Unsupported Zig compiler host $zig_host" >&2; exit 2 ;;
  esac

  zig_dir=$(mktemp -d)
  trap 'rm -rf "$zig_dir"' EXIT
  zig_version=0.15.2
  zig_archive="zig-$zig_host-linux-$zig_version.tar.xz"
  curl --fail --silent --show-error --location --retry 3 \
    "https://ziglang.org/download/$zig_version/$zig_archive" -o "$zig_dir/$zig_archive"
  printf '%s  %s\n' "$zig_sha" "$zig_dir/$zig_archive" | sha256sum --check
  tar -xJf "$zig_dir/$zig_archive" -C "$zig_dir" --strip-components=1
  for driver in cc c++; do
    printf '#!/usr/bin/env bash\nexec "%s/zig" %s -target %s -fno-sanitize=all "$@"\n' \
      "$zig_dir" "$driver" "$zig_target" > "$zig_dir/$driver"
    chmod +x "$zig_dir/$driver"
  done

  export CC="$zig_dir/cc" CXX="$zig_dir/c++" ROCKSDB_NO_FAST_LINKER=1
  make_args+=(CC="$CC" CXX="$CXX")
  static_flags='-pthread -lrt -ldl -Wl,-z,defs'

  if [[ "$platform" == cross ]]; then
    target_machine=${zig_arch/powerpc64le/ppc64le}
    export MACHINE="$target_machine" TARGET_ARCHITECTURE="$target_machine"
    printf '#!/usr/bin/env bash\nexec "%s/zig" ar "$@"\n' "$zig_dir" > "$zig_dir/ar"
    chmod +x "$zig_dir/ar"
    make_args+=(AR="$zig_dir/ar")

    # The system strip may only understand the runner's architecture.
    ln -s "$(command -v llvm-strip)" "$zig_dir/strip"
    export PATH="$zig_dir:$PATH"
  fi
fi
if [[ "$platform" == macos ]]; then
  arch=${library#librocksdbjni-osx-}
  make -j3 J=3 "${make_args[@]}" "rocksdbjavastaticosx_arch_${arch%.jnilib}"
else
  make -j4 J=4 "${make_args[@]}" ROCKSDBJNILIB="$library" \
    JAVA_STATIC_LDFLAGS="$static_flags" rocksdbjavastatic
fi

mkdir -p jni-output
cp "java/target/$library" jni-output/
file "jni-output/$library"
if [[ -n "$glibc_floor" ]]; then
  required_versions=$(LC_ALL=C readelf --version-info "jni-output/$library" | \
    sed -nE 's/.*Name: GLIBC_([^ ]+).*/\1/p')
  if [[ -z "$required_versions" ]] || grep -qvE '^[0-9]+(\.[0-9]+)+$' <<< "$required_versions"; then
    echo "$library has unexpected glibc version requirements" >&2
    exit 1
  fi
  required_floor=$(sort -V <<< "$required_versions" | tail -1)
  if [[ $(printf '%s\n' "$required_floor" "$glibc_floor" | sort -V | tail -1) != "$glibc_floor" ]]; then
    echo "$library requires glibc $required_floor. The upper limit is $glibc_floor." >&2
    exit 1
  fi
  echo "$library requires glibc $required_floor"
fi
jar cf jni-output/smoke.jar -C java/target/classes org -C jni-output "$library"
javac -cp jni-output/smoke.jar -d jni-output .github/scripts/MarykJniSmoke.java
if [[ "$platform" != cross ]]; then
  smoke_test
fi
