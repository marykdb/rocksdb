# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under both the GPLv2 (found in the
# COPYING file in the root directory) and Apache 2.0 License
# (found in the LICENSE.Apache file in the root directory).

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

# Match the codecs supported by the upstream Windows build and link them statically.
$installed = Join-Path $env:RUNNER_TEMP 'rocksdb-vcpkg'
& "$env:VCPKG_INSTALLATION_ROOT/vcpkg.exe" install --classic "--x-install-root=$installed" `
  snappy:x64-windows-static zlib:x64-windows-static lz4:x64-windows-static zstd:x64-windows-static

foreach ($codec in @('SNAPPY', 'ZLIB', 'LZ4', 'ZSTD')) {
  $manifest = Get-ChildItem "$installed/vcpkg/info/$($codec.ToLowerInvariant())_*_x64-windows-static.list"
  $libraries = @(Get-Content $manifest.FullName | Where-Object { $_ -match '^x64-windows-static/lib/[^/]+\.lib$' })
  if ($libraries.Count -ne 1) {
    throw "Expected one static release library for $codec"
  }
  $releaseLibrary = Join-Path $installed $libraries[0]
  [Environment]::SetEnvironmentVariable("${codec}_INCLUDE", "$installed/x64-windows-static/include")
  [Environment]::SetEnvironmentVariable("${codec}_LIB_RELEASE", $releaseLibrary)
}

cmake -S . -B jni-build -G 'Visual Studio 17 2022' -A x64 `
  -DWITH_JNI=ON -DROCKSDB_BUILD_SHARED=OFF -DWITH_MD_LIBRARY=OFF `
  -DWITH_TESTS=OFF -DWITH_TOOLS=OFF -DWITH_BENCHMARK_TOOLS=OFF -DWITH_GFLAGS=OFF `
  -DWITH_SNAPPY=ON -DWITH_ZLIB=ON -DWITH_LZ4=ON -DWITH_ZSTD=ON -DPORTABLE=ON -DWIN_CI=ON
cmake --build jni-build --config Release --target rocksdbjava --parallel 2

$version = ((Select-String '^#define ROCKSDB_(MAJOR|MINOR|PATCH) (\d+)' include/rocksdb/version.h).Matches |
  ForEach-Object { $_.Groups[2].Value }) -join '.'
$jar = "jni-build/java/rocksdbjni-$version-win64.jar"
New-Item -ItemType Directory jni-output | Out-Null
javac -cp $jar -d jni-output .github/scripts/MarykJniSmoke.java
java -Xcheck:jni '-Djava.library.path=.' -cp "$jar;jni-output" MarykJniSmoke $version
Remove-Item jni-output/MarykJniSmoke.class
Copy-Item jni-build/java/Release/librocksdbjni-win64.dll jni-output/
