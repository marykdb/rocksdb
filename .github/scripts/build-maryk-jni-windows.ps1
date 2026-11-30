# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under both the GPLv2 (found in the
# COPYING file in the root directory) and Apache 2.0 License
# (found in the LICENSE.Apache file in the root directory).

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

# Match the codecs supported by the upstream Windows build and link them statically.
$env:VCPKG_FORCE_SYSTEM_BINARIES = '1'
$env:VCPKG_KEEP_ENV_VARS = 'PATH'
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

$vswhere = "${env:ProgramFiles(x86)}/Microsoft Visual Studio/Installer/vswhere.exe"
$devShell = & $vswhere -latest -products '*' -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 `
  -find 'Common7/Tools/Launch-VsDevShell.ps1'
if (!$devShell) {
  throw 'Visual Studio C++ toolchain was not found'
}
& $devShell -Arch amd64 -HostArch amd64 -SkipAutomaticLocation

cmake -S . -B jni-build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_C_COMPILER=cl -DCMAKE_CXX_COMPILER=cl `
  -DWITH_JNI=ON -DROCKSDB_BUILD_SHARED=OFF -DWITH_MD_LIBRARY=OFF `
  -DWITH_TESTS=OFF -DWITH_TOOLS=OFF -DWITH_BENCHMARK_TOOLS=OFF -DWITH_GFLAGS=OFF `
  -DWITH_SNAPPY=ON -DWITH_ZLIB=ON -DWITH_LZ4=ON -DWITH_ZSTD=ON -DPORTABLE=ON -DWIN_CI=ON
cmake --build jni-build --target rocksdbjava --parallel 4

$version = ((Select-String '^#define ROCKSDB_(MAJOR|MINOR|PATCH) (\d+)' include/rocksdb/version.h).Matches |
  ForEach-Object { $_.Groups[2].Value }) -join '.'
$jar = "jni-build/java/rocksdbjni-$version-win64.jar"
New-Item -ItemType Directory jni-output | Out-Null
javac -cp $jar -d jni-output .github/scripts/MarykJniSmoke.java
java -Xcheck:jni '-Djava.library.path=.' -cp "$jar;jni-output" MarykJniSmoke $version
Remove-Item jni-output/MarykJniSmoke.class
Copy-Item jni-build/java/librocksdbjni-win64.dll jni-output/
