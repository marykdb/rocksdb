#!/usr/bin/env bash
# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under both the GPLv2 (found in the
# COPYING file in the root directory) and Apache 2.0 License
# (found in the LICENSE.Apache file in the root directory).

set -euo pipefail

version=$1
: "${CENTRAL_USERNAME:?Set MAVENCENTRAL_USERNAME in GitHub Actions}"
: "${CENTRAL_PASSWORD:?Set MAVENCENTRAL_PASSWORD in GitHub Actions}"
: "${SIGNING_KEY:?Set MARYK_SIGNING_KEY in GitHub Actions}"
: "${SIGNING_PASSWORD:?Set MARYK_SIGNING_PASSWORD in GitHub Actions}"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GNUPGHOME="$work/gnupg"
mkdir -m 700 "$GNUPGHOME"
key=$(printf '%s' "$SIGNING_KEY")
if [[ "$key" != '-----BEGIN PGP PRIVATE KEY BLOCK-----'* ]]; then
  key=$(printf '%s' "$key" | base64 --decode)
fi
printf '%s\n' "$key" | gpg --batch --import
unset key SIGNING_KEY

(cd release && sha256sum --check SHA256SUMS)
repository="$work/repository"
module="$repository/io/maryk/rocksdb/rocksdbjni/$version"
mkdir -p "$module"
cp release/*.jar release/*.pom "$module/"
for artifact in "$module"/*; do
  printf '%s\n' "$SIGNING_PASSWORD" | gpg --batch --pinentry-mode loopback --passphrase-fd 0 --armor --detach-sign "$artifact"
  md5sum "$artifact" | cut -d ' ' -f1 > "$artifact.md5"
  sha1sum "$artifact" | cut -d ' ' -f1 > "$artifact.sha1"
done
unset SIGNING_PASSWORD
(cd "$repository" && zip -qr "$work/bundle.zip" io)

central=https://central.sonatype.com/api/v1/publisher
token=$(printf '%s:%s' "$CENTRAL_USERNAME" "$CENTRAL_PASSWORD" | base64 -w0)
echo "::add-mask::$token"
unset CENTRAL_USERNAME CENTRAL_PASSWORD

id=$(curl --fail-with-body --silent --show-error \
  --header "Authorization: Bearer $token" \
  --form "bundle=@$work/bundle.zip" "$central/upload?name=rocksdbjni-$version&publishingType=AUTOMATIC")
if [[ ! "$id" =~ ^[[:xdigit:]-]{36}$ ]]; then
  echo "Unexpected response from the Central Publisher upload endpoint" >&2
  exit 1
fi
echo "Central deployment ID $id"

for attempt in {1..120}; do
  status=$(curl --fail-with-body --silent --show-error --retry 3 --request POST \
    --header "Authorization: Bearer $token" "$central/status?id=$id")
  case "$(jq -er .deploymentState <<< "$status")" in
    PUBLISHED) exit 0 ;;
    FAILED) jq .errors <<< "$status" >&2; exit 1 ;;
  esac
  sleep 15
done
echo "Central deployment $id did not finish during this workflow" >&2
exit 1
