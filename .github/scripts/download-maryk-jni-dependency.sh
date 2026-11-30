#!/usr/bin/env bash
# Copyright (c) Meta Platforms, Inc. and affiliates.
# This source code is licensed under both the GPLv2 (found in the
# COPYING file in the root directory) and Apache 2.0 License
# (found in the LICENSE.Apache file in the root directory).

set -euo pipefail

url=${!#}
options=("${@:1:$#-1}")
# GitHub's release download uses a short-lived redirect. Retry with a new URL
# when a shared cache returns an expired redirect.
for attempt in 1 2 3; do
  if curl --fail --location --silent --show-error --retry 2 "${options[@]}" \
    "$url?maryk-jni=${GITHUB_RUN_ID:-local}-$RANDOM"; then
    exit 0
  fi
  sleep "$attempt"
done
exit 1
