#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

################################################################
# Fetches the one jar the official Fluss server image does not carry and the
# fluss servers need to reach an s3:// lake warehouse: paimon-s3, at the paimon
# version fluss.env.tpl pins (FLUSS_PAIMON_VERSION). It is put in cache/ beside
# this script, at the path the compose file bind mounts into the coordinator and
# the tablet server (FLUSS_PAIMON_S3_JAR in fluss.env.tpl spells the same name).
# The fluss project's own lakehouse quickstart mounts the jar the same way.
#
# Optional:
#   MAVEN_REPO         local maven repository (default ~/.m2/repository), looked
#                      in before anything is downloaded
#   MAVEN_REPOSITORY_URL  the remote repository to download from (default
#                      Maven Central). The launcher exports it, and the
#                      CI pipeline points it at a mirror, so every jar download
#                      under docker/thirdparties honors the same override
#   FLUSS_ARTIFACT_CACHE  where the jar is kept between runs (default cache/
#                      beside this script, which Git ignores)
################################################################

set -eo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"

FLUSS_ARTIFACT_CACHE="${FLUSS_ARTIFACT_CACHE:-$SCRIPT_DIR/cache}"
# Resolve the exact path mounted by Compose, including any external cache.
# shellcheck source=/dev/null
. "${SCRIPT_DIR}/fluss.env.tpl"
MAVEN_REPO="${MAVEN_REPO:-$HOME/.m2/repository}"
MAVEN_REPOSITORY_URL="${MAVEN_REPOSITORY_URL:-https://repo1.maven.org/maven2}"
file="paimon-s3-$FLUSS_PAIMON_VERSION.jar"
path="org/apache/paimon/paimon-s3/$FLUSS_PAIMON_VERSION/$file"
read -r expected pinned_file <"$SCRIPT_DIR/fixture-jars.manifest"
if [[ ! $expected =~ ^[0-9a-f]{64}$ || $pinned_file != "$file" || ${FLUSS_PAIMON_S3_JAR##*/} != "$file" ]]; then
    echo "ERROR: missing or invalid SHA-256 pin for $file" >&2
    exit 1
fi

verified() {
    local actual
    if command -v sha256sum >/dev/null 2>&1; then
        actual=$(sha256sum <"$1") || return 1
    else
        actual=$(shasum -a 256 <"$1") || return 1
    fi
    [[ ${actual%% *} == "$expected" ]]
}

mkdir -p "$FLUSS_ARTIFACT_CACHE"
if [[ -f "$FLUSS_PAIMON_S3_JAR" ]] && verified "$FLUSS_PAIMON_S3_JAR"; then
    chmod 644 "$FLUSS_PAIMON_S3_JAR"
    echo "Using verified $file from cache"
    exit 0
fi

# Keep the destination intact until a complete replacement is available.
tmp=$(mktemp "$FLUSS_ARTIFACT_CACHE/$file.tmp.XXXXXX")
trap 'rm -f "$tmp"' EXIT
if [[ -f "$MAVEN_REPO/$path" ]] && cp "$MAVEN_REPO/$path" "$tmp" && verified "$tmp"; then
    echo "Using verified $file from Maven cache"
else
    echo "Downloading $file"
    curl -fsSL --connect-timeout 10 --max-time 180 --retry 3 -o "$tmp" "${MAVEN_REPOSITORY_URL%/}/$path"
    if ! verified "$tmp"; then
        echo "ERROR: SHA-256 mismatch for $file" >&2
        exit 1
    fi
fi
# The Fluss servers read this bind mount as container uid 9999.
chmod 644 "$tmp"
mv -f "$tmp" "$FLUSS_PAIMON_S3_JAR"
