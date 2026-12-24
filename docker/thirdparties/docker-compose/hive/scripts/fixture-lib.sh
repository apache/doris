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

HIVE_JUICEFS_VERSION=1.3.1

hive_sha256() {
    if command -v sha256sum >/dev/null; then
        sha256sum <"$1" | awk '{print $1}'
    else
        shasum -a 256 <"$1" | awk '{print $1}'
    fi
}

# Share the same verifier across OSS, Maven and the local download cache.
# Keep the temporary file on the destination filesystem for atomic publication.
hive_download_verified() (
    local target=$1 expected=$2 url tmp
    shift 2
    [[ $expected =~ ^[0-9a-f]{64}$ ]] || { echo "Missing or invalid SHA-256 for $target" >&2; exit 1; }
    if [[ -f $target ]]; then
        if [[ $(hive_sha256 "$target") == "$expected" ]]; then
            return 0
        fi
        echo "Discarding corrupt Hive cache file: $target" >&2
        rm -f "$target" || exit 1
    fi
    mkdir -p "$(dirname "$target")" || exit 1
    tmp=$(mktemp "$target.tmp.XXXXXXXX") || exit 1
    trap 'rm -f "$tmp"' EXIT
    local source_type=url
    if [[ ${1:-} == --local ]]; then
        source_type=file
        shift
    fi
    for url; do
        if [[ $source_type == file ]]; then
            cp -- "$url" "$tmp" || continue
        else
            echo "Downloading Hive fixture ${target##*/}" >&2
            curl -fsSL --retry 2 --connect-timeout 10 --max-time 1800 -o "$tmp" "$url" || continue
        fi
        if [[ $(hive_sha256 "$tmp") == "$expected" ]]; then
            chmod 0444 "$tmp" && mv -f "$tmp" "$target"
            return $?
        fi
        echo "SHA-256 mismatch for ${target##*/}" >&2
    done
    return 1
)

hive_fixture_prefix() {
    if [[ -z ${HIVE_FIXTURE_URL_PREFIX:-} && ( -z ${s3BucketName:-} || -z ${s3Endpoint:-} ) ]]; then
        . "$(dirname "${BASH_SOURCE[0]}")/../../../custom_settings.env"
    fi
    if [[ -n ${HIVE_FIXTURE_URL_PREFIX:-} ]]; then
        printf '%s\n' "$HIVE_FIXTURE_URL_PREFIX"
    elif [[ -n ${s3BucketName:-} && -n ${s3Endpoint:-} ]]; then
        printf 'https://%s.%s\n' "$s3BucketName" "$s3Endpoint"
    fi
}

# CI may stage private objects under their bucket-relative keys. A cache hit
# still works without coordinates. All sources use the manifest digest.
hive_download_fixture() {
    local target=$1 sha=$2 prefix=$3 object=$4
    local staged="${HIVE_FIXTURE_ARTIFACT_DIR:-}/$object"
    if [[ -n ${HIVE_FIXTURE_ARTIFACT_DIR:-} && -f $staged ]]; then
        hive_download_verified "$target" "$sha" --local "$staged"
    elif [[ -n $prefix ]]; then
        hive_download_verified "$target" "$sha" "${prefix%/}/$object"
    else
        hive_download_verified "$target" "$sha" && return 0
        echo "Set s3BucketName and s3Endpoint or stage $object in HIVE_FIXTURE_ARTIFACT_DIR" >&2
        return 1
    fi
}

# Manifests use OSS object paths relative to the bucket, independent of region.
hive_fixture_sha256() {
    local sha
    sha=$(awk -v path="$2" '$1 == path && NF == 2 {print $2}' "$1") || return 1
    if [[ ! $sha =~ ^[0-9a-f]{64}$ ]]; then
        echo "Expected one pinned SHA-256 for $2 in $1" >&2
        return 1
    fi
    echo "$sha"
}

# The open file description keeps the lock until this preparation process exits.
hive_cache_lock() {
    exec 9>"$1"
    if command -v flock >/dev/null; then
        flock -w 1800 9
    else
        # macOS ships no flock command.
        python3 -c 'import fcntl, signal; signal.alarm(1800); fcntl.flock(9, fcntl.LOCK_EX)'
    fi
}
