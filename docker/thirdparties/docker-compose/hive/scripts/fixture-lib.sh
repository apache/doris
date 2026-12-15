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
    for url; do
        echo "Downloading Hive fixture ${target##*/}" >&2
        if ! curl -fsSL --retry 2 --connect-timeout 10 --max-time 1800 -o "$tmp" "$url"; then
            continue
        fi
        if [[ $(hive_sha256 "$tmp") == "$expected" ]]; then
            chmod 0444 "$tmp" && mv -f "$tmp" "$target"
            return $?
        fi
        echo "SHA-256 mismatch for ${target##*/}" >&2
    done
    return 1
)
