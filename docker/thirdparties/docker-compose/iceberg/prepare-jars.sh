#!/bin/bash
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

set -euo pipefail

fixture_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cache_dir="${fixture_dir}/cache/jars"
repository="${MAVEN_REPOSITORY_URL:-https://repo.maven.apache.org/maven2}"
mkdir -p "${cache_dir}"

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

# A snapshot contains only the mutable fixture directories. On a cold build
# the seed ZIP already supplies most JARs. Both paths must use the same bytes.
count=0
while read -r artifact expected extra || [[ -n "$artifact" ]]; do
    [[ -z "$artifact" || "$artifact" == \#* ]] && continue
    if [[ -n "$extra" || ! "$expected" =~ ^[a-f0-9]{64}$ || "$artifact" != */*.jar ]]; then
        echo "Invalid Iceberg JAR manifest entry: $artifact" >&2
        exit 1
    fi
    count=$((count + 1))
    name="${artifact##*/}"
    destination="$cache_dir/$name"
    if [[ -f "$destination" && ! -L "$destination" && $(sha256_file "$destination") == "$expected" ]]; then
        continue
    fi
    seed="$fixture_dir/data/input/jars/$name"
    temporary=$(mktemp "$destination.tmp.XXXXXXXX")
    trap 'rm -f "$temporary"' EXIT
    if [[ -f "$seed" && ! -L "$seed" && $(sha256_file "$seed") == "$expected" ]]; then
        cp "$seed" "$temporary"
    else
        curl -fsSL --retry 3 --connect-timeout 15 --max-time 600 \
            "${repository%/}/$artifact" -o "$temporary"
    fi
    if [[ $(sha256_file "$temporary") != "$expected" ]]; then
        echo "Checksum mismatch for Iceberg fixture $name" >&2
        exit 1
    fi
    chmod 0444 "$temporary"
    mv -f "$temporary" "$destination"
    trap - EXIT
done <"$fixture_dir/fixture-jars.manifest"
[[ $count == 6 ]] || { echo "Expected six Iceberg runtime JARs, got $count" >&2; exit 1; }
