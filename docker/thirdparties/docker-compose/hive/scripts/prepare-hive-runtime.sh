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

set -eo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$here/fixture-lib.sh"

if [[ "${1:-hive3}" == hive3 ]]; then
    # Hive 3.1.2 initializes the Tez session manager even when using MapReduce.
    # TezSessionState loads both TezConfiguration and TezTaskCommunicatorImpl.
    hive_download_verified "$here/../cache/tez/tez-api-0.9.1.jar" \
        00aa5f77caf23ce41c32c1e4fd5d0a1395db94c8d534be66d63e9c1aa6a17875 \
        "${MAVEN_REPOSITORY_URL:-https://repo1.maven.org/maven2}/org/apache/tez/tez-api/0.9.1/tez-api-0.9.1.jar"
    hive_download_verified "$here/../cache/tez/tez-dag-0.9.1.jar" \
        d5202102864e650cba42b6d594df336cd7c7be7999b083995a86b3cc16fba9d8 \
        "${MAVEN_REPOSITORY_URL:-https://repo1.maven.org/maven2}/org/apache/tez/tez-dag/0.9.1/tez-dag-0.9.1.jar"
fi

. "$here/../../../juicefs-helpers.sh"
manifest="$here/../fixture-jars.manifest"
cache="$here/../cache"
prefix=$(hive_fixture_prefix)
mkdir -p "$cache"

# Publish a complete shared directory before either stack mounts it read-only.
hive_cache_lock "$cache/auxlib.lock"
jfs_jar="juicefs-hadoop-${HIVE_JUICEFS_VERSION}.jar"
jfs_sha=9978d7faad334004da87c45e8e7077b7fd505a471b64761f54f5196300ee03da
key=$({
    hive_sha256 "$manifest"
    echo "$jfs_jar $jfs_sha"
    for pack in "$here"/auxlib/*.tar.gz; do hive_sha256 "$pack"; done
} | hive_sha256 /dev/stdin)
dest="$cache/auxlib-$key"
tmp=$(mktemp -d "$cache/.auxlib.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
if [[ -d "$dest" ]]; then
    jars=$dest
else
    jars=$tmp
    for pack in "$here"/auxlib/*.tar.gz; do
        tar -xzf "$pack" -C "$jars"
    done
fi

while read -r object sha; do
    [[ -n "$object" && "$object" != \#* ]] || continue
    hive_download_verified "$jars/${object##*/}" "$sha" "${prefix%/}/$object"
done <"$manifest"

if [[ -n "${HIVE_FIXTURE_URL_PREFIX:-}" ]]; then
    JUICEFS_DEFAULT_THIRDPARTY_REPOSITORY_URL="${prefix%/}/regression/datalake/thirdparty/juicefs"
fi
mapfile -t urls < <(juicefs_hadoop_jar_download_urls "$HIVE_JUICEFS_VERSION")
local_jar="$here/../../../juicefs/lib/$jfs_jar"
if [[ -f "$local_jar" ]]; then
    urls=("file://$local_jar" "${urls[@]}")
fi
hive_download_verified "$jars/$jfs_jar" "$jfs_sha" "${urls[@]}"
if [[ $jars == "$tmp" ]]; then
    chmod 0755 "$tmp"
    chmod 0444 "$tmp"/*.jar
    mv "$tmp" "$dest"
fi
cd "$dest" && pwd
