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

# Prepare an extracted cache only. Volume ownership and fallback belong to the launcher.
set -eo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$here/fixture-lib.sh"

version="${HIVE_BASELINE_VERSION:?}"
name="${1:?}-baseline-$version"
cache="${HIVE_BASELINE_TARBALL_CACHE:?}"
tree="$cache/$name"
object="regression/datalake/pipeline_data/hive_baseline/$name.tar.gz"
sha=$(hive_fixture_sha256 "$here/../fixture-baselines.manifest" "$object")
marker=$(printf 'format=1\nversion=%s\nsha256=%s' "$version" "$sha")

complete_tree() {
    [[ -s "$1/namenode/current/VERSION" && -s "$1/datanode/current/VERSION" &&
       -s "$1/pgdata/PG_VERSION" && -d "$1/state" ]]
}

mkdir -p "$cache"
hive_cache_lock "$tree.lock"

# The pinned digest identifies the extracted tree even if the archive was evicted.
if complete_tree "$tree" && [[ -f "$tree/.extract.ready" && $(<"$tree/.extract.ready") == "$marker" ]]; then
    echo "[baseline] using cached extracted baseline: $tree"
    exit 0
fi

prefix="$(hive_fixture_prefix)"
hive_download_verified "$tree.tar.gz" "$sha" "${prefix%/}/$object"
tmp=$(mktemp -d "$tree.tmp.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
echo "[baseline] extracting verified archive: $name.tar.gz"
tar -xzf "$tree.tar.gz" -C "$tmp"
if ! complete_tree "$tmp"; then
    echo "[baseline] incomplete volume layout for $name" >&2
    exit 1
fi
printf '%s\n' "$marker" >"$tmp/.extract.ready"
rm -rf "${tree:?}"
mv "$tmp" "$tree"
