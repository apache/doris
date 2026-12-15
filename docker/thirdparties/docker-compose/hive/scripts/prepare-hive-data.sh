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
CUR_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "${CUR_DIR}/bootstrap/bootstrap-groups.sh"
. "${CUR_DIR}/fixture-lib.sh"

groups="$(bootstrap_normalize_groups "${HIVE_BOOTSTRAP_GROUPS:-}")"
prefix="$(hive_fixture_prefix)"
cache="${CUR_DIR}/../cache/archives"
mkdir -p "$cache"
hive_cache_lock "$cache/prepare.lock"
echo "Prepare hive data with bootstrap groups: ${groups}"

# Local fixture archives always live directly beside their run.sh. Do not
# unpack nested archives from previously downloaded test data.
prepared_groups=""
if [[ -n ${HIVE_PREPARE_RUN_ID:-} && -s $cache/local.ready ]]; then
    read -r previous previous_groups <"$cache/local.ready"
    if [[ $previous == "$HIVE_PREPARE_RUN_ID" ]]; then prepared_groups=$previous_groups; fi
fi
extract_archives=()
for archive in "${CUR_DIR}"/data/*/*/data.tar.gz; do
    [[ -f "$archive" ]] || continue
    if [[ -n $prepared_groups ]] && bootstrap_archive_selected "$prepared_groups" "${archive#"$CUR_DIR"/}"; then
        continue
    fi
    if bootstrap_archive_selected "$groups" "${archive#"$CUR_DIR"/}"; then
        extract_archives+=("$archive")
    fi
done
if (( ${#extract_archives[@]} )); then
    printf '%s\0' "${extract_archives[@]}" | xargs -0 -n1 -P"${LOAD_PARALLEL:-4}" bash -c '
        echo "Extracting hive data $0"
        tar -xzf "$0" -C "$(dirname "$0")"
    '
fi

if [[ -n ${HIVE_PREPARE_RUN_ID:-} ]]; then
    merged=$groups
    if [[ -n $prepared_groups ]]; then merged=$(bootstrap_merge_groups "$prepared_groups" "$groups"); fi
    echo "$HIVE_PREPARE_RUN_ID $merged" >"$cache/local.ready"
fi

prepare_archive() (
    local target=$1 path="regression/datalake/pipeline_data/$2" sha archive tmp marker
    bootstrap_item_selected "$groups" download_dir "$target" || return 0
    sha=$(hive_fixture_sha256 "${CUR_DIR}/../fixture-archives.manifest" "$path")
    archive="$cache/$sha-${path##*/}"
    marker="$cache/${target//\//_}.ready"
    target="${CUR_DIR}/$target"
    if [[ -f "$marker" && $(<"$marker") == "$sha" && -d "$target" && -n $(find "$target" -mindepth 1 -print -quit) ]]; then
        return 0
    fi
    hive_download_verified "$archive" "$sha" "${prefix%/}/$path"
    tmp=$(mktemp -d "$target.tmp.XXXXXXXX")
    trap 'rm -rf "$tmp"' EXIT
    tar -xzf "$archive" -C "$tmp"
    if [[ ! -d "$tmp/${target##*/}" || -z $(find "$tmp/${target##*/}" -mindepth 1 -print -quit) ]]; then
        echo "Missing expected directory ${target##*/} in $path" >&2
        exit 1
    fi
    rm -rf "${target:?}"
    mv "$tmp/${target##*/}" "$target"
    printf '%s\n' "$sha" >"$tmp/ready"
    mv "$tmp/ready" "$marker"
    rm -f "$archive"
)

prepare_archive tpch1.db tpch1.db.tar.gz
prepare_archive tvf_data tvf_data.tar.gz
for suite in test_complex_types test_compress_partitioned test_wide_table logs1_parquet; do
    prepare_archive "data/multi_catalog/$suite/data" "multi_catalog/$suite/data.tar.gz"
done
prepare_archive data/tvf/test_hdfs_tvf_compression/test_data test_hdfs_tvf_compression/test_data.tar.gz
prepare_archive data/tvf/test_tvf/tvf test_tvf/data.tar.gz
