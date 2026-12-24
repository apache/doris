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

set -euo pipefail

fixture_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
manifest_file="${ICEBERG_FIXTURE_MANIFEST:-${fixture_dir}/fixture-archives.manifest}"
archive_cache_dir="${ICEBERG_ARCHIVE_CACHE_DIR:-${fixture_dir}/cache/archives}"
data_dir="${ICEBERG_DATA_DIR:-${fixture_dir}/data}"

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

resolve_url_prefix() {
    if [[ -n "${ICEBERG_FIXTURE_URL_PREFIX:-}" ]]; then
        printf '%s\n' "${ICEBERG_FIXTURE_URL_PREFIX%/}"
        return 0
    fi
    if [[ -z "${s3BucketName:-}" || -z "${s3Endpoint:-}" ]]; then
        local settings_file="${fixture_dir}/../../custom_settings.env"
        if [[ -f "${settings_file}" ]]; then
            # shellcheck source=../../custom_settings.env
            . "${settings_file}"
        fi
    fi
    if [[ -z "${s3BucketName:-}" || -z "${s3Endpoint:-}" ]]; then
        echo "ERROR: s3BucketName and s3Endpoint must be set (or set ICEBERG_FIXTURE_URL_PREFIX)" >&2
        return 1
    fi
    printf 'https://%s.%s\n' "${s3BucketName}" "${s3Endpoint}"
}

read_primary_archive_entry() {
    if [[ ! -f "${manifest_file}" ]]; then
        echo "ERROR: Iceberg fixture manifest not found: ${manifest_file}" >&2
        return 1
    fi

    local line=""
    local logical_name=""
    local object_path=""
    local expected_sha256=""
    local extra=""
    local found=0

    while IFS= read -r line || [[ -n "${line}" ]]; do
        line="${line%%#*}"
        if [[ -z "${line//[[:space:]]/}" ]]; then
            continue
        fi
        read -r logical_name object_path expected_sha256 extra <<<"${line}"
        if [[ -n "${extra}" || -z "${logical_name}" || -z "${object_path}" || -z "${expected_sha256}" ]]; then
            echo "ERROR: malformed entry in ${manifest_file}: ${line}" >&2
            return 1
        fi
        if [[ ! "${expected_sha256}" =~ ^[0-9a-f]{64}$ ]]; then
            echo "ERROR: invalid SHA-256 '${expected_sha256}' for ${logical_name} in ${manifest_file}" >&2
            return 1
        fi
        if [[ "${logical_name}" == "iceberg_data" ]]; then
            printf '%s\t%s\n' "${object_path}" "${expected_sha256}"
            found=1
            break
        fi
    done <"${manifest_file}"

    if [[ "${found}" -ne 1 ]]; then
        echo "ERROR: missing 'iceberg_data' entry in ${manifest_file}" >&2
        return 1
    fi
}

cleanup_paths=()
cleanup() {
    local path=""
    if (( ${#cleanup_paths[@]} == 0 )); then
        return 0
    fi
    for path in "${cleanup_paths[@]}"; do
        if [[ -n "${path}" && -e "${path}" ]]; then
            chmod -R u+w "${path}" 2>/dev/null || true
            rm -rf "${path}"
        fi
    done
}
trap cleanup EXIT

# Preserve an existing populated data/ directory across ordinary restarts (#50578).
# Callers that want a clean cold build remove or reset data/ beforehand.
if [[ -d "${data_dir}" ]] && [[ -n "$(find "${data_dir}" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null)" ]]; then
    echo "${data_dir} already exists and is non-empty, reusing existing data"
    exit 0
fi

archive_entry="$(read_primary_archive_entry)"
IFS=$'\t' read -r object_path expected_sha256 <<<"${archive_entry}"
archive_name="${object_path##*/}"
mkdir -p "${archive_cache_dir}"
cached_archive="${archive_cache_dir}/${expected_sha256}-${archive_name}"

if [[ -f "${cached_archive}" ]]; then
    actual_cached_sha256="$(sha256_file "${cached_archive}")"
    if [[ "${actual_cached_sha256}" != "${expected_sha256}" ]]; then
        echo "Cached Iceberg archive checksum mismatch (${actual_cached_sha256} != ${expected_sha256}), discarding stale cache" >&2
        rm -f "${cached_archive}"
    fi
fi

if [[ ! -f "${cached_archive}" ]]; then
    url_prefix="$(resolve_url_prefix)"
    download_url="${url_prefix}/${object_path#/}"
    temporary_archive="$(mktemp "${archive_cache_dir}/.${archive_name}.tmp.XXXXXX")"
    cleanup_paths+=("${temporary_archive}")

    curl -fsSL --retry 3 --connect-timeout 15 --max-time 600 \
        "${download_url}" -o "${temporary_archive}"
    actual_sha256="$(sha256_file "${temporary_archive}")"
    if [[ "${actual_sha256}" != "${expected_sha256}" ]]; then
        echo "ERROR: Checksum mismatch for ${archive_name} from ${download_url}: expected ${expected_sha256}, got ${actual_sha256}" >&2
        exit 1
    fi
    chmod 0444 "${temporary_archive}"
    rm -f "${cached_archive}"
    mv -f "${temporary_archive}" "${cached_archive}"
fi

mkdir -p "$(dirname "${data_dir}")"
extract_dir="$(mktemp -d "${data_dir}.extract.XXXXXX")"
cleanup_paths+=("${extract_dir}")

unzip -q "${cached_archive}" -d "${extract_dir}"
if [[ ! -d "${extract_dir}/iceberg_data/input/pgdata" ]] \
    || [[ ! -d "${extract_dir}/iceberg_data/input/minio/warehouse" ]]; then
    echo "ERROR: Extracted archive ${archive_name} does not contain expected iceberg_data/input/{pgdata,minio/warehouse} layout" >&2
    exit 1
fi
printf '%s  %s\n' "${expected_sha256}" "${object_path}" >"${extract_dir}/iceberg_data/.fixture-archive.sha256"

if [[ -d "${data_dir}" ]]; then
    rmdir "${data_dir}"
fi
mv "${extract_dir}/iceberg_data" "${data_dir}"
