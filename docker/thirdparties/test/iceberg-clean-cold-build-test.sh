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

# Verify Iceberg image digest pins, archive checksum verification, read-only
# archive caching, default local data/ preservation (#50578), and repeatable
# CI clean resets (ICEBERG_CLEAN_RESET=1) using an isolated fixture tree and
# a Docker stub (requires Bash 4+, does not contact a real Docker daemon).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." &>/dev/null && pwd)"
test_dir="$(mktemp -d /tmp/doris-iceberg-cold-build-test.XXXXXX)"
trap 'rm -rf "${test_dir}"' EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

# 1. Static check: every image in iceberg.yaml.tpl and Darwin's postgres fallback
#    in run-thirdparties-docker.sh must be pinned by @sha256:<64 hex chars>.
while IFS= read -r image_line; do
    if [[ ! "${image_line}" =~ @sha256:[0-9a-f]{64}\}*$ ]]; then
        fail "unpinned image in iceberg.yaml.tpl: ${image_line}"
    fi
done < <(grep -E '^[[:space:]]*image:' "${ROOT}/docker-compose/iceberg/iceberg.yaml.tpl")

grep -Eq 'postgres:14@sha256:[0-9a-f]{64}' "${ROOT}/run-thirdparties-docker.sh" \
    || fail "Darwin postgres:14 fallback in run-thirdparties-docker.sh is not pinned by digest"

# Check each service's healthcheck independently. The fixed indentation is
# shared by both templates, so the check needs no YAML package or Docker daemon.
check_rest_healthchecks() {
    local template=$1
    shift
    local service
    for service in "$@"; do
        awk -v service="$service" '
            $0 == "  " service ":" { in_service = 1; next }
            in_service && /^[^ ]|^  [^ #]/ { in_service = 0; in_healthcheck = 0 }
            in_service && /^    healthcheck:$/ { in_healthcheck = 1; next }
            in_service && /^    [^ #]/ { in_healthcheck = 0 }
            in_healthcheck && /^      test: / { test = 1 }
            in_healthcheck && /^      start_period: 60s$/ { grace_period = 1 }
            in_healthcheck && /^      interval: 10s$/ { interval = 1 }
            in_healthcheck && /^      timeout: [0-9]+s$/ { timeout = $2 + 0 }
            in_healthcheck && /^      retries: [0-9]+$/ { retries = $2 + 0 }
            END { exit !(test && grace_period && interval && timeout >= 15 && retries >= 15) }
        ' "$template" || fail "$service has an incomplete or too strict healthcheck in $template"
    done
}

check_rest_healthchecks "${ROOT}/docker-compose/iceberg-rest/docker-compose.yaml.tpl" \
    iceberg-rest-{s3,oss,cos,obs,gcs,hdfs}
check_rest_healthchecks "${ROOT}/docker-compose/iceberg/iceberg.yaml.tpl" rest

# Build an isolated copy of the launcher and Iceberg fixture directory.
fixture="${test_dir}/thirdparties"
mkdir -p "${fixture}" "${test_dir}/bin" "${test_dir}/mirror"
for file in \
    run-thirdparties-docker.sh docker-command.sh docker-health.sh \
    juicefs-helpers.sh custom_settings.env \
    docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh \
    docker-compose/iceberg/iceberg.yaml.tpl \
    docker-compose/iceberg/iceberg.env \
    docker-compose/iceberg/entrypoint.sh.tpl \
    docker-compose/iceberg/fixture-archives.manifest \
    docker-compose/iceberg/prepare-data.sh; do
    mkdir -p "$(dirname "${fixture}/${file}")"
    cp "${ROOT}/${file}" "${fixture}/${file}"
done
mkdir -p "${fixture}/docker-compose/iceberg/scripts"

# Record preparation requests from the launcher separately from the JAR tests below.
export JAR_PREP_LOG="${test_dir}/jar-prep.log"
cat >"${fixture}/docker-compose/iceberg/prepare-jars.sh" <<'EOF'
#!/usr/bin/env bash
echo "prepare-jars" >>"${JAR_PREP_LOG}"
EOF
# Exercise actual manifest parsing and both runtime sources without a network.
jar_root="$test_dir/standalone"
mkdir -p "$jar_root/data/input/jars" "$jar_root/repo" "$jar_root/cache/jars"
cp "$ROOT/docker-compose/iceberg/prepare-jars.sh" "$jar_root/"
manifest="$jar_root/fixture-jars.manifest"
printf '# Runtime artifacts\n\n' >"$manifest"
for i in {1..6}; do
    name="demo-$i.jar"
    echo "fixture $i" >"$jar_root/repo/$name"
    echo "repo/$name $(sha256_file "$jar_root/repo/$name")" >>"$manifest"
done
mv "$jar_root/repo/demo-1.jar" "$jar_root/data/input/jars/"
echo stale >"$jar_root/cache/jars/demo-2.jar"
echo stale >"$jar_root/data/input/jars/demo-3.jar"
MAVEN_REPOSITORY_URL="file://$jar_root" bash "$jar_root/prepare-jars.sh"
[[ $(find "$jar_root/cache/jars" -name '*.jar' -type f | wc -l) == 6 ]]
MAVEN_REPOSITORY_URL=file:///nonexistent bash "$jar_root/prepare-jars.sh"
rm "$jar_root/cache/jars/demo-4.jar"
echo broken >"$jar_root/repo/demo-4.jar"
if MAVEN_REPOSITORY_URL="file://$jar_root" bash "$jar_root/prepare-jars.sh" 2>"$test_dir/bad-jar"; then
    fail "corrupt JAR accepted"
fi
grep -q 'Checksum mismatch' "$test_dir/bad-jar"
[[ -z $(find "$jar_root/cache/jars" -name 'demo-4.jar*') ]]
echo "PASS: JAR manifest, verified cache, ZIP reuse, mirror and failed publication"

# Docker stub that records every command and emulates rootless_fixture_cmd's directory wipe.
export DOCKER_TEST_LOG="${test_dir}/docker.log"
cat >"${test_dir}/bin/docker" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "info" ]]; then
    if [[ "${2:-}" == "--format" && "${3:-}" == '{{.ServerVersion}}' ]]; then
        echo "29.5.0"
    else
        echo '["name=rootless"]'
    fi
    exit 0
fi
printf '%s\n' "$*" >>"${DOCKER_TEST_LOG}"
if [[ "${1:-}" == "run" ]]; then
    mount_src=""
    for arg in "$@"; do
        case "${arg}" in
        type=bind,source=*,target=/fixture)
            mount_src="${arg#type=bind,source=}"
            mount_src="${mount_src%,target=/fixture}"
            ;;
        esac
    done
    if [[ -n "${mount_src}" && -d "${mount_src}" ]]; then
        find "${mount_src}" -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +
    fi
    exit 0
fi
if [[ "${1:-}" == "compose" ]]; then
    exit 0
fi
exit 1
EOF
chmod +x "${test_dir}/bin/docker"

# Build a valid synthetic Iceberg fixture ZIP and a bad-layout ZIP.
seed_build="${test_dir}/seed-build"
mkdir -p \
    "${seed_build}/iceberg_data/input/pgdata" \
    "${seed_build}/iceberg_data/input/minio/warehouse/nyc/taxis/metadata" \
    "${seed_build}/iceberg_data/output/spark-warehouse"
printf 'clean-pg-catalog\n' >"${seed_build}/iceberg_data/input/pgdata/PG_VERSION"
printf 'clean-metadata-v1\n' >"${seed_build}/iceberg_data/input/minio/warehouse/nyc/taxis/metadata/00001.metadata.json"

object_rel="regression/datalake/pipeline_data/iceberg_data_test.zip"
mirror_zip="${test_dir}/mirror/${object_rel}"
mkdir -p "$(dirname "${mirror_zip}")"
(
    cd "${seed_build}"
    zip -qr "${mirror_zip}" iceberg_data
)
valid_sha="$(sha256_file "${mirror_zip}")"

bad_layout_build="${test_dir}/bad-layout-build"
mkdir -p "${bad_layout_build}/wrong_root"
printf 'oops\n' >"${bad_layout_build}/wrong_root/file.txt"
bad_layout_zip="${test_dir}/mirror/regression/datalake/pipeline_data/bad_layout.zip"
(
    cd "${bad_layout_build}"
    zip -qr "${bad_layout_zip}" wrong_root
)
bad_layout_sha="$(sha256_file "${bad_layout_zip}")"

export PATH="${test_dir}/bin:${PATH}"
export CONTAINER_UID="iceberg-cold-test-"
export DOCKER_HOST="unix:///iceberg-cold-test.sock"
export IP_HOST="127.0.0.1"
export ICEBERG_FIXTURE_URL_PREFIX="file://${test_dir}/mirror"

iceberg_dir="${fixture}/docker-compose/iceberg"
manifest_path="${iceberg_dir}/fixture-archives.manifest"

# 2. Negative test: tampered SHA-256 must fail non-zero and leave no data/ or cached archive.
tampered_sha="0000000000000000000000000000000000000000000000000000000000000000"
printf 'iceberg_data %s %s\n' "${object_rel}" "${tampered_sha}" >"${manifest_path}"
: >"${DOCKER_TEST_LOG}"
if bash "${fixture}/run-thirdparties-docker.sh" -c iceberg >"${test_dir}/bad-sha.log" 2>&1; then
    fail "tampered SHA-256 unexpectedly succeeded"
fi
[[ ! -d "${iceberg_dir}/data" ]] || fail "tampered SHA-256 left data/ directory behind"
if compgen -G "${iceberg_dir}/cache/archives/*" >/dev/null; then
    fail "tampered SHA-256 polluted cache/archives"
fi
if grep -q ' up ' "${DOCKER_TEST_LOG}"; then
    fail "tampered SHA-256 reached docker compose up"
fi

# 3. Negative test: valid SHA-256 but invalid archive directory layout must fail cleanly.
printf 'iceberg_data regression/datalake/pipeline_data/bad_layout.zip %s\n' "${bad_layout_sha}" >"${manifest_path}"
if bash "${fixture}/run-thirdparties-docker.sh" -c iceberg >"${test_dir}/bad-layout.log" 2>&1; then
    fail "invalid archive layout unexpectedly succeeded"
fi
[[ ! -d "${iceberg_dir}/data" ]] || fail "invalid archive layout left data/ behind"

# 4. Negative test: invalid ICEBERG_CLEAN_RESET value must fail before touching Docker up.
printf 'iceberg_data %s %s\n' "${object_rel}" "${valid_sha}" >"${manifest_path}"
: >"${DOCKER_TEST_LOG}"
if ICEBERG_CLEAN_RESET=invalid bash "${fixture}/run-thirdparties-docker.sh" -c iceberg >"${test_dir}/bad-flag.log" 2>&1; then
    fail "invalid ICEBERG_CLEAN_RESET unexpectedly succeeded"
fi
if grep -q ' up ' "${DOCKER_TEST_LOG}"; then
    fail "invalid ICEBERG_CLEAN_RESET reached docker compose up"
fi

# 4b. Corrupt pre-existing read-only (0444) cached archive must be discarded and re-fetched cleanly.
mkdir -p "${iceberg_dir}/cache/archives"
cached_zip="${iceberg_dir}/cache/archives/${valid_sha}-iceberg_data_test.zip"
printf 'corrupt-bytes\n' >"${cached_zip}"
chmod 0444 "${cached_zip}"

# 5. Default start (ICEBERG_CLEAN_RESET unset): discards corrupt cache, extracts verified data/,
#    and caches read-only ZIP.
: >"${DOCKER_TEST_LOG}"
bash "${fixture}/run-thirdparties-docker.sh" -c iceberg >"${test_dir}/round1-default.log" 2>&1
[[ -f "${cached_zip}" ]] || fail "verified archive was not saved in cache/archives"
[[ "$(sha256_file "${cached_zip}")" == "${valid_sha}" ]] || fail "corrupt cached archive was not replaced"
[[ ! -w "${cached_zip}" ]] || fail "cached archive should be read-only (0444)"
[[ -f "${iceberg_dir}/data/input/pgdata/PG_VERSION" ]] || fail "pgdata missing after initial extraction"
[[ -f "${iceberg_dir}/data/input/minio/warehouse/nyc/taxis/metadata/00001.metadata.json" ]] \
    || fail "warehouse metadata missing after initial extraction"
grep -q ' down --remove-orphans$' "${DOCKER_TEST_LOG}" \
    || fail "default start should run compose down --remove-orphans without --volumes"

# Mutate data/ as a local developer or dirty regression suite would.
mkdir -p "${iceberg_dir}/data/input/minio_data/dirty_bucket"
printf 'dirty-local-table\n' >"${iceberg_dir}/data/input/pgdata/local_dev_marker"
printf 'dirty-object\n' >"${iceberg_dir}/data/input/minio_data/dirty_bucket/obj"
rm -f "${iceberg_dir}/data/input/minio/warehouse/nyc/taxis/metadata/00001.metadata.json"

# Remove the remote mirror file to prove subsequent runs reuse cache/archives without re-downloading.
rm -f "${mirror_zip}"

# Second default start must preserve local developer modifications in data/ (#50578).
: >"${DOCKER_TEST_LOG}"
bash "${fixture}/run-thirdparties-docker.sh" -c iceberg >"${test_dir}/round2-default.log" 2>&1
[[ -f "${iceberg_dir}/data/input/pgdata/local_dev_marker" ]] \
    || fail "default restart did not preserve existing local data/ (#50578)"
[[ ! -f "${iceberg_dir}/data/input/minio/warehouse/nyc/taxis/metadata/00001.metadata.json" ]] \
    || fail "default restart unexpectedly overwrote existing data/"

# A standalone extraction may target a scratch path, but the launcher always
# mounts ./data. Reject mismatches before touching either directory or stack.
scratch="$test_dir/custom"
ICEBERG_DATA_DIR="$scratch" bash "$iceberg_dir/prepare-data.sh" >"$test_dir/extract.log"
[[ -f "$scratch/input/pgdata/PG_VERSION" ]] || fail "standalone extraction lost its override"
touch "$scratch/keep"
for reset in 0 1; do
    : >"$DOCKER_TEST_LOG"
    : >"$JAR_PREP_LOG"
    if ICEBERG_DATA_DIR="$scratch" ICEBERG_CLEAN_RESET=$reset \
        bash "$fixture/run-thirdparties-docker.sh" -c iceberg >"$test_dir/mismatch.log" 2>&1; then
        fail "launcher accepted a different ICEBERG_DATA_DIR (reset=$reset)"
    fi
    grep -q 'ICEBERG_DATA_DIR' "$fixture/logs/start_iceberg.log" || fail "wrong rejection"
    if grep -Eq '^(compose|run|pull) ' "$DOCKER_TEST_LOG"; then fail "stack already changed"; fi
    [[ ! -s "$JAR_PREP_LOG" && -f "$scratch/keep" && -f "$iceberg_dir/data/input/pgdata/local_dev_marker" ]] \
        || fail "directory mismatch touched data or prepared JARs"
done

# 6. --stop must only tear down containers without --volumes and without wiping data/,
#    even if ICEBERG_CLEAN_RESET=1 happens to be set in the environment.
: >"${DOCKER_TEST_LOG}"
: >"${JAR_PREP_LOG}"
ICEBERG_DATA_DIR="$scratch" ICEBERG_CLEAN_RESET=1 bash "${fixture}/run-thirdparties-docker.sh" -c iceberg --stop \
    >"${test_dir}/stop.log" 2>&1
[[ -f "${iceberg_dir}/data/input/pgdata/local_dev_marker" ]] \
    || fail "--stop unexpectedly wiped data/"
[[ ! -s "${JAR_PREP_LOG}" ]] || fail "--stop unexpectedly ran JAR preparation"
grep -q ' down --remove-orphans$' "${DOCKER_TEST_LOG}" \
    || fail "--stop did not run non-destructive compose down --remove-orphans"
if grep -q -- '--volumes' "${DOCKER_TEST_LOG}"; then
    fail "--stop must not pass --volumes"
fi

# 7. Clean cold reset (ICEBERG_CLEAN_RESET=1): tears down with --volumes,
#    wipes dirty data/ via rootless helper, and restores clean
#    seed from the read-only cached ZIP without any network download.
: >"${DOCKER_TEST_LOG}"
ICEBERG_CLEAN_RESET=1 bash "${fixture}/run-thirdparties-docker.sh" -c iceberg \
    >"${test_dir}/clean-reset.log" 2>&1
grep -q ' down --volumes --remove-orphans$' "${DOCKER_TEST_LOG}" \
    || fail "ICEBERG_CLEAN_RESET=1 did not pass --volumes to compose down"
grep -q 'type=bind,source=.*docker-compose/iceberg/data,target=/fixture' "${DOCKER_TEST_LOG}" \
    || fail "ICEBERG_CLEAN_RESET=1 did not reset data/ through rootless_fixture_cmd"
[[ ! -e "${iceberg_dir}/data/input/pgdata/local_dev_marker" ]] \
    || fail "ICEBERG_CLEAN_RESET=1 left dirty marker in pgdata"
[[ ! -e "${iceberg_dir}/data/input/minio_data" ]] \
    || fail "ICEBERG_CLEAN_RESET=1 left dirty minio_data directory"
[[ -f "${iceberg_dir}/data/input/minio/warehouse/nyc/taxis/metadata/00001.metadata.json" ]] \
    || fail "ICEBERG_CLEAN_RESET=1 did not restore deleted pre-existing warehouse metadata"

# 8. An empty data/ directory (e.g. from an interrupted reset) must be populated on next start.
rm -rf "${iceberg_dir}/data"
mkdir -p "${iceberg_dir}/data"
bash "${fixture}/run-thirdparties-docker.sh" -c iceberg >"${test_dir}/empty-dir-recovery.log" 2>&1
[[ -f "${iceberg_dir}/data/input/pgdata/PG_VERSION" ]] \
    || fail "empty data/ directory was not populated from cached archive"

echo "PASS"
