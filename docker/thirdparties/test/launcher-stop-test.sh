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

# Run the real CLI against an isolated fixture tree and a Docker stub.
# Requires Bash 4+, like the launcher; does not access a real daemon.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." &>/dev/null && pwd)"
test_dir="$(mktemp -d /tmp/doris-stop-test.XXXXXX)"
trap 'rm -rf "${test_dir}"' EXIT
fixture="${test_dir}/thirdparties"
mkdir -p "${fixture}" "${test_dir}/bin"
for file in \
    run-thirdparties-docker.sh docker-command.sh docker-health.sh \
    juicefs-helpers.sh custom_settings.env \
    docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh \
    docker-compose/hive/hive-3x_settings.env \
    docker-compose/hive/hadoop-hive.env.tpl \
    docker-compose/hive/hadoop-hive-3x.env.tpl \
    docker-compose/hive/hive-3x.yaml.tpl \
    docker-compose/fluss/fluss.env.tpl docker-compose/fluss/fluss.yaml.tpl \
    docker-compose/iceberg-rest/{iceberg-rest_settings.env,docker-compose.yaml.tpl,hdfs-rootless.yaml.tpl} \
    docker-compose/kerberos/hadoop-hive.env.tpl docker-compose/kerberos/kerberos.yaml.tpl \
    docker-compose/kerberos/kerberos1_settings.env docker-compose/kerberos/kerberos2_settings.env \
    docker-compose/kerberos/conf/{kdc.conf,krb5.conf,core-site.xml,hdfs-site.xml,hive-site.xml}.tpl; do
    mkdir -p "$(dirname "${fixture}/${file}")"
    cp "${ROOT}/${file}" "${fixture}/${file}"
done

export STOP_TEST_DOCKER_LOG="${test_dir}/docker.log"
export STOP_TEST_PREPARE_MARKER="${test_dir}/prepare-called"
cat >"${fixture}/docker-compose/hive/scripts/prepare-hive-data.sh" <<'EOF'
touch "${STOP_TEST_PREPARE_MARKER}"
exit 99
EOF
cat >"${test_dir}/bin/docker" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == info ]]; then
    echo '["name=rootless"]'
    exit 0
fi
printf '%s\n' "$*" >>"${STOP_TEST_DOCKER_LOG}"
if [[ "${1:-}" == network ]]; then
    case "${2:-}" in
        ls) echo fixture-bridge ;;
        inspect) echo "${STOP_TEST_NETWORK_CONTAINERS:-0}" ;;
        rm) : ;;
        *) exit 1 ;;
    esac
    exit 0
fi
[[ "${1:-}" == compose ]] || exit 1
for argument in "$@"; do
    case "$argument" in
        up) exit "${STOP_TEST_UP_EXIT:-0}" ;;
        down|config|logs|rm) exit 0 ;;
    esac
done
exit 1
EOF
cat >"${test_dir}/bin/envsubst" <<'EOF'
#!/bin/sh
cat
EOF
chmod +x "${test_dir}/bin/docker" "${test_dir}/bin/envsubst"

export PATH="${test_dir}/bin:${PATH}"
export CONTAINER_UID=rootless-stop-test-
export DOCKER_HOST=unix:///rootless-stop-test.sock
export IP_HOST=127.0.0.1
export HIVE_HOST_ALIAS=localhost
export JFS_CLUSTER_META=redis://127.0.0.1:6379/0
export HIVE_MODE=refresh
bash "${fixture}/run-thirdparties-docker.sh" -c hive3 --stop \
    >"${test_dir}/launcher.log" 2>&1
[[ ! -e "${STOP_TEST_PREPARE_MARKER}" ]]
grep -q 'compose -p rootless-stop-test-hive3 ' "${STOP_TEST_DOCKER_LOG}"
grep -q ' down$' "${STOP_TEST_DOCKER_LOG}"
bash "${fixture}/run-thirdparties-docker.sh" -c fluss --stop \
    >"${test_dir}/fluss-stop.log" 2>&1
grep -q '/fluss/fluss.yaml ' "${STOP_TEST_DOCKER_LOG}"
bash "${fixture}/run-thirdparties-docker.sh" -c kerberos --stop \
    >"${test_dir}/kerberos-stop.log" 2>&1
grep -q '/kerberos/kerberos.yaml .*down --remove-orphans$' "${STOP_TEST_DOCKER_LOG}"
echo "Hive stop bypasses data preparation and only tears down compose"
echo "Fluss stop needs no network-address discovery"
echo "Kerberos stop tears down the compose stack"

bash "${fixture}/run-thirdparties-docker.sh" -c iceberg-rest-hdfs \
    >"${test_dir}/iceberg-rest-hdfs-start.log" 2>&1
grep -q '/iceberg-rest/docker-compose.yaml up -d --wait iceberg-rest-hdfs$' "${STOP_TEST_DOCKER_LOG}"
bash "${fixture}/run-thirdparties-docker.sh" -c iceberg-rest-hdfs --stop \
    >"${test_dir}/iceberg-rest-hdfs-stop.log" 2>&1
grep -q '/iceberg-rest/docker-compose.yaml rm -s -f iceberg-rest-hdfs hdfs-datanode hdfs-namenode$' "${STOP_TEST_DOCKER_LOG}"
if grep -q '/iceberg-rest/docker-compose.yaml .*down' "${STOP_TEST_DOCKER_LOG}"; then
    echo "HDFS-only mode must not bring down the REST cloud catalogs" >&2
    exit 1
fi
grep -q 'network rm fixture-bridge$' "${STOP_TEST_DOCKER_LOG}"

: >"${STOP_TEST_DOCKER_LOG}"
STOP_TEST_NETWORK_CONTAINERS=1 bash "${fixture}/run-thirdparties-docker.sh" -c iceberg-rest-hdfs --stop \
    >"${test_dir}/iceberg-rest-hdfs-shared-stop.log" 2>&1
if grep -q 'network rm fixture-bridge$' "${STOP_TEST_DOCKER_LOG}"; then
    echo "HDFS-only stop removed a network still used by the cloud catalog" >&2
    exit 1
fi
echo "Iceberg REST HDFS stop removes an unused bridge and preserves an in-use bridge"

: >"${STOP_TEST_DOCKER_LOG}"
if STOP_TEST_UP_EXIT=33 START_CLEANUP_ON_FAILURE=1 bash "${fixture}/run-thirdparties-docker.sh" -c iceberg-rest-hdfs \
        >"${test_dir}/iceberg-rest-hdfs-failure.log" 2>&1; then
    echo "HDFS-only launch did not propagate the Compose failure" >&2
    exit 1
fi
grep -q '/iceberg-rest/docker-compose.yaml rm -s -f iceberg-rest-hdfs hdfs-datanode hdfs-namenode$' "${STOP_TEST_DOCKER_LOG}"
if grep -q '/iceberg-rest/docker-compose.yaml .*down' "${STOP_TEST_DOCKER_LOG}"; then
    echo "HDFS-only failure must not bring down the REST cloud catalogs" >&2
    exit 1
fi
echo "Iceberg REST HDFS failure cleanup targets just the HDFS services"

start_gcs() {
    enableGCS=TRUE gcsBucket=gcs-fixtures gcsEndpoint=gcs.example.test \
        gcsAccessKey=synthetic-access gcsSecretKey=synthetic-secret \
        awsBucket=aws-fixtures ossBucket=oss-fixtures obsBucket=obs-fixtures cosBucket=cos-fixtures \
        bash "${fixture}/run-thirdparties-docker.sh" -c iceberg-rest
}
start_gcs >"${test_dir}/iceberg-rest-gcs-start.log" 2>&1
grep -q '/iceberg-rest/docker-compose.yaml --profile gcs up -d --remove-orphans --wait$' "${STOP_TEST_DOCKER_LOG}"
echo "Iceberg REST starts the GCS profile with enableGCS=TRUE"

: >"${STOP_TEST_DOCKER_LOG}"
if STOP_TEST_UP_EXIT=33 START_CLEANUP_ON_FAILURE=1 start_gcs >"${test_dir}/iceberg-rest-gcs-failure.log" 2>&1; then
    echo "Full stack launch did not propagate the Compose failure" >&2
    exit 1
fi
# The first down is the normal pre-start teardown. Require another one after the failed up.
sed -n '/--profile gcs up /,$p' "${STOP_TEST_DOCKER_LOG}" |
    grep -q '/iceberg-rest/docker-compose.yaml --profile gcs down --remove-orphans$'
echo "Iceberg REST failure cleanup includes the GCS profile"

(
    unset cosEndpoint
    export awsEndpoint=https://s3.example.test
    export ossEndpoint=oss.example.test:443
    export obsEndpoint=http://obs.example.test
    . "${fixture}/docker-compose/iceberg-rest/iceberg-rest_settings.env"
    [[ "${awsEndpoint}" == https://s3.example.test ]]
    [[ "${ossEndpoint}" == https://oss.example.test:443 ]]
    [[ "${obsEndpoint}" == http://obs.example.test ]]
    [[ -z "${cosEndpoint}" ]]
    export cosEndpoint=cos.example.test
    . "${fixture}/docker-compose/iceberg-rest/iceberg-rest_settings.env"
    [[ "${cosEndpoint}" == https://cos.example.test ]]
)
echo "Iceberg REST storage endpoints preserve explicit schemes and default to HTTPS"
