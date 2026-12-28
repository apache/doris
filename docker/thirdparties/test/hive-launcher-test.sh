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

# Run the real launcher, templates and health checks with a private Docker stub.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
mkdir -p bin juicefs/lib docker-compose/hive/scripts/{bootstrap,auxlib}
cp "$root"/{run-thirdparties-docker.sh,docker-command.sh,docker-health.sh,custom_settings.env,juicefs-helpers.sh} .
cp "$root"/docker-compose/hive/{*.tpl,*_settings.env} docker-compose/hive/
cp "$root"/docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh docker-compose/hive/scripts/bootstrap/
echo 'echo ./cache' >docker-compose/hive/scripts/prepare-hive-runtime.sh
echo 'echo "prepare workers=$LOAD_PARALLEL" >>"$CALLS"' >docker-compose/hive/scripts/prepare-hive-data.sh
mkdir -p docker-compose/minio
touch docker-compose/minio/minio-RELEASE.2024-11-07.yaml.tpl
export PATH="$tmp/bin:$PATH" CALLS="$tmp/calls" MINIO_API_PORT=9001
export HIVE_SHARED_ID=isolated IP_HOST=127.0.0.1 HIVE_HOST_ALIAS=localhost
export JFS_CLUSTER_META=postgres://tester@localhost:5732/fixture JFS_BUCKET_DIR="$tmp/bucket"
printf '#!/bin/sh\nexit 0\n' >bin/juicefs
cat >bin/getconf <<'EOF'
#!/bin/sh
test "$1" = _NPROCESSORS_ONLN || exit 1
echo "${TEST_CPUS:-8}"
EOF
cat >bin/docker <<'EOF'
#!/usr/bin/env bash
echo "$*" >>"$CALLS"
case "$*" in
    *ServerVersion*) echo 29.5.0 ;;
    info*) echo '["name=rootless"]' ;;
    "volume ls"*) echo isolated-hive3-pgdata ;;
    "volume rm"*) [[ -z "${BUSY_VOLUME:-}" ]] || exit 23 ;;
    "run "*"/restore/namenode"*"/restore/state"*"Incomplete Hive volumes"*) exit "${VOLUME_STATUS:-0}" ;;
    "run "*"/baseline:ro"*) [[ -z "${BROKEN_COPY:-}" ]] || exit 7 ;;
    ps*) echo test-hive3-metastore-postgresql ;;
    "exec test-hive3-metastore-postgresql"*) echo 1 ;;
    inspect*) echo "${HEALTH:-running|healthy}" ;;
esac
EOF
chmod +x bin/*
launch() {
    bash -c 'unset CONTAINER_UID; CONTAINER_UID=test-; if [[ "$1" = export ]]; then export CONTAINER_UID; fi
        shift; source ./run-thirdparties-docker.sh "$@"' _ "$@" >launcher.log 2>&1
}

grep -Fxq 'CONTAINER_UID="doris--"' custom_settings.env
# Both host extraction and the container loader must receive the same positive count.
for cores in 1 7; do
    : >"$CALLS"
    TEST_CPUS=$cores launch export -c hive2 --hive-mode rebuild
    if [[ $cores == 1 ]]; then workers=1; else workers=3; fi
    grep -Fxq "prepare workers=$workers" "$CALLS" || {
        echo "FAIL: expected $workers workers on $cores CPU(s)" >&2
        grep '^prepare workers=' "$CALLS" >&2
        exit 1
    }
    grep -Fq " -e LOAD_PARALLEL=$workers " "$CALLS"
done
: >"$CALLS"
TEST_CPUS=1 launch export -c hive2 --load-parallel 2 --hive-mode rebuild
grep -Fxq 'prepare workers=2' "$CALLS"
grep -Fq ' -e LOAD_PARALLEL=2 ' "$CALLS"

# A snapshot attempt resets all four volumes before it can fall back to extraction.
for invalid in 0 -1 1.5 ''; do
    : >"$CALLS"
    if THIRD_PARTY_PREBAKE_ENABLED=1 launch export -c hive2 --load-parallel "$invalid" --hive-mode rebuild; then
        echo "FAIL: accepted invalid --load-parallel '$invalid'" >&2
        exit 1
    fi
    grep -q 'Invalid --load-parallel' launcher.log
    [[ ! -s "$CALLS" ]]
done
launch export -c hive2 --load-parallel 0 --stop
grep -q '^compose -p test-hive2 .* down$' "$CALLS"
echo "PASS: Hive worker counts, validation before reset and stop priority"

for mode in shell export; do
    : >"$CALLS"
    launch "$mode" -c hive3 --hive-mode rebuild
    grep -Fq 'container_name: test-hive3-metastore' docker-compose/hive/hive-3x.yaml
    grep -Fq 'isolated-hive3-pgdata:' docker-compose/hive/hive-3x.yaml
    grep -q '^compose -p test-hive3 .* exec -T .* hive-metastore .*init-hive-baseline.sh' "$CALLS"
    grep -q '^exec test-hive3-metastore-postgresql psql ' "$CALLS"
    grep -q '^volume rm .*isolated-hive3-pgdata' "$CALLS"
done
: >"$CALLS"
launch export -c hive2 --hive-mode fast
for name in hadoop2-namenode hadoop2-datanode hive2-server hive2-metastore hive2-metastore-postgresql; do
    grep -q "^inspect .* test-${name}$" "$CALLS"
done
if grep -q ' up ' "$CALLS"; then exit 1; fi

HEALTH='running|none' launch shell -c hive2 --hive-mode fast
grep -q ' up ' "$CALLS"

: >"$CALLS"
if BUSY_VOLUME=1 launch shell -c hive3 --hive-mode rebuild; then
    echo "FAIL: busy volume was silently reused" >&2
    exit 1
fi
grep -q '^volume rm .*isolated-hive3-pgdata' "$CALLS"
if grep -q ' up ' "$CALLS"; then exit 1; fi
echo "PASS: UID rendering, Compose exec, PostgreSQL, health checks and volume reset"

# Make Hive preparation depend on an unrelated component starting. Serial
# preparation would time out here. Neither Hive worker may start early.
cat >docker-compose/hive/scripts/prepare-hive-data.sh <<'EOF'
echo "groups=$HIVE_BOOTSTRAP_GROUPS" >>"$CALLS"
if [[ -n ${CHECK_PARALLEL:-} ]]; then
    for i in {1..60}; do
        if grep -q '/minio/.* up ' "$CALLS"; then
            echo prepared >>"$CALLS"
            exit 0
        fi
        sleep 0.1
    done
    exit 42
fi
EOF
: >"$CALLS"
CHECK_PARALLEL=1 launch shell -c hive2,hive3,minio --hive-mode rebuild
[[ $(grep -c '^groups=' "$CALLS") -eq 1 ]]
grep -Fxq groups=common,hive2_only,hive3_only "$CALLS"
awk '/^prepared$/ {ready=1} /^compose -p test-hive.* up / {if (!ready) exit 1; count++}
    END {if (count != 2) exit 1}' "$CALLS"

echo 'exit 22' >docker-compose/hive/scripts/prepare-hive-baseline.sh
: >"$CALLS"
launch shell -c hive3 --hive-mode refresh
grep -q 'init-hive-baseline.sh' "$CALLS"
grep -q 'refresh-hive-modules.sh' "$CALLS"
echo 'exit 0' >docker-compose/hive/scripts/prepare-hive-baseline.sh
: >"$CALLS"
BROKEN_COPY=1 launch shell -c hive3 --hive-mode refresh
[[ $(grep -c '^volume rm .*isolated-hive3-pgdata' "$CALLS") -eq 2 ]]
grep -q 'init-hive-baseline.sh' "$CALLS"
: >"$CALLS"
launch shell -c hive3 --hive-mode refresh
if grep -q 'init-hive-baseline.sh' "$CALLS"; then exit 1; fi
grep -q 'refresh-hive-modules.sh' "$CALLS"
# A fast start must neither run initialization nor wipe partial volumes.
echo 'exit 22' >docker-compose/hive/scripts/prepare-hive-baseline.sh
for rc in 2 3; do
    : >"$CALLS"
    if VOLUME_STATUS=$rc launch shell -c hive3 --hive-mode fast; then exit 1; fi
    if grep -Eq 'init-hive-baseline|volume rm| up ' "$CALLS"; then exit 1; fi
done
: >"$CALLS"
echo 'exit 31' >docker-compose/hive/scripts/prepare-hive-data.sh
if launch shell -c hive2,hive3 --hive-mode rebuild; then exit 1; fi
if grep -q ' up ' "$CALLS"; then exit 1; fi
echo "PASS: concurrent preparation, cold fallback, partial cleanup and fast preservation"
