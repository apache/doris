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
touch juicefs/lib/juicefs-hadoop-1.3.1.jar
touch docker-compose/hive/scripts/prepare-hive-{runtime,data}.sh
export PATH="$tmp/bin:$PATH" CALLS="$tmp/calls" MINIO_API_PORT=9001
export HIVE_SHARED_ID=isolated IP_HOST=127.0.0.1 HIVE_HOST_ALIAS=localhost
export JFS_CLUSTER_META=postgres://tester@localhost:5732/fixture JFS_BUCKET_DIR="$tmp/bucket"
printf '#!/bin/sh\nexit 0\n' >bin/juicefs
cat >bin/docker <<'EOF'
#!/usr/bin/env bash
echo "$*" >>"$CALLS"
case "$*" in
    *ServerVersion*) echo 29.5.0 ;;
    info*) echo '["name=rootless"]' ;;
    "volume ls"*) echo isolated-hive3-pgdata ;;
    "volume rm"*) [[ -z "${BUSY_VOLUME:-}" ]] || exit 23 ;;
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
