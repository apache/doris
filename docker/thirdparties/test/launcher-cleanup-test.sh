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

# Exercise the actual worker and failure paths without a Docker daemon.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
mkdir -p bin docker-compose/{minio,postgresql,mongodb,lakesoul,hive/scripts/bootstrap}
cp "$root"/{run-thirdparties-docker.sh,docker-command.sh,docker-health.sh,custom_settings.env,juicefs-helpers.sh} .
cp "$root"/docker-compose/hive/{*.tpl,*_settings.env} docker-compose/hive/
cp "$root"/docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh docker-compose/hive/scripts/bootstrap/
touch docker-compose/{minio/minio-RELEASE.2024-11-07.yaml.tpl,postgresql/postgresql-14.yaml.tpl,lakesoul/lakesoul.yaml.tpl,mongodb/mongodb.{yaml,env}.tpl}
echo 'echo ./cache' >docker-compose/hive/scripts/prepare-hive-runtime.sh
# External uses a stack-local empty UID. The parent must retain that exact project.
echo 'if [[ ${FUNCNAME[1]:-} == start_hive_stack ]]; then local -x CONTAINER_UID=""; fi' >>docker-compose/hive/hive-2x_settings.env

export DOCKER_HOST=unix://"$tmp/fake.sock" PATH="$tmp/bin:$PATH" EVENTS="$tmp/events"
export IP_HOST=127.0.0.1 HIVE_HOST_ALIAS=localhost MINIO_API_PORT=9001
export JFS_CLUSTER_META=redis://localhost:6379/0 CONTAINER_UID=cleanup- START_CLEANUP_ON_FAILURE=1
export THIRD_PARTY_PREBAKE_ENABLED=0 HIVE_MODE=rebuild
unset COMPOSE_PROJECT_NAME

cat >bin/await-event <<'EOF'
#!/usr/bin/env bash
for i in {1..200}; do
    if grep -Fxq "$1" "$EVENTS"; then exit 0; fi
    sleep 0.05
done
exit 82
EOF
cat >docker-compose/hive/scripts/prepare-hive-data.sh <<'EOF'
if [[ $SCENARIO == prepare || $SCENARIO == inflight ]]; then
    await-event 'up minio' || exit 82
    echo prepare-failed >>"$EVENTS"
    exit 31
fi
EOF
cat >bin/docker <<'EOF'
#!/usr/bin/env bash
set -eu
case "$1" in
    info) if [[ $* == *ServerVersion* ]]; then echo 29.9.3; else echo '["name=rootless"]'; fi ;;
    inspect) echo 'running|healthy'; echo checked >>"$EVENTS" ;;
    run)
        if [[ $SCENARIO == before && $* == */postgresql/data/data* ]]; then exit 22; fi ;;
    volume|ps|exec) ;;
    compose)
        shift
        project=
        if [[ $1 == -p ]]; then project=$2; shift 2; fi
        [[ $1 == -f && -n $2 ]] || exit 83
        name=${project:-$(basename "$(dirname "$2")")}
        shift 2
        if [[ $1 == --env-file ]]; then shift 2; fi
        if [[ $1 == up && $name == minio && $SCENARIO == inflight ]]; then
            trap 'sleep 0.2; echo drained >>"$EVENTS"; exit 143' TERM
            echo 'up minio' >>"$EVENTS"
            sleep 20
            exit 84
        fi
        echo "$1 $name" >>"$EVENTS"
        if [[ $1 == up ]]; then
            case "$SCENARIO:$name" in
                ordinary:minio) await-event 'up postgresql'; exit 33 ;;
                hive:cleanup-hive3) await-event 'up hive2'; exit 34 ;;
                fast:minio) await-event checked; exit 35 ;;
                mongo:minio) await-event 'up mongodb'; exit 36 ;;
                lake:lakesoul) exit 38 ;;
                concurrent:*) await-event release; [[ $name != minio ]] || exit 37 ;;
            esac
        fi ;;
    *) exit 85 ;;
esac
EOF
printf '#!/bin/sh\nexit 91\n' >bin/curl
chmod +x bin/*

no_metadata() {
    [[ -z $(find logs -name '.stacks.*' -print -quit) ]]
}
fail_launch() {
    : >"$EVENTS"
    export SCENARIO=$1
    shift
    if bash run-thirdparties-docker.sh "$@" >launch.log 2>&1; then
        echo "unexpected success in $SCENARIO" >&2
        exit 1
    fi
    no_metadata
}
# A normal start already calls down. Check for a *second* down after failure.
fail_launch prepare -c minio,hive3
grep -qx prepare-failed "$EVENTS"
[[ $(tail -1 "$EVENTS") == 'down minio' ]] || { echo 'MinIO leaked after hive-prepare failure' >&2; exit 1; }
[[ $(grep -cx 'down minio' "$EVENTS") == 2 ]]
if grep -q '^up .*hive' "$EVENTS"; then exit 1; fi
START_CLEANUP_ON_FAILURE=0 fail_launch prepare -c minio,hive3
[[ $(grep -cx 'down minio' "$EVENTS") == 1 ]]

fail_launch ordinary -c pg,minio
[[ $(tail -2 "$EVENTS") == $'down minio\ndown postgresql' ]]
grep -qx 'logs minio' "$EVENTS"
fail_launch hive -c hive2,hive3
[[ $(tail -2 "$EVENTS") == $'down cleanup-hive3\ndown hive2' ]]
fail_launch before -c pg
[[ $(cat "$EVENTS") == 'down postgresql' ]]
fail_launch fast -c minio,hive3 --hive-mode fast
grep -qx checked "$EVENTS"
if grep -Eq '^(up|down) .*hive' "$EVENTS"; then exit 1; fi
mkdir -p docker-compose/lakesoul/data
fail_launch lake -c lakesoul
[[ $(grep -E '^(up|down) ' "$EVENTS") == $'down lakesoul\nup lakesoul\ndown lakesoul' ]]
fail_launch mongo -c mongodb,minio
[[ $(tail -2 "$EVENTS") == $'down minio\ndown mongodb' ]]
fail_launch inflight -c minio,hive3
[[ $(tail -2 "$EVENTS") == $'drained\ndown minio' ]]

# Both launches share LOG_ROOT but own different stacks and records.
: >"$EVENTS"
export SCENARIO=concurrent
bash run-thirdparties-docker.sh -c pg >pg.log 2>&1 &
pg=$!
bash run-thirdparties-docker.sh -c minio >minio.log 2>&1 &
minio=$!
await-event 'up postgresql'
await-event 'up minio'
python3 - <<'PY'
from pathlib import Path
dirs = list(Path("logs").glob(".stacks.*"))
assert len(dirs) == 2
for d in dirs:
    record, = d.iterdir()
    compose, env, project, end = record.read_bytes().split(b"\0")
    assert compose.endswith(b".yaml") and env.endswith(b".env") and project == end == b""
PY
echo release >>"$EVENTS"
wait "$pg"
if wait "$minio"; then exit 1; fi
[[ $(grep -cx 'down postgresql' "$EVENTS") == 1 && $(grep -cx 'down minio' "$EVENTS") == 2 ]]
grep -q 'compose: .*/postgresql/postgresql-14.yaml' pg.log
grep -qx 'ps postgresql' "$EVENTS"
no_metadata
echo 'PASS: preparation, disabled cleanup, reverse order, actual Hive project, pre-up failure, fast reuse, LakeSoul, MongoDB, in-flight drain, concurrent isolation and summary'
