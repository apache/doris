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

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
mkdir -p bin docker-compose/hive/scripts/bootstrap docker-compose/fluss
cp "$root"/{run-thirdparties-docker.sh,docker-command.sh,docker-health.sh,custom_settings.env,juicefs-helpers.sh} .
cp "$root"/docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh docker-compose/hive/scripts/bootstrap/
cp "$root"/docker-compose/fluss/{*.tpl,fluss-network.sh} docker-compose/fluss/
echo 'echo fetch >>"$EVENTS"' >docker-compose/fluss/fetch-paimon-s3.sh
cat >bin/docker <<'DOCKER'
#!/usr/bin/env bash
set -eu
case $1 in
    info) echo '["name=rootless"]' ;;
    run) echo "reset $*" >>"$EVENTS" ;;
    compose)
        case " $* " in
            *" down "*) echo down >>"$EVENTS" ;;
            *" up "*) echo "up $FLUSS_REMOTE_HOST_DIR $FLUSS_REMOTE_DATA_DIR $FLUSS_LAKE_S3_ENDPOINT" >>"$EVENTS" ;;
            *" logs "*) echo "FLUSS_TIMING attempts=1" ;;
            *) exit 1 ;;
        esac ;;
    *) exit 1 ;;
esac
DOCKER
chmod +x bin/docker
export PATH="$tmp/bin:$PATH" EVENTS="$tmp/events" DOCKER_HOST=unix:///no-daemon
export IP_HOST=192.0.2.1 CONTAINER_UID=test-a-
unset FLUSS_HOST_IP FLUSS_REMOTE_DATA_DIR THIRD_PARTY_PREBAKE_ENABLED
host="$tmp/docker-compose/fluss/data/remote"
check_path() {
    : >"$EVENTS"
    bash run-thirdparties-docker.sh -c fluss >launcher.log
    grep -Fxq "up $host $1 http://fluss-lake-minio:9000" "$EVENTS"
    grep -Fq "source=$tmp/docker-compose/fluss/data,target=/fixture" "$EVENTS"
    grep -Fxq 'FLUSS_TIMING attempts=1' logs/start_fluss.log
    grep -Fq "container_name: ${CONTAINER_UID}fluss-tablet-server" docker-compose/fluss/fluss.yaml
    ! grep -Fq 'doris--fluss' docker-compose/fluss/fluss.yaml || exit 1
}
check_path "$host"
export THIRD_PARTY_PREBAKE_ENABLED=1 CONTAINER_UID=test-b-
check_path /doris/docker/thirdparties/docker-compose/fluss/data/remote
export FLUSS_REMOTE_DATA_DIR=/another-root/files
check_path "$FLUSS_REMOTE_DATA_DIR"
export THIRD_PARTY_PREBAKE_ENABLED=0
check_path "$FLUSS_REMOTE_DATA_DIR"
: >"$EVENTS"
THIRD_PARTY_PREBAKE_ENABLED=1 FLUSS_HOST_IP=127.0.0.1 bash run-thirdparties-docker.sh -c fluss --stop >launcher.log
[[ $(cat "$EVENTS") == down ]]

python3 - "$root/docker-compose/fluss" <<'PY'
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
sql = (root / 'sql/init.sql').read_text()
tables = re.findall(r'^CREATE TABLE (\w+) .*?WITH \((.*?)\);', sql, re.M | re.S)
assert len(tables) == 30
for name, options in tables:
    assert options.count("'table.log.ttl' = '0ms'") == 1, name
assert sql.count("'table.datalake.freshness' = '30s'") == 16
assert "'rows-per-second' = '200000'" in sql
env = (root / 'fluss.env.tpl').read_text()
yaml = (root / 'fluss.yaml.tpl').read_text()
images = re.findall(r'^(?:    image: |FLUSS_\w+_IMAGE=)([^$\s]+)$', yaml + env, re.M)
assert len(set(images)) == 4
assert all(re.fullmatch(r'[^@]+@sha256:[0-9a-f]{64}', image) for image in images)
assert yaml.count('${FLUSS_REMOTE_HOST_DIR}:${FLUSS_REMOTE_DATA_DIR}') == 5
for pair in ('zk-data:/data', 'zk-datalog:/datalog', 'tablet:/tmp/fluss/data', 'minio:/data'):
    assert yaml.count('./data/state/' + pair) == 1, pair
PY
echo 'Fluss host paths, UID, stop, pinned images and retention passed'
