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

dir=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$dir/../.." && pwd)
HOST_OS=$(uname -s)
. "$ROOT/docker-command.sh"
. "$ROOT/prebake-common.sh"
docker_cli() { docker "$@"; }
fail() { echo "Fluss snapshot: $*" >&2; exit 1; }
metadata() { python3 -B "$dir/prebake.py" "$@"; }
verify() { bash "$dir/scripts/verify-fixture.sh" "$@"; }
compose() { docker compose -f "$dir/fluss.yaml" --env-file "$dir/fluss.env" "$@"; }

cleanup() {
    local rc=$?
    trap - EXIT
    if [[ -n $carrier ]]; then docker rm -fv "$carrier" >/dev/null || rc=70; fi
    if (( teardown )); then compose down --volumes --remove-orphans || rc=70; fi
    if [[ -n $stage ]]; then
        reset_rootless_data_dir "$stage" && rmdir "$stage" || rc=70
    fi
    rm -rf -- "$work" || rc=70
    exit "$rc"
}

# Always inspect the same immutable image, including when promoting a candidate.
fetch_snapshot() {
    local values size hash
    resolve_snapshot "$1"
    mount_snapshot
    values=$(metadata validate "$work")
    read -r size hash <<<"$values"
    docker_run_ephemeral --network none "${snapshot_mount[@]}" alpine:3.20 sh -ec '
        file=/snapshot/snapshot.tar.gz
        test -f "$file" && test ! -L "$file" || exit 1
        test "$(stat -c %s "$file")" = "$1"
        echo "$2  $file" | sha256sum -c - >&2
        cat "$file"
    ' sh "$size" "$hash" | metadata check-archive
}

restore() {
    local ref="$repo:$fingerprint"
    if [[ -n ${1:-} ]]; then check_ref "$1"; ref=$1; fi
    fetch_snapshot "$ref"
    # The launcher owns teardown. Never merge files into an existing stack.
    mkdir -p "$dir/cache"
    stage=$(mktemp -d "$dir/cache/restore.XXXXXXXX")
    docker_run_ephemeral --network none --security-opt no-new-privileges "${snapshot_mount[@]}" \
        --mount "type=bind,source=$stage,target=/fixture" alpine:3.20 sh -ec '
        cd /fixture
        tar --numeric-owner -xzf /snapshot/snapshot.tar.gz
        test "$(stat -c %u:%g state/tablet)" = 9999:9999
        test "$(stat -c %u:%g remote)" = 9999:9999
        test "$(stat -c %u:%g state/zk-data)" = 1000:1000
        test "$(stat -c %u:%g state/zk-datalog)" = 1000:1000
        test "$(stat -c %u:%g state/minio)" = 0:0
        chmod 755 /fixture
    '
    verify --mode restore --offline "$stage"
    # rename(2) requires the same filesystem and an empty or absent destination.
    python3 -c 'import os,sys; os.replace(sys.argv[1], sys.argv[2])' "$stage" "$dir/data"
    stage=""
}

stop_service() {
    local name="${CONTAINER_UID}fluss-$1" state
    timeout 105 docker stop --signal TERM -t 90 "$name" >/dev/null
    state=$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' "$name")
    echo "$1 stopped: $state"
    [[ $state == 'exited 0 false' || $state == 'exited 143 false' ]] || fail "unclean exit: $1"
}

freeze() {
    local service registrations
    for service in sql-client taskmanager jobmanager tablet-server; do stop_service "$service"; done
    docker logs "${CONTAINER_UID}fluss-tablet-server" >"$work/tablet.log" 2>&1
    grep -Fq 'Shut down LogManager complete.' "$work/tablet.log" || fail "LogManager shutdown incomplete"
    if grep -Eq 'Controlled shutdown attempts finished .*succeeded: false' "$work/tablet.log"; then
        # A single replica cannot hand its leaders to another ISR member.
        grep -Fq 'is still the leader for the following buckets' "$work/tablet.log" ||
            fail "unexpected controlled shutdown failure"
        echo "Single replica retained leadership. LogManager closed, checking disk checkpoints."
    fi
    stop_service coordinator
    registrations=$(printf 'ls /fluss/coordinators/ids\nls /fluss/tabletservers/ids\nls /fluss/coordinators\nquit\n' |
        timeout 30 docker exec -i "${CONTAINER_UID}fluss-zookeeper" zkCli.sh -server 127.0.0.1:2181 2>/dev/null)
    [[ $(grep -cxF '[]' <<<"$registrations") == 2 ]] &&
        grep -Eq '^\[(election, epoch, ids|epoch, ids)\]$' <<<"$registrations" ||
        fail "ZooKeeper registrations remain or could not be checked"
    echo "ZooKeeper registrations cleared"
    for service in zookeeper-probe zookeeper minio; do stop_service "$service"; done
    verify --mode export --offline "$dir/data"
    compose down --volumes --remove-orphans
    teardown=0
}

export_snapshot() {
    local context="$work/context" tag="candidate-$(date -u +%Y%m%d%H%M%S)-$$" digest
    metadata clean
    . "$ROOT/custom_settings.env"
    [[ $CONTAINER_UID != doris-- ]] || fail "set a unique CONTAINER_UID"
    teardown=1
    THIRD_PARTY_PREBAKE_ENABLED=0 FLUSS_REMOTE_DATA_DIR=/doris/docker/thirdparties/docker-compose/fluss/data/remote \
        bash "$ROOT/run-thirdparties-docker.sh" -c fluss
    verify --mode export
    freeze
    mkdir "$context"
    docker_run_ephemeral --network none --mount "type=bind,source=$dir/data,target=/fixture,readonly" \
        alpine:3.20 tar -cf - -C /fixture state/zk-data state/zk-datalog state/tablet state/minio remote receipt.json |
        gzip -1 >"$context/snapshot.tar.gz"
    metadata manifest "$context"
    [[ $(metadata fingerprint) == "$fingerprint" ]] || fail "inputs changed during export"
    echo "Snapshot bytes: $(stat -c %s "$context/snapshot.tar.gz")"
    cp "$dir/Dockerfile.snapshot" "$context/"
    docker build --provenance=false --network none -t "$repo:$tag" -f "$context/Dockerfile.snapshot" "$context"
    registry push "$repo:$tag"
    digest=$(pull_digest "$repo:$tag")
    echo "Candidate: $repo@$digest"
    echo "Fingerprint: $fingerprint"
}

case ${1:-} in
    fingerprint) metadata fingerprint; exit ;;
    restore|export|promote|verify) ;;
    *) fail "expected fingerprint, export, restore, verify or promote" ;;
esac
configure_docker_access
if [[ $1 == verify ]]; then
    exec bash "$dir/scripts/verify-fixture.sh" "${@:2}"
fi
[[ $HOST_OS == Linux && $(docker version --format '{{.Server.Os}}/{{.Server.Arch}}') == linux/amd64 &&
   ${DOCKER_DEFAULT_PLATFORM:-linux/amd64} == linux/amd64 ]] || fail "expected linux/amd64"
if [[ $1 != promote ]]; then
    if [[ ! /proc/self/fd/8 -ef $dir ]]; then exec 8<"$dir"; fi
    flock -n 8 || { echo "Fluss fixture is busy" >&2; exit 70; }
fi
work=$(mktemp -d)
carrier="" stage="" teardown=0
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
fingerprint=$(metadata fingerprint)
setup_registry fluss
case $1 in
    export) export_snapshot ;;
    restore) restore "${2:-}" ;;
    promote) promote "${2:?expected candidate digest}" "${3:?expected fingerprint}" ;;
esac
