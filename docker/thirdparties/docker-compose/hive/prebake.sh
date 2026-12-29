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
fail() { echo "Hive prebake: $*" >&2; exit 1; }
metadata() { python3 "$dir/prebake.py" "$1" "$version" "${@:2}"; }
compose() {
    docker compose -p "${CONTAINER_UID}${version}" -f "$dir/hive-${version#hive}x.yaml" \
        --env-file "$dir/hadoop-hive-${version#hive}x.env" "$@"
}

cleanup() {
    local rc=$?
    trap - EXIT
    if [[ -n $carrier ]]; then docker rm -fv "$carrier" >/dev/null || rc=70; fi
    if (( teardown )); then compose down --remove-orphans || rc=70; fi
    rm -rf -- "$work" || rc=70
    exit "$rc"
}

fetch_snapshot() {
    local values size sha
    resolve_snapshot "$1"
    mount_snapshot
    values=$(metadata validate "$work" "$pg_major" "$pg_owner")
    read -r size sha <<<"$values"
    docker_run_ephemeral --network none "${snapshot_mount[@]}" alpine:3.20 sh -ec '
        file=/snapshot/snapshot.tar.gz
        test -f "$file" && test ! -L "$file" || exit 1
        test "$(stat -c %s "$file")" = "$1"
        echo "$2  $file" | sha256sum -c -
    ' sh "$size" "$sha"
}

check_postgres() {
    docker_run_ephemeral --network none --entrypoint pg_controldata -e LC_ALL=C \
        -v "$prefix-pgdata:/pg:ro" "$pg_image" /pg |
        grep -E '^Database cluster state: +shut down$'
}

restore() {
    local ref="$repo:$fingerprint"
    if [[ -n ${1:-} ]]; then check_ref "$1"; ref=$1; fi
    fetch_snapshot "$ref"
    # Only the launcher may discard old volumes. Never overlay a running or
    # partially populated stack, even when invoked directly.
    docker_run_ephemeral --network none --security-opt no-new-privileges \
        "${snapshot_mount[@]}" "${mounts[@]}" alpine:3.20 sh -ec '
        cd /vol
        for d in namenode datanode pgdata state; do test -z "$(ls -A "$d")"; done
        tar --numeric-owner -xzf /snapshot/snapshot.tar.gz namenode datanode pgdata state
        test "$(stat -c "%u:%g:%a" pgdata)" = "$1:700"
        test "$(cat pgdata/PG_VERSION)" = "$2"
        test -s pgdata/global/pg_control
        test ! -e pgdata/postmaster.pid
        test -f state/source-hashes-v1
        test -s state/modules/multi_catalog.sha
        nn=$(sed -n "s/^clusterID=//p" namenode/current/VERSION)
        dn=$(sed -n "s/^clusterID=//p" datanode/current/VERSION)
        test -n "$nn" && test "$nn" = "$dn" || exit 1
        echo "Restored PG_VERSION=$2 owner=$1 mode=700 HDFS clusterID=$nn"
    ' sh "$pg_owner" "$pg_major"
    check_postgres
    echo "Restored verified Hive snapshot $fingerprint"
}

# The Hadoop images have a shell as PID 1 that does not forward SIGTERM.
# Stop the JVM itself and prevent the restart policy from reviving it.
stop_service() {
    local service=$1 id code
    id=$(compose ps -q "$service")
    case "$service" in
        datanode|namenode)
            docker update --restart=no "$id" >/dev/null
            docker exec "$id" sh -ec '
                set --
                for proc in /proc/[0-9]*; do
                    if [ "$(cat "$proc/comm" 2>/dev/null)" = java ]; then set -- "$@" "${proc##*/}"; fi
                done
                test "$#" = 1
                kill -TERM "$1"'
            timeout 90 docker wait "$id" >/dev/null
            ;;
        *) compose stop -t 90 "$service" ;;
    esac
    code=$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' "$id")
    echo "$service: $code"
    [[ $code == 'exited 0' || $code == 'exited 143' ]] || fail "unclean shutdown: $service"
}

compress() {
    if command -v pigz >/dev/null; then pigz -1 -p 4; else gzip -1; fi
}

export_snapshot() {
    local tag="candidate-$(date -u +%Y%m%d%H%M%S)-$$" context="$work/build" service digest
    bash "$dir/scripts/verify-fixture.sh" "$version" --mode export
    for service in hive-server hive-metastore datanode namenode hive-metastore-postgresql; do
        stop_service "$service"
    done
    check_postgres
    compose down --remove-orphans
    teardown=0
    docker_run_ephemeral --network none "${mounts[@]}" alpine:3.20 sh -ec '
        cd /vol
        test -f state/source-hashes-v1 && test -s state/modules/multi_catalog.sha || exit 1
        test "$(cat pgdata/PG_VERSION)" = "$2"
        chown "$1" pgdata
        chmod 700 pgdata
        du -sk namenode datanode pgdata state
    ' sh "$pg_owner" "$pg_major"
    mkdir "$context"
    docker_run_ephemeral --network none "${mounts[@]}" alpine:3.20 \
        tar -cf - -C /vol namenode datanode pgdata state | compress >"$context/snapshot.tar.gz"
    metadata manifest "$context" "$pg_major" "$pg_owner"
    [[ $(metadata fingerprint) == "$fingerprint" ]] || fail "inputs changed during export"
    echo "Snapshot bytes: $(stat -c %s "$context/snapshot.tar.gz")"
    cp "$dir/Dockerfile.snapshot" "$context/"
    docker build --provenance=false --network none -t "$repo:$tag" -f "$context/Dockerfile.snapshot" "$context"
    registry push "$repo:$tag"
    digest=$(pull_digest "$repo:$tag")
    echo "Candidate: $repo@$digest"
    echo "Fingerprint: $fingerprint"
}

command=${1:-}
version=${2:-hive3}
[[ $version == hive2 || $version == hive3 ]] || fail "expected hive2 or hive3"
case "$command" in
    fingerprint) metadata fingerprint; exit ;;
    restore|export|promote|verify) ;;
    *) fail "expected fingerprint, export, restore, verify or promote" ;;
esac
configure_docker_access
if [[ $command == verify ]]; then
    if [[ -z "${CONTAINER_UID+x}" ]]; then
        . "$ROOT/custom_settings.env"
    fi
    exec bash "$dir/scripts/verify-fixture.sh" "$version" "${@:3}"
fi
[[ $HOST_OS == Linux && $(docker version --format '{{.Server.Os}}/{{.Server.Arch}}') == linux/amd64 &&
   ${DOCKER_DEFAULT_PLATFORM:-linux/amd64} == linux/amd64 ]] || fail "expected linux/amd64"
work=$(mktemp -d)
carrier=""
teardown=0
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
setup_registry "$version"
fingerprint=$(metadata fingerprint)
pg_image=$(metadata postgres-image)
identity=$(docker_run_ephemeral --network none --entrypoint sh "$pg_image" -ec '
    printf "%s:%s " "$(id -u postgres)" "$(id -g postgres)"
    postgres -V | cut -d" " -f3 | cut -d. -f1,2')
read -r pg_owner pg_major <<<"$identity"
[[ $pg_owner =~ ^[0-9]+:[0-9]+$ && $pg_major == 9.5 ]] || fail "unexpected PostgreSQL identity"
prefix="${HIVE_SHARED_ID:-doris-shared}-$version"
mounts=()
for suffix in namenode datanode pgdata state; do mounts+=(-v "$prefix-$suffix:/vol/$suffix"); done

case "$command" in
    export)
        metadata clean
        . "$ROOT/custom_settings.env"
        [[ $CONTAINER_UID != doris-- ]] || fail "set a unique CONTAINER_UID"
        teardown=1
        THIRD_PARTY_PREBAKE_ENABLED=0 HIVE_PREBAKE_BUILD=1 \
            bash "$ROOT/run-thirdparties-docker.sh" -c "$version" --load-parallel 2 --hive-mode rebuild --hive-modules all
        export_snapshot
        ;;
    restore) restore "${3:-}" ;;
    promote) promote "${3:?expected candidate digest}" "${4:?expected fingerprint}" ;;
esac
