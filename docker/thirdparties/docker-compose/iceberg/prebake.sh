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
# shellcheck source=../../docker-command.sh
. "$ROOT/docker-command.sh"
docker_cli() { docker "$@"; }
metadata() { python3 "$dir/prebake.py" "$@"; }
compose() { docker compose -f "$dir/iceberg.yaml" --env-file "$dir/iceberg.env" "$@"; }
fail() { echo "Iceberg prebake: $*" >&2; exit 1; }
usage() {
    fail "usage: prebake.sh fingerprint | export [--tag candidate-ID] | restore [REPO@sha256:DIGEST] | verify --mode core|full | promote REPO@sha256:DIGEST FINGERPRINT"
}

# Only the registry operations see the temporary credentials. In particular,
# Compose and helper pulls retain the user's Docker Hub configuration.
registry() (
    unset THIRD_PARTY_PREBAKE_PASSWORD
    if [[ -n "$auth" ]]; then
        unset DOCKER_CONTEXT
        export DOCKER_CONFIG="$auth" DOCKER_HOST="$endpoint"
    fi
    timeout --kill-after=10s 600 docker "$@"
)

setup_registry() {
    local host=${THIRD_PARTY_PREBAKE_REGISTRY:?set THIRD_PARTY_PREBAKE_REGISTRY}
    local path=${THIRD_PARTY_PREBAKE_IMAGE_REPO:?set THIRD_PARTY_PREBAKE_IMAGE_REPO}
    [[ $host =~ ^[a-zA-Z0-9][a-zA-Z0-9.-]*(:[0-9]+)?$ && $path =~ ^[a-z0-9][a-z0-9._/-]*$ &&
        ($host == localhost || $host == *.* || $host == *:*) ]] ||
        fail "expected a registry host[:port] and repository path"
    repo="$host/$path"
    auth=""
    local user=${THIRD_PARTY_PREBAKE_USER:-} password=${THIRD_PARTY_PREBAKE_PASSWORD:-}
    unset THIRD_PARTY_PREBAKE_PASSWORD
    if [[ -z "$user" && -z "$password" ]]; then
        return 0
    fi
    [[ -n "$user" && -n "$password" ]] || fail "provide both prebake user and password"
    endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
    [[ $endpoint == unix://* ]] || fail "explicit credentials require a local Docker socket"
    auth="$work/auth"
    mkdir -m 700 "$auth"
    # A nonempty auths map suppresses CLI auto-detection of a system credential helper.
    printf '{"auths":{"%s":{}}}\n' "$host" >"$auth/config.json"
    printf '%s\n' "$password" | registry login --username "$user" --password-stdin "$host"
}

# Always use a single manifest, including on engines with the containerd store.
# Resolve the registry digest, not the image configuration ID.
pull_digest() {
    local ref=$1 output
    if ! output=$(registry pull "$ref" 2>&1); then
        printf '%s\n' "$output" >&2
        case "$output" in
            *"manifest unknown"*|*"manifest for "*" not found"*|*"$ref: not found") return 3 ;;
        esac
        return 1
    fi
    printf '%s\n' "$output" >&2
    local digest
    digest=$(sed -n 's/^Digest: \(sha256:[0-9a-f]*\)$/\1/p' <<<"$output")
    [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || return 1
    printf '%s\n' "$digest"
}

check_ref() {
    [[ $1 == "$repo@"* && ${1#*@} =~ ^sha256:[0-9a-f]{64}$ ]] ||
        fail "expected immutable digest in the configured repository"
}

# The image is only a data carrier. It is never started.
fetch_snapshot() {
    local ref=$1 digest image
    digest=$(pull_digest "$ref")
    if [[ "$ref" == *@* && "$repo@$digest" != "$ref" ]]; then
        fail "registry returned a different digest"
    fi
    echo "Resolved $repo@$digest"
    image=$(docker image inspect --format '{{.Id}}' "$repo@$digest")
    carrier=$(docker create --pull=never "$image" /noop)
    docker cp "$carrier:/manifest.json" "$work/manifest.json"
    docker cp "$carrier:/snapshot.tar.gz" "$work/snapshot.tar.gz"
    docker rm -v "$carrier" >/dev/null
    carrier=""
    metadata validate "$work" "$pg_major"
}

# Export and restore use the same pinned Postgres binaries for all physical checks.
postgres_info() {
    local identity
    identity=$(docker run --rm --network none --entrypoint sh "$ICEBERG_POSTGRES_IMAGE" -ec '
        printf "%s:%s " "$(id -u postgres)" "$(id -g postgres)"
        postgres -V | cut -d" " -f3 | cut -d. -f1')
    read -r pg_owner pg_major <<<"$identity"
    [[ $pg_owner =~ ^[0-9]+:[0-9]+$ && $pg_major =~ ^[0-9]+$ ]] || fail "invalid postgres identity: $identity"
}

cleanup() {
    local rc=$?
    trap - EXIT
    if [[ -n "$carrier" ]]; then
        docker rm -fv "$carrier" >/dev/null || rc=70
    fi
    if [[ -n "$stage" && -d "$stage" ]]; then
        reset_rootless_data_dir "$stage" && rmdir "$stage" || rc=70
    fi
    if [[ $teardown == 1 ]]; then
        compose down --volumes --remove-orphans || rc=70
    fi
    rm -rf -- "$work" || rc=70
    exit "$rc"
}

stop_services() {
    local service code
    compose stop -t 60 "$@"
    for service in "$@"; do
        code=$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' "$(compose ps -aq "$service")")
        echo "$service: $code"
        [[ "$code" == "exited 0" || "$code" == "exited 143" ]] || fail "unclean shutdown: $service"
    done
}

export_snapshot() {
    local tag=$1 context="$work/build"
    [[ $tag =~ ^candidate-[a-zA-Z0-9_.-]+$ ]] || fail "use a unique candidate- tag"
    # shellcheck source=../../custom_settings.env
    . "$ROOT/custom_settings.env"
    [[ "$CONTAINER_UID" != doris-- ]] || fail "set a unique CONTAINER_UID"
    render_uid_template "$dir/iceberg.yaml.tpl" "$dir/iceberg.yaml"
    render_uid_template "$dir/entrypoint.sh.tpl" "$dir/scripts/entrypoint.sh"
    export ICEBERG_PREBAKE_RESTORED=0
    compose down --volumes --remove-orphans
    if [[ -d "$dir/data" ]]; then
        reset_rootless_data_dir "$dir/data"
        rmdir "$dir/data"
    fi
    bash "$dir/prepare-data.sh"
    bash "$dir/prepare-jars.sh"
    bash "$dir/prepare-paimon-jars.sh"
    teardown=1
    compose up -d --wait spark-iceberg
    compose ps -a
    bash "$dir/scripts/verify-fixture.sh" --mode core
    stop_services spark-iceberg
    stop_services rest
    stop_services postgres minio
    docker run --rm --network none --entrypoint pg_controldata -e LC_ALL=C \
        --mount "type=bind,source=$dir/data/input/pgdata,target=/pg,readonly" \
        "$ICEBERG_POSTGRES_IMAGE" /pg | grep -E '^Database cluster state: +shut down$'
    compose down --volumes --remove-orphans
    teardown=0
    # The seed can leave the top directory owned by postgres:root. Canonicalize
    # only that directory in the daemon's namespace before the read-only export.
    rootless_fixture_cmd "$dir/data" sh -ec '
        chown "$1" /fixture/input/pgdata
        chmod 700 /fixture/input/pgdata
    ' sh "$pg_owner"
    mkdir "$context"
    archive_iceberg_data "$dir/data" "$context/snapshot.tar.gz"
    metadata manifest "$context" "$pg_major"
    [[ "$(metadata fingerprint)" == "$fingerprint" ]] || fail "inputs changed during export"
    cp "$dir/Dockerfile.snapshot" "$context/"
    docker build --provenance=false --network none -t "$repo:$tag" -f "$context/Dockerfile.snapshot" "$context"
    registry push "$repo:$tag"
    local digest
    digest=$(pull_digest "$repo:$tag")
    echo "Candidate: $repo@$digest"
    echo "Fingerprint: $fingerprint"
}

restore_snapshot() {
    local ref="$repo:$fingerprint"
    if [[ -n $1 ]]; then
        check_ref "$1"
        ref=$1
    fi
    fetch_snapshot "$ref"
    stage=$(mktemp -d "$dir/.restore.XXXXXXXX")
    restore_iceberg_data "$stage" "$work/snapshot.tar.gz" "$pg_owner" "$pg_major"
    metadata marker >"$stage/.fixture-archive.sha256"
    # Rename on the same filesystem. Never merge with existing mutable data.
    python3 -c 'import os, sys; os.replace(sys.argv[1], sys.argv[2])' "$stage" "$dir/data"
    stage=""
    echo "Restored verified Iceberg snapshot $fingerprint"
}

promote() {
    local source=$1 target=$2 existing status
    check_ref "$source"
    [[ "$target" == "$fingerprint" ]] || fail "target must equal the current fingerprint"
    if existing=$(pull_digest "$repo:$target"); then
        [[ "$repo@$existing" == "$source" ]] || fail "immutable tag conflict: $existing"
        echo "Already promoted: $source"
        return
    else
        status=$?
        [[ $status == 3 ]] || fail "cannot check existing immutable tag"
    fi
    fetch_snapshot "$source"
    docker tag "$source" "$repo:$target"
    registry push "$repo:$target"
    existing=$(pull_digest "$repo:$target")
    [[ "$repo@$existing" == "$source" ]] || fail "promotion changed manifest digest"
    echo "Promoted $repo:$target -> $existing"
}

command=${1:-}
[[ $# -gt 0 ]] || usage
shift
case "$command" in
    fingerprint)
        exec python3 "$dir/prebake.py" fingerprint "$@"
        ;;
    export|restore|promote|verify) ;;
    *) usage ;;
esac
configure_docker_access
if [[ $command == verify ]]; then
    exec bash "$dir/scripts/verify-fixture.sh" "$@"
fi
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
[[ $HOST_OS == Linux && $platform == linux/amd64 && ${DOCKER_DEFAULT_PLATFORM:-$platform} == "$platform" ]] ||
    fail "snapshot not applicable: requires Linux and linux/amd64 (found $HOST_OS $platform)"
[[ -z ${ICEBERG_DATA_DIR:-} && -z ${ICEBERG_FIXTURE_MANIFEST:-} && -z ${PAIMON_JAR_DIR:-} ]] ||
    fail "snapshot not applicable with custom fixture paths"
ICEBERG_POSTGRES_IMAGE=$(metadata postgres-image)
export ICEBERG_POSTGRES_IMAGE
fingerprint=$(metadata fingerprint)
if [[ "$command" != promote ]]; then
    lock_iceberg_dir "$dir"
fi
work=$(mktemp -d)
carrier=""
stage=""
teardown=0
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
if [[ $command == export ]]; then
    metadata clean
fi
setup_registry
postgres_info
case "$command" in
    export)
        if [[ $# == 0 ]]; then
            export_snapshot "candidate-$(date -u +%Y%m%d%H%M%S)-$$"
        elif [[ $# == 2 && $1 == --tag ]]; then
            export_snapshot "$2"
        else
            usage
        fi
        ;;
    restore)
        [[ $# -le 1 ]] || usage
        restore_snapshot "${1:-}"
        ;;
    promote)
        [[ $# == 2 ]] || usage
        promote "$1" "$2"
        ;;
esac
