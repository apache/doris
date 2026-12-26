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

# Component entrypoints supply fail, fetch_snapshot, work, and fingerprint.
prebake_repository() {
    local component=$1 namespace=${THIRD_PARTY_PREBAKE_NAMESPACE:-} path
    case "$component" in
        iceberg) path=${ICEBERG_PREBAKE_IMAGE_REPO:-} ;;
        hive3) path=${HIVE3_PREBAKE_IMAGE_REPO:-} ;;
        hive2) path=${HIVE2_PREBAKE_IMAGE_REPO:-} ;;
        fluss) path=${FLUSS_PREBAKE_IMAGE_REPO:-} ;;
        *) return 1 ;;
    esac
    if [[ -z $path && -n $namespace ]]; then
        path="$namespace/$component"
    elif [[ -z $path && $component == iceberg ]]; then
        path=${THIRD_PARTY_PREBAKE_IMAGE_REPO:-}
    fi
    [[ $path =~ ^[a-z0-9][a-z0-9._-]*(/[a-z0-9][a-z0-9._-]*)*$ ]] || return 1
    echo "$path"
}

# Only the registry operations see the temporary credentials. In particular,
# Compose and helper pulls retain the user's Docker Hub configuration.
registry() (
    unset THIRD_PARTY_PREBAKE_PASSWORD
    if [[ -n "$auth" ]]; then
        unset DOCKER_CONTEXT
        export DOCKER_CONFIG="$auth" DOCKER_HOST="$endpoint"
    fi
    local seconds
    case "$1" in
        login) seconds=${THIRD_PARTY_PREBAKE_LOGIN_TIMEOUT:-60} ;;
        push) seconds=${THIRD_PARTY_PREBAKE_PUSH_TIMEOUT:-3600} ;;
        pull) seconds=${THIRD_PARTY_PREBAKE_PULL_TIMEOUT:-900} ;;
        *) return 1 ;;
    esac
    [[ $seconds =~ ^[1-9][0-9]*$ ]] || fail "invalid registry timeout"
    # The launcher cancels each worker's process group on sibling failure.
    # Keep the Docker CLI in that group while still enforcing its deadline.
    timeout --foreground --kill-after=10s "$seconds" docker "$@"
)

setup_registry() {
    local host=${THIRD_PARTY_PREBAKE_REGISTRY:?set THIRD_PARTY_PREBAKE_REGISTRY}
    local path
    path=$(prebake_repository "$1") || fail "missing or invalid $1 snapshot repository"
    [[ $host =~ ^[a-zA-Z0-9][a-zA-Z0-9.-]*(:[0-9]+)?$ &&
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
    local ref=$1 output rc
    output=$(registry pull "$ref" 2>&1) || {
        rc=$?
        if (( rc == 70 || rc >= 128 )); then return "$rc"; fi
        printf '%s\n' "$output" >&2
        case "$output" in
            *"manifest unknown"*|*"manifest for "*" not found"*|*"$ref: not found") return 3 ;;
        esac
        return 1
    }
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
resolve_snapshot() {
    local ref=$1 digest
    digest=$(pull_digest "$ref")
    if [[ "$ref" == *@* && "$repo@$digest" != "$ref" ]]; then
        fail "registry returned a different digest"
    fi
    echo "Resolved $repo@$digest"
    image=$(docker image inspect --format '{{.Id}}' "$repo@$digest")
}

copy_snapshot() {
    carrier=$(docker create --pull=never "$image" /noop)
    docker cp "$carrier:/manifest.json" "$work/manifest.json"
    docker cp "$carrier:/snapshot.tar.gz" "$work/snapshot.tar.gz"
    docker rm -v "$carrier" >/dev/null
    carrier=""
}

# Probe the actual carrier and helper on this daemon. Never run carrier code.
# Only fall back before touching any destination volume.
mount_snapshot() {
    local rc
    snapshot_mount=(--mount "type=image,source=$image,target=/snapshot,readonly")
    if docker_run_ephemeral --network none "${snapshot_mount[@]}" alpine:3.20 \
        cat /snapshot/manifest.json >"$work/manifest.json"; then
        echo "Snapshot transport: image"
    else
        rc=$?
        if (( rc == 70 || rc >= 128 )); then return "$rc"; fi
        echo "Snapshot transport: docker cp"
        copy_snapshot
        snapshot_mount=(--mount "type=bind,source=$work/snapshot.tar.gz,target=/snapshot/snapshot.tar.gz,readonly")
    fi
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
