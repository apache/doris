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

render_uid_template() {
    local template_file="$1"
    local output_file="$2"
    local replacement="${CONTAINER_UID//\\/\\\\}"

    replacement="${replacement//&/\\&}"
    replacement="${replacement//|/\\|}"

    sed "s|doris--|${replacement}|g" "${template_file}" >"${output_file}"
}

configure_docker_access() {
    local rootless_runtime_dir
    local rootless_socket
    local security_options

    rootless_runtime_dir="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
    rootless_socket="${rootless_runtime_dir}/docker.sock"

    # An explicit endpoint or context takes precedence over socket discovery.
    if [[ "${HOST_OS}" != "Darwin" && -z "${DOCKER_HOST+x}" \
        && -z "${DOCKER_CONTEXT:-}" && -S "${rootless_socket}" ]]; then
        export DOCKER_HOST="unix://${rootless_socket}"
    fi

    if ! security_options="$(docker info --format '{{json .SecurityOptions}}')"; then
        echo "Unable to access Docker as the current user; start the user's rootless daemon or select its endpoint" >&2
        return 1
    fi
    # Docker Desktop on macOS runs its daemon in a VM. Linux requires the
    # user's rootless daemon; an accessible system daemon is not accepted.
    if [[ "${HOST_OS}" != "Darwin" && "${security_options}" != *'"name=rootless"'* ]]; then
        echo "This launcher requires rootless Docker on Linux; the selected daemon is rootful" >&2
        return 1
    fi
}

require_rootless_host_network() {
    local server_version
    local major
    local minor

    if [[ "${HOST_OS}" == "Darwin" ]]; then
        return 0
    fi
    server_version="$(docker_cli info --format '{{.ServerVersion}}')" || return
    major="${server_version%%.*}"
    minor="${server_version#*.}"
    minor="${minor%%.*}"
    # Older rootless host networks cannot reach ports published on the real
    # host, which these fixtures use for PostgreSQL and HDFS RPC.
    if ((major < 29 || (major == 29 && minor < 5))); then
        echo "Rootless host networking requires Docker Engine 29.5 or newer (found ${server_version})" >&2
        return 1
    fi
}

# Run a short-lived container with --cidfile cleanup so a failed start or signal
# never leaves a created/orphaned container behind when Docker's --rm misses it.
docker_run_ephemeral() (
    local cid_dir="" cid_file="" cid="" status="" run_pid="" rc=0
    local docker_bin=(docker)
    if declare -F docker_cli >/dev/null 2>&1; then
        docker_bin=(docker_cli)
    fi
    cid_dir=$(mktemp -d)
    cid_file="$cid_dir/cid"
    remove_ephemeral_cid() {
        local log_state=$1
        if [[ -s "$cid_file" ]]; then
            read -r cid <"$cid_file" || true
            if [[ -n "$cid" ]]; then
                if (( log_state )); then
                    status=$("${docker_bin[@]}" inspect --format '{{.State.Status}}|{{.State.Error}}' "$cid" 2>/dev/null || true)
                    if [[ -n "$status" && "$status" != "exited|" && "$status" != "removing|" ]]; then
                        echo "Removing leftover ephemeral container ${cid:0:12} (${status})" >&2
                    fi
                fi
                "${docker_bin[@]}" rm -fv "$cid" >/dev/null 2>&1 || true
            fi
        fi
    }
    cleanup_ephemeral() {
        local trap_rc=$?
        trap - EXIT
        trap '' INT TERM HUP
        remove_ephemeral_cid $(( trap_rc != 0 ))
        if [[ -n "$run_pid" ]]; then
            kill -TERM "$run_pid" 2>/dev/null || true
            wait "$run_pid" 2>/dev/null || true
            if [[ -z "$cid" ]]; then
                remove_ephemeral_cid 0
            fi
        fi
        rm -rf -- "$cid_dir"
        exit "$trap_rc"
    }
    trap cleanup_ephemeral EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    trap 'exit 129' HUP
    "${docker_bin[@]}" run --rm --cidfile "$cid_file" "$@" <&0 &
    run_pid=$!
    wait "$run_pid" || rc=$?
    run_pid=""
    exit "$rc"
)

rootless_fixture_cmd() {
    local fixture_dir="$1"
    shift
    fixture_container "type=bind,source=${fixture_dir},target=/fixture" "" "$@"
}

fixture_container() {
    local mount="$1" archive="$2"
    shift 2
    local archive_mount=()
    if [[ -n "$archive" ]]; then
        archive_mount=(--mount "type=bind,source=$archive,target=/snapshot.tar.gz,readonly")
    fi

    # Stay in the daemon's user namespace when images have chowned bind mounts
    # to subordinate UIDs. Mount only the fixture directory being operated on.
    docker_run_ephemeral --network none --user 0:0 \
        --security-opt no-new-privileges \
        --mount "$mount" "${archive_mount[@]}" \
        "${THIRDPARTY_FILESYSTEM_IMAGE:-alpine:3.20}" "$@"
}

archive_iceberg_data() {
    fixture_container "type=bind,source=$1,target=/fixture,readonly" "" \
        tar --numeric-owner -czf - -C /fixture input/pgdata input/minio_data output/spark-warehouse >"$2"
}

restore_iceberg_data() {
    fixture_container "type=bind,source=$1,target=/fixture" "$2" sh -ec '
        cd /fixture
        tar --numeric-owner -xzf /snapshot.tar.gz
        actual=$(stat -c "%u:%g:%a" input/pgdata)
        if [ "$actual" != "$1:700" ] || [ ! -f input/pgdata/PG_VERSION ] ||
            [ "$(cat input/pgdata/PG_VERSION)" != "$2" ]; then
            echo "Invalid restored pgdata: $actual, expected $1:700 and PG_VERSION=$2" >&2
            exit 1
        fi
        echo "Verified pgdata $actual PG_VERSION=$2"
        chmod 755 /fixture
    ' sh "$3" "$4"
}

# The restore child inherits the launcher's lock on the same open directory.
lock_iceberg_dir() {
    if [[ ! /proc/self/fd/9 -ef "$1" ]]; then
        exec 9<"$1"
    fi
    flock -n 9 || { echo "Iceberg fixture is busy: $1" >&2; return 1; }
}

reset_rootless_data_dir() {
    local data_dir="$1"

    mkdir -p "${data_dir}" || return 1
    rootless_fixture_cmd "${data_dir}" sh -ec '
            find /fixture -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +
            chown 0:0 /fixture
            chmod 755 /fixture
        '
}

chmod_fixture_dir() {
    local mode="$1"
    local fixture_dir="$2"
    rootless_fixture_cmd "${fixture_dir}" chmod -R "${mode}" /fixture
}
