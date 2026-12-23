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

docker_container_state_cmd() {
    local container_name="$1"
    docker_cli inspect --format '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "${container_name}"
}

docker_container_env_cmd() {
    local container_name="$1"
    docker_cli inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "${container_name}"
}

docker_container_ready() {
    local container_name="$1"
    local state=""

    state="$(docker_container_state_cmd "${container_name}" 2>/dev/null)" || return 1
    [[ "${state}" == "running|healthy" || "${state}" == "running|none" ]]
}

docker_containers_ready() {
    local container_name=""
    for container_name in "$@"; do
        docker_container_ready "${container_name}" || return 1
    done
}

docker_hive_stack_healthy() {
    local container_uid="$1"
    local hive_version="$2"
    local hadoop_version="${hive_version/hive/hadoop}"
    local service state
    case "${hive_version}" in
    hive2|hive3) ;;
    *)
        echo "Unsupported hive version: ${hive_version}" >&2
        return 1
        ;;
    esac

    # All five services define a health check. A running process alone is
    # insufficient to skip Compose readiness checks in fast mode.
    for service in "${hadoop_version}-namenode" "${hadoop_version}-datanode" \
        "${hive_version}-server" "${hive_version}-metastore" "${hive_version}-metastore-postgresql"; do
        state="$(docker_container_state_cmd "${container_uid}${service}" 2>/dev/null)" || return 1
        [[ "${state}" == "running|healthy" ]] || return 1
    done
}
