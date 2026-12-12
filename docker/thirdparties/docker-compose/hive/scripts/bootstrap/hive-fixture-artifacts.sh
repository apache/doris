#!/bin/bash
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

hive_fixture_base_url() {
    if [[ -n "${s3BucketName:-}" && -n "${s3Endpoint:-}" ]]; then
        printf 'https://%s.%s' "${s3BucketName}" "${s3Endpoint}"
    fi
}

# A CI runner can prefetch private artifacts into this layout with its storage credentials.
fetch_hive_fixture() {
    local prefix="$1"
    local object_key="$2"
    local destination="$3"
    local local_artifact="${HIVE_FIXTURE_ARTIFACT_DIR:-}/${object_key}"
    if [[ -n "${HIVE_FIXTURE_ARTIFACT_DIR:-}" && -f "${local_artifact}" ]]; then
        cp "${local_artifact}" "${destination}"
    else
        if [[ -z "${prefix}" ]]; then
            echo "Set ossBucket and ossEndpoint before downloading Hive fixture ${object_key} (or stage it in HIVE_FIXTURE_ARTIFACT_DIR)" >&2
            return 1
        fi
        curl -fsSL --retry 3 --connect-timeout 15 -o "${destination}" "${prefix}/${object_key}"
    fi
}

install_hive_aux_jar() (
    local fixture_url="$1"
    local jar="$2"
    local target="$3"
    local staged
    staged="$(mktemp "${target}.XXXXXX")" || return
    trap 'rm -f "${staged}"' EXIT
    fetch_hive_fixture "${fixture_url}" "regression/docker/hive3/${jar}" "${staged}" || return
    unzip -tq "${staged}" >/dev/null || {
        echo "Invalid Hive auxiliary JAR: ${jar}" >&2
        return 1
    }
    chmod 0644 "${staged}" || return
    mv -f "${staged}" "${target}"
)
