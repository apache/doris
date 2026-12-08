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

paimon_hms_providers() {
    local raw="${PAIMON_HMS_PROVIDERS-hdfs,kerberos,s3,oss,obs,cos,gcs}"
    local providers=()
    local provider
    local seen=","

    raw="${raw//[[:space:]]/}"
    if [[ -z "${raw}" || "${raw}" == ,* || "${raw}" == *, || "${raw}" == *,,* ]]; then
        echo 'PAIMON_HMS_PROVIDERS requires a non-empty comma-separated list' >&2
        return 1
    fi
    IFS=',' read -r -a providers <<<"${raw}"
    for provider in "${providers[@]}"; do
        case "${provider}" in
            hdfs|kerberos|s3|oss|obs|cos|gcs) ;;
            *) echo "Unknown Paimon HMS provider: ${provider}" >&2; return 1 ;;
        esac
        if [[ "${seen}" == *",${provider},"* ]]; then
            echo "Duplicate Paimon HMS provider: ${provider}" >&2
            return 1
        fi
        seen+="${provider},"
    done
    printf '%s\n' "${providers[@]}"
}
