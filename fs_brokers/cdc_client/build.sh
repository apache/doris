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

set -eo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"

export DORIS_HOME="${ROOT}/../.."
. "${DORIS_HOME}/env.sh"

export CDC_CLIENT_HOME="${ROOT}"

if [[ ! -x "${DORIS_THIRDPARTY}/build_host/bin/protoc" || ! -x "${DORIS_THIRDPARTY}/build_host/bin/thrift" ]]; then
    DORIS_TP_SOURCE_DIR="${DORIS_THIRDPARTY}/src" bash "${DORIS_HOME}/thirdparty/download-thirdparty.sh" --ensure-host-tools
    bash "${DORIS_HOME}/thirdparty/build-host-tools.sh" >/dev/null
fi
DORIS_GEN_JAVA_ONLY=1 bash "${DORIS_HOME}/gensrc/script/gen_build_version.sh"
cd "${DORIS_HOME}/fe"
"${MVN_CMD}" -Pflatten install -pl fe-common -am -Dskip.doc=true -DskipTests -Dmaven.build.cache.enabled=false

echo "Install cdc client..."
cd "${CDC_CLIENT_HOME}"
"${MVN_CMD}" package -DskipTests

echo "Finished"
