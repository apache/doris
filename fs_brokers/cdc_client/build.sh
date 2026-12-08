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

bash "${DORIS_HOME}"/generated-source.sh noclean
cd "${DORIS_HOME}/fe"
"${MVN_CMD}" -Pflatten install -pl fe-common -am -Dskip.doc=true -DskipTests -Dmaven.build.cache.enabled=false

echo "Install cdc client..."
cd "${CDC_CLIENT_HOME}"
"${MVN_CMD}" package -DskipTests

. "${DORIS_HOME}/build-support/python3.sh"
doris_python3 "${DORIS_HOME}/tools/check-zstd-jni.py" --version 1.6.0-1 "${CDC_CLIENT_HOME}/target"

echo "Finished"
