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

##############################################################
# This script is used to generate generated source code
##############################################################

set -eo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"

export DORIS_HOME="${ROOT}"

# Java-only entry points use the same thirdparty targets without configuring BE.
if [[ -f "${DORIS_HOME}/env.sh" ]]; then
    if [[ "${1:-}" == --java || "${1:-}" == --fe ]]; then
        export DO_NOT_CHECK_JAVA_ENV=1
        . "${DORIS_HOME}/env.sh"
        export DO_NOT_CHECK_JAVA_ENV=
    else
        . "${DORIS_HOME}/env.sh"
    fi
fi
export DORIS_THIRDPARTY="${DORIS_THIRDPARTY:-${ROOT}/thirdparty}"
tp_build="${ROOT}/thirdparty/build"
components="zlib;protobuf;thrift_compiler"
targets=(doris_java_codegen)
if [[ "${1:-}" == --fe ]]; then
    components+=";arrow_adbc"
    targets+=(adbc_driver_jni)
    DORIS_TP_SOURCE_DIR="${DORIS_THIRDPARTY}/src" bash "${ROOT}/thirdparty/download-thirdparty.sh" --ensure-fe
else
    DORIS_TP_SOURCE_DIR="${DORIS_THIRDPARTY}/src" bash "${ROOT}/thirdparty/download-thirdparty.sh" --ensure-java
fi
mkdir -p "${tp_build}"
if command -v flock >/dev/null 2>&1; then
    exec 9>"${tp_build}/.lock"
    flock 9
fi
"${CMAKE_CMD:-cmake}" -S "${ROOT}/thirdparty" -B "${tp_build}" -G "${GENERATOR:-Ninja}" \
    -DTP_ONLY="${components}" -DCMAKE_BUILD_TYPE=Release -DUSE_LIBCPP=OFF -DUSE_AVX2=OFF
"${CMAKE_CMD:-cmake}" --build "${tp_build}" -j "${PARALLEL:-4}" --target "${targets[@]}"
if [[ "${1:-}" == --java || "${1:-}" == --fe ]]; then
    exit 0
fi

echo "Build generated code"
cd "${DORIS_HOME}/gensrc"

# Keep the existing noclean option for incremental standalone generation.
if [[ "$#" == 0 ]]; then
    echo "rm -rf ${DORIS_HOME}/gensrc/build"
    rm -rf "${DORIS_HOME}/gensrc/build"
fi

make -j "${PARALLEL:-4}"
rm -rf "${DORIS_HOME}/fe/fe-thrift/src/main/java/org/apache/doris/thrift" "${DORIS_HOME}/fe/fe-thrift/src/main/java/org/apache/parquet"
rm -rf "${DORIS_HOME}/fe/fe-common/src/main/java/org/apache/doris/thrift" "${DORIS_HOME}/fe/fe-common/src/main/java/org/apache/parquet"
rm -rf "${DORIS_HOME}/fe/fe-core/src/main/java/org/apache/doris/thrift" "${DORIS_HOME}/fe/fe-core/src/main/java/org/apache/parquet"

cd "${DORIS_HOME}/"
echo "Done"
exit 0
