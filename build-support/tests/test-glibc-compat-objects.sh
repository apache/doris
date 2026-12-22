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
#
# Self-test for common/cpp/CMakeLists.txt: with the in-tree libc++, doris_be and
# doris_cloud each need exactly one __cxa_thread_atexit_impl of their own, or
# they require GLIBC_2.18 and do not start on CentOS 7 (glibc 2.17). BE's
# glibc-compatibility objects define it for BE only, also when BE and Cloud are
# configured in one graph.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

mkdir -p "${TMP_DIR}/project"
touch "${TMP_DIR}/project/empty.c"
cat >"${TMP_DIR}/project/CMakeLists.txt" <<'CMAKEEOF'
cmake_minimum_required(VERSION 3.20)
project(glibc_compat_objects C CXX)

set(OS_LINUX 1)
set(BUILD_DIR "${CMAKE_BINARY_DIR}")

if (BE_GLIBC_COMPATIBILITY)
    add_library(glibc-compatibility-explicit OBJECT empty.c)
endif()

function(check_compat_object binary library expected)
    set(DORIS_COMMON_CPP_TARGET "${library}")
    add_subdirectory("${REPO_ROOT}/common/cpp" "${CMAKE_BINARY_DIR}/${library}")
    get_target_property(_sources "${library}" INTERFACE_SOURCES)
    if ("${_sources}" MATCHES "TARGET_OBJECTS:${library}_tsan_compat")
        set(_actual ON)
    else()
        set(_actual OFF)
    endif()
    if (NOT "${_actual}" STREQUAL "${expected}")
        message(FATAL_ERROR "FAIL [${CASE}]: ${binary} gets the compat object: "
            "expected ${expected}, got ${_actual}")
    endif()
endfunction()

# The order of the root CMakeLists.txt.
if (NOT "${EXPECT_BE}" STREQUAL "")
    check_compat_object(doris_be CommonCPP "${EXPECT_BE}")
endif()
if (NOT "${EXPECT_CLOUD}" STREQUAL "")
    check_compat_object(doris_cloud CloudCommonCPP "${EXPECT_CLOUD}")
endif()
CMAKEEOF

check_case() {
    local name="$1" in_tree_libcxx="$2" be_glibc_compatibility="$3" expect_be="$4" expect_cloud="$5"
    if ! cmake -S "${TMP_DIR}/project" -B "${TMP_DIR}/${name}" -DREPO_ROOT="${REPO_ROOT}" \
        -DCASE="${name}" -DDORIS_IN_TREE_LIBCXX="${in_tree_libcxx}" \
        -DBE_GLIBC_COMPATIBILITY="${be_glibc_compatibility}" \
        -DEXPECT_BE="${expect_be}" -DEXPECT_CLOUD="${expect_cloud}" \
        >"${TMP_DIR}/${name}.log" 2>&1; then
        cat "${TMP_DIR}/${name}.log"
        exit 1
    fi
}

#          name             libc++ BE glibc-compatibility  doris_be doris_cloud
check_case be_and_cloud     ON     ON                      OFF      ON
check_case be_only          ON     ON                      OFF      ""
check_case cloud_only       ON     OFF                     ""       ON
check_case tsan_be_cloud    ON     OFF                     ON       ON
check_case libstdcxx        OFF    ON                      OFF      OFF
echo "PASS: doris_be and doris_cloud each link one __cxa_thread_atexit_impl"
