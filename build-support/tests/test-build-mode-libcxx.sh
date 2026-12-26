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
# Self-tests for unified LLVM libc++ mode resolution across platforms and build
# types (cmake/build_mode.cmake):
#   1. Clang builds on Linux enable USE_LIBCPP=ON and DORIS_IN_TREE_LIBCXX=ON
#      across all supported build modes; macOS Clang builds enable USE_LIBCPP=ON
#      with SDK libc++ (DORIS_IN_TREE_LIBCXX=OFF) so Apple frameworks share one
#      process-wide std::__1 runtime.
#   2. DORIS_IN_TREE_OPENMP and DORIS_SANITIZER_DYNAMIC_GLIBC are enabled
#      strictly for Linux MSAN/TSAN, keeping GLIBC_COMPATIBILITY=ON intact for
#      Linux RELEASE/DEBUG/ASAN/ASAN_UT/LSAN/UBSAN.
#   3. GCC fallback (COMPILER_GCC=1, USE_LIBCPP=OFF) keeps DORIS_IN_TREE_LIBCXX=OFF.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

cat >"${TMP_DIR}/check_modes.cmake" <<'CMAKEEOF'
cmake_minimum_required(VERSION 3.20)

function(assert_eq actual expected label)
    if (NOT "${actual}" STREQUAL "${expected}")
        message(FATAL_ERROR "FAIL [${label}]: expected '${expected}', got '${actual}'")
    endif()
endfunction()

function(check_case os compiler mode expect_in_tree expect_omp expect_dyn_glibc expect_glibc_compat)
    set(DORIS_REPO_DIR "${REPO_ROOT}")
    set(CMAKE_BUILD_TYPE "${mode}")
    unset(OS_LINUX)
    unset(OS_MACOSX)
    unset(COMPILER_CLANG)
    unset(COMPILER_GCC)
    set(CMAKE_SYSTEM_PROCESSOR "x86_64")
    set(ARCH_AMD64 1)

    if ("${os}" STREQUAL "Linux")
        set(OS_LINUX 1)
        set(GLIBC_COMPATIBILITY ON)
    else()
        set(OS_MACOSX 1)
        set(GLIBC_COMPATIBILITY OFF)
        set(CMAKE_SYSTEM_PROCESSOR "arm64")
        unset(ARCH_AMD64)
        set(ARCH_AARCH64 1)
        set(ARCH_ARM 1)
    endif()

    if ("${compiler}" STREQUAL "Clang")
        set(COMPILER_CLANG 1)
        set(USE_LIBCPP ON)
    else()
        set(COMPILER_GCC 1)
        set(USE_LIBCPP OFF)
    endif()
    set(USE_IN_TREE_LIBCXX ON)
    set(USE_JEMALLOC ON)
    set(USE_UNWIND ON)
    set(BUILD_RUST_READERS ON)
    set(DORIS_BUILD_MODE_LOGGED ON)

    include("${REPO_ROOT}/cmake/build_mode.cmake")

    set(_tag "${os}-${compiler}-${mode}")
    assert_eq("${DORIS_IN_TREE_LIBCXX}" "${expect_in_tree}" "${_tag}:DORIS_IN_TREE_LIBCXX")
    assert_eq("${DORIS_IN_TREE_OPENMP}" "${expect_omp}" "${_tag}:DORIS_IN_TREE_OPENMP")
    assert_eq("${DORIS_SANITIZER_DYNAMIC_GLIBC}" "${expect_dyn_glibc}" "${_tag}:DORIS_SANITIZER_DYNAMIC_GLIBC")
    assert_eq("${GLIBC_COMPATIBILITY}" "${expect_glibc_compat}" "${_tag}:GLIBC_COMPATIBILITY")
    if ("${compiler}" STREQUAL "Clang")
        assert_eq("${USE_LIBCPP}" "ON" "${_tag}:USE_LIBCPP")
    endif()
    foreach (_san_macro IN ITEMS -DADDRESS_SANITIZER -DLEAK_SANITIZER -DTHREAD_SANITIZER -DMEMORY_SANITIZER)
        if ("${DORIS_MODE_DEFINES}" MATCHES "${_san_macro}" AND NOT "${TP_MODE_SANITIZE_FLAGS}" MATCHES "${_san_macro}")
            message(FATAL_ERROR "FAIL [${_tag}]: DORIS_MODE_DEFINES has ${_san_macro} but TP_MODE_SANITIZE_FLAGS='${TP_MODE_SANITIZE_FLAGS}' omits it (ODR mismatch)")
        endif()
    endforeach()
endfunction()

foreach (_mode IN ITEMS RELEASE DEBUG ASAN ASAN_UT LSAN UBSAN)
    check_case(Linux Clang "${_mode}" ON OFF OFF ON)
    check_case(Darwin Clang "${_mode}" OFF OFF OFF OFF)
    check_case(Linux GCC "${_mode}" OFF OFF OFF ON)
endforeach()

check_case(Linux Clang TSAN ON ON ON OFF)
check_case(Linux Clang MSAN ON ON ON OFF)
check_case(Darwin Clang TSAN OFF OFF OFF OFF)

# Verify explicit USE_IN_TREE_LIBCXX=OFF opt-out for non-MSAN/TSAN modes
set(DORIS_REPO_DIR "${REPO_ROOT}")
set(CMAKE_BUILD_TYPE "RELEASE")
set(OS_LINUX 1)
unset(OS_MACOSX)
set(COMPILER_CLANG 1)
set(USE_LIBCPP OFF)
set(USE_IN_TREE_LIBCXX OFF)
include("${REPO_ROOT}/cmake/build_mode.cmake")
assert_eq("${DORIS_IN_TREE_LIBCXX}" "OFF" "opt-out:DORIS_IN_TREE_LIBCXX")
assert_eq("${USE_LIBCPP}" "OFF" "opt-out:USE_LIBCPP")
CMAKEEOF

cmake -DREPO_ROOT="${REPO_ROOT}" -P "${TMP_DIR}/check_modes.cmake"
echo "PASS: unified in-tree libc++ build_mode.cmake matrix verified across Linux/Darwin and all build modes"
