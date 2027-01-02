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
# Self-tests for G06 (path-independent reproducible builds + cross-worktree
# ccache hit invariants) and G07 (unified fast linker + Linux Split-DWARF):
#   1. cmake/reproducible_build.cmake path-remap rules across in-tree build
#      dirs, out-of-tree build dirs, symlinked thirdparty/src, external
#      DORIS_THIRDPARTY, SOURCE_DATE_EPOCH, and CCACHE_DISABLE=1.
#   2. cmake/linker_and_debug.cmake Split-DWARF defaults and overrides across
#      Linux/Darwin x build modes x line-tables x STRIP_DEBUG_INFO.
#   3. gensrc/script/gen_build_version.sh deterministic version.h and
#      cloud_version.h generation under SOURCE_DATE_EPOCH.
#   4. Live cross-worktree (wt_a -> wt_b) ccache hit & sanitizer-ignorelist
#      content invalidation check when ccache + clang++ are installed.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

# --- 1 & 2. CMake module matrix tests ----------------------------------------
mkdir -p "${TMP_DIR}/fake_repo/thirdparty" "${TMP_DIR}/shared_tp/src" \
    "${TMP_DIR}/fake_repo/build_in" "${TMP_DIR}/build_out" "${TMP_DIR}/ext_tp"
ln -s "${TMP_DIR}/shared_tp/src" "${TMP_DIR}/fake_repo/thirdparty/src"

cat >"${TMP_DIR}/check_g06_g07.cmake" <<'CMAKEEOF'
cmake_minimum_required(VERSION 3.20)

function(assert_eq actual expected label)
    if (NOT "${actual}" STREQUAL "${expected}")
        message(FATAL_ERROR "FAIL [${label}]: expected '${expected}', got '${actual}'")
    endif()
endfunction()

function(assert_contains haystack needle label)
    string(FIND "${haystack}" "${needle}" _pos)
    if (_pos EQUAL -1)
        message(FATAL_ERROR "FAIL [${label}]: expected '${haystack}' to contain '${needle}'")
    endif()
endfunction()

function(assert_not_contains haystack needle label)
    string(FIND "${haystack}" "${needle}" _pos)
    if (NOT _pos EQUAL -1)
        message(FATAL_ERROR "FAIL [${label}]: expected '${haystack}' NOT to contain '${needle}'")
    endif()
endfunction()

# Case A: G06 in-tree build dir + symlinked thirdparty/src + CCACHE_DISABLE=1
unset(DORIS_REPRODUCIBLE_BUILD_INCLUDED)
unset(DORIS_REPRODUCIBLE_BUILD CACHE)
unset(CMAKE_C_COMPILER_LAUNCHER)
unset(CMAKE_CXX_COMPILER_LAUNCHER)
set(ENV{CCACHE_DISABLE} "1")
unset(ENV{SOURCE_DATE_EPOCH})
unset(ENV{DORIS_REPRODUCIBLE_BUILD})
unset(ENV{DORIS_THIRDPARTY})
set(DORIS_REPO_DIR "${TMP_DIR}/fake_repo")
set(CMAKE_BINARY_DIR "${TMP_DIR}/fake_repo/build_in")
include("${REPO_ROOT}/cmake/reproducible_build.cmake")

assert_eq("${CMAKE_CXX_COMPILER_LAUNCHER}" "" "g06:ccache_disable_respected")
assert_eq("${DORIS_REPRODUCIBLE_BUILD}" "OFF" "g06:repro_default_off")
get_filename_component(_shared_tp_real "${TMP_DIR}/shared_tp/src" REALPATH)
assert_contains("${DORIS_PATH_REMAP_FLAGS_STR}" "=.." "g06:in_tree_repo_parent_remap")
assert_contains("${DORIS_PATH_REMAP_FLAGS_STR}" "=." "g06:in_tree_binary_dir_remap")
assert_contains("${DORIS_PATH_REMAP_FLAGS_STR}" "-fdebug-prefix-map=${_shared_tp_real}=../thirdparty/src" "g06:symlink_tp_src_remap")
assert_not_contains("${DORIS_PATH_REMAP_FLAGS_STR}" "-ffile-prefix-map=" "g06:default_preserves_llvm_cov_paths")
assert_not_contains("${DORIS_PATH_REMAP_FLAGS_STR}" "=build" "g06:in_tree_build_keeps_relative_geometry")

# Case B: G06 out-of-tree build dir + external DORIS_THIRDPARTY + SOURCE_DATE_EPOCH
unset(DORIS_REPRODUCIBLE_BUILD_INCLUDED)
unset(DORIS_REPRODUCIBLE_BUILD CACHE)
set(ENV{SOURCE_DATE_EPOCH} "1700000000")
set(ENV{DORIS_THIRDPARTY} "${TMP_DIR}/ext_tp")
set(CMAKE_BINARY_DIR "${TMP_DIR}/build_out")
include("${REPO_ROOT}/cmake/reproducible_build.cmake")

assert_eq("${DORIS_REPRODUCIBLE_BUILD}" "ON" "g06:source_date_epoch_enables_repro")
assert_contains("${DORIS_PATH_REMAP_FLAGS_STR}" "=build" "g06:out_of_tree_build_remap")
assert_contains("${DORIS_PATH_REMAP_FLAGS_STR}" "=thirdparty" "g06:external_doris_thirdparty_remap")
unset(ENV{SOURCE_DATE_EPOCH})
unset(ENV{DORIS_THIRDPARTY})

# Case B2: doris_relativize_staged_symlinks keeps symlinks relative inside
# boundary_dir and materializes symlinks escaping subproject boundary_dir.
set(DORIS_REPO_DIR "${TMP_DIR}/fake_repo")
file(MAKE_DIRECTORY
    "${TMP_DIR}/fake_repo/thirdparty/src/sample_pkg/include"
    "${TMP_DIR}/fake_repo/build_top/thirdparty/installed/include"
    "${TMP_DIR}/fake_repo/cloud/ut_build/thirdparty/installed/include")
file(WRITE "${TMP_DIR}/fake_repo/thirdparty/src/sample_pkg/include/sample.h" "#pragma once\n")
file(CREATE_LINK
    "${TMP_DIR}/fake_repo/thirdparty/src/sample_pkg/include"
    "${TMP_DIR}/fake_repo/build_top/thirdparty/installed/include/sample"
    SYMBOLIC)
file(CREATE_LINK
    "${TMP_DIR}/fake_repo/thirdparty/src/sample_pkg/include"
    "${TMP_DIR}/fake_repo/cloud/ut_build/thirdparty/installed/include/sample"
    SYMBOLIC)

doris_relativize_staged_symlinks("${TMP_DIR}/fake_repo/build_top/thirdparty/installed")
if (NOT IS_SYMLINK "${TMP_DIR}/fake_repo/build_top/thirdparty/installed/include/sample")
    message(FATAL_ERROR "FAIL [g06:top_symlink_preserved]: expected relative symlink")
endif()
file(READ_SYMLINK "${TMP_DIR}/fake_repo/build_top/thirdparty/installed/include/sample" _top_link)
if (IS_ABSOLUTE "${_top_link}")
    message(FATAL_ERROR "FAIL [g06:top_symlink_relative]: expected relative link, got '${_top_link}'")
endif()

doris_relativize_staged_symlinks(
    "${TMP_DIR}/fake_repo/cloud/ut_build/thirdparty/installed"
    "${TMP_DIR}/fake_repo/cloud")
if (IS_SYMLINK "${TMP_DIR}/fake_repo/cloud/ut_build/thirdparty/installed/include/sample")
    message(FATAL_ERROR "FAIL [g06:cloud_boundary_materialized]: symlink escaping cloud/ was not materialized")
endif()
if (NOT EXISTS "${TMP_DIR}/fake_repo/cloud/ut_build/thirdparty/installed/include/sample/sample.h")
    message(FATAL_ERROR "FAIL [g06:cloud_boundary_content]: materialized header missing")
endif()

# Case C: G07 Split-DWARF defaults across OS x mode x line-tables x strip
function(check_split_dwarf os mode dev_dbg strip_dbg explicit_opt expect_split expect_gdb_idx)
    unset(DORIS_LINKER_AND_DEBUG_INCLUDED)
    unset(ENABLE_SPLIT_DWARF)
    unset(ENABLE_SPLIT_DWARF CACHE)
    unset(OS_LINUX)
    unset(OS_MACOSX)
    set(COMPILER_CLANG 1)
    set(CMAKE_CXX_COMPILER_VERSION "20.1.7")
    set(CMAKE_SYSTEM_PROCESSOR "x86_64")
    set(ARCH_AMD64 1)
    set(DORIS_REPO_DIR "${REPO_ROOT}")
    set(CMAKE_BUILD_TYPE "${mode}")
    set(DORIS_DEV_DEBUG_INFO "${dev_dbg}")
    set(STRIP_DEBUG_INFO "${strip_dbg}")
    set(DORIS_BUILD_MODE_LOGGED ON)
    # Preconfigure -fuse-ld=lld so no external compiler invocation is required
    set(CMAKE_EXE_LINKER_FLAGS "-fuse-ld=lld")
    set(CMAKE_SHARED_LINKER_FLAGS "-fuse-ld=lld")
    set(CMAKE_MODULE_LINKER_FLAGS "-fuse-ld=lld")

    if ("${os}" STREQUAL "Linux")
        set(OS_LINUX 1)
    else()
        set(OS_MACOSX 1)
        set(CMAKE_SYSTEM_PROCESSOR "arm64")
        unset(ARCH_AMD64)
        set(ARCH_AARCH64 1)
        set(ARCH_ARM 1)
    endif()

    if (NOT "${explicit_opt}" STREQUAL "AUTO")
        set(ENABLE_SPLIT_DWARF "${explicit_opt}")
    endif()

    include("${REPO_ROOT}/cmake/build_mode.cmake")
    include("${REPO_ROOT}/cmake/linker_and_debug.cmake")

    set(_tag "${os}-${mode}-dbg:${dev_dbg}-strip:${strip_dbg}-opt:${explicit_opt}")
    assert_eq("${CUSTUM_LINKER_COMMAND}" "lld" "${_tag}:linker")
    assert_eq("${ENABLE_SPLIT_DWARF}" "${expect_split}" "${_tag}:ENABLE_SPLIT_DWARF")
    if ("${expect_split}" STREQUAL "ON")
        assert_contains("${DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR}" "-gsplit-dwarf" "${_tag}:gsplit_dwarf_flag")
    else()
        assert_eq("${DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR}" "" "${_tag}:no_split_flags")
    endif()
    if ("${expect_gdb_idx}" STREQUAL "ON")
        assert_contains("${DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR}" "-ggnu-pubnames" "${_tag}:gnu_pubnames")
        assert_contains("${CMAKE_EXE_LINKER_FLAGS}" "-Wl,--gdb-index" "${_tag}:gdb_index")
    else()
        assert_not_contains("${CMAKE_EXE_LINKER_FLAGS}" "--gdb-index" "${_tag}:no_gdb_index")
    endif()
endfunction()

check_split_dwarf(Linux RELEASE "" OFF AUTO OFF OFF)
check_split_dwarf(Linux RELEASE "" OFF ON ON ON)
foreach (_m IN ITEMS DEBUG ASAN ASAN_UT LSAN UBSAN TSAN MSAN)
    check_split_dwarf(Linux "${_m}" "" OFF AUTO OFF OFF)
    check_split_dwarf(Linux "${_m}" "full" OFF AUTO OFF OFF)
    check_split_dwarf(Linux "${_m}" "line-tables" OFF AUTO OFF OFF)
    check_split_dwarf(Linux "${_m}" "" ON AUTO OFF OFF)
    check_split_dwarf(Linux "${_m}" "" OFF ON ON ON)
    check_split_dwarf(Linux "${_m}" "" OFF OFF OFF OFF)
endforeach()
foreach (_m IN ITEMS RELEASE DEBUG ASAN TSAN)
    check_split_dwarf(Darwin "${_m}" "" OFF AUTO OFF OFF)
    check_split_dwarf(Darwin "${_m}" "" OFF ON OFF OFF)
endforeach()
CMAKEEOF

cmake -DREPO_ROOT="${REPO_ROOT}" -DTMP_DIR="${TMP_DIR}" -P "${TMP_DIR}/check_g06_g07.cmake"

# --- 3. Deterministic gen_build_version.sh under SOURCE_DATE_EPOCH -----------
mkdir -p "${TMP_DIR}/ver1" "${TMP_DIR}/ver2"
DORIS_HOME="${REPO_ROOT}" DORIS_GEN_CPP_DIR="${TMP_DIR}/ver1" DORIS_GEN_CPP_ONLY=1 \
    DORIS_FORCE_GEN_VERSION=1 SOURCE_DATE_EPOCH=1700000000 \
    bash "${REPO_ROOT}/gensrc/script/gen_build_version.sh" >/dev/null
DORIS_HOME="${REPO_ROOT}" DORIS_GEN_CPP_DIR="${TMP_DIR}/ver2" DORIS_GEN_CPP_ONLY=1 \
    DORIS_FORCE_GEN_VERSION=1 SOURCE_DATE_EPOCH=1700000000 \
    bash "${REPO_ROOT}/gensrc/script/gen_build_version.sh" >/dev/null

cmp -s "${TMP_DIR}/ver1/version.h" "${TMP_DIR}/ver2/version.h" || {
    echo "FAIL: version.h is not deterministic under SOURCE_DATE_EPOCH" >&2
    exit 1
}
cmp -s "${TMP_DIR}/ver1/cloud_version.h" "${TMP_DIR}/ver2/cloud_version.h" || {
    echo "FAIL: cloud_version.h is not deterministic under SOURCE_DATE_EPOCH" >&2
    exit 1
}
grep -q '2023-11-14 22:13:20 +0000' "${TMP_DIR}/ver1/cloud_version.h" || {
    echo "FAIL: cloud_version.h did not format SOURCE_DATE_EPOCH=1700000000 in UTC" >&2
    cat "${TMP_DIR}/ver1/cloud_version.h" >&2
    exit 1
}
grep -q 'reproducible@reproducible' "${TMP_DIR}/ver1/cloud_version.h" || {
    echo "FAIL: cloud_version.h leaked host user/hostname under SOURCE_DATE_EPOCH" >&2
    exit 1
}

# --- 4. Live cross-worktree ccache hit & ignorelist content invalidation -----
CLANGXX_BIN=""
if [[ -n "${DORIS_CLANG_HOME:-}" && -x "${DORIS_CLANG_HOME}/bin/clang++" ]]; then
    CLANGXX_BIN="${DORIS_CLANG_HOME}/bin/clang++"
elif command -v clang++ >/dev/null 2>&1; then
    CLANGXX_BIN="$(command -v clang++)"
fi

if command -v ccache >/dev/null 2>&1 && [[ -n "${CLANGXX_BIN}" ]]; then
    CCACHE_TEST_DIR="${TMP_DIR}/ccache_store"
    mkdir -p "${CCACHE_TEST_DIR}" "${TMP_DIR}/wt_a/conf" "${TMP_DIR}/wt_a/build" \
        "${TMP_DIR}/wt_b/conf" "${TMP_DIR}/wt_b/build"

    SPLIT_FLAGS=()
    if [[ "$(uname -s)" == "Linux" ]]; then
        SPLIT_FLAGS=(-gsplit-dwarf -ggnu-pubnames)
    fi

    for wt in wt_a wt_b; do
        printf 'fun:*ignored_fn*\n' >"${TMP_DIR}/${wt}/conf/ubsan_ignorelist.txt"
        cat >"${TMP_DIR}/${wt}/sample.cpp" <<'CPP'
const char* sample_file() { return __FILE__; }
int sample_add(int a, int b) { return a + b; }
CPP
    done

    compile_in_wt() {
        local wt="$1"
        local repo="${TMP_DIR}/${wt}"
        (
            cd "${repo}/build"
            unset CCACHE_DISABLE
            export CCACHE_DIR="${CCACHE_TEST_DIR}"
            export CCACHE_COMPILERCHECK=content
            export CCACHE_BASEDIR="${repo}"
            export CCACHE_NOHASHDIR=1
            export CCACHE_SLOPPINESS="pch_defines,time_macros,include_file_ctime,include_file_mtime"
            export CCACHE_IGNOREOPTIONS='-ffile-prefix-map=* -fmacro-prefix-map=* -fdebug-prefix-map=* -fprofile-prefix-map=* -fsanitize-ignorelist=*'
            export CCACHE_EXTRAFILES="${repo}/conf/ubsan_ignorelist.txt"
            ccache "${CLANGXX_BIN}" -g -O1 ${SPLIT_FLAGS[@]+"${SPLIT_FLAGS[@]}"} \
                "-fsanitize-ignorelist=${repo}/conf/ubsan_ignorelist.txt" \
                "-ffile-prefix-map=${repo}=." \
                -c "${repo}/sample.cpp" -o sample.cpp.o
        )
    }

    CCACHE_DIR="${CCACHE_TEST_DIR}" ccache -z >/dev/null
    compile_in_wt wt_a
    # Bump mtime in wt_b to simulate a freshly checked-out git worktree.
    touch "${TMP_DIR}/wt_b/sample.cpp" "${TMP_DIR}/wt_b/conf/ubsan_ignorelist.txt"
    LOG_HIT="${TMP_DIR}/wt_b_hit.log"
    CCACHE_LOGFILE="${LOG_HIT}" compile_in_wt wt_b
    grep -q "Succeeded getting cached result" "${LOG_HIT}" || {
        echo "FAIL: expected cross-worktree ccache hit in wt_b, ccache log:" >&2
        cat "${LOG_HIT}" >&2
        exit 1
    }
    if [[ "$(uname -s)" == "Linux" && ! -f "${TMP_DIR}/wt_b/build/sample.cpp.dwo" ]]; then
        echo "FAIL: expected ccache to restore split-dwarf sample.cpp.dwo in wt_b" >&2
        exit 1
    fi

    # Mutate ignorelist content in wt_b and verify CCACHE_EXTRAFILES invalidates cache.
    printf 'fun:*another_fn*\n' >>"${TMP_DIR}/wt_b/conf/ubsan_ignorelist.txt"
    LOG_MISS="${TMP_DIR}/wt_b_miss.log"
    CCACHE_LOGFILE="${LOG_MISS}" compile_in_wt wt_b
    if grep -q "Succeeded getting cached result" "${LOG_MISS}"; then
        echo "FAIL: expected ccache invalidation after mutating sanitizer ignorelist content" >&2
        cat "${LOG_MISS}" >&2
        exit 1
    fi
fi

echo "PASS: G06 reproducible/ccache and G07 unified lld + Split-DWARF checks passed"
