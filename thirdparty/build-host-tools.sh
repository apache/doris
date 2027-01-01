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

# Idempotently configure and build the native, uninstrumented host code
# generators (protoc, thrift, grpc_cpp_plugin, ragel) from thirdparty/host-cmake.
# Prints the resulting bin directory on stdout.
#
# Usage: bash thirdparty/build-host-tools.sh [-j N] [<build dir>]

set -eo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TP_DIR="${DORIS_THIRDPARTY:-${SCRIPT_DIR}}"

JOBS=""
BUILD_DIR=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        -j)
            if [[ $# -lt 2 ]]; then
                echo "error: -j requires an argument" >&2
                exit 1
            fi
            JOBS="$2"
            shift 2
            ;;
        -j*)
            JOBS="${1#-j}"
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [-j N] [<build dir>]" >&2
            exit 0
            ;;
        -*)
            echo "error: unknown option: $1" >&2
            exit 1
            ;;
        *)
            if [[ -n "${BUILD_DIR}" ]]; then
                echo "error: unexpected extra argument: $1" >&2
                exit 1
            fi
            BUILD_DIR="$1"
            shift
            ;;
    esac
done

if [[ -z "${BUILD_DIR}" ]]; then
    BUILD_DIR="${TP_DIR}/build_host"
fi

if [[ -z "${JOBS}" ]]; then
    if [[ -n "${PARALLEL:-}" ]]; then
        JOBS="${PARALLEL}"
    elif command -v nproc >/dev/null 2>&1; then
        JOBS="$(nproc)"
    elif command -v sysctl >/dev/null 2>&1 && sysctl -n hw.ncpu >/dev/null 2>&1; then
        JOBS="$(sysctl -n hw.ncpu)"
    elif command -v getconf >/dev/null 2>&1 && getconf _NPROCESSORS_ONLN >/dev/null 2>&1; then
        JOBS="$(getconf _NPROCESSORS_ONLN)"
    else
        JOBS=4
    fi
fi

resolve_compiler() {
    local candidate="$1"
    local clang_fallback="$2"
    if [[ -n "${candidate}" ]]; then
        command -v "${candidate}"
        return
    fi
    if [[ -n "${DORIS_CLANG_HOME:-}" && -x "${DORIS_CLANG_HOME}/bin/${clang_fallback}" ]]; then
        printf '%s\n' "${DORIS_CLANG_HOME}/bin/${clang_fallback}"
        return
    fi
    if [[ "$(uname -s)" == "Darwin" ]]; then
        local brew_prefix
        for brew_prefix in /opt/homebrew /usr/local; do
            if [[ -x "${brew_prefix}/opt/llvm@22/bin/${clang_fallback}" ]]; then
                printf '%s\n' "${brew_prefix}/opt/llvm@22/bin/${clang_fallback}"
                return
            fi
        done
        if [[ -x "/usr/bin/${clang_fallback}" ]]; then
            printf '%s\n' "/usr/bin/${clang_fallback}"
            return
        fi
    fi
    command -v "${clang_fallback}"
}

CC_BIN="$(resolve_compiler "${CC:-}" clang)" || {
    echo "error: C compiler not found (set CC or put clang on PATH)" >&2
    exit 1
}
CXX_BIN="$(resolve_compiler "${CXX:-}" clang++)" || {
    echo "error: C++ compiler not found (set CXX or put clang++ on PATH)" >&2
    exit 1
}

CMAKE_BIN="${CMAKE_CMD:-cmake}"
if ! command -v "${CMAKE_BIN}" >/dev/null 2>&1; then
    echo "error: cmake not found (set CMAKE_CMD or put cmake on PATH)" >&2
    exit 1
fi
if [[ -n "${NINJA_CMD:-}" ]]; then
    NINJA_BIN="${NINJA_CMD}"
elif command -v ninja >/dev/null 2>&1; then
    NINJA_BIN="ninja"
elif command -v ninja-build >/dev/null 2>&1; then
    NINJA_BIN="ninja-build"
else
    echo "error: ninja not found (set NINJA_CMD or put ninja on PATH)" >&2
    exit 1
fi

mkdir -p "${BUILD_DIR}"
BUILD_DIR="$(cd "${BUILD_DIR}" && pwd)"
TP_DIR="$(cd "${TP_DIR}" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# Several builds of one checkout (build.sh, run-be-ut.sh, run-fe-ut.sh) can start at the same time.
# The first one builds the tools and the others wait. macOS has no flock.
if command -v flock >/dev/null 2>&1; then
    exec 9>"${BUILD_DIR}/.build_host_tools.lock"
    flock 9
fi

if command -v ccache >/dev/null 2>&1 && [[ "${CCACHE_DISABLE:-0}" != "1" ]]; then
    _host_ccache_dir="${CCACHE_DIR:-${XDG_CACHE_HOME:-${HOME:-/root}/.cache}/ccache}"
    if ! (mkdir -p "${_host_ccache_dir}/tmp" 2>/dev/null && [[ -w "${_host_ccache_dir}/tmp" ]]); then
        _host_ccache_fallback="${TMPDIR:-/tmp}/doris-ccache-$(id -u 2>/dev/null || echo 0)"
        if mkdir -p "${_host_ccache_fallback}/tmp" 2>/dev/null && [[ -w "${_host_ccache_fallback}/tmp" ]]; then
            export CCACHE_DIR="${_host_ccache_fallback}"
            _host_ccache_dir="${_host_ccache_fallback}"
        else
            export CCACHE_DISABLE=1
            _host_ccache_dir=""
        fi
        unset _host_ccache_fallback
    fi
    if [[ -n "${_host_ccache_dir}" ]]; then
        export CCACHE_COMPILERCHECK="${CCACHE_COMPILERCHECK:-content}"
        export CCACHE_BASEDIR="${CCACHE_BASEDIR:-${REPO_ROOT}}"
        if [[ -z "${CCACHE_HASHDIR:-}" ]]; then
            export CCACHE_NOHASHDIR="${CCACHE_NOHASHDIR:-1}"
        fi
        export CCACHE_COMPRESS="${CCACHE_COMPRESS:-1}"
        export CCACHE_SLOPPINESS="${CCACHE_SLOPPINESS:-pch_defines,time_macros,include_file_ctime,include_file_mtime}"
        export CCACHE_IGNOREOPTIONS="${CCACHE_IGNOREOPTIONS:--ffile-prefix-map=* -fmacro-prefix-map=* -fdebug-prefix-map=* -fprofile-prefix-map=* -fsanitize-ignorelist=*}"
    fi
    unset _host_ccache_dir
fi

HAS_RAGEL=0
if compgen -G "${TP_DIR}/src/ragel-*" >/dev/null 2>&1; then
    HAS_RAGEL=1
fi
STAMP_CONTENT="SRC=${SCRIPT_DIR}/host-cmake;TP_DIR=${TP_DIR};CC=${CC_BIN};CXX=${CXX_BIN};HAS_RAGEL=${HAS_RAGEL};JAVA_HOME=${JAVA_HOME:-}"
STAMP_FILE="${BUILD_DIR}/.host_tools_stamp"

if [[ ! -f "${BUILD_DIR}/build.ninja" || ! -f "${STAMP_FILE}" || "$(cat "${STAMP_FILE}")" != "${STAMP_CONTENT}" ]]; then
    if [[ -f "${BUILD_DIR}/CMakeCache.txt" ]]; then
        rm -rf "${BUILD_DIR}/CMakeCache.txt" "${BUILD_DIR}/CMakeFiles"
    fi
    "${CMAKE_BIN}" -S "${SCRIPT_DIR}/host-cmake" -B "${BUILD_DIR}" -G Ninja \
        -DTP_DIR="${TP_DIR}" \
        -DCMAKE_C_COMPILER="${CC_BIN}" \
        -DCMAKE_CXX_COMPILER="${CXX_BIN}" \
        -DCMAKE_MAKE_PROGRAM="$(command -v "${NINJA_BIN}")" \
        -Wno-dev >&2
    printf '%s\n' "${STAMP_CONTENT}" > "${STAMP_FILE}"
fi

# Skip invoking ninja altogether when its dry-run reports everything up to date,
# keeping repeated calls silent and sub-50ms.
if [[ "$("${NINJA_BIN}" -C "${BUILD_DIR}" -n 2>/dev/null || true)" != *"ninja: no work to do."* ]]; then
    "${NINJA_BIN}" -C "${BUILD_DIR}" -j "${JOBS}" >&2
fi

BIN_DIR="${BUILD_DIR}/bin"
for tool in protoc thrift grpc_cpp_plugin; do
    if [[ ! -x "${BIN_DIR}/${tool}" ]]; then
        echo "error: expected host tool ${BIN_DIR}/${tool} was not produced" >&2
        exit 1
    fi
done

printf '%s\n' "${BIN_DIR}"
