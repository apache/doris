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

#####################################################################
# This script is used to run unit test of Doris Backend
# Usage: $0 <options>
#  Optional options:
#     --clean            clean and build ut
#     --run              build and run all ut
#     --jemalloc-hook    build standalone jemalloc hook tests without sanitizers
#     --run --filter=xx  build and run specified ut
#     --gdb              debug with gdb, does not take effect if --run is not specified
#     --coverage         generate coverage report, does not take effect if --gdb is specified
#     --compile-bench    time a cold, cache-free build of the unit tests (see
#                        build-support/compile-bench/README.md); does not run the tests
#     -j                 build parallel; with --run, also the number of test processes
#                        that run at the same time
#     -h                 print this help message
#
# All BE tests must use "_test" as the file suffix, and add the file
# to be/test/CMakeLists.txt.
#
# GTest result xml files will be in "be/ut_build_ASAN/gtest_output/"; a parallel
# run also keeps the console log of every test process in its parallel/ subdir.
#####################################################################

set -eo pipefail
set +o posix

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"

export ROOT
export DORIS_HOME="${ROOT}"
USER_SET_ENABLE_PCH="${ENABLE_PCH:-}"
. "${DORIS_HOME}/env.sh"

trim_whitespace() {
    local value="$1"
    value="${value#"${value%%[![:space:]]*}"}"
    value="${value%"${value##*[![:space:]]}"}"
    printf '%s' "${value}"
}

is_valid_extra_module_feature() {
    local feature="$1"
    [[ "${feature}" =~ ^[A-Za-z][A-Za-z0-9_-]*$ ]]
}

feature_to_cmake_name() {
    local feature="$1"
    printf '%s' "${feature}" | tr '[:lower:]-' '[:upper:]_'
}

parse_extra_be_modules() {
    local spec_value="$1"
    local entry feature module_path existing
    local -a feature_keys=()

    BE_EXTRA_FEATURE_KEYS=()
    BE_EXTRA_MODULE_PATHS=()
    if [[ -z "${spec_value}" ]]; then
        return
    fi

    IFS=',' read -r -a entries <<<"${spec_value}"
    for entry in "${entries[@]}"; do
        entry="$(trim_whitespace "${entry}")"
        if [[ -z "${entry}" || "${entry}" != *=* ]]; then
            echo "Invalid EXTRA_BE_MODULES entry '${entry}': expected feature=module_path"
            exit 1
        fi

        feature="$(trim_whitespace "${entry%%=*}")"
        module_path="$(trim_whitespace "${entry#*=}")"
        if [[ -z "${feature}" || -z "${module_path}" ]]; then
            echo "Invalid EXTRA_BE_MODULES entry '${entry}': feature and module_path must be non-empty"
            exit 1
        fi
        if ! is_valid_extra_module_feature "${feature}"; then
            echo "Invalid EXTRA_BE_MODULES feature '${feature}'"
            exit 1
        fi
        for existing in "${feature_keys[@]}"; do
            if [[ "${existing}" == "${feature}" ]]; then
                echo "Duplicate EXTRA_BE_MODULES feature '${feature}'"
                exit 1
            fi
        done
        if [[ ! -d "${DORIS_HOME}/be/src/${module_path}" ]]; then
            echo "Missing EXTRA_BE_MODULES module directory: ${DORIS_HOME}/be/src/${module_path}"
            exit 1
        fi
        feature_keys+=("${feature}")
        BE_EXTRA_FEATURE_KEYS+=("${feature}")
        BE_EXTRA_MODULE_PATHS+=("${module_path}")
    done
}

# Check args
usage() {
    echo "
Usage: $0 <options>
  Optional options:
     --clean            clean and build ut
     --run              build and run all ut
     --release          build UT with Release mode
     --debug            build UT with Debug mode
     --asan             build UT with ASAN_UT mode (default)
     --lsan             build UT with LSAN mode
     --ubsan            build UT with UBSAN mode
     --tsan             build UT with TSAN mode (+ instrumented libc++)
     --msan             build UT with MSAN mode (+ instrumented libc++)
     --jemalloc-hook    build standalone Linux jemalloc hook tests without sanitizers
     --run --filter=xx  build and run specified ut
     --run --gen_out    generate expected check data for test
     --run --gen_regression_case    generate regression test cases corrresponding to ut cases for ut cases that support it
     --gdb              debug with gdb, DOES NOT take effect if --run is not specified
     --coverage         generage coverage after run ut, DOES NOT take effect if --gdb is specified
     --compile-bench    time a cold, cache-free build of the unit tests in be/ut_build_<type>_compile_bench
                        and write a report to be/compile-bench-results/; DOES NOT run the tests
     -j                 build parallel; with --run, also the number of test processes that run at the
                        same time, each one a batch of whole test suites (see
                        build-support/run-be-ut-parallel.py). One process runs every test, as before,
                        with -j 1, --gdb, --coverage, --gen_out, --gen_regression_case, GTEST_REPEAT,
                        or a filter that names a single test suite
     -h                 print this help message

  Environment:
    ENABLE_BE_UT_PCH          Set to ON to build doris_be_test with a private Clang PCH (default OFF).
    ENABLE_BE_UT_UNITY        Set to OFF to compile doris_be_test sources separately (default ON).
    DORIS_BE_UT_EXECUTABLE    Existing test binary to run after the build, for benchmark comparisons.
    DORIS_BE_UT_TEST_TIMEOUT  Parallel runs: kill a test process that starts or ends no test for this
                              many seconds (default 1200) and report the test as timed out.

  Eg.
    $0                                                              build tests
    $0 --run                                                        build and run all tests
    $0 --run --filter=*                                             also runs everything
    $0 --run --filter=FooTest.*                                     runs everything in test suite FooTest
    $0 --run --filter=*Null*:*Constructor*                          runs any test whose full name contains either 'Null' or 'Constructor'
    $0 --run --filter=-*DeathTest.*                                 runs all non-death tests
    $0 --run --filter=FooTest.*-FooTest.Bar                         runs everything in test suite FooTest except FooTest.Bar
    $0 --run --filter=FooTest.*:BarTest.*-FooTest.Bar:BarTest.Foo   runs everything in test suite FooTest except FooTest.Bar and everything in test suite BarTest except BarTest.Foo
    $0 --clean                                                      clean and build tests
    $0 --clean --run                                                clean, build and run all tests
    $0 --clean --run --coverage                                     clean, build, run all tests and generate coverage report
    $0 --clean --run --gdb --filter=FooTest.*-FooTest.Bar           clean, build, run all tests and debug FooTest with gdb
    $0 --compile-bench -j 6                                         benchmark a cold build of the tests and report the slowest files
  "
    exit 1
}

if ! OPTS="$(getopt -n "$0" -o vhj:f: -l gen_out,gen_regression_case,coverage,benchmark,run,gdb,clean,release,debug,asan,lsan,ubsan,tsan,msan,jemalloc-hook,compile-bench,filter: -- "$@")"; then
    usage
fi

eval set -- "${OPTS}"

CLEAN=0
RUN=0
JEMALLOC_HOOK=0
COMPILE_BENCH=0
GDB=0
DENABLE_CLANG_COVERAGE='OFF'
BUILD_AZURE='ON'
FILTER=""
FILTER_PATTERN=""
GEN_OUT=""
GEN_REGRESSION_CASE=""
if [[ "$#" != 1 ]]; then
    while true; do
        case "$1" in
        --clean)
            CLEAN=1
            shift
            ;;
        --release)
            BUILD_TYPE_UT='RELEASE'
            shift
            ;;
        --debug)
            BUILD_TYPE_UT='DEBUG'
            shift
            ;;
        --asan)
            BUILD_TYPE_UT='ASAN'
            shift
            ;;
        --lsan)
            BUILD_TYPE_UT='LSAN'
            shift
            ;;
        --ubsan)
            BUILD_TYPE_UT='UBSAN'
            shift
            ;;
        --tsan)
            BUILD_TYPE_UT='TSAN'
            shift
            ;;
        --msan)
            BUILD_TYPE_UT='MSAN'
            shift
            ;;
        --run)
            RUN=1
            shift
            ;;
        --jemalloc-hook)
            JEMALLOC_HOOK=1
            shift
            ;;
        --compile-bench)
            COMPILE_BENCH=1
            shift
            ;;
        --gdb)
            GDB=1
            shift
            ;;
        --coverage)
            DENABLE_CLANG_COVERAGE='ON'
            unset CCACHE_NOHASHDIR
            export CCACHE_HASHDIR=true
            shift
            ;;
        --gen_out)
            GEN_OUT='--gen_out'
            shift
            ;;
        --gen_regression_case)
            GEN_REGRESSION_CASE='--gen_regression_case'
            shift
            ;;
        -f | --filter)
            FILTER="--gtest_filter=$2"
            FILTER_PATTERN="$2"
            shift 2
            ;;
        -j)
            PARALLEL="$2"
            shift 2
            ;;
        --)
            shift
            break
            ;;
        *)
            usage
            ;;
        esac
    done
fi

if [[ -z "${PARALLEL}" ]]; then
    PARALLEL="$(($(nproc) / 5 + 1))"
fi

if [[ -f "${DORIS_HOME}/thirdparty/download-thirdparty.sh" ]]; then
    DORIS_TP_SOURCE_DIR="${DORIS_THIRDPARTY}/src" bash "${DORIS_HOME}/thirdparty/download-thirdparty.sh" --ensure
    bash "${DORIS_HOME}/thirdparty/build-host-tools.sh" -j "${PARALLEL}" >/dev/null
fi

# The regular BE UT uses ASAN and disables jemalloc. Exercise allocator
# interposition in a separate native executable, before initializing BE's
# unrelated submodules or configuring the sanitizer build.
if [[ "${JEMALLOC_HOOK}" -eq 1 ]]; then
    # These modes belong to the sanitizer BE UT, not the native allocator test.
    if [[ "${GDB}" -eq 1 || "${DENABLE_CLANG_COVERAGE}" == 'ON' || -n "${GEN_OUT}${GEN_REGRESSION_CASE}" || "${COMPILE_BENCH}" -eq 1 ]]; then
        echo "--jemalloc-hook supports --run, --filter, --clean and -j"
        exit 1
    fi
    JEMALLOC_TEST_BUILD_DIR="${DORIS_HOME}/be/ut_build_JEMALLOC"
    if [[ "${CLEAN}" -eq 1 ]]; then
        rm -rf "${JEMALLOC_TEST_BUILD_DIR}"
    fi
    "${CMAKE_CMD}" -S "${DORIS_HOME}/be/test/jemalloc_hook" \
        -B "${JEMALLOC_TEST_BUILD_DIR}" -G "${GENERATOR}"
    "${CMAKE_CMD}" --build "${JEMALLOC_TEST_BUILD_DIR}" --parallel "${PARALLEL}"
    if [[ "${RUN}" -eq 1 ]]; then
        "${JEMALLOC_TEST_BUILD_DIR}/jemalloc_hook_test" "${FILTER:---gtest_filter=*}" \
            "--gtest_output=xml:${JEMALLOC_TEST_BUILD_DIR}/gtest_output/jemalloc_hook_test.xml"
    fi
    exit 0
fi

CMAKE_BUILD_TYPE="${BUILD_TYPE_UT:-ASAN}"
CMAKE_BUILD_TYPE="$(echo "${CMAKE_BUILD_TYPE}" | awk '{ print(toupper($0)) }')"
case "${CMAKE_BUILD_TYPE}" in
ASAN | ASAN_UT | LSAN | UBSAN | TSAN | MSAN)
    if [[ -z "${USER_SET_ENABLE_PCH}" ]]; then
        ENABLE_PCH='OFF'
        export CCACHE_NOPCH_EXTSUM=true
    fi
    ;;
esac

# The UT build is a compile-and-run loop, not a debugger session: line tables
# keep stack traces, perf and addr2line working, and drop the variable-level
# DWARF that dominates the object files (sampled be/test TUs: -6% compile cpu,
# objects -91%). Ask for the full DWARF back with DORIS_DEV_DEBUG_INFO=full.
# Only default it in under clang -- gcc has no -gline-tables-only.
# Settled before the benchmark starts so that its record carries the real value.
if [[ -z "${DORIS_DEV_DEBUG_INFO}" ]] && [[ "${DORIS_TOOLCHAIN}" == 'clang' ]]; then
    DORIS_DEV_DEBUG_INFO='line-tables'
fi

COMPILE_BENCH_CMAKE_ARGS=()
if [[ "${COMPILE_BENCH}" -eq 1 ]]; then
    # Running the tests would mix their run time into a build benchmark.
    if [[ "${RUN}" -eq 1 ]]; then
        echo "--compile-bench times the build only; run the tests in a separate invocation"
        exit 1
    fi
    # Same benchmark as build.sh --compile-bench: ccache off, the timing
    # wrapper as compiler and linker launcher, an always-cold build dir.
    # shellcheck source=build-support/compile-bench/bench-lib.sh
    . "${DORIS_HOME}/build-support/compile-bench/bench-lib.sh"
    compile_bench_init "${DORIS_HOME}" "${CMAKE_BUILD_TYPE}" \
        "${DORIS_HOME}/be/ut_build_${CMAKE_BUILD_TYPE}_compile_bench" "be-ut"
fi

EXTRA_BE_MODULES="${EXTRA_BE_MODULES:-}"
parse_extra_be_modules "${EXTRA_BE_MODULES}"

BE_EXTRA_CMAKE_ARGS=()
for ((i = 0; i < ${#BE_EXTRA_FEATURE_KEYS[@]}; i++)); do
    feature_name="$(feature_to_cmake_name "${BE_EXTRA_FEATURE_KEYS[i]}")"
    BE_EXTRA_CMAKE_ARGS+=("-DENABLE_${feature_name}=ON")
    BE_EXTRA_CMAKE_ARGS+=("-D${feature_name}_MODULE_DIR=${BE_EXTRA_MODULE_PATHS[i]}")
done

echo "Get params:
    PARALLEL            -- ${PARALLEL}
    CLEAN               -- ${CLEAN}
    ENABLE_PCH          -- ${ENABLE_PCH}
    ENABLE_BE_UT_PCH    -- ${ENABLE_BE_UT_PCH:-OFF}
    ENABLE_BE_UT_UNITY  -- ${ENABLE_BE_UT_UNITY:-ON}
    ENABLE_UNITY_BUILD  -- ${ENABLE_UNITY_BUILD:-ON}
    EXTRA_BE_MODULES    -- ${EXTRA_BE_MODULES}
"
echo "Build Backend UT"

update_submodule() {
    local submodule_path=$1
    local submodule_name=$2
    local archive_url=$3

    echo "Update ${submodule_name} submodule ..."
    if ! git -C "${DORIS_HOME}" submodule update --init --recursive "${submodule_path}"; then
        local submodule_commit commit_specific_url
        # try to get submodule's current commit
        submodule_commit=$(git -C "${DORIS_HOME}" ls-tree HEAD "${submodule_path}" | awk '{print $3}')

        commit_specific_url=$(echo "${archive_url}" | sed "s/refs\/heads/${submodule_commit}/")
        echo "Update ${submodule_name} submodule failed, start to download and extract ${commit_specific_url}"

        mkdir -p "${DORIS_HOME}/${submodule_path}"
        curl -L "${commit_specific_url}" | tar -xz -C "${DORIS_HOME}/${submodule_path}" --strip-components=1
    fi
}

# Keep this list in sync with build.sh: be/CMakeLists.txt adds storage/index/ann
# unconditionally, and its cmake-protect target add_subdirectory()s both faiss and openblas,
# so the configure step fails outright when either is missing. The H3 wrapper also
# requires its submodule to be initialized before configuring BE.
contrib_modules=(
    "datasketches-cpp https://github.com/apache/datasketches-cpp/archive/refs/heads/master.tar.gz"
    "apache-orc https://github.com/apache/doris-thirdparty/archive/refs/heads/orc.tar.gz"
    "clucene https://github.com/apache/doris-thirdparty/archive/refs/heads/clucene.tar.gz"
    "openblas https://github.com/apache/doris-thirdparty/archive/refs/heads/openblas.tar.gz"
    "faiss https://github.com/apache/doris-thirdparty/archive/refs/heads/faiss.tar.gz"
    "h3 https://github.com/uber/h3/archive/refs/tags/v4.5.0.tar.gz"
)
contrib_paths=()
for module in "${contrib_modules[@]}"; do
    contrib_paths+=("contrib/${module%% *}")
done

read_contrib_status() {
    contrib_status="$(git -C "${DORIS_HOME}" submodule status --recursive -- "${contrib_paths[@]}")" &&
        [[ -n "${contrib_status}" ]] && ! grep -qE '^[-+U]' <<<"${contrib_status}"
}

if [[ "_${DENABLE_CLANG_COVERAGE}" == "_ON" ]]; then
    echo "export DORIS_TOOLCHAIN=clang" >>"${DORIS_HOME}/custom_env.sh"
fi

if [[ "$(echo "${DISABLE_BUILD_AZURE}" | tr '[:lower:]' '[:upper:]')" == "ON" ]]; then
    BUILD_AZURE='OFF'
fi

if [[ "${COMPILE_BENCH}" -eq 1 ]]; then
    # Dedicated always-cold build dir: no reused objects, no reused CMake
    # cache, and the developer's normal build dir stays untouched.
    CMAKE_BUILD_DIR="${COMPILE_BENCH_BUILD_DIR}"
    echo "Compile-bench: recreating build dir ${CMAKE_BUILD_DIR} from scratch"
    rm -rf "${CMAKE_BUILD_DIR}"
elif [[ -z ${CMAKE_BUILD_DIR} ]]; then
    CMAKE_BUILD_DIR="${DORIS_HOME}/be/ut_build_${CMAKE_BUILD_TYPE}"
fi
if [[ "${CLEAN}" -eq 1 ]]; then
    rm -rf "${CMAKE_BUILD_DIR}"
    rm -rf "${DORIS_HOME}/be/output"
fi

if [[ ! -d "${CMAKE_BUILD_DIR}" ]]; then
    mkdir -p "${CMAKE_BUILD_DIR}"
fi

if [[ -z "${GLIBC_COMPATIBILITY}" ]]; then
    if [[ "$(uname -s)" != 'Darwin' ]]; then
        GLIBC_COMPATIBILITY='ON'
    else
        GLIBC_COMPATIBILITY='OFF'
    fi
fi

if [[ -z "${USE_LIBCPP}" ]]; then
    if [[ "${DORIS_TOOLCHAIN:-clang}" == 'gcc' ]]; then
        USE_LIBCPP='OFF'
    else
        USE_LIBCPP='ON'
    fi
fi

if [[ -z "${USE_AVX2}" ]]; then
    USE_AVX2='ON'
fi

if [[ -z "${ARM_MARCH}" ]]; then
    ARM_MARCH='armv8-a+crc'
fi

if [[ -z "${ENABLE_INJECTION_POINT}" ]]; then
    ENABLE_INJECTION_POINT='ON'
fi

MAKE_PROGRAM="$(command -v "${BUILD_SYSTEM}")"
echo "-- Make program: ${MAKE_PROGRAM}"
echo "-- Use ccache: ${CMAKE_USE_CCACHE_CXX} and ${CMAKE_USE_CCACHE_C}"
echo "-- Extra cxx flags: ${EXTRA_CXX_FLAGS:-}"
echo "-- Debug info: ${DORIS_DEV_DEBUG_INFO:-full}"

if [[ "${CMAKE_BUILD_TYPE}" = "ASAN" ]]; then
    if [[ "$(uname -s)" == 'Linux' ]]; then
        BUILD_TYPE="MSAN"
    else
        BUILD_TYPE="ASAN_UT"
    fi
else
    BUILD_TYPE="${CMAKE_BUILD_TYPE}"
fi

cmake_args=(
    -G "${GENERATOR}"
    -DCMAKE_MAKE_PROGRAM="${MAKE_PROGRAM}"
    -DCMAKE_BUILD_TYPE="${BUILD_TYPE}"
    -DMAKE_TEST=ON
    -DGLIBC_COMPATIBILITY="${GLIBC_COMPATIBILITY}"
    -DUSE_LIBCPP="${USE_LIBCPP}"
    -DBUILD_META_TOOL=OFF
    -DBUILD_FILE_CACHE_MICROBENCH_TOOL=OFF
    -DUSE_JEMALLOC=OFF
    -DUSE_AVX2="${USE_AVX2}"
    -DARM_MARCH="${ARM_MARCH}"
    -DEXTRA_CXX_FLAGS="${EXTRA_CXX_FLAGS}"
    -DENABLE_CLANG_COVERAGE="${DENABLE_CLANG_COVERAGE}"
    -DENABLE_INJECTION_POINT="${ENABLE_INJECTION_POINT}"
    ${CMAKE_USE_CCACHE_CXX:+"${CMAKE_USE_CCACHE_CXX}"}
    ${CMAKE_USE_CCACHE_C:+"${CMAKE_USE_CCACHE_C}"}
    -DUBSAN_IGNORELIST="${UBSAN_IGNORELIST}"
    -DENABLE_PCH="${ENABLE_PCH}"
    -DENABLE_BE_UT_PCH="${ENABLE_BE_UT_PCH:-OFF}"
    -DENABLE_BE_UT_UNITY="${ENABLE_BE_UT_UNITY:-ON}"
    -DENABLE_UNITY_BUILD="${ENABLE_UNITY_BUILD:-ON}"
    -DDORIS_DEV_DEBUG_INFO="${DORIS_DEV_DEBUG_INFO}"
    -DDORIS_JAVA_HOME="${JAVA_HOME}"
    -DBUILD_AZURE="${BUILD_AZURE}"
    ${ENABLE_SPLIT_DWARF:+"-DENABLE_SPLIT_DWARF=${ENABLE_SPLIT_DWARF}"}
    ${DORIS_LINKER:+"-DDORIS_LINKER=${DORIS_LINKER}"}
    "${BE_EXTRA_CMAKE_ARGS[@]}"
    "${COMPILE_BENCH_CMAKE_ARGS[@]}"
    "${DORIS_HOME}/be"
)

cd "${CMAKE_BUILD_DIR}"

# Ninja tracks CMake inputs and glob changes in the generated build. Keep the
# explicit configure for clean or benchmark builds and non-default regeneration
# or hygiene settings. The warm path below performs the two configure-time
# checks that also depend on files outside Ninja's CMake inputs.
can_reuse_configure() {
    [[ "${GENERATOR}" == Ninja && -f build.ninja && -f CMakeCache.txt && -f CMakeFiles/rules.ninja ]] &&
        grep -Fxq 'ENABLE_BUILD_HYGIENE:BOOL=ON' CMakeCache.txt &&
        grep -Fxq 'rule RERUN_CMAKE' CMakeFiles/rules.ninja
}

configure_fingerprint() {
    {
        printf '%s\0' 'be-ut-configure-v1' "${PWD}" "${CMAKE_CMD}" "${cmake_args[@]}" "${contrib_status}"
        # CMake and its helpers read environment variables in addition to -D
        # arguments. Omit shell bookkeeping and persist only the digest.
        (
            unset OLDPWD SHLVL _
            export -p
        )
        cat CMakeCache.txt
    } | git hash-object --stdin
}

configure_stamp=.doris-be-ut-configure
if [[ "${COMPILE_BENCH}" -eq 0 && -s "${configure_stamp}" ]] &&
    can_reuse_configure && read_contrib_status &&
    [[ "$(configure_fingerprint)" == "$(<"${configure_stamp}")" ]]; then
    echo "Reusing BE UT CMake configuration"
    bash "${DORIS_HOME}/build-support/check-build-hygiene.sh"
else
    rm -f "${configure_stamp}"
    if [[ "${COMPILE_BENCH}" -eq 1 ]]; then
        compile_bench_phase_begin "contrib_submodules"
    fi
    for module in "${contrib_modules[@]}"; do
        name="${module%% *}"
        update_submodule "contrib/${name}" "${name}" "${module#* }"
    done
    if [[ "${COMPILE_BENCH}" -eq 1 ]]; then
        compile_bench_phase_end
        compile_bench_phase_begin "cmake_configure"
    fi

    configure_input=''
    if [[ "${COMPILE_BENCH}" -eq 0 && "${GENERATOR}" == Ninja && -f CMakeCache.txt ]] &&
        read_contrib_status; then
        configure_input="$(configure_fingerprint)"
    fi
    "${CMAKE_CMD}" "${cmake_args[@]}"
    if [[ -n "${configure_input}" ]] && can_reuse_configure; then
        # Record the cache read by CMake. A configure can write options after
        # a subproject has already read their old values, as OpenBLAS does
        # with NO_AVX2. Such a cache change requires another configure.
        stamp_tmp="$(mktemp "${configure_stamp}.XXXXXX")"
        printf '%s\n' "${configure_input}" >"${stamp_tmp}"
        mv -f "${stamp_tmp}" "${configure_stamp}"
    fi
fi

if [[ "${COMPILE_BENCH}" -eq 1 ]]; then
    compile_bench_phase_end

    compile_bench_phase_begin "build"
    set +e
    "${BUILD_SYSTEM}" -j "${PARALLEL}"
    compile_bench_build_rc=$?
    set -e
    compile_bench_phase_end

    # Report even a failed build, then stop: --compile-bench never runs tests.
    compile_bench_finish "${CMAKE_BUILD_DIR}" "${compile_bench_build_rc}"
    exit "${compile_bench_build_rc}"
fi
"${BUILD_SYSTEM}" -j "${PARALLEL}"

if [[ "${RUN}" -ne 1 ]]; then
    echo "Finished"
    exit 0
fi

echo "******************************"
echo "   Running Backend Unit Test  "
echo "******************************"

# build running dir env
cd "${DORIS_HOME}"
export DORIS_TEST_BINARY_DIR="${CMAKE_BUILD_DIR}/test/"

# prepare conf dir
CONF_DIR="${DORIS_TEST_BINARY_DIR}/conf"
rm -rf "${CONF_DIR}"
mkdir "${CONF_DIR}"
cp "${DORIS_HOME}/conf/be.conf" "${CONF_DIR}"/

export TERM="xterm"
export UDF_RUNTIME_DIR="${DORIS_TEST_BINARY_DIR}/lib/udf-runtime"
export LOG_DIR="${DORIS_TEST_BINARY_DIR}/log"
while read -r variable; do
    eval "export ${variable}"
done < <(sed 's/[[:space:]]*\(=\)[[:space:]]*/\1/' "${DORIS_TEST_BINARY_DIR}/conf/be.conf" | grep -E "^[[:upper:]]([[:upper:]]|_|[[:digit:]])*=")

# prepare log dir
mkdir -p "${LOG_DIR}"
mkdir -p "${UDF_RUNTIME_DIR}"
rm -f "${UDF_RUNTIME_DIR}"/*

setup_java_env() {
    local java_version

    echo "JAVA_HOME: ${JAVA_HOME}"
    if [[ -z "${JAVA_HOME}" ]]; then
        return 1
    fi

    local jvm_arch='amd64'
    if [[ "$(uname -m)" == 'aarch64' ]]; then
        jvm_arch='aarch64'
    fi
    java_version="$(
        set -e
        jdk_version "${JAVA_HOME}/bin/java"
    )"
    if [[ "${java_version}" -gt 8 ]]; then
        export LD_LIBRARY_PATH="${JAVA_HOME}/lib/server:${JAVA_HOME}/lib:${LD_LIBRARY_PATH}"
        # JAVA_HOME is jdk
    elif [[ -d "${JAVA_HOME}/jre" ]]; then
        export LD_LIBRARY_PATH="${JAVA_HOME}/jre/lib/${jvm_arch}/server:${JAVA_HOME}/jre/lib/${jvm_arch}:${LD_LIBRARY_PATH}"
        # JAVA_HOME is jre
    else
        export LD_LIBRARY_PATH="${JAVA_HOME}/lib/${jvm_arch}/server:${JAVA_HOME}/lib/${jvm_arch}:${LD_LIBRARY_PATH}"
    fi

    if [[ "$(uname -s)" == 'Darwin' ]]; then
        export DYLD_LIBRARY_PATH="${LD_LIBRARY_PATH}:${DYLD_LIBRARY_PATH}"
    fi
}

# prepare jvm if needed
setup_java_env || true

# prepare gtest output dir
GTEST_OUTPUT_DIR="${CMAKE_BUILD_DIR}/gtest_output"
rm -rf "${GTEST_OUTPUT_DIR}"
mkdir "${GTEST_OUTPUT_DIR}"

# prepare util test_data
mkdir -p "${DORIS_TEST_BINARY_DIR}/util"
if [[ -d "${DORIS_TEST_BINARY_DIR}/util/test_data" ]]; then
    rm -rf "${DORIS_TEST_BINARY_DIR}/util/test_data"
fi
cp -r "${DORIS_HOME}/be/test/util/test_data" "${DORIS_TEST_BINARY_DIR}/util"/

# prepare ut temp dir
UT_TMP_DIR="${DORIS_HOME}/ut_dir"
rm -rf "${UT_TMP_DIR}"
mkdir "${UT_TMP_DIR}"
touch "${UT_TMP_DIR}/tmp_file"

# prepare java jars
LIB_DIR="${DORIS_TEST_BINARY_DIR}/lib/"
rm -rf "${LIB_DIR}"
mkdir "${LIB_DIR}"
if [[ -d "${DORIS_HOME}/output/be/lib/hadoop_hdfs" ]]; then
    cp -r "${DORIS_HOME}/output/be/lib/hadoop_hdfs" "${LIB_DIR}/hadoop_hdfs"
elif [[ -d "${DORIS_THIRDPARTY}/installed/lib/hadoop_hdfs_3_4/" ]]; then
    cp -r "${DORIS_THIRDPARTY}/installed/lib/hadoop_hdfs_3_4/" "${LIB_DIR}/hadoop_hdfs"
else
    for hdfs_src_dist in "${DORIS_THIRDPARTY}/src"/doris-thirdparty-hadoop-*/hadoop-dist/target/hadoop-libhdfs-*; do
        if [[ -d "${hdfs_src_dist}" ]]; then
            cp -r "${hdfs_src_dist}" "${LIB_DIR}/hadoop_hdfs"
            break
        fi
    done
fi
if [[ -f "${DORIS_HOME}/output/be/lib/java-udf-jar-with-dependencies.jar" ]]; then
    cp "${DORIS_HOME}/output/be/lib/java-udf-jar-with-dependencies.jar" "${LIB_DIR}/"
fi

# add java libs
for f in "${LIB_DIR}"/*.jar; do
    if [[ -z "${DORIS_CLASSPATH}" ]]; then
        export DORIS_CLASSPATH="${f}"
    else
        export DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    fi
done

if [[ -d "${LIB_DIR}/hadoop_hdfs/" ]]; then
    # add hadoop libs
    for f in "${LIB_DIR}/hadoop_hdfs/common"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
    for f in "${LIB_DIR}/hadoop_hdfs/common/lib"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
    for f in "${LIB_DIR}/hadoop_hdfs/hdfs"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
    for f in "${LIB_DIR}/hadoop_hdfs/hdfs/lib"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
fi

# the CLASSPATH and LIBHDFS_OPTS is used for hadoop libhdfs
# and conf/ dir so that hadoop libhdfs can read .xml config file in conf/
export CLASSPATH="${DORIS_CLASSPATH}"
# DORIS_CLASSPATH is for self-managed jni
export DORIS_CLASSPATH="-Djava.class.path=${DORIS_CLASSPATH}"

jdk_version() {
    local java_cmd="${1}"
    local result
    local IFS=$'\n'

    if [[ -z "${java_cmd}" ]]; then
        result=no_java
        return 1
    else
        local version
        # remove \r for Cygwin
        version="$("${java_cmd}" -Xms32M -Xmx32M -version 2>&1 | tr '\r' '\n' | grep version | awk '{print $3}')"
        version="${version//\"/}"
        if [[ "${version}" =~ ^1\. ]]; then
            result="$(echo "${version}" | awk -F '.' '{print $2}')"
        else
            result="$(echo "${version}" | awk -F '.' '{print $1}')"
        fi
    fi
    echo "${result}"
    return 0
}

# check java version and choose correct JAVA_OPTS
java_version="$(
    set -e
    jdk_version "${JAVA_HOME}/bin/java"
)"

CUR_DATE=$(date +%Y%m%d-%H%M%S)
LOG_PATH="-DlogPath=${DORIS_TEST_BINARY_DIR}/log/jni.log"
COMMON_OPTS="-Dsun.java.command=DorisBETEST -XX:-CriticalJNINatives"
JDBC_OPTS="-DJDBC_MIN_POOL=1 -DJDBC_MAX_POOL=100 -DJDBC_MAX_IDLE_TIME=300000"

if [[ "${java_version}" -gt 8 ]]; then
    if [[ -z ${JAVA_OPTS} ]]; then
        JAVA_OPTS="-Xmx1024m ${LOG_PATH} -Xloggc:${DORIS_TEST_BINARY_DIR}/log/be.gc.log.${CUR_DATE} ${COMMON_OPTS} ${JDBC_OPTS}"
    fi
    final_java_opt="${JAVA_OPTS}"
else
    if [[ -z ${JAVA_OPTS_FOR_JDK_9} ]]; then
        JAVA_OPTS_FOR_JDK_9="-Xmx1024m ${LOG_PATH} -Xlog:gc:${DORIS_TEST_BINARY_DIR}/log/be.gc.log.${CUR_DATE} ${COMMON_OPTS} ${JDBC_OPTS}"
    fi
    final_java_opt="${JAVA_OPTS_FOR_JDK_9}"
fi

MACHINE_OS=$(uname -s)
if [[ "${MACHINE_OS}" == "Darwin" ]]; then
    max_fd_limit='-XX:-MaxFDLimit'

    if ! echo "${final_java_opt}" | grep "${max_fd_limit/-/\\-}" >/dev/null; then
        final_java_opt="${final_java_opt} ${max_fd_limit}"
    fi

    if [[ -n "${JAVA_OPTS}" ]] && ! echo "${JAVA_OPTS}" | grep "${max_fd_limit/-/\\-}" >/dev/null; then
        JAVA_OPTS="${JAVA_OPTS} ${max_fd_limit}"
    fi
fi

# set LIBHDFS_OPTS for hadoop libhdfs
export LIBHDFS_OPTS="${final_java_opt}"

# set ORC_EXAMPLE_DIR for orc unit tests
export ORC_EXAMPLE_DIR="${DORIS_HOME}/contrib/apache-orc/examples"

# set asan and ubsan env to generate core file
TSAN_SUPPR_OPT=""
if [[ -f "${DORIS_HOME}/conf/tsan_suppr.conf" ]]; then
    TSAN_SUPPR_OPT=":suppressions=${DORIS_HOME}/conf/tsan_suppr.conf"
fi
export DORIS_HOME="${DORIS_TEST_BINARY_DIR}/"
## detect_container_overflow=0, https://github.com/google/sanitizers/issues/193
export ASAN_OPTIONS=symbolize=1:abort_on_error=1:disable_coredump=0:unmap_shadow_on_exit=1:detect_container_overflow=0:check_malloc_usable_size=0
export UBSAN_OPTIONS=print_stacktrace=1
MSAN_SYM_OPT=""
if ! command -v llvm-symbolizer >/dev/null 2>&1; then
    for _msan_sym in \
        /var/local/ldb-toolchain/bin/llvm-symbolizer \
        /var/local/ldb-toolchain/tmp/gentoo/llvm/bin/llvm-symbolizer \
        /usr/bin/llvm-symbolizer \
        /usr/local/bin/llvm-symbolizer \
        /usr/bin/addr2line; do
        if [[ -x "${_msan_sym}" ]]; then
            MSAN_SYM_OPT=":external_symbolizer_path=${_msan_sym}"
            break
        fi
    done
    unset _msan_sym
fi
export MSAN_OPTIONS="${MSAN_OPTIONS:-halt_on_error=0:exitcode=0:poison_in_dtor=1${MSAN_SYM_OPT}}"
export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=0:exitcode=0:ignore_noninstrumented_modules=1:flush_memory_ms=10000${TSAN_SUPPR_OPT}}"
export JAVA_OPTS="-Xmx1024m -DlogPath=${DORIS_HOME}/log/jni.log -Xloggc:${DORIS_HOME}/log/be.gc.log.${CUR_DATE} -Dsun.java.command=DorisBE -XX:-CriticalJNINatives -DJDBC_MIN_POOL=1 -DJDBC_MAX_POOL=100 -DJDBC_MAX_IDLE_TIME=300000"

# A saved reference binary keeps benchmark comparisons independent of relinking.
test="${DORIS_BE_UT_EXECUTABLE:-${DORIS_TEST_BINARY_DIR}/doris_be_test}"
echo "Using test executable: ${test}"
profraw=${DORIS_TEST_BINARY_DIR}/doris_be_test.profraw
profdata=${DORIS_TEST_BINARY_DIR}/doris_be_test.profdata


if [[ ${GDB} -ge 1 ]]; then
    gdb --args "${test}" "${FILTER}"
    exit
fi

# True when every positive pattern of the gtest filter names the same test suite
# literally: such a run is one process either way, and listing the tests to
# schedule them would only add a process start.
filter_names_one_suite() {
    local pattern suite=""
    local -a patterns=()
    IFS=':' read -r -a patterns <<<"${1%%-*}"
    for pattern in "${patterns[@]}"; do
        if [[ "${pattern}" != *.* || "${pattern%%.*}" == *[*?]* ]]; then
            return 1
        fi
        if [[ -n "${suite}" && "${suite}" != "${pattern%%.*}" ]]; then
            return 1
        fi
        suite="${pattern%%.*}"
    done
    [[ -n "${suite}" ]]
}

# Whether to spread the tests over -j processes (build-support/run-be-ut-parallel.py).
# (--gdb never gets here: it runs the debugger and exits above.)
run_in_parallel() {
    [[ "${PARALLEL}" -gt 1 && "_${DENABLE_CLANG_COVERAGE}" != "_ON" ]] || return 1
    [[ -z "${GEN_OUT}${GEN_REGRESSION_CASE}" && "${GTEST_REPEAT:-1}" == 1 ]] || return 1
    ! filter_names_one_suite "${FILTER_PATTERN:-${GTEST_FILTER:-}}"
}

file_name="${test##*/}"
if [[ -f "${test}" ]]; then
    if run_in_parallel; then
        if ! command -v python3 >/dev/null; then
            echo "Running the tests in parallel needs python3; -j 1 runs them in one process"
            exit 1
        fi
        runner_args=(--binary "${test}" --jobs "${PARALLEL}" --root "${ROOT}"
            --test-dir "${DORIS_TEST_BINARY_DIR}" --output "${GTEST_OUTPUT_DIR}/${file_name}.xml")
        if [[ -n "${FILTER_PATTERN}" ]]; then
            runner_args+=(--filter "${FILTER_PATTERN}")
        fi
        if [[ -n "${DORIS_BE_UT_TEST_TIMEOUT}" ]]; then
            runner_args+=(--test-timeout "${DORIS_BE_UT_TEST_TIMEOUT}")
        fi
        # SIP strips DYLD_* from a protected interpreter such as /usr/bin/python3:
        # hand the test processes their library path (libjvm) under another name.
        DORIS_BE_UT_DYLD_LIBRARY_PATH="${DYLD_LIBRARY_PATH}" \
            python3 "${ROOT}/build-support/run-be-ut-parallel.py" "${runner_args[@]}"
    elif [[ "_${DENABLE_CLANG_COVERAGE}" == "_ON" ]]; then
        LLVM_PROFILE_FILE="${profraw}" "${test}" --gtest_output="xml:${GTEST_OUTPUT_DIR}/${file_name}.xml" --gtest_print_time=true "${FILTER}" "${GEN_OUT}" "${GEN_REGRESSION_CASE}"
        if [[ -d "${DORIS_TEST_BINARY_DIR}"/report ]]; then
            rm -rf "${DORIS_TEST_BINARY_DIR}"/report
        fi
        cmd1="${LLVM_PROFDATA} merge -o ${profdata} ${profraw}"
        echo "${cmd1}"
        eval "${cmd1}"
        cmd2="${LLVM_COV} show -output-dir=${DORIS_TEST_BINARY_DIR}/report -format=html \
            -ignore-filename-regex='(.*gensrc/.*)|(.*_test\.cpp$)|(.*be/test.*)|(.*apache-orc/.*)|(.*clucene/.*)' \
            -instr-profile=${profdata} \
            -object=${test}"
        echo "${cmd2}"
        eval "${cmd2}"
    else
        "${test}" --gtest_output="xml:${GTEST_OUTPUT_DIR}/${file_name}.xml" --gtest_print_time=true "${FILTER}" "${GEN_OUT}" "${GEN_REGRESSION_CASE}"
    fi
    echo "=== Finished. Gtest output: ${GTEST_OUTPUT_DIR}"
else
    echo "unit test file: ${test} does not exist."
    exit 1
fi
