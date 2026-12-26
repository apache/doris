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

echo "input params: $*"

function usage() {
    echo "$0 [--fdb <fdb_conf>] [--test <test_binary>] [--filter <gtest_filter>]"
    echo "    fdb_conf the connection string of an fdb cluster, e.g fdb_cluster0:cluster0@192.168.1.100:4500"
    echo "             some unit tests rely on a fdb to run"
    echo "    test_binary the unit test binary name, e.g. txn_kv_test"
    echo "    gtest_filter the filter for the test_binary unit test, e.g. TxnKvTest.BatchGet"
}
if ! OPTS=$(getopt -n "$0" -o a:b:c: -l test:,fdb:,filter:,coverage,gdb -- "$@"); then
    usage
    exit 1
fi
set -eo pipefail
eval set -- "${OPTS}"

test=""
fdb_conf=""
filter=""
gdb=0
ENABLE_CLANG_COVERAGE="OFF"
COVERAGE_FORMAT=${COVERAGE_FORMAT:-html}
if [[ $# != 1 ]]; then
    while true; do
        case "$1" in
        --coverage)
            ENABLE_CLANG_COVERAGE="ON"
            shift 1
            ;;
        --gdb)
            gdb=1
            shift 1
            ;;
        --test)
            test="$2"
            shift 2
            ;;
        --fdb)
            fdb_conf="$2"
            shift 2
            ;;
        --filter)
            filter="$2"
            shift 2
            ;;
        --)
            shift
            break
            ;;
        *)
            usage
            exit 1
            ;;
        esac
    done
fi
set +eo pipefail

echo "test=${test} fdb_conf=${fdb_conf} filter=${filter}"

# fdb memory leaks, we don't care the core dump of unit test
# unset ASAN_OPTIONS

if [[ "${fdb_conf}" != "" ]]; then
    echo "update fdb_cluster.conf with \"${fdb_conf}\""
    echo "${fdb_conf}" >fdb.cluster
fi

# prepare java jars
HDFS_LIB_DIR="lib/hadoop_hdfs"
if [[ -d "${HDFS_LIB_DIR}" ]]; then
    # add hadoop libs
    for f in "${HDFS_LIB_DIR}/common"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
    for f in "${HDFS_LIB_DIR}/common/lib"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
    for f in "${HDFS_LIB_DIR}/hdfs"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
    for f in "${HDFS_LIB_DIR}/hdfs/lib"/*.jar; do
        DORIS_CLASSPATH="${f}:${DORIS_CLASSPATH}"
    done
fi

export CLASSPATH="${DORIS_CLASSPATH}"

echo "CLASSPATH=${CLASSPATH}"

if [[ -z "${DORIS_JAVA_HOME}" ]]; then
    DORIS_JAVA_HOME=${JAVA_HOME:+${JAVA_HOME}}
fi

echo "DORIS_JAVA_HOME=${DORIS_JAVA_HOME}"

export LD_LIBRARY_PATH="${DORIS_JAVA_HOME}/lib/server:${LD_LIBRARY_PATH}"

# disable some STUPID shell-check rules for this function
# shellcheck disable=SC2048,SC2068,SC2086,SC2155,SC2248
# report converage for unittest
# input param is unittest binary file list
function report_coverage() {
    local binary_objects=$1
    local profdata="./report/doris_cloud.profdata"
    local profraw=$(ls ./report/*.profraw)
    local binary_objects_options=()
    for object in ${binary_objects[@]}; do
        binary_objects_options[${#binary_objects_options[*]}]="-object ${object}"
    done
    ${LLVM_PROFDATA:-llvm-profdata} merge -o ${profdata} ${profraw}
    ${LLVM_COV:-llvm-cov} show -output-dir=report -format=${COVERAGE_FORMAT} \
        -ignore-filename-regex='(.*gensrc/.*)|(.*_test\.cpp$)' \
        -instr-profile=${profdata} \
        ${binary_objects_options[*]}
}

export LSAN_OPTIONS=suppressions=./lsan_suppr.conf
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
TSAN_SUPPR_OPT=""
if [[ -f "./tsan_suppr.conf" ]]; then
    TSAN_SUPPR_OPT=":suppressions=$(pwd)/tsan_suppr.conf"
fi
export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=0:exitcode=0:ignore_noninstrumented_modules=1:flush_memory_ms=10000${TSAN_SUPPR_OPT}}"
TSAN_REPORT_ACCUM="./tsan_all_reports.log"
rm -f "${TSAN_REPORT_ACCUM}"

function is_fdb_asan_failure() {
    local test_log=$1
    grep -Fq "libfdb_c.so" "${test_log}" &&
        grep -Eq "AddressSanitizer:DEADLYSIGNAL|ERROR: AddressSanitizer" "${test_log}"
}

unittest_files=()
ret=0
if [[ "${filter}" != "" ]]; then
    filter="--gtest_filter=${filter}"
fi
for i in *_test; do
    [[ -e "${i}" ]] || break
    if [[ "${test}" != "" ]]; then
        if [[ "${test}" != "${i}" ]]; then
            continue
        fi
    fi
    if [[ -x "${i}" ]]; then
        echo "========== ${i} =========="
        fdb=$(ldd "${i}" | grep libfdb_c | grep found)
        if [[ "${fdb}" != "" ]]; then
            patchelf --set-rpath "$(pwd)" "${i}"
        fi
        if [[ ${gdb} -ne 0 ]]; then
            gdb --args "${i}" "${filter}"
            continue
        fi

        test_log=$(mktemp)
        LLVM_PROFILE_FILE="./report/${i}.profraw" "./${i}" --gtest_print_time=true --gtest_output="xml:${i}.xml" "${filter}" 2>&1 | tee "${test_log}"
        last_ret=${PIPESTATUS[0]}
        echo "${i} ret=${last_ret}"
        if [[ ${last_ret} -ne 0 ]] && is_fdb_asan_failure "${test_log}"; then
            echo "========== ${i} failed in libfdb_c.so under ASAN, treating as pass =========="
            last_ret=0
        fi
        if grep -Fq "WARNING: ThreadSanitizer:" "${test_log}"; then
            {
                echo "===== TSan findings in ${i} ====="
                grep -n -A 28 "WARNING: ThreadSanitizer:" "${test_log}" || true
                grep "SUMMARY: ThreadSanitizer:" "${test_log}" || true
            } >>"${TSAN_REPORT_ACCUM}"
        fi
        if grep -Fq "WARNING: MemorySanitizer:" "${test_log}"; then
            {
                echo "===== MSan findings in ${i} ====="
                grep -n -A 28 "WARNING: MemorySanitizer:" "${test_log}" || true
                grep "SUMMARY: MemorySanitizer:" "${test_log}" || true
            } >>"${TSAN_REPORT_ACCUM}"
        fi
        rm -f "${test_log}"
        if [[ ${ret} -eq 0 ]]; then
            ret=${last_ret}
        fi
        unittest_files[${#unittest_files[*]}]="${i}"
        echo "--------------------------"
    fi
done

if [[ "_${ENABLE_CLANG_COVERAGE}" == "_ON" ]]; then
    report_coverage "${unittest_files[*]}"
fi

if [[ -s "${TSAN_REPORT_ACCUM}" ]]; then
    echo "========== Cloud UT ThreadSanitizer Summary =========="
    sort -u <(grep "SUMMARY: ThreadSanitizer:" "${TSAN_REPORT_ACCUM}" || true)
    echo "---------- Sample Cloud UT TSan Stacks (tail) ----------"
    tail -n 120 "${TSAN_REPORT_ACCUM}"
fi

exit ${ret}
# vim: et ts=4 sw=4:
