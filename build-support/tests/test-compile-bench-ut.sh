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

# Self-test for the unit-test flavor of the compile benchmark
# (run-be-ut.sh --compile-bench): bench-lib.sh's build-dir/flavor arguments and
# report.py's handling of a UT build tree (unity TUs under be/ut_build_*,
# be/test grouping, the per-area totals and the post-link steps of a link edge).
#
# Usage:  bash build-support/tests/test-compile-bench-ut.sh   # exit 0 = pass

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

failures=0
check() {
    if [[ "$2" == "$3" ]]; then
        echo "  ok   $1"
    else
        echo "  FAIL $1: expected '$3', got '$2'"
        failures=$((failures + 1))
    fi
}

meta_value() {
    awk -F '\t' -v key="$2" '$1 == key { print $2 }' "$1/meta.tsv"
}

echo "bench-lib.sh compile_bench_init"

# build.sh calls it with <doris_home> only: build dir from BUILD_TYPE, flavor "be".
default_dir="$(
    # bench-lib.sh is written for build.sh / run-be-ut.sh, which do not use set -u.
    set +u
    cd "${TMP}"
    BUILD_TYPE=Release
    # shellcheck source=build-support/compile-bench/bench-lib.sh
    . "${ROOT}/compile-bench/bench-lib.sh" >/dev/null
    compile_bench_init "${TMP}/home_default" >/dev/null
    echo "${COMPILE_BENCH_RUN_DIR}"
    echo "${COMPILE_BENCH_BUILD_DIR}"
)"
run_dir="$(echo "${default_dir}" | sed -n 1p)"
check "default build dir" "$(echo "${default_dir}" | sed -n 2p)" "${TMP}/home_default/be/build_Release_compile_bench"
check "default flavor" "$(meta_value "${run_dir}" flavor)" "be"
check "default build type" "$(meta_value "${run_dir}" build_type)" "Release"

# run-be-ut.sh passes its build type, its own build dir and flavor "be-ut".
ut_state="$(
    set +u
    cd "${TMP}"
    BUILD_TYPE=Release
    ENABLE_UNITY_BUILD=ON
    ENABLE_BE_UT_PCH=ON
    unset ENABLE_BE_UT_UNITY
    DORIS_DEV_DEBUG_INFO=line-tables
    CMAKE_USE_CCACHE_CXX="-DCMAKE_CXX_COMPILER_LAUNCHER=ccache"
    # shellcheck source=build-support/compile-bench/bench-lib.sh
    . "${ROOT}/compile-bench/bench-lib.sh" >/dev/null
    compile_bench_init "${TMP}/home_ut" ASAN "${TMP}/home_ut/be/ut_build_ASAN_compile_bench" be-ut >/dev/null
    echo "${COMPILE_BENCH_RUN_DIR}"
    echo "${COMPILE_BENCH_BUILD_DIR}"
    echo "${CMAKE_USE_CCACHE_CXX}"
    echo "${CCACHE_DISABLE}"
    ENABLE_BE_UT_UNITY=OFF
    compile_bench_init "${TMP}/home_ut_no_unity" ASAN "${TMP}/home_ut_no_unity/be/ut_build_ASAN_compile_bench" be-ut >/dev/null
    echo "${COMPILE_BENCH_RUN_DIR}"
)"
run_dir="$(echo "${ut_state}" | sed -n 1p)"
check "ut build dir" "$(echo "${ut_state}" | sed -n 2p)" "${TMP}/home_ut/be/ut_build_ASAN_compile_bench"
check "ut launcher is the timing wrapper" "$(echo "${ut_state}" | sed -n 3p)" \
    "-DCMAKE_CXX_COMPILER_LAUNCHER=${ROOT}/compile-bench/cc-timing-wrapper.py"
check "ut ccache disabled" "$(echo "${ut_state}" | sed -n 4p)" "1"
check "ut flavor" "$(meta_value "${run_dir}" flavor)" "be-ut"
check "ut build type" "$(meta_value "${run_dir}" build_type)" "ASAN"
check "ut build_dir in meta" "$(meta_value "${run_dir}" build_dir)" "${TMP}/home_ut/be/ut_build_ASAN_compile_bench"
check "ut unity setting in meta" "$(meta_value "${run_dir}" enable_unity_build)" "ON"
check "ut PCH setting in meta" "$(meta_value "${run_dir}" enable_be_ut_pch)" "ON"
check "default test unity setting in meta" "$(meta_value "${run_dir}" enable_be_ut_unity)" "ON"
ut_no_unity_dir="$(echo "${ut_state}" | sed -n 5p)"
check "explicit test unity opt-out in meta" "$(meta_value "${ut_no_unity_dir}" enable_be_ut_unity)" "OFF"
check "ut debug info in meta" "$(meta_value "${run_dir}" dev_debug_info)" "line-tables"

python3 - "${ROOT}/compile-bench" "${TMP}" <<'PY' || failures=$((failures + 1))
import importlib.util
import json
import os
import sys

bench_dir, tmp = sys.argv[1], sys.argv[2]
spec = importlib.util.spec_from_file_location("report", os.path.join(bench_dir, "report.py"))
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)
failures = []


def check(label, got, expected):
    ok = got == expected
    print(("  ok   " if ok else "  FAIL ") + label + ("" if ok else ": got {!r}".format(got)))
    if not ok:
        failures.append(label)


print("report.group_keys / area_of on a UT build tree")
ut_unity = "be/ut_build_ASAN_compile_bench/src/storage/CMakeFiles/Storage.dir/Unity/unity_3_cxx.cxx"
check("UT unity TU groups under its module", report.group_keys(ut_unity),
      ("be/src/storage", "be/src/storage"))
check("UT unity TU counts as be/src", report.area_of(ut_unity), "be/src")
test_tu = "be/test/storage/segment/column_reader_test.cpp"
check("be/test TU groups under its test dir", report.group_keys(test_tu),
      ("be/test/storage", "be/test/storage/segment"))
check("be/test TU counts as be/test", report.area_of(test_tu), "be/test")
check("unity tests batch counts as be/test",
      report.area_of("be/ut_build_ASAN/test/CMakeFiles/doris_be_test.dir/Unity/unity_storage.segment_0_cxx.cxx"),
      "be/test")
check("contrib TU", report.area_of("contrib/apache-orc/c++/test/TestReader.cc"), "contrib")
check("contrib source generated in the build tree",
      report.area_of("be/ut_build_ASAN_compile_bench/openblas/interface/CMakeFiles/scopy.c"), "contrib")
check("shared common/cpp TU", report.area_of("common/cpp/aws_sdk.cpp"), "common")
check("generated non-unity source under the src mirror stays other",
      report.area_of("be/ut_build_ASAN/src/gen_cpp/foo.cpp"), "other")
check("generated thrift TU", report.area_of("gensrc/build/gen_cpp/Types_types.cpp"), "gensrc")
check("in-build-tree generated thrift TU",
      report.area_of("be/ut_build_ASAN_compile_bench/gensrc/gen_cpp/Types_types.cpp"), "gensrc")
check("unified root build-tree generated thrift TU",
      report.area_of("build_RELEASE/gensrc/gen_cpp/Types_types.cpp"), "gensrc")
check("unified root build-tree BE unity TU",
      report.group_keys("build_RELEASE/be/src/exec/CMakeFiles/Exec.dir/Unity/unity_1_cxx.cxx"),
      ("be/src/exec", "be/src/exec"))
check("a look-alike root is not be/test", report.group_keys("be/testdata/x.cpp")[0], "be")
check("BE build tree unity is unchanged",
      report.group_keys("be/build_Release_compile_bench/src/exec/CMakeFiles/Exec.dir/Unity/unity_1_cxx.cxx"),
      ("be/src/exec", "be/src/exec"))

print("report.post_link_seconds")
build_dir = os.path.join(tmp, "be/ut_build_ASAN_compile_bench")
link = {"kind": "link", "out": "test/doris_be_test", "cwd": build_dir, "wall_s": 100.0}
edges = {"test/doris_be_test": (5000, 280000), "src/util/libUtil.a": (1000, 2000)}
check("edge minus link wall", report.post_link_seconds([link], edges, build_dir),
      {"test/doris_be_test": 175.0})
moved = dict(link, cwd="/elsewhere")
check("falls back to a unique basename", report.post_link_seconds([moved], edges, build_dir),
      {"test/doris_be_test": 175.0})
check("no edge, no entry", report.post_link_seconds([link], {}, build_dir), {})

print("report.build_report on a UT run")
run_dir = os.path.join(tmp, "run")
os.makedirs(run_dir)
with open(os.path.join(run_dir, "meta.tsv"), "w") as fh:
    fh.write("run_id\tt\nflavor\tbe-ut\ndoris_home\t{}\nbuild_dir\t{}\n".format(tmp, build_dir))
with open(os.path.join(run_dir, "phases.tsv"), "w") as fh:
    fh.write("build\t0\t300000\ntotal\t0\t310000\n")
records = [
    {"kind": "compile", "src": os.path.join(build_dir, ut_unity.split("/", 2)[2]),
     "wall_s": 40.0, "user_s": 38.0, "sys_s": 2.0, "maxrss_mb": 900, "rc": 0},
    {"kind": "compile", "src": os.path.join(tmp, test_tu),
     "wall_s": 20.0, "user_s": 19.0, "sys_s": 1.0, "maxrss_mb": 700, "rc": 0},
    dict(link, maxrss_mb=9000, rc=0, user_s=90.0, sys_s=10.0),
]
with open(os.path.join(run_dir, "compile_log.jsonl"), "w") as fh:
    for record in records:
        fh.write(json.dumps(record) + "\n")
with open(os.path.join(run_dir, "ninja_log.txt"), "w") as fh:
    fh.write("# ninja log v6\n5000\t280000\t0\ttest/doris_be_test\t0\n")
lines, summary = report.build_report(run_dir, None, 10, "ok")
text = "\n".join(lines)
check("flavor is printed", " flavor       : be-ut" in text, True)
check("area section is printed", "Compile time by area" in text, True)
check("post-link steps are printed", "+ post-link steps 2m55s" in text, True)
check("areas in summary", sorted(summary["areas"]), ["be/src", "be/test"])
check("be/test wall in summary", summary["areas"]["be/test"]["sum_tu_wall_s"], 20.0)
check("post-link in summary", summary["links"]["doris_be_test"]["post_link_s"], 175.0)

if failures:
    sys.exit("{} check(s) failed".format(len(failures)))
PY

if [[ "${failures}" -ne 0 ]]; then
    echo "${failures} check group(s) failed"
    exit 1
fi
echo "all checks passed"
