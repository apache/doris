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

# Self-test for build-support/run-be-ut-parallel.py, the parallel runner behind
# run-be-ut.sh --run -j N. It drives the runner with fake_doris_be_test.py, a
# stand-in that speaks gtest's interface and fails, crashes or hangs on request,
# and checks the results, the merged gtest XML, the per-worker isolation, the
# timing history and the memory admission.
#
# Usage:  bash build-support/tests/test-run-be-ut-parallel.sh   # exit 0 = pass

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUNNER="${ROOT}/run-be-ut-parallel.py"
FAKE="${ROOT}/tests/fake_doris_be_test.py"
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

# A repository with a few tracked top-level entries, and the test dir that
# run-be-ut.sh prepares in it.
REPO="${TMP}/repo"
BUILD="${REPO}/be/ut_build_T"
TEST="${BUILD}/test"
mkdir -p "${REPO}/be/dict" "${REPO}/conf"
(
    cd "${REPO}"
    git init -q
    echo dict >be/dict/words
    # shellcheck disable=SC2016 # be.conf keeps the variable reference literally
    echo 'LOG_DIR="${DORIS_HOME}/log/"' >conf/be.conf
    echo readme >README
    git add -A
    git -c user.name=t -c user.email=t@t commit -qm init
)
mkdir -p "${TEST}/conf" "${TEST}/util/test_data" "${TEST}/lib/udf-runtime" "${TEST}/log" "${REPO}/data_test"
cp "${REPO}/conf/be.conf" "${TEST}/conf/"
touch "${TEST}/lib/java-udf.jar"

# What run-be-ut.sh exports before it runs the tests.
export DORIS_HOME="${TEST}//"
export LOG_DIR="${REPO}/log/"
export UDF_RUNTIME_DIR="${TEST}//lib/udf-runtime"
export CLASSPATH="${TEST}//lib//java-udf.jar"
unset GTEST_FILTER GTEST_SHUFFLE GTEST_RANDOM_SEED GTEST_REPEAT

EVENTS="${TMP}/events.jsonl"
XML="${BUILD}/gtest_output/doris_be_test.xml"

# run_runner SPEC JOBS [runner args...]: sets RC; the output goes to last.out.
# A runner still going after RUNNER_LIMIT seconds gets SIGTERM (it then kills its
# test processes and exits with 143), so that a broken runner fails this test
# instead of hanging it.
RUNNER_LIMIT=120
run_runner() {
    printf '%s\n' "$1" >"${TMP}/spec.json"
    local jobs="$2" pid watchdog
    shift 2
    rm -f "${EVENTS}"
    FAKE_GTEST_SPEC="${TMP}/spec.json" python3 "${RUNNER}" --binary "${FAKE}" --jobs "${jobs}" \
        --root "${REPO}" --test-dir "${TEST}/" --output "${XML}" "$@" >"${TMP}/last.out" 2>&1 &
    pid=$!
    (
        sleep "${RUNNER_LIMIT}"
        kill -TERM "${pid}"
    ) 2>/dev/null &
    watchdog=$!
    set +e
    wait "${pid}"
    RC=$?
    pkill -P "${watchdog}"
    wait "${watchdog}"
    set -e
}

# q EXPR: a Python expression over the merged XML, summary.json, the history,
# the fake binary's events and helpers (see below).
cat >"${TMP}/q.py" <<'EOF'
import glob, hashlib, json, os, sys, xml.etree.ElementTree as ET
build, events_path, expr = sys.argv[1:4]
def load(path, f):
    try:
        return f(path)
    except (OSError, ValueError):
        return None
real_build = os.path.realpath(build)
xml = load(os.path.join(build, "gtest_output", "doris_be_test.xml"), lambda p: ET.parse(p).getroot())
summary = load(os.path.join(build, "gtest_output", "parallel", "summary.json"), lambda p: json.load(open(p)))
history = load(os.path.join(build, "ut_timing.json"), lambda p: json.load(open(p))["suites"])
events = load(events_path, lambda p: [json.loads(l) for l in open(p)]) or []
tmp_glob = "/tmp/doris-ut-%s-w*" % hashlib.sha1(build.encode()).hexdigest()[:8]
def status(test):
    suite, name = test.split(".", 1)
    for tc in xml.iter("testcase"):
        if tc.get("classname") == suite and tc.get("name") == name:
            f = tc.find("failure")
            if f is None:
                return "passed"
            m = f.get("message")
            return m.split(":")[0] if m.startswith(("CRASHED", "TIMEOUT", "NOT RUN")) else "failed"
    return "missing"
def intervals(tests):
    starts = {e["test"]: e["t"] for e in events if e["phase"] == "start"}
    ends = {e["test"]: e["t"] for e in events if e["phase"] == "end"}
    return [(starts[t], ends[t]) for t in tests]
def overlap(tests):
    iv = intervals(tests)
    return max(sum(1 for a, b in iv if a <= s < b) for s, _ in iv)
print(eval(expr))
EOF
q() {
    python3 "${TMP}/q.py" "${BUILD}" "${EVENTS}" "$1"
}
# lines LINE_REGEX: distinct lines of the last run's output that match.
lines() {
    { grep "$1" "${TMP}/last.out" || true; } | sort -u | wc -l | tr -d ' '
}

ABC='[["A", ["a1", "a2", "a3"]], ["B", ["b1", "b2"]], ["C", ["c1", "DISABLED_c2"]]]'

echo "first run: no history, every suite in its own process"
run_runner "{\"suites\": ${ABC}, \"tests\": {\"A.a2\": {\"ms\": 200}}, \"events\": \"${EVENTS}\"}" 2
check "exit code" "${RC}" "0"
check "XML tests / failures / disabled" "$(q '(xml.get("tests"), xml.get("failures"), xml.get("disabled"))')" "('7', '0', '1')"
check "one process per suite" "$(q 'summary["processes"]')" "3"
check "history learned time and memory" "$(q 'sorted((k, sorted(v)) for k, v in history.items())')" \
    "[('A', ['rss_mb', 'time']), ('B', ['rss_mb', 'time']), ('C', ['rss_mb', 'time'])]"
check "cwd is the worker's shadow root" \
    "$(q 'all(e["cwd"] == real_build + "/ut_parallel/w" + e["home"].rstrip("/")[-1] for e in events)')" "True"
check "DORIS_HOME is test_w<i> next to test/" \
    "$(q 'set(e["home"][len(build):] for e in events) <= {"/test_w0//", "/test_w1//"}')" "True"
check "DORIS_HOME/../../dict is the same dict" "$(q 'set(e["dict"] for e in events)')" "{'${REPO}/be/dict'}"
check "LOG_DIR and TMPDIR are per worker" \
    "$(q 'all(os.path.realpath(e["log_dir"]) == e["cwd"] + "/log" and e["log_dir"].endswith("/log/") and e["tmpdir"].startswith("/tmp/doris-ut-") and e["tmpdir"].endswith("-w" + e["home"].rstrip("/")[-1] + "/") for e in events)')" "True"
check "each process reports config writes to its own bNNNN.config.tsv next to its log" \
    "$(q 'len({e["config_report"] for e in events}) == len({e["pid"] for e in events}) == 3 and all(os.path.realpath(os.path.dirname(e["config_report"])) == os.path.realpath(os.path.join(build, "gtest_output", "parallel")) and os.path.basename(e["config_report"])[5:] == ".config.tsv" for e in events)')" "True"
check "shadow root links tracked entries only" \
    "$(find "${BUILD}/ut_parallel/w0" -mindepth 1 -maxdepth 1 -exec basename {} \; | LC_ALL=C sort | tr '\n' ' ')" \
    ".git README be conf log ut_dir "
check "Python UDF sockets use the worker TMPDIR" \
    "$(q 'all(e["python_socket_dir"] == e["tmpdir"].rstrip("/") for e in events)')" "True"
check "per-worker TMPDIRs are removed at the end" "$(q 'glob.glob(tmp_glob)')" "[]"

echo "second run: history packs the small suites into one process"
run_runner "{\"suites\": ${ABC}, \"events\": \"${EVENTS}\"}" 2
check "exit code" "${RC}" "0"
check "one process" "$(q 'summary["processes"]')" "1"
check "whole suites are passed as globs" "$(q 'events[0]["gtest_filter"]')" "A.*:B.*:C.*"
check "XML tests" "$(q 'xml.get("tests")')" "7"

echo "failures, crashes and hangs are pinned to the test, and the rest still runs"
cat >"${BUILD}/ut_timing.json" <<EOF
{"version": 1, "suites": {"P": {"time": 0.1, "rss_mb": 100}, "Q": {"time": 0.1, "rss_mb": 100},
 "R": {"time": 0.1, "rss_mb": 100}, "S": {"time": 0.1, "rss_mb": 100}, "T": {"time": 0.1, "rss_mb": 100},
 "U": {"time": 0.1, "rss_mb": 100}}}
EOF
run_runner "{\"suites\": [[\"P\", [\"p1\", \"p2\", \"p3\"]], [\"Q\", [\"q1\", \"q2\", \"q3\"]], [\"R\", [\"r1\", \"r2\"]],
            [\"S\", [\"s1\", \"s2\"]], [\"T\", [\"t1\", \"t2\"]], [\"U\", [\"u1\"]]],
            \"tests\": {\"P.p2\": {\"fail\": true}, \"Q.q2\": {\"crash\": true}, \"R.r1\": {\"hang\": true},
                        \"T.t1\": {\"abort_hang\": true}},
            \"setup_crash\": [\"S\"], \"events\": \"${EVENTS}\"}" 2 --test-timeout 2
check "exit code" "${RC}" "1"
check "statuses" "$(q '[status(t) for t in ("P.p1", "P.p2", "P.p3", "Q.q1", "Q.q2", "Q.q3", "R.r1", "R.r2", "S.s1", "S.s2", "T.t1", "T.t2", "U.u1")]')" \
    "['passed', 'failed', 'passed', 'passed', 'CRASHED', 'passed', 'TIMEOUT', 'passed', 'CRASHED', 'CRASHED', 'CRASHED', 'passed', 'passed']"
check "XML tests / failures" "$(q '(xml.get("tests"), xml.get("failures"))')" "('13', '6')"
check "a failure taken from the log keeps its text, minus what XML cannot hold" \
    "$(q '[f.text.count("Error occurred"), f.text.count(chr(27))] if (f := [tc for tc in xml.iter("testcase") if tc.get("name") == "p2"][0].find("failure")) is not None else None')" "[1, 0]"
check "crash signature in the report" \
    "$(lines '^\[  CRASHED \] Q.q2: ERROR: AddressSanitizer: heap-buffer-overflow')" "1"
check "set-up crash names the suite" "$(lines '^\[  CRASHED \] S.s1: in the set-up of S')" "1"
check "hang reported as a timeout" "$(lines '^\[  TIMEOUT \] R.r1: no progress for 2 s')" "1"
check "hang after an ASAN abort" "$(lines '^\[  CRASHED \] T.t1: ERROR: AddressSanitizer: stack-overflow in T.t1 (hung after an abort, killed)')" "1"
check "the rest of each process ran again" "$(q 'summary["retried"] >= 4')" "True"
check "history: complete suites get their time" "$(q '(history["P"]["time"] < 0.1, history["U"]["time"])')" "(True, 0.5)"
check "history: suites with a crash keep theirs" "$(q '[history[s]["time"] for s in "QRST"]')" "[0.1, 0.1, 0.1, 0.1]"

echo "a process that fails after its tests finished"
run_runner "{\"suites\": [[\"A\", [\"a1\"]], [\"B\", [\"b1\"]]], \"exit_code\": 23, \"events\": \"${EVENTS}\"}" 2
check "exit code" "${RC}" "1"
check "tests passed" "$(q '[status(t) for t in ("A.a1", "B.b1")]')" "['passed', 'passed']"
check "error per process" "$(lines '^\[  ERROR   \] b000[12] exited with exit code 23 after its tests finished: ERROR: LeakSanitizer')" "2"

echo "a process whose tests left config that no declaration covers fails the run"
rm -f "${BUILD}/ut_timing.json"
CONFIG_SPEC="{\"suites\": [[\"A\", [\"a1\"]], [\"B\", [\"b1\"]]], \"tests\": {\"B.b1\": {\"fail\": true}}, \"config_writes\": [\"config_write test x\"], \"events\": \"${EVENTS}\"}"
run_runner "${CONFIG_SPEC}" 2
check "exit code" "${RC}" "1"
check "tests" "$(q '[status(t) for t in ("A.a1", "B.b1")]')" "['passed', 'failed']"
check "an error per process, a failed test or not" \
    "$(lines '^\[  ERROR   \] b000[12] left config that no declaration covers: 1 write in .*/b000[12]\.config\.tsv')" "2"
DORIS_UT_CONFIG_STRICT=0 run_runner "${CONFIG_SPEC/\"fail\": true/\"ms\": 1}" 2
check "DORIS_UT_CONFIG_STRICT=0: exit code" "${RC}" "0"
check "DORIS_UT_CONFIG_STRICT=0: no error" "$(lines 'ERROR')" "0"
DORIS_UT_CONFIG_STRICT=0 run_runner "${CONFIG_SPEC}" 2
check "DORIS_UT_CONFIG_STRICT=0: a failed test still fails the run" "${RC}" "1"
check "DORIS_UT_CONFIG_STRICT=0: no process error for config writes" "$(lines 'left config that no declaration covers')" "0"

echo "a binary that dies at start-up stops the run"
rm -f "${BUILD}/ut_timing.json"
run_runner "{\"suites\": [[\"A\", [\"a1\"]], [\"B\", [\"b1\"]], [\"C\", [\"c1\"]], [\"D\", [\"d1\"]]], \"startup_crash\": true}" 2
check "exit code" "${RC}" "1"
check "aborted" "$(lines '^\[  ABORT   \] 3 processes died before running a test')" "1"
check "nothing ran" "$(q 'sorted(set(status(t) for t in ("A.a1", "B.b1", "C.c1", "D.d1")))')" "['NOT RUN']"

echo "a user filter selects tests by name and leaves the history alone"
run_runner "{\"suites\": ${ABC}, \"events\": \"${EVENTS}\"}" 2
cp "${BUILD}/ut_timing.json" "${TMP}/history.before"
run_runner "{\"suites\": ${ABC}, \"events\": \"${EVENTS}\"}" 2 --filter 'A.a1:A.a3:B.*'
check "exit code" "${RC}" "0"
check "selected tests" "$(q 'sorted(e["test"] for e in events if e["phase"] == "end")')" "['A.a1', 'A.a3', 'B.b1', 'B.b2']"
check "names, not globs" "$(q 'events[0]["gtest_filter"]')" "A.a1:A.a3:B.b1:B.b2"
check "history unchanged" "$(cmp -s "${TMP}/history.before" "${BUILD}/ut_timing.json" && echo same)" "same"
run_runner "{\"suites\": ${ABC}, \"events\": \"${EVENTS}\"}" 2 --filter 'Nope.*'
check "a filter that selects nothing is not an error" "${RC}" "0"
check "empty XML" "$(q 'xml.get("tests")')" "0"
check "history still unchanged" "$(cmp -s "${TMP}/history.before" "${BUILD}/ut_timing.json" && echo same)" "same"

echo "memory admission"
XYZ='[["X", ["x1"]], ["Y", ["y1"]], ["Z", ["z1"]]]'
SLOW='{"X.x1": {"ms": 600}, "Y.y1": {"ms": 600}, "Z.z1": {"ms": 600}}'
BIG='{"version": 1, "suites": {"X": {"time": 0.6, "rss_mb": 2500}, "Y": {"time": 0.6, "rss_mb": 2500}, "Z": {"time": 0.6, "rss_mb": 2500}}}'
echo "${BIG}" >"${BUILD}/ut_timing.json"
run_runner "{\"suites\": ${XYZ}, \"tests\": ${SLOW}, \"events\": \"${EVENTS}\"}" 3 --memory-budget-mb 3000
check "exit code" "${RC}" "0"
check "big suites one at a time within the budget" "$(q 'overlap(["X.x1", "Y.y1", "Z.z1"])')" "1"
echo "${BIG}" >"${BUILD}/ut_timing.json"
run_runner "{\"suites\": ${XYZ}, \"tests\": ${SLOW}, \"events\": \"${EVENTS}\"}" 3 --memory-budget-mb 100000
check "side by side when they fit" "$(q 'overlap(["X.x1", "Y.y1", "Z.z1"]) >= 2')" "True"

echo "an internal error stops the run instead of hanging it"
run_runner "{\"suites\": ${ABC}, \"bad_xml_time\": true}" 2
check "exit code" "${RC}" "1"
check "aborted with the traceback" "$(lines '^\[  ABORT   \] internal error in run-be-ut-parallel.py')" "1"
check "the error is in the output" "$(lines '^ValueError: could not convert string to float')" "1"

echo "GTEST_SHUFFLE shuffles the queue too"
GTEST_SHUFFLE=1 GTEST_RANDOM_SEED=7 run_runner "{\"suites\": ${ABC}, \"events\": \"${EVENTS}\"}" 2
check "exit code" "${RC}" "0"
check "seed printed" "$(lines 'random order, seed 7')" "1"

echo "Ctrl-C stops the run and its processes"
printf '%s\n' "{\"suites\": [[\"H\", [\"h1\"]]], \"tests\": {\"H.h1\": {\"hang\": true}}, \"events\": \"${EVENTS}\"}" >"${TMP}/spec.json"
rm -f "${EVENTS}"
FAKE_GTEST_SPEC="${TMP}/spec.json" python3 "${RUNNER}" --binary "${FAKE}" --jobs 2 --root "${REPO}" \
    --test-dir "${TEST}/" --output "${XML}" >"${TMP}/last.out" 2>&1 &
runner_pid=$!
for _ in $(seq 1 100); do
    [[ -s "${EVENTS}" ]] && break
    sleep 0.1
done
kill -INT "${runner_pid}"
set +e
wait "${runner_pid}"
RC=$?
set -e
check "exit code" "${RC}" "130"
check "reported" "$(lines '^\[  ABORT   \] interrupted by SIGINT')" "1"
check "test process killed" "$(q 'events[0]["pid"]' | xargs -I{} sh -c 'kill -0 {} 2>/dev/null && echo alive || echo gone')" "gone"

if [[ "${failures}" -ne 0 ]]; then
    echo "${failures} check(s) failed"
    exit 1
fi
echo "all checks passed"
