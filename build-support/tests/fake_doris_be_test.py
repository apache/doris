#!/usr/bin/env python3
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
"""A stand-in for doris_be_test, for test-run-be-ut-parallel.sh.

Speaks the part of gtest's interface that run-be-ut-parallel.py uses:
--gtest_list_tests, --gtest_filter / GTEST_FILTER, --gtest_output=xml:PATH, the
console lines, and the exit code. FAKE_GTEST_SPEC names a JSON file:

  {"suites": [["Suite", ["test", "DISABLED_test", ...]], ...],
   "tests": {"Suite.test": {"ms": 100, "fail": true, "crash": true, "hang": true,
                            "abort_hang": true}},
   "setup_crash": ["Suite"],        # dies after printing the suite header
   "startup_crash": false,          # dies before running anything
   "exit_code": 0,                  # exit code after a finished run
   "config_writes": ["line", ...],  # config report lines: written to DORIS_UT_CONFIG_REPORT;
                                    # the run then exits with 1 unless DORIS_UT_CONFIG_STRICT=0
   "bad_xml_time": false,           # writes time="x" into the XML (the runner cannot read it)
   "events": "/path/events.jsonl"}  # one line per test: process, environment, times
"""

import fnmatch
import json
import os
import sys
import time
from xml.sax.saxutils import quoteattr


def matches(name, gtest_filter):
    positive, _, negative = gtest_filter.partition("-")
    pos = [p for p in positive.split(":") if p] or ["*"]
    neg = [p for p in negative.split(":") if p]
    return (any(fnmatch.fnmatchcase(name, p) for p in pos)
            and not any(fnmatch.fnmatchcase(name, p) for p in neg))


def disabled(suite, test):
    return any(fnmatch.fnmatchcase(n, p) for n in (suite, test) for p in ("DISABLED_*", "*/DISABLED_*"))


def say(line):
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


def crash(signature):
    say("==%d==ERROR: AddressSanitizer: %s" % (os.getpid(), signature))
    say("SUMMARY: AddressSanitizer: %s" % signature)
    say("==%d==ABORTING" % os.getpid())
    os.abort()


def main():
    with open(os.environ["FAKE_GTEST_SPEC"]) as f:
        spec = json.load(f)
    gtest_filter = os.environ.get("GTEST_FILTER", "*")
    xml_path = None
    list_only = False
    for arg in sys.argv[1:]:
        if arg == "--gtest_list_tests":
            list_only = True
        elif arg.startswith("--gtest_filter="):
            gtest_filter = arg.split("=", 1)[1]
        elif arg.startswith("--gtest_output=xml:"):
            xml_path = arg.split(":", 1)[1]
    selected = []
    for suite, tests in spec["suites"]:
        chosen = [t for t in tests if matches("%s.%s" % (suite, t), gtest_filter)]
        if chosen:
            selected.append((suite, chosen))
    if list_only:
        for suite, tests in selected:
            say(suite + ".")
            for t in tests:
                say("  " + t)
        return 0
    if spec.get("startup_crash"):
        crash("SEGV on unknown address 0x000000000048 during start-up")

    events = spec.get("events")
    behaviors = spec.get("tests", {})
    home = os.environ.get("DORIS_HOME", "")
    common = dict(pid=os.getpid(), cwd=os.getcwd(), home=home, tmpdir=os.environ.get("TMPDIR"),
                  log_dir=os.environ.get("LOG_DIR"), dict=os.path.normpath(home + "../../dict"),
                  gtest_filter=gtest_filter,
                  python_socket_dir=os.environ.get("DORIS_BE_UT_PYTHON_SOCKET_DIR"),
                  config_report=os.environ.get("DORIS_UT_CONFIG_REPORT"))

    def event(**kw):
        if events:
            with open(events, "a") as f:
                f.write(json.dumps(dict(common, **kw)) + "\n")

    run = [(s, [t for t in ts if not disabled(s, t)]) for s, ts in selected]
    run = [(s, ts) for s, ts in run if ts]
    n_tests = sum(len(ts) for _, ts in run)
    say("[==========] Running %d tests from %d test suites." % (n_tests, len(run)))
    say("[----------] Global test environment set-up.")
    failed, cases, t_begin = [], {}, time.time()
    for suite, tests in run:
        say("[----------] %d tests from %s" % (len(tests), suite))
        if suite in spec.get("setup_crash", []):
            crash("heap-use-after-free in %s::SetUpTestSuite" % suite)
        suite_begin = time.time()
        for t in tests:
            name = "%s.%s" % (suite, t)
            b = behaviors.get(name, {})
            say("[ RUN      ] " + name)
            start = time.time()
            event(test=name, phase="start", t=start)
            if b.get("crash"):
                crash("heap-buffer-overflow on address 0x602000000010 in %s" % name)
            if b.get("abort_hang"):
                say("==%d==ERROR: AddressSanitizer: stack-overflow in %s" % (os.getpid(), name))
                say("==%d==ABORTING" % os.getpid())
                time.sleep(3600)
            if b.get("hang"):
                time.sleep(3600)
            time.sleep(b.get("ms", 0) / 1000.0)
            ms = int((time.time() - start) * 1000)
            event(test=name, phase="end", t=time.time())
            if b.get("fail"):
                say("fake_test.cpp:%d: Failure\nExpected equality of these values: 1 and 2" % len(cases))
                # doris_be_test's TestListener prints this, in color, after every failure.
                say("\033[35mError occurred in 0-th test case's row -1\n\033[0m")
                say("[  FAILED  ] %s (%d ms)" % (name, ms))
                failed.append(name)
            else:
                say("[       OK ] %s (%d ms)" % (name, ms))
            cases[name] = (ms, b.get("fail", False))
        say("[----------] %d tests from %s (%d ms total)" % (
            len(tests), suite, int((time.time() - suite_begin) * 1000)))
        say("")
    say("[----------] Global test environment tear-down")
    say("[==========] %d tests from %d test suites ran. (%d ms total)" % (
        n_tests, len(run), int((time.time() - t_begin) * 1000)))
    say("[  PASSED  ] %d tests." % (n_tests - len(failed)))
    if failed:
        say("[  FAILED  ] %d tests, listed below:" % len(failed))
        for name in failed:
            say("[  FAILED  ] " + name)
    if xml_path:
        with open(xml_path, "w") as f:
            f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
            f.write('<testsuites tests="%d" failures="%d" disabled="0" errors="0" time="0" '
                    'timestamp="2026-01-01T00:00:00.000" name="AllTests">\n' % (n_tests, len(failed)))
            for suite, tests in selected:
                f.write('  <testsuite name=%s tests="%d" failures="0" disabled="0" skipped="0" errors="0" '
                        'time="0.5" timestamp="2026-01-01T00:00:00.000">\n' % (quoteattr(suite), len(tests)))
                for t in tests:
                    name = "%s.%s" % (suite, t)
                    if disabled(suite, t):
                        f.write('    <testcase name=%s status="notrun" result="suppressed" time="0" '
                                'classname=%s />\n' % (quoteattr(t), quoteattr(suite)))
                        continue
                    ms, bad = cases[name]
                    seconds = "x" if spec.get("bad_xml_time") else "%.3f" % (ms / 1000.0)
                    f.write('    <testcase name=%s status="run" result="completed" time="%s" classname=%s'
                            % (quoteattr(t), seconds, quoteattr(suite)))
                    if bad:
                        f.write('>\n      <failure message="fake_test.cpp&#x0A;Expected equality" type="">'
                                '<![CDATA[fake_test.cpp\nExpected equality]]></failure>\n    </testcase>\n')
                    else:
                        f.write(' />\n')
                f.write('  </testsuite>\n')
            f.write('</testsuites>\n')
    writes = spec.get("config_writes", [])
    if writes and os.environ.get("DORIS_UT_CONFIG_REPORT"):
        with open(os.environ["DORIS_UT_CONFIG_REPORT"], "w") as f:
            f.write("".join(line + "\n" for line in writes))
    if spec.get("exit_code"):
        say("==%d==ERROR: LeakSanitizer: detected memory leaks" % os.getpid())
        return spec["exit_code"]
    if writes and os.environ.get("DORIS_UT_CONFIG_STRICT", "") != "0":
        return 1
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
