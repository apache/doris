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
"""Run the BE unit tests as several concurrent doris_be_test processes.

run-be-ut.sh --run -j N (N > 1) prepares the environment as for a serial run and
then hands the test binary to this script.

Scheduling. The tests are listed with --gtest_list_tests. The unit of work is a
test suite, so that what SetUpTestSuite builds stays in one process. Suites are
packed into batches of 5-60 s of expected test time, longest first; each batch is
one process that gets its suites through GTEST_FILTER. N workers take batches from
one queue, and the batches shrink as the queue drains so that the workers finish
together.

Isolation. Most tests write below the current directory or DORIS_HOME, so every
worker gets its own: a shadow root <build>/ut_parallel/w<i>/ (the cwd: links to the
repository's tracked top-level entries, plus a private ut_dir/ and log/), a
DORIS_HOME <build>/test_w<i>/ at the same depth as <build>/test/ (tests reach
DORIS_HOME/../../dict), and a TMPDIR under /tmp (unix socket paths have a length
limit).

Crashes and hangs. A batch process that dies, or makes no progress for
--test-timeout seconds (no test or suite starting or ending), is killed; the test
it was in is reported as CRASHED or TIMEOUT, and the tests of the batch that have
not run yet are queued again.

Memory. Some suites need several GB, and a suite's peak can only be measured when
it runs alone. Suites without such a measurement run alone (the first run of a
build directory learns them all), suites of 2 GB or more always do, and a batch
starts only while the estimated memory of the running batches and its own fits in
80% of the memory that was available at the start (it always starts when nothing
else runs). Times and peaks are kept in <build>/ut_timing.json; filtered runs read
it but do not update it.

Output: the merged gtest XML at --output; per-batch logs and gtest XML,
batches.tsv and summary.json in parallel/ next to it. The exit code is 1 when a
test failed, crashed, timed out or did not run, or a process failed outside a test.
"""

import argparse
import collections
import datetime
import fnmatch
import hashlib
import json
import os
import random
import re
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time
import traceback
import xml.etree.ElementTree as ET
from pathlib import Path

MIN_BATCH_S = 5.0  # a process start costs ~1.5 s; smaller batches are not worth one
MAX_BATCH_S = 60.0  # a process gains ~10 MB of RSS per second of test time
BATCH_SHARE = 2  # target batch time = what is left / (BATCH_SHARE * workers)
SOLO_RSS_MB = 2048  # suites that need this much run alone
UNKNOWN_RSS_MB = 1024  # admission estimate for a suite never measured alone
RSS_GROWTH_MB_PER_S = 10
STALE_RSS_MARGIN_MB = 2048  # a batch this far over its estimate re-measures its suites
MEMORY_BUDGET_SHARE = 0.8
MAX_FILTER_BYTES = 100000  # Linux limits a single environment string to 128 KiB
ABORT_HANG_S = 60  # macOS crash reporting can keep an aborted process alive
STARTUP_FAILURE_LIMIT = 3
PROGRESS_EVERY_S = 30
MONITOR_TICK_S = 1.0
HISTORY_VERSION = 1
OUTPUT_LINES_KEPT = 400

RUN_RE = re.compile(r"^\[ RUN      \] (\S+)$")
END_RE = re.compile(r"^\[ +(OK|FAILED|SKIPPED) +\] (\S+?)(?:, where .*?)?(?: \((\d+) ms\))?$")
SUITE_END_RE = re.compile(r"^\[----------\] \d+ tests? from (\S+?) \((\d+) ms total\)$")
SUITE_START_RE = re.compile(r"^\[----------\] \d+ tests? from (\S+?)(?:, where .*)?$")
RAN_RE = re.compile(r"^\[==========\] \d+ tests? from \d+ test suites? ran\. \(\d+ ms total\)")
SIGNATURE_RES = [re.compile(p) for p in (
    r"ERROR: AddressSanitizer: .*", r"ERROR: LeakSanitizer: .*", r"SUMMARY: \w+Sanitizer: .*",
    r"runtime error: .*", r"Check failed: .*", r"\*\*\* SIG\w+ .*", r"\*\*\* Aborted at .*",
    r"terminate called .*", r"libc\+\+abi: .*", r"^F\d{4} .*", r"Assertion failed: .*")]
DISABLED_PATTERNS = ("DISABLED_*", "*/DISABLED_*")  # gtest's kDisableTestFilter

PASSED, FAILED, SKIPPED = "passed", "failed", "skipped"
CRASHED, TIMEOUT, NOT_RUN = "crashed", "timeout", "not run"
NOT_PASSED = (FAILED, CRASHED, TIMEOUT, NOT_RUN)
TAGS = {PASSED: "PASSED", FAILED: "FAILED", SKIPPED: "SKIPPED", CRASHED: "CRASHED",
        TIMEOUT: "TIMEOUT", NOT_RUN: "NOT RUN"}

PRINT_LOCK = threading.Lock()


def say(msg):
    with PRINT_LOCK:
        print(msg, flush=True)


def tagged(tag, msg):
    return "[  %-7s ] %s" % (tag, msg)


class RunnerError(Exception):
    pass


def env_flag(env, name):
    """gtest reads a boolean environment variable as true unless it is "0"."""
    value = env.get(name)
    return value is not None and value != "0"


def exit_code(status):
    return -os.WTERMSIG(status) if os.WIFSIGNALED(status) else os.WEXITSTATUS(status)


def describe_exit(rc):
    if rc < 0:
        try:
            return signal.Signals(-rc).name
        except ValueError:
            return "signal %d" % -rc
    return "exit code %d" % rc


def gtest_timestamp(epoch):
    return datetime.datetime.fromtimestamp(epoch).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]


# Characters XML 1.0 cannot hold: control characters other than tab, newline and carriage return,
# lone surrogates, U+FFFE and U+FFFF. ElementTree writes them as they are, and the file no longer
# parses; gtest leaves them out of its own XML (RemoveInvalidXmlCharacters).
NOT_XML = re.compile("[^\t\n\r\x20-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")


def xml_text(text):
    """Text from a test's log, for the XML: test output carries terminal color codes, for one."""
    return NOT_XML.sub("", text)


def suite_of(test):
    return test.split(".", 1)[0]


def indent(elem, level=0):
    """Re-indents elements gathered from several files (ET.indent needs Python 3.9)."""
    pad = "\n" + "  " * level
    if len(elem):
        if not elem.text or not elem.text.strip():
            elem.text = pad + "  "
        for child in elem:
            indent(child, level + 1)
        child.tail = pad
    if level and (not elem.tail or not elem.tail.strip()):
        elem.tail = pad


# ------------------------------------------------------------------ environment

def available_memory_mb():
    """Memory a new process can get without swapping, or None when unknown."""
    try:
        if sys.platform == "darwin":
            out = subprocess.run(["vm_stat"], stdout=subprocess.PIPE, universal_newlines=True,
                                 check=True).stdout
            page = int(re.search(r"page size of (\d+) bytes", out).group(1))
            pages = sum(int(re.search(key + r":\s+(\d+)", out).group(1))
                        for key in ("Pages free", "Pages inactive", "Pages speculative"))
            return pages * page / 2**20
        with open("/proc/meminfo") as f:
            avail = int(re.search(r"^MemAvailable:\s+(\d+) kB", f.read(), re.M).group(1)) / 1024
        for limit_file, usage_file in (("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory.current"),
                                       ("/sys/fs/cgroup/memory/memory.limit_in_bytes",
                                        "/sys/fs/cgroup/memory/memory.usage_in_bytes")):
            try:
                with open(limit_file) as f:
                    limit = f.read().strip()
                with open(usage_file) as f:
                    usage = int(f.read().strip())
            except OSError:
                continue
            if limit.isdigit():
                avail = min(avail, (int(limit) - usage) / 2**20)
        return avail
    except (OSError, AttributeError, ValueError, subprocess.CalledProcessError):
        return None


def sample_rss_mb(pids):
    if not pids:
        return {}
    out = subprocess.run(["ps", "-o", "pid=,rss=", "-p", ",".join(str(p) for p in pids)],
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                         universal_newlines=True).stdout
    rss = {}
    for line in out.split("\n"):
        fields = line.split()
        if len(fields) == 2 and fields[0].isdigit() and fields[1].isdigit():
            rss[int(fields[0])] = int(fields[1]) / 1024
    return rss


class Layout:
    """Where each worker runs (see the module doc)."""

    def __init__(self, root, test_dir):
        # Not resolved: the environment run-be-ut.sh built names these paths as given.
        self.root = Path(os.path.normpath(root))
        self.test_dir = Path(os.path.normpath(test_dir))
        self.build_dir = self.test_dir.parent
        self.work_dir = self.build_dir / "ut_parallel"
        tag = hashlib.sha1(str(self.build_dir).encode()).hexdigest()[:8]
        self.tmp_prefix = "doris-ut-%s-w" % tag

    def home(self, i):
        return self.build_dir / ("test_w%d" % i)

    def cwd(self, i):
        return self.work_dir / ("w%d" % i)

    def tmp(self, i):
        return Path("/tmp") / ("%s%d" % (self.tmp_prefix, i))

    def clean(self):
        """Removes the worker directories of earlier runs, whatever their -j was."""
        for path in list(self.build_dir.glob("test_w*")) + list(Path("/tmp").glob(self.tmp_prefix + "*")):
            shutil.rmtree(str(path), ignore_errors=True)
        shutil.rmtree(str(self.work_dir), ignore_errors=True)

    def tracked_entries(self):
        out = subprocess.run(["git", "-C", str(self.root), "ls-tree", "--name-only", "HEAD"],
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        if out.returncode != 0:
            raise RunnerError("cannot list the repository's top-level entries (git ls-tree: %s); "
                              "-j 1 runs the tests in one process without it" % out.stderr.strip())
        # Only tracked entries: what tests create at the top of the cwd (data_test/,
        # lru_cache_test/, ...) has to land in the worker's own directory.
        return sorted(set(n for n in out.stdout.split("\n") if n) | {".git"})

    def make(self, i, entries):
        home, cwd, tmp = self.home(i), self.cwd(i), self.tmp(i)
        for path in (home, cwd, tmp):
            shutil.rmtree(str(path), ignore_errors=True)
        home.mkdir(parents=True)
        # set_config(..., persist=true) writes conf/be_custom.conf: a copy per worker.
        shutil.copytree(str(self.test_dir / "conf"), str(home / "conf"))
        shutil.copytree(str(self.test_dir / "util"), str(home / "util"), symlinks=True)
        (home / "lib").mkdir()
        for entry in (self.test_dir / "lib").iterdir():
            if entry.name != "udf-runtime":
                (home / "lib" / entry.name).symlink_to(entry)
        (home / "lib" / "udf-runtime").mkdir()
        (home / "log").mkdir()
        for dso in list(self.test_dir.glob("*.so*")) + list(self.test_dir.glob("*.dylib")):
            (home / dso.name).symlink_to(dso)
        cwd.mkdir(parents=True)
        for name in entries:
            if os.path.lexists(str(self.root / name)):
                (cwd / name).symlink_to(self.root / name)
        (cwd / "ut_dir").mkdir()
        (cwd / "ut_dir" / "tmp_file").touch()
        (cwd / "log").mkdir()
        tmp.mkdir(parents=True)

    def env(self, base, i):
        home, cwd = str(self.home(i)), str(self.cwd(i))
        test_re = re.compile(re.escape(str(self.test_dir)) + r"(?=/|:|$)")
        log_re = re.compile(re.escape(str(self.root / "log")) + r"(?=/|:|$)")
        env = {k: log_re.sub(cwd + "/log", test_re.sub(home, v)) for k, v in base.items()}
        env["LOG_DIR"] = cwd + "/log/"
        env["TMPDIR"] = str(self.tmp(i)) + "/"
        env["DORIS_BE_UT_PYTHON_SOCKET_DIR"] = str(self.tmp(i))
        env["PWD"] = cwd
        # SIP drops DYLD_* when a protected binary such as /usr/bin/python3 starts;
        # run-be-ut.sh hands the library path (libjvm) over under another name.
        dyld = env.pop("DORIS_BE_UT_DYLD_LIBRARY_PATH", None)
        if dyld:
            env["DYLD_LIBRARY_PATH"] = dyld
        env.pop("GTEST_FILTER", None)
        env.pop("GTEST_OUTPUT", None)
        return env


def list_tests(binary, env, cwd, gtest_filter, run_disabled):
    cmd = [binary, "--gtest_list_tests"]
    if gtest_filter:
        cmd.append("--gtest_filter=" + gtest_filter)
    try:
        out = subprocess.run(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except OSError as e:
        raise RunnerError("cannot run %s: %s" % (binary, e))
    text = out.stdout.decode("utf-8", "replace")
    if out.returncode != 0:
        raise RunnerError("listing the tests failed (%s):\n%s" % (
            describe_exit(out.returncode), (text + out.stderr.decode("utf-8", "replace"))[-4000:]))
    suites, current = [], None
    for line in text.split("\n"):
        m = re.match(r"^(\S+)\.(\s+#.*)?$", line)
        if m:
            current = (m.group(1), [])
            suites.append(current)
            continue
        m = re.match(r"^  (\S+)(\s+#.*)?$", line)
        if m and current is not None:
            current[1].append(m.group(1))

    def disabled(name):
        return any(fnmatch.fnmatchcase(name, p) for p in DISABLED_PATTERNS)

    result = []
    for suite, tests in suites:
        if not run_disabled:
            tests = [] if disabled(suite) else [t for t in tests if not disabled(t)]
        if tests:
            result.append((suite, tests))
    return result


# ------------------------------------------------------------------ history

def load_history(path):
    try:
        with open(str(path)) as f:
            data = json.load(f)
        if data.get("version") == HISTORY_VERSION:
            return data["suites"]
    except (OSError, ValueError, KeyError, AttributeError):
        pass
    return {}


def save_history(path, suites):
    tmp = Path(str(path) + ".tmp")
    with open(str(tmp), "w") as f:
        json.dump({"version": HISTORY_VERSION, "suites": suites}, f, indent=0, sort_keys=True)
    os.replace(str(tmp), str(path))


# ------------------------------------------------------------------ log parsing

class LogState:
    """Follows one batch's console output; fed while the process runs."""

    def __init__(self, now):
        self.current = None  # test that started and has not ended
        self.current_line = 0
        self.suite = None  # suite whose header was printed and footer not yet
        self.started = False  # some suite or test started
        self.outcomes = collections.OrderedDict()  # test -> (status, ms, line of its RUN)
        self.suite_ms = {}  # suite -> the "(N ms total)" of its footer
        self.texts = {}  # failed test -> its output
        self.capture = []  # output since the last RUN line
        self.finished = False  # gtest printed its final summary
        self.signature = ""
        self.aborting = False
        self.last_event = now
        self.last_output = now
        self.lines = 0
        self._rest = b""

    def feed(self, data, now):
        if not data:
            return
        self.last_output = now
        lines = (self._rest + data).split(b"\n")
        self._rest = lines.pop()
        for raw in lines:
            self._line(raw.rstrip(b"\r").decode("utf-8", "replace"), now)

    def close(self, now):
        if self._rest:
            self._line(self._rest.decode("utf-8", "replace"), now)
            self._rest = b""

    def _line(self, line, now):
        self.lines += 1
        if not self.finished:
            m = RUN_RE.match(line)
            if m:
                self.current, self.current_line = m.group(1), self.lines
                self.capture, self.signature = [], ""
                self.started, self.last_event = True, now
                return
            m = END_RE.match(line)
            if m and m.group(2) == self.current:
                status = {"OK": PASSED, "FAILED": FAILED, "SKIPPED": SKIPPED}[m.group(1)]
                self.outcomes[self.current] = (status, int(m.group(3) or 0), self.current_line)
                if status == FAILED:
                    self.texts[self.current] = "\n".join(self.capture)
                self.current, self.last_event = None, now
                return
            m = SUITE_END_RE.match(line)
            if m:
                self.suite_ms[m.group(1)] = int(m.group(2))
                self.suite, self.last_event = None, now
                return
            m = SUITE_START_RE.match(line)
            if m:
                self.suite, self.started, self.last_event = m.group(1), True, now
                return
            if RAN_RE.match(line):
                self.finished, self.last_event = True, now
                return
        if len(self.capture) < OUTPUT_LINES_KEPT:
            self.capture.append(line)
        if not self.signature:
            for r in SIGNATURE_RES:
                s = r.search(line)
                if s:
                    self.signature = s.group(0)[:300]
                    break
        if "==ABORTING" in line:
            self.aborting = True


# ------------------------------------------------------------------ batches

class Suite:
    def __init__(self, name, tests, est_s, rss_mb):
        self.name = name
        self.tests = tests
        self.est_s = est_s
        self.rss_mb = rss_mb  # peak when it ran alone; None when never measured

    def solo(self):
        return self.rss_mb is None or self.rss_mb >= SOLO_RSS_MB

    def rss_estimate(self):
        return UNKNOWN_RSS_MB if self.rss_mb is None else self.rss_mb


class Batch:
    """One process: whole suites, or what is left of them after a crash."""

    def __init__(self, seq, units, use_globs, out_dir, parent=None):
        self.seq = seq
        self.name = "b%04d" % seq
        self.units = units  # [(Suite, test names, or None for all of them)]
        self.log = out_dir / (self.name + ".log")
        self.xml = out_dir / (self.name + ".xml")
        # Config the process's tests wrote outside their declarations (be/test/testutil/test_config.h).
        self.config_report = out_dir / (self.name + ".config.tsv")
        self.expected, parts = [], []
        for suite, tests in units:
            names = ["%s.%s" % (suite.name, t) for t in (tests or suite.tests)]
            self.expected += names
            parts += [suite.name + ".*"] if tests is None and use_globs else names
        self.filter = ":".join(parts)
        self.est_s = sum(s.est_s * (len(t) / len(s.tests) if t else 1) for s, t in units)
        self.est_rss = max(s.rss_estimate() for s, _ in units)
        if len(units) > 1:
            self.est_rss += RSS_GROWTH_MB_PER_S * self.est_s
        self.parent = parent.name if parent else ""
        self.unattributed = parent.unattributed if parent else 0  # deaths outside a test so far
        self.worker = self.pid = self.start = self.end = self.rc = self.maxrss_mb = None
        self.cur_rss = 0.0
        self.reaped = False
        self.killed = ""
        self.error = ""
        self.state = None
        self.log_file = None
        self.lock = threading.Lock()

    def config_writes(self):
        """The lines of the process's config report (none if it wrote no report)."""
        try:
            return [line for line in self.config_report.read_text(errors="replace").splitlines()
                    if line]
        except OSError:
            return []


class Result:
    def __init__(self, test, status, seconds, batch, line=0, message="", text="", element=None):
        self.test = test
        self.suite = suite_of(test)
        self.status = status
        self.seconds = seconds
        self.batch = batch
        self.line = line
        self.message = message
        self.text = text
        self.element = element  # the testcase element of the batch's gtest XML


class Outcome:
    """What a finished batch process produced."""

    def __init__(self):
        self.results = []
        self.retry = []  # tests to run again in a new process
        self.error = ""
        self.unattributed = False  # died outside a test
        self.startup = False  # died before any suite started
        self.xml_suites = []  # [(suite, timestamp, time, [testcase elements])]


# ------------------------------------------------------------------ the run

class Runner:
    def __init__(self, args):
        self.args = args
        self.binary = args.binary
        self.jobs = args.jobs
        self.layout = Layout(args.root, args.test_dir)
        self.output = Path(args.output)
        self.out_dir = self.output.parent / "parallel"
        self.history_path = self.layout.build_dir / "ut_timing.json"
        self.user_filter = args.filter or os.environ.get("GTEST_FILTER") or None
        self.cond = threading.Condition()
        self.queue = []  # suites not handed out yet
        self.queue_est = 0.0
        self.retries = collections.deque()
        self.running = {}
        self.done_batches = []
        self.results = collections.OrderedDict()  # test -> Result
        self.xml_suites = collections.OrderedDict()  # suite -> [testcase elements]
        self.xml_suite_stamp = {}
        self.suite_time = collections.Counter()
        self.errors = []
        self.seq = 0
        self.stopping = False
        self.aborted = ""
        self.exit_signal = 0
        self.any_test_ran = False
        self.startup_failures = 0
        self.peak_sum_rss = 0.0
        self.t0 = time.monotonic()
        self.start_epoch = time.time()
        self.budget = None
        self.history = {}
        self.suites = []
        self.solo_rss = {}  # suite -> peak RSS of a process that ran only it
        self.stale_rss = set()
        self.envs = []

    # -------------------------------------------------------------- setup

    def prepare(self):
        base = dict(os.environ)
        self.layout.clean()
        shutil.rmtree(str(self.out_dir), ignore_errors=True)
        self.out_dir.mkdir(parents=True)
        entries = self.layout.tracked_entries()
        self.layout.make(0, entries)
        listed = list_tests(self.binary, self.layout.env(base, 0), str(self.layout.cwd(0)),
                            self.user_filter, env_flag(base, "GTEST_ALSO_RUN_DISABLED_TESTS"))
        if not listed:
            return False
        self.history = load_history(self.history_path)
        known_times = [h["time"] for h in self.history.values() if "time" in h]
        default_s = statistics.median(known_times) if known_times else 1.0
        for name, tests in listed:
            h = self.history.get(name, {})
            self.suites.append(Suite(name, tests, h.get("time", default_s), h.get("rss_mb")))
        self.jobs = max(1, min(self.jobs, len(self.suites)))
        for i in range(self.jobs):
            self.layout.make(i, entries)  # worker 0's again: the listing ran in it
            self.envs.append(self.layout.env(base, i))
        avail = available_memory_mb()
        if self.args.memory_budget_mb:
            self.budget = float(self.args.memory_budget_mb)
        elif avail is not None:
            self.budget = avail * MEMORY_BUDGET_SHARE

        # Never-measured suites go first: they run alone and may be long.
        unknown = [s for s in self.suites if s.rss_mb is None]
        known = sorted((s for s in self.suites if s.rss_mb is not None), key=lambda s: -s.est_s)
        self.queue = unknown + known
        if env_flag(base, "GTEST_SHUFFLE"):
            seed = int(base.get("GTEST_RANDOM_SEED") or 0) or int(time.time()) % 99999 + 1
            random.Random(seed).shuffle(self.queue)
            say("GTEST_SHUFFLE: suites are queued in random order, seed %d (GTEST_RANDOM_SEED)" % seed)
        self.queue_est = sum(s.est_s for s in self.queue)

        if self.args.memory_budget_mb:
            budget = ", memory budget %.1f GB (--memory-budget-mb)" % (self.budget / 1024)
        elif avail is not None:
            budget = ", memory budget %.1f GB (%d%% of the %.1f GB available)" % (
                self.budget / 1024, MEMORY_BUDGET_SHARE * 100, avail / 1024)
        else:
            budget = ""
        say("Running %d tests from %d test suites, up to %d processes at a time%s" % (
            sum(len(s.tests) for s in self.suites), len(self.suites), self.jobs, budget))
        if self.budget is None:
            say("  could not read the available memory: batches start without a memory check")
        if unknown:
            say("  %d suites have no memory measurement in %s yet: they run one per process" % (
                len(unknown), self.history_path))
        say("  per-batch logs and gtest XML: %s" % self.out_dir)
        return True

    # -------------------------------------------------------------- scheduling

    def fits(self, need):
        if not self.running or self.budget is None:
            return True
        in_use = sum(max(b.est_rss, b.cur_rss) for b in self.running.values())
        return in_use + need <= self.budget

    def new_batch(self, units, parent=None):
        self.seq += 1
        return Batch(self.seq, units, self.user_filter is None, self.out_dir, parent)

    def filter_size(self, suite):
        if self.user_filter is None:
            return len(suite.name) + 3
        return sum(len(suite.name) + len(t) + 2 for t in suite.tests)

    def take(self):
        """The next batch that fits in memory, or None. Called with self.cond held."""
        for b in list(self.retries):
            if self.fits(b.est_rss):
                self.retries.remove(b)
                return b
        target = min(MAX_BATCH_S, max(MIN_BATCH_S, self.queue_est / (BATCH_SHARE * self.jobs)))
        for i, suite in enumerate(self.queue):
            if suite.solo():
                if self.fits(suite.rss_estimate()):
                    return self.pop_suites([i])
                continue
            picked, est, size = [i], suite.est_s, self.filter_size(suite)
            for j in range(i + 1, len(self.queue)):
                if est >= target:
                    break
                other = self.queue[j]
                if other.solo() or size + self.filter_size(other) > MAX_FILTER_BYTES:
                    continue
                picked.append(j)
                est += other.est_s
                size += self.filter_size(other)
            need = max(self.queue[j].rss_estimate() for j in picked)
            if len(picked) > 1:
                need += RSS_GROWTH_MB_PER_S * est
            # When this does not fit, a batch of fewer small suites hardly would.
            return self.pop_suites(picked) if self.fits(need) else None
        return None

    def pop_suites(self, indexes):
        chosen = set(indexes)
        picked = [self.queue[i] for i in indexes]
        self.queue = [s for i, s in enumerate(self.queue) if i not in chosen]
        self.queue_est -= sum(s.est_s for s in picked)
        return self.new_batch([(s, None) for s in picked])

    def idle(self):
        return not self.queue and not self.retries and not self.running

    # -------------------------------------------------------------- workers

    def worker(self, i):
        try:
            self.work(i)
        except BaseException:  # a bug in here must stop the run, not leave it waiting forever
            self.internal_error()

    def work(self, i):
        while True:
            with self.cond:
                batch = None
                while batch is None:
                    if self.stopping or self.idle():
                        self.cond.notify_all()
                        return
                    batch = self.take()
                    if batch is None:
                        self.cond.wait(MONITOR_TICK_S)
                batch.worker = i
                batch.state = LogState(time.monotonic())
                batch.start = time.monotonic()
                try:
                    self.spawn(batch, i)
                except OSError as e:
                    self.abort("cannot start %s: %s" % (self.binary, e))
                    return
                self.running[batch.seq] = batch
            _, status, usage = os.wait4(batch.pid, 0)
            batch.reaped = True
            batch.end = time.monotonic()
            batch.rc = exit_code(status)
            batch.maxrss_mb = usage.ru_maxrss / (2**20 if sys.platform == "darwin" else 2**10)
            with batch.lock:
                batch.state.feed(batch.log_file.read(), time.monotonic())
                batch.state.close(time.monotonic())
                batch.log_file.close()
                batch.log_file = None
            outcome = self.classify(batch)
            with self.cond:
                self.running.pop(batch.seq, None)  # internal_error() may have cleared it
                self.record(batch, outcome)
                self.cond.notify_all()

    def spawn(self, batch, i):
        env = dict(self.envs[i])
        env["GTEST_FILTER"] = batch.filter
        env["DORIS_UT_CONFIG_REPORT"] = str(batch.config_report)
        cmd = [self.binary, "--gtest_output=xml:%s" % batch.xml, "--gtest_print_time=true"]
        with open(str(batch.log), "wb") as log:
            proc = subprocess.Popen(cmd, cwd=str(self.layout.cwd(i)), env=env, stdout=log,
                                    stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                    start_new_session=True)
        proc.returncode = 0  # reaped by os.wait4, which also reports the peak RSS
        batch.pid = proc.pid
        batch.log_file = open(str(batch.log), "rb")

    def kill(self, batch, why):
        """Kills the batch's process group (its death-test children too)."""
        if batch.reaped:
            return
        batch.killed = why
        try:
            os.killpg(batch.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass

    # -------------------------------------------------------------- results

    def classify(self, batch):
        """Turns an exited process into results and the tests to run again."""
        st = batch.state
        out = Outcome()
        by_test = self.read_xml(batch, out) if st.finished else None
        if by_test is None:  # no XML: the process died, or died while writing it
            out.xml_suites = []
            by_test = {t: Result(t, status, ms / 1000.0, batch, text=st.texts.get(t, ""))
                       for t, (status, ms, _) in st.outcomes.items()}
            out.xml_suites = [(s, None, ms / 1000.0, []) for s, ms in st.suite_ms.items()]
        for t, (_, _, line) in st.outcomes.items():
            if t in by_test:
                by_test[t].line = line
        expected = set(batch.expected)
        # A test that ran without being listed is still reported.
        out.results = [by_test[t] for t in batch.expected if t in by_test] + [
            r for t, r in by_test.items() if t not in expected]
        missing = [t for t in batch.expected if t not in by_test]
        if batch.killed == "interrupted":
            return out
        if st.finished:
            if missing:
                out.results += [Result(t, NOT_RUN, 0, batch, message="selected but did not run")
                                for t in missing]
                out.error = "%d selected tests did not run" % len(missing)
            failed = any(r.status == FAILED for r in out.results)
            strict_config = self.envs[batch.worker].get("DORIS_UT_CONFIG_STRICT") != "0"
            writes = batch.config_writes() if strict_config and batch.rc == 1 else []
            if writes:
                # doris_be_test exits with 1 when its tests left config that no declaration
                # covers (be/test/testutil/test_config_report.h), whether or not a test failed.
                out.error = "left config that no declaration covers: %d write%s in %s" % (
                    len(writes), "" if len(writes) == 1 else "s", batch.config_report)
            elif batch.rc != 0 and not (batch.rc == 1 and failed):
                out.error = "exited with %s after its tests finished%s" % (
                    describe_exit(batch.rc), (": " + st.signature) if st.signature else "")
            return out
        status = TIMEOUT if batch.killed == "timeout" else CRASHED
        why = {"timeout": "no progress for %d s" % self.args.test_timeout,
               "abort-hang": "hung after an abort, killed"}.get(batch.killed, describe_exit(batch.rc))
        message = "%s (%s)" % (st.signature, why) if st.signature else why
        output = "\n".join(st.capture)
        if st.current is not None:
            out.results.append(Result(st.current, status, time.monotonic() - st.last_event, batch,
                                      st.current_line, message, output))
            out.retry = [t for t in missing if t != st.current]
        elif st.suite is not None and any(suite_of(t) == st.suite for t in missing):
            for t in missing:
                if suite_of(t) == st.suite:
                    out.results.append(Result(t, status, 0, batch, 0,
                                              "in the set-up of %s: %s" % (st.suite, message), output))
            out.retry = [t for t in missing if suite_of(t) != st.suite]
        elif not missing:
            out.error = "%s after its tests finished: %s" % (TAGS[status], message)
        else:
            # Died outside any test: at start-up, between suites, or in a global
            # set-up. The rest gets one more process before it is given up.
            out.unattributed = True
            out.startup = not st.started
            if batch.unattributed >= 1:
                out.results += [Result(t, NOT_RUN, 0, batch, 0, "the process died outside a test: " + message)
                                for t in missing]
                out.error = "%s outside a test twice: %s" % (TAGS[status], message)
            else:
                out.retry = missing
        return out

    def read_xml(self, batch, out):
        """Results from the batch's gtest XML; None when it is missing or broken."""
        try:
            root = ET.parse(str(batch.xml)).getroot()
        except (OSError, ET.ParseError):
            return None
        results = {}
        for ts in root.iter("testsuite"):
            name = ts.get("name")
            cases = ts.findall("testcase")
            out.xml_suites.append((name, ts.get("timestamp"), float(ts.get("time") or 0), cases))
            for tc in cases:
                if tc.get("status") == "notrun":
                    continue
                test = "%s.%s" % (name, tc.get("name"))
                if tc.find("failure") is not None or tc.find("error") is not None:
                    status = FAILED
                elif tc.get("result") == "skipped" or tc.find("skipped") is not None:
                    status = SKIPPED
                else:
                    status = PASSED
                results[test] = Result(test, status, float(tc.get("time") or 0), batch, element=tc)
        return results

    def record(self, batch, out):
        """Called with self.cond held."""
        self.done_batches.append(batch)
        if batch.state.started:
            self.any_test_ran = True
        if out.startup:
            self.startup_failures += 1
        for name, stamp, seconds, cases in out.xml_suites:
            self.xml_suites.setdefault(name, []).extend(cases)
            if stamp:
                self.xml_suite_stamp.setdefault(name, stamp)
            self.suite_time[name] += seconds
        for r in out.results:
            self.results[r.test] = r
            if r.element is None:
                self.xml_suites.setdefault(r.suite, []).append(self.synthesize(r))
            if r.status in NOT_PASSED:
                say(tagged(TAGS[r.status], "%s%s (%s)" % (
                    r.test, ": " + r.message if r.status != FAILED and r.message else "", self.where(r))))
        if out.error:
            batch.error = out.error
            self.errors.append(batch)
            say(tagged("ERROR", "%s %s (%s)" % (batch.name, batch.error, batch.log)))
        if out.retry:
            left = set(out.retry)
            units = []
            for suite, tests in batch.units:
                names = [t for t in (tests or suite.tests) if "%s.%s" % (suite.name, t) in left]
                if names:
                    units.append((suite, None if tests is None and len(names) == len(suite.tests) else names))
            again = self.new_batch(units, parent=batch)
            again.unattributed += 1 if out.unattributed else 0
            self.retries.append(again)
            say(tagged("RETRY", "%d tests of %s continue in %s" % (len(again.expected), batch.name, again.name)))
        if len(batch.units) == 1 and batch.units[0][1] is None and batch.state.finished:
            self.solo_rss[batch.units[0][0].name] = batch.maxrss_mb
        elif len(batch.units) > 1 and batch.maxrss_mb > batch.est_rss + STALE_RSS_MARGIN_MB:
            self.stale_rss.update(s.name for s, _ in batch.units)
        if self.startup_failures >= STARTUP_FAILURE_LIMIT and not self.any_test_ran and not self.aborted:
            self.abort("%d processes died before running a test; see %s" % (self.startup_failures, batch.log))

    def where(self, r):
        return "%s:%d" % (r.batch.log, r.line) if r.line else str(r.batch.log)

    def synthesize(self, r):
        """A testcase element for a result that has none in a gtest XML."""
        tc = ET.Element("testcase", name=r.test.split(".", 1)[1], status="run", result="completed",
                        time="%.3f" % r.seconds, timestamp=gtest_timestamp(time.time()), classname=r.suite)
        if r.status == SKIPPED:
            ET.SubElement(tc, "skipped", message="")
        elif r.status != PASSED:
            message = r.message if r.status == FAILED else "%s: %s" % (TAGS[r.status], r.message)
            if r.batch is not None:
                message += " (log %s)" % self.where(r)
            failure = ET.SubElement(tc, "failure", message=xml_text(message), type="")
            failure.text = xml_text(r.text[-65536:])
        return tc

    def abort(self, why):
        """Stops scheduling; the tests not run by then are reported as such. Called with self.cond held."""
        self.aborted = why
        self.stopping = True
        say(tagged("ABORT", why))
        self.cond.notify_all()

    def internal_error(self):
        """Stops everything after an exception in a worker or the monitor thread."""
        trace = traceback.format_exc()
        with self.cond:
            for b in self.running.values():
                self.kill(b, "interrupted")
            self.running.clear()
            if not self.aborted.startswith("internal error"):
                self.abort("internal error in run-be-ut-parallel.py:\n" + trace)

    # -------------------------------------------------------------- monitor

    def monitor(self):
        try:
            self.watch()
        except BaseException:
            self.internal_error()

    def watch(self):
        next_progress = self.t0 + PROGRESS_EVERY_S
        while True:
            with self.cond:
                if self.idle() or (self.stopping and not self.running):
                    return
                running = list(self.running.values())
            rss = sample_rss_mb([b.pid for b in running])
            now = time.monotonic()
            total = 0.0
            for b in running:
                with b.lock:
                    if b.log_file is None:
                        continue
                    b.state.feed(b.log_file.read(), now)
                    b.cur_rss = rss.get(b.pid, b.cur_rss)
                    total += b.cur_rss
                    st = b.state
                    if b.killed:
                        continue
                    if st.aborting and now - st.last_output > min(ABORT_HANG_S, self.args.test_timeout):
                        self.kill(b, "abort-hang")
                    elif now - st.last_event > self.args.test_timeout:
                        self.kill(b, "timeout")
            self.peak_sum_rss = max(self.peak_sum_rss, total)
            with self.cond:
                self.cond.notify_all()
                done = len(self.results) + sum(len(b.state.outcomes) for b in self.running.values())
                bad = sum(1 for r in self.results.values() if r.status in NOT_PASSED)
            if now >= next_progress:
                next_progress = now + PROGRESS_EVERY_S
                say("[ %6.0fs ] %d/%d tests done, %d processes running (%.1f GB)%s" % (
                    now - self.t0, done, sum(len(s.tests) for s in self.suites), len(running),
                    total / 1024, ", %d not passed" % bad if bad else ""))
            time.sleep(MONITOR_TICK_S)

    def stop(self, signum, _frame):
        with self.cond:
            self.exit_signal = signum
            self.stopping = True
            self.aborted = "interrupted by %s" % signal.Signals(signum).name
            for b in self.running.values():
                self.kill(b, "interrupted")
            self.cond.notify_all()

    # -------------------------------------------------------------- end

    def run(self):
        if not self.prepare():
            # Like gtest: a filter that selects nothing is not an error.
            shutil.rmtree(str(self.layout.tmp(0)), ignore_errors=True)
            self.write_xml(time.monotonic() - self.t0)
            say("[==========] 0 tests from 0 test suites ran: nothing matches the filter %r" % self.user_filter)
            return 0
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        threads = [threading.Thread(target=self.worker, args=(i,), name="worker-%d" % i)
                   for i in range(self.jobs)]
        threads.append(threading.Thread(target=self.monitor, name="monitor"))
        for t in threads:
            t.start()
        for t in threads:
            while t.is_alive():
                t.join(0.5)
        wall = time.monotonic() - self.t0
        for i in range(self.jobs):
            shutil.rmtree(str(self.layout.tmp(i)), ignore_errors=True)
        for suite in self.suites:
            for t in suite.tests:
                test = "%s.%s" % (suite.name, t)
                if test not in self.results:
                    r = Result(test, NOT_RUN, 0, None, message=self.aborted or "never scheduled")
                    self.results[test] = r
                    self.xml_suites.setdefault(suite.name, []).append(self.synthesize(r))
        self.write_xml(wall)
        if not self.aborted and self.user_filter is None:
            self.update_history()
        self.write_summary(wall)
        rc = self.report(wall)
        return 128 + self.exit_signal if self.exit_signal else rc

    def write_xml(self, wall):
        listed = [s.name for s in self.suites]
        listed_set = set(listed)
        order = listed + [s for s in self.xml_suites if s not in listed_set]
        root = ET.Element("testsuites")
        totals = collections.Counter()
        for name in order:
            cases = self.xml_suites.get(name)
            if not cases:
                continue
            counts = collections.Counter()
            for tc in cases:
                counts["tests"] += 1
                if tc.get("status") == "notrun":
                    counts["disabled"] += 1
                elif tc.find("failure") is not None:
                    counts["failures"] += 1
                elif tc.find("skipped") is not None or tc.get("result") == "skipped":
                    counts["skipped"] += 1
            ts = ET.SubElement(root, "testsuite", name=name, tests=str(counts["tests"]),
                               failures=str(counts["failures"]), disabled=str(counts["disabled"]),
                               skipped=str(counts["skipped"]), errors="0",
                               time="%.3f" % self.suite_time.get(name, 0),
                               timestamp=self.xml_suite_stamp.get(name) or gtest_timestamp(self.start_epoch))
            ts.extend(cases)
            totals.update(counts)
        for key in ("tests", "failures", "disabled"):
            root.set(key, str(totals[key]))
        root.set("errors", "0")
        root.set("time", "%.3f" % wall)
        root.set("timestamp", gtest_timestamp(self.start_epoch))
        root.set("name", "AllTests")
        indent(root)
        self.output.parent.mkdir(parents=True, exist_ok=True)
        ET.ElementTree(root).write(str(self.output), encoding="UTF-8", xml_declaration=True)

    def update_history(self):
        listed = {s.name for s in self.suites}
        history = {k: v for k, v in self.history.items() if k in listed}
        complete = collections.defaultdict(lambda: True)
        for r in self.results.values():
            if r.status not in (PASSED, FAILED, SKIPPED):
                complete[r.suite] = False
        for suite in self.suites:
            entry = dict(history.get(suite.name, {}))
            if complete[suite.name] and suite.name in self.suite_time:
                entry["time"] = round(self.suite_time[suite.name], 3)
            if suite.name in self.solo_rss:
                entry["rss_mb"] = round(self.solo_rss[suite.name])
            elif suite.name in self.stale_rss:
                entry.pop("rss_mb", None)
            if entry:
                history[suite.name] = entry
        save_history(self.history_path, history)

    def write_summary(self, wall):
        with open(str(self.out_dir / "batches.tsv"), "w") as f:
            f.write("batch\tparent\tworker\tstart_s\tend_s\tsuites\ttests\test_s\test_rss_mb\t"
                    "maxrss_mb\trc\tkilled\terror\n")
            for b in sorted(self.done_batches, key=lambda b: b.seq):
                f.write("\t".join(str(x) for x in (
                    b.name, b.parent, b.worker, "%.1f" % (b.start - self.t0), "%.1f" % (b.end - self.t0),
                    len(b.units), len(b.expected), "%.1f" % b.est_s, "%.0f" % b.est_rss,
                    "%.0f" % b.maxrss_mb, b.rc, b.killed, b.error)) + "\n")
        busy = collections.Counter()
        for b in self.done_batches:
            busy[b.worker] += b.end - b.start
        summary = dict(
            wall_s=round(wall, 1), jobs=self.jobs, processes=len(self.done_batches),
            retried=sum(1 for b in self.done_batches if b.parent), suites=len(self.suites),
            tests=len(self.results), counts=dict(collections.Counter(r.status for r in self.results.values())),
            test_time_s=round(sum(r.seconds for r in self.results.values()), 1),
            memory_budget_mb=None if self.budget is None else round(self.budget),
            peak_sum_rss_mb=round(self.peak_sum_rss),
            max_process_rss_mb=round(max([b.maxrss_mb for b in self.done_batches] or [0])),
            worker_busy_s={str(k): round(v, 1) for k, v in sorted(busy.items())},
            not_passed={TAGS[s]: sorted(r.test for r in self.results.values() if r.status == s)
                        for s in NOT_PASSED},
            errors=["%s: %s" % (b.name, b.error) for b in self.errors],
            aborted=self.aborted, filter=self.user_filter, history=str(self.history_path))
        with open(str(self.out_dir / "summary.json"), "w") as f:
            json.dump(summary, f, indent=1)

    def report(self, wall):
        counts = collections.Counter(r.status for r in self.results.values())
        say("[==========] %d tests from %d test suites ran in %d processes, up to %d at a time "
            "(wall %.1f s, sum of test time %.1f s, peak memory of all processes %.1f GB)" % (
                len(self.results), len(self.suites), len(self.done_batches), self.jobs, wall,
                sum(r.seconds for r in self.results.values()), self.peak_sum_rss / 1024))
        say(tagged("PASSED", "%d tests." % counts[PASSED]))
        if counts[SKIPPED]:
            say(tagged("SKIPPED", "%d tests." % counts[SKIPPED]))
        bad = [r for r in self.results.values() if r.status in NOT_PASSED]
        if bad:
            say(tagged("FAILED", "%d tests, listed below:" % len(bad)))
            for r in bad:
                say(tagged(TAGS[r.status], "%s (%s)" % (r.test, self.where(r) if r.batch else r.message)))
        for b in self.errors:
            say(tagged("ERROR", "%s %s (%s)" % (b.name, b.error, b.log)))
        if self.aborted:
            say(tagged("ABORT", self.aborted))
        say("Merged gtest XML: %s" % self.output)
        return 1 if bad or self.errors or self.aborted else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True, help="the gtest binary (doris_be_test)")
    ap.add_argument("--jobs", type=int, required=True, help="processes to run at the same time")
    ap.add_argument("--root", required=True, help="the repository root")
    ap.add_argument("--test-dir", required=True,
                    help="the DORIS_HOME that run-be-ut.sh prepared (<build>/test); each worker gets a copy")
    ap.add_argument("--output", required=True, help="where to write the merged gtest XML")
    ap.add_argument("--filter", help="gtest filter (default: GTEST_FILTER, else all tests)")
    # The slowest test takes ~50 s alone, but up to ~300 s next to five other processes.
    ap.add_argument("--test-timeout", type=int, default=1200,
                    help="kill a process when no test or suite starts or ends for this many seconds")
    ap.add_argument("--memory-budget-mb", type=int,
                    help="memory the running processes may use together (default: %d%%%% of the "
                         "memory available at the start)" % (MEMORY_BUDGET_SHARE * 100))
    args = ap.parse_args()
    try:
        return Runner(args).run()
    except RunnerError as e:
        say("run-be-ut-parallel.py: %s" % e)
        return 2


if __name__ == "__main__":
    sys.exit(main())
