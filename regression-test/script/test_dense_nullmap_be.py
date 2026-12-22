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

"""Linux lifecycle checks for the isolated dense NULL restart, without a cluster."""

import fcntl
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path


@unittest.skipUnless(sys.platform == "linux", "requires Linux child subreapers")
class DenseNullmapBeTest(unittest.TestCase):
    def run_daemon(self, fail_start, replace_pid=False):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = Path(tmp, "output/be/bin")
            bin_dir.mkdir(parents=True)
            pidfile = bin_dir / "be.pid"
            start = bin_dir / "start_be.sh"
            # As in start_be.sh --daemon, the launcher exits before the BE.
            start.write_text("""#!/bin/bash
[ "$1" = --daemon ] || exit 2
echo $$ > leader
(
    echo "$BASHPID" > output/be/bin/be.pid
    while [[ ! -f fail && $SECONDS -lt 15 ]]; do sleep 0.05; done
    exit 1
) &
""")
            start.chmod(0o700)
            supervisor = Path(__file__).with_name("dense_nullmap_be.py").resolve()
            with subprocess.Popen(
                [sys.executable, supervisor], cwd=tmp, stdin=subprocess.PIPE
            ) as proc:
                try:
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        if pidfile.exists() and pidfile.read_text().strip():
                            pid = int(pidfile.read_text())
                            if f"PPid:\t{proc.pid}\n" in Path(f"/proc/{pid}/status").read_text():
                                break
                        time.sleep(0.01)
                    else:
                        self.fail("daemon not adopted")
                    leader = int(Path(tmp, "leader").read_text())
                    self.assertEqual(leader, os.getpgid(pid))
                    if fail_start:
                        # Exit after publishing the PID, before the controller asks to stop.
                        Path(tmp, "fail").touch()
                        while Path(f"/proc/{pid}/stat").read_text().split()[2] != "Z":
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.01)
                        self.assertTrue(Path(f"/proc/{leader}").exists())
                    if replace_pid:
                        pidfile.write_text(str(os.getpid()))
                finally:
                    proc.stdin.close()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        raise
                self.assertEqual(0, proc.returncode)
                self.assertFalse(Path(f"/proc/{pid}").exists())
                self.assertFalse(Path(f"/proc/{leader}").exists())
                if replace_pid:
                    self.assertEqual(str(os.getpid()), pidfile.read_text())
                else:
                    self.assertFalse(pidfile.exists())

    def test_shutdown(self):
        self.run_daemon(False)

    def test_failed_startup(self):
        self.run_daemon(True)

    def test_replaced_pidfile(self):
        self.run_daemon(False, replace_pid=True)


    def run_launcher(self, mode, *, omit_query=False, omit_heartbeat=False):
        # Exercise the real shell, supervisor, lock and process groups. Only
        # the cluster endpoints and the regression command are stand-ins.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = Path(__file__).resolve().parent
            (root / "regression-test").mkdir()
            (root / "regression-test/script").symlink_to(scripts)
            (root / "output/be/conf").mkdir(parents=True)
            (root / "output/be/lib").mkdir()
            (root / "output/fe/conf").mkdir(parents=True)
            (root / "regression-conf.groovy").touch()
            (root / "output/be/conf/be.conf").write_text(
                "" if omit_heartbeat else "heartbeat_service_port=9050\n"
            )
            (root / "output/fe/conf/fe.conf").write_text("" if omit_query else "query_port=9030\n")
            (root / "output/be/lib/doris_be").symlink_to(shutil.which("sleep"))

            def stub(name, body):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("#!/bin/bash\nset -eu\n" + body)
                path.chmod(0o700)

            stub("output/be/lib/meta_tool", "exit 0")
            stub("curl", "exit 0")
            stub("output/be/bin/start_be.sh", """
output/be/lib/doris_be 30 &
echo $! >> daemons
echo $! > output/be/bin/be.pid
""")
            stub("ss", """
if [[ -s output/be/bin/be.pid ]]; then echo "pid=$(cat output/be/bin/be.pid),"; fi
""")
            stub("mysql", """
[[ $2 == -P9030 ]]
if [[ $MODE == cancel_config && $* == *CONFIG* ]] ||
   [[ $MODE == cancel_readiness && -s output/be/bin/be.pid && $* == *BACKENDS* ]]; then
    sleep 30 & echo "$$ $!" > blocked; wait
fi
if [[ $* == *CONFIG* ]]; then echo 'Value: false'; exit; fi
echo 'BackendId: 10
Host: 127.0.0.1
HeartbeatPort: 9050
HttpPort: 8040'
if [[ -s output/be/bin/be.pid ]]; then
    echo "LastHeartbeat: $(cat output/be/bin/be.pid)"
    echo 'Alive: true'
else
    echo 'Alive: false'
fi
""")
            stub("run-regression-test.sh", """
echo "$DORIS_DENSE_NULLMAP_PHASE $2" >> calls
echo segment > "$DORIS_DENSE_NULLMAP_MANIFEST"
case "$MODE" in
    cancel) sleep 30 & echo "$$ $!" > blocked; wait ;;
    fail) exit 7 ;;
esac
""")
            env = dict(os.environ, MODE=mode, JAVA_HOME=tmp, PATH=tmp + ":" + os.environ["PATH"])
            with subprocess.Popen(
                [scripts / "run_dense_nullmap.sh", "--isolated", "regression-conf.groovy"],
                cwd=tmp, env=env
            ) as proc:
                try:
                    cancel = mode.startswith("cancel")
                    if cancel:
                        deadline = time.monotonic() + 10
                        while not (root / "blocked").exists() or not (root / "blocked").stat().st_size:
                            self.assertIsNone(proc.poll())
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.02)
                        proc.terminate()  # Only the launcher receives TERM.
                    self.assertEqual(143 if cancel else {"ok": 0, "fail": 7}[mode],
                                     proc.wait(timeout=5 if cancel else 15))
                finally:
                    if proc.poll() is None:
                        proc.kill()
                pids = (root / "daemons").read_text().split()
                if cancel:
                    pids += (root / "blocked").read_text().split()
                for pid in pids:
                    self.assertFalse(Path(f"/proc/{pid}").exists(), pid)
                self.assertFalse((root / "output/be/bin/be.pid").exists())
                with (root / "output/be/conf/be.conf").open() as conf:
                    fcntl.flock(conf, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if mode in ("cancel_config", "cancel_readiness"):
                    self.assertFalse((root / "calls").exists())
                    return
                phases = ["write", "reopen"] if mode == "ok" else ["write"]
                self.assertEqual([f"{phase} {root}/regression-conf.groovy" for phase in phases],
                                 (root / "calls").read_text().splitlines())

    def test_launcher_reopens_with_absolute_config(self):
        self.run_launcher("ok")

    def test_launcher_default_query_port(self):
        self.run_launcher("ok", omit_query=True)

    def test_launcher_default_heartbeat_port(self):
        self.run_launcher("ok", omit_heartbeat=True)

    def test_launcher_cancel_config(self):
        self.run_launcher("cancel_config")

    def test_launcher_cancel_readiness(self):
        self.run_launcher("cancel_readiness")

    def test_launcher_stops_on_suite_failure(self):
        self.run_launcher("fail")

    def test_launcher_cancel(self):
        self.run_launcher("cancel")


if __name__ == "__main__":
    unittest.main()
