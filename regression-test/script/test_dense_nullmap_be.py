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

import os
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


if __name__ == "__main__":
    unittest.main()
