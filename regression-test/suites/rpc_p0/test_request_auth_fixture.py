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

import os
import json
import select
import subprocess
import sys
import textwrap
import time
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from request_auth_fixture import RequestAuthFixture

# This runtime preflight must also work in regression bundles without Docker source files.


class RequestAuthFixtureTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        package = self.root / "package"
        for role, binary in (("fe", "doris-fe.jar"), ("be", "doris_be")):
            (package / role / "bin").mkdir(parents=True)
            (package / role / "bin" / ("start_" + role + ".sh")).touch()
            (package / role / "lib").mkdir()
            (package / role / "lib" / binary).touch()
        self.fixture = RequestAuthFixture(package, self.root / "logs")

    def tearDown(self):
        self.fixture.close()
        self.temporary.cleanup()

    def test_sigterm_during_startup_stops_owned_daemon_and_removes_fixture(self):
        script = textwrap.dedent("""
            import json, os, subprocess, sys, time
            import request_auth_fixture as module
            child = None
            close = module.RequestAuthFixture.close
            def blocked_start(fixture):
                global child
                node = fixture.root / 'local/fe'
                (node / 'bin').mkdir(parents=True)
                child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'],
                                         env=dict(os.environ, DORIS_HOME=str(node)))
                (node / 'bin/fe.pid').write_text(str(child.pid))
                fixture.nodes.append(('local', 'fe', node))
                print(json.dumps({'pid': child.pid, 'root': str(fixture.root)}), flush=True)
                while True:
                    time.sleep(1)
            def reap(fixture):
                try:
                    close(fixture)
                finally:
                    if child is not None:
                        child.wait(timeout=5)
            module.RequestAuthFixture.start = blocked_start
            module.RequestAuthFixture.close = reap
            module.main()
        """)
        process = subprocess.Popen([sys.executable, '-c', script, '--package-home', str(self.root / 'package'),
                                    '--log-dir', str(self.root / 'interrupted-logs')],
                                   cwd=Path(__file__).resolve().parent,
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        owned = None
        try:
            ready, _, _ = select.select([process.stdout], [], [], 10)
            self.assertTrue(ready, 'Startup fixture did not publish its owned process')
            owned = json.loads(process.stdout.readline())
            process.terminate()
            stdout, stderr = process.communicate(timeout=25)
            self.assertEqual(0, process.returncode, stdout + stderr)
            self.assertFalse(Path(owned['root']).exists())
            self.assertFalse(Path('/proc', str(owned['pid'])).exists())
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.communicate(timeout=25)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=5)
            if owned is not None and Path('/proc', str(owned['pid']), 'environ').exists():
                environment = Path('/proc', str(owned['pid']), 'environ').read_bytes().split(b'\0')
                if ('DORIS_HOME=' + str(Path(owned['root']) / 'local/fe')).encode() in environment:
                    os.kill(owned['pid'], 9)

    def test_sigterm_before_launcher_publishes_daemon_pid(self):
        script = textwrap.dedent("""
            import json, sys
            import request_auth_fixture as module
            def blocked_start(fixture):
                node = fixture.root / 'local/fe'
                (node / 'bin').mkdir(parents=True)
                launcher = node / 'bin/start_fe.sh'
                launcher.write_text('#!/bin/bash\\nexport DORIS_HOME=' + str(node)
                    + '\\n' + sys.executable + " -c 'import time; time.sleep(120)' &\\n"
                    + 'echo $! > "$DORIS_HOME/daemon-started"\\nwait\\n')
                fixture.nodes.append(('local', 'fe', node))
                print(json.dumps({'root': str(fixture.root), 'node': str(node)}), flush=True)
                fixture.start_node('local', 'fe', node)
            module.RequestAuthFixture.start = blocked_start
            module.main()
        """)
        process = subprocess.Popen([sys.executable, '-c', script, '--package-home', str(self.root / 'package'),
                                    '--log-dir', str(self.root / 'launcher-interrupted-logs')],
                                   cwd=Path(__file__).resolve().parent, stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        owned = None
        daemon = None
        try:
            ready, _, _ = select.select([process.stdout], [], [], 10)
            self.assertTrue(ready, 'Launcher fixture did not publish its directory')
            owned = json.loads(process.stdout.readline())
            marker = Path(owned['node']) / 'daemon-started'
            deadline = time.monotonic() + 10
            while not marker.is_file():
                self.assertIsNone(process.poll(), 'Launcher exited before the test window')
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.05)
            daemon = int(marker.read_text().strip())
            self.assertFalse((Path(owned['node']) / 'bin/fe.pid').exists())
            process.terminate()
            stdout, stderr = process.communicate(timeout=25)
            self.assertEqual(0, process.returncode, stdout + stderr)
            stat = Path('/proc', str(daemon), 'stat')
            self.assertTrue(not stat.exists() or stat.read_text().rsplit(')', 1)[1].split()[0] == 'Z',
                            'A daemon without its PID file must still be stopped')
            self.assertFalse(Path(owned['root']).exists())
        finally:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)
            if daemon is not None:
                try:
                    environment = Path('/proc', str(daemon), 'environ').read_bytes().split(b'\0')
                    if ('DORIS_HOME=' + owned['node']).encode() in environment:
                        os.kill(daemon, 9)
                except FileNotFoundError:
                    pass

    def test_remote_trust_copies_only_public_keys_and_preserves_enforcement(self):
        for component, key in (("fe", "public-a"), ("observer", "public-b")):
            meta = self.fixture.root / "local" / component / "doris-meta"
            meta.mkdir(parents=True)
            (meta / "internal-rpc-signing-key.pub").write_text(key)
            (meta / "internal-rpc-signing-key").write_text("private-material-must-not-be-exported")
        remote = self.fixture.root / "remote/be"
        (remote / "conf").mkdir(parents=True)
        config = remote / "conf/be.conf"
        config.write_text("enable_internal_rpc_request_auth = true\ntrusted_remote_frontend_public_keys = stale\n")
        self.fixture.before_start("remote", "be", remote)
        text = config.read_text()
        self.assertIn("enable_internal_rpc_request_auth = true", text)
        self.assertIn("trusted_remote_frontend_public_keys = public-a,public-b", text)
        self.assertNotIn("private-material", text)
        self.assertNotIn("stale", text)

    def test_restart_refuses_pid_that_belongs_to_another_process(self):
        node = self.fixture.root / "local/fe"
        (node / "bin").mkdir(parents=True)
        (node / "bin/fe.pid").write_text(str(os.getpid()))
        self.fixture.nodes.append(("local", "fe", node))
        with patch("request_auth_fixture.os.kill") as kill:
            with self.assertRaisesRegex(RuntimeError, "without an owned PID"):
                self.fixture.restart("local", "fe")
            kill.assert_not_called()

    def test_restart_cannot_select_an_unknown_node(self):
        with patch("request_auth_fixture.os.kill") as kill:
            with self.assertRaisesRegex(RuntimeError, "Unknown owned fixture node"):
                self.fixture.restart("unrelated", "fe")
            kill.assert_not_called()


if __name__ == "__main__":
    unittest.main()
