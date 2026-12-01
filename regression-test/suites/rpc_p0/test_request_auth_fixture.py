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
import re
import subprocess
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from request_auth_fixture import RequestAuthFixture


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


class FrontendBootstrapDiscoveryTest(unittest.TestCase):
    def discover(self, rows):
        script = (Path(__file__).resolve().parents[3]
                  / "docker/runtime/doris-compose/resource/init_fe.sh").read_text()
        function = re.search(r"(?ms)^fetch_master_fe_editlog_port\(\) \{.*?^\}", script).group()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "frontends.tsv"
            output.write_text(rows)
            mysql = root / "mysql"
            mysql.write_text("#!/usr/bin/env python3\n"
                             "import os, sys\nfrom pathlib import Path\n"
                             "if sys.argv[-2:] != ['--execute', 'SHOW FRONTENDS;']: sys.exit(42)\n"
                             "print(Path(os.environ['MYSQL_DISCOVERY_RESULT']).read_text(), end='')\n")
            mysql.chmod(0o755)
            # A backend-dependent discovery query must fail immediately instead of looping forever.
            command = ("MASTER_FE_IP=frontend.example; MY_QUERY_PORT=9030; "
                       "health_log() { :; }; sleep() { exit 77; };\n" + function
                       + '\nfetch_master_fe_editlog_port\nprintf "%s" "$MASTER_EDITLOG_PORT"')
            result = subprocess.run(["bash", "-c", command], text=True, capture_output=True, timeout=5,
                                    env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ["PATH"],
                                             MYSQL_DISCOVERY_RESULT=str(output)))
            self.assertEqual(0, result.returncode, result.stderr)
            return result.stdout

    def test_discovery_uses_metadata_when_no_backend_is_available(self):
        self.assertEqual("9011", self.discover("Name\tHost\tEditLogPort\tIsMaster\n"
                                             "first\tfirst.example\t9010\tfalse\n"
                                             "leader\tleader.example\t9011\ttrue\n"))

    def test_discovery_respects_column_names_and_selects_the_master(self):
        self.assertEqual("9013", self.discover("IsMaster\tEditLogPort\tHost\n"
                                             "false\t9012\tfirst.example\n"
                                             "true\t9013\tleader.example\n"))


if __name__ == "__main__":
    unittest.main()
