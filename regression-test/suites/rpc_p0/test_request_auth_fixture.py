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
