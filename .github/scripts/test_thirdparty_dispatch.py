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

"""Exercise the Linux thirdparty relay shell with local source-job and FC receipts."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


class ThirdpartyDispatchTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workflow = (Path(__file__).resolve().parents[1] / "workflows/submit-thirdparty-teamcity.yml").read_text()
        self.script = textwrap.dedent(workflow.split("        run: |\n", 1)[1])
        self.summary = self.root / "summary"
        gh = self.root / "gh"
        gh.write_text("#!/bin/sh\ncat \"$RUNNER_TEMP/jobs\"\n")
        gh.chmod(0o755)
        curl = self.root / "curl"
        curl.write_text(textwrap.dedent("""\
            #!/usr/bin/env python3
            import json, os, sys
            from pathlib import Path
            root = Path(os.environ["RUNNER_TEMP"])
            if "--data" not in sys.argv:
                assert "audience=urn%3Aapache%3Adoris%3Aci%3Ateamcity-trigger" in sys.argv[-1]
                print('{"value":"fixture"}')
            else:
                assert json.loads(sys.argv[sys.argv.index("--data") + 1]) == {"pipeline":"thirdparty","run":27,"attempt":2}
                assert sys.argv[-1].endswith(".cn-hongkong.fcapp.run/trigger")
                status, body, exit_code = json.loads((root / "reply").read_text())
                Path(sys.argv[sys.argv.index("--output") + 1]).write_text(body)
                print(status, end="")
                sys.exit(exit_code)
            """))
        curl.chmod(0o755)

    def run_step(self, code, body, *, transport_error=0, selected=True):
        job = {"name": "Request thirdparty on TeamCity / 42 / " + "a"*40, "conclusion": "success"}
        (self.root / "jobs").write_text(json.dumps([{"jobs": [job] if selected else []}]))
        (self.root / "reply").write_text(json.dumps([code, body, transport_error]))
        self.summary.write_text("")
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ["PATH"], RUNNER_TEMP=str(self.root),
                   GITHUB_STEP_SUMMARY=str(self.summary), SOURCE_RUN="27", SOURCE_ATTEMPT="2",
                   GITHUB_REPOSITORY="apache/doris", ACTIONS_ID_TOKEN_REQUEST_TOKEN="fixture",
                   ACTIONS_ID_TOKEN_REQUEST_URL="https://issuer.invalid/?job=1")
        return subprocess.run(["bash", "-eo", "pipefail", "-c", self.script], env=env,
                              capture_output=True, text=True, timeout=10)

    def test_conflict_shows_only_reconciliation_fields(self):
        receipt = dict(error="reconciliation_required", request_key="thirdparty/27/2", build_id=456,
                       upstream_status=409, internal="unrelated-field")
        result = self.run_step(409, json.dumps(receipt))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("HTTP 409", result.stderr)
        allowed = {key: value for key, value in receipt.items() if key != "internal"}
        self.assertEqual(allowed, json.loads(result.stderr.splitlines()[-1]))
        self.assertNotIn("unrelated-field", result.stderr)
        self.assertFalse(self.summary.read_text())

    def test_queued_superseded_and_unselected(self):
        for receipt, expected in (({"build_ids": [456]}, "https://tc.doris-ci.com/build/456"),
                                  ({"status": "superseded"}, "Superseded PR snapshot")):
            with self.subTest(receipt=receipt):
                result = self.run_step(200, json.dumps(receipt))
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertIn(expected, self.summary.read_text())
        self.assertEqual(0, self.run_step(503, "", selected=False).returncode)
        self.assertFalse(self.summary.read_text())

    def test_transport_errors_and_invalid_receipts_fail(self):
        for status, body, exit_code in (("000", "", 28), (200, '{"build_ids":[456]}', 18),
                                        (200, '{"build_ids":[]}', 0), (502, "bad gateway", 0)):
            with self.subTest(status=status, body=body):
                result = self.run_step(status, body, transport_error=exit_code)
                self.assertNotEqual(0, result.returncode)
                self.assertFalse(self.summary.read_text())
