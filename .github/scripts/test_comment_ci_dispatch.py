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

"""Run the community CI submission step offline against scripted FC receipts."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


class CommentDispatchTests(unittest.TestCase):
    def run_step(self, responses):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/comment-to-trigger-teamcity.yml").read_text()
        script = textwrap.dedent(workflow.split("        run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "event").write_text(json.dumps({"issue": {"number": 37},
                                                    "comment": {"id": 99, "updated_at": "2026-12-08T01:02:03Z"}}))
            (root / "replies").write_text(json.dumps(responses))
            # Capture the request body as curl sees it and return the next fixture response.
            (root / "curl").write_text("""#!/usr/bin/env python3
import json, os, pathlib, sys
root = pathlib.Path(os.environ["RUNNER_TEMP"])
assert sys.stdin.read().startswith("Authorization: Bearer ")
if "--get" in sys.argv:
    assert "audience=urn:apache:doris:ci:comment-trigger" in sys.argv
    print(json.dumps({"value":"fixture-oidc"}))
else:
    assert sys.argv[-1] == "https://doris-cigger-hk-rcyzovlhbu.cn-hongkong.fcapp.run/trigger"
    data = json.loads(sys.argv[sys.argv.index("--data-binary") + 1])
    assert data == {"pr":37, "comment_id":99, "updated_at":"2026-12-08T01:02:03Z"}
    replies = json.loads((root / "replies").read_text())
    status, reply = replies.pop(0)
    (root / "replies").write_text(json.dumps(replies))
    if status == 0:
        sys.exit(28)
    pathlib.Path(sys.argv[sys.argv.index("--output") + 1]).write_text(json.dumps(reply))
    print(status, end="")
""")
            (root / "curl").chmod(0o755)
            env = dict(os.environ, PATH=temp + os.pathsep + os.environ["PATH"], RUNNER_TEMP=temp,
                       GITHUB_EVENT_PATH=str(root / "event"), GITHUB_STEP_SUMMARY=str(root / "summary"),
                       ACTIONS_ID_TOKEN_REQUEST_TOKEN="fixture", ACTIONS_ID_TOKEN_REQUEST_URL="https://issuer.invalid")
            process = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True, timeout=15)
            remaining = json.loads((root / "replies").read_text())
            summary = (root / "summary").read_text() if (root / "summary").exists() else ""
            self.stderr = process.stderr
            return process.returncode, remaining, summary

    def test_pr_and_push_run_dispatch_regressions_when_their_inputs_change(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        checks = (workflows / "reviewer-assignment-check.yml").read_text()
        pr_paths, other = checks.split("  push:", 1)
        push_paths, jobs = other.split("  workflow_dispatch:", 1)
        for path in ("workflows/comment-to-trigger-teamcity.yml", "workflows/submit-thirdparty-teamcity.yml",
                     "scripts/test_comment_ci_dispatch.py", "scripts/test_thirdparty_dispatch.py",
                     "scripts/test_review_skip_workflow.py"):
            with self.subTest(path=path):
                self.assertIn(f"'.github/{path}'", pr_paths)
                self.assertIn(f"'.github/{path}'", push_paths)
        for module in ("test_comment_ci_dispatch", "test_thirdparty_dispatch", "test_review_skip_workflow"):
            self.assertIn(module, jobs)

    def test_success_reports_build_ids(self):
        receipt = {"head": "a"*40, "build_ids": {"p0": [401], "compile": [402]}, "skip": []}
        code, remaining, summary = self.run_step([[200, receipt]])
        self.assertEqual((code, remaining), (0, []))
        self.assertEqual(json.loads(summary)["build_ids"], receipt["build_ids"])

    def test_skip_receipt_and_incomplete_build_receipt(self):
        receipt = {"head": "a"*40, "build_ids": {}, "skip": ["p0"]}
        self.assertEqual(self.run_step([[200, receipt]])[0], 0)
        for ids in ([], [401, 402], [0], [True], ["401"]):
            with self.subTest(ids=ids):
                code, _, summary = self.run_step([[200, dict(receipt, build_ids={"beut": ids})]])
                self.assertNotEqual(code, 0)
                self.assertFalse(summary)


    def test_failure_stops_without_resubmitting(self):
        skip_error = {"error": "skip_status_failed", "head": "a"*40, "lane": "beut", "upstream_status": 429}
        build_error = {"error": "teamcity_submit_failed", "completed": {"beut": [401], "p0": []},
                       "failures": {"p0": {"error": "teamcity_auth_failed", "upstream_status": 403}}}
        for status, body in ((502, build_error), (502, skip_error), (503, {}), (409, {"error": "reconciliation_required"}), (0, {})):
            with self.subTest(status=status):
                code, remaining, summary = self.run_step([[status, body], [200, {}]])
                self.assertNotEqual(code, 0)
                self.assertEqual(remaining, [[200, {}]])
                self.assertFalse(summary)
                if body == build_error:
                    self.assertIn('"p0":{"error":"teamcity_auth_failed","upstream_status":403}', self.stderr)
                    self.assertIn('"beut":[401]', self.stderr)
                if body == skip_error:
                    self.assertIn('"upstream_status":429', self.stderr)
                    self.assertIn('"lane":"beut"', self.stderr)
                    self.assertIn(body["head"], self.stderr)
