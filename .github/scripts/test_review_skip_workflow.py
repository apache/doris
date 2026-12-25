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

"""Run the review-skip workflow step against local GitHub API fixtures."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


class ReviewSkipWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workflow = (Path(__file__).resolve().parents[1] / "workflows/code-review-sync-result.yml").read_text()
        job = workflow.split("  skip-on-comment:\n", 1)[1]
        step = job.split("        id: skip\n", 1)[1].split("\n      - name:", 1)[0]
        self.script = textwrap.dedent(step.split("        run: |\n", 1)[1])
        self.pr = {"head": {"sha": "a"*40}, "base": {"sha": "b"*40, "ref": "master"},
                   "state": "open", "updated_at": "2026-12-08T12:00:00Z"}
        self.comment = {"id": 37, "user": {"id": 37901441}, "body": "skip buildall",
                        "issue_url": "https://api.github.com/repos/apache/doris/issues/42",
                        "created_at": self.pr["updated_at"], "updated_at": self.pr["updated_at"]}
        self.pr_path = "repos/apache/doris/pulls/42"
        self.comment_path = "repos/apache/doris/issues/comments/37"
        self.status_path = "repos/apache/doris/statuses/" + self.pr["head"]["sha"]
        (self.root / "api.py").write_text(textwrap.dedent("""\
            import json, sys
            from pathlib import Path
            root = Path(__file__).parent
            args = sys.argv[1:]
            with (root / "calls").open("a") as log:
                print(json.dumps(args), file=log)
            if "-X" in args:
                assert args[2:4] == ["-X", "POST"]
                print("{}")
            else:
                fixture = root / "responses"
                replies = json.loads(fixture.read_text())
                path, reply = replies.pop(0)
                assert args == ["api", path], args
                fixture.write_text(json.dumps(replies))
                print(json.dumps(reply))
            """))

    def run_step(self, reads, *, attempt=1):
        event = {"action": "created", "comment": self.comment, "sender": self.comment["user"]}
        (self.root / "event").write_text(json.dumps(event))
        (self.root / "responses").write_text(json.dumps(reads))
        (self.root / "calls").write_text("")
        (self.root / "outputs").write_text("")
        env = dict(os.environ, GITHUB_EVENT_PATH=str(self.root / "event"), GITHUB_OUTPUT=str(self.root / "outputs"),
                   REVIEW_GH_HELPER=str(self.root / "api.py"), GITHUB_RUN_ATTEMPT=str(attempt), PR_NUMBER="42",
                   COMMENT_USER_ID=str(self.comment["user"]["id"]), REPO="apache/doris", GITHUB_REPOSITORY="apache/doris",
                   GITHUB_SERVER_URL="https://github.com", GITHUB_RUN_ID="27")
        result = subprocess.run(["bash", "-eo", "pipefail", "-c", self.script], env=env,
                                capture_output=True, text=True, timeout=10)
        self.calls = [json.loads(row) for row in (self.root / "calls").read_text().splitlines()]
        self.writes = [row for row in self.calls if "-X" in row]
        self.outputs = (self.root / "outputs").read_text()
        self.assertEqual([], json.loads((self.root / "responses").read_text()), result.stderr)
        return result

    def test_standalone_command_publishes_for_the_verified_head_and_base(self):
        self.comment["body"] = "skip buildall\r\n"
        result = self.run_step([(self.pr_path, self.pr), (self.comment_path, self.comment), (self.pr_path, self.pr)])
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual([self.status_path]*2, [call[1] for call in self.writes])
        self.assertIn("state=pending", self.writes[0])
        self.assertIn("context=code-review/source/skip/pr-42/base-" + "b"*40, self.writes[1])
        self.assertIn("state=success", self.writes[1])
        self.assertEqual(["accepted=true", "head_sha=" + "a"*40], self.outputs.splitlines())

    def test_discussion_is_ignored(self):
        for body in ("Please document skip buildall", "skip buildall\nfor this PR", "SKIP BUILDALL"):
            with self.subTest(body=body):
                self.comment["body"] = body
                self.assertEqual(0, self.run_step([]).returncode)
                self.assertFalse(self.calls)
                self.assertFalse(self.outputs)

    def test_rerun_requires_a_new_comment_before_looking_up_the_current_pr(self):
        result = self.run_step([], attempt=2)
        self.assertNotEqual(0, result.returncode)
        self.assertIn("new skip buildall", result.stderr)
        self.assertFalse(self.calls)

    def test_existing_branch_authorization_is_still_required(self):
        self.comment["user"]["id"] = 9208457
        self.assertEqual(0, self.run_step([(self.pr_path, self.pr)]).returncode)
        self.assertFalse(self.writes)
        self.assertNotIn("accepted=true", self.outputs)

    def test_changed_comment_or_snapshot_is_never_approved(self):
        later = "2026-12-08T12:00:01Z"
        cases = [
            [(self.pr_path, self.pr), (self.comment_path, dict(self.comment, body="withdrawn"))],
            [(self.pr_path, self.pr), (self.comment_path, dict(self.comment, updated_at=later))],
            [(self.pr_path, dict(self.pr, updated_at=later)), (self.comment_path, self.comment)],
            [(self.pr_path, dict(self.pr, state="closed"))],
        ]
        for changed in (dict(self.pr, head={"sha": "c"*40}),
                        dict(self.pr, base={"sha": "d"*40, "ref": "master"}),
                        dict(self.pr, state="closed")):
            cases.append([(self.pr_path, self.pr), (self.comment_path, self.comment), (self.pr_path, changed)])
        for reads in cases:
            with self.subTest(reads=reads):
                self.assertNotEqual(0, self.run_step(reads).returncode)
                self.assertFalse(self.writes)
                self.assertNotIn("accepted=true", self.outputs)
