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

"""Exercise the FC receipt-to-status path without GitHub or model credentials."""
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import debug_review as debug


class DebugReviewTest(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, GITHUB_REPOSITORY="apache/doris", GITHUB_RUN_ID="27",
                                    GITHUB_RUN_ATTEMPT="1"))
        self.event = Path(tmp) / "event.json"
        self.enterContext(patch.dict(os.environ, GITHUB_EVENT_PATH=str(self.event)))
        self.event.write_text(json.dumps({"comment": {"body": "/review"}}))
        self.pr = dict(state="open", head={"sha": "a"*40}, base={"sha": "b"*40})
        self.snapshot = dict(pr_number=42, head_sha="a"*40, base_sha="b"*40)
        self.receipt = {"request_id": "github:review:27"}
        self.url = "https://github.com/apache/doris/pull/42#pullrequestreview-89"
        self.result = dict(state="failure", converged=True, rounds=2, review_id=89,
                           review_url=self.url, p0=0, p1=1)
        self.api = self.enterContext(patch.object(debug, "gh", return_value=self.pr))
        self.real_fc = debug.submit_to_fc
        self.fc = self.enterContext(patch.object(debug, "submit_to_fc"))
        self.enterContext(patch.object(debug.time, "sleep"))

    def posts(self):
        return [call.args for call in self.api.call_args_list if "-X" in call.args]

    def test_slash_command_binds_the_same_multiline_focus_in_approval_and_submission(self):
        for command, expected in (("/review", ""), ("/review\t重点", "重点"),
                                  ("/REVIEW  检查重试\nsecond line", "检查重试\nsecond line")):
            self.event.write_text(json.dumps({"comment": {"body": command}}))
            self.assertEqual(expected, debug.requested_focus())
        self.assertEqual("", debug.focus_suffix(""))
        self.assertEqual("/" + hashlib.sha256(expected.encode()).hexdigest(), debug.focus_suffix(expected))
        def dispatch(payload):
            self.assertEqual(dict(self.snapshot, review_focus=expected), payload)
            self.assertEqual(2, len(self.posts()))
            return self.receipt
        self.fc.side_effect = dispatch
        debug.review(42, "a"*40, "b"*40)
        self.fc.assert_called_once()
        self.assertTrue(all("state=pending" in post for post in self.posts()))

    @patch.dict(os.environ, GITHUB_RUN_ATTEMPT="3")
    def test_rerun_cannot_bind_an_admitted_run_to_a_different_snapshot(self):
        expected = f"fc-review/v1/42/{'a'*40}/{'b'*40}"
        current = {"name": expected, "conclusion": "success"}
        for changed in (expected.replace("a"*40, "c"*40), expected.replace("b"*40, "d"*40),
                        expected + "/" + "e"*64):
            with self.subTest(changed=changed):
                self.api.reset_mock()
                self.api.side_effect = [self.pr, [{"jobs": [current]}, {"jobs": [dict(current, name=changed)]}]]
                with self.assertRaisesRegex(ValueError, "Post a new /review"):
                    debug.review(42, "a"*40, "b"*40)
                self.fc.assert_not_called()
                self.assertEqual([], self.posts())

    @patch.dict(os.environ, GITHUB_RUN_ATTEMPT="2")
    def test_rerun_reuses_matching_or_previously_unadmitted_snapshot(self):
        expected = f"fc-review/v1/42/{'a'*40}/{'b'*40}"
        for job in ({"name": expected, "conclusion": "success"},
                    {"name": expected.replace("a"*40, "c"*40), "conclusion": "skipped"}):
            with self.subTest(job=job):
                self.fc.reset_mock()
                self.api.side_effect = [self.pr, [{"jobs": [job]}], {}, {}]
                self.fc.return_value = self.receipt
                debug.review(42, "a"*40, "b"*40)
                self.fc.assert_called_once_with(self.snapshot)

    def test_oversized_focus_reports_an_error_before_submission(self):
        self.event.write_text(json.dumps({"comment": {"body": "/review " + "重"*2800}}))
        with self.assertRaisesRegex(ValueError, "8192"):
            debug.review(42, "a"*40, "b"*40)
        self.fc.assert_not_called()
        self.assertIn("state=error", self.posts()[-1])

    def test_retired_command_and_other_slash_commands_do_not_dispatch(self):
        for command in ("run debugreview", "/reviewer", "example /review"):
            with self.subTest(command=command):
                self.event.write_text(json.dumps({"comment": {"body": command}}))
                with self.assertRaisesRegex(ValueError, "/review"):
                    debug.review(42, "a"*40, "b"*40)
                self.api.assert_not_called()
                self.fc.assert_not_called()

    def test_actions_only_marks_aggregate_and_source_pending(self):
        self.fc.return_value = self.receipt
        debug.review(42, "a"*40, "b"*40)
        self.fc.assert_called_once_with(self.snapshot)
        aggregate, source = self.posts()
        self.assertIn("context=code-review", aggregate)
        self.assertIn("context=code-review/source/automated/pr-42/base-" + "b"*40, source)
        self.assertIn("description=Waiting for the cloud review receipt.", source)
        self.assertTrue(all("state=pending" in post for post in (aggregate, source)))

    def test_publisher_records_verified_result_once_after_lost_ack(self):
        run, bot = "27", "cloud[bot]"
        records = []
        def github(path, *args):
            if "/commits/" in path:
                return [[], records]
            if "/pulls/" in path:
                return self.pr
            self.assertEqual("repos/apache/doris/statuses/" + "a"*40, path)
            fields = dict(field.split("=", 1) for field in args[3::2])
            records.append(dict(fields, creator={"login": bot}))
            raise TimeoutError("response lost after write")
        self.api.side_effect = github
        def publish():
            debug.publish_receipt("apache/doris", run, 42, "a"*40, "b"*40, self.result, bot)
        with self.assertRaises(TimeoutError):
            publish()
        publish()
        self.assertEqual(1, len(records))
        self.assertEqual(("code-review/cloud/27/pr-42/base-" + "b"*40, "failure", self.url),
                         tuple(records[0][k] for k in ("context", "state", "target_url")))
        self.assertEqual(1, len(self.posts()))

    def test_publisher_rejects_stale_snapshot_and_invalid_verdict(self):
        self.api.side_effect = [[], dict(self.pr, base={"sha": "c"*40})]
        for result in (self.result, dict(self.result, state="success")):
            with self.assertRaises(ValueError):
                debug.publish_receipt("apache/doris", "27", 42, "a"*40, "b"*40, result, "cloud[bot]")
        self.assertEqual([], self.posts())

    def test_fc_retry_gets_a_fresh_token_and_reuses_the_payload(self):
        responses = [(200, {"value": "first"}), TimeoutError(), (200, {"value": "next"}), (202, self.receipt)]
        identity_url = "https://issuer.example/token?job=17"
        with patch.dict(os.environ, ACTIONS_ID_TOKEN_REQUEST_URL=identity_url,
                        ACTIONS_ID_TOKEN_REQUEST_TOKEN="runner"), patch.object(
                            debug, "json_request", side_effect=responses) as request:
            self.assertEqual(self.receipt, self.real_fc(self.snapshot))
        identity = (identity_url + "&audience=urn%3Aapache%3Adoris%3Aci%3Areview", "runner")
        self.assertEqual([identity, (debug.FC, "first", self.snapshot), identity,
                          (debug.FC, "next", self.snapshot)], [c.args for c in request.call_args_list])

    def test_converged_pass_and_incomplete_review(self):
        for change, expected in ((dict(state="success", p1=0), "success"),
                                 (dict(converged=False, rounds=3), "failure")):
            with self.subTest(change=change):
                verdict = debug.verdict(dict(self.result, **change), self.url.split("#")[0], "run", 42)
                self.assertEqual((expected, "run"), (verdict[0], verdict[2]))

    def test_failed_submission_and_wrong_ack_report_operational_errors(self):
        for response, error in ((TimeoutError(), TimeoutError), ({"request_id": "github:review:1"}, ValueError)):
            with self.subTest(response=response):
                self.api.reset_mock()
                self.fc.side_effect = [response]
                with self.assertRaises(error):
                    debug.review(42, "a"*40, "b"*40)
                aggregate, source, failed = self.posts()
                self.assertIn("state=pending", aggregate)
                self.assertIn("state=pending", source)
                self.assertIn("state=error", failed)
                self.assertIn("context=code-review/source/automated/pr-42/base-" + "b"*40, failed)

    def test_superseded_snapshot_reports_failure_without_dispatch_or_status_writes(self):
        root = self.event.parent
        for attempt in ("1", "2"):
            for pr in (dict(self.pr, head={"sha": "d"*40}), dict(self.pr, base={"sha": "c"*40}),
                       dict(self.pr, state="closed")):
                with self.subTest(attempt=attempt, pr=pr), patch.dict(
                        os.environ, PR_NUMBER="42", HEAD_SHA="a"*40, BASE_SHA="b"*40, GITHUB_RUN_ATTEMPT=attempt,
                        GITHUB_OUTPUT=str(root / "output"), GITHUB_STEP_SUMMARY=str(root / "summary")):
                    (root / "output").write_text("")
                    (root / "summary").write_text("")
                    self.api.return_value = pr
                    with self.assertRaisesRegex(SystemExit, "Post a new /review"):
                        debug.submit_current_review()
                    self.fc.assert_not_called()
                    self.assertEqual([], self.posts())
                    self.assertEqual(["superseded=true"], (root / "output").read_text().splitlines())
                    self.assertIn("Review was not submitted", (root / "summary").read_text())

    def test_malformed_success_never_passes(self):
        for fields in (dict(state="success"), dict(review_url="https://example.org/"), dict(p1=False)):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                debug.verdict(dict(self.result, **fields), self.url.split("#")[0], "run", 42)


class ReviewWorkflowTest(unittest.TestCase):
    def test_only_trusted_pr_comments_can_request_a_cloud_review(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/code-review-runner.yml").read_text()
        triggers = workflow.split("\non:\n", 1)[1].split("\npermissions:", 1)[0].strip()
        self.assertEqual("issue_comment:\n    types: [created]", triggers)
        jobs = workflow.split("\njobs:\n", 1)[1]
        self.assertEqual(["review-inputs", "authorize-review", "cloud-review", "aggregate-review"],
                         [line.strip()[:-1] for line in jobs.splitlines()
                          if line.startswith("  ") and not line.startswith("   ")])
        self.assertIn("github.event.issue.pull_request", jobs)
        self.assertIn('["OWNER","MEMBER","COLLABORATOR"]', jobs)
        self.assertIn("github.event.comment.body == '/review'", jobs)
        self.assertNotIn("run debugreview", workflow.lower())
        self.assertNotIn("DORIS_REVIEW_BACKEND", workflow)
        self.assertIn("name: fc-review/v1/", jobs)
        self.assertIn("needs: [review-inputs, authorize-review]", jobs)
        self.assertIn("group: code-review-pr-${{ github.event.issue.number }}", jobs)
        self.assertIn("cancel-in-progress: false", jobs)
        self.assertIn("queue: max", jobs)
        aggregate = jobs.split("  aggregate-review:", 1)[1]
        self.assertIn("needs: [review-inputs, cloud-review]", aggregate)
        self.assertIn("superseded: ${{ steps.submit.outputs.superseded }}", jobs)
        self.assertIn("id: submit", jobs)
        self.assertIn("always() && needs.review-inputs.outputs.head != ''", aggregate)
        self.assertIn("needs.cloud-review.result != 'skipped' && needs.cloud-review.outputs.superseded != 'true'", aggregate)
        self.assertIn("head_sha: ${{ needs.review-inputs.outputs.head }}", aggregate)
