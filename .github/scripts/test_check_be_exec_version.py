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

import hashlib
import io
import re
import subprocess
import sys
import textwrap
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import check_be_exec_version as check
from check_be_exec_version import Version

ROOT = Path(__file__).resolve().parents[2]
BASE, HEAD, MERGE_BASE = "a" * 40, "b" * 40, "c" * 40


def sources(n):
    return {
        check.FE: f"""
            // public static int be_exec_version = 8;
            public static final int MAP_MIN_BE_EXEC_VERSION = {n};
            public static int max_be_exec_version = MAP_MIN_BE_EXEC_VERSION;
            public static int be_exec_version = max_be_exec_version;
        """,
        check.HEADER: f"constexpr inline int MAP_VERSION = {n};",
        check.IMPL: "const int BeExecVersionManager::max_be_exec_version = MAP_VERSION;",
    }


class VersionTest(unittest.TestCase):
    def test_literals_aliases_and_separate_default(self):
        files = sources(17)
        self.assertEqual(check.parse_version(files), Version(17, 17))
        files[check.FE] = "/* int be_exec_version = 17; */ public static int be_exec_version = 13;"
        self.assertEqual(check.parse_version(files), Version(13, 17))
        del files[check.IMPL]
        files[check.HEADER] = "inline const int BeExecVersionManager::max_be_exec_version = 7;"
        self.assertEqual(check.parse_version(files), Version(13, 7))

    def test_unresolved_values_are_not_treated_as_zero(self):
        for expr in ("", "int v = v;", "int v = 1 + 2;", "int v = 1; int v = 2;"):
            with self.subTest(expr=expr), self.assertRaises(ValueError):
                check.resolve(expr, "v")

    def test_release_and_candidate_selection(self):
        names = ["3.1.4-rc01", "3.1.4-rc02", "4.1.4.1", "4.1.5-release", "4.1.5-rc03",
                 "4.2.0", "4.2.0-rc05", "4.2.1-rc9", "4.2.1-rc10", "4.2.1-test", "unrelated"]
        refs = check.release_tags(dict.fromkeys(names, HEAD), {"3.1.4-rc02"})
        self.assertEqual(set(refs), {"3.1.4-rc02", "4.1.4.1", "4.1.5-release", "4.2.0", "4.2.1-rc10"})
        self.assertEqual(refs["4.1.4.1"], ((4, 1), HEAD))

    def test_annotated_tags_and_published_rc(self):
        listing = f"""{HEAD} refs/heads/master
{HEAD} refs/heads/branch-4.2
{HEAD} refs/heads/branch-4.2-preview
{BASE} refs/tags/4.1.5-release
{HEAD} refs/tags/4.1.5-release^{{}}
{BASE} refs/tags/4.1.6-rc01
{HEAD} refs/tags/4.1.7-rc01"""
        releases = [[], [{"tag_name": "4.1.6-rc01", "draft": False, "prerelease": False}]]
        with patch.object(check, "api", return_value=releases), \
                patch.object(subprocess, "check_output", return_value=listing):
            refs = {name: sha for name, _, sha, _ in check.snapshots("apache/doris")}
        self.assertEqual(refs, {"master": HEAD, "branch-4.2": HEAD, "4.1.5-release": HEAD,
                                "4.1.6-rc01": BASE, "4.1.7-rc01": HEAD})

    def test_no_new_debt(self):
        peers = [("branch-4.0", (4, 0), Version(8, 8), True)]
        for n in (7, 8, 9):
            self.assertEqual(list(check.regressions("branch-3.1", Version(9, 9), Version(n, n), peers)), [])
        errors = list(check.regressions("branch-3.1", Version(9, 9), Version(10, 10), peers))
        self.assertEqual(len(errors), 1)
        self.assertIn("inversion 1 -> 2", errors[0])

    def test_check_each_edge_and_compare_series_numerically(self):
        peers = [("branch-4.2", (4, 2), Version(10, 10), True),
                 ("branch-4.10", (4, 10), Version(8, 8), True)]
        # Fix the incoming edge and break the outgoing edge by the same amount.
        errors = list(check.regressions("branch-4.9", Version(8, 8), Version(10, 10), peers))
        self.assertEqual(len(errors), 1)
        self.assertIn("branch-4.9 -> branch-4.10", errors[0])

    def test_default_and_ceiling_are_distinct(self):
        peers = [("4.2.0", (4, 2), Version(14, 14), False)]
        self.assertEqual(list(check.regressions("branch-4.1", Version(13, 13), Version(13, 17), peers)), [])
        self.assertTrue(list(check.regressions("branch-4.1", Version(13, 17), Version(17, 17), peers)))
        peers.append(("branch-4.2", (4, 2), Version(14, 14), True))
        errors = list(check.regressions("branch-4.1", Version(13, 13), Version(13, 17), peers))
        self.assertEqual(len(errors), 1)
        self.assertIn("branch-4.1 -> branch-4.2", errors[0])


class CheckTest(unittest.TestCase):
    def replay(self, branch, old, new, peers, files=None):
        if files is None:
            files = [{"filename": check.IMPL}]
        diff = {"files": files, "merge_base_commit": {"sha": MERGE_BASE}}
        values = {MERGE_BASE: old, HEAD: new}
        refs = []
        for i, (name, value) in enumerate(peers):
            sha = f"{i:040x}"
            values[sha] = value
            is_branch = name == "master" or name.startswith("branch-")
            line = check.series(name) if is_branch else tuple(map(int, name.split(".")[:2]))
            refs.append((name, line, sha, is_branch))

        def api(endpoint, *args):
            if endpoint != "graphql":
                self.assertIn(f"{BASE}...{HEAD}", endpoint)
                return diff
            query = args[1]
            blobs = {}
            for alias, sha, path in re.findall(r'(\w+):object\(expression:"(\w+):([^"]+)"', query):
                blobs[alias] = {"text": sources(values[sha])[path], "isTruncated": False}
            return {"data": {"repository": blobs}}

        output = io.StringIO()
        args = ["check", "--branch", branch, "--base", BASE, "--head", HEAD]
        with patch.object(check, "api", api), patch.object(check, "snapshots", return_value=refs) as snapshots, \
                patch.object(sys, "argv", args), redirect_stdout(output):
            code = check.main()
        return code, output.getvalue(), snapshots.called

    def test_backport_against_shipped_and_frozen_versions(self):
        for peer in ("4.2.0", "4.2.0-rc05"):
            with self.subTest(peer=peer):
                code, output, _ = self.replay("branch-4.1", 13, 17, [("branch-4.2", 17), (peer, 14)])
                self.assertEqual(code, 3)
                self.assertIn(f"branch-4.1 -> {peer}:", output)
                self.assertIn("inversion 0 -> 3", output)
        code, _, _ = self.replay("branch-4.2", 14, 17, [("branch-4.1", 17), ("4.2.0", 14), ("master", 21)])
        self.assertEqual(code, 0)

    def test_receiver_decrease_and_truncated_compare(self):
        files = [{"filename": "other"}] * 300
        code, output, _ = self.replay("branch-4.2", 17, 14, [("4.1.6-release", 17)], files)
        self.assertEqual(code, 3)
        self.assertIn("4.1.6-release -> branch-4.2", output)
        self.assertEqual(self.replay("master", 21, 16, [("branch-4.2", 17)])[0], 3)

    def test_existing_inversion_from_either_side(self):
        older = [("branch-3.1", 9)]
        newer = [("branch-4.0", 8)]
        self.assertEqual(self.replay("branch-3.1", 9, 10, newer)[0], 3)
        self.assertEqual(self.replay("branch-4.0", 8, 7, older)[0], 3)
        self.assertEqual(self.replay("branch-4.0", 8, 9, older)[0], 0)
        self.assertEqual(self.replay("branch-3.1", 9, 8, newer)[0], 0)

    def test_unrelated_and_unchanged_pr_do_not_query_releases(self):
        for files in ([{"filename": "docs/README.md"}], [{"filename": check.FE}]):
            code, _, queried = self.replay("branch-3.1", 9, 9, [], files)
            self.assertEqual(code, 0)
            self.assertFalse(queried)


class WorkflowTest(unittest.TestCase):
    def test_status_bound_to_pr_head(self):
        workflow = (ROOT / ".github/workflows/be-exec-version.yml").read_text()
        script = textwrap.dedent(workflow.split("        run: |\n")[-1])
        # Exercise the real reporting shell with local API and exit-code fixtures.
        for rc, verdict in [(0, "success"), (3, "failure"), (1, "error"), (0, "stale")]:
            commands = f"""
            revision={HEAD}
            gh() {{
                if [[ "$2" == */pulls/42 ]]; then
                    echo "open branch-4.1 {BASE} $revision"
                else
                    echo "$*"
                fi
            }}
            python3() {{
                [[ "$*" == *"--branch branch-4.1 --base {BASE} --head {HEAD}" ]] || return 99
                revision={MERGE_BASE if verdict == "stale" else HEAD}
                return {rc}
            }}
            """
            env = dict(PR_NUMBER="42", GITHUB_REPOSITORY="apache/doris",
                       GITHUB_SERVER_URL="https://github.com", GITHUB_RUN_ID="123")
            result = subprocess.run(["bash", "-c", commands + script], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, rc, result.stderr)
            self.assertIn(f"statuses/{HEAD}", result.stdout)
            self.assertIn("state=pending", result.stdout)
            if verdict == "stale":
                self.assertEqual(result.stdout.count("statuses/"), 1)
            else:
                self.assertIn(f"context=be-exec-version -f state={verdict}", result.stdout)

    def test_pick_script_still_matches_pinned_digest(self):
        workflow = (ROOT / ".github/workflows/auto-cherry-pick.yml").read_text()
        digest = hashlib.sha512((ROOT / "tools/auto-pick-script.py").read_bytes()).hexdigest()
        self.assertIn(f'expected_sha="{digest}"', workflow)
