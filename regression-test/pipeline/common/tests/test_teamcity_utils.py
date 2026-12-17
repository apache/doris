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

"""Exercise the existing shell entry points without a network or real credentials."""
import json
import os
import re
from pathlib import Path
import subprocess
import tempfile
import unittest

HELPER = Path(__file__).parents[1] / 'teamcity-utils.sh'
HEAD = 'a' * 40


class TeamCityUtilsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'status_mock.py').write_text('''import json, os, sys
from pathlib import Path
p=Path(os.environ['FIXTURE_ROOT'])/'statuses.json'
rows=json.loads(p.read_text()) if p.exists() else []
assert '-d' in sys.argv and '-X' in sys.argv
if os.environ.get('STATUS_FAIL')=='true': sys.exit(22)
rows.append(json.loads(sys.argv[sys.argv.index('-d')+1]));p.write_text(json.dumps(rows))
''')
        self.plan = self.root / 'fc-lanes'
        self.env = {**os.environ, 'TARGET_BRANCH': 'master', 'GITHUB_TOKEN': 'test-github-token',
                    'FIXTURE_ROOT': str(self.root), 'TEAMCITY_FC_PLAN': str(self.plan)}

    def run_shell(self, command, mock=True, check=True, env=None):
        prefix = 'source "$1"\n'
        if mock:
            prefix += '''teamcity_current_pr(){ [[ ${PR_FRESH:-true} == true ]]; }
curl(){ python3 "$FIXTURE_ROOT/status_mock.py" "$@"; }
'''
        result = subprocess.run(['bash', '-c', prefix + command, 'test', str(HELPER)],
                                env={**self.env, **(env or {})}, text=True, capture_output=True)
        if check:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def skipped_contexts(self):
        p = self.root / 'statuses.json'
        return [row['context'] for row in json.loads(p.read_text())] if p.exists() else []

    def test_unrelated_files_skip_without_submitting(self):
        self.run_shell('trigger_or_skip_build false 123 master ' + HEAD + ' feut')
        self.assertEqual(self.skipped_contexts(), ['TeamCity/feut'])
        self.assertFalse(self.plan.exists())

    def test_compile_skip_covers_downstream_checks(self):
        self.run_shell('trigger_or_skip_build false 123 master ' + HEAD + ' compile')
        self.assertEqual(self.skipped_contexts(), ['TeamCity/compile', 'TeamCity/p0', 'TeamCity/cloud_p0',
                                                  'TeamCity/vault_p0', 'TeamCity/external', 'TeamCity/nonconcurrent'])
        self.assertFalse(self.plan.exists())

    def test_failed_skip_and_stale_head_do_not_succeed(self):
        for env in [{'STATUS_FAIL': 'true'}, {'PR_FRESH': 'false'}]:
            result = self.run_shell('trigger_or_skip_build false 123 master ' + HEAD + ' feut', check=False, env=env)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(self.skipped_contexts())

    def test_file_filters_on_representative_changes(self):
        cases = {
            'fe/fe-core/src/main/java/Test.java': {'fe_ut', 'regression_p0', 'cloud_p0', 'performance'},
            'cloud/src/meta-service/meta_service.cpp': {'cloud_ut', 'cloud_p0'},
            'README.md': set(),
            'regression-test/pipeline/p0/conf/regression-conf.groovy': set(),
        }
        script = """
source "$1"
for name in fe_ut be_ut cloud_ut regression_p0 cloud_p0 performance; do
    if "file_changed_$name" >/dev/null; then echo "$name"; fi
done
"""
        for filename, expected in cases.items():
            with self.subTest(filename=filename):
                for name in ('all_files', 'modified_files'):
                    (self.root / name).write_text(filename + '\n')
                for name in ('added_files', 'removed_files'):
                    (self.root / name).write_text('')
                result = subprocess.run(['bash', '-eo', 'pipefail', '-c', script, 'test',
                                         str(HELPER.with_name('github-utils.sh').resolve())],
                                        cwd=self.root, check=True, capture_output=True, text=True)
                self.assertEqual(set(result.stdout.splitlines()), expected)

    def test_file_lookup_does_not_trace_github_token(self):
        helper = HELPER.with_name('github-utils.sh')
        script = 'source "$1"\n' + '''curl(){
            if [[ "$*" == *--version* ]]; then return 0;
            elif [[ "$*" == *'/files?'* ]]; then echo '[{"filename":"README.md","status":"modified"}]';
            else echo '{"changed_files":1}'; fi
        }
        _get_pr_changed_files 123
'''
        result = subprocess.run(['bash', '-c', script, 'test', str(helper)], cwd=self.root,
                                env=self.env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn('test-github-token', result.stdout + result.stderr)

    def test_keywords_match_required_checks(self):
        repo = HELPER.parents[3]
        required = set(re.findall(r'^\s*- (?:context: )?(TeamCity/\S+)\s*$', (repo / '.asf.yaml').read_text(), re.M))
        result = self.run_shell('for lane in "${!conment_to_context[@]}"; do echo "$lane ${conment_to_context[$lane]}"; done')
        mappings = dict(line.split() for line in result.stdout.splitlines())
        self.assertEqual(set(mappings.values()), required | {'TeamCity/external', 'TeamCity/performance'})
        self.assertTrue(all(context == 'TeamCity/' + lane for lane, context in mappings.items()))
        workflow = (repo / '.github/workflows/comment-to-trigger-teamcity.yml').read_text()
        commands = re.findall(r"contains\(github\.event\.comment\.body, 'run ([a-z0-9_]+)'\)", workflow)
        self.assertEqual(set(commands), set(mappings) | {'buildall'})

    def test_selected_lanes_are_written_to_the_plan(self):
        for lane in ['compile', 'p0', 'feut']:
            self.run_shell('trigger_or_skip_build true 123 master ' + HEAD + ' ' + lane)
        self.run_shell('trigger_or_skip_build false 123 master ' + HEAD + ' cloudut')
        self.assertEqual(self.plan.read_text().splitlines(), ['compile', 'p0', 'feut'])
        self.assertEqual(self.skipped_contexts(), ['TeamCity/cloudut'])

    def test_missing_plan_stops_submission(self):
        result = self.run_shell('trigger_or_skip_build true 123 master ' + HEAD + ' p0',
                                env={'TEAMCITY_FC_PLAN': ''}, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Missing FC lane plan', result.stderr)

    def test_retired_branch_has_no_submission(self):
        result = self.run_shell('trigger_or_skip_build true 123 branch-4.0 ' + HEAD + ' feut', check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.plan.exists())

    def test_release_branches_reject_performance(self):
        for branch in ['branch-4.2', 'branch-4.1']:
            result = self.run_shell('trigger_or_skip_build true 123 ' + branch + ' ' + HEAD + ' performance', check=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(self.plan.exists())

    def test_status_token_is_not_traced(self):
        result = self.run_shell('curl(){ return 0; }; set -x; skip_build "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" feut',
                                mock=False, env={'GITHUB_TOKEN': 'test-github-token'})
        self.assertNotIn('test-github-token', result.stdout + result.stderr)

    def test_removed_lane_has_no_legacy_fallback(self):
        self.assertNotEqual(self.run_shell('trigger_or_skip_build true 123 master ' + HEAD + ' p1', check=False).returncode, 0)
        self.assertFalse(self.plan.exists())


if __name__ == '__main__':
    unittest.main()
