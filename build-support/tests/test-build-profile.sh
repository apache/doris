#!/usr/bin/env bash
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

set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

python3 - "${ROOT}" <<'PYTEST'
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

source = Path(sys.argv[1])


class BuildProfileTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        for name in ("build.sh", "build_profile.sh", "thirdparty/zstd-provenance.sh"):
            target = self.root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source / name, target)
        # Keep profiling's Git inspection inside this disposable repository.
        subprocess.run(["git", "init", "-q", str(self.root)], check=True)
        (self.root / "env.sh").write_text("TARGET_SYSTEM=Linux\nnproc() { echo 2; }\n")
        self.installed = self.root / "thirdparty/installed"
        for name in ("lib/hadoop_hdfs_3_4/native/libhdfs.a", "lib/libavrocpp_s.a",
                     "include/avro/Generic.hh", "include/paimon_rust/paimon.h",
                     "lib64/libzstd.a", "lib64/liblance_c.a", "lib64/libpaimon_c.a"):
            target = self.installed / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("complete")
        self.env = dict(os.environ, DORIS_BUILD_PROFILE="1",
                        DORIS_THIRDPARTY=str(self.root / "thirdparty"))
        self.env.pop("BASH_ENV", None)

    def run_script(self, script="build.sh", profile="1"):
        return subprocess.run(["bash", str(self.root / script), "--be"], cwd=self.root,
                              env=dict(self.env, DORIS_BUILD_PROFILE=profile),
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              universal_newlines=True)

    def reject_sdk(self, profile="1"):
        result = self.run_script(profile=profile)
        self.assertIn("Third-party zstd validation failed", result.stderr)
        self.assertNotIn("Thirdparty libraries need to be build", result.stdout)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual((self.installed / "lib64/libpaimon_c.a").read_text(), "complete")

    def fail_recorder(self):
        original = self.root / "build_profile.sh"
        original.rename(self.root / "real-build-profile.sh")
        original.write_text('''#!/usr/bin/env bash
if [[ "$1" == record ]]; then
    printf '%s\\n' "$3" >"${DORIS_HOME}/recorded-status"
    exit 73
fi
exec bash "${DORIS_HOME}/real-build-profile.sh" "$@"
''')
        original.chmod(0o755)

    def test_missing_checksum_with_profiling(self):
        self.reject_sdk()
        record = json.loads((self.root / ".build_profile.jsonl").read_text())
        self.assertEqual(record["exit_code"], 1)
        self.assertEqual(list(self.root.glob(".build_profile_state.*")), [])

    def test_replaced_archive_with_profiling(self):
        subprocess.run(["bash", "-ec", '''
. "$DORIS_THIRDPARTY/zstd-provenance.sh"
record_zstd_provenance "$DORIS_THIRDPARTY/installed" libzstd.a
for archive in liblance_c.a libpaimon_c.a; do
    record_zstd_provenance "$DORIS_THIRDPARTY/installed" "$archive" zstd-1.6.0-external
done
'''], env=self.env, check=True)
        (self.installed / "lib64/libzstd.a").write_text("replaced")
        self.reject_sdk()

    def test_missing_checksum_without_profiling(self):
        self.reject_sdk(profile="0")
        self.assertFalse((self.root / ".build_profile.jsonl").exists())

    def test_sdk_failure_survives_recorder_failure(self):
        self.fail_recorder()
        self.reject_sdk()
        self.assertEqual((self.root / "recorded-status").read_text(), "1\n")

    def test_other_failures_keep_their_status(self):
        # Reuse the real initialization and traps; replace argument processing
        # and compilation with a command that fails with a distinct exit code.
        prefix = (source / "build.sh").read_text().split("# Check args", 1)[0]
        (self.root / "failure.sh").write_text(prefix + "bash -c 'exit 42'\n")
        for recorder_fails in (False, True):
            with self.subTest(recorder_fails=recorder_fails):
                if recorder_fails:
                    self.fail_recorder()
                result = self.run_script("failure.sh")
                self.assertEqual(result.returncode, 42, result.stdout + result.stderr)
                if recorder_fails:
                    self.assertEqual((self.root / "recorded-status").read_text(), "42\n")
                else:
                    record = json.loads((self.root / ".build_profile.jsonl").read_text())
                    self.assertEqual(record["exit_code"], 42)


unittest.main(argv=[sys.argv[0]], verbosity=2)
PYTEST
