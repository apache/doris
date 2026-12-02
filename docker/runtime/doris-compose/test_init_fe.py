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

"""Source-checkout tests for the Docker FE bootstrap script."""

import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


class FrontendBootstrapDiscoveryTest(unittest.TestCase):
    def discover(self, rows):
        script = (Path(__file__).resolve().parent / "resource/init_fe.sh").read_text()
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
