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

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import call, patch

import qerror


class QuerySelectionTest(unittest.TestCase):
    def test_mixed_query_directory(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for filename in ("q10.sql", "q2.sql", "README.md"):
                (directory / filename).write_text("select 1;")
            (directory / "q3.sql").mkdir()

            with patch.object(qerror, "execute_sql") as execute, patch.object(qerror, "get_q_error") as collect:
                qerror.iterates_sqls(tmp, False)
                self.assertEqual(execute.call_args_list, [
                    call(str(directory / "q2.sql")), call(str(directory / "q10.sql"))
                ])
                collect.assert_not_called()

                execute.reset_mock()
                qerror.iterates_sqls(tmp, True)
                self.assertEqual(execute.call_args_list, [
                    call(str(directory / "q2.sql.traced")), call(str(directory / "q10.sql.traced"))
                ])
                self.assertEqual(collect.call_args_list, [call(2), call(10)])
                self.assertFalse(list(directory.glob("*.traced")))
