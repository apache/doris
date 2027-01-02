// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import groovy.json.JsonOutput

suite("test_pythonudaf_packages") {
    def runtime = getPythonUdfRuntimeVersion()
    def minorRuntime = runtime.tokenize('.').take(2).join('.')
    sql "DROP TABLE IF EXISTS python_package_aggregate_input"
    sql """CREATE TABLE python_package_aggregate_input(id INT)
           DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO python_package_aggregate_input VALUES (1), (2), (3)"
    for (def item : [["py_package_sum_v1", ["packaging==24.1"]],
                     ["py_package_sum_v2", ["packaging==24.2"]],
                     ["py_package_sum_conflict", ["packaging==24.1", "packaging==24.2"]]]) {
        sql "DROP FUNCTION IF EXISTS ${item[0]}(INT)"
        def ddl = """
            CREATE AGGREGATE FUNCTION ${item[0]}(INT) RETURNS STRING
            PROPERTIES("type"="PYTHON_UDF", "symbol"="PackageSum",
                       "runtime_version"="${item[0] == 'py_package_sum_v2' ? minorRuntime : runtime}",
                       "package"='${JsonOutput.toJson(item[1])}') AS \$\$
import packaging

class PackageSum:
    def __init__(self):
        self.total = 0

    def accumulate(self, value):
        if value is not None:
            self.total += value

    def merge(self, state):
        self.total += state

    @property
    def aggregate_state(self):
        return self.total

    def finish(self):
        return packaging.__version__ + ':' + str(self.total)
\$\$
        """
        if (item[0].endsWith("_conflict")) {
            test {
                sql ddl
                exception "Failed to resolve Python packages"
            }
        } else {
            sql ddl
        }
    }
    qt_versions """SELECT py_package_sum_v1(id), py_package_sum_v2(id)
                   FROM python_package_aggregate_input"""
    qt_cached "SELECT py_package_sum_v1(id) FROM python_package_aggregate_input"
    sql "DROP FUNCTION py_package_sum_v1(INT)"
    qt_other_function_survives "SELECT py_package_sum_v2(id) FROM python_package_aggregate_input"
    sql "DROP FUNCTION py_package_sum_v2(INT)"
}
