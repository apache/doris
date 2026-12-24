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

suite("test_pythonudtf_packages") {
    def runtime = getPythonUdfRuntimeVersion()
    def minorRuntime = runtime.tokenize('.').take(2).join('.')
    sql "DROP TABLE IF EXISTS python_package_table_input"
    sql """CREATE TABLE python_package_table_input(id INT)
           DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO python_package_table_input VALUES (1), (2)"
    for (def item : [["py_package_rows_v1", ["packaging==24.1"]],
                     ["py_package_rows_v2", ["packaging==24.2"]],
                     ["py_package_rows_conflict", ["packaging==24.1", "packaging==24.2"]]]) {
        sql "DROP FUNCTION IF EXISTS ${item[0]}(INT)"
        def ddl = """
            CREATE TABLES FUNCTION ${item[0]}(INT) RETURNS ARRAY<STRING>
            PROPERTIES("type"="PYTHON_UDF", "symbol"="evaluate",
                       "runtime_version"="${item[0] == 'py_package_rows_v2' ? minorRuntime : runtime}",
                       "package"='${JsonOutput.toJson(item[1])}') AS \$\$
import packaging

def evaluate(value):
    yield (packaging.__version__ + ':' + str(value),)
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
    qt_versions """SELECT id, v1, v2 FROM python_package_table_input
                   LATERAL VIEW py_package_rows_v1(id) t1 AS v1
                   LATERAL VIEW py_package_rows_v2(id) t2 AS v2 ORDER BY id"""
    qt_cached """SELECT id, v1 FROM python_package_table_input
                 LATERAL VIEW py_package_rows_v1(id) t1 AS v1 ORDER BY id"""
    sql "DROP FUNCTION py_package_rows_v1(INT)"
    qt_other_function_survives """SELECT id, v2 FROM python_package_table_input
                                LATERAL VIEW py_package_rows_v2(id) t2 AS v2 ORDER BY id"""
    sql "DROP FUNCTION py_package_rows_v2(INT)"
}
